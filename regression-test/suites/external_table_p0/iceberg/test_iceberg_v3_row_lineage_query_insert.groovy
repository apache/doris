// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_iceberg_v3_row_lineage_query_insert", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("Iceberg test is disabled")
        return
    }

    String catalogName = "test_iceberg_v3_row_lineage_query_insert"
    String dbName = "test_row_lineage_query_insert_db"
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String endpoint = "http://${externalEnvIp}:${minioPort}"

    def formats = ["parquet", "orc"]

    def collectDescColumns = { rows ->
        return rows.collect { row -> row[0].toString().toLowerCase() }
    }

    def normalizeRows = { rows ->
        return rows.collect { row -> row.collect { col -> col == null ? null : col.toString() } }
    }

    def assertSparkDorisBusinessRows = { tableName, columns, orderBy, expectedRows = null ->
        sql """refresh table ${dbName}.${tableName}"""
        spark_iceberg """refresh table demo.${dbName}.${tableName}"""
        def sparkRows = spark_iceberg("""
            select ${columns}
            from demo.${dbName}.${tableName}
            order by ${orderBy}
        """)
        def dorisRows = sql("""
            select ${columns}
            from ${tableName}
            order by ${orderBy}
        """)
        log.info("Spark business rows for ${tableName}: ${sparkRows}")
        log.info("Doris business rows for ${tableName}: ${dorisRows}")
        assertSparkDorisResultEquals(sparkRows, dorisRows)

        def normalizedRows = normalizeRows(dorisRows)
        if (expectedRows != null) {
            assertEquals(expectedRows, normalizedRows)
        }
        return normalizedRows
    }

    def schemaContainsField = { schemaRows, fieldName ->
        String target = fieldName.toLowerCase()
        return schemaRows.any { row -> row.toString().toLowerCase().contains(target) }
    }

    def fileSchemaRows = { filePath, format ->
        return sql("""
            desc function s3(
                "uri" = "${filePath}",
                "format" = "${format}",
                "s3.access_key" = "admin",
                "s3.secret_key" = "password",
                "s3.endpoint" = "${endpoint}",
                "s3.region" = "us-east-1"
            )
        """)
    }

    def assertCurrentFilesDoNotContainRowLineageColumns = { tableName, format, messagePrefix ->
        def files = sql("""select file_path, lower(file_format) from ${tableName}\$files order by file_path""")
        log.info("${messagePrefix}: checking ${files.size()} current data files for ${tableName}: ${files}")
        assertTrue(files.size() > 0, "Current data files should exist for ${tableName}")
        files.each { row ->
            assertEquals(format, row[1].toString())
            assertTrue(row[0].toString().endsWith(format == "parquet" ? ".parquet" : ".orc"),
                    "${messagePrefix} should write ${format} files for ${tableName}, file=${row[0]}")
            def schemaRows = fileSchemaRows(row[0].toString(), format)
            log.info("${messagePrefix}: ${format} schema for ${tableName}, file=${row[0]} -> ${schemaRows}")
            assertTrue(!schemaContainsField(schemaRows, "_row_id"),
                    "${messagePrefix} should not physically write _row_id, schema=${schemaRows}")
            assertTrue(!schemaContainsField(schemaRows, "_last_updated_sequence_number"),
                    "${messagePrefix} should not physically write _last_updated_sequence_number, schema=${schemaRows}")
        }
    }

    def assertRowLineageHiddenColumns = { tableName, visibleColumnCount ->
        sql("""set show_hidden_columns = false""")
        def descDefault = sql("""desc ${tableName}""")
        def defaultColumns = collectDescColumns(descDefault)
        log.info("Checking hidden-column default visibility for ${tableName}: desc=${descDefault}")
        assertTrue(!defaultColumns.contains("_row_id"),
                "DESC default should hide _row_id for ${tableName}, got ${defaultColumns}")
        assertTrue(!defaultColumns.contains("_last_updated_sequence_number"),
                "DESC default should hide _last_updated_sequence_number for ${tableName}, got ${defaultColumns}")

        def selectVisible = sql("""select * from ${tableName} order by id""")
        log.info("Checking visible SELECT * layout for ${tableName}: rowCount=${selectVisible.size()}, firstRow=${selectVisible ? selectVisible[0] : 'EMPTY'}")
        assertTrue(selectVisible.size() > 0, "SELECT * should return rows for ${tableName}")
        assertEquals(visibleColumnCount, selectVisible[0].size())

        sql("""set show_hidden_columns = true""")
        def descHidden = sql("""desc ${tableName}""")
        def hiddenColumns = collectDescColumns(descHidden)
        log.info("Checking hidden-column enabled visibility for ${tableName}: desc=${descHidden}")
        assertTrue(hiddenColumns.contains("_row_id"),
                "DESC with show_hidden_columns=true should expose _row_id for ${tableName}, got ${hiddenColumns}")
        assertTrue(hiddenColumns.contains("_last_updated_sequence_number"),
                "DESC with show_hidden_columns=true should expose _last_updated_sequence_number for ${tableName}, got ${hiddenColumns}")
        assertTrue(hiddenColumns.contains("_file"),
                "DESC with show_hidden_columns=true should expose _file for ${tableName}, got ${hiddenColumns}")
        assertTrue(hiddenColumns.contains("_pos"),
                "DESC with show_hidden_columns=true should expose _pos for ${tableName}, got ${hiddenColumns}")

        def selectHidden = sql("""select * from ${tableName} order by id""")
        log.info("Checking hidden SELECT * layout for ${tableName}: rowCount=${selectHidden.size()}, firstRow=${selectHidden ? selectHidden[0] : 'EMPTY'}")
        assertTrue(selectHidden.size() > 0, "SELECT * with hidden columns should return rows for ${tableName}")
        // _file + _pos + _row_id + _last_updated_sequence_number + __DORIS_ICEBERG_ROWID_COL__
        assertEquals(visibleColumnCount + 2 + 2 + 1, selectHidden[0].size())

        sql("""set show_hidden_columns = false""")
    }

    def assertExplicitRowLineageReadable = { tableName, expectedIds ->
        def rowLineageRows = sql("""
            select id, _row_id, _last_updated_sequence_number
            from ${tableName}
            order by id, _row_id
        """)
        log.info("Checking explicit row lineage projection for ${tableName}: rows=${rowLineageRows}")
        assertEquals(expectedIds.size(), rowLineageRows.size())
        for (int i = 0; i < expectedIds.size(); i++) {
            assertEquals(expectedIds[i], rowLineageRows[i][0].toString().toInteger())
            assertTrue(rowLineageRows[i][1] != null,
                    "_row_id should be non-null for ${tableName}, row=${rowLineageRows[i]}")
            assertTrue(rowLineageRows[i][2] != null,
                    "_last_updated_sequence_number should be non-null for ${tableName}, row=${rowLineageRows[i]}")
        }

        long firstRowId = rowLineageRows[0][1].toString().toLong()
        long secondRowId = rowLineageRows[1][1].toString().toLong()
        assertTrue(firstRowId < secondRowId,
                "Row lineage ids should increase with row position for ${tableName}, rows=${rowLineageRows}")

        def byRowId = sql("""select id from ${tableName} where _row_id = ${firstRowId} order by id""")
        log.info("Checking single _row_id predicate for ${tableName}: rowId=${firstRowId}, result=${byRowId}")
        assertEquals(1, byRowId.size())
        assertEquals(expectedIds[0], byRowId[0][0].toString().toInteger())

        def combinedPredicate = sql("""
            select id
            from ${tableName}
            where id >= ${expectedIds[1]} and _row_id in (${rowLineageRows[1][1]}, ${rowLineageRows[2][1]})
            order by id
        """)
        log.info("Checking combined business + _row_id predicate for ${tableName}: result=${combinedPredicate}")
        assertEquals(2, combinedPredicate.size())
        assertEquals(expectedIds[1], combinedPredicate[0][0].toString().toInteger())
        assertEquals(expectedIds[2], combinedPredicate[1][0].toString().toInteger())

        def aggregateRows = sql("""
            select count(*), min(_row_id), max(_last_updated_sequence_number)
            from ${tableName}
            where _row_id is not null
        """)
        log.info("Checking row lineage aggregate for ${tableName}: result=${aggregateRows}")
        assertEquals(expectedIds.size(), aggregateRows[0][0].toString().toInteger())
        assertTrue(aggregateRows[0][1] != null, "min(_row_id) should be non-null for ${tableName}")
        assertTrue(aggregateRows[0][2] != null,
                "max(_last_updated_sequence_number) should be non-null for ${tableName}")
    }

    def assertV2DoesNotExposeRowLineageColumns = { tableName ->
        sql("""set show_hidden_columns = true""")
        def descRows = sql("""desc ${tableName}""")
        def columns = collectDescColumns(descRows)
        log.info("Checking v2 row lineage compatibility for ${tableName}: desc=${descRows}")
        assertTrue(!columns.contains("_row_id"),
                "Iceberg v2 table should not expose _row_id for ${tableName}, got ${columns}")
        assertTrue(!columns.contains("_last_updated_sequence_number"),
                "Iceberg v2 table should not expose _last_updated_sequence_number for ${tableName}, got ${columns}")

        test {
            sql """select id, _row_id from ${tableName}"""
            exception "_row_id"
        }

        test {
            sql """select id, _last_updated_sequence_number from ${tableName}"""
            exception "_last_updated_sequence_number"
        }

        sql("""set show_hidden_columns = false""")
    }

    def assertRowLineagePredicatesAreNotPushedDown = { tableName, rowId, sequenceNumber ->
        def explainRowId = sql("""
            explain verbose
            select id
            from ${tableName}
            where id = 1 and _row_id = ${rowId}
        """)
        def explainSeq = sql("""
            explain verbose
            select id
            from ${tableName}
            where _last_updated_sequence_number >= ${sequenceNumber}
        """)

        [explainRowId, explainSeq].each { explainRows ->
            String pushdownText = explainRows.collect { row -> row.toString().toLowerCase() }
                    .findAll { line -> line.contains("icebergpredicatepushdown") }
                    .join("\n")
            log.info("Checking row lineage predicate pushdown for ${tableName}: ${pushdownText}")
            assertTrue(!pushdownText.contains("_row_id"),
                    "_row_id should not be pushed to Iceberg predicate pushdown for ${tableName}: ${pushdownText}")
            assertTrue(!pushdownText.contains("_last_updated_sequence_number"),
                    "_last_updated_sequence_number should not be pushed to Iceberg predicate pushdown for ${tableName}: ${pushdownText}")
        }
    }

    def assertCreateTableWithRowLineageColumnsFails = { format ->
        test {
            sql """
                create table create_with_row_id_${format} (
                    id int,
                    _row_id bigint
                ) engine=iceberg
                properties (
                    "format-version" = "3",
                    "write.format.default" = "${format}"
                )
            """
            exception "Cannot create Iceberg v3 table with reserved row lineage column: _row_id"
        }

        test {
            sql """
                create table create_with_sequence_${format} (
                    id int,
                    _last_updated_sequence_number bigint
                ) engine=iceberg
                properties (
                    "format-version" = "3",
                    "write.format.default" = "${format}"
                )
            """
            exception "Cannot create Iceberg v3 table with reserved row lineage column: _last_updated_sequence_number"
        }

        test {
            sql """
                create table create_with_two_lineage_cols_${format} (
                    id int,
                    _row_id bigint,
                    _last_updated_sequence_number bigint
                ) engine=iceberg
                properties (
                    "format-version" = "3",
                    "write.format.default" = "${format}"
                )
            """
            exception "Cannot create Iceberg v3 table with reserved row lineage column: _row_id"
        }
    }

    // A column that takes a row lineage name would clash with the hidden column and break every read of the table.
    def assertAlterTableWithRowLineageColumnsFails = { tableName ->
        test {
            sql """alter table ${tableName} add column _row_id bigint"""
            exception "Cannot add Iceberg v3 reserved row lineage column: _row_id"
        }

        test {
            sql """alter table ${tableName} add column (extra int, _LAST_UPDATED_SEQUENCE_NUMBER bigint)"""
            exception "Cannot add Iceberg v3 reserved row lineage column: _LAST_UPDATED_SEQUENCE_NUMBER"
        }

        test {
            sql """alter table ${tableName} rename column age _last_updated_sequence_number"""
            exception "Cannot rename to Iceberg v3 reserved row lineage column: _last_updated_sequence_number"
        }
    }

    def assertRowLineageOnlyAggregatesReadable = { tableName, expectedRowCount ->
        def rowIdsWithPhysicalColumn = sql("""
            select _row_id, id
            from ${tableName}
            order by _row_id
        """).collect { row -> row[0].toString().toLong() }
        log.info("Checking row lineage only baseline for ${tableName}: rowIds=${rowIdsWithPhysicalColumn}")
        assertEquals(expectedRowCount, rowIdsWithPhysicalColumn.size())
        assertEquals(expectedRowCount, rowIdsWithPhysicalColumn.toSet().size())

        def distinctRowIdsWithPhysicalColumn = sql("""
            select distinct _row_id, id
            from ${tableName}
            order by _row_id
        """).collect { row -> row[0].toString().toLong() }
        log.info("""Checking distinct _row_id with physical column for ${tableName}: distinctRowIds=${distinctRowIdsWithPhysicalColumn}""")
        assertEquals(rowIdsWithPhysicalColumn, distinctRowIdsWithPhysicalColumn)

        def distinctRowIds = sql("""
            select distinct _row_id
            from ${tableName}
            order by _row_id
        """).collect { row -> row[0].toString().toLong() }
        log.info("Checking distinct _row_id only for ${tableName}: distinctRowIds=${distinctRowIds}")
        assertEquals(rowIdsWithPhysicalColumn, distinctRowIds)

        def groupRows = sql("""
            select _row_id, count(*)
            from ${tableName}
            group by _row_id
            order by _row_id
        """)
        log.info("Checking group by _row_id only for ${tableName}: groupRows=${groupRows}")
        assertEquals(expectedRowCount, groupRows.size())
        assertEquals(rowIdsWithPhysicalColumn, groupRows.collect { row -> row[0].toString().toLong() })
        groupRows.each { row ->
            assertEquals(1, row[1].toString().toInteger())
        }

        def distinctAggRows = sql("""
            select count(*), count(distinct _row_id), ndv(_row_id)
            from ${tableName}
        """)
        log.info("Checking distinct aggregate on _row_id only for ${tableName}: result=${distinctAggRows}")
        assertEquals(1, distinctAggRows.size())
        assertEquals(expectedRowCount, distinctAggRows[0][0].toString().toInteger())
        assertEquals(expectedRowCount, distinctAggRows[0][1].toString().toInteger())
        assertEquals(expectedRowCount, distinctAggRows[0][2].toString().toInteger())
    }

    sql """drop catalog if exists ${catalogName}"""
    sql """
        create catalog if not exists ${catalogName} properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${externalEnvIp}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "${endpoint}",
            "s3.region" = "us-east-1"
        )
    """

    sql """switch ${catalogName}"""
    sql """create database if not exists ${dbName}"""
    sql """use ${dbName}"""
    sql """set enable_fallback_to_original_planner = false"""
    sql """set show_hidden_columns = false"""

    try {
        // V2 allows physical columns with these names. An upgrade must not hide their existing values.
        ["_row_id", "_LAST_UPDATED_SEQUENCE_NUMBER"].eachWithIndex { name, index ->
            String conflict = "upgrade_collision_${index}"
            String remote = "demo.${dbName}.${conflict}"
            spark_iceberg_multi """
                drop table if exists ${remote};
                create table ${remote} (id int, ${name} bigint) using iceberg
                    tblproperties ('format-version'='2');
                insert into ${remote} values (1, 73);
            """
            sql "refresh catalog ${catalogName}"
            test {
                sql "alter table ${conflict} set ('format-version'='3')"
                exception "reserved row lineage column"
            }
            check_sqls_result_equal "select * from ${conflict}", "select 1, 73"
            check_sqls_result_equal "select ${name} from ${conflict} where ${name}=73", "select 73"
            spark_iceberg "alter table ${remote} set tblproperties ('format-version'='3')"
            sql "refresh table ${conflict}"
            ["*", name, "count(*)"].each { projection ->
                test {
                    sql "select ${projection} from ${conflict}"
                    exception "reserved row lineage column"
                }
            }
        }
        formats.each { format ->
            String unpartitionedTable = "test_row_lineage_query_insert_unpartitioned_${format}"
            String partitionedTable = "test_row_lineage_query_insert_partitioned_${format}"
            String v2Table = "test_row_lineage_query_insert_v2_${format}"
            log.info("Run row lineage query/insert test with format ${format}")

            try {
                assertCreateTableWithRowLineageColumnsFails(format)

                sql """drop table if exists ${v2Table}"""
                sql """
                    create table ${v2Table} (
                        id int,
                        name string
                    ) engine=iceberg
                    properties (
                        "format-version" = "2",
                        "write.format.default" = "${format}"
                    )
                """
                sql """insert into ${v2Table} values(1, 'legacy')"""
                assertV2DoesNotExposeRowLineageColumns(v2Table)

                sql """drop table if exists ${unpartitionedTable}"""
                sql """
                    create table ${unpartitionedTable} (
                        id int,
                        name string,
                        age int
                    ) engine=iceberg
                    properties (
                        "format-version" = "3",
                        "write.format.default" = "${format}"
                    )
                """

                sql """
                    insert into ${unpartitionedTable} values
                    (1, 'Alice', 25),
                    (2, 'Bob', 30),
                    (3, 'Charlie', 35)
                """
                sql """ insert into ${unpartitionedTable} values(2, 'Bob', 30) """
                sql """ insert into ${unpartitionedTable} values(3, 'Charlie', 35) """

                log.info("Inserted initial rows into ${unpartitionedTable}")
                assertSparkDorisBusinessRows(unpartitionedTable, "id, name, age", "id, name, age", [
                        ["1", "Alice", "25"],
                        ["2", "Bob", "30"],
                        ["2", "Bob", "30"],
                        ["3", "Charlie", "35"],
                        ["3", "Charlie", "35"]
                ])

                // Assert baseline:
                // 1. DESC and SELECT * hide row lineage columns by default.
                // 2. show_hidden_columns=true exposes both hidden columns in DESC and SELECT *.
                // 3. Explicit SELECT on row lineage columns returns non-null values.
                assertRowLineageHiddenColumns(unpartitionedTable, 3)
                assertExplicitRowLineageReadable(unpartitionedTable, [1, 2, 2, 3, 3])
                def unpartitionedLineageRows = sql("""
                    select id, _row_id, _last_updated_sequence_number
                    from ${unpartitionedTable}
                    order by id, _row_id
                """)
                assertRowLineagePredicatesAreNotPushedDown(
                        unpartitionedTable,
                        unpartitionedLineageRows[0][1],
                        unpartitionedLineageRows[0][2])
                if (format == "parquet") {
                    assertRowLineageOnlyAggregatesReadable(unpartitionedTable, 5)
                }

                test {
                    sql """insert into ${unpartitionedTable}(_row_id, id, name, age) values (1, 9, 'BadRow', 99)"""
                    exception "Cannot specify invisible column '_row_id' in INSERT statement"
                }

                test {
                    sql """
                        insert into ${unpartitionedTable}(_last_updated_sequence_number, id, name, age)
                        values (1, 10, 'BadSeq', 100)
                    """
                    exception "Cannot specify invisible column '_last_updated_sequence_number' in INSERT statement"
                }

                // The rejected ALTERs leave the table readable for the writes and reads below.
                assertAlterTableWithRowLineageColumnsFails(unpartitionedTable)

                sql """insert into ${unpartitionedTable}(id, name, age) values (4, 'Doris', 40)"""
                def unpartitionedCount = sql """select count(*) from ${unpartitionedTable}"""
                log.info("Checking row count after regular INSERT for ${unpartitionedTable}: result=${unpartitionedCount}")
                assertEquals(6, unpartitionedCount[0][0].toString().toInteger())
                assertSparkDorisBusinessRows(unpartitionedTable, "id, name, age", "id, name, age", [
                        ["1", "Alice", "25"],
                        ["2", "Bob", "30"],
                        ["2", "Bob", "30"],
                        ["3", "Charlie", "35"],
                        ["3", "Charlie", "35"],
                        ["4", "Doris", "40"]
                ])

                assertCurrentFilesDoNotContainRowLineageColumns(
                        unpartitionedTable,
                        format,
                        "Unpartitioned normal INSERT")
                if (format == "parquet") {
                    assertRowLineageOnlyAggregatesReadable(unpartitionedTable, 6)
                }

                sql """drop table if exists ${partitionedTable}"""
                sql """
                    create table ${partitionedTable} (
                        id int,
                        name string,
                        age int,
                        dt date
                    ) engine=iceberg
                    partition by list (day(dt)) ()
                    properties (
                        "format-version" = "3",
                        "write.format.default" = "${format}"
                    )
                """

                sql """ insert into ${partitionedTable} values(11, 'Penny', 21, '2024-01-01')"""
                sql """ insert into ${partitionedTable} values(12, 'Quinn', 22, '2024-01-02')"""
                sql """ insert into ${partitionedTable} values(13, 'Rita', 23, '2024-01-03')"""        
                
                log.info("Inserted initial rows into ${partitionedTable}")
                assertSparkDorisBusinessRows(partitionedTable, "id, name, age, dt", "id", [
                        ["11", "Penny", "21", "2024-01-01"],
                        ["12", "Quinn", "22", "2024-01-02"],
                        ["13", "Rita", "23", "2024-01-03"]
                ])

                // Assert baseline:
                // 1. Partitioned tables follow the same row lineage semantics as unpartitioned tables.
                // 2. Explicit SELECT on _row_id remains readable under partition predicates.
                // 3. Regular INSERT still rejects hidden columns and does not write them physically.
                assertRowLineageHiddenColumns(partitionedTable, 4)

                def partitionLineageRows = sql """
                    select id, _row_id, _last_updated_sequence_number
                    from ${partitionedTable}
                    where dt >= '2024-01-01'
                    order by id
                """
                log.info("Checking partitioned row lineage projection for ${partitionedTable}: rows=${partitionLineageRows}")
                assertEquals(3, partitionLineageRows.size())
                partitionLineageRows.each { row ->
                    assertTrue(row[1] != null, "_row_id should be non-null for partitioned table row=${row}")
                    assertTrue(row[2] != null, "_last_updated_sequence_number should be non-null for partitioned table row=${row}")
                }

                def exactPartitionPredicate = sql """
                    select id
                    from ${partitionedTable}
                    where dt = '2024-01-02' and _row_id = ${partitionLineageRows[1][1]}
                """
                log.info("Checking exact partition + _row_id predicate for ${partitionedTable}: result=${exactPartitionPredicate}")
                assertEquals(1, exactPartitionPredicate.size())
                assertEquals(12, exactPartitionPredicate[0][0].toString().toInteger())

                def partitionAggregate = sql("""
                    select dt, count(*), min(_row_id), max(_last_updated_sequence_number)
                    from ${partitionedTable}
                    group by dt
                    order by dt
                """)
                log.info("Checking partitioned row lineage aggregate for ${partitionedTable}: result=${partitionAggregate}")
                assertEquals(3, partitionAggregate.size())
                partitionAggregate.each { row ->
                    assertEquals(1, row[1].toString().toInteger())
                    assertTrue(row[2] != null, "partition min(_row_id) should be non-null for ${partitionedTable}")
                    assertTrue(row[3] != null,
                            "partition max(_last_updated_sequence_number) should be non-null for ${partitionedTable}")
                }

                assertRowLineagePredicatesAreNotPushedDown(
                        partitionedTable,
                        partitionLineageRows[1][1],
                        partitionLineageRows[1][2])

                test {
                    sql """
                        insert into ${partitionedTable}(_row_id, id, name, age, dt)
                        values (1, 14, 'BadPartitionRow', 24, '2024-01-04')
                    """
                    exception "Cannot specify invisible column '_row_id' in INSERT statement"
                }

                test {
                    sql """
                        insert into ${partitionedTable}(_last_updated_sequence_number, id, name, age, dt)
                        values (1, 15, 'BadPartitionSeq', 25, '2024-01-05')
                    """
                    exception "Cannot specify invisible column '_last_updated_sequence_number' in INSERT statement"
                }

                sql """insert into ${partitionedTable}(id, name, age, dt) values (14, 'Sara', 24, '2024-01-04')"""
                def partitionedCount = sql """select count(*) from ${partitionedTable}"""
                log.info("Checking row count after regular INSERT for ${partitionedTable}: result=${partitionedCount}")
                assertEquals(4, partitionedCount[0][0].toString().toInteger())
                assertSparkDorisBusinessRows(partitionedTable, "id, name, age, dt", "id", [
                        ["11", "Penny", "21", "2024-01-01"],
                        ["12", "Quinn", "22", "2024-01-02"],
                        ["13", "Rita", "23", "2024-01-03"],
                        ["14", "Sara", "24", "2024-01-04"]
                ])

                assertCurrentFilesDoNotContainRowLineageColumns(
                        partitionedTable,
                        format,
                        "Partitioned normal INSERT")
            } finally {
                sql """set show_hidden_columns = false"""
                sql """drop table if exists create_with_two_lineage_cols_${format}"""
                sql """drop table if exists create_with_sequence_${format}"""
                sql """drop table if exists create_with_row_id_${format}"""
                sql """drop table if exists ${v2Table}"""
                sql """drop table if exists ${partitionedTable}"""
                sql """drop table if exists ${unpartitionedTable}"""
            }
        }
    } finally {
        sql """set show_hidden_columns = false"""
        sql """drop database if exists ${dbName} force"""
        sql """drop catalog if exists ${catalogName}"""
    }
}
