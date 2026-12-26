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

suite("test_iceberg_partition_evolution_format_scanner",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }

    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String catalogName = "test_iceberg_partition_evolution_format_scanner"
    String dbName = "iceberg_partition_evolution_format_scanner_db"

    def latestSnapshotId = { String tableName ->
        return spark_iceberg("""
            select snapshot_id
            from demo.${dbName}.${tableName}.snapshots
            order by committed_at desc
            limit 1
        """)[0][0].toString()
    }

    sql """drop catalog if exists ${catalogName}"""
    sql """
        create catalog ${catalogName} properties (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'uri'='http://${externalEnvIp}:${restPort}',
            's3.access_key'='admin',
            's3.secret_key'='password',
            's3.endpoint'='http://${externalEnvIp}:${minioPort}',
            's3.region'='us-east-1',
            'meta.cache.iceberg.table.ttl-second'='0',
            'meta.cache.iceberg.schema.ttl-second'='0'
        )
    """

    def savedOptions = ["enable_file_scanner_v2", "enable_sql_cache", "enable_condition_cache", "runtime_filter_mode",
                        "topn_lazy_materialization_threshold"].collectEntries { name ->
        [(name): sql("select @@${name}")[0][0]]
    }
    try {
        ["parquet", "orc"].each { String format ->
            String identityTable = "identity_bucket_truncate_${format}"
            String temporalTable = "temporal_transform_${format}"

            // Scenario PE-X01: run the complete identity + bucket -> truncate + drop timeline
            // for each data format, including a nested add/rename/promotion/drop-readd sequence.
            spark_iceberg_multi """
                create database if not exists demo.${dbName};
                drop table if exists demo.${dbName}.${identityTable};
                create table demo.${dbName}.${identityTable} (
                    id int,
                    category string,
                    code string,
                    event_time timestamp,
                    payload struct<metric:int, label:string>
                ) using iceberg
                partitioned by (category, days(event_time))
                tblproperties (
                    'format-version'='2',
                    'write.format.default'='${format}'
                );
                insert into demo.${dbName}.${identityTable} values
                    (1, 'A', 'aa-1', timestamp '2026-01-01 01:00:00',
                        named_struct('metric', 10, 'label', 'base-a')),
                    (2, 'B', 'bb-1', timestamp '2026-01-02 01:00:00',
                        named_struct('metric', 20, 'label', 'base-b'));
            """
            String identityBase = latestSnapshotId(identityTable)
            sql """
                alter table `${catalogName}`.`${dbName}`.`${identityTable}`
                create tag ${identityTable}_base as of version ${identityBase}
            """
            spark_iceberg_multi """
                alter table demo.${dbName}.${identityTable} add partition field bucket(8, id);
                alter table demo.${dbName}.${identityTable} add column payload.extra string;
                insert into demo.${dbName}.${identityTable} values
                    (3, 'A', 'aa-2', timestamp '2026-02-01 01:00:00',
                        named_struct('metric', 30, 'label', 'bucket-a', 'extra', 'added')),
                    (4, 'C', 'cc-1', timestamp '2026-02-02 01:00:00',
                        named_struct('metric', 40, 'label', 'bucket-c', 'extra', 'added'));
                alter table demo.${dbName}.${identityTable}
                    replace partition field bucket(8, id) with truncate(2, code);
                alter table demo.${dbName}.${identityTable}
                    rename column payload.label to renamed_label;
                alter table demo.${dbName}.${identityTable}
                    alter column payload.metric type bigint;
                insert into demo.${dbName}.${identityTable} values
                    (5, 'A', 'aa-3', timestamp '2026-03-01 01:00:00',
                        named_struct('metric', 5000000000, 'renamed_label', 'truncate-a',
                            'extra', 'renamed')),
                    (6, 'D', 'dd-1', timestamp '2026-03-02 01:00:00',
                        named_struct('metric', 60, 'renamed_label', 'truncate-d',
                            'extra', 'renamed'));
                alter table demo.${dbName}.${identityTable} drop partition field category;
                alter table demo.${dbName}.${identityTable} drop partition field days(event_time);
                alter table demo.${dbName}.${identityTable} drop column payload.extra;
                alter table demo.${dbName}.${identityTable} add column payload.extra bigint;
                insert into demo.${dbName}.${identityTable} values
                    (7, 'A', 'aa-4', timestamp '2026-04-01 01:00:00',
                        named_struct('metric', 70, 'renamed_label', 'drop-a', 'extra', 7000)),
                    (8, 'E', 'ee-1', timestamp '2026-04-02 01:00:00',
                        named_struct('metric', 80, 'renamed_label', 'drop-e', 'extra', 8000));
            """
            String identityFinal = latestSnapshotId(identityTable)
            sql """
                alter table `${catalogName}`.`${dbName}`.`${identityTable}`
                create tag ${identityTable}_final as of version ${identityFinal}
            """

            // Scenario PE-X02: run the complete year -> month -> day -> hour replacement timeline
            // in the same format so each transform boundary is observable under both scanners.
            spark_iceberg_multi """
                drop table if exists demo.${dbName}.${temporalTable};
                create table demo.${dbName}.${temporalTable} (
                    id int,
                    event_time timestamp,
                    payload string
                ) using iceberg
                partitioned by (years(event_time))
                tblproperties (
                    'format-version'='2',
                    'write.format.default'='${format}'
                );
                insert into demo.${dbName}.${temporalTable} values
                    (11, timestamp '2024-01-01 01:00:00', 'year-2024'),
                    (12, timestamp '2025-01-01 01:00:00', 'year-2025');
                alter table demo.${dbName}.${temporalTable}
                    replace partition field years(event_time) with months(event_time);
                insert into demo.${dbName}.${temporalTable} values
                    (13, timestamp '2026-02-01 01:00:00', 'month-feb'),
                    (14, timestamp '2026-03-01 01:00:00', 'month-mar');
                alter table demo.${dbName}.${temporalTable}
                    replace partition field months(event_time) with days(event_time);
                insert into demo.${dbName}.${temporalTable} values
                    (15, timestamp '2026-04-03 01:00:00', 'day-03'),
                    (16, timestamp '2026-04-04 01:00:00', 'day-04');
                alter table demo.${dbName}.${temporalTable}
                    replace partition field days(event_time) with hours(event_time);
                insert into demo.${dbName}.${temporalTable} values
                    (17, timestamp '2026-05-01 08:00:00', 'hour-08'),
                    (18, timestamp '2026-05-01 09:00:00', 'hour-09');
            """
            String temporalFinal = latestSnapshotId(temporalTable)
            sql """
                alter table `${catalogName}`.`${dbName}`.`${temporalTable}`
                create tag ${temporalTable}_final as of version ${temporalFinal}
            """

            sql """switch ${catalogName}"""
            sql """use ${dbName}"""
            sql """refresh catalog ${catalogName}"""

            [true, false].each { boolean scannerV2 ->
                String scanner = scannerV2 ? "v2" : "v1"
                sql """set enable_file_scanner_v2=${scannerV2}"""

                // Scenario PE-X03: every format/scanner cell reads current data spanning every
                // identity/bucket/truncate/drop spec and preserves nested field IDs.
                "qt_identity_${format}_${scanner}_current"("""
                    select id, payload.extra from ${identityTable}
                    where category = 'A' or code in ('bb-1', 'cc-1', 'dd-1', 'ee-1')
                    order by id
                """)
                "qt_identity_${format}_${scanner}_base_tag"("""
                    select id, category, payload.label
                    from ${identityTable}@tag(${identityTable}_base)
                    order by id
                """)
                "qt_identity_${format}_${scanner}_final_tag"("""
                    select id, payload.renamed_label
                    from ${identityTable}@tag(${identityTable}_final)
                    where category = 'A'
                    order by id
                """)

                // Scenario PE-X04: the current predicate spans year/month/day/hour files and the
                // historical tag is read by every format/scanner combination.
                "qt_temporal_${format}_${scanner}_current"("""
                    select id from ${temporalTable}
                    where event_time >= timestamp '2024-01-01 00:00:00'
                      and event_time < timestamp '2026-05-02 00:00:00'
                    order by id
                """)
                "qt_temporal_${format}_${scanner}_final_tag"("""
                    select id from ${temporalTable}@tag(${temporalTable}_final)
                    where event_time >= timestamp '2026-02-01 00:00:00'
                    order by id
                """)
            }

            // Identity values belong to current source names even when an unprojected key
            // appears first or an older spec needs the value from the data file.
            String aliasTable = "partition_alias_${format}"
            String qualified = "demo.${dbName}.${aliasTable}"
            spark_iceberg_multi """
                drop table if exists ${qualified};
                create table ${qualified} (
                    rid int, first_key int, target_key int, text_key string, metric int
                ) using iceberg partitioned by (text_key, first_key, target_key)
                tblproperties ('format-version'='2', 'write.format.default'='${format}');
                insert into ${qualified} values (101, 21, 32, 'west', 51), (102, 22, 34, null, 52);
            """
            String pinned = latestSnapshotId(aliasTable)
            spark_iceberg_multi """
                alter table ${qualified} drop partition field target_key;
                insert into ${qualified} values (103, 23, 36, 'east', 53), (104, 23, null, 'east', 54);
                alter table ${qualified} add partition field target_key;
                insert into ${qualified} values (105, 25, null, 'north', 55), (106, 26, 38, 'south', 56);
            """
            sql "refresh catalog ${catalogName}"
            sql "set enable_file_scanner_v2 = true"
            sql "set enable_sql_cache = false"
            sql "set enable_condition_cache = true"
            sql "set runtime_filter_mode = 'GLOBAL'"
            def queries = [
                "select target_key from ${aliasTable} order by rid",
                "select first_key, target_key from ${aliasTable} order by rid",
                "select target_key, first_key from ${aliasTable} order by rid",
                "select rid, first_key, target_key from ${aliasTable} order by rid",
                "select * from ${aliasTable} order by rid",
                "select rid from ${aliasTable} where target_key = 36 order by rid",
                "select rid from ${aliasTable} where target_key is null order by rid",
                "select rid from ${aliasTable} where metric in (51, 54, 56) order by rid",
                """select a.rid, a.target_key from ${aliasTable} a join
                   (select 51 as v union all select 53) k on a.metric = k.v order by a.rid""",
                "select rid, target_key, metric from ${aliasTable} for version as of ${pinned} order by rid",
                "select rid, first_key, target_key, metric from ${aliasTable} order by metric desc limit 3"
            ]
            sql "set topn_lazy_materialization_threshold = 0"
            def baseline = queries.collect { statement -> sql(statement) }
            assertEquals([[32], [34], [36], [null], [null], [38]], baseline[0])
            assertEquals([[103]], baseline[5])
            assertEquals([[104], [105]], baseline[6])
            assertEquals([[101, 32], [103, 36]], baseline[8])
            // A cycle of integer aliases used to silently swap values for some projections.
            sql """alter table ${aliasTable} set ('schema.name-mapping.default'=
                '[{"field-id":2,"names":["target_key"]},{"field-id":3,"names":["first_key"]}]')"""
            sql "refresh table ${aliasTable}"
            queries.eachWithIndex { statement, idx ->
                assertEquals(baseline[idx], sql(statement))
            }
            // The text alias would also fail integer deserialization if the scanner bound it.
            String aliases = '[{"field-id":2,"names":["first_key","target_key"]},' +
                    '{"field-id":3,"names":["text_key"]}]'
            sql """alter table ${aliasTable} set ('schema.name-mapping.default'='${aliases}')"""
            sql "refresh table ${aliasTable}"
            [0, 10].each { threshold ->
                sql "set topn_lazy_materialization_threshold = ${threshold}"
                queries.eachWithIndex { statement, idx ->
                    assertEquals(baseline[idx], sql(statement))
                }
            }
            // An ordinary column must never prune the split using a partition's value.
            sql """alter table ${aliasTable} set (
                'schema.name-mapping.default'='[{"field-id":5,"names":["first_key"]}]')"""
            sql "refresh table ${aliasTable}"
            queries.eachWithIndex { statement, idx ->
                assertEquals(baseline[idx], sql(statement))
            }

            // The numeric names collide with sibling IDs. Read the complete objects as well
            // as individual leaves so that pruning cannot conceal a bad whole-struct binding.
            String numeric = "numeric_fields_${format}"
            String sparkTable = "demo.${dbName}.${numeric}"
            spark_iceberg_multi """
                drop table if exists ${sparkTable};
                create table ${sparkTable} (
                    rid int,
                    payload struct<original:int, `5`:int, `007`:int>,
                    items array<struct<original:int, `9`:int>>,
                    attrs map<string, struct<original:int, `13`:int>>
                ) using iceberg tblproperties ('format-version'='2', 'write.format.default'='${format}');
                insert into ${sparkTable} values
                    (1, named_struct('original', 11, '5', 12, '007', 13),
                        array(named_struct('original', 21, '9', 22)),
                        map('x', named_struct('original', 31, '13', 32))),
                    (2, null, array(), map()),
                    (3, null, null, null);
            """
            def compareNumeric = {
                sql "refresh catalog ${catalogName}"
                def expected = spark_iceberg("""
                    select rid, to_json(payload, map('ignoreNullFields', 'false')), to_json(items), to_json(attrs)
                    from ${sparkTable} order by rid
                """)
                def objects = { rows ->
                    rows.collect { row ->
                        row.drop(1).collect { value ->
                            value == null ? null : new groovy.json.JsonSlurper().parseText(value.toString())
                        }
                    }
                }
                def full = objects(expected)
                assertEquals(full, objects(sql("select rid, payload, items, attrs from ${numeric} order by rid")))
                def leaves = full.collect { payload, items, attrs ->
                    [payload?.get('5'), payload?.get('007'), items ? items[0]['9'] : null, attrs?.get('x')?.get('13')]
                }
                assertSparkDorisResultEquals(leaves, sql("""
                    select struct_element(payload, '5'), struct_element(payload, '007'),
                           struct_element(element_at(items, 1), '9'), struct_element(element_at(attrs, 'x'), '13')
                    from ${numeric} order by rid
                """))
                // Spark's ORC predicate can skip rows with a NULL parent. Derive the expected
                // IDs from the unfiltered objects, including both NULL parents and missing children.
                def missing = []
                full.eachWithIndex { fields, index ->
                    if (fields[0]?.get('5') == null) {
                        missing.add([expected[index][0]])
                    }
                }
                String leaf = "struct_element(payload, '5')"
                ["${leaf} is null", "not (${leaf} is not null)", "${leaf} <=> null",
                 "null <=> cast(${leaf} as bigint)"].each { filter ->
                    assertSparkDorisResultEquals(missing,
                            sql("select rid from ${numeric} where ${filter} order by rid"))
                }
            }
            compareNumeric()
            // Reusing the spelling must not resurrect the old child's value.
            spark_iceberg_multi """
                alter table ${sparkTable} drop column payload.`5`;
                alter table ${sparkTable} add column payload.`5` int;
                insert into ${sparkTable} values
                    (4, named_struct('original', 41, '007', 42, '5', 43), null, null);
            """
            compareNumeric()
        }

        // Cross file versions with a transition from data-only to identity partitions.
        // The old score and its replacement have different IDs even when their names match.
        sql "set enable_condition_cache = false"
        ["parquet", "orc", "avro"].each { String format ->
            [1, 2, 3].each { version ->
                String matrix = "read_matrix_v${version}_${format}"
                String source = "demo.${dbName}.${matrix}"
                spark_iceberg_multi """
                    drop table if exists ${source};
                    create table ${source} (
                        rid int, part_text string, score int, amount decimal(12,2), event_day date,
                        exact_num decimal(38,0), reading double
                    ) using iceberg tblproperties (
                        'format-version'='${version}', 'write.format.default'='${format}');
                    insert into ${source} values
                        (1, null, -7, -0.01, date '1969-12-31', 9007199254740993, cast('-0.0' as double)),
                        (2, '', 0, 0.00, date '1970-01-01', 9007199254740992, 0.0),
                        (3, 'null', 2147483647, null, null, null, cast('NaN' as double)),
                        (4, 'x/y', null, 123.45, date '2000-02-29', -1, null);
                    alter table ${source} rename column score to prior_score;
                    alter table ${source} alter column prior_score type bigint;
                    alter table ${source} add column score int;
                    alter table ${source} add partition field part_text;
                    insert into ${source} (rid, part_text, prior_score, score, amount, event_day,
                        exact_num, reading) values
                        (5, null, 2147483648, 7, -123.45, date '2024-02-29', 2, -2.0),
                        (6, '', null, -1, null, date '1970-01-01', 3, 3.0),
                        (7, 'null', -2147483649, 0, 0.01, null, 4, cast('-0.0' as double)),
                        (8, '__HIVE_DEFAULT_PARTITION__', 42, null, 9999999999.99, date '2038-01-19',
                            9007199254740993, cast('NaN' as double));
                """
                sql "refresh catalog ${catalogName}"
                String projection = "rid, part_text, prior_score, score, amount, event_day"
                def predicates = [
                    "part_text is null", "part_text = ''", "part_text = 'null'",
                    "part_text in ('x/y', '__HIVE_DEFAULT_PARTITION__', null)",
                    "part_text not in ('null', null)", "score <=> null", "null <=> score",
                    "prior_score > 2147483647 or prior_score < -2147483648",
                    "score is not null and prior_score is null",
                    "amount between -0.01 and 0.01", "event_day < date '1970-01-01'",
                    "not (score = 0 or amount < 0) or part_text is null",
                    // Distinct decimals can share a double, and Iceberg orders signed zeros separately.
                    "cast(exact_num as double) = cast(9007199254740992 as double)",
                    "reading = 0.0", "reading in (0.0, 3.0)", "reading > 5.0", "not (reading < 5.0)",
                    "5 < prior_score"
                ]
                // Evaluate predicates as projections so Spark cannot prune any reference rows.
                String flags = predicates.collect { "case when (${it}) then 1 else 0 end" }.join(", ")
                def rows = spark_iceberg("select ${projection}, ${flags} from ${source} order by rid")
                assertEquals(8, rows.size())
                def full = rows.collect { it.take(6) }
                assertSparkDorisResultEquals(full, sql("select ${projection} from ${matrix} order by rid"))
                predicates.eachWithIndex { filter, index ->
                    def ids = rows.findAll { it[6 + index] == 1 }.collect { [it[0]] }
                    assertSparkDorisResultEquals(ids,
                            sql("select rid from ${matrix} where ${filter} order by rid"))
                }
                [0, 10].each { threshold ->
                    sql "set topn_lazy_materialization_threshold = ${threshold}"
                    assertSparkDorisResultEquals(full.reverse().take(5),
                            sql("select ${projection} from ${matrix} order by rid desc limit 5"))
                }
            }
        }

        // A repeated leaf spelling lives under two independently nullable parents.
        // Resolve the full data first, then prune to the individual leaves in Doris.
        String deep = "demo.${dbName}.deep_fields"
        spark_iceberg_multi """
            drop table if exists ${deep};
            create table ${deep} (
                rid int, items array<map<string,struct<`007`:int, other:int>>>,
                props map<string,array<struct<`007`:int, other:int>>>, measurement double
            ) using iceberg tblproperties ('format-version'='2', 'write.format.default'='parquet');
            insert into ${deep} values
                (1, array(map('k', named_struct('007', 11, 'other', 12))),
                    map('k', array(named_struct('007', 21, 'other', 22))), cast('Infinity' as double)),
                (2, array(null), map('k', array(null)), cast('-Infinity' as double)),
                (3, array(), map(), null);
            alter table ${deep} set tblproperties ('write.format.default'='orc');
            insert into ${deep} values
                (4, array(map('k', null)), map('k', array()), cast('NaN' as double)),
                (5, array(map('k', named_struct('007', 51, 'other', 52))),
                    map('k', array(named_struct('007', null, 'other', 62))), -0.0),
                (6, null, null, 1.0);
        """
        sql "refresh catalog ${catalogName}"
        def deepRows = spark_iceberg("""
            select rid, try_element_at(try_element_at(items, 1), 'k').`007`,
                   try_element_at(try_element_at(props, 'k'), 1).`007`,
                   case when measurement > 1.0E300 then 1 else 0 end,
                   case when measurement < -1.0E300 then 1 else 0 end
            from ${deep} order by rid
        """)
        String leftLeaf = "struct_element(element_at(element_at(items, 1), 'k'), '007')"
        String rightLeaf = "struct_element(element_at(element_at(props, 'k'), 1), '007')"
        assertSparkDorisResultEquals(deepRows.collect { it.take(3) },
                sql("select rid, ${leftLeaf}, ${rightLeaf} from deep_fields order by rid"))
        assertSparkDorisResultEquals(deepRows.findAll { it[1] != null && it[2] == null }.collect { [it[0]] },
                sql("select rid from deep_fields where ${leftLeaf} is not null and ${rightLeaf} is null order by rid"))
        assertSparkDorisResultEquals(deepRows.findAll { it[1] == null }.collect { [it[0]] },
                sql("select rid from deep_fields where ${leftLeaf} is null order by rid"))
        ["measurement > 1.0E300", "measurement < -1.0E300"].eachWithIndex { filter, idx ->
            assertSparkDorisResultEquals(deepRows.findAll { it[3 + idx] == 1 }.collect { [it[0]] },
                    sql("select rid from deep_fields where ${filter} order by rid"))
        }

        // Three generations of the same spelling straddle three specs and two file formats.
        // The physical order also changes, so a positional read cannot pass by accident.
        String evolved = "demo.${dbName}.generation_mix"
        spark_iceberg_multi """
            drop table if exists ${evolved};
            create table ${evolved} (rid int, grp int, sample int, label string, amount decimal(12,2))
                using iceberg partitioned by (grp)
                tblproperties ('format-version'='2', 'write.format.default'='parquet');
            insert into ${evolved} values (1, -1, 10, 'AA', 1.01), (2, null, null, 'AB', null);
            alter table ${evolved} rename column sample to intermediate;
            alter table ${evolved} alter column intermediate type bigint;
            alter table ${evolved} add column sample int first;
            alter table ${evolved} replace partition field grp with bucket(4, grp);
            alter table ${evolved} set tblproperties ('write.format.default'='orc');
            insert into ${evolved} (rid, grp, intermediate, sample, label, amount) values
                (3, -1, 2147483648, 30, 'AB', -2.00), (4, 2, 12, 40, null, 0.00);
            alter table ${evolved} rename column intermediate to first_sample;
            alter table ${evolved} drop column sample;
            alter table ${evolved} replace partition field bucket(4, grp) with truncate(1, label);
            alter table ${evolved} alter column amount type decimal(20,2);
            alter table ${evolved} set tblproperties ('write.format.default'='parquet');
            insert into ${evolved} (rid, grp, first_sample, label, amount) values
                (5, 2, 12, 'BA', 10000000000.01), (6, null, 10, '', -10000000000.01);
            alter table ${evolved} add column sample int;
            alter table ${evolved} replace partition field truncate(1, label) with grp;
            alter table ${evolved} set tblproperties ('write.format.default'='orc');
            insert into ${evolved} (rid, grp, first_sample, sample, label, amount) values
                (7, 2, 10, 70, 'BB', null), (8, null, 12, 80, 'AB', 1.01);
        """
        def layouts = spark_iceberg("select distinct spec_id, file_format from ${evolved}.files")
        assertEquals(4, layouts.size())
        assertEquals(3, layouts.collect { it[0] }.unique().size())
        assertEquals(["ORC", "PARQUET"], layouts.collect { it[1].toString().toUpperCase() }.unique().sort())
        String fields = "rid, grp, first_sample, sample, label, amount"
        def generations = spark_iceberg("select ${fields} from ${evolved} order by rid")
        sql "refresh catalog ${catalogName}"
        // Use the same unfiltered reference across scanner, TopN and cache settings.
        def compareGenerations = {
            assertSparkDorisResultEquals(generations, sql("select ${fields} from generation_mix order by rid"))
            assertSparkDorisResultEquals(generations.findAll { it[3] != null }.collect { [it[0], it[3]] },
                    sql("select rid, sample from generation_mix where sample is not null order by rid"))
            assertSparkDorisResultEquals(generations.findAll { it[1] == null || it[1] == -1 }.collect { [it[0]] },
                    sql("select rid from generation_mix where grp is null or grp = -1 order by rid"))
            assertSparkDorisResultEquals(generations.findAll { it[5] != null && it[5].abs() > 10000000000L }
                    .collect { [it[0], it[5]] }, sql("""
                select rid, amount from generation_mix
                where amount < -10000000000 or amount > 10000000000 order by rid
            """))
            assertSparkDorisResultEquals(generations.reverse().take(3), sql("""
                select ${fields} from generation_mix order by rid desc limit 3
            """))
        }
        [false, true].each { scanner ->
            sql "set enable_file_scanner_v2 = ${scanner}"
            sql "set topn_lazy_materialization_threshold = 0"
            compareGenerations()
        }
        sql "set topn_lazy_materialization_threshold = 10"
        compareGenerations()
        // Duplicate build keys must not collapse repeated matches in the probe side.
        def joined = generations.collectMany { row ->
            [10, 10, 2147483648L].findAll { it == row[2] }.collect { [row[0], row[1], row[3]] }
        }
        ["OFF", "GLOBAL"].each { mode ->
            sql "set runtime_filter_mode = '${mode}'"
            assertSparkDorisResultEquals(joined, sql("""
                select g.rid, g.grp, g.sample from generation_mix g
                join (select 10 as v union all select 10 union all select 2147483648) k
                on g.first_sample = k.v order by g.rid
            """))
        }
        // All files have IDs. Mapping a previous name onto a different live column must
        // leave data and cached filter results unchanged, even across a metadata-only change.
        spark_iceberg """alter table ${evolved} set tblproperties ('schema.name-mapping.default'=
            '[{"field-id":2,"names":["sample"]},{"field-id":3,"names":["grp"]}]')"""
        sql "refresh table generation_mix"
        sql "set enable_condition_cache = true"
        compareGenerations()
        compareGenerations()
    } finally {
        savedOptions.each { name, value -> sql "set ${name} = '${value}'" }
        sql """drop catalog if exists ${catalogName}"""
    }
}
