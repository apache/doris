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

suite("test_paimon_schema_time_travel_matrix", "p0,external,paimon") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable paimon test")
        return
    }

    def originalPrune = sql("select @@enable_prune_nested_column")[0][0]
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String catalogName = "test_paimon_schema_time_travel_matrix"
    String noCacheCatalogName = "test_paimon_schema_time_travel_matrix_no_cache"
    String dbName = "paimon_schema_time_travel_matrix_db"
    String topTable = "top_timeline"
    String nestedTable = "nested_timeline"
    String pkTable = "pk_dv_timeline"
    String partitionTable = "partition_timeline"
    String rowTrackingTable = "row_tracking_timeline"
    String viewDb = "paimon_scan_options_view_db"
    String historicalView = "historical_top_view"

    def latestSnapshotId = { String tableName ->
        List<List<Object>> rows = spark_paimon """
            SELECT snapshot_id
            FROM paimon.${dbName}.`${tableName}\$snapshots`
            ORDER BY snapshot_id DESC
            LIMIT 1
        """
        assertEquals(1, rows.size())
        return rows[0][0].toString()
    }

    def createTag = { String tableName, String tagName, String snapshotId ->
        spark_paimon """
            CALL paimon.sys.create_tag(
                table => '${dbName}.${tableName}',
                tag => '${tagName}',
                snapshot => ${snapshotId}
            )
        """
    }

    def snapshotCommitTimeMillis = { String tableName, String snapshotId ->
        List<List<Object>> rows = spark_paimon """
            -- Paimon's TIMESTAMP_NTZ commit time is a UTC wall clock; convert it to the
            -- Spark session zone before casting so unix_millis keeps the actual instant.
            SELECT unix_millis(CAST(
                convert_timezone('UTC', current_timezone(), commit_time) AS TIMESTAMP
            ))
            FROM paimon.${dbName}.`${tableName}\$snapshots`
            WHERE snapshot_id = ${snapshotId}
        """
        assertEquals(1, rows.size())
        return rows[0][0].toString()
    }

    def assertUnknownColumn = { String query, String columnName ->
        test {
            sql query
            exception "'${columnName}'"
        }
    }

    sql """drop catalog if exists ${catalogName}"""
    sql """drop catalog if exists ${noCacheCatalogName}"""
    sql """
        CREATE CATALOG ${catalogName} PROPERTIES (
            'type'='paimon',
            'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${externalEnvIp}:${minioPort}',
            's3.access_key'='admin',
            's3.secret_key'='password',
            's3.path.style.access'='true'
        )
    """
    sql """
        CREATE CATALOG ${noCacheCatalogName} PROPERTIES (
            'type'='paimon',
            'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${externalEnvIp}:${minioPort}',
            's3.access_key'='admin',
            's3.secret_key'='password',
            's3.path.style.access'='true',
            'meta.cache.paimon.table.ttl-second'='0'
        )
    """

    try {
        spark_paimon_multi """
            CREATE DATABASE IF NOT EXISTS paimon.${dbName};
            DROP TABLE IF EXISTS paimon.${dbName}.${rowTrackingTable};
            CREATE TABLE paimon.${dbName}.${rowTrackingTable} (
                id INT,
                name STRING
            ) USING paimon
            TBLPROPERTIES (
                'bucket'='-1',
                'row-tracking.enabled'='true'
            );
            INSERT INTO paimon.${dbName}.${rowTrackingTable}
                VALUES (1, 'alpha'), (2, 'beta');
            DROP TABLE IF EXISTS paimon.${dbName}.${topTable};
            CREATE TABLE paimon.${dbName}.${topTable} (
                id INT,
                old_name STRING,
                victim STRING,
                metric INT
            ) USING paimon
            TBLPROPERTIES ('file.format'='parquet');
            INSERT INTO paimon.${dbName}.${topTable}
                VALUES (1, 'alpha', 'old-v1', 10);
        """
        String topCp0 = latestSnapshotId(topTable)
        createTag(topTable, "top_cp0", topCp0)
        spark_paimon """
            CALL paimon.sys.create_branch(
                '${dbName}.${topTable}',
                'top_cp0_branch',
                'top_cp0'
            )
        """
        Thread.sleep(1100)

        // Scenario S01/S02/S03 x T00/T01/T02/T05/T08:
        // add multiple columns and position one AFTER old_name.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${topTable}
                ADD COLUMNS (added STRING AFTER old_name, added_second BIGINT);
            INSERT INTO paimon.${dbName}.${topTable}
                (id, old_name, victim, metric, added, added_second)
                VALUES (2, 'beta', 'old-v2', 20, 'added-v2', 200);
        """
        String topCpAdd = latestSnapshotId(topTable)
        String topCpAddTimeMillis = snapshotCommitTimeMillis(topTable, topCpAdd)
        createTag(topTable, "top_cp_add", topCpAdd)
        Thread.sleep(1100)

        // Scenario S04/S05 x T00-T08:
        // explicit old/new column binding catches rename regressions hidden by SELECT *.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${topTable}
                RENAME COLUMN old_name TO MixedName;
            INSERT INTO paimon.${dbName}.${topTable}
                (id, MixedName, victim, metric, added, added_second)
                VALUES (3, 'gamma', 'old-v3', 30, 'added-v3', 300);
        """
        String topCpRename = latestSnapshotId(topTable)
        createTag(topTable, "top_cp_rename", topCpRename)
        Thread.sleep(1100)

        // Scenario S06 x T00/T01/T02/T05: the dropped field remains available only to old refs.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${topTable} DROP COLUMN victim;
            INSERT INTO paimon.${dbName}.${topTable}
                (id, MixedName, metric, added, added_second)
                VALUES (4, 'delta', 40, 'added-v4', 400);
        """
        String topCpDrop = latestSnapshotId(topTable)
        createTag(topTable, "top_cp_drop", topCpDrop)
        Thread.sleep(1100)

        // Scenario S07 x T00/T01/T02/T05/T12/T13:
        // drop/re-add with a different type creates a new field ID and must not expose old values.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${topTable} ADD COLUMN victim BIGINT;
            INSERT INTO paimon.${dbName}.${topTable}
                (id, MixedName, metric, added, added_second, victim)
                VALUES (5, 'epsilon', 50, 'added-v5', 500, 5000);
        """
        String topCpReadd = latestSnapshotId(topTable)
        createTag(topTable, "top_cp_readd", topCpReadd)
        Thread.sleep(1100)

        // Scenario S08 x T00/T01/T02/T05: compatible INT -> BIGINT promotion.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${topTable} ALTER COLUMN metric TYPE BIGINT;
            INSERT INTO paimon.${dbName}.${topTable}
                (id, MixedName, metric, added, added_second, victim)
                VALUES (6, 'zeta', 6000000000, 'added-v6', 600, 6000);
        """
        String topCpPromote = latestSnapshotId(topTable)
        createTag(topTable, "top_cp_promote", topCpPromote)

        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.${dbName}.stable_events;
            CREATE TABLE paimon.${dbName}.stable_events (
                id INT, events ARRAY<STRUCT<ignored: INT, detail: INT>>
            ) USING paimon;
            INSERT INTO paimon.${dbName}.stable_events VALUES
                (1, array(named_struct('ignored', 0, 'detail', 7))),
                (2, array(named_struct('ignored', 7, 'detail', 0)));

            DROP TABLE IF EXISTS paimon.${dbName}.ordinal_events;
            CREATE TABLE paimon.${dbName}.ordinal_events (
                id INT, events ARRAY<STRUCT<a: INT, b: INT, c: INT>>
            ) USING paimon;
            INSERT INTO paimon.${dbName}.ordinal_events SELECT 1, array(struct(0,7,9));

            DROP TABLE IF EXISTS paimon.${dbName}.shape_history;
            CREATE TABLE paimon.${dbName}.shape_history (
                id INT, events ARRAY<STRUCT<keep: INT, detail: STRUCT<a: INT>>>
            ) USING paimon;
            INSERT INTO paimon.${dbName}.shape_history VALUES
                (1, array(named_struct('keep', 7, 'detail', named_struct('a', 11)),
                          named_struct('keep', 8, 'detail', named_struct('a', 22))));
            ALTER TABLE paimon.${dbName}.shape_history ADD COLUMN events.element.detail.b INT;
            ALTER TABLE paimon.${dbName}.shape_history DROP COLUMN events.element.detail.a;

            DROP TABLE IF EXISTS paimon.${dbName}.pair_history;
            CREATE TABLE paimon.${dbName}.pair_history (
                id INT, m MAP<STRING, STRUCT<keep: INT, detail: STRUCT<a: INT>>>,
                indexed MAP<INT, STRUCT<keep: INT, detail: STRUCT<a: INT>>>
            ) USING paimon;
            INSERT INTO paimon.${dbName}.pair_history VALUES
                (1, map('k', named_struct('keep', 7, 'detail', named_struct('a', 11))),
                    map(7, named_struct('keep', 7, 'detail', named_struct('a', 11))));
            ALTER TABLE paimon.${dbName}.pair_history ADD COLUMN indexed.value.detail.b INT;
            ALTER TABLE paimon.${dbName}.pair_history DROP COLUMN indexed.value.detail.a;
            ALTER TABLE paimon.${dbName}.pair_history ADD COLUMN m.value.detail.b INT;
            ALTER TABLE paimon.${dbName}.pair_history DROP COLUMN m.value.detail.a;

            DROP TABLE IF EXISTS paimon.${dbName}.anchored_history;
            CREATE TABLE paimon.${dbName}.anchored_history (id INT, events ARRAY<STRUCT<a: INT>>)
            USING paimon TBLPROPERTIES ('file.format'='parquet', 'bucket'='-1', 'row-tracking.enabled'='true',
                'data-evolution.enabled'='true', 'data-evolution.nested-field.enabled'='true');
            INSERT INTO paimon.${dbName}.anchored_history VALUES
                (1, array(named_struct('a', 11), named_struct('a', 22)));
            ALTER TABLE paimon.${dbName}.anchored_history ADD COLUMN events.element.b INT;
            ALTER TABLE paimon.${dbName}.anchored_history DROP COLUMN events.element.a;

            DROP TABLE IF EXISTS paimon.${dbName}.cardinality_history;
            CREATE TABLE paimon.${dbName}.cardinality_history (
                payload STRUCT<detail: STRUCT<a: INT>>
            ) USING paimon;
            INSERT INTO paimon.${dbName}.cardinality_history VALUES
                (named_struct('detail', named_struct('a', 11)));
            ALTER TABLE paimon.${dbName}.cardinality_history ADD COLUMN payload.detail.b INT;
            ALTER TABLE paimon.${dbName}.cardinality_history DROP COLUMN payload.detail.a;
            DROP TABLE IF EXISTS paimon.${dbName}.sibling_history;
            CREATE TABLE paimon.${dbName}.sibling_history (
                id INT, payload STRUCT<keep: INT, detail: STRUCT<a: INT>>
            ) USING paimon;
            INSERT INTO paimon.${dbName}.sibling_history VALUES
                (1, named_struct('keep', 7, 'detail', named_struct('a', 11)));
            ALTER TABLE paimon.${dbName}.sibling_history ADD COLUMN payload.detail.b INT;
            ALTER TABLE paimon.${dbName}.sibling_history DROP COLUMN payload.detail.a;
            INSERT INTO paimon.${dbName}.sibling_history VALUES
                (2, named_struct('keep', 8, 'detail', named_struct('b', 12)));

            DROP TABLE IF EXISTS paimon.${dbName}.${nestedTable};
            CREATE TABLE paimon.${dbName}.${nestedTable} (
                id INT,
                payload STRUCT<old_child: INT, keep: INT>,
                attributes MAP<STRING, STRUCT<old_child: INT, keep: INT>>,
                events ARRAY<STRUCT<old_child: INT, keep: INT>>
            ) USING paimon
            TBLPROPERTIES ('file.format'='orc');
            INSERT INTO paimon.${dbName}.${nestedTable} VALUES (
                1,
                named_struct('old_child', 10, 'keep', 11),
                map('a', named_struct('old_child', 20, 'keep', 21)),
                array(named_struct('old_child', 30, 'keep', 31))
            );
        """
        String nestedCp0 = latestSnapshotId(nestedTable)
        createTag(nestedTable, "nested_cp0", nestedCp0)

        // Scenario S09/S14/S15 x T00/T01/T02/T05:
        // add children to STRUCT, MAP value struct and ARRAY element struct.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${nestedTable} ADD COLUMN payload.added_child INT;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                ADD COLUMN attributes.value.added_child INT;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                ADD COLUMN events.element.added_child INT;
            INSERT INTO paimon.${dbName}.${nestedTable} VALUES (
                2,
                named_struct('old_child', 110, 'keep', 111, 'added_child', 112),
                map('a', named_struct('old_child', 120, 'keep', 121, 'added_child', 122)),
                array(named_struct('old_child', 130, 'keep', 131, 'added_child', 132))
            );
        """
        String nestedCpAdd = latestSnapshotId(nestedTable)

        // Scenario S10/S14/S15 x T00/T01/T02/T05: rename every supported nested path.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${nestedTable}
                RENAME COLUMN payload.old_child TO renamed_child;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                RENAME COLUMN attributes.value.old_child TO renamed_child;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                RENAME COLUMN events.element.old_child TO renamed_child;
            INSERT INTO paimon.${dbName}.${nestedTable} VALUES (
                3,
                named_struct('renamed_child', 210, 'keep', 211, 'added_child', 212),
                map('a', named_struct('renamed_child', 220, 'keep', 221, 'added_child', 222)),
                array(named_struct('renamed_child', 230, 'keep', 231, 'added_child', 232))
            );
        """
        String nestedCpRename = latestSnapshotId(nestedTable)
        createTag(nestedTable, "nested_cp_rename", nestedCpRename)

        // Scenario S11/S12/S13 x T00/T01/T02/T05:
        // nested drop/re-add and type promotion preserve field-ID isolation.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${nestedTable} DROP COLUMN payload.renamed_child;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                DROP COLUMN attributes.value.renamed_child;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                DROP COLUMN events.element.renamed_child;
            ALTER TABLE paimon.${dbName}.${nestedTable} ADD COLUMN payload.renamed_child BIGINT;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                ADD COLUMN attributes.value.renamed_child BIGINT;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                ADD COLUMN events.element.renamed_child BIGINT;
            ALTER TABLE paimon.${dbName}.${nestedTable}
                ALTER COLUMN payload.keep TYPE BIGINT;
            INSERT INTO paimon.${dbName}.${nestedTable} VALUES (
                4,
                named_struct('keep', 311, 'added_child', 312, 'renamed_child', 3100),
                map('a', named_struct('keep', 321, 'added_child', 322, 'renamed_child', 3200)),
                array(named_struct('keep', 331, 'added_child', 332, 'renamed_child', 3300))
            );
        """
        String nestedCpReadd = latestSnapshotId(nestedTable)

        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.${dbName}.${pkTable};
            CREATE TABLE paimon.${dbName}.${pkTable} (
                id INT NOT NULL,
                old_name STRING,
                note STRING,
                score INT
            ) USING paimon
            TBLPROPERTIES (
                'bucket'='1',
                'primary-key'='id',
                'file.format'='parquet',
                'deletion-vectors.enabled'='true'
            );
            INSERT INTO paimon.${dbName}.${pkTable} VALUES
                (1, 'alpha', 'old-note-1', 10),
                (2, 'beta', 'old-note-2', 20);
        """
        String pkCp0 = latestSnapshotId(pkTable)
        createTag(pkTable, "pk_cp0", pkCp0)

        // Scenario S01/S04/S18 x TC05:
        // PK remains stable while a non-key field is added/renamed and rows are upserted/deleted.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${pkTable} ADD COLUMN extra STRING;
            ALTER TABLE paimon.${dbName}.${pkTable} RENAME COLUMN old_name TO full_name;
            INSERT INTO paimon.${dbName}.${pkTable}
                (id, full_name, note, score, extra)
                VALUES (1, 'alpha-updated', 'new-note-1', 11, 'extra-1');
            DELETE FROM paimon.${dbName}.${pkTable} WHERE id = 2;
        """
        String pkCpRenameDelete = latestSnapshotId(pkTable)
        createTag(pkTable, "pk_cp_rename_delete", pkCpRenameDelete)

        // Scenario S06/S07/S08/S18 x TC05:
        // drop/re-add and promotion are combined with a later upsert and DV compaction.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${pkTable} DROP COLUMN note;
            ALTER TABLE paimon.${dbName}.${pkTable} ADD COLUMN note BIGINT;
            ALTER TABLE paimon.${dbName}.${pkTable} ALTER COLUMN score TYPE BIGINT;
            INSERT INTO paimon.${dbName}.${pkTable}
                (id, full_name, score, extra, note)
                VALUES (3, 'gamma', 3000000000, 'extra-3', 3000);
        """
        String pkCpReadd = latestSnapshotId(pkTable)
        createTag(pkTable, "pk_cp_readd", pkCpReadd)
        spark_paimon """
            CALL paimon.sys.compact(table => '${dbName}.${pkTable}', compact_strategy => 'full')
        """

        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.${dbName}.${partitionTable};
            CREATE TABLE paimon.${dbName}.${partitionTable} (
                id INT,
                old_partition STRING,
                payload STRING
            ) USING paimon
            PARTITIONED BY (old_partition)
            TBLPROPERTIES ('file.format'='parquet');
            INSERT INTO paimon.${dbName}.${partitionTable}
                VALUES (1, 'p1', 'old'), (2, 'p2', 'old');
        """
        String partitionCp0 = latestSnapshotId(partitionTable)
        createTag(partitionTable, "partition_cp0", partitionCp0)

        // Scenario S16-negative: Paimon must reject partition-column rename atomically.
        String partitionRenameError = null
        try {
            spark_paimon """
                ALTER TABLE paimon.${dbName}.${partitionTable}
                RENAME COLUMN old_partition TO new_partition
            """
        } catch (Exception e) {
            partitionRenameError = e.getMessage()
        }
        assertNotNull(partitionRenameError)
        assertTrue(partitionRenameError.contains("Cannot rename partition column"))

        // Scenario S17 x TC03: rename a payload field while retaining partition pruning.
        spark_paimon_multi """
            ALTER TABLE paimon.${dbName}.${partitionTable}
                RENAME COLUMN payload TO new_payload;
            INSERT INTO paimon.${dbName}.${partitionTable}
                VALUES (3, 'p3', 'new');
        """
        String partitionCpRename = latestSnapshotId(partitionTable)

        sql """switch ${catalogName}"""
        sql """use ${dbName}"""
        sql """refresh catalog ${catalogName}"""

        // row_tracking exposes Paimon-generated hidden columns, so its incremental scan must
        // use Paimon-side JNI semantics.
        sql """set force_jni_scanner=false"""
        String rowTrackingExplain = sql("""
            explain verbose
            select id, name, _ROW_ID, _SEQUENCE_NUMBER
            from ${rowTrackingTable}\$row_tracking
            @incr('startSnapshotId'=0, 'endSnapshotId'=1)
        """).collect { row -> row[0].toString() }.join("\n")
        assertTrue(rowTrackingExplain.contains("paimonNativeReadSplits=0/"),
                "row_tracking incremental scan must not select native Paimon splits")
        assertTrue(rowTrackingExplain.contains("SplitStat [type=JNI"),
                "row_tracking incremental scan must use JNI splits")
        order_qt_row_tracking_first_snapshot_incr """
            select id, name, _ROW_ID, _SEQUENCE_NUMBER
            from ${rowTrackingTable}\$row_tracking
            @incr('startSnapshotId'=0, 'endSnapshotId'=1)
            order by id
        """
        // Scenario TC01: validate latest schema/data, explicit new binding, predicate and aggregate.
        assertEquals([[1, null], [2, null], [3, null], [4, null], [5, 5000L], [6, 6000L]],
                sql("""select id, victim from ${topTable} order by id"""))
        assertEquals([[6, 6000000000L]],
                sql("""select id, metric from ${topTable} where metric > 5000000000"""))
        assertEquals([[6L, 6000000150L]],
                sql("""select count(*), sum(metric) from ${topTable}"""))
        assertUnknownColumn("""select old_name from ${topTable}""", "old_name")

        // Scenario T01/T05/T06/T08: old snapshot/tag/branch uses the old schema.
        List<List<Object>> topCp0Rows = [[1, "alpha", "old-v1", 10]]
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable} for version as of ${topCp0}
            order by id
        """))
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable} for version as of 'top_cp0'
            order by id
        """))
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable}@tag(top_cp0)
            order by id
        """))
        order_qt_options_snapshot_schema """
            select id, old_name, victim, metric
            from ${topTable}@options('scan.snapshot-id'='${topCp0}')
            order by id
        """
        order_qt_options_tag_schema """
            select id, old_name, victim, metric
            from ${topTable}@options('scan.tag-name'='top_cp0')
            order by id
        """
        assertEquals([[1, "alpha", "old-v1", 10], [2, "beta", "old-v2", 20]],
                sql("""
                    select id, old_name, victim, metric
                    from ${topTable}@options(
                        'scan.creation-time-millis'='${topCpAddTimeMillis}'
                    )
                    order by id
                """))
        order_qt_audit_log_options_tag_schema """
            select rowkind, id, old_name, victim, metric
            from ${topTable}\$audit_log@options('scan.tag-name'='top_cp0')
            order by id
        """
        order_qt_options_behavioral_latest_schema """
            select id, MixedName
            from ${topTable}@options('scan.plan-sort-partition'='true')
            order by id
        """
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable}@branch(top_cp0_branch)
            order by id
        """))
        assertUnknownColumn("""
            select MixedName from ${topTable} for version as of ${topCp0}
        """, "MixedName")

        // Scenario T03/T04: time string and epoch millis resolve to the pre-change schema.
        List<List<Object>> cp0TimeRows = sql("""
            select date_format(date_add(commit_time, interval 1 second), '%Y-%m-%d %H:%i:%s'),
                   cast(unix_timestamp(commit_time) * 1000 + 999 as bigint)
            from ${topTable}\$snapshots
            where snapshot_id = ${topCp0}
        """)
        assertEquals(1, cp0TimeRows.size())
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable} for time as of "${cp0TimeRows[0][0]}"
            order by id
        """))
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable} for time as of ${cp0TimeRows[0][1]}
            order by id
        """))

        // Scenario S01-S08: checkpoint projections prove name/type/field-ID isolation.
        assertEquals([[1, "alpha", null], [2, "beta", "added-v2"]],
                sql("""
                    select id, old_name, added
                    from ${topTable} for version as of ${topCpAdd}
                    order by id
                """))
        assertEquals([[1, "alpha"], [2, "beta"], [3, "gamma"]],
                sql("""
                    select id, MixedName
                    from ${topTable} for version as of ${topCpRename}
                    where metric >= 10
                    order by id
                """))
        assertUnknownColumn("""
            select old_name from ${topTable} for version as of ${topCpRename}
        """, "old_name")
        assertUnknownColumn("""
            select victim from ${topTable} for version as of ${topCpDrop}
        """, "victim")
        assertEquals([[1, null], [2, null], [3, null], [4, null], [5, 5000L]],
                sql("""
                    select id, victim
                    from ${topTable} for version as of ${topCpReadd}
                    order by id
                """))
        assertEquals([[6, 6000000000L]],
                sql("""
                    select id, metric
                    from ${topTable} for version as of ${topCpPromote}
                    where metric > 5000000000
                """))

        // Scenario TC02: nested refs validate STRUCT/MAP/ARRAY projection and predicate.
        assertEquals([[1, 10, 20, 30]],
                sql("""
                    select id, payload.old_child,
                           element_at(attributes, 'a').old_child,
                           events[1].old_child
                    from ${nestedTable} for version as of ${nestedCp0}
                    where payload.old_child = 10
                """))
        order_qt_nested_options_snapshot_schema """
            select id, payload.old_child,
                   element_at(attributes, 'a').old_child,
                   events[1].old_child
            from ${nestedTable}@options('scan.snapshot-id'='${nestedCp0}')
            where payload.old_child = 10
        """
        assertEquals([[1, null, null, null], [2, 112, 122, 132]],
                sql("""
                    select id, payload.added_child,
                           element_at(attributes, 'a').added_child,
                           events[1].added_child
                    from ${nestedTable} for version as of ${nestedCpAdd}
                    order by id
                """))
        assertEquals([[1, 10, 20, 30], [2, 110, 120, 130], [3, 210, 220, 230]],
                sql("""
                    select id, payload.renamed_child,
                           element_at(attributes, 'a').renamed_child,
                           events[1].renamed_child
                    from ${nestedTable} for version as of 'nested_cp_rename'
                    order by id
                """))
        assertUnknownColumn("""
            select payload.old_child
            from ${nestedTable} for version as of ${nestedCpRename}
        """, "old_child")
        assertEquals([[1, null], [2, null], [3, null], [4, 3100L]],
                sql("""
                    select id, payload.renamed_child
                    from ${nestedTable} for version as of ${nestedCpReadd}
                    order by id
                """))

        // Scenario TC05/S18: PK upsert/delete/DV results remain correct at old and new refs.
        assertEquals([[1, "alpha", "old-note-1", 10], [2, "beta", "old-note-2", 20]],
                sql("""
                    select id, old_name, note, score
                    from ${pkTable} for version as of 'pk_cp0'
                    order by id
                """))
        assertEquals([[1, "alpha-updated", "new-note-1", 11, "extra-1"]],
                sql("""
                    select id, full_name, note, score, extra
                    from ${pkTable} for version as of ${pkCpRenameDelete}
                    order by id
                """))
        assertEquals([[1, "alpha-updated", null], [3, "gamma", 3000L]],
                sql("""
                    select id, full_name, note
                    from ${pkTable} for version as of ${pkCpReadd}
                    order by id
                """))
        assertUnknownColumn("""
            select old_name from ${pkTable} for version as of ${pkCpRenameDelete}
        """, "old_name")

        // Scenario T14: incremental reads crossing a rename checkpoint bind the end schema.
        String incrementalQuery = """
            select id, full_name, score
            from ${pkTable}@incr(
                'startSnapshotId'='${pkCp0}',
                'endSnapshotId'='${pkCpRenameDelete}'
            )
            order by id, full_name, score
        """
        sql """set force_jni_scanner=true"""
        def incrementalJni = sql(incrementalQuery)
        sql """set force_jni_scanner=false"""
        // Reader parity alone cannot detect a rename bound to the wrong snapshot by every reader.
        assertTrue(incrementalJni.any { it == [1, "alpha-updated", 11] })
        // A widened physical read must not make an unused sibling part of the SQL projection.
        def originalRules = sql("select @@disable_nereids_rules")[0][0]
        try {
            // Disabling the optimization must not discard the connector's logical projection.
            sql "set disable_nereids_rules='NESTED_COLUMN_PRUNING'"
            checkPaimonReaders { check ->
                check("select payload.keep from sibling_history order by id", [[7],[8]])
            }
        } finally {
            sql "set disable_nereids_rules='${originalRules}'"
        }
        [true, false].each { prune ->
            sql "set enable_prune_nested_column=${prune}"
            checkPaimonReaders { check ->
                check("""select if(u.payload is null,1,0) from
                        (select payload from sibling_history union all select payload from sibling_history) u""",
                        [[0],[0],[0],[0]])
                check("""select size(array_repeat(payload.detail,2)), map_size(map(1,payload.detail)),
                        struct_element(named_struct('x',payload.keep,'y',payload.detail),'x')
                        from sibling_history order by id""", [[2,1,7],[2,1,8]])
                check("""select size(cast(events as array<struct<keep:bigint,detail:struct<b:int>>>)),
                        size(array_map(x -> x,events)), size(array_map(x -> 1,array_map(y -> 1,events)))
                        from shape_history""", [[2,2,2]])
                check("""select id,size(array_repeat(v,id)) from
                        (select payload.detail.b v,id from sibling_history union all
                         select payload.detail.b v,id from sibling_history) u order by id""", [[1,1],[1,1],[2,2],[2,2]])
                check("""select struct_element(any_value(payload),'keep') from sibling_history where id=1""", [[7]])
                check("""select struct_element(first_value(payload) over (order by id),'keep')
                        from sibling_history order by id""", [[7],[7]])
                check("select size(array_agg(payload)), size(collect_list(payload)) from sibling_history", [[2L,2L]])
                check("""select struct_element(try_cast(payload as struct<keep:bigint,detail:struct<b:int>>),'keep')
                        from sibling_history order by id""", [[7L],[8L]])
                // A discarded lookup still evaluates its index, but a copied index cannot change the length.
                check("""select size(array_repeat(element_at([10,20],payload.detail.b),id)),
                        size(array_repeat(element_at(map(1,10),payload.detail.b),id))
                        from sibling_history order by id""", [[1,1],[2,2]])
                check("""select size(array_repeat(cast(payload as struct<keep:bigint,detail:struct<b:int>>),id)),
                        size(array_repeat(try_cast(payload as struct<keep:smallint,detail:struct<b:int>>),id))
                        from sibling_history order by id""", [[1,1],[2,2]])
                check("""select size(array_repeat(if(id=1,payload,null),id)),
                        size(array_repeat(case when id=1 then payload when id=2 then null else payload end,id))
                        from sibling_history order by id""", [[1,1],[2,2]])
                check("""select size(array_repeat(array_repeat(struct_element(payload,'detail'),1),2))
                        from sibling_history order by id""", [[2],[2]])
                test {
                    sql """select count(map_contains_key(indexed,
                            if(assert_true(indexed[7].detail is null,'unexpected detail'),7,8))) from pair_history"""
                    exception "no common child"
                }
                check("""select id,size(array_agg(payload)) from sibling_history
                        group by grouping sets ((id),()) order by id nulls last""", [[1,1],[2,1],[null,2]])
                check("""with recursive r(n,p) as (select id,payload from sibling_history union all
                        select cast(n+1 as int),p from r where n<2)
                        select n,struct_element(p,'keep') k from r order by n,k""", [[1,7],[2,7],[2,8]])
                check("""with recursive r(n,p) as (select id,payload from sibling_history union all
                        select cast(n+1 as int),p from r where n<2 and struct_element(p,'keep')=7)
                        select 1 from r""", [[1],[1],[1]])
                check("""with recursive r(n,p,q) as (
                        select id,payload,if(id=1,payload,null) from sibling_history union all
                        select cast(n+1 as int),q,p from r where n<2)
                        select n,struct_element(p,'keep') k from r order by n,k""", [[1,7],[2,7],[2,8]])
                check("""select size(array_repeat(lag(id,1,payload.detail.b) over (order by id),id))
                        from sibling_history order by id""", [[1],[2]])
                check("select map_size(map_agg(id,payload)) from sibling_history", [[2]])
                check("select size(nullable(events)),size(non_nullable(events)) from shape_history", [[2,2]])
                check("select size(cast(events as array<string>)) from shape_history", [[2]])
                check("select size(array_sort(events)),size(array_reverse_sort(events)) from shape_history", [[2,2]])
                check("""select size(array_sort((x,y) -> 0, array_split(events,[false,true])))
                        from shape_history""", [[2]])
                check("select array_map(x -> size(array_repeat(x,2)),events)[1] from shape_history", [[2]])
                check("select size(array_map(x -> named_struct('item',x),events)) from shape_history", [[2]])
                test {
                    sql """select size(array_repeat(assert_true(events[1].detail is null,'unexpected detail'),2))
                            from shape_history"""
                    exception "no common child"
                }
                check("""select /*+ SET_VAR(disable_nereids_expression_rules='NORMALIZE_ELEMENT_AT') */ id
                        from ordinal_events inner join unnest(events) as x(e)
                        on struct_element(e,2)=7 and struct_element(e,'c')=9""", [[1]])
                check("select count(payload) from sibling_history", [[2]])
                check('select 1 from cardinality_history$ro', [[1]])
                check("""select size(events), if(events[1] is null,1,0), events[1].b,
                                if(events[2] is null,1,0), events[2].b from anchored_history""",
                        [[2,0,null,0,null]], ["parquet"], ["rust"])
                check("select count(events[1]), count(size(events)) from shape_history", [[1,1]])
                check("""select map_size(converted), cast(map_keys(converted)[1] as int),
                        struct_element(map_values(converted)[1],'keep')
                        from (select cast(indexed as map<boolean,struct<keep:int,detail:struct<b:int>>>) converted
                              from pair_history) t""", [[1,1,7]])
                check("""select map_keys(cast(indexed as map<bigint,struct<keep:int,detail:struct<b:int>>>))[1]
                        from pair_history""", [[7]])
                check("select count(map_size(m)) from pair_history", [[1]])
                check("select array_enumerate(events)[2] from shape_history", [[2]])
                check("""select size(array_zip(events,events)), size(array_split(events,[false,true])),
                        size(map_from_arrays([10,20],events)) from shape_history""", [[2,2,2]])
                // Project through constructed containers without requesting the replaced detail field.
                check("""select size(array_split(events,[false,true])[1]),
                        map_keys(map_from_arrays([10,20],events))[1],
                        struct_element(struct_element(array_zip(events,events)[1],'col1'),'keep')
                        from shape_history""", [[1,10,7]])
                check("""select size(array_flatten(events)), size(array_pushback(events,events[1])),
                        size(array_pushfront(events,events[1])), size(array_repeat(events[1],2)),
                        size(array_with_constant(2,events[1])), map_size(map(10,events[1]))
                        from shape_history""", [[2,3,3,2,2,1]])
                check("""select map_size(map_filter(m,[true])), map_size(map_from_entries(map_entries(m))),
                        map_size(deduplicate_map(m)) from pair_history""", [[1,1,1]])
                check("""select struct_element(element_at(cast(m as
                        map<string,struct<renamed:int,detail:struct<b:int>>>),'k'),'renamed')
                        from pair_history""", [[7]])
                check("""select size(cast(events as array<struct<renamed:int,detail:struct<b:int>>>))
                        from shape_history""", [[2]])
                check("""select if(cast(payload as struct<renamed:int,detail:struct<b:int>>) is null,1,0)
                        from sibling_history order by id""", [[0],[0]])
                test {
                    sql """select struct_element(struct_element(array_zip(events,events)[1],'col1'),'detail')
                            from shape_history"""
                    exception "no common child"
                }
                check("""select id from stable_events inner join unnest(events) as x(e)
                        on struct_element(e,'detail')=7""", [[1]])
                check('select size(payload) from cardinality_history$binlog', [[1]])
                check("""select size(reverse(events)), size(array_popback(events)), size(array_popfront(events)),
                        size(array_sortby(events,[2,1])), size(coalesce(events,array_slice(events,1,1))),
                        size(array_concat(events,events)), size(case when id=1 then events else reverse(events) end)
                        from shape_history""", [[2,1,1,2,2,4,2]])
                check("""select size(array_filter(x -> struct_element(x,'keep')=7, events)),
                        size(array_slice(events,1,1)) from shape_history""", [[1,1]])
                check("""select count(map_values(m)), count(map_keys(m)), count(map_entries(m))
                        from pair_history""", [[1,1,1]])
                check("""select size(a), if(a is null,1,0) from
                        (select map_values(m) as a from pair_history) t""", [[1,0]])
                check("""select id from shape_history inner join unnest(events) as x(e)
                        on struct_element(e,'keep')=7""", [[1]])
                check("""select if(pair is null,1,0) from shape_history
                        lateral view explode(events,[10,20]) x as pair""", [[0],[0]])
                check("""select size(array_repeat(pair,2)) from pair_history
                        lateral view explode_map(m) x as pair""", [[2]])
                check("""select size(array_repeat(pair,2)) from shape_history
                        lateral view explode(events,[10,20]) x as pair""", [[2],[2]])
                check("""select if(pair is null,1,0) from pair_history
                        lateral view explode_map(m) x as pair""", [[0]])
                test {
                    sql "select events[1] from shape_history"
                    exception "no common child"
                }
                test {
                    sql """select struct_element(v,'detail') from pair_history
                            lateral view explode_map(m) x as k,v"""
                    exception "no common child"
                }
                ["explode", "explode_outer"].each { generator ->
                    check("select id from shape_history lateral view ${generator}(events) x as e", [[1],[1]])
                }
                check("""select val from shape_history lateral view explode([10,20],events) x as val, ignored
                        order by val""", [[10],[20]])
                test {
                    sql """select id from shape_history inner join unnest(events) as x(e)
                            on struct_element(e,'detail') is null"""
                    exception "no common child"
                }
                check("""select size(array_map(x -> 1,events)), array_map(x -> 1,events)[2]
                        from shape_history""", [[2,1]])
                test {
                    sql "select array_map(x -> struct_element(struct_element(x,'detail'),'b'), events) from shape_history"
                    exception "no common child"
                }
                check("""select struct_element(u.payload,'keep') from
                        (select payload from sibling_history union all select payload from sibling_history) u
                        order by 1""", [[7],[7],[8],[8]])
                test {
                    sql 'select payload[1].detail is null from sibling_history$binlog'
                    exception "no common child"
                }
                ['sibling_history', 'sibling_history$audit_log'].each { source ->
                    check("select payload.keep from ${source} order by id", [[7],[8]])
                    check("select if(payload is null,1,0) from ${source} order by id", [[0],[0]])
                    test {
                        sql "select payload.detail from ${source}"
                        exception "no common child"
                    }
                    test {
                        sql "select payload.keep from ${source} where payload.detail.b is null"
                        exception "no common child"
                    }
                }
            }
        }
        sql "set enable_prune_nested_column=true"
        checkPaimonReaders { check ->
            // Reading only new children must preserve the parent's null flag and collection sizes.
            check("""select id, if(payload is null,1,0), payload.added_child,
                            size(events), events[1].added_child,
                            map_size(attributes), element_at(attributes,'a').added_child
                    from ${nestedTable} for version as of ${nestedCpAdd} order by id""",
                    [[1,0,null,1,null,1,null],[2,0,112,1,132,1,122]])
            check("""select id, size(array_map(x -> struct_element(x,'renamed_child'), events)),
                            map_size(attributes), element_at(attributes,'a').renamed_child
                    from ${nestedTable} for version as of ${nestedCpReadd} order by id""",
                    [[1,1,1,null],[2,1,1,null],[3,1,1,null],[4,1,1,3200]])
            // The two table references have independent schema and pruning decisions.
            check("""select a.id, a.events[1].old_child, size(b.events), b.events[1].added_child
                    from ${nestedTable}@tag(nested_cp0) a join ${nestedTable}@tag(nested_cp_rename) b
                    on a.id=b.id order by a.id""", [[1,30,1,null]])
            check(incrementalQuery, incrementalJni)
            check("select id, old_name, victim, metric from ${topTable}@branch(top_cp0_branch)", topCp0Rows)
            check("select id, old_name, victim, metric from ${topTable}@tag(top_cp0)", topCp0Rows)
            check("""select id, payload.renamed_child, events[1].renamed_child
                    from ${nestedTable} for version as of 'nested_cp_rename'
                    where element_at(attributes, 'a').renamed_child >= 120 order by id""",
                    [[2,110,130],[3,210,230]])
            check("""select id from ${nestedTable} for version as of ${nestedCpReadd}
                    where payload.renamed_child is null order by id""", [[1],[2],[3]])
            check("""select id, old_name, note from ${pkTable} for version as of 'pk_cp0' order by id""",
                    [[1,"alpha","old-note-1"],[2,"beta","old-note-2"]])
            check("select id from ${pkTable} for version as of ${pkCpRenameDelete} where score>=10", [[1]])
            // Compaction must preserve the delete and must not resurrect the dropped note field.
            for (String ref : ["for version as of ${pkCpReadd}", ""]) {
                check("select id,score,note from ${pkTable} ${ref} order by id",
                        [[1,11,null],[3,3000000000L,3000]])
                check("select id from ${pkTable} ${ref} where note is null", [[1]])
                check("select count(*),sum(score) from ${pkTable} ${ref}", [[2,3000000011L]])
            }
        }

        sql "set enable_prune_nested_column=${originalPrune}"

        // Scenario TC03/S16: partition pruning and renamed payloads bind to their own snapshots.
        assertEquals([[1, "p1", "old"], [2, "p2", "old"]],
                sql("""
                    select id, old_partition, payload
                    from ${partitionTable} for version as of ${partitionCp0}
                    where old_partition = 'p1' or old_partition = 'p2'
                    order by id
                """))
        assertEquals([[1, "p1", "old"], [2, "p2", "old"], [3, "p3", "new"]],
                sql("""
                    select id, old_partition, new_payload
                    from ${partitionTable} for version as of ${partitionCpRename}
                    order by id
                """))
        assertUnknownColumn("""
            select new_payload
            from ${partitionTable} for version as of ${partitionCp0}
        """, "new_payload")

        // Scenario TC08/S20: illegal PK/partition changes fail atomically.
        test {
            sql """alter table ${pkTable} drop column id"""
            exception "Cannot drop partition key or primary key"
        }
        test {
            sql """alter table ${partitionTable} drop column old_partition"""
            exception "Cannot drop partition key or primary key"
        }
        assertEquals([[1, "alpha-updated"], [3, "gamma"]],
                sql("""select id, full_name from ${pkTable} order by id"""))
        assertEquals([[1, "p1", "old"], [2, "p2", "old"], [3, "p3", "new"]],
                sql("""select id, old_partition, new_payload from ${partitionTable} order by id"""))

        // OPTIONS must survive CREATE VIEW rewriting, while unsupported consumers fail explicitly.
        sql """create database if not exists internal.${viewDb}"""
        sql """drop view if exists internal.${viewDb}.${historicalView}"""
        sql """
            create view internal.${viewDb}.${historicalView} as
            select id, old_name, victim, metric
            from ${catalogName}.${dbName}.${topTable}
            @options('scan.snapshot-id'='${topCp0}')
        """
        order_qt_create_view_options_schema """
            select id, old_name, victim, metric
            from internal.${viewDb}.${historicalView}
            order by id
        """
        test {
            sql """
                with historical as (
                    select id from ${topTable}
                )
                select * from historical@options('scan.snapshot-id'='${topCp0}')
            """
            exception "Table scan parameters are not supported on CTE references"
        }
        test {
            sql """
                show replica distribution from ${catalogName}.${dbName}.${topTable}
                @options('scan.snapshot-id'='${topCp0}')
            """
            exception "OPTIONS scan params are only supported in query relations"
        }
        test {
            sql """
                select * from ${topTable}@options(
                    'scan.snapshot-id'='${topCp0}',
                    'scan.creation-time-millis'='0'
                )
            """
            exception "Only one Paimon startup position can be specified"
        }
        test {
            sql """
                select * from ${topTable}@options(
                    'scan.mode'='latest',
                    'scan.snapshot-id'='${topCp0}'
                )
            """
            exception "is incompatible with startup position"
        }
        test {
            sql """
                select * from ${topTable}@options('scan.fallback-branch'='archive')
            """
            exception "scan.fallback-branch"
        }

        // Scenario TC09/R13/R17: cache, JNI and CPP paths return the same historical schema/data.
        sql """switch ${noCacheCatalogName}"""
        sql """use ${dbName}"""
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable} for version as of ${topCp0}
            order by id
        """))
        sql """switch ${catalogName}"""
        sql """use ${dbName}"""
        sql """set force_jni_scanner=true"""
        List<List<Object>> forcedJniRows = sql("""
            select id, old_name, victim, metric
            from ${topTable} for version as of ${topCp0}
            order by id
        """)
        sql """set force_jni_scanner=false"""
        List<List<Object>> automaticRows = sql("""
            select id, old_name, victim, metric
            from ${topTable} for version as of ${topCp0}
            order by id
        """)
        assertEquals(forcedJniRows, automaticRows)
        // Schema-selecting OPTIONS retain the requested historical schema under automatic routing.
        List<List<Object>> automaticOptionsRows = sql("""
            select id, old_name, victim, metric
            from ${topTable}@options('scan.snapshot-id'='${topCp0}')
            order by id
        """)
        assertEquals(forcedJniRows, automaticOptionsRows)

        // Scenario T10/T11: retained tags survive expiration; missing refs never fall back to latest.
        spark_paimon """
            ALTER TABLE paimon.${dbName}.${topTable}
            SET TBLPROPERTIES ('snapshot.num-retained.min'='1')
        """
        spark_paimon """
            CALL paimon.sys.expire_snapshots(
                table => '${dbName}.${topTable}',
                retain_max => 1
            )
        """
        sql """refresh table ${topTable}"""
        assertEquals(topCp0Rows, sql("""
            select id, old_name, victim, metric
            from ${topTable} for version as of 'top_cp0'
            order by id
        """))
        test {
            sql """select * from ${topTable} for version as of 9223372036854775807"""
            exception "snapshot"
        }
        test {
            sql """select * from ${topTable} for version as of 'missing_schema_tag'"""
            exception "tag"
        }
    } finally {
        sql "set enable_prune_nested_column=${originalPrune}"
        sql """set force_jni_scanner=false"""
        sql """drop database if exists internal.${viewDb} force"""
        sql """drop catalog if exists ${catalogName}"""
        sql """drop catalog if exists ${noCacheCatalogName}"""
    }
}
