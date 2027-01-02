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

import org.apache.doris.regression.action.ProfileAction

suite("test_paimon_rust_reader_compatibility", "p0,external,paimon,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def endpoint = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("iceberg_minio_port")
    def catalog = "test_paimon_rust_compatibility"
    def database = "test_paimon_rust_compatibility_db"
    def settings = ["enable_paimon_rust_reader", "enable_paimon_rust_writer", "force_jni_scanner",
                    "enable_file_scanner_v2", "enable_profile", "enable_prune_nested_column",
                    "enable_push_down_no_group_agg", "time_zone"]
    def saved = settings.collectEntries { [(it): sql("select @@${it}")[0][0]] }
    sql "DROP CATALOG IF EXISTS ${catalog}"
    sql """CREATE CATALOG ${catalog} PROPERTIES (
        'paimon.allow-unsafe-writes' = 'true',
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'fs.s3.support'='true',
        'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${endpoint}:${port}',
        's3.access_key'='admin', 's3.secret_key'='password',
        's3.region'='us-east-1', 'use_path_style'='true')"""
    sql "SWITCH ${catalog}"
    sql "DROP DATABASE IF EXISTS ${database} FORCE"
    sql "CREATE DATABASE ${database}"
    sql "USE ${database}"
    try (def point = paimonRustReaderPoint(catalog)) {
        sql "set enable_profile=true"
        sql "set time_zone='+00:00'"
        sql "set enable_prune_nested_column=true"
        sql "set enable_file_scanner_v2=true"
        sql "set force_jni_scanner=false"
        def profiles = new ProfileAction(context)
        // Keep NULL and column boundaries distinct while normalizing JDBC numeric widths.
        def cells = { List rows -> rows.collect { row -> row.collect { it?.toString() } } }
        def check = { String query, List expected, boolean rustExpected, boolean forceJni = false ->
            sql "set enable_paimon_rust_reader=false"
            sql "set force_jni_scanner=true"
            def baseline = sql(query)
            assertEquals(cells(expected), cells(baseline), query)
            sql "set enable_paimon_rust_reader=true"
            sql "set force_jni_scanner=${forceJni}"
            def actual = sql(query)
            def queryId = sql("select last_query_id()")[0][0].toString()
            // A scanner can be published before its children; absence is meaningful only at completion.
            def required = ["FileScannerV2", "Profile Completion State: COMPLETE"]
            if (rustExpected) {
                required.add("PaimonRustReader")
            }
            def profile = profiles.getProfile(queryId, required)
            assertEquals(cells(expected), cells(actual), query)
            assertEquals(rustExpected, profile.contains("PaimonRustReader"), query)
            if (forceJni) {
                assertTrue(profile.contains("PaimonJniReadBatchCalls"), query)
            }
            return profile
        }
        def createPk = { String name, String valueColumns, String extra ->
            // Separate commits must remain separate files so the reader performs the merge.
            sql """CREATE TABLE ${name} (id INT NOT NULL, ${valueColumns}) ENGINE=paimon
                PROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'deletion-vectors.enabled'='false' ${extra})"""
        }

        createPk("credential_values", "v INT", "")
        sql "INSERT INTO credential_values VALUES (1,11)"
        check("select id,v from credential_values", [[1,11]], true)
        // The explicit JNI escape hatch takes precedence over the Rust-reader enable flag.
        sql "set force_jni_scanner=true"
        check("select id,v from credential_values", [[1,11]], false, true)
        sql "set force_jni_scanner=false"
        ["'s3.credentials_provider_type'='ANONYMOUS'"].eachWithIndex { extra, index ->
            def crossedCatalog = "${catalog}_credentials_${index}"
            sql "DROP CATALOG IF EXISTS ${crossedCatalog}"
            try (def crossedPoint = paimonRustReaderPoint(crossedCatalog)) {
                // Select S3 explicitly: endpoint guessing would choose MinIO and ignore S3 auth modes.
                // Static keys keep the catalog readable, while the conflicting provider mode must
                // prevent the Rust override from taking effect. Role ARN and session-token conflicts are
                // selector unit tests: on master they change the catalog's effective credentials,
                // so deliberately invalid values cannot form a readable regression fixture.
                sql """CREATE CATALOG ${crossedCatalog} PROPERTIES (
                    'paimon.allow-unsafe-writes' = 'true',
                    'type'='paimon', 'paimon.catalog.type'='filesystem', 'fs.s3.support'='true',
                    'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${endpoint}:${port}',
                    's3.access_key'='admin', 's3.secret_key'='password',
                    's3.region'='us-east-1', 'use_path_style'='true', ${extra})"""
                check("select id,v from ${crossedCatalog}.${database}.credential_values", [[1,11]], false)
            } finally {
                sql "DROP CATALOG IF EXISTS ${crossedCatalog}"
            }
        }

        sql """CREATE TABLE events (id INT, v INT) ENGINE=paimon
            PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
        sql "INSERT INTO events VALUES (1,11)"
        def start = sql("SELECT MAX(snapshot_id) FROM events\$snapshots")[0][0]
        sql "INSERT INTO events VALUES (2,22)"
        def end = sql("SELECT MAX(snapshot_id) FROM events\$snapshots")[0][0]
        sql "INSERT INTO events VALUES (3,33)"
        check("""select id,v from events@incr('startSnapshotId'=${start}, 'endSnapshotId'=${end},
                'incrementalBetweenScanMode'='delta')""", [[2,22]], true)
        check("select id,v from events\$ro order by id", [[1,11],[2,22],[3,33]], true)
        check("select rowkind from events\$audit_log", [["+I"],["+I"],["+I"]], true)

        createPk("audit_values", "v INT, op STRING", ", 'rowkind.field'='op'")
        sql "INSERT INTO audit_values VALUES (1,11,'+I'), (2,22,'+I')"
        sql "INSERT INTO audit_values VALUES (1,33,'+I'), (2,22,'-D')"
        check("select id,v from audit_values", [[1,33]], true)
        check("select rowkind,id,v from audit_values\$audit_log order by id", [["+I",1,33],["-D",2,22]], true)
        check("select id from audit_values\$audit_log where rowkind='-D'", [[2]], true)
        check("select id from audit_values\$audit_log where v=11", [], true)
        check("select id from audit_values\$audit_log where rowkind='-D'", [[2]], false, true)

        ["aggregation", "partial-update"].each { engine ->
            String name = "audit_" + engine.replace('-', '_')
            String sum = engine == "aggregation" ? ", 'fields.v.aggregate-function'='sum'" : ""
            createPk(name, "v INT, op STRING", ", 'merge-engine'='${engine}', 'rowkind.field'='op' ${sum}")
            4.times { sql "INSERT INTO ${name} VALUES (1,1,'+I')" }
            int value = engine == "aggregation" ? 4 : 1
            String audit = "select rowkind,id,v from ${name}\$audit_log order by id"
            check(audit, [["+I",1,value]], true)
            // Only the audit read must preserve this delete without a preceding insert.
            sql "INSERT INTO ${name} VALUES (2,9,'-D')"
            check("select id,v from ${name}", [[1,value]], true)
            check(audit, [["+I",1,value],["-D",2,9]], false)
        }

        sql """CREATE TABLE variant_values (id INT, payload VARIANT) ENGINE=paimon
            PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
        sql """INSERT INTO variant_values VALUES (1,parse_to_variant('{"n":7}')), (2,CAST(NULL AS VARIANT))"""
        check("select id,cast(payload['n'] as int) from variant_values order by id", [[1,7],[2,null]], true)
        check("select id from variant_values where payload is null", [[2]], true)

        ["aggregation", "partial-update"].eachWithIndex { engine, i ->
            def extra = i == 0 ? ", 'fields.v.aggregate-function'='sum'" : ""
            sql """CREATE TABLE mor_${i} (id INT NOT NULL, v INT) ENGINE=paimon
                PROPERTIES ('primary-key'='id','bucket'='1','file.format'='parquet','write-only'='true',
                'merge-engine'='${engine}', 'deletion-vectors.enabled'='true',
                'deletion-vectors.merge-on-read'='true' ${extra})"""
            sql "INSERT INTO mor_${i} VALUES (1,10)"
            sql "INSERT INTO mor_${i} VALUES (1,3)"
            check("select id,v from mor_${i}", [[1,i == 0 ? 13 : 3]], true)
        }

        createPk("branch_values", "v INT", "")
        sql "INSERT INTO branch_values VALUES (1,11)"
        spark_paimon """CALL paimon.sys.create_tag(table => '${database}.branch_values', tag => 'audit_tag')"""
        spark_paimon """CALL paimon.sys.create_branch(table => '${database}.branch_values',
            branch => 'audit', tag => 'audit_tag')"""
        // Master resolves a branch as its own table and binds its latest snapshot. The Rust
        // reader consumes that resolved table and split rather than re-evaluating the selector.
        check("select id,v from branch_values@branch(audit)", [[1,11]], true)

        sql """CREATE TABLE footer_aggregates (v INT NULL) ENGINE=paimon
            PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
        sql "INSERT INTO footer_aggregates VALUES (NULL), (-3), (7), (NULL), (2), (5)"
        def aggregateQueries = [
            ["select count(v) from footer_aggregates", [[4]], "COUNT"],
            ["select min(v), max(v) from footer_aggregates", [[-3,7]], "MINMAX"]]
        def rawRows = { String profile ->
            def values = (profile =~ /RawRowsRead: ([0-9]+)/).collect { it[1] as long }
            assertFalse(values.isEmpty(), "missing Parquet RawRowsRead counter")
            values
        }
        // Rust-enabled scans must retain the native footer aggregate optimization too.
        sql "set force_jni_scanner=false"
        [false, true].each { rust ->
            sql "set enable_paimon_rust_reader=${rust}"
            aggregateQueries.each { entry ->
                [false, true].each { pushdown ->
                    sql "set enable_push_down_no_group_agg=${pushdown}"
                    explain {
                        sql(entry[0])
                        contains "pushdown agg=${pushdown ? entry[2] : 'NONE'}"
                    }
                    assertEquals(cells(entry[1]), cells(sql(entry[0])), entry[0].toString())
                    def queryId = sql("select last_query_id()")[0][0].toString()
                    boolean rustExpected = rust && !pushdown
                    def profile = profiles.getProfile(queryId,
                            ["FileScannerV2", rustExpected ? "PaimonRustReader" : "ParquetReader",
                             "Profile Completion State: COMPLETE"])
                    assertEquals(rustExpected, profile.contains("PaimonRustReader"))
                    if (!rustExpected) {
                        def rows = rawRows(profile)
                        if (pushdown) {
                            assertTrue(rows.every { it == 0 }, "footer aggregate must not read data rows")
                        } else {
                            assertTrue(rows.any { it > 0 }, "full-scan control must read data rows")
                        }
                    }
                }
            }
        }
        sql "set enable_push_down_no_group_agg=true"
        sql "set force_jni_scanner=true"
        // Forced JNI logical splits still return real rows to the upper aggregate.
        aggregateQueries.each { entry -> check(entry[0], entry[1], false, true) }
        sql "set force_jni_scanner=false"

        // Uncompacted primary-key files keep these Java/Rust cast comparisons on logical splits.
        ["DATE", "DATETIME(3)"].eachWithIndex { target, index ->
            def name = "string_to_temporal_${index}"
            createPk(name, "v STRING", "")
            sql "INSERT INTO ${name} VALUES (1,'42'), (2,NULL)"
            check("select id,v from ${name} order by id", [[1,"42"],[2,null]], true)
            // Keep two uncompacted files in the same bucket so schema-evolution reads
            // exercise the logical merge reader rather than the native raw-file shortcut.
            sql "INSERT INTO ${name} VALUES (1,'42')"
            sql "ALTER TABLE ${name} MODIFY COLUMN v ${target} NULL"
            // The historical string is an epoch count in Java, not an Arrow calendar literal.
            check("select id,cast(v as string) from ${name} order by id",
                    [[1,index == 0 ? "1970-02-12" : "1970-01-01 00:00:00.042"],[2,null]], false)
        }
        ["INT", "BIGINT"].each { sourceType ->
            [0, 3, 6].each { precision ->
                def name = "integer_to_timestamp_${sourceType.toLowerCase()}_${precision}"
                createPk(name, "v ${sourceType}", "")
                sql "INSERT INTO ${name} VALUES (1,1700000000), (2,NULL)"
                sql "INSERT INTO ${name} VALUES (1,1700000000)"
                sql "ALTER TABLE ${name} MODIFY COLUMN v DATETIME(${precision}) NULL"
                // All target precisions must interpret the source number as epoch seconds.
                check("select id,date_format(v,'%Y-%m-%d %H:%i:%s') from ${name} order by id",
                        [[1,"2023-11-14 22:13:20"],[2,null]], sourceType == "INT")
            }
        }

        createPk("nested_values", "v STRUCT<a:INT,b:INT>, arr ARRAY<STRUCT<a:INT,b:INT>>, "
                + "m MAP<INT,STRUCT<a:INT,b:INT>>", "")
        // Bracket array literals accept constants only; nested expressions need the array constructor.
        sql """INSERT INTO nested_values VALUES (1, named_struct('a',11,'b',22),
            array(named_struct('a',33,'b',44)), map(1,named_struct('a',55,'b',66)))"""
        check("select id from nested_values", [[1]], true)
        // Distinct siblings expose ordinal decoding of a pruned second child.
        check("select struct_element(v,'b') from nested_values", [[22]], true)
        check("select struct_element(arr[1],'b') from nested_values", [[44]], true)
        check("select struct_element(m[1],'b') from nested_values", [[66]], true)

        sql "INSERT INTO nested_values VALUES (2, NULL, NULL, NULL)"
        def nestedQuery = """select id,struct_element(m[1],'b'),struct_element(v,'b'),
                struct_element(arr[1],'a'),struct_element(v,'a') from nested_values order by id"""
        3.times { check(nestedQuery, [[1,66,22,33,11],[2,null,null,null,null]], true) }
        check(nestedQuery, [[1,66,22,33,11],[2,null,null,null,null]], false, true)

        // An omitted sibling can still be needed for a filter. Compare both pruning modes.
        [false, true].each { prune ->
            sql "set enable_prune_nested_column=${prune}"
            check("""select struct_element(v,'b'),struct_element(arr[1],'b')
                    from nested_values where struct_element(v,'a')=11""", [[22,44]], true)
            check("select id from nested_values where struct_element(m[1],'b') is null", [[2]], true)
        }

        // A filter on stale values must not resurrect an older version of the same key.
        createPk("sequence_values", "v INT, seq INT", ", 'sequence.field'='seq'")
        sql "INSERT INTO sequence_values VALUES (1,10,1), (2,40,4)"
        sql "INSERT INTO sequence_values VALUES (1,20,2), (2,30,3)"
        check("select id,v from sequence_values order by id", [[1,20],[2,40]], true)
        check("select id from sequence_values where v in (10,30)", [], true)
        check("select id from sequence_values where v=40", [[2]], true)

        createPk("patch_values", "a INT, b INT", ", 'merge-engine'='partial-update'")
        sql "INSERT INTO patch_values VALUES (1,11,NULL), (2,NULL,22)"
        sql "INSERT INTO patch_values VALUES (1,NULL,33), (2,44,NULL)"
        check("select id,a,b from patch_values order by id", [[1,11,33],[2,44,22]], true)
        check("select b from patch_values where a=11", [[33]], true)

        // Pin the same committed inputs across all modes including forced JNI with Rust enabled.
        checkPaimonReaders { verify ->
            verify("select id,cast(payload['n'] as int) from variant_values order by id",
                    [[1,7],[2,null]], ["parquet"], ["rust"])
            verify("select id from variant_values where payload is null", [[2]])
            verify("select id from variant_values where cast(payload['n'] as int)=7", [[1]])
            verify("select id,a,b from patch_values order by id", [[1,11,33],[2,44,22]], ["jni"], ["rust"])
            verify("select b from patch_values where a=11", [[33]])
            verify("select id from patch_values where a is null or b is null", [])
            verify("select id,v from sequence_values order by id", [[1,20],[2,40]], ["jni"], ["rust"])
            verify("select v from sequence_values where seq=4", [[40]])
            verify("select id,v from audit_values order by id", [[1,33]])
            verify("select rowkind,id,v from audit_values\$audit_log order by id", [["+I",1,33],["-D",2,22]])
            verify("select id,v from events\$ro order by id", [[1,11],[2,22],[3,33]])
            verify("""select id,v from events@incr('startSnapshotId'=${start}, 'endSnapshotId'=${end},
                    'incrementalBetweenScanMode'='delta')""", [[2,22]])
        }

        // Match map entries by key after reading old files with an evolved sibling column.
        // Checking only the winning value would miss duplicate entries for the same key.
        ["parquet", "orc", "avro"].each { fmt ->
            String name = "map_keys_" + fmt
            spark_paimon_multi """
                CREATE TABLE paimon.${database}.${name}
                    (id INT, labels MAP<STRING,INT>, amounts MAP<DECIMAL(20,3),INT>, w VARCHAR(10))
                USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'file.format'='${fmt}', 'merge-engine'='aggregation',
                    'fields.labels.aggregate-function'='merge_map',
                    'fields.amounts.aggregate-function'='merge_map',
                    'fields.w.aggregate-function'='last_value');
                INSERT INTO paimon.${database}.${name} VALUES
                    (1,map('null',1,'a, b',7),map(12.345,1,-1.000,8),'ab');
                INSERT INTO paimon.${database}.${name} VALUES
                    (1,map('null',2),map(12.345,2),'cd');
            """
            sql "REFRESH DATABASE ${catalog}.${database}"
            sql "ALTER TABLE ${name} MODIFY COLUMN w VARCHAR(3) NULL"
            check("""select map_size(labels),labels['null'],labels['a, b'],
                    map_size(amounts),amounts[cast(12.345 as decimal(20,3))],
                    amounts[cast(-1 as decimal(20,3))],w from ${name}""", [[2,2,7,2,2,8,"cd"]], true)
            check("select id from ${name} where labels['null']=1", [], true)
        }

        // Aggregation and filtering must run in this order even if the key is not projected.
        createPk("mixed_aggregates", "lo INT, hi INT, total BIGINT, flags BOOLEAN, any_flag BOOLEAN",
                ", 'merge-engine'='aggregation', 'fields.lo.aggregate-function'='min', " +
                "'fields.hi.aggregate-function'='max', 'fields.total.aggregate-function'='sum', " +
                "'fields.flags.aggregate-function'='bool_and', 'fields.any_flag.aggregate-function'='bool_or'")
        sql "INSERT INTO mixed_aggregates VALUES (1,7,8,11,true,false)"
        sql "INSERT INTO mixed_aggregates VALUES (1,5,6,22,false,true)"
        check("""select lo,hi,cast(flags as int),cast(any_flag as int)
                from mixed_aggregates where total=33""", [[5,8,0,1]], true)

        createPk("narrow_values", "v BIGINT NULL", "")
        sql "INSERT INTO narrow_values VALUES (1,383), (2,-129), (3,NULL)"
        check("select id,v from narrow_values order by id", [[1,383],[2,-129],[3,null]], true)
        sql "INSERT INTO narrow_values VALUES (1,383)"
        sql "ALTER TABLE narrow_values MODIFY COLUMN v TINYINT NULL"
        check("select id,v from narrow_values order by id", [[1,127],[2,127],[3,null]], true)
        // A narrowing predicate must also be evaluated after the Java-compatible cast.
        check("select id,v from narrow_values where v=127 order by id", [[1,127],[2,127]], true)

        // The old file range excludes 127. Only 383 maps to it after the narrowing cast.
        sql """CREATE TABLE narrow_append (id INT, v BIGINT NULL) ENGINE=paimon
                PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
        sql "INSERT INTO narrow_append VALUES (1,382), (2,383)"
        assertEquals(1L, sql("SELECT COUNT(*) FROM narrow_append\$files")[0][0] as long)
        sql "ALTER TABLE narrow_append MODIFY COLUMN v TINYINT NULL"
        def narrowProfile = check("select id,v from narrow_append where v=127",
                sql("SELECT 2, CAST(127 AS TINYINT)"), true)
        // Residual filtering alone would hide an incorrectly converted or dropped Rust predicate.
        assertTrue((narrowProfile =~ /RustPredicatesApplied:\s*[1-9]/).find(), narrowProfile)

        ["sum", "product"].each { function ->
            def name = "checked_${function}"
            createPk(name, "v INT", ", 'merge-engine'='aggregation', "
                    + "'fields.v.aggregate-function'='${function}', 'fields.v.${function}.fail-on-overflow'='true'")
            // Prove the checked merge runs in Rust before adding an overflowing third run.
            sql "INSERT INTO ${name} VALUES (1,1073741824)"
            sql "INSERT INTO ${name} VALUES (1,1)"
            def expected = sql(function == "sum" ? "SELECT 1073741824 + 1" : "SELECT 1073741824 * 1")
            check("select v from ${name}", expected, true)
            sql "INSERT INTO ${name} VALUES (1,1073741824)"
            test {
                sql "select v from ${name}"
                exception "Aggregate function '${function}' overflowed on field 'v'"
            }
            // A failed merge must leave the session usable for another scan with the same reader.
            check("select id,v from sequence_values order by id", [[1,20],[2,40]], true)
        }

        def integerCases = [
            ["TINYINT", "127", "1", "-128", "64", "2", "-128"],
            ["SMALLINT", "32767", "1", "-32768", "16384", "2", "-32768"],
            ["INT", "2147483647", "1", "-2147483648", "1073741824", "2", "-2147483648"],
            ["BIGINT", "9223372036854775807", "1", "-9223372036854775808",
                "4611686018427387904", "2", "-9223372036854775808"]]
        integerCases.eachWithIndex { c, index ->
            ["sum", "product"].each { function ->
                def name = "integer_${function}_${index}"
                int offset = function == "sum" ? 1 : 4
                createPk(name, "v ${c[0]}", ", 'merge-engine'='aggregation', "
                        + "'fields.v.aggregate-function'='${function}'")
                sql "INSERT INTO ${name} VALUES (1,${c[offset]})"
                sql "INSERT INTO ${name} VALUES (1,${c[offset+1]})"
                check("select cast(v as string) from ${name}", [[c[offset+2]]], true)
            }
        }
        createPk("decimal_sum", "v DECIMAL(2,0)", ", 'merge-engine'='aggregation', "
                + "'fields.v.aggregate-function'='sum'")
        [99, 1, -1].each { sql "INSERT INTO decimal_sum VALUES (1,${it})" }
        check("select cast(v as string) from decimal_sum", [["99"]], false)

        createPk("collected_values", "v ARRAY<INT>", ", 'merge-engine'='aggregation', "
                + "'fields.v.aggregate-function'='collect'")
        sql "INSERT INTO collected_values VALUES (1,[11])"
        sql "INSERT INTO collected_values VALUES (1,[22])"
        check("select element_at(array_sort(v),1), element_at(array_sort(v),2) from collected_values",
                [[11,22]], true)

        // Use Java to produce distinct writer sequences and keep every commit as a separate run.
        sql "set enable_paimon_rust_writer=false"
        // A losing value must not be parsed before resolving the primary key.
        createPk("overwritten_text", "v STRING", "")
        sql "INSERT INTO overwritten_text VALUES (1,'bad')"
        sql "INSERT INTO overwritten_text VALUES (1,'42')"
        sql "ALTER TABLE overwritten_text MODIFY COLUMN v INT NULL"
        check("select id,v from overwritten_text", [[1,42]], false)

        createPk("partial_before", "v INT, rk STRING", ", 'merge-engine'='partial-update', "
                + "'partial-update.remove-record-on-delete'='true', 'rowkind.field'='rk'")
        (1..4).each { n -> sql "INSERT INTO partial_before VALUES (1,${n},'+I')" }
        sql "INSERT INTO partial_before VALUES (1,4,'-U')"
        check("select id,v from partial_before", [[1,4]], false)

        createPk("snapshot_ordered", "v INT", ", 'sequence.snapshot-ordering'='true'")
        sql """INSERT INTO snapshot_ordered SELECT CAST(number AS INT), 1 FROM numbers("number"="1024")"""
        sql "INSERT INTO snapshot_ordered VALUES (1023,2)"
        check("select v from snapshot_ordered where id=1023", [[2]], false)

        createPk("limited_collect", "v ARRAY<INT>", ", 'merge-engine'='aggregation', "
                + "'fields.v.aggregate-function'='collect', 'fields.v.count-limit'='2'")
        createPk("grouped_collect", "v ARRAY<INT>, seq INT", ", 'merge-engine'='partial-update', "
                + "'fields.v.aggregate-function'='collect', 'fields.seq.sequence-group'='v'")
        (1..5).each { n ->
            sql "INSERT INTO limited_collect VALUES (1,[${n}])"
            sql "INSERT INTO grouped_collect VALUES (1,[${n}],${6-n})"
        }
        check("select size(v), v[1], v[5] from limited_collect", [[5,1,5]], false)
        check("select v[1] from grouped_collect", [[1]], false)

        ["'fields.sb,sa.sequence-group'='b'",
         "'fields.sb.sequence-group'='b', 'fields.sa.sequence-group.sort-order'='descending'"].eachWithIndex {
                group, index ->
            def name = "sequence_groups_${index}"
            createPk(name, "a INT, b INT, sa INT, sb INT",
                    ", 'merge-engine'='partial-update', 'fields.sa.sequence-group'='a', ${group}")
            (1..5).each { n -> sql "INSERT INTO ${name} VALUES (1,${10*n},${20*n},${n},${n})" }
            check("select a,b from ${name}", [[50,100]], false)
        }
        sql "set enable_paimon_rust_writer=${saved.enable_paimon_rust_writer}"

        // Safe single-file merge engines remain positive controls for the Rust route.
        ["deduplicate", "first-row"].eachWithIndex { engine, index ->
            def name = "single_file_merge_${index}"
            createPk(name, "v INT", ", 'merge-engine'='${engine}'")
            sql "INSERT INTO ${name} VALUES (1,11)"
            if (engine == "first-row") {
                // Paimon hides first-row level-0 files until compaction has deduplicated them.
                spark_paimon """CALL paimon.sys.compact(
                    table => '${database}.${name}', compact_strategy => 'full')"""
            }
            check("select id,v from ${name} order by id", [[1,11]], true)
        }

        for (String fmt : ["parquet", "orc", "avro"]) {
            String name = "first_history_${fmt}"
            spark_paimon_multi """
                CREATE TABLE paimon.${database}.${name} (id INT, v INT)
                    USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='${fmt}',
                        'merge-engine'='first-row', 'deletion-vectors.enabled'='false');
                INSERT INTO paimon.${database}.${name} VALUES (1,10),(2,NULL);
                INSERT INTO paimon.${database}.${name} VALUES (1,11),(2,20);
                ALTER TABLE paimon.${database}.${name} ALTER COLUMN v TYPE BIGINT;
                ALTER TABLE paimon.${database}.${name} ADD COLUMN added INT;
                INSERT INTO paimon.${database}.${name} VALUES (1,12,1),(3,4294967297,3);
                CALL paimon.sys.compact(table => '${database}.${name}', compact_strategy => 'full');
            """
            check("select id,v,added from ${name} order by id", [[1,10,null],[2,null,null],[3,4294967297L,3]], true)
            check("select id from ${name} where v is null or added=3 order by id", [[2],[3]], true)
        }

        createPk("supported_sum", "v DOUBLE", ", 'merge-engine'='aggregation', "
                + "'fields.v.aggregate-function'='sum'")
        sql "INSERT INTO supported_sum VALUES (1,10.0)"
        // A single physical file can contain multiple versions from older Rust writers.
        check("select v from supported_sum", [[10.0]], true)
        sql "INSERT INTO supported_sum VALUES (1,3.0)"
        check("select v from supported_sum", [[13.0]], true)

        [false, true].each { decimal ->
            [false, true].each { override ->
                def name = "partial_default_${decimal}_${override}"
                def type = decimal ? "DECIMAL(2,0)" : "TINYINT"
                def first = decimal ? 99 : 127
                // Keep the trailing operator so Groovy continues the assignment across lines.
                def extra = ", 'merge-engine'='partial-update', 'fields.seq.sequence-group'='v', " +
                        "'fields.default-aggregate-function'='sum'"
                if (override) {
                    extra += ", 'fields.v.aggregate-function'='max'"
                }
                createPk(name, "v ${type}, seq INT", extra)
                sql "INSERT INTO ${name} VALUES (1,${first},1)"
                // Compact decimal sums still need Java unless the field overrides the default.
                check("select cast(v as string) from ${name}", [[first.toString()]], !decimal || override)
                sql "INSERT INTO ${name} VALUES (1,1,2)"
                if (decimal) {
                    sql "INSERT INTO ${name} VALUES (1,-1,3)"
                }
                def expected = decimal ? "99" : override ? "127" : "-128"
                check("select cast(v as string) from ${name}", [[expected]], !decimal || override)
            }
        }

        ["aggregation", "partial-update"].eachWithIndex { engine, index ->
            def name = "unused_default_${index}"
            def extra = ", 'merge-engine'='${engine}', 'fields.default-aggregate-function'='collect', " +
                    "'fields.v.aggregate-function'='max'"
            boolean partial = engine == "partial-update"
            if (partial) {
                extra += ", 'fields.seq.sequence-group'='v'"
            }
            createPk(name, partial ? "v INT, seq INT" : "v INT", extra)
            sql "INSERT INTO ${name} VALUES (1,7${partial ? ',1' : ''})"
            // A field override can leave the default collect function unused.
            check("select v from ${name}", [[7]], true)
        }

        createPk("merge_limit", "v INT", ", 'merge-engine'='aggregation', "
                + "'fields.v.aggregate-function'='sum', 'read.batch-size'='1'")
        (1..5).each { n ->
            sql "INSERT INTO merge_limit VALUES (1,1)"
            check("select v from merge_limit", [[n]], true)
        }

        // Cross the old 1,024-row threshold with overlapping keys.
        [512, 513].each { second ->
            def name = "merge_rows_${second}"
            createPk(name, "v INT", "")
            sql "INSERT INTO ${name} SELECT number, 1 FROM numbers('number'='512')"
            sql "INSERT INTO ${name} SELECT number, 2 FROM numbers('number'='${second}')"
            check("select count(*),sum(v) from ${name} where v>0", [[second,2*second]], true)
        }
        // Cross 1 MiB with only two versions of one key.
        createPk("merge_bytes", "v STRING", ", 'file.compression'='uncompressed'")
        ["x","y"].each { value ->
            sql "INSERT INTO merge_bytes SELECT 1, repeat('${value}',600000)"
        }
        check("select length(v),left(v,1) from merge_bytes", [[600000,"y"]], true)

        createPk("insert_only_runs", "v STRING", ", 'read.batch-size'='1'")
        3.times { run ->
            sql """INSERT INTO insert_only_runs
                SELECT number, concat('${run}', repeat('x',4096)) FROM numbers('number'='1025')"""
        }
        // Filter only after the three overlapping runs have been reconciled.
        check("select count(*), min(length(v)), max(length(v)) from insert_only_runs "
                + "where substring(v,1,1)='2'", [[1025,4097,4097]], true)

        createPk("retract_sum", "v DOUBLE, kind STRING", ", 'merge-engine'='aggregation', "
                + "'fields.v.aggregate-function'='sum', 'rowkind.field'='kind'")
        sql "INSERT INTO retract_sum VALUES (1,10.0,'+I')"
        sql "INSERT INTO retract_sum VALUES (1,3.0,'-D')"
        check("select id,v from retract_sum", [[1,7.0]], true)
        // The same sum must survive the transition to JNI beyond the original four files.
        3.times { sql "INSERT INTO retract_sum VALUES (1,0.0,'+I')" }
        check("select id,v from retract_sum", [[1,7.0]], false)

        // A live key before a long run of deletes can pin decoded batches in the current Rust SDK.
        createPk("deleted_prefix", "v STRING, kind STRING", ", 'rowkind.field'='kind'")
        sql """INSERT INTO deleted_prefix SELECT number, repeat('x',128), '+I'
            FROM numbers('number'='4096')"""
        sql """INSERT INTO deleted_prefix SELECT number, repeat('x',128), '-D'
            FROM numbers('number'='4096')"""
        // A scan-producing predicate avoids metadata COUNT shortcuts for an empty result.
        check("select id from deleted_prefix where v is not null", [], false)
        createPk("sparse_prefix", "v STRING, kind STRING", ", 'rowkind.field'='kind'")
        sql """INSERT INTO sparse_prefix SELECT number, repeat('x',128), '+I'
            FROM numbers('number'='4097')"""
        sql """INSERT INTO sparse_prefix SELECT number, repeat('x',128), '-D'
            FROM numbers('number'='4096')"""
        check("select id from sparse_prefix order by id", [[4096]], false)
        sql "INSERT INTO sparse_prefix VALUES (-1,'live','+I')"
        check("select id from sparse_prefix order by id", [[-1],[4096]], false)

        // Each key spans seven files. The sixth version survives a NULL only for partial update,
        // while aggregation must include values from both sides of the schema change.
        sql "set enable_push_down_no_group_agg=false"
        ["deduplicate", "partial-update", "aggregation"].each { engine ->
            String name = "evolved_${engine.replace('-', '_')}"
            String sum = engine == "aggregation" ? ", 'fields.v.aggregate-function'='sum'" : ""
            createPk(name, "v INT NULL", ", 'merge-engine'='${engine}', 'read.batch-size'='7' ${sum}")
            (1..7).each { run ->
                if (run == 5) {
                    sql "ALTER TABLE ${name} MODIFY COLUMN v BIGINT NULL"
                }
                String value = run == 7 ? "if(number % 2 = 0, null, 7)" : "${run}"
                sql """INSERT INTO ${name} SELECT number,${value} FROM numbers('number'='257')"""
            }
            def even = engine == "aggregation" ? 21 : (engine == "partial-update" ? 6 : null)
            def odd = engine == "aggregation" ? 28 : 7
            check("select id,v from ${name} where id in (0,1,255,256) order by id",
                    [[0,even],[1,odd],[255,odd],[256,even]], true)
            check("select min(id),max(id),count(*) from ${name} where v=${odd}", [[1,255,128]], true)
            check("select id from ${name} where v in (1,2,3,4,5)", [], true)
            check("select count(*),count(v),sum(v) from ${name}",
                    [[257,even == null ? 128 : 257,128 * odd + 129 * (even ?: 0)]], true)
            check("select v,count(*) from ${name} group by v order by v nulls first",
                    [[even,129],[odd,128]], true)
        }

        createPk("merge_history", "v VARCHAR(10), kind STRING", ", 'rowkind.field'='kind', 'read.batch-size'='7'")
        ["aaa", "bbb", "ccc"].each { prefix ->
            sql """INSERT INTO merge_history SELECT number, concat('${prefix}', cast(number as string)), '+I'
                FROM numbers('number'='513')"""
        }
        sql "ALTER TABLE merge_history MODIFY COLUMN v VARCHAR(3) NULL"
        check("select v,count(*) from merge_history group by v", [["ccc",513]], true)
        sql "INSERT INTO merge_history VALUES (0,NULL,'-D'), (1,NULL,'+I')"
        sql "INSERT INTO merge_history VALUES (0,'new','+I')"
        sql "INSERT INTO merge_history VALUES (512,NULL,'-D')"
        2.times {
            check("select v,count(*) from merge_history group by v order by v nulls first",
                    [[null,1],["ccc",510],["new",1]], false)
            check("select min(id),max(id),count(*) from merge_history where v='ccc'", [[2,511,510]], false)
        }

        // The merge limits count physical rows including the losing version. The
        // three partitions straddle the limit by exactly one row in the same scan.
        ["parquet", "orc", "avro", "row"].each { fmt ->
            [false, true].each { retract ->
                int limit = retract ? 1024 : 65536
                String name = "merge_boundary_${fmt}_${limit}"
                String table = "paimon.${database}.${name}"
                spark_paimon_multi """
                    CREATE TABLE ${table} (id BIGINT, v INT, op STRING, pt INT)
                    USING paimon PARTITIONED BY (pt) TBLPROPERTIES (
                        'primary-key'='pt,id', 'bucket'='1', 'file.format'='${fmt}',
                        'write-only'='true', 'deletion-vectors.enabled'='false', 'rowkind.field'='op');
                    INSERT INTO ${table} SELECT id,1,'+I',pt FROM range(${limit})
                        CROSS JOIN VALUES (0),(1),(2) AS parts(pt) WHERE id < ${limit}-2+pt;
                    INSERT INTO ${table} VALUES (0,7,'${retract ? '-D' : '+I'}',0),
                        (0,7,'${retract ? '-D' : '+I'}',1),(0,7,'${retract ? '-D' : '+I'}',2);
                """
                sql "REFRESH DATABASE ${catalog}.${database}"
                def expected = (0..2).collect { pt ->
                    long count = limit - 2 + pt
                    [pt,count - (retract ? 1 : 0),count * (count - 1) / 2 as long,count + (retract ? -1 : 6)]
                }
                // Compare each side of the cutoff independently. Seeing both counters in
                // the combined profile alone would also accept reversed routing.
                String query = "SELECT pt,count(*),sum(id),sum(v) FROM ${name}"
                checkPaimonReaders { read ->
                    [0,1,2].each { pt ->
                        read("${query} WHERE pt=${pt} GROUP BY pt", [expected[pt]], ["jni"],
                                pt == 2 ? ["jni"] : ["rust"])
                    }
                    read("${query} GROUP BY pt ORDER BY pt", expected, ["jni"], ["rust","jni"])
                    read("SELECT pt,v FROM ${name} WHERE id=0 ORDER BY pt",
                            retract ? [] : [[0,7],[1,7],[2,7]])
                    read("SELECT pt FROM ${name} WHERE id=0 AND v=1", [])
                }
            }
        }

        // Keep deleted keys in the same files as survivors. A second delete after
        // reinsertion must address the new row and preserve the other partition.
        ["parquet","orc"].each { fmt ->
            [false,true].each { bitmap64 ->
                String name = "vector_history_${fmt}_${bitmap64}"
                String table = "paimon.${database}.${name}"
                def latest = {
                    sql "REFRESH TABLE ${name}"
                    sql("SELECT max(snapshot_id) FROM ${name}\$snapshots")[0][0]
                }
                def requireVector = {
                    assertTrue((sql("""SELECT count(*) FROM ${name}\$table_indexes
                            WHERE index_type='DELETION_VECTORS' AND row_count>0""")[0][0] as long) > 0, name)
                }
                spark_paimon_multi """
                    CREATE TABLE ${table} (id INT, v INT, pt INT) USING paimon PARTITIONED BY (pt)
                    TBLPROPERTIES ('bucket'='-1','file.format'='${fmt}','write-only'='true',
                        'deletion-vectors.enabled'='true','deletion-vectors.bitmap64'='${bitmap64}');
                    INSERT INTO ${table} VALUES (1,10,1),(2,20,1),(3,NULL,1),(2,90,2);
                    DELETE FROM ${table} WHERE pt=1 AND id=2;
                """
                sql "REFRESH DATABASE ${catalog}.${database}"
                def deleted = latest()
                requireVector()
                spark_paimon_multi """
                    ALTER TABLE ${table} ALTER COLUMN v TYPE BIGINT;
                    INSERT INTO ${table} VALUES (2,4294967297,1),(4,40,1);
                """
                def restored = latest()
                spark_paimon "DELETE FROM ${table} WHERE pt=1 AND (id=1 OR v=4294967297)"
                def removedAgain = latest()
                requireVector()
                def rows = [[1,3,null],[1,4,40L],[2,2,90L]]
                def verify = {
                    check("SELECT pt,id,v FROM ${name} ORDER BY pt,id", rows, true)
                    check("SELECT id,v FROM ${name} FOR VERSION AS OF ${deleted} WHERE pt=1 ORDER BY id",
                            [[1,10],[3,null]], true)
                    check("SELECT pt,v FROM ${name} FOR VERSION AS OF ${restored} WHERE id=2 ORDER BY pt",
                            [[1,4294967297L],[2,90]], true)
                    check("SELECT id FROM ${name} WHERE pt=1 AND (v IS NULL OR id=2)", [[3]], true)
                    check("SELECT pt,count(*),sum(v) FROM ${name} GROUP BY pt ORDER BY pt",
                            [[1,2,40],[2,1,90]], true)
                }
                verify()
                spark_paimon """CALL paimon.sys.compact(table => '${database}.${name}', compact_strategy => 'full')"""
                assertTrue(latest() > removedAgain, name)
                verify()
                assertEquals(rows, spark_paimon("SELECT pt,id,v FROM ${table} ORDER BY pt,id"))
            }
        }

        // Change the format under one table, keeping a separate expected state for
        // every snapshot. A deleted key still has a sequence number for stale updates.
        String mixed = "paimon.${database}.mixed_runs"
        spark_paimon """CREATE TABLE ${mixed} (id INT, seq INT, v STRING, op STRING)
            USING paimon TBLPROPERTIES ('primary-key'='id','bucket'='1','write-only'='true',
                'deletion-vectors.enabled'='false','sequence.field'='seq','rowkind.field'='op',
                'metadata.stats-mode'='none','orc.create.index'='false')"""
        def changes = [
            ["parquet", [[1,10,"old","+I"],[2,20,"original","+I"],[3,30,"keep","+I"]]],
            ["orc",     [[1,11,"old","-U"],[2,19,"stale","+U"],[4,1,"first","+I"]]],
            ["avro",    [[1,12,"restored","+U"],[2,21,"original","-D"],[3,29,"keep","-D"]]],
            ["row",     [[1,13,null,"+U"],[2,18,"late","+I"],[4,2,"first","-D"]]],
            ["parquet", [[1,10,"late","+I"],[2,22,"back","+I"],[4,3,"second","+I"]]]
        ]
        def winners = [:]
        def checkpoints = [:]
        changes.each { fmt, events ->
            spark_paimon "ALTER TABLE ${mixed} SET TBLPROPERTIES ('file.format'='${fmt}')"
            String values = events.collect { id, seq, v, op ->
                "(${id},${seq},${v == null ? 'NULL' : "'${v}'"},'${op}')"
            }.join(",")
            spark_paimon "INSERT INTO ${mixed} VALUES ${values}"
            events.each { event ->
                if (!winners.containsKey(event[0]) || event[1] > winners[event[0]][1]) {
                    winners[event[0]] = event
                }
            }
            sql "REFRESH DATABASE ${catalog}.${database}"
            def current = winners.values().findAll { it[3].startsWith("+") }.collect { it.take(3) }.sort { it[0] }
            def version = sql("SELECT max(snapshot_id) FROM mixed_runs\$snapshots")[0][0]
            checkpoints[version] = current
            check("SELECT id,seq,v FROM mixed_runs ORDER BY id", current, true)
            check("SELECT id FROM mixed_runs WHERE v IN ('old','stale','late') OR v IS NULL ORDER BY id",
                    current.findAll { it[2] == null || it[2] == "old" }.collect { [it[0]] }, true)
        }
        assertEquals(changes.size(), checkpoints.size())
        assertEquals(["avro","orc","parquet","row"],
                sql("SELECT DISTINCT file_format FROM mixed_runs\$files ORDER BY file_format").flatten())
        checkpoints.each { version, rows ->
            check("SELECT id,seq,v FROM mixed_runs FOR VERSION AS OF ${version} ORDER BY id", rows, true)
        }
    } finally {
        saved.each { name, value -> sql "set ${name}='${value}'" }
        sql "DROP DATABASE IF EXISTS ${database} FORCE"
        sql "DROP CATALOG IF EXISTS ${catalog}"
    }
}
