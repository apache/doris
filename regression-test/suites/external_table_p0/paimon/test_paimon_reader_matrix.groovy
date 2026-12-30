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

suite("test_paimon_reader_matrix", "p0,external,paimon,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def endpoint = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("iceberg_minio_port")
    def catalog = "test_paimon_reader_matrix"
    def database = "test_paimon_reader_matrix_db"
    def originalZone = sql("select @@time_zone")[0][0]
    sql "DROP CATALOG IF EXISTS ${catalog}"
    sql """CREATE CATALOG ${catalog} PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'fs.s3.support'='true',
        'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${endpoint}:${port}',
        's3.access_key'='admin', 's3.secret_key'='password',
        's3.region'='us-east-1', 'use_path_style'='true')"""
    sql "SWITCH ${catalog}"
    sql "DROP DATABASE IF EXISTS ${database} FORCE"
    sql "CREATE DATABASE ${database}"
    sql "USE ${database}"
    try {
        sql "set time_zone='+00:00'"
        def formats = ["parquet", "orc", "avro"]
        formats.each { fmt ->
            // Never coalesce the two signs. A min/max range that already spans both hides the bug.
            spark_paimon_multi """
                CREATE TABLE paimon.${database}.zeros_${fmt} (id INT, d DOUBLE)
                    USING paimon TBLPROPERTIES ('file.format'='${fmt}', 'bucket'='-1', 'write-only'='true');
                INSERT INTO paimon.${database}.zeros_${fmt} VALUES (1, CAST('-0.0' AS DOUBLE));
                INSERT INTO paimon.${database}.zeros_${fmt} VALUES (2, CAST('0.0' AS DOUBLE));
                INSERT INTO paimon.${database}.zeros_${fmt} VALUES (3, NULL), (4, -1.0D), (5, 1.0D);
                CREATE TABLE paimon.${database}.recreated_${fmt} (id INT, v INT)
                    USING paimon TBLPROPERTIES ('file.format'='${fmt}', 'primary-key'='id', 'bucket'='1',
                        'write-only'='true', 'deletion-vectors.enabled'='false');
                INSERT INTO paimon.${database}.recreated_${fmt} VALUES (1,41),(2,42);
                ALTER TABLE paimon.${database}.recreated_${fmt} DROP COLUMN v;
                ALTER TABLE paimon.${database}.recreated_${fmt} ADD COLUMN v INT;
                INSERT INTO paimon.${database}.recreated_${fmt} VALUES (2,22),(3,33);
                CREATE TABLE paimon.${database}.versions_${fmt} (id INT, v STRING, seq INT, rk STRING)
                    USING paimon TBLPROPERTIES ('file.format'='${fmt}', 'primary-key'='id', 'bucket'='1',
                        'write-only'='true', 'deletion-vectors.enabled'='false',
                        'sequence.field'='seq', 'rowkind.field'='rk');
                INSERT INTO paimon.${database}.versions_${fmt} VALUES
                    (1,'old',1,'+I'), (2,'keep',3,'+I'), (3,'removed',2,'+I'), (4,'old',1,'+I');
                INSERT INTO paimon.${database}.versions_${fmt} VALUES
                    (1,'new',2,'+I'), (2,'stale',2,'+I'), (3,'removed',3,'-D'), (4,NULL,2,'+I');
                CREATE TABLE paimon.${database}.key_history_${fmt} (k INT, sub_id INT, v INT, seq INT, rk STRING)
                    USING paimon TBLPROPERTIES ('file.format'='${fmt}', 'primary-key'='k,sub_id', 'bucket'='1',
                        'write-only'='true', 'deletion-vectors.enabled'='false', 'read.batch-size'='1',
                        'sequence.field'='seq', 'rowkind.field'='rk');
                INSERT INTO paimon.${database}.key_history_${fmt} VALUES
                    (1,1,10,10,'+I'), (1,2,20,20,'+I'), (2,1,30,30,'+I');
                INSERT INTO paimon.${database}.key_history_${fmt} VALUES (1,1,10,11,'-D'), (1,2,20,19,'-D');
                INSERT INTO paimon.${database}.key_history_${fmt} VALUES (1,1,9,9,'+I'), (2,1,NULL,31,'+I');
                INSERT INTO paimon.${database}.key_history_${fmt} VALUES (1,1,12,12,'+I');
                INSERT INTO paimon.${database}.key_history_${fmt} VALUES (2,1,30,32,'-D');
                INSERT INTO paimon.${database}.key_history_${fmt} VALUES (1,2,21,21,'+I'), (2,1,1,1,'+I');
                CREATE TABLE paimon.${database}.gone_${fmt} (id INT, v INT, rk STRING)
                    USING paimon TBLPROPERTIES ('file.format'='${fmt}', 'primary-key'='id', 'bucket'='1',
                        'write-only'='true', 'deletion-vectors.enabled'='false', 'rowkind.field'='rk');
                INSERT INTO paimon.${database}.gone_${fmt} VALUES (1,10,'-D'), (2,20,'+I');
                INSERT INTO paimon.${database}.gone_${fmt} VALUES (2,NULL,'-D'), (3,30,'-D');
                ALTER TABLE paimon.${database}.gone_${fmt} ALTER COLUMN v TYPE BIGINT;
                INSERT INTO paimon.${database}.gone_${fmt} VALUES (1,4294967297,'+I'), (2,NULL,'+I');
                INSERT INTO paimon.${database}.gone_${fmt} VALUES (1,4294967297,'-D');
                INSERT INTO paimon.${database}.gone_${fmt} VALUES (1,NULL,'-D');
                INSERT INTO paimon.${database}.gone_${fmt} VALUES (3,33,'+I');
                CREATE TABLE paimon.${database}.groups_${fmt} (id INT, a INT, b INT, sa INT, sb INT)
                    USING paimon TBLPROPERTIES ('file.format'='${fmt}', 'primary-key'='id', 'bucket'='1',
                        'write-only'='true', 'deletion-vectors.enabled'='false', 'merge-engine'='partial-update',
                        'fields.sa.sequence-group'='a', 'fields.sb.sequence-group'='b');
                INSERT INTO paimon.${database}.groups_${fmt} VALUES (1,10,20,10,20),(2,30,40,30,40);
                INSERT INTO paimon.${database}.groups_${fmt} VALUES (1,99,21,9,21),(2,31,99,31,39);
                ALTER TABLE paimon.${database}.groups_${fmt} ALTER COLUMN a TYPE BIGINT;
                ALTER TABLE paimon.${database}.groups_${fmt} ADD COLUMN added INT;
                INSERT INTO paimon.${database}.groups_${fmt} VALUES
                    (1,4294967297,88,11,18,1),(2,NULL,NULL,NULL,NULL,2);
                INSERT INTO paimon.${database}.groups_${fmt} VALUES (1,NULL,22,NULL,22,NULL);
                INSERT INTO paimon.${database}.groups_${fmt} VALUES (1,-1,-2,1,2,3);
                CREATE TABLE paimon.${database}.routed_${fmt} (id INT, v BOOLEAN, pt INT)
                    USING paimon PARTITIONED BY (pt) TBLPROPERTIES ('file.format'='${fmt}',
                        'primary-key'='pt,id', 'bucket'='2', 'write-only'='true', 'deletion-vectors.enabled'='false');
                INSERT INTO paimon.${database}.routed_${fmt} VALUES (1,false,1),(1,true,3);
                INSERT INTO paimon.${database}.routed_${fmt} VALUES (1,true,1);
            """
            // Only the historical BOOLEAN files need a Java cast, even when a newer NULL wins.
            sql "ALTER TABLE routed_${fmt} MODIFY COLUMN v DECIMAL(10,2) NULL"
            spark_paimon_multi """
                REFRESH TABLE paimon.${database}.routed_${fmt};
                INSERT INTO paimon.${database}.routed_${fmt} VALUES (1,1.11,2),(1,NULL,3);
                INSERT INTO paimon.${database}.routed_${fmt} VALUES (1,2.22,2);
            """
        }
        spark_paimon_multi """
            CREATE TABLE paimon.${database}.reinsert (id INT, a INT, b INT, rk STRING)
                USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'deletion-vectors.enabled'='false', 'merge-engine'='partial-update',
                    'partial-update.remove-record-on-delete'='true', 'rowkind.field'='rk');
            INSERT INTO paimon.${database}.reinsert VALUES (1,11,12,'+I'),(2,21,22,'+I');
            INSERT INTO paimon.${database}.reinsert VALUES (1,11,12,'-D'),(2,NULL,23,'+I');
            INSERT INTO paimon.${database}.reinsert VALUES (1,NULL,13,'+I');
            CREATE TABLE paimon.${database}.mixed_history (id INT, v VARCHAR(10), pt INT)
                USING paimon PARTITIONED BY (pt) TBLPROPERTIES ('bucket'='-1', 'write-only'='true');
            INSERT INTO paimon.${database}.mixed_history VALUES (1,'abcdef',1),(2,NULL,1),(3,'xyzuvw',1);
            CREATE TABLE paimon.${database}.vectors (id INT, embedding ARRAY<FLOAT>)
                USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
                    'vector-field'='embedding', 'field.embedding.vector-dim'='2');
            INSERT INTO paimon.${database}.vectors VALUES
                (1,NULL), (2,array(CAST(1.5 AS FLOAT),CAST(-3.5 AS FLOAT)));
            CREATE TABLE paimon.${database}.nested_history (
                id INT, s STRUCT<a:INT,b:STRING>, items ARRAY<INT>, attrs MAP<STRING,INT>, ts TIMESTAMP_NTZ)
                USING paimon TBLPROPERTIES ('file.format'='parquet','bucket'='-1','write-only'='true');
            INSERT INTO paimon.${database}.nested_history VALUES
                (1,struct(7,'x'),array(1,NULL,3),map('k',7),TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'),
                (2,NULL,NULL,NULL,NULL);
            ALTER TABLE paimon.${database}.nested_history ADD COLUMN s.c INT;
            INSERT INTO paimon.${database}.nested_history VALUES
                (3,struct(9,NULL,33),array(),map(),TIMESTAMP_NTZ '1970-01-01 00:00:00.000001'),
                (4,struct(NULL,'z',44),array(4),map('k',NULL),TIMESTAMP_NTZ '2000-02-29 12:34:56.123456');
        """
        // Paimon 2.1 bitmap and sketch inputs followed by their expected union bytes.
        // Preserve exact bytes because SQL equality and hash functions operate on VARBINARY.
        // Exercise a four-value run, mixed HLL precision and a compressed v4 Theta input.
        def unions = [
                rbm32: [
                    "3a30000001000000000001001000000001000200",
                    "3a30000001000000000001001000000003000400",
                    "3b3000000100000300010001000300"],
                rbm64: [
                    "01010000000000000004000000000000000000000000000000000001000000fe010000000102020000000100020001000000000000000000000000000000",
                    "01010000000000000004000000000000000000000000000000000001000000fe010000000102020000000200030001000000000000000000000000000000",
                    "01010000000000000004000000000000000000000000000000000001000000fe0100000001020300000001000200030001000000000000000000000000000000"],
                hll_sketch: [
                    "0201070c030801002bf2fb06",
                    "0201070a03080100862ff90d",
                    "0201070a03080200862ff90d2bf2fb06"],
                theta_sketch: [
                    "0104033d011acc93022d0c35ee5befc8ae3efa70d1dfa7ab80",
                    "02030300001acc93020000000000803fc397fc1281709d1eba40b3c1da06695d",
                    "02030300001acc93030000000000803f15f97dcbbd86a105c397fc1281709d1eba40b3c1da06695d"]
        ]
        unions.each { fn, bytes ->
            spark_paimon_multi """
                CREATE TABLE paimon.${database}.binary_${fn} (id INT, v BINARY)
                    USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                        'deletion-vectors.enabled'='false', 'merge-engine'='aggregation',
                        'fields.v.aggregate-function'='${fn}');
                INSERT INTO paimon.${database}.binary_${fn} SELECT 1, unhex('${bytes[0]}');
                INSERT INTO paimon.${database}.binary_${fn} SELECT 1, unhex('${bytes[1]}');
            """
        }
        def aggregate = { String fn, String type, String options, String left, String right ->
            spark_paimon_multi """
                CREATE TABLE paimon.${database}.agg_${fn} (id INT, v ${type})
                    USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                        'deletion-vectors.enabled'='false', 'merge-engine'='aggregation',
                        'fields.v.aggregate-function'='${fn}' ${options});
                INSERT INTO paimon.${database}.agg_${fn} SELECT 1, ${left};
                INSERT INTO paimon.${database}.agg_${fn} SELECT 1, ${right};
            """
        }
        aggregate("listagg", "STRING", ", 'fields.v.list-agg-delimiter'='::'", "'aaa'", "'bbb'")
        aggregate("collect", "ARRAY<INT>", ", 'fields.v.distinct'='true'", "array(1,2)", "array(2,3)")
        aggregate("merge_map", "MAP<INT,INT>", "", "map(1,11,2,22)", "map(1,33,3,44)")
        aggregate("merge_map_with_keytime", "MAP<INT,STRUCT<ts:STRING,x:INT>>", ", 'fields.v.ts-field'='ts'",
                "map(1,struct('2025',1),2,struct(decode(unhex('ee8080'),'UTF-8'),3))",
                "map(1,struct('2024',2),2,struct(decode(unhex('f0908080'),'UTF-8'),4))")
        ["nested_update", "nested_partial_update"].each { fn ->
            aggregate(fn, "ARRAY<STRUCT<k:INT,x:INT,y:INT>>", ", 'fields.v.nested-key'='k'",
                    "array(struct(1,10,20))", "array(struct(1,cast(null as int),30))")
        }
        spark_paimon_multi """
            CREATE TABLE paimon.${database}.nullable_payload (
                id INT, v INT, n INT, pt INT, payload STRUCT<keep:INT>)
                USING paimon PARTITIONED BY (pt) TBLPROPERTIES ('primary-key'='pt,id', 'bucket'='1',
                    'file.format'='row', 'write-only'='true', 'data-file.thin-mode'='false');
            INSERT INTO paimon.${database}.nullable_payload
                SELECT 1, 2, 3, 0, named_struct('keep', CAST(NULL AS INT));
            CREATE TABLE paimon.${database}.ordered_rows (id INT, seq STRUCT<a:INT,b:DOUBLE>, v INT)
                USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'deletion-vectors.enabled'='false', 'merge-engine'='aggregation',
                    'sequence.field'='seq', 'fields.v.aggregate-function'='last_value');
            INSERT INTO paimon.${database}.ordered_rows SELECT 1, struct(2,1.0D), 10;
            INSERT INTO paimon.${database}.ordered_rows SELECT 1, struct(1,2.0D), 20;
            CREATE TABLE paimon.${database}.distinct_rows (
                id INT, v ARRAY<STRUCT<k:INT,b:DOUBLE>>, w ARRAY<INT>, items ARRAY<INT>)
                USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'deletion-vectors.enabled'='false', 'merge-engine'='aggregation',
                    'fields.v.aggregate-function'='collect', 'fields.v.distinct'='true',
                    'fields.w.aggregate-function'='collect', 'fields.w.distinct'='true',
                    'fields.items.aggregate-function'='collect', 'fields.items.count-limit'='2');
            INSERT INTO paimon.${database}.distinct_rows SELECT 1, array(struct(1,5.0D)), array(1), array(1);
            INSERT INTO paimon.${database}.distinct_rows
                    SELECT 1, array(struct(2,5.0D),struct(1,5.0D)), array(1), array(2);
        """
        // Only the old partition needs SDK string casts. New files must remain eligible.
        sql "ALTER TABLE mixed_history MODIFY COLUMN v VARCHAR(3) NULL"
        sql "INSERT INTO mixed_history VALUES (4,'abc',2),(5,'def',2),(6,NULL,2)"
        checkPaimonReaders(catalog) { check ->
            // A null nested field makes the full record exactly as long as a different thin row.
            check("select id,v,n,pt,struct_element(payload,'keep') from nullable_payload", [[1,2,3,0,null]])
            formats.each { fmt ->
                String routed = "routed_${fmt}"
                check("select pt,cast(v*100 as int) from ${routed} order by pt",
                        [[1,100],[2,222],[3,null]], ["jni"], ["jni","rust"])
                check("select id from ${routed} where pt=1 and v=1", [[1]], ["jni"], ["jni"])
                check("select id from ${routed} where pt=2 and v=2.22", [[1]], ["jni"], ["rust"])
                check("select pt from ${routed} where v is null", [[3]])
                check("select pt from ${routed} where v in (0,1.11)", [])
                check("select pt from ${routed} order by v desc nulls last limit 1 offset 1", [[1]])

                // Each winning field comes from a different update. Project neither sequence field.
                String groups = "groups_${fmt}"
                check("select id,a,b,added from ${groups} order by id",
                        [[1,4294967297L,22,3],[2,31,40,2]], ["jni"], ["rust"])
                check("select sa,sb from ${groups} where a>2147483647 and b=22", [[11,22]])
                check("select id from ${groups} where a in (99,-1) or b in (88,99,-2)", [])
                check("select b from ${groups} for version as of 2 where a=10", [[21]])
                check("""select g.id,r.pt from ${groups} g join [broadcast] ${routed} r on g.a=r.id+30
                        where r.v is not null order by r.pt""", [[2,1],[2,2]])

                // A newer delete wins for (1,1), while the stale delete of (1,2) must lose.
                String keys = "key_history_${fmt}"
                // The BE sets the SDK batch limit from the session, overriding read.batch-size.
                def savedBatch = sql("select @@batch_size")[0][0]
                try {
                    sql "set batch_size=1"
                    check("select k,sub_id,v from ${keys} order by k,sub_id", [[1,1,12],[1,2,21]], ["jni"], ["rust"])
                    check("select k,sub_id,v from ${keys} for version as of 2 order by k,sub_id", [[1,2,20],[2,1,30]])
                    check("select k,sub_id,v from ${keys} for version as of 3 order by k,sub_id", [[1,2,20],[2,1,null]])
                    check("select v from ${keys} for version as of 4 where k=1 order by sub_id", [[12],[20]])
                    check("select sub_id from ${keys} where k=1 and v=21", [[2]])
                    check("select k from ${keys} where seq in (1,9,10,19,20,30,31)", [])
                    check("select k from ${keys} where sub_id=1 order by k", [[1]])
                    check("select v from ${keys} order by k,sub_id limit 1 offset 1", [[21]])
                } finally {
                    sql "set batch_size=${savedBatch}"
                }

                // Start with a delete in a single file, empty the table, then reinsert after widening v.
                String gone = "gone_${fmt}"
                check("select id,v from ${gone} for version as of 1", [[2,20]])
                check("select id from ${gone} for version as of 2", [])
                check("select id,v from ${gone} for version as of 3 order by id", [[1,4294967297L],[2,null]])
                check("select id from ${gone} for version as of 5 where v is null", [[2]])
                check("select id,v from ${gone} order by id", [[2,null],[3,33]], ["jni"], ["rust"])
                check("select id from ${gone} where v > 2147483647 or v in (10,20,30)", [])
                check("select id from ${gone} where v <=> null", [[2]])
                check("select id from ${gone} where v is not null", [[3]])
                String zeros = "zeros_${fmt}"
                check("select id from ${zeros} order by id", [[1],[2],[3],[4],[5]], [fmt], [fmt], ["rust"])
                ["cast('0.0' as double)", "cast('-0.0' as double)"].each { z ->
                    ["d = ${z}", "d <=> ${z}", "d in (${z},42)", "d between ${z} and ${z}"].each { pred ->
                        check("select id from ${zeros} where ${pred} order by id", [[1],[2]])
                    }
                    check("select id from ${zeros} where d >= ${z} order by id", [[1],[2],[5]])
                    check("select id from ${zeros} where d <= ${z} order by id", [[1],[2],[4]])
                    check("select id from ${zeros} where d != ${z} order by id", [[4],[5]])
                    check("select id from ${zeros} where d not in (${z},1) order by id", [[4]])
                    check("select id from ${zeros} where d = ${z} or id=3 order by id", [[1],[2],[3]])
                    check("select count(*),sum(id) from ${zeros} where d=${z}", [[2,3]])
                }
                check("select id from ${zeros} where d <=> null", [[3]])
                check("select id from ${zeros} where id>1 and d=0", [[2]])
                // Reusing a name must not make the old field ID visible, even as a filter-only column.
                String recreated = "recreated_${fmt}"
                check("select id,v from ${recreated} order by id", [[1,null],[2,22],[3,33]], ["jni"], ["rust"])
                check("select id from ${recreated} where v is null", [[1]])
                check("select id from ${recreated} where v in (41,42)", [])
                String pk = "versions_${fmt}"
                check("select id,v,seq from ${pk} order by id", [[1,"new",2],[2,"keep",3],[4,null,2]],
                        ["jni"], ["rust"])
                check("select id from ${pk} where v in ('stale','removed','old')", [])
                check("select id from ${pk} where v is null", [[4]])
                check("select count(*),count(v),sum(id) from ${pk}", [[3,2,7]])
                check("select v from ${pk} where seq>=2 order by id desc limit 2", [[null],["keep"]])
            }
            unions.each { fn, bytes ->
                check("select lower(hex(cast(v as string))) from binary_${fn}", [[bytes[2]]],
                        ["jni"], ["jni"])
            }
            // The sequence still decides the winner when only the value is projected.
            check("select v from ordered_rows", [[10]], ["jni"], ["rust"])
            // Compare both readers with the complete sequence. JNI prunes before merging.
            check("select struct_element(seq,'a'),struct_element(seq,'b'),v from ordered_rows",
                    [[2,1.0,10]], ["jni"], ["rust"])
            // A small merge keeps its reader regardless of the selected sibling.
            check("select size(w) from distinct_rows", [[1]], ["jni"], ["rust"])
            check("select size(v),struct_element(v[2],'k'),struct_element(v[2],'b') from distinct_rows",
                    [[2,2,5.0]], ["jni"], ["rust"])
            check("select v from agg_listagg", [["aaa::bbb"]], ["jni"], ["rust"])
            check("select size(v),array_sum(v) from agg_collect", [[3,6]], ["jni"], ["rust"])
            check("select v[1],v[2],v[3] from agg_merge_map", [[33,22,44]], ["jni"], ["rust"])
            // Key 2 distinguishes Java's UTF-16 timestamp ordering from Rust's UTF-8 ordering.
            check("""select struct_element(v[1],'ts'),struct_element(v[1],'x'),struct_element(v[2],'x')
                    from agg_merge_map_with_keytime""", [["2025",1,3]], ["jni"], ["jni"])
            ["nested_update", "nested_partial_update"].each { fn ->
                check("""select size(v),struct_element(v[1],'k'),struct_element(v[1],'x'),
                        struct_element(v[1],'y') from agg_${fn}""",
                        [[1,1,fn == "nested_update" ? null : 10,30]], ["jni"], ["jni"])
            }
            check("select id,a,b from reinsert order by id", [[1,11,13],[2,21,23]], ["jni"], ["rust"])
            check("select id from reinsert for version as of 2", [[2]])
            check("select id from reinsert where a=11 and b=13", [[1]])
            check("select id from reinsert where b in (12,22)", [])
            def oldRows = [[1,"abc"],[2,null],[3,"xyz"]]
            def newRows = [[4,"abc"],[5,"def"],[6,null]]
            check("select id,v from mixed_history where pt=1 order by id", oldRows, ["jni"], ["rust"])
            check("select id,v from mixed_history where pt=2 order by id", newRows, ["parquet"], ["parquet"], ["rust"])
            check("select id,v from mixed_history order by id", oldRows + newRows,
                    ["jni","parquet"], ["rust","parquet"], ["rust"])
            check("select id from mixed_history where v='abc' order by id", [[1],[4]])
            check("select id from mixed_history where v is null order by id", [[2],[6]])
            check("select v,count(*) from mixed_history group by v order by v nulls first",
                    [[null,2],["abc",2],["def",1],["xyz",1]])
            check("select id from mixed_history where v like 'xy%' or pt=2 order by id", [[3],[4],[5],[6]])
            // Allow metadata shortcuts as a separate pass. Counts must include live rows only.
            for (boolean pushDown : [false, true]) {
                sql "set enable_push_down_no_group_agg=${pushDown}"
                formats.each { fmt ->
                    check("select count(*) from routed_${fmt}", [[3]])
                    check("select count(v),cast(sum(v)*100 as int) from routed_${fmt}", [[2,322]])
                    check("select count(*),min(a),max(b) from groups_${fmt}", [[2,31,40]])
                    check("select count(*) from gone_${fmt} for version as of 1", [[1]])
                    check("select count(*) from gone_${fmt} for version as of 2", [[0]])
                    check("select count(*) from gone_${fmt}", [[2]])
                    check("select count(v),sum(v),min(id),max(id) from gone_${fmt}", [[1,33,2,3]])
                    check("select count(*) from key_history_${fmt} for version as of 4", [[3]])
                    check("select count(*) from key_history_${fmt} where k=2", [[0]])
                    check("select count(*) from versions_${fmt}", [[3]])
                    check("select count(v) from versions_${fmt}", [[2]])
                    check("select count(*) from zeros_${fmt} where d=0", [[2]])
                    check("select count(*) from recreated_${fmt} where v=41", [[0]])
                    check("select min(id),max(id) from versions_${fmt}", [[1,4]])
                }
                check("select count(*) from mixed_history", [[6]])
                check("select min(v),max(v),count(v) from mixed_history", [["abc","xyz",4]])
                check("select count(*) from mixed_history where v='abc'", [[2]])
                check("select count(*) from mixed_history where pt=3", [[0]])
            }
            sql "set enable_push_down_no_group_agg=false"
            check("select id from vectors where embedding is null", [[1]])
            check("select id from vectors where embedding[1]=1.5 and embedding[2]=-3.5", [[2]])
            check("select id,size(embedding) from vectors order by id", [[1,null],[2,2]], ["parquet"], ["parquet"], ["rust"])
            check("""select id,struct_element(s,'a'),struct_element(s,'b'),struct_element(s,'c'),
                    size(items),element_at(items,2),element_at(attrs,'k') from nested_history order by id""",
                    [[1,7,"x",null,3,null,7],[2,null,null,null,null,null,null],
                     [3,9,null,33,0,null,null],[4,null,"z",44,1,null,null]], ["parquet"], ["parquet"], ["rust"])
            check("select id from nested_history where struct_element(s,'c') is null order by id", [[1],[2]])
            check("select id from nested_history where element_at(attrs,'k')=7", [[1]])
            check("select id from nested_history where size(items)=0", [[3]])
            check("select id from nested_history where ts<'1970-01-01 00:00:00'", [[1]])
            check("select id from nested_history where ts='1970-01-01 00:00:00.000001'", [[3]])
            check("select id from nested_history where ts='2000-02-29 12:34:56.123456'", [[4]])
        }
        // Reuse the same key in a second partition. Only pt=1 has overlapping versions.
        // A value filter pushed below the merge can lose a sum or resurrect a stale value.
        def histories = [:]
        def deletions = [:]
        formats.each { fmt ->
            ["deduplicate", "partial-update", "aggregation"].each { engine ->
                String name = "hist_${fmt}_${engine.replace('-', '_')}"
                String table = "paimon.${database}.${name}"
                String sum = engine == "aggregation" ? ", 'fields.v.aggregate-function'='sum'" : ""
                spark_paimon_multi """
                    CREATE TABLE ${table} (id INT, v INT, pt INT) USING paimon PARTITIONED BY (pt)
                        TBLPROPERTIES ('primary-key'='pt,id', 'bucket'='1', 'write-only'='true',
                            'file.format'='${fmt}', 'merge-engine'='${engine}', 'deletion-vectors.enabled'='false' ${sum});
                    INSERT INTO ${table} (id,v,pt) VALUES (1,10,1),(2,20,1),(3,NULL,1),(1,90,2);
                    ALTER TABLE ${table} ALTER COLUMN v TYPE BIGINT;
                    ALTER TABLE ${table} ADD COLUMN flag INT;
                    INSERT INTO ${table} (id,v,pt,flag) VALUES (1,3,1,5),(2,NULL,1,6),(4,4294967297,1,NULL);
                """
                histories[name] = engine
            }
        }
        ["parquet", "orc"].each { fmt ->
            for (boolean bitmap64 : [false, true]) {
                String name = "dv_${fmt}_${bitmap64}"
                String table = "paimon.${database}.${name}"
                spark_paimon_multi """
                    CREATE TABLE ${table} (id INT, v INT, pt INT) USING paimon PARTITIONED BY (pt)
                        TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'file.format'='${fmt}',
                            'deletion-vectors.enabled'='true', 'deletion-vectors.bitmap64'='${bitmap64}');
                    INSERT INTO ${table} (id,v,pt) VALUES (1,10,1),(2,20,1),(3,NULL,1),(1,90,2);
                    DELETE FROM ${table} WHERE id=2 AND pt=1;
                    ALTER TABLE ${table} ALTER COLUMN v TYPE BIGINT;
                    ALTER TABLE ${table} ADD COLUMN flag INT;
                    INSERT INTO ${table} (id,v,pt,flag) VALUES (4,4294967297,1,5);
                """
                // Require a physical vector, since a rewrite would produce the same logical rows.
                assertFalse(sql("""select row_count from `${name}\$table_indexes`
                        where index_type='DELETION_VECTORS' and row_count>0""").isEmpty(), name)
                deletions[name] = fmt
            }
        }
        checkPaimonReaders(catalog) { check ->
            histories.each { table, engine ->
                def updated = engine == "aggregation" ? 13 : 3
                def retained = engine == "deduplicate" ? null : 20
                check("select id,v,flag from ${table} where pt=1 order by id",
                        [[1,updated,5],[2,retained,6],[3,null,null],[4,4294967297L,null]], ["jni"], ["rust"])
                check("select pt,v from ${table} where id=1 order by pt", [[1,updated],[2,90]])
                check("select id from ${table} where pt=1 and v=${updated} and flag=5", [[1]])
                check("select id from ${table} where pt=1 and v=10", [])
                check("select id from ${table} where pt=1 and v <=> null order by id",
                        retained == null ? [[2],[3]] : [[3]])
                check("select id from ${table} where pt=1 and (flag is null or v=20) order by id",
                        retained == null ? [[3],[4]] : [[2],[3],[4]])
                check("select id from ${table} where v>4294967296", [[4]])
                // These BIGINT bounds would wrap to 5 if tagged as the INT filter column.
                check("select id from ${table} where pt=1 and flag not in (4294967301,6)", [[1]])
                check("select id from ${table} where pt=1 and 4294967301>flag order by id", [[1],[2]])
                check("select id,v from ${table} for version as of 1 where pt=1 order by id",
                        [[1,10],[2,20],[3,null]])
                check("select count(*),count(v),sum(id) from ${table} where pt=1",
                        [[4,retained == null ? 2 : 3,10]])
            }
            deletions.each { table, fmt ->
                check("select id,v,flag from ${table} where pt=1 order by id",
                        [[1,10,null],[3,null,null],[4,4294967297L,5]], [fmt], [fmt], ["rust"])
                check("select id from ${table} where pt=1 and v in (20,4294967297)", [[4]])
                check("select id from ${table} where pt=1 and flag is null order by id", [[1],[3]])
                check("select id from ${table} where pt=1 and (v=20 or v is null)", [[3]])
                check("select id from ${table} for version as of 1 where v=20", [[2]])
                check("select pt,count(*),count(v),sum(id) from ${table} group by pt order by pt",
                        [[1,3,2,8],[2,1,1,1]])
            }
        }
        // Java's ROW equaliser cannot compare a prior null with a non-null element.
        // Append that group only after checking the non-null case through both readers.
        spark_paimon_multi """
            INSERT INTO paimon.${database}.distinct_rows
                    SELECT 2, array(cast(null as struct<k:int,b:double>)), array(1), array(1);
            INSERT INTO paimon.${database}.distinct_rows SELECT 2, array(struct(7,5.0D)), array(1), array(2);
            CREATE TABLE paimon.${database}.distinct_retract (id INT, v ARRAY<STRUCT<k:DOUBLE>>, rk STRING)
                USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'deletion-vectors.enabled'='false', 'merge-engine'='aggregation', 'rowkind.field'='rk',
                    'fields.v.aggregate-function'='collect', 'fields.v.distinct'='true',
                    'aggregation.remove-record-on-delete'='false');
            INSERT INTO paimon.${database}.distinct_retract SELECT 1, array(cast(null as struct<k:double>)), '+I';
            INSERT INTO paimon.${database}.distinct_retract SELECT 1, array(struct(7.0D)), '+I';
            INSERT INTO paimon.${database}.distinct_retract SELECT 1, array(struct(7.0D)), '-D';
        """
        sql "refresh table distinct_rows"
        def settings = ["enable_file_scanner_v2", "enable_profile", "force_jni_scanner", "enable_paimon_rust_reader",
                        "enable_prune_nested_column"]
        def saved = settings.collectEntries { [(it): sql("select @@${it}")[0][0]] }
        try {
            sql "set enable_file_scanner_v2=true"
            sql "set enable_profile=true"
            sql "set force_jni_scanner=false"
            sql "set enable_paimon_rust_reader=true"
            def checkRust = { String query, List expected ->
                assertEquals(expected, sql(query))
                def queryId = sql("select last_query_id()")[0][0].toString()
                new ProfileAction(context).getProfile(queryId,
                        ["Profile Completion State: COMPLETE", "PaimonRustReader"])
            }
            // With pruning enabled Rust still compares a before b, even when only b is returned.
            sql "set enable_prune_nested_column=true"
            checkRust("select struct_element(seq,'b'),v from ordered_rows", [[1.0d,10]])
            // Retract a matching ROW, preserving the preceding null element.
            checkRust("select id,size(v) from distinct_retract where v[1] is null", [[1,1L]])
            ['distinct_rows', 'distinct_rows$audit_log'].each { source ->
                // JDBC preserves the BIGINT width of size(v) in the list comparison.
                checkRust("""select id,size(v),struct_element(v[1],'k'),struct_element(v[2],'k'),
                        size(items),items[1],items[2] from ${source} order by id""",
                        [[1,2L,1,2,2L,1,2],[2,2L,null,7,2L,1,2]])
            }
        } finally {
            saved.each { key, value -> sql "set ${key}=${value}" }
        }
    } finally {
        sql "set time_zone='${originalZone}'"
        sql "SWITCH internal"
        sql "DROP CATALOG IF EXISTS ${catalog}"
    }
}
