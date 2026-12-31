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

suite("test_deltalake_writer_features", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    String warehouse = context.config.otherConfigs.get("deltalakeWarehouse") ?: "s3a://delta/warehouse"
    String storage = ""
    if (warehouse.startsWith("s3:") || warehouse.startsWith("s3a:")) {
        String host = context.config.otherConfigs.get("externalEnvIp")
        String port = context.config.otherConfigs.get("deltalakeMinioPort")
        storage = """, 's3.endpoint'='http://${host}:${port}', 's3.region'='us-east-1',
                      's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true'"""
    }
    sql "drop catalog if exists delta_writer_features"
    sql """create catalog delta_writer_features properties ('type'='deltalake', 'warehouse'='${warehouse}',
           'enable.mapping.varbinary'='true', 'enable.mapping.timestamp_tz'='true' ${storage})"""
    sql "create database if not exists delta_writer_features.m34a_writer_features"
    sql "use delta_writer_features.m34a_writer_features"

    sql "set time_zone = 'UTC'"
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.withSpark("m34a_writer_features") { reference, actions ->
        sql "drop table if exists spark_identity"
        String path = "${warehouse}/m34a_writer_features/spark_identity"
        String remote = "delta.`${path}`"
        reference("""create table ${remote} (id bigint generated always as identity, payload int) using delta""")
        reference("insert into ${remote} (payload) values (7)")
        sql "refresh catalog delta_writer_features"
        def expected = reference("select * from ${remote} order by id")
        assertEquals(1, expected.size())
        assertSparkDorisResultEquals(expected, sql("select * from spark_identity order by id"))
        support.withInventory { inventory ->
            def files = inventory(path)
            def version = reference("describe history ${remote} limit 1")[0][0]
            [
                "insert into spark_identity (payload) values (8)",
                "insert overwrite table spark_identity (payload) values (8)",
                "update spark_identity set payload=8 where payload=7",
                "delete from spark_identity where payload=7",
                """merge into spark_identity t using (select 7 as p) s on t.payload=s.p
                   when matched then update set payload=8""",
                """merge into spark_identity t using (select 7 as p) s on t.payload=s.p
                   when matched then delete"""
            ].each { stmt ->
                test {
                    sql stmt
                    exception "identityColumns"
                }
                assertEquals(version, reference("describe history ${remote} limit 1")[0][0])
                assertEquals(files, inventory(path))
            }
        }
        assertSparkDorisResultEquals(expected, sql("select * from spark_identity order by id"))
    }

    sql "drop table if exists tracked"
    sql """create table tracked (id int, payload string, p string) partition by list(p) ()
           properties ('delta.enableRowTracking'='true', 'delta.enableInCommitTimestamps'='true',
                       'delta.enableChangeDataFeed'='true')"""
    sql "insert into tracked values (1, 'old', 'a'), (2, 'keep', 'b')"
    sql "alter table tracked add column extra int null"
    sql "insert overwrite table tracked partition(p='a') values (3, 'new', 30)"
    order_qt_tracked "select * from tracked"
    qt_tracked_versions 'select count(*), max(version) from `tracked$history`'

    sql "drop table if exists materialized"
    sql """create table materialized (id int, p string) partition by list(p) ()
           properties ('delta.feature.materializePartitionColumns'='supported', 'delta.columnMapping.mode'='name')"""
    sql "insert into materialized values (1, ''), (2, 'two')"
    sql "insert overwrite table materialized partition(p = '') values (3)"
    sql "set deltalake_partition_overwrite_mode = 'dynamic'"
    sql "insert overwrite table materialized values (4, 'two'), (5, 'three')"
    order_qt_materialized "select * from materialized"

    sql "drop table if exists clustered"
    sql """create table clustered (a int, b int, payload string)
           properties ('delta.clusteringColumns'='a,b', 'delta.columnMapping.mode'='name')"""
    sql "insert into clustered values (1, 10, 'older'), (2, 20, 'old')"
    sql "alter table clustered rename column payload note"
    sql "alter table clustered rename column a renamed"
    order_qt_clustered_renamed "select renamed, b, note from clustered"
    sql "insert overwrite table clustered values (3, 30, 'current')"
    order_qt_clustered_overwrite "select renamed, b, note from clustered"

    sql "drop table if exists variant_payload"
    sql "create table variant_payload (id int, v variant, p int) partition by list(p) ()"
    sql """insert into variant_payload values
           (1, null, 1), (2, parse_to_variant('null'), 1), (3, parse_to_variant('{"n":7}'), 1),
           (4, parse_to_variant('[]'), 2), (5, parse_to_variant('{}'), 2), (6, parse_to_variant('[1,null]'), 2)"""
    order_qt_variant_values "select id, v is null, cast(v as string) from variant_payload"
    sql """insert overwrite table variant_payload partition(p=2)
           values (7, parse_to_variant('12.5')), (8, parse_to_variant('"text"')), (9, parse_to_variant('true'))"""
    order_qt_variant_overwrite "select id, v is null, cast(v as string) from variant_payload"

    sql "drop table if exists required_values"
    sql "create table required_values (id int not null)"
    sql "insert into required_values values (1)"
    test {
        sql "insert into required_values select if(id = 1, null, id) from required_values"
        exception "Delta required field 'id' contains NULL"
    }
    order_qt_required "select id from required_values"
    qt_required_version 'select max(version) from `required_values$history`'

    test {
        sql """create table unsupported_defaults (n int) properties ('delta.feature.allowColumnDefaults'='false')"""
        exception "allowColumnDefaults"
    }
}
