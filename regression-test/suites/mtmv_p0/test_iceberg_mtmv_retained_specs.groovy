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

suite("test_iceberg_mtmv_retained_specs", "p0,external,iceberg,external_docker,external_docker_hive") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        logger.info("disable iceberg test.")
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalog = "iceberg_mtmv_retained_specs"
    String database = "regression_test_iceberg_mtmv_retained_specs"
    String sourceDatabase = "mtmv_retained_specs"

    sql "drop catalog if exists ${catalog}"
    sql """create catalog ${catalog} properties (
        'type'='iceberg',
        'iceberg.catalog.type'='rest',
        'uri'='http://${externalEnvIp}:${restPort}',
        's3.access_key'='admin',
        's3.secret_key'='password',
        's3.endpoint'='http://${externalEnvIp}:${minioPort}',
        's3.region'='us-east-1'
    )"""
    sql "switch internal"
    sql "drop database if exists ${database} force"
    sql "create database ${database}"
    sql "use ${database}"
    sql "drop database if exists ${catalog}.${sourceDatabase} force"
    sql "create database ${catalog}.${sourceDatabase}"

    def compareWithSource = { String mv, String source ->
        // Compare complete ordered rows against the independently executed base-table query.
        def expected = sql "select /*+ SET_VAR(enable_materialized_view_rewrite=false) */ id, event_date from ${catalog}.${sourceDatabase}.${source} order by id"
        def actual = sql "select id, event_date from ${mv} order by id"
        assertEquals(expected, actual)
    }

    def overwriteAll = { String statement ->
        String previousMode = sql("show variables like 'iceberg_partition_overwrite_mode'")[0][1].toString()
        try {
            sql "set iceberg_partition_overwrite_mode='static'"
            sql statement
        } finally {
            sql "set iceberg_partition_overwrite_mode='${previousMode}'"
        }
    }

    sql """create table ${catalog}.${sourceDatabase}.evolved_events (id int, event_date date)
        engine=iceberg properties ('format-version'='2')"""
    sql """insert into ${catalog}.${sourceDatabase}.evolved_events values
        (1, '1969-12-31'), (2, null)"""
    sql "alter table ${catalog}.${sourceDatabase}.evolved_events add partition key event_date"
    sql "alter table ${catalog}.${sourceDatabase}.evolved_events drop partition key event_date"
    sql "alter table ${catalog}.${sourceDatabase}.evolved_events add partition key day(event_date)"
    sql "insert into ${catalog}.${sourceDatabase}.evolved_events values (3, '2024-01-02')"
    sql "refresh table ${catalog}.${sourceDatabase}.evolved_events"

    // The default day spec is insufficient while unpartitioned data is still live.
    test {
        sql """create materialized view mv_evolved_events build deferred refresh auto on manual
            partition by(event_date) distributed by random buckets 1
            properties ('replication_num'='1')
            as select id, event_date from ${catalog}.${sourceDatabase}.evolved_events"""
        exception "Unable to find a suitable base table for partitioning"
    }

    // Rewriting live files keeps the old specs and snapshots but makes the current layout representable.
    overwriteAll """insert overwrite table ${catalog}.${sourceDatabase}.evolved_events
        select /*+ SET_VAR(enable_materialized_view_rewrite=false) */ id, event_date from ${catalog}.${sourceDatabase}.evolved_events"""
    sql "refresh table ${catalog}.${sourceDatabase}.evolved_events"
    sql """create materialized view mv_evolved_events build deferred refresh auto on manual
        partition by(event_date) distributed by random buckets 1
        properties ('replication_num'='1')
        as select id, event_date from ${catalog}.${sourceDatabase}.evolved_events"""
    sql "refresh materialized view mv_evolved_events complete"
    waitingMTMVTaskFinishedByMvName("mv_evolved_events", database)
    compareWithSource("mv_evolved_events", "evolved_events")
    sql "insert into ${catalog}.${sourceDatabase}.evolved_events values (4, '2024-01-03')"
    sql "refresh materialized view mv_evolved_events auto"
    waitingMTMVTaskFinishedByMvName("mv_evolved_events", database)
    compareWithSource("mv_evolved_events", "evolved_events")

    sql """create table ${catalog}.${sourceDatabase}.identity_events (id int, event_date date)
        engine=iceberg partition by list(event_date) () properties ('format-version'='2')"""
    sql """insert into ${catalog}.${sourceDatabase}.identity_events values
        (1, '2024-02-01'), (2, null), (6, '9999-12-31')"""
    sql "alter table ${catalog}.${sourceDatabase}.identity_events drop partition key event_date"
    sql "alter table ${catalog}.${sourceDatabase}.identity_events add partition key day(event_date)"
    sql """insert into ${catalog}.${sourceDatabase}.identity_events values
        (3, '2024-02-01'), (4, null), (5, '2024-02-02')"""
    sql "refresh table ${catalog}.${sourceDatabase}.identity_events"
    sql """create materialized view mv_identity_events build deferred refresh auto on manual
        partition by(event_date) distributed by random buckets 1
        properties ('replication_num'='1')
        as select id, event_date from ${catalog}.${sourceDatabase}.identity_events"""
    sql "refresh materialized view mv_identity_events complete"
    waitingMTMVTaskFinishedByMvName("mv_identity_events", database)
    compareWithSource("mv_identity_events", "identity_events")

    // NULL must not absorb other timestamp hours in the first representable day.
    sql """create table ${catalog}.${sourceDatabase}.hour_events (id int, event_date datetimev2(6))
        engine=iceberg properties ('format-version'='2')"""
    sql "alter table ${catalog}.${sourceDatabase}.hour_events add partition key hour(event_date)"
    sql """insert into ${catalog}.${sourceDatabase}.hour_events values
        (1, null), (2, '0000-01-01 12:00:00'), (3, '0000-01-01 00:00:00')"""
    sql """create materialized view mv_hour_events build deferred refresh auto on manual
        partition by(event_date) distributed by random buckets 1
        properties ('replication_num'='1')
        as select id, event_date from ${catalog}.${sourceDatabase}.hour_events"""
    sql "refresh materialized view mv_hour_events complete"
    waitingMTMVTaskFinishedByMvName("mv_hour_events", database)
    compareWithSource("mv_hour_events", "hour_events")

    // Remove members of merged identity/day ranges, including the NULL range, without a complete refresh.
    overwriteAll """insert overwrite table ${catalog}.${sourceDatabase}.identity_events
        select /*+ SET_VAR(enable_materialized_view_rewrite=false) */ id, event_date from ${catalog}.${sourceDatabase}.identity_events where id >= 3"""
    sql "refresh materialized view mv_identity_events auto"
    waitingMTMVTaskFinishedByMvName("mv_identity_events", database)
    compareWithSource("mv_identity_events", "identity_events")
}
