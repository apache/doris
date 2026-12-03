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

suite("test_iceberg_row_lineage_read_guard", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }
    String host = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalog = "test_iceberg_row_lineage_read_guard"
    String database = "iceberg_row_lineage_guard_db"

    sql "drop catalog if exists ${catalog}"
    sql """
        create catalog ${catalog} properties (
            'type' = 'iceberg',
            'iceberg.catalog.type' = 'rest',
            'uri' = 'http://${host}:${restPort}',
            's3.access_key' = 'admin',
            's3.secret_key' = 'password',
            's3.endpoint' = 'http://${host}:${minioPort}',
            's3.region' = 'us-east-1',
            'meta.cache.iceberg.table.enable' = 'false'
        )
    """
    sql "create database if not exists ${catalog}.${database}"
    sql "drop table if exists ${catalog}.${database}.lineage_read_snapshots"
    sql """
        create table ${catalog}.${database}.lineage_read_snapshots (id int)
        engine=iceberg properties ("format-version" = "2")
    """
    sql "insert into ${catalog}.${database}.lineage_read_snapshots values (1)"
    sql "insert into ${catalog}.${database}.lineage_read_snapshots values (2)"
    def firstSnapshot = sql("""
        select snapshot_id from ${catalog}.${database}.lineage_read_snapshots\$snapshots where parent_id is null
    """)[0][0]
    def secondSnapshot = sql("""
        select snapshot_id from ${catalog}.${database}.lineage_read_snapshots\$snapshots
        where parent_id = ${firstSnapshot}
    """)[0][0]

    // The reserved name is legal in V2 and absent from both retained snapshots.
    sql "alter table ${catalog}.${database}.lineage_read_snapshots add column _row_id bigint"
    sql """alter table ${catalog}.${database}.lineage_read_snapshots set ("format-version" = "3")"""

    test {
        sql "select id from ${catalog}.${database}.lineage_read_snapshots order by id"
        exception "physical column _row_id conflicts with a reserved row lineage column"
    }

    // Both historical relations must execute successfully, including FE descriptor generation.
    sql """
        select older.id
        from ${catalog}.${database}.lineage_read_snapshots for version as of ${firstSnapshot} older
        join ${catalog}.${database}.lineage_read_snapshots for version as of ${secondSnapshot} newer
            on older.id = newer.id
        order by older.id
    """

    sql "create database if not exists internal.${database}"
    sql "drop table if exists internal.${database}.lineage_read_lookup"
    sql """
        create table internal.${database}.lineage_read_lookup (id int)
        duplicate key(id) distributed by hash(id) buckets 1
        properties ("replication_num" = "1")
    """
    sql "insert into internal.${database}.lineage_read_lookup values (1)"

    def preloadSetting = sql("select @@enable_preload_external_metadata")[0][0]
    try {
        sql "set enable_preload_external_metadata = true"
        sql """
            select historical.id
            from ${catalog}.${database}.lineage_read_snapshots for version as of ${firstSnapshot} historical
            join internal.${database}.lineage_read_lookup lookup on historical.id = lookup.id
            order by historical.id
        """
    } finally {
        sql "set enable_preload_external_metadata = ${preloadSetting}"
    }
}
