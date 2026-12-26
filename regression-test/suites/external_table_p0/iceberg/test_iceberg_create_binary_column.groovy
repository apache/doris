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

import groovy.json.JsonSlurper

// CREATE TABLE and CTAS on an Iceberg catalog map every VARBINARY to Iceberg BINARY.
suite("test_iceberg_create_binary_column", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test.")
        return
    }

    String catalogName = "test_iceberg_create_binary_column"
    String dbName = "iceberg_create_binary_column_db"
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")

    sql """drop catalog if exists ${catalogName}"""
    sql """
        CREATE CATALOG ${catalogName} PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'uri' = 'http://${externalEnvIp}:${restPort}',
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.region" = "us-east-1",
            "meta.cache.iceberg.table.ttl-second" = "0"
        );
    """
    sql """switch ${catalogName}"""
    sql """drop database if exists ${dbName} force"""
    sql """create database ${dbName}"""
    sql """use ${dbName}"""

    // read from the REST catalog, so the check does not go through Doris's own type mapping
    def icebergMetadata = { String table ->
        def connection = new URL("http://${externalEnvIp}:${restPort}/v1/namespaces/${dbName}/tables/${table}")
                .openConnection()
        try {
            connection.setConnectTimeout(10000)
            connection.setReadTimeout(30000)
            assertEquals(200, connection.getResponseCode())
            return connection.getInputStream().withCloseable { new JsonSlurper().parse(it) }.metadata
        } finally {
            connection.disconnect()
        }
    }
    def icebergFields = { String table ->
        def metadata = icebergMetadata(table)
        return metadata.schemas.find { it."schema-id" == metadata."current-schema-id" }.fields
    }
    def icebergTypes = { String table ->
        return icebergFields(table).collectEntries { [(it.name): it.type] }
    }

    sql """
        CREATE TABLE binary_columns (
            id INT,
            payload VARBINARY,
            digest VARBINARY(16),
            s STRUCT<a:VARBINARY, b:INT>,
            arr ARRAY<VARBINARY(4)>,
            m MAP<STRING, VARBINARY>
        ) PROPERTIES ("format-version" = "2", "write.merge.mode" = "merge-on-read")
    """
    def types = icebergTypes("binary_columns")
    assertEquals("binary", types.payload)
    assertEquals("binary", types.digest)
    assertEquals("binary", types.s.fields.find { it.name == "a" }.type)
    assertEquals("binary", types.arr.element)
    assertEquals("binary", types.m.value)
    // BINARY has no length, so VARBINARY(16) reads back unbounded
    order_qt_desc_binary_columns """DESC binary_columns"""

    // non-UTF-8 bytes failed on STRING columns, and a short value would fail on FIXED(16)
    sql """INSERT INTO binary_columns VALUES (1, X'FFFEF8', X'0102', named_struct('a', X'FF', 'b', 1),
            [X'FFFE'], map('k', X'F8'))"""
    order_qt_select_binary_columns """SELECT id, hex(payload), hex(digest), hex(struct_element(s, 'a')), hex(arr[1]),
            hex(m['k']) FROM binary_columns"""

    // truncate binds to BINARY but not to FIXED
    sql """
        CREATE TABLE binary_partitioned (id INT, b VARBINARY(16))
        PARTITION BY LIST (truncate(2, b)) ()
    """
    def partitionMetadata = icebergMetadata("binary_partitioned")
    def partitionSpec = partitionMetadata."partition-specs".find { it."spec-id" == partitionMetadata."default-spec-id" }
    assertEquals(1, partitionSpec.fields.size())
    assertEquals("truncate[2]", partitionSpec.fields[0].transform)
    assertEquals(icebergFields("binary_partitioned").find { it.name == "b" }.id, partitionSpec.fields[0]."source-id")
    sql """INSERT INTO binary_partitioned VALUES (1, X'FFFEF8'), (2, X'01')"""
    order_qt_select_binary_partitioned """SELECT id, hex(b) FROM binary_partitioned"""

    // nested VARBINARY is accepted as a MAP key too
    sql """CREATE TABLE binary_map_key (id INT, m MAP<VARBINARY, INT>)"""
    assertEquals("binary", icebergTypes("binary_map_key").m.key)
    sql """INSERT INTO binary_map_key VALUES (1, map(X'FF01', 7))"""
    order_qt_select_binary_map_key """SELECT id, hex(map_keys(m)[1]), map_values(m)[1] FROM binary_map_key"""

    sql """CREATE TABLE binary_ctas AS SELECT id, payload, arr FROM binary_columns"""
    def ctasTypes = icebergTypes("binary_ctas")
    assertEquals("binary", ctasTypes.payload)
    assertEquals("binary", ctasTypes.arr.element)
    order_qt_select_binary_ctas """SELECT id, hex(payload), hex(arr[1]) FROM binary_ctas"""
    // a bare 1 is TINYINT, which Iceberg cannot store
    sql """CREATE TABLE binary_ctas_const AS SELECT CAST(1 AS INT) AS id, X'FFFEF8' AS b"""
    assertEquals("binary", icebergTypes("binary_ctas_const").b)
    order_qt_select_binary_ctas_const """SELECT id, hex(b) FROM binary_ctas_const"""

    // only CREATE TABLE maps VARBINARY, so ALTER keeps its current behavior
    test {
        sql """ALTER TABLE binary_columns ADD COLUMN extra VARBINARY"""
        exception "Unsupported type for Iceberg: VARBINARY"
    }

    // OLAP tables cannot store VARBINARY
    String internalDb = "iceberg_create_binary_column_internal_db"
    sql """drop database if exists internal.${internalDb} force"""
    sql """create database internal.${internalDb}"""
    test {
        sql """CREATE TABLE internal.${internalDb}.t (k INT, b VARBINARY)
                DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
        exception "doris do not support varbinary create table"
    }
    test {
        sql """CREATE TABLE internal.${internalDb}.t (k INT, b ARRAY<VARBINARY>)
                DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
        exception "unsupported sub-type"
    }
    test {
        sql """CREATE TABLE internal.${internalDb}.t DISTRIBUTED BY HASH(k) BUCKETS 1
                PROPERTIES ("replication_num" = "1") AS SELECT 1 AS k, X'FF' AS b"""
        exception "doris do not support varbinary create table"
    }
}
