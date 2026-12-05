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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper

suite("test_iceberg_view_query_p0", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableIcebergTest"))) {
        return
    }

    String host = config.get("externalEnvIp")
    String rest = "http://${host}:${config.get('iceberg_rest_uri_port')}/v1"
    String minioPort = config.get("iceberg_minio_port")
    String viewDb = "doris_iceberg_view_query_p0"
    def request = { String method, String address, payload, List<Integer> expected ->
        HttpURLConnection conn = (HttpURLConnection) new URL(address).openConnection()
        conn.requestMethod = method
        conn.connectTimeout = 10000
        conn.readTimeout = 10000
        conn.instanceFollowRedirects = false
        try {
            if (payload != null || method == "PUT") {
                byte[] data = payload == null ? new byte[0] : JsonOutput.toJson(payload).getBytes("UTF-8")
                conn.doOutput = true
                conn.setFixedLengthStreamingMode(data.length)
                conn.setRequestProperty("Content-Type", "application/json")
                conn.outputStream.withCloseable { it.write(data) }
            }
            int code = conn.responseCode
            if (!expected.contains(code)) {
                throw new IllegalStateException("${method} ${address} returned ${code}: ${conn.errorStream?.text}")
            }
            return conn.getHeaderField("Location")
        } finally {
            conn.disconnect()
        }
    }
    def schema = [type: "struct", "schema-id": 0,
                  fields: [[id: 1, name: "declared_col", required: true, type: "int"]]]
    def sqlRepresentation = { String dialect, String text -> [type: "sql", dialect: dialect, sql: text] }
    def sparkSql = sqlRepresentation("spark", "SELECT CAST(7 AS INT) AS spark_value")
    def dorisSql = sqlRepresentation("DoRiS", "SELECT CAST(42 AS INT) AS doris_value")
    def viewVersion = { List representations ->
        ["version-id": 1, "schema-id": 0, "timestamp-ms": System.currentTimeMillis(),
         summary: ["engine-name": "Spark"], "default-namespace": [viewDb], representations: representations]
    }
    request("POST", "${rest}/namespaces", [namespace: [viewDb]], [200, 201, 409])
    String nestedDb = "${viewDb}_other"
    request("POST", "${rest}/namespaces", [namespace: [nestedDb]], [200, 201, 409])
    def restView = { String name, List representations, String namespace = viewDb ->
        String views = "${rest}/namespaces/${namespace}/views"
        request("DELETE", "${views}/${name}", null, [200, 204, 404])
        request("POST", views, [name: name, schema: schema, "view-version": viewVersion(representations)], [200, 201])
    }
    restView("dialect_standard", [sparkSql, dorisSql])
    // The REST fixture stamps its own summary during create. Commit a new version with Spark's engine metadata.
    String standardPath = "${rest}/namespaces/${viewDb}/views/dialect_standard"
    def standardMetadata = new JsonSlurper().parseText(new URL(standardPath).getText("UTF-8")).metadata
    def currentVersion = viewVersion([sparkSql, dorisSql])
    currentVersion["version-id"] = 2
    request("POST", standardPath, [requirements: [[type: "assert-view-uuid", uuid: standardMetadata["view-uuid"]]],
            updates: [[action: "add-view-version", "view-version": currentVersion],
                      [action: "set-current-view-version", "view-version-id": -1]]], [200])
    restView("dialect_refresh", [sparkSql, dorisSql])
    restView("dialect_spark_only", [sparkSql])
    restView("dialect_nested", [sqlRepresentation("doris", "SELECT declared_col FROM dialect_standard")], nestedDb)
    restView("dialect_drift", [sqlRepresentation("doris", "SELECT 'wrong' AS value")])
    restView("dialect_cycle", [sqlRepresentation("doris", "SELECT declared_col FROM dialect_cycle")])

    sql "DROP CATALOG IF EXISTS view_p0_rest"
    sql """
        CREATE CATALOG view_p0_rest PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'rest',
            'uri' = 'http://${host}:${config.get('iceberg_rest_uri_port')}',
            's3.access_key' = 'admin', 's3.secret_key' = 'password',
            's3.endpoint' = 'http://${host}:${minioPort}', 's3.region' = 'us-east-1'
        )
    """
    order_qt_rest_query "SELECT * FROM view_p0_rest.${viewDb}.dialect_standard"
    order_qt_rest_nested "SELECT * FROM view_p0_rest.${nestedDb}.dialect_nested"
    order_qt_rest_show "SHOW VIEW DIALECTS FROM view_p0_rest.${viewDb}.dialect_standard"
    order_qt_rest_show_create "SHOW CREATE VIEW view_p0_rest.${viewDb}.dialect_standard"
    order_qt_rest_spark_schema "DESC view_p0_rest.${viewDb}.dialect_spark_only"
    test {
        sql "SELECT * FROM view_p0_rest.${viewDb}.dialect_spark_only"
        exception "no executable SQL representation"
    }
    test {
        sql "SELECT * FROM view_p0_rest.${viewDb}.dialect_drift"
        exception "Schema drift"
    }
    test {
        sql "SELECT * FROM view_p0_rest.${viewDb}.dialect_cycle"
        exception "Circular external view reference"
    }

    sql "DROP USER IF EXISTS 'view_p0_invoker'"
    sql "CREATE USER 'view_p0_invoker' IDENTIFIED BY 'ViewP0_invoker123!'"
    sql "GRANT SELECT_PRIV ON regression_test TO view_p0_invoker"
    sql "GRANT SELECT_PRIV ON view_p0_rest.${nestedDb}.dialect_nested TO view_p0_invoker"
    connect("view_p0_invoker", "ViewP0_invoker123!", context.config.jdbcUrl) {
        test {
            sql "SELECT * FROM view_p0_rest.${nestedDb}.dialect_nested"
            exception "[dialect_standard].[declared_col]"
        }
    }
    sql "GRANT SELECT_PRIV ON view_p0_rest.${viewDb}.dialect_standard TO view_p0_invoker"
    connect("view_p0_invoker", "ViewP0_invoker123!", context.config.jdbcUrl) {
        order_qt_rest_invoker "SELECT * FROM view_p0_rest.${nestedDb}.dialect_nested"
    }

    sql "DROP CATALOG IF EXISTS view_p0_rest_legacy"
    sql """
        CREATE CATALOG view_p0_rest_legacy PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'rest', 'iceberg.view.dialect-mode' = 'legacy',
            'uri' = 'http://${host}:${config.get('iceberg_rest_uri_port')}'
        )
    """
    order_qt_rest_legacy "SELECT * FROM view_p0_rest_legacy.${viewDb}.dialect_standard"

    sql "SET enable_sql_cache = true"
    order_qt_rest_before_refresh "SELECT * FROM view_p0_rest.${viewDb}.dialect_refresh"
    restView("dialect_refresh", [sparkSql, sqlRepresentation("doris", "SELECT CAST(43 AS INT) AS updated_value")])
    sql "REFRESH TABLE view_p0_rest.${viewDb}.dialect_refresh"
    order_qt_rest_after_refresh "SELECT * FROM view_p0_rest.${viewDb}.dialect_refresh"
    sql "SET enable_sql_cache = false"

    if (!"true".equalsIgnoreCase(config.get("enableHiveTest"))) {
        return
    }
    setHivePrefix("hive3")
    String hmsUri = "thrift://${host}:${config.get('hive3HmsPort')}"
    String hdfs = "hdfs://${host}:${config.get('hive3HdfsPort')}"
    String warehouse = "/user/hive/warehouse/${viewDb}.db"
    String webHdfs = "http://${host}:${config.get('hive3HdfsHttpPort') ?: '9870'}/webhdfs/v1"
    hive_docker "CREATE DATABASE IF NOT EXISTS ${viewDb}"
    hive_docker "DROP VIEW IF EXISTS ${viewDb}.dialect_standard"
    hive_docker "DROP VIEW IF EXISTS ${viewDb}.traditional_view"
    hive_docker "CREATE VIEW ${viewDb}.dialect_standard AS SELECT CAST(7 AS INT) AS spark_value"
    hive_docker "CREATE VIEW ${viewDb}.traditional_view AS SELECT CAST(9 AS INT) AS hive_value"

    // The Hive entry is a real VIRTUAL_VIEW. Store the standard Iceberg metadata as a separate HDFS object.
    String metadataPath = "${warehouse}/dialect_standard.metadata.json"
    def version = viewVersion([sparkSql, dorisSql])
    def viewMetadata = ["format-version": 1, "view-uuid": UUID.randomUUID().toString(),
                        location: "${hdfs}${warehouse}/dialect_standard", schemas: [schema],
                        "current-version-id": 1, versions: [version],
                        "version-log": [["version-id": 1, "timestamp-ms": version["timestamp-ms"]]]]
    String destination = request("PUT", "${webHdfs}${metadataPath}?op=CREATE&overwrite=true&user.name=hive",
            null, [307])
    request("PUT", destination, viewMetadata, [201])
    hive_docker """
        ALTER VIEW ${viewDb}.dialect_standard SET TBLPROPERTIES (
            'table_type' = 'ICEBERG-VIEW', 'metadata_location' = '${hdfs}${metadataPath}'
        )
    """

    sql "DROP CATALOG IF EXISTS view_p0_hms_default"
    sql """
        CREATE CATALOG view_p0_hms_default PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'hms', 'hive.metastore.uris' = '${hmsUri}',
            'hadoop.username' = 'hive'
        )
    """
    test {
        sql "SELECT * FROM view_p0_hms_default.${viewDb}.traditional_view"
        exception "iceberg.hms.hive-view.enabled=true or a Hive catalog"
    }

    sql "DROP CATALOG IF EXISTS view_p0_hive"
    sql "DROP CATALOG IF EXISTS view_p0_iceberg_hms"
    sql """
        CREATE CATALOG view_p0_hive PROPERTIES (
            'type' = 'hms', 'hive.metastore.uris' = '${hmsUri}', 'hadoop.username' = 'hive'
        )
    """
    sql """
        CREATE CATALOG view_p0_iceberg_hms PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'hms', 'hive.metastore.uris' = '${hmsUri}',
            'hadoop.username' = 'hive', 'iceberg.hms.hive-view.enabled' = 'true'
        )
    """
    order_qt_hive_catalog "SELECT * FROM view_p0_hive.${viewDb}.dialect_standard"
    order_qt_iceberg_hms_catalog "SELECT * FROM view_p0_iceberg_hms.${viewDb}.dialect_standard"
    order_qt_hive_traditional "SELECT * FROM view_p0_hive.${viewDb}.traditional_view"
    order_qt_iceberg_hms_traditional "SELECT * FROM view_p0_iceberg_hms.${viewDb}.traditional_view"
    test {
        sql "DROP VIEW view_p0_iceberg_hms.${viewDb}.traditional_view"
        exception "Use a Hive catalog"
    }
}
