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

// ALTER VIEW ... ADD DIALECT and ALTER VIEW ... MODIFY DIALECT store Doris SQL in a new version of an Iceberg view of
// an Iceberg HMS catalog with iceberg.view.dialect-mode = true. The new version keeps the view's UUID, schema and other
// SQL; the query is validated as a read of the view analyzes it; every other target is refused with its reason, and a
// refused statement leaves the view as it was. The views are registered in the metastore the way Iceberg's HiveCatalog
// registers them, and what each statement committed is read back from the metadata file the metastore points to.
suite("test_iceberg_view_dialect_ddl", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableIcebergTest"))
            || !"true".equalsIgnoreCase(config.get("enableHiveTest"))) {
        return
    }

    String host = config.get("externalEnvIp")
    String viewDb = "doris_iceberg_view_ddl_p0"
    String internalDb = "view_ddl_p0_internal"
    setHivePrefix("hive3")
    String hmsUri = "thrift://${host}:${config.get('hive3HmsPort')}"
    String hdfs = "hdfs://${host}:${config.get('hive3HdfsPort')}"
    String webHdfs = "http://${host}:${config.get('hive3HdfsHttpPort') ?: '9870'}/webhdfs/v1"
    String restUri = "http://${host}:${config.get('iceberg_rest_uri_port')}"
    String rest = "${restUri}/v1"
    String minioPort = config.get("iceberg_minio_port")

    // An HTTP call that does not follow redirects: WebHDFS answers CREATE and OPEN with the data node to talk to.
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
            return code == 200 && method == "GET" ? conn.inputStream.getText("UTF-8") : conn.getHeaderField("Location")
        } finally {
            conn.disconnect()
        }
    }
    def schemaOf = { String column ->
        [type: "struct", "schema-id": 0, fields: [[id: 1, name: column, required: true, type: "int"]]]
    }
    def ordersSchema = [type: "struct", "schema-id": 0, fields: [
            [id: 1, name: "customer_id", required: false, type: "long"],
            [id: 2, name: "amount", required: false, type: "decimal(20, 2)", doc: "total amount"]]]
    def sqlRepresentation = { String dialect, String text -> [type: "sql", dialect: dialect, sql: text] }
    def sparkSql = sqlRepresentation("spark", "SELECT CAST(7 AS INT) AS declared_col")
    def sparkOrders = sqlRepresentation("spark", "SELECT customer_id, SUM(amount) AS amount FROM orders "
            + "GROUP BY customer_id")
    def viewVersion = { List representations, Map extra ->
        ["version-id": 1, "schema-id": 0, "timestamp-ms": System.currentTimeMillis(),
         summary: ["engine-name": "spark"], "default-namespace": [viewDb], representations: representations] + extra
    }

    // An Iceberg view registered the way Iceberg's HiveCatalog does: a VIRTUAL_VIEW entry whose view text is a copy of
    // one SQL, marked ICEBERG-VIEW and pointing to the view's metadata file, which Spark wrote. Returns its UUID.
    // extra goes into the view's version, metadataExtra into its metadata, such as its properties.
    def icebergHmsView = { String name, String hiveSql, List representations, Map viewSchema, Map extra = [:],
            Map metadataExtra = [:] ->
        hive_docker "DROP VIEW IF EXISTS ${viewDb}.${name}"
        hive_docker "CREATE VIEW ${viewDb}.${name} AS ${hiveSql}"
        String warehouse = "/user/hive/warehouse/${viewDb}.db"
        String metadataPath = "${warehouse}/${name}.metadata.json"
        String uuid = UUID.randomUUID().toString()
        def version = viewVersion(representations, extra)
        def viewMetadata = ["format-version": 1, "view-uuid": uuid, location: "${hdfs}${warehouse}/${name}",
                            schemas: [viewSchema], "current-version-id": 1, versions: [version],
                            "version-log": [["version-id": 1, "timestamp-ms": version["timestamp-ms"]]]] + metadataExtra
        String destination = request("PUT", "${webHdfs}${metadataPath}?op=CREATE&overwrite=true&user.name=hive",
                null, [307])
        request("PUT", destination, viewMetadata, [201])
        hive_docker """
            ALTER VIEW ${viewDb}.${name} SET TBLPROPERTIES (
                'table_type' = 'ICEBERG-VIEW', 'metadata_location' = '${hdfs}${metadataPath}'
            )
        """
        return uuid
    }
    // The metadata file the metastore entry points to now, read without Doris.
    def currentMetadata = { String name ->
        // The value comes alone or after the key, depending on the Hive version.
        String location = hive_docker("SHOW TBLPROPERTIES ${viewDb}.${name}('metadata_location')")
                .collect { row -> row.collect { it.toString() } }.flatten()
                .find { it.contains("hdfs://") }
        location = location.substring(location.indexOf("hdfs://")).trim()
        String path = new URI(location).path
        String data = request("GET", "${webHdfs}${path}?op=OPEN&user.name=hive", null, [307])
        HttpURLConnection conn = (HttpURLConnection) new URL(data).openConnection()
        conn.connectTimeout = 10000
        conn.readTimeout = 10000
        byte[] bytes
        try {
            bytes = conn.inputStream.bytes
        } finally {
            conn.disconnect()
        }
        // Iceberg writes view metadata gzip-compressed by default (write.metadata.compression-codec).
        InputStream input = new ByteArrayInputStream(bytes)
        if (bytes.length > 1 && (bytes[0] & 0xff) == 0x1f && (bytes[1] & 0xff) == 0x8b) {
            input = new java.util.zip.GZIPInputStream(input)
        }
        return new JsonSlurper().parse(input, "UTF-8")
    }
    // What the current version of a view's metadata keeps, one column per fact.
    def metadataProbe = { String tag, String name, String uuid ->
        def metadata = currentMetadata(name)
        def current = metadata.versions.find { it["version-id"] == metadata["current-version-id"] }
        def schema = metadata.schemas.find { it["schema-id"] == current["schema-id"] }
        String dialects = current.representations.collect { "${it.dialect}: ${it.sql}" }.join(" | ")
        String fields = schema.fields.collect { "${it.id} ${it.name} ${it.doc ?: ''}".trim() }.join(", ")
        "order_qt_${tag}" """
            SELECT ${metadata["view-uuid"] == uuid ? 1 : 0} AS same_uuid,
                   ${metadata["current-version-id"]} AS current_version,
                   '${metadata.versions.collect { it["version-id"] }.sort().join(",")}' AS versions,
                   '${metadata["version-log"].collect { it["version-id"] }.join(",")}' AS version_log,
                   ${current["schema-id"]} AS schema_id,
                   ${metadata.schemas.size()} AS schema_count,
                   '${fields}' AS fields,
                   '${dialects.replace("'", "''")}' AS dialects,
                   '${current.summary["engine-name"]}' AS engine,
                   '${current["default-catalog"] ?: ""}' AS default_catalog,
                   '${current["default-namespace"].join(".")}' AS default_namespace
        """
    }

    // The Doris table the views read through iceberg.view.catalog-mapping.spark_cat = internal.
    sql "CREATE DATABASE IF NOT EXISTS internal.${internalDb}"
    sql "DROP TABLE IF EXISTS internal.${internalDb}.orders"
    sql """
        CREATE TABLE internal.${internalDb}.orders (customer_id BIGINT, amount DECIMAL(10, 2))
        DUPLICATE KEY(customer_id) DISTRIBUTED BY HASH(customer_id) BUCKETS 1 PROPERTIES ('replication_num' = '1')
    """
    sql "INSERT INTO internal.${internalDb}.orders VALUES (1, 10.50), (1, 4.50), (2, 3.00)"
    sql "DROP TABLE IF EXISTS internal.${internalDb}.customer_tags"
    sql """
        CREATE TABLE internal.${internalDb}.customer_tags (customer_id BIGINT, tags BITMAP BITMAP_UNION)
        AGGREGATE KEY(customer_id) DISTRIBUTED BY HASH(customer_id) BUCKETS 1 PROPERTIES ('replication_num' = '1')
    """
    sql "DROP VIEW IF EXISTS internal.${internalDb}.doris_view"
    sql "CREATE VIEW internal.${internalDb}.doris_view AS SELECT CAST(1 AS INT) AS declared_col"

    hive_docker "DROP DATABASE IF EXISTS ${viewDb} CASCADE"
    hive_docker "CREATE DATABASE ${viewDb}"
    String addUuid = icebergHmsView("ddl_add", "SELECT CAST(7 AS INT) AS declared_col", [sparkSql],
            schemaOf("declared_col"))
    String modifyUuid = icebergHmsView("ddl_modify", "SELECT CAST(7 AS INT) AS declared_col",
            [sparkSql, sqlRepresentation("DoRiS", "SELECT CAST(42 AS INT) AS declared_col")], schemaOf("declared_col"))
    String refusedUuid = icebergHmsView("ddl_refused", "SELECT CAST(7 AS INT) AS declared_col", [sparkSql],
            schemaOf("declared_col"))
    // A view whose Doris SQL reads ddl_refused: SQL for ddl_refused that reads it closes a cycle.
    icebergHmsView("ddl_reader", "SELECT CAST(7 AS INT) AS declared_col",
            [sqlRepresentation("doris", "SELECT declared_col FROM ddl_refused")], schemaOf("declared_col"))
    String mappedUuid = icebergHmsView("ddl_mapped",
            "SELECT CAST(1 AS BIGINT) AS customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount", [sparkOrders], ordersSchema,
            ["default-catalog": "spark_cat", "default-namespace": [internalDb]])
    icebergHmsView("ddl_priv", "SELECT CAST(1 AS BIGINT) AS customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount",
            [sparkOrders], ordersSchema, ["default-catalog": "spark_cat", "default-namespace": [internalDb]])
    String definerUuid = icebergHmsView("ddl_definer", "SELECT CAST(7 AS INT) AS declared_col", [sparkSql],
            schemaOf("declared_col"), [:], [properties: [security: "definer"]])
    hive_docker "CREATE VIEW ${viewDb}.traditional_view AS SELECT CAST(9 AS INT) AS hive_value"

    String hmsProps = "'type' = 'iceberg', 'iceberg.catalog.type' = 'hms', 'hive.metastore.uris' = '${hmsUri}', " +
            "'hadoop.username' = 'hive'"
    String hiveProps = "'type' = 'hms', 'hive.metastore.uris' = '${hmsUri}', 'hadoop.username' = 'hive'"
    String hms = "view_ddl_p0_hms"
    String hmsOff = "view_ddl_p0_hms_off"
    String hive = "view_ddl_p0_hive"
    String hiveOff = "view_ddl_p0_hive_off"
    sql "DROP CATALOG IF EXISTS ${hms}"
    sql """CREATE CATALOG ${hms} PROPERTIES (${hmsProps}, 'iceberg.view.dialect-mode' = 'true',
            'iceberg.hms.hive-view.enabled' = 'true', 'iceberg.view.catalog-mapping.spark_cat' = 'internal')"""
    sql "DROP CATALOG IF EXISTS ${hmsOff}"
    sql "CREATE CATALOG ${hmsOff} PROPERTIES (${hmsProps})"
    sql "DROP CATALOG IF EXISTS ${hive}"
    sql "CREATE CATALOG ${hive} PROPERTIES (${hiveProps}, 'iceberg.view.dialect-mode' = 'true')"
    sql "DROP CATALOG IF EXISTS ${hiveOff}"
    sql "CREATE CATALOG ${hiveOff} PROPERTIES (${hiveProps})"
    String v = "${hms}.${viewDb}"
    sql "DROP TABLE IF EXISTS ${v}.ddl_table"
    sql "CREATE TABLE ${v}.ddl_table (k INT)"

    // ---------- ADD: a view Spark wrote gains Doris SQL, which Doris then runs ----------
    test {
        sql "SELECT * FROM ${v}.ddl_add"
        exception "no executable SQL representation"
    }
    sql "ALTER VIEW ${v}.ddl_add ADD DIALECT AS SELECT CAST(42 AS INT) AS declared_col"
    order_qt_add_select "SELECT * FROM ${v}.ddl_add"
    order_qt_add_dialects "SHOW VIEW DIALECTS FROM ${v}.ddl_add"
    metadataProbe("add_metadata", "ddl_add", addUuid)
    // The new version records engine-name doris, by which a catalog without dialect mode picks the SQL it runs.
    order_qt_add_select_dialect_off "SELECT * FROM ${hmsOff}.${viewDb}.ddl_add"
    // The metastore entry keeps its copy of the first SQL, Spark's, which a Hive catalog without dialect mode runs.
    order_qt_add_select_hive_off "SELECT * FROM ${hiveOff}.${viewDb}.ddl_add"
    test {
        sql "ALTER VIEW ${v}.ddl_add ADD DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "already has Doris SQL (dialect 'doris'); use MODIFY DIALECT"
    }

    // ---------- MODIFY: in place, under the stored spelling; the same SQL again writes nothing ----------
    sql "ALTER VIEW ${v}.ddl_modify MODIFY DIALECT AS SELECT CAST(43 AS INT) AS declared_col"
    order_qt_modify_select "SELECT * FROM ${v}.ddl_modify"
    sql "ALTER VIEW ${v}.ddl_modify MODIFY DIALECT AS SELECT CAST(43 AS INT) AS declared_col"
    order_qt_modify_dialects "SHOW VIEW DIALECTS FROM ${v}.ddl_modify"
    metadataProbe("modify_metadata", "ddl_modify", modifyUuid)
    test {
        sql "ALTER VIEW ${v}.ddl_refused MODIFY DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "has no Doris SQL; use ADD DIALECT"
    }

    // ---------- The query is analyzed as a read of the view analyzes it ----------
    // In the view's saved namespace, an internal database reached through the catalog mapping, whatever database
    // the session is in; the field ids, comments and the naming context stay.
    sql "SWITCH ${hms}"
    sql "USE ${viewDb}"
    test {
        // Doris's SUM of a DECIMAL(10, 2) is a DECIMAL(38, 2), wider than the declared DECIMAL(20, 2).
        sql "ALTER VIEW ddl_mapped ADD DIALECT AS SELECT customer_id, SUM(amount) AS amount FROM orders " +
                "GROUP BY customer_id"
        exception "Column amount of the query returns DECIMALV3(38, 2), which does not widen to its type"
    }
    sql "ALTER VIEW ddl_mapped ADD DIALECT AS SELECT customer_id, CAST(SUM(amount) AS DECIMAL(20, 2)) AS amount " +
            "FROM orders GROUP BY customer_id"
    sql "SWITCH internal"
    order_qt_mapped_select "SELECT * FROM ${v}.ddl_mapped"
    metadataProbe("mapped_metadata", "ddl_mapped", mappedUuid)

    // Refused queries; the view stays at version 1.
    def refused = [
            ["SELECT CAST(1 AS INT) AS declared_col, CAST(2 AS INT) AS other", "The query returns 2 columns"],
            ["SELECT CAST(1 AS INT) AS other", "Column 1 of the query is named other, but view"],
            ["SELECT CAST(1 AS BIGINT) AS declared_col", "which does not widen to its type INT"],
            ["SELECT declared_col FROM ddl_refused", "Circular external view reference"],
            ["SELECT declared_col FROM ddl_reader", "Circular external view reference"],
            ["SELECT declared_col FROM missing_view", "does not exist"],
            // Passes the analysis; a read's rewrite refuses it, and so does the statement.
            ["SELECT CAST(1 AS INT) AS declared_col FROM spark_cat.${internalDb}.orders o WHERE customer_id IN " +
                     "(SELECT tags FROM spark_cat.${internalDb}.customer_tags t WHERE t.customer_id = o.customer_id)",
             "In bitmap does not support correlated subquery"]]
    for (def query : refused) {
        test {
            sql "ALTER VIEW ${v}.ddl_refused ADD DIALECT AS ${query[0]}"
            exception query[1]
        }
    }
    order_qt_refused_dialects "SHOW VIEW DIALECTS FROM ${v}.ddl_refused"
    metadataProbe("refused_metadata", "ddl_refused", refusedUuid)

    // ---------- Refused targets ----------
    // A read refuses a view that requires definer rights, so Doris SQL stored in it would never run.
    test {
        sql "ALTER VIEW ${v}.ddl_definer ADD DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "View ${v}.ddl_definer requires definer rights, which Doris does not support"
    }
    metadataProbe("definer_metadata", "ddl_definer", definerUuid)
    // A traditional Hive view is read as its single stored definition, without versions.
    test {
        sql "ALTER VIEW ${v}.traditional_view ADD DIALECT AS SELECT CAST(9 AS INT) AS hive_value"
        exception "View ${v}.traditional_view is not versioned, so it cannot store SQL per dialect"
    }
    test {
        sql "ALTER VIEW ${v}.ddl_table ADD DIALECT AS SELECT CAST(1 AS INT) AS k"
        exception "${v}.ddl_table is not a view"
    }
    test {
        sql "ALTER VIEW internal.${internalDb}.doris_view ADD DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "is a Doris view; use ALTER VIEW ... AS to change its query"
    }
    // Only an Iceberg HMS catalog in dialect mode declares that it writes view dialects.
    String unsupported = "does not support ALTER VIEW ... ADD DIALECT"
    test {
        sql "ALTER VIEW ${hmsOff}.${viewDb}.ddl_refused ADD DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "Catalog ${hmsOff} ${unsupported}"
    }
    test {
        sql "ALTER VIEW ${hive}.${viewDb}.ddl_refused ADD DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "Catalog ${hive} ${unsupported}"
    }
    // An Iceberg REST commit asserts only the view's UUID, so a REST catalog is refused even in dialect mode.
    String restViews = "${rest}/namespaces/${viewDb}/views"
    request("POST", "${rest}/namespaces", [namespace: [viewDb]], [200, 201, 409])
    request("DELETE", "${restViews}/ddl_rest", null, [200, 204, 404])
    request("POST", restViews, [name: "ddl_rest", schema: schemaOf("declared_col"),
            "view-version": viewVersion([sparkSql], [:])], [200, 201])
    String restCatalog = "view_ddl_p0_rest"
    sql "DROP CATALOG IF EXISTS ${restCatalog}"
    sql """CREATE CATALOG ${restCatalog} PROPERTIES ('type' = 'iceberg', 'iceberg.catalog.type' = 'rest',
            'uri' = '${restUri}', 's3.access_key' = 'admin', 's3.secret_key' = 'password',
            's3.endpoint' = 'http://${host}:${minioPort}', 's3.region' = 'us-east-1',
            'iceberg.view.dialect-mode' = 'true')"""
    test {
        sql "ALTER VIEW ${restCatalog}.${viewDb}.ddl_rest ADD DIALECT AS SELECT CAST(1 AS INT) AS declared_col"
        exception "Catalog ${restCatalog} ${unsupported}"
    }

    // ---------- Privileges: ALTER on the view, and SELECT on what the query reads ----------
    String editor = "view_ddl_p0_editor"
    String password = "ViewDdl_p0_editor1!"
    String privSql = "ALTER VIEW ${v}.ddl_priv ADD DIALECT AS SELECT customer_id, " +
            "CAST(SUM(amount) AS DECIMAL(20, 2)) AS amount FROM orders GROUP BY customer_id"
    sql "DROP USER IF EXISTS '${editor}'"
    sql "CREATE USER '${editor}' IDENTIFIED BY '${password}'"
    sql "GRANT SELECT_PRIV ON regression_test TO ${editor}"
    // Without ALTER on the view: a query that reads no table, so only the ALTER check can refuse it.
    connect(editor, password, context.config.jdbcUrl) {
        test {
            sql "ALTER VIEW ${v}.ddl_priv ADD DIALECT AS SELECT CAST(1 AS BIGINT) AS customer_id, " +
                    "CAST(0 AS DECIMAL(20, 2)) AS amount"
            exception "the (Admin_priv,Alter_priv) privilege(s) on table ddl_priv"
        }
    }
    sql "GRANT ALTER_PRIV ON ${hms}.${viewDb}.ddl_priv TO ${editor}"
    connect(editor, password, context.config.jdbcUrl) {
        test {
            sql privSql
            exception "orders"
        }
    }
    // SELECT on one column: a query that compares another column in an IN subquery is checked on it as well.
    sql "GRANT SELECT_PRIV(customer_id) ON internal.${internalDb}.orders TO ${editor}"
    connect(editor, password, context.config.jdbcUrl) {
        test {
            sql "ALTER VIEW ${v}.ddl_priv ADD DIALECT AS SELECT customer_id, CAST(0 AS DECIMAL(20, 2)) AS amount " +
                    "FROM orders WHERE amount IN (SELECT CAST(4.50 AS DECIMAL(10, 2)))"
            exception "[internal].[${internalDb}].[orders].[amount]"
        }
    }
    sql "GRANT SELECT_PRIV ON internal.${internalDb}.orders TO ${editor}"
    connect(editor, password, context.config.jdbcUrl) {
        sql privSql
    }
    order_qt_priv_select "SELECT * FROM ${v}.ddl_priv"
}
