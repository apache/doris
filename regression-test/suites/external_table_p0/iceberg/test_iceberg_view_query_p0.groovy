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

// Pins how Iceberg views read under every combination of the four view catalog properties, through Iceberg REST,
// Iceberg HMS and Hive catalogs:
//   m: iceberg.view.dialect-mode            (default false; true runs the Doris SQL stored in the view)
//   h: iceberg.hms.hive-view.enabled        (default false; Iceberg HMS catalogs only)
//   c: iceberg.view.catalog-mapping.<name>  (default none)
//   d: iceberg.view.compatible-dialects     (default spark; d1 sets it empty)
// Both modes expose declared column names, even when the chosen SQL uses a different alias.
suite("test_iceberg_view_query_p0", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableIcebergTest"))) {
        return
    }

    String host = config.get("externalEnvIp")
    String restUri = "http://${host}:${config.get('iceberg_rest_uri_port')}"
    String rest = "${restUri}/v1"
    String minioPort = config.get("iceberg_minio_port")
    String viewDb = "doris_iceberg_view_query_p0"
    String nestedDb = "${viewDb}_other"
    String internalDb = "view_p0_internal_db"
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
    def schemaOf = { String column ->
        [type: "struct", "schema-id": 0, fields: [[id: 1, name: column, required: true, type: "int"]]]
    }
    def sqlRepresentation = { String dialect, String text -> [type: "sql", dialect: dialect, sql: text] }
    def sparkSql = sqlRepresentation("spark", "SELECT CAST(7 AS INT) AS spark_value")
    def dorisSql = sqlRepresentation("DoRiS", "SELECT CAST(42 AS INT) AS doris_value")
    def crossSql = sqlRepresentation("doris", "SELECT k FROM src_cat.${internalDb}.view_p0_internal_tbl")
    def viewVersion = { List representations, Map extra = [:] ->
        ["version-id": 1, "schema-id": 0, "timestamp-ms": System.currentTimeMillis(),
         summary: ["engine-name": "Spark"], "default-namespace": [viewDb], representations: representations] + extra
    }
    // options: namespace, schema, version (extra view-version fields), properties
    def restView = { String name, List representations, Map options = [:] ->
        String views = "${rest}/namespaces/${options.namespace ?: viewDb}/views"
        request("DELETE", "${views}/${name}", null, [200, 204, 404])
        def body = [name: name, schema: options.schema ?: schemaOf("declared_col"),
                    "view-version": viewVersion(representations, options.version ?: [:])]
        if (options.properties) {
            body.properties = options.properties
        }
        request("POST", views, body, [200, 201])
        // The REST fixture replaces the summary on create. Commit the same SQL as version 2 so the current version
        // keeps engine-name=Spark, which the original read rule uses to pick the SQL.
        String path = "${views}/${name}"
        def created = new JsonSlurper().parseText(new URL(path).getText("UTF-8")).metadata
        def current = viewVersion(representations, options.version ?: [:])
        current["version-id"] = 2
        request("POST", path, [requirements: [[type: "assert-view-uuid", uuid: created["view-uuid"]]],
                updates: [[action: "add-view-version", "view-version": current],
                          [action: "set-current-view-version", "view-version-id": -1]]], [200])
    }
    // A probe's rows go to the .out file under its tag; a probe that must fail asserts its error instead.
    def probe = { String tag, String query, String error ->
        if (error == null) {
            "order_qt_${tag}"(query)
        } else {
            test {
                sql query
                exception error
            }
        }
    }
    def combos = []
    for (m in [false, true]) {
        for (h in [false, true]) {
            for (c in [false, true]) {
                for (d in [false, true]) {
                    combos << [m: m, h: h, c: c, d: d]
                }
            }
        }
    }
    def defaults = [m: false, h: false, c: false, d: false]
    def comboName = { String type, Map k ->
        "view_p0_${type}_m${k.m ? 1 : 0}_h${k.h ? 1 : 0}_c${k.c ? 1 : 0}_d${k.d ? 1 : 0}".toString()
    }
    def viewProps = { String catalog, Map k ->
        def props = []
        if (k.m) {
            props << "'iceberg.view.dialect-mode' = 'true'"
        }
        if (k.h) {
            props << "'iceberg.hms.hive-view.enabled' = 'true'"
        }
        if (k.c) {
            props << "'iceberg.view.catalog-mapping.spark_cat' = '${catalog}'"
            props << "'iceberg.view.catalog-mapping.src_cat' = 'internal'"
        }
        if (k.d) {
            props << "'iceberg.view.compatible-dialects' = ''"
        }
        return props.collect { ", ${it}" }.join("")
    }
    String explicitDefaults = ", 'iceberg.view.dialect-mode' = 'false', 'iceberg.hms.hive-view.enabled' = 'false'" +
            ", 'iceberg.view.compatible-dialects' = 'spark'"
    String hiveViewRejected = "iceberg.hms.hive-view.enabled=true is supported only by Iceberg HMS catalogs"

    // A Doris table that views reach through iceberg.view.catalog-mapping.src_cat = internal.
    sql "CREATE DATABASE IF NOT EXISTS internal.${internalDb}"
    sql "DROP TABLE IF EXISTS internal.${internalDb}.view_p0_internal_tbl"
    sql """
        CREATE TABLE internal.${internalDb}.view_p0_internal_tbl (k INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')
    """
    sql "INSERT INTO internal.${internalDb}.view_p0_internal_tbl VALUES (6)"
    // String columns of an internal table are VARCHAR or STRING, never the STRING an Iceberg view declares.
    sql "DROP TABLE IF EXISTS internal.${internalDb}.view_p0_internal_str"
    sql """
        CREATE TABLE internal.${internalDb}.view_p0_internal_str (k INT, name VARCHAR(64), note STRING)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')
    """
    sql "INSERT INTO internal.${internalDb}.view_p0_internal_str VALUES (6, 'alice', 'gold')"

    // ---------- Iceberg REST ----------
    request("POST", "${rest}/namespaces", [namespace: [viewDb]], [200, 201, 409])
    request("POST", "${rest}/namespaces", [namespace: [nestedDb]], [200, 201, 409])
    restView("dialect_standard", [sparkSql, dorisSql])
    restView("dialect_refresh", [sparkSql, dorisSql])
    restView("dialect_spark_only", [sparkSql])
    restView("dialect_nested", [sqlRepresentation("doris", "SELECT declared_col FROM dialect_standard")],
            [namespace: nestedDb])
    restView("dialect_drift", [sqlRepresentation("doris", "SELECT 'wrong' AS value")])
    restView("dialect_cycle", [sqlRepresentation("doris", "SELECT declared_col FROM dialect_cycle")])
    restView("dialect_definer", [sparkSql, dorisSql], [properties: [security: "definer"]])
    restView("dialect_mapped", [sqlRepresentation("doris", "SELECT * FROM dialect_standard")],
            [version: ["default-catalog": "spark_cat"]])
    restView("dialect_cross", [crossSql], [schema: schemaOf("k")])
    restView("dialect_priv", [sqlRepresentation("spark", "SELECT * FROM dialect_standard"),
                              sqlRepresentation("doris", "SELECT * FROM dialect_standard")])
    // Ordinary bodies whose Doris types differ from the declared Iceberg types only by widening: an internal
    // VARCHAR column, upper() over a STRING column, a string literal, an uncast integer literal, a DATETIME(0), a
    // DECIMAL(10,2) and a FLOAT, declared as string, int, timestamp, decimal(20, 2) and double.
    def typesSchema = [type: "struct", "schema-id": 0, fields: [
            [id: 1, name: "k", required: false, type: "int"],
            [id: 2, name: "name", required: false, type: "string"],
            [id: 3, name: "note_uc", required: false, type: "string"],
            [id: 4, name: "channel", required: false, type: "string"],
            [id: 5, name: "answer", required: false, type: "int"],
            [id: 6, name: "ts", required: false, type: "timestamp"],
            [id: 7, name: "amount", required: false, type: "decimal(20, 2)"],
            [id: 8, name: "ratio", required: false, type: "double"]]]
    String typesSql = "SELECT k, name, upper(note) AS note_uc, 'web' AS channel, 42 AS answer, " +
            "CAST('2024-01-02 03:04:05' AS DATETIME) AS ts, CAST(1.5 AS DECIMAL(10,2)) AS amount, " +
            "CAST(1.5 AS FLOAT) AS ratio FROM src_cat.${internalDb}.view_p0_internal_str"
    restView("dialect_types", [sqlRepresentation("doris", typesSql)], [schema: typesSchema])
    // Narrowing, a different column count and a body that writes a file still fail.
    restView("dialect_narrow", [sqlRepresentation("doris", "SELECT CAST(1 AS BIGINT) AS declared_col")])
    restView("dialect_count", [sqlRepresentation("doris", "SELECT CAST(1 AS INT) AS a, CAST(2 AS INT) AS b")])
    restView("dialect_outfile", [sqlRepresentation("doris",
            "SELECT CAST(1 AS INT) AS declared_col INTO OUTFILE 'file:///tmp/view_p0_outfile_' FORMAT AS CSV")])
    // An unqualified function resolves in the GLOBAL scope only, whatever database the reader is in.
    restView("dialect_udf", [sqlRepresentation("doris", "SELECT view_p0_scope_fn(-6) AS declared_col")],
            [schema: [type: "struct", "schema-id": 0,
                      fields: [[id: 1, name: "declared_col", required: false, type: "long"]]]])
    // The caller's privileges reach the internal table also through a CTE and an IN subquery.
    String internalTbl = "src_cat.${internalDb}.view_p0_internal_tbl"
    restView("dialect_cross_cte", [sqlRepresentation("doris",
            "WITH s AS (SELECT k FROM ${internalTbl}) SELECT k FROM s")], [schema: schemaOf("k")])
    restView("dialect_cross_in", [sqlRepresentation("doris",
            "SELECT k FROM (SELECT CAST(6 AS INT) AS k) t WHERE k IN (SELECT k FROM ${internalTbl})")],
            [schema: schemaOf("k")])
    // An Iceberg table of the view's namespace, named without a qualifier. The Spark SQL and the Doris SQL read
    // different partitions, so the result shows which one ran.
    restView("dialect_data", [sqlRepresentation("spark", "SELECT k FROM view_p0_data WHERE p = 1"),
                              sqlRepresentation("doris", "SELECT k FROM view_p0_data WHERE p = 2")],
            [schema: [type: "struct", "schema-id": 0, fields: [[id: 1, name: "k", required: false, type: "int"]]]])

    String restProps = """'type' = 'iceberg', 'iceberg.catalog.type' = 'rest', 'uri' = '${restUri}',
            's3.access_key' = 'admin', 's3.secret_key' = 'password',
            's3.endpoint' = 'http://${host}:${minioPort}', 's3.region' = 'us-east-1'"""
    // The table dialect_data reads, written through a catalog with the default properties.
    sql "DROP CATALOG IF EXISTS view_p0_rest_writer"
    sql "CREATE CATALOG view_p0_rest_writer PROPERTIES (${restProps})"
    sql "DROP TABLE IF EXISTS view_p0_rest_writer.${viewDb}.view_p0_data"
    sql "CREATE TABLE view_p0_rest_writer.${viewDb}.view_p0_data (k INT, p INT) PARTITION BY LIST (p) ()"
    sql "INSERT INTO view_p0_rest_writer.${viewDb}.view_p0_data VALUES (11, 1), (12, 2)"
    def restProbes = { String c, Map k ->
        String v = "${c}.${viewDb}"
        probe("${c}_standard", "SELECT * FROM ${v}.dialect_standard", null)
        String declared = "SELECT declared_col FROM ${v}.dialect_standard"
        if (k.m) {
            probe("${c}_declared_name", declared, null)
        }
        probe("${c}_spark_only", "SELECT * FROM ${v}.dialect_spark_only",
                k.m ? "no executable SQL representation" : null)
        probe("${c}_spark_only_desc", "DESC ${v}.dialect_spark_only", null)
        probe("${c}_drift", "SELECT * FROM ${v}.dialect_drift",
                k.m ? "returns VARCHAR(5), which does not widen to its declared type INT" : null)
        String nested = "SELECT * FROM ${c}.${nestedDb}.dialect_nested"
        if (!k.m) {
            quickTest("${c}_declared_name", declared, "SELECT * FROM ${v}.dialect_standard")
            quickTest("${c}_nested", nested, declared)
        } else {
            probe("${c}_nested", nested, null)
            // Without dialect mode a view that reads itself still recurses as it always did, so it is not probed.
            probe("${c}_cycle", "SELECT * FROM ${v}.dialect_cycle", "Circular external view reference")
        }
        probe("${c}_definer", "SELECT * FROM ${v}.dialect_definer", k.m ? "requires definer rights" : null)
        probe("${c}_mapped", "SELECT * FROM ${v}.dialect_mapped",
                k.m && !k.c ? "Missing catalog mapping for spark_cat" : null)
        probe("${c}_cross", "SELECT * FROM ${v}.dialect_cross",
                !k.m ? "Catalog src_cat does not exist" : (k.c ? null : "Missing catalog mapping for src_cat"))
        probe("${c}_data", "SELECT * FROM ${v}.dialect_data", null)
        probe("${c}_show_create_view", "SHOW CREATE VIEW ${v}.dialect_standard", k.m ? null : "is not VIEW")
        probe("${c}_show_create_table", "SHOW CREATE TABLE ${v}.dialect_standard", null)
        probe("${c}_spark_only_show_create_table", "SHOW CREATE TABLE ${v}.dialect_spark_only",
                k.m ? "no executable SQL representation" : null)
        probe("${c}_show_dialects", "SHOW VIEW DIALECTS FROM ${v}.dialect_standard", null)
        probe("${c}_spark_only_show_dialects", "SHOW VIEW DIALECTS FROM ${v}.dialect_spark_only", null)
    }
    for (k in combos) {
        String c = comboName("rest", k)
        sql "DROP CATALOG IF EXISTS ${c}"
        String create = "CREATE CATALOG ${c} PROPERTIES (${restProps}${viewProps(c, k)})"
        if (k.h) {
            test {
                sql create
                exception hiveViewRejected
            }
            continue
        }
        sql create
        restProbes(c, k)
    }
    sql "DROP CATALOG IF EXISTS view_p0_rest_explicit_defaults"
    sql "CREATE CATALOG view_p0_rest_explicit_defaults PROPERTIES (${restProps}${explicitDefaults})"
    restProbes("view_p0_rest_explicit_defaults", defaults)

    sql "DROP CATALOG IF EXISTS view_p0_rest_invalid"
    test {
        sql "CREATE CATALOG view_p0_rest_invalid PROPERTIES (${restProps}, 'iceberg.view.dialect-mode' = 'compatible')"
        exception "The parameter iceberg.view.dialect-mode is wrong"
    }
    test {
        sql """CREATE CATALOG view_p0_rest_invalid PROPERTIES (${restProps},
                'iceberg.view.compatible-dialects' = 'spark,hive')"""
        exception "iceberg.view.compatible-dialects currently accepts only spark"
    }

    // Turning the switch on or off with ALTER CATALOG changes how the catalog reads views.
    sql "DROP CATALOG IF EXISTS view_p0_rest_alter"
    sql "CREATE CATALOG view_p0_rest_alter PROPERTIES (${restProps})"
    order_qt_rest_alter_default "SELECT * FROM view_p0_rest_alter.${viewDb}.dialect_standard"
    sql "ALTER CATALOG view_p0_rest_alter SET PROPERTIES ('iceberg.view.dialect-mode' = 'true')"
    order_qt_rest_alter_on "SELECT * FROM view_p0_rest_alter.${viewDb}.dialect_standard"
    test {
        sql "ALTER CATALOG view_p0_rest_alter SET PROPERTIES ('iceberg.view.dialect-mode' = 'compatible')"
        exception "The parameter iceberg.view.dialect-mode is wrong"
    }
    sql "ALTER CATALOG view_p0_rest_alter SET PROPERTIES ('iceberg.view.dialect-mode' = 'false')"
    order_qt_rest_alter_off "SELECT * FROM view_p0_rest_alter.${viewDb}.dialect_standard"

    // Dialect mode checks the caller's privileges on what a view reads; without it the view's privilege suffices.
    String restOff = comboName("rest", defaults)
    String restOn = comboName("rest", defaults + [m: true])
    sql "DROP USER IF EXISTS 'view_p0_invoker'"
    sql "CREATE USER 'view_p0_invoker' IDENTIFIED BY 'ViewP0_invoker123!'"
    sql "GRANT SELECT_PRIV ON regression_test TO view_p0_invoker"
    sql "GRANT SELECT_PRIV ON ${restOff}.${viewDb}.dialect_priv TO view_p0_invoker"
    sql "GRANT SELECT_PRIV ON ${restOn}.${viewDb}.dialect_priv TO view_p0_invoker"
    connect("view_p0_invoker", "ViewP0_invoker123!", context.config.jdbcUrl) {
        order_qt_rest_invoker_off "SELECT * FROM ${restOff}.${viewDb}.dialect_priv"
        test {
            sql "SELECT * FROM ${restOn}.${viewDb}.dialect_priv"
            exception "[dialect_standard].[declared_col]"
        }
    }
    sql "GRANT SELECT_PRIV ON ${restOn}.${viewDb}.dialect_standard TO view_p0_invoker"
    connect("view_p0_invoker", "ViewP0_invoker123!", context.config.jdbcUrl) {
        order_qt_rest_invoker_on "SELECT * FROM ${restOn}.${viewDb}.dialect_priv"
    }
    // ... and down to the internal table a view reaches through iceberg.view.catalog-mapping, also when the body
    // reads it in a CTE or an IN subquery.
    String restMapped = comboName("rest", defaults + [m: true, c: true])
    def crossViews = ["dialect_cross", "dialect_cross_cte", "dialect_cross_in"]
    for (String name : crossViews) {
        sql "GRANT SELECT_PRIV ON ${restMapped}.${viewDb}.${name} TO view_p0_invoker"
    }
    connect("view_p0_invoker", "ViewP0_invoker123!", context.config.jdbcUrl) {
        for (String name : crossViews) {
            test {
                sql "SELECT * FROM ${restMapped}.${viewDb}.${name}"
                exception "view_p0_internal_tbl"
            }
        }
    }
    sql "GRANT SELECT_PRIV ON internal.${internalDb}.view_p0_internal_tbl TO view_p0_invoker"
    connect("view_p0_invoker", "ViewP0_invoker123!", context.config.jdbcUrl) {
        order_qt_rest_invoker_cross "SELECT * FROM ${restMapped}.${viewDb}.dialect_cross"
        order_qt_rest_invoker_cross_cte "SELECT * FROM ${restMapped}.${viewDb}.dialect_cross_cte"
        order_qt_rest_invoker_cross_in "SELECT * FROM ${restMapped}.${viewDb}.dialect_cross_in"
    }

    // REFRESH picks up a new view version in both modes.
    sql "SET enable_sql_cache = true"
    order_qt_rest_refresh_off_before "SELECT * FROM ${restOff}.${viewDb}.dialect_refresh"
    order_qt_rest_refresh_on_before "SELECT * FROM ${restOn}.${viewDb}.dialect_refresh"
    restView("dialect_refresh", [sqlRepresentation("spark", "SELECT CAST(8 AS INT) AS spark_value"),
                                 sqlRepresentation("doris", "SELECT CAST(43 AS INT) AS updated_value")])
    sql "REFRESH TABLE ${restOff}.${viewDb}.dialect_refresh"
    sql "REFRESH TABLE ${restOn}.${viewDb}.dialect_refresh"
    order_qt_rest_refresh_off_after "SELECT * FROM ${restOff}.${viewDb}.dialect_refresh"
    order_qt_rest_refresh_on_after "SELECT * FROM ${restOn}.${viewDb}.dialect_refresh"
    sql "SET enable_sql_cache = false"

    // Dialect mode names and counts a view's columns by the version the statement reads, also while the schema
    // cached for the table, here by DESC and without a REFRESH, still describes an earlier version.
    restView("dialect_widen", [dorisSql])
    order_qt_rest_widen_desc_before "DESC ${restOn}.${viewDb}.dialect_widen"
    def widenedSchema = [type: "struct", "schema-id": 0,
                         fields: [[id: 1, name: "declared_col", required: true, type: "int"],
                                  [id: 2, name: "added_col", required: true, type: "int"]]]
    restView("dialect_widen", [sqlRepresentation("doris", "SELECT CAST(42 AS INT) AS a, CAST(43 AS INT) AS b")],
            [schema: widenedSchema])
    order_qt_rest_widen_after "SELECT * FROM ${restOn}.${viewDb}.dialect_widen"
    order_qt_rest_widen_added_col "SELECT added_col FROM ${restOn}.${viewDb}.dialect_widen"

    // The inner view uses its own saved namespace for legacy_inner_src, even with dialect mode off.
    // The outer view's saved namespace does not contain that source.
    restView("legacy_inner_src", [sqlRepresentation("spark", "SELECT CAST(9 AS INT) AS spark_value")],
            [namespace: nestedDb, schema: schemaOf("spark_value")])
    restView("legacy_inner", [sqlRepresentation("spark", "SELECT spark_value FROM legacy_inner_src")],
            [namespace: nestedDb, schema: schemaOf("spark_value"), version: ["default-namespace": [nestedDb]]])
    restView("dialect_to_legacy",
            [sqlRepresentation("doris", "SELECT spark_value FROM off_cat.${nestedDb}.legacy_inner")],
            [schema: schemaOf("spark_value")])
    sql "DROP CATALOG IF EXISTS view_p0_rest_to_legacy"
    sql """CREATE CATALOG view_p0_rest_to_legacy PROPERTIES (${restProps}, 'iceberg.view.dialect-mode' = 'true',
            'iceberg.view.catalog-mapping.off_cat' = '${restOff}')"""
    order_qt_rest_to_legacy "SELECT * FROM view_p0_rest_to_legacy.${viewDb}.dialect_to_legacy"

    // One Iceberg view read through two catalogs is two expansions, since its names mean what each catalog maps them
    // to: in a, its Doris SQL reads the view through b; in b, through the catalog without dialect mode, which runs
    // the view's Spark SQL. Catalogs that map source to each other still make a cycle.
    restView("dialect_same_uuid", [sqlRepresentation("spark", "SELECT CAST(7 AS INT) AS k"),
            sqlRepresentation("doris", "SELECT k FROM source.${viewDb}.dialect_same_uuid")], [schema: schemaOf("k")])
    def sourceMappedCatalog = { String name, String source ->
        sql "DROP CATALOG IF EXISTS ${name}"
        sql """CREATE CATALOG ${name} PROPERTIES (${restProps}, 'iceberg.view.dialect-mode' = 'true',
                'iceberg.view.catalog-mapping.source' = '${source}')"""
    }
    sourceMappedCatalog("view_p0_rest_uuid_a", "view_p0_rest_uuid_b")
    sourceMappedCatalog("view_p0_rest_uuid_b", restOff)
    sourceMappedCatalog("view_p0_rest_uuid_c", "view_p0_rest_uuid_d")
    sourceMappedCatalog("view_p0_rest_uuid_d", "view_p0_rest_uuid_c")
    order_qt_rest_same_uuid_two_catalogs "SELECT * FROM view_p0_rest_uuid_a.${viewDb}.dialect_same_uuid"
    order_qt_rest_same_uuid_one_catalog "SELECT * FROM view_p0_rest_uuid_b.${viewDb}.dialect_same_uuid"
    probe("rest_same_uuid_cycle", "SELECT * FROM view_p0_rest_uuid_c.${viewDb}.dialect_same_uuid",
            "Circular external view reference")

    // Results whose types widen to the declared ones are cast to them; DESC shows the declared types.
    order_qt_rest_widened_types "SELECT * FROM ${restMapped}.${viewDb}.dialect_types"
    order_qt_rest_widened_types_desc "DESC ${restMapped}.${viewDb}.dialect_types"
    probe("rest_narrow", "SELECT * FROM ${restOn}.${viewDb}.dialect_narrow",
            "column declared_col returns BIGINT, which does not widen to its declared type INT")
    probe("rest_count", "SELECT * FROM ${restOn}.${viewDb}.dialect_count", "returns 2 columns, but declares 1")
    probe("rest_outfile", "SELECT * FROM ${restOn}.${viewDb}.dialect_outfile", "must contain a query")

    // A database function is not found from a view's body, even in the reader's database; a GLOBAL one is.
    sql "DROP FUNCTION IF EXISTS ${internalDb}.view_p0_scope_fn(INT)"
    sql "CREATE ALIAS FUNCTION ${internalDb}.view_p0_scope_fn(INT) WITH PARAMETER(x) AS abs(x)"
    sql "DROP GLOBAL FUNCTION IF EXISTS view_p0_scope_fn(INT)"
    sql "USE internal.${internalDb}"
    order_qt_rest_udf_reader_db "SELECT view_p0_scope_fn(-6)"
    probe("rest_udf_db", "SELECT * FROM ${restOn}.${viewDb}.dialect_udf", "Can not found function 'view_p0_scope_fn'")
    sql "CREATE GLOBAL ALIAS FUNCTION view_p0_scope_fn(INT) WITH PARAMETER(x) AS sign(x)"
    order_qt_rest_udf_global "SELECT * FROM ${restOn}.${viewDb}.dialect_udf"
    sql "USE internal.${context.dbName}"

    // Every table a dialect-mode view reads is collected, and so read-locked, before planning: here an internal
    // table read by a view of a catalog without dialect mode, inside a dialect-mode view.
    restView("legacy_internal", [sqlRepresentation("spark",
            "SELECT k FROM internal.${internalDb}.view_p0_internal_tbl")], [namespace: nestedDb, schema: schemaOf("k")])
    restView("dialect_to_legacy_internal", [sqlRepresentation("doris",
            "SELECT k FROM off_cat.${nestedDb}.legacy_internal")], [schema: schemaOf("k")])
    order_qt_rest_to_legacy_internal "SELECT * FROM view_p0_rest_to_legacy.${viewDb}.dialect_to_legacy_internal"
    // A view of a catalog without dialect mode is not read before planning, so a dialect-mode view inside it cannot
    // read an internal table: it fails instead of reading the table without its lock.
    restView("legacy_over_dialect", [sqlRepresentation("spark",
            "SELECT k FROM ${restMapped}.${viewDb}.dialect_cross")], [schema: schemaOf("k")])
    probe("rest_legacy_over_dialect", "SELECT * FROM ${restOff}.${viewDb}.legacy_over_dialect",
            "was not collected before the statement took its read locks")
    // ... also when the statement has already read that table through a view without dialect mode, which reads it
    // without the lock as before, whichever of the two comes first.
    String legacyInternal = "SELECT * FROM ${restOff}.${nestedDb}.legacy_internal"
    String legacyOverDialect = "SELECT * FROM ${restOff}.${viewDb}.legacy_over_dialect"
    probe("rest_legacy_then_dialect", "${legacyInternal} UNION ALL ${legacyOverDialect}",
            "was not collected before the statement took its read locks")
    probe("rest_dialect_then_legacy", "${legacyOverDialect} UNION ALL ${legacyInternal}",
            "was not collected before the statement took its read locks")

    if (!"true".equalsIgnoreCase(config.get("enableHiveTest"))) {
        return
    }
    // ---------- Hive Metastore: Iceberg HMS and Hive catalogs ----------
    setHivePrefix("hive3")
    String hmsUri = "thrift://${host}:${config.get('hive3HmsPort')}"
    String hdfs = "hdfs://${host}:${config.get('hive3HdfsPort')}"
    String webHdfs = "http://${host}:${config.get('hive3HdfsHttpPort') ?: '9870'}/webhdfs/v1"
    String dropDb = "${viewDb}_drop"
    // An Iceberg view registered the way Iceberg's HiveCatalog does: a VIRTUAL_VIEW entry whose view text is a copy
    // of one SQL, marked ICEBERG-VIEW and pointing to the view's metadata file. Returns that file's HDFS path.
    def icebergHmsView = { String db, String name, String hiveSql, List representations, Map viewSchema ->
        hive_docker "DROP VIEW IF EXISTS ${db}.${name}"
        hive_docker "CREATE VIEW ${db}.${name} AS ${hiveSql}"
        String warehouse = "/user/hive/warehouse/${db}.db"
        String metadataPath = "${warehouse}/${name}.metadata.json"
        def version = viewVersion(representations)
        def viewMetadata = ["format-version": 1, "view-uuid": UUID.randomUUID().toString(),
                            location: "${hdfs}${warehouse}/${name}", schemas: [viewSchema],
                            "current-version-id": 1, versions: [version],
                            "version-log": [["version-id": 1, "timestamp-ms": version["timestamp-ms"]]]]
        String destination = request("PUT", "${webHdfs}${metadataPath}?op=CREATE&overwrite=true&user.name=hive",
                null, [307])
        request("PUT", destination, viewMetadata, [201])
        hive_docker """
            ALTER VIEW ${db}.${name} SET TBLPROPERTIES (
                'table_type' = 'ICEBERG-VIEW', 'metadata_location' = '${hdfs}${metadataPath}'
            )
        """
        return metadataPath
    }
    def metadataFileExists = { String path ->
        HttpURLConnection conn = (HttpURLConnection) new URL(
                "${webHdfs}${path}?op=GETFILESTATUS&user.name=hive").openConnection()
        conn.connectTimeout = 10000
        conn.readTimeout = 10000
        try {
            return conn.responseCode == 200
        } finally {
            conn.disconnect()
        }
    }
    // Both metastore databases belong to this suite; start them empty so listings hold only its objects.
    hive_docker "DROP DATABASE IF EXISTS ${viewDb} CASCADE"
    hive_docker "DROP DATABASE IF EXISTS ${dropDb} CASCADE"
    hive_docker "CREATE DATABASE ${viewDb}"
    hive_docker "CREATE DATABASE ${dropDb}"
    hive_docker "CREATE VIEW ${viewDb}.traditional_view AS SELECT CAST(9 AS INT) AS hive_value"
    icebergHmsView(viewDb, "dialect_standard", "SELECT CAST(7 AS INT) AS spark_value", [sparkSql, dorisSql],
            schemaOf("declared_col"))
    icebergHmsView(viewDb, "dialect_cross", "SELECT CAST(5 AS INT) AS k", [crossSql], schemaOf("k"))
    // Traditional Hive views over a Hive table and over an Iceberg view, in a database of their own.
    String hiveDb = "${viewDb}_hive"
    hive_docker "DROP DATABASE IF EXISTS ${hiveDb} CASCADE"
    hive_docker "CREATE DATABASE ${hiveDb}"
    hive_docker "CREATE TABLE ${hiveDb}.hive_base (k INT) STORED AS PARQUET"
    hive_docker "INSERT INTO ${hiveDb}.hive_base VALUES (3)"
    hive_docker "CREATE VIEW ${hiveDb}.hive_over_table AS SELECT k FROM ${hiveDb}.hive_base"
    hive_docker "CREATE VIEW ${hiveDb}.hive_over_dialect AS SELECT k FROM ${viewDb}.dialect_cross"

    String hmsProps = "'type' = 'iceberg', 'iceberg.catalog.type' = 'hms', 'hive.metastore.uris' = '${hmsUri}', " +
            "'hadoop.username' = 'hive'"
    def hmsProbes = { String c, Map k ->
        String v = "${c}.${viewDb}"
        probe("${c}_standard", "SELECT * FROM ${v}.dialect_standard", null)
        probe("${c}_traditional", "SELECT * FROM ${v}.traditional_view",
                k.h ? null : (k.m ? "iceberg.hms.hive-view.enabled=true or a Hive catalog" : "does not exist"))
        probe("${c}_show_tables", "SHOW TABLES FROM ${v}", null)
        probe("${c}_desc", "DESC ${v}.dialect_standard", null)
        probe("${c}_show_create_view", "SHOW CREATE VIEW ${v}.dialect_standard", k.m ? null : "is not VIEW")
        probe("${c}_show_create_table", "SHOW CREATE TABLE ${v}.dialect_standard", null)
        probe("${c}_show_dialects", "SHOW VIEW DIALECTS FROM ${v}.dialect_standard", null)
        probe("${c}_cross", "SELECT * FROM ${v}.dialect_cross",
                !k.m ? "Catalog src_cat does not exist" : (k.c ? null : "Missing catalog mapping for src_cat"))
        if (k.h) {
            // Visible Hive views are never dropped through an Iceberg catalog.
            probe("${c}_drop_traditional", "DROP VIEW ${v}.traditional_view",
                    "Use a Hive catalog for traditional Hive views")
        }
    }
    for (k in combos) {
        String c = comboName("iceberg_hms", k)
        sql "DROP CATALOG IF EXISTS ${c}"
        sql "CREATE CATALOG ${c} PROPERTIES (${hmsProps}${viewProps(c, k)})"
        hmsProbes(c, k)
    }
    sql "DROP CATALOG IF EXISTS view_p0_iceberg_hms_explicit_defaults"
    sql "CREATE CATALOG view_p0_iceberg_hms_explicit_defaults PROPERTIES (${hmsProps}${explicitDefaults})"
    hmsProbes("view_p0_iceberg_hms_explicit_defaults", defaults)
    sql "DROP CATALOG IF EXISTS view_p0_iceberg_hms_invalid"
    test {
        sql """CREATE CATALOG view_p0_iceberg_hms_invalid PROPERTIES (${hmsProps},
                'iceberg.hms.hive-view.enabled' = 'yes')"""
        exception "The parameter iceberg.hms.hive-view.enabled is wrong"
    }
    test {
        sql """CREATE CATALOG view_p0_iceberg_hms_invalid PROPERTIES (${hmsProps},
                'iceberg.view.dialect-mode' = 'legacy')"""
        exception "The parameter iceberg.view.dialect-mode is wrong"
    }
    // Other Iceberg catalog types cannot read views by dialect, so they reject the switch.
    sql "DROP CATALOG IF EXISTS view_p0_iceberg_hadoop_invalid"
    test {
        sql """
            CREATE CATALOG view_p0_iceberg_hadoop_invalid PROPERTIES (
                'type' = 'iceberg', 'iceberg.catalog.type' = 'hadoop', 'warehouse' = '${hdfs}/tmp/view_p0_hadoop',
                'iceberg.view.dialect-mode' = 'true'
            )
        """
        exception "iceberg.view.dialect-mode=true is supported only by Iceberg REST and HMS catalogs"
    }

    String hiveProps = "'type' = 'hms', 'hive.metastore.uris' = '${hmsUri}', 'hadoop.username' = 'hive'"
    def hiveProbes = { String c, Map k ->
        String v = "${c}.${viewDb}"
        probe("${c}_standard", "SELECT * FROM ${v}.dialect_standard", null)
        probe("${c}_traditional", "SELECT * FROM ${v}.traditional_view", null)
        probe("${c}_desc", "DESC ${v}.dialect_standard", null)
        probe("${c}_show_create_view", "SHOW CREATE VIEW ${v}.dialect_standard", k.m ? null : "is not VIEW")
        probe("${c}_show_create_table", "SHOW CREATE TABLE ${v}.dialect_standard", null)
        probe("${c}_show_dialects", "SHOW VIEW DIALECTS FROM ${v}.dialect_standard", null)
        probe("${c}_traditional_show_create_view", "SHOW CREATE VIEW ${v}.traditional_view",
                k.m ? null : "is not VIEW")
        probe("${c}_cross", "SELECT * FROM ${v}.dialect_cross",
                k.m && !k.c ? "Missing catalog mapping for src_cat" : null)
    }
    for (k in combos) {
        String c = comboName("hive", k)
        sql "DROP CATALOG IF EXISTS ${c}"
        String create = "CREATE CATALOG ${c} PROPERTIES (${hiveProps}${viewProps(c, k)})"
        if (k.h) {
            test {
                sql create
                exception hiveViewRejected
            }
            continue
        }
        sql create
        hiveProbes(c, k)
    }
    sql "DROP CATALOG IF EXISTS view_p0_hive_explicit_defaults"
    sql "CREATE CATALOG view_p0_hive_explicit_defaults PROPERTIES (${hiveProps}${explicitDefaults})"
    hiveProbes("view_p0_hive_explicit_defaults", defaults)
    sql "DROP CATALOG IF EXISTS view_p0_hive_invalid"
    test {
        sql "CREATE CATALOG view_p0_hive_invalid PROPERTIES (${hiveProps}, 'iceberg.view.dialect-mode' = 'on')"
        exception "The parameter iceberg.view.dialect-mode is wrong"
    }
    test {
        sql """CREATE CATALOG view_p0_hive_invalid PROPERTIES (${hiveProps},
                'iceberg.view.compatible-dialects' = 'hive')"""
        exception "iceberg.view.compatible-dialects currently accepts only spark"
    }

    // An Iceberg HMS catalog lists the Hive views of a database with iceberg.hms.hive-view.enabled, but reads only
    // the Iceberg tables and views of the metastore: a Hive view over a Hive table needs a Hive catalog.
    String hmsHiveViews = comboName("iceberg_hms", defaults + [h: true])
    String hmsHiveViewsMapped = comboName("iceberg_hms", defaults + [m: true, h: true, c: true])
    String hiveDefault = comboName("hive", defaults)
    String hiveMapped = comboName("hive", defaults + [m: true, c: true])
    order_qt_iceberg_hms_hive_db_tables "SHOW TABLES FROM ${hmsHiveViews}.${hiveDb}"
    probe("iceberg_hms_hive_over_table", "SELECT * FROM ${hmsHiveViews}.${hiveDb}.hive_over_table",
            "Table [hive_base] does not exist")
    order_qt_hive_over_table "SELECT * FROM ${hiveDefault}.${hiveDb}.hive_over_table"
    // A Hive view over an Iceberg view: without dialect mode the copy of one SQL in the metastore runs (5); with
    // it the Doris SQL runs and reads the internal table it maps, collected before planning like every table of
    // the statement (6).
    order_qt_hive_over_dialect_off "SELECT * FROM ${hiveDefault}.${hiveDb}.hive_over_dialect"
    order_qt_hive_over_dialect_on "SELECT * FROM ${hiveMapped}.${hiveDb}.hive_over_dialect"
    order_qt_iceberg_hms_hive_over_dialect "SELECT * FROM ${hmsHiveViewsMapped}.${hiveDb}.hive_over_dialect"

    // DROP VIEW of an Iceberg view through a Hive catalog: without dialect mode only the metastore entry goes, as
    // before; with it Iceberg drops the view and deletes its current metadata file.
    String dropOffMetadata = icebergHmsView(dropDb, "drop_off", "SELECT CAST(1 AS INT) AS k", [crossSql],
            schemaOf("k"))
    String dropOnMetadata = icebergHmsView(dropDb, "drop_on", "SELECT CAST(1 AS INT) AS k", [crossSql],
            schemaOf("k"))
    String hiveOff = comboName("hive", defaults)
    String hiveOn = comboName("hive", defaults + [m: true])
    sql "REFRESH DATABASE ${hiveOff}.${dropDb}"
    sql "REFRESH DATABASE ${hiveOn}.${dropDb}"
    sql "DROP VIEW ${hiveOff}.${dropDb}.drop_off"
    sql "DROP VIEW ${hiveOn}.${dropDb}.drop_on"
    order_qt_hive_drop_metadata_kept """
        SELECT ${metadataFileExists(dropOffMetadata) ? 1 : 0} AS off_kept,
               ${metadataFileExists(dropOnMetadata) ? 1 : 0} AS on_kept
    """
}
