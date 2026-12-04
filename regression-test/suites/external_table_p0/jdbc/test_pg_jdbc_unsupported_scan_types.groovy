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

import java.sql.DriverManager

suite("test_pg_jdbc_unsupported_scan_types", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("pg_14_port")
    String user = context.config.otherConfigs.get("pgUser", "postgres")
    String password = context.config.otherConfigs.get("pgPassword", "123456")
    String jdbcUrl = "jdbc:postgresql://${host}:${port}/postgres?useSSL=false"
    String driverUrl = context.config.otherConfigs.get("pgDriverUrl",
        "https://${getS3BucketName()}.${getS3Endpoint()}/regression/jdbc_driver/postgresql-42.5.0.jar")

    Class.forName("org.postgresql.Driver")
    def connection = DriverManager.getConnection(jdbcUrl, user, password)
    try {
        def statement = connection.createStatement()
        try {
            statement.execute("DROP SCHEMA IF EXISTS unsupported_scan_test CASCADE")
            statement.execute("CREATE SCHEMA unsupported_scan_test")
            // PostgreSQL built-in types reproduce the unsupported mapping without an extension.
            statement.execute("""CREATE TABLE unsupported_scan_test.unsupported_only (
                unsupported_oid oid, unsupported_name name, unsupported_namespace regnamespace)""")
            statement.execute("""INSERT INTO unsupported_scan_test.unsupported_only VALUES
                (1, 'first', 'pg_catalog'::regnamespace), (2, 'second', 'pg_catalog'::regnamespace)""")
            statement.execute("""CREATE TABLE unsupported_scan_test.mixed_types (
                unsupported_name name, supported_id integer, supported_text text)""")
            statement.execute("""INSERT INTO unsupported_scan_test.mixed_types VALUES
                ('first', 1, 'value'), ('second', 2, NULL)""")
            statement.execute("""CREATE TABLE unsupported_scan_test.wide_fallback_types (
                unsupported_value oid, supported_values integer[])""")
            statement.execute("""INSERT INTO unsupported_scan_test.wide_fallback_types VALUES
                (1, ARRAY[10, 20]), (2, ARRAY[30])""")
            statement.execute("""CREATE VIEW unsupported_scan_test.compatible_view AS
                SELECT unsupported_oid::bigint AS object_id, unsupported_name::text AS object_name
                FROM unsupported_scan_test.unsupported_only""")
        } finally {
            statement.close()
        }
    } finally {
        connection.close()
    }

    sql "DROP CATALOG IF EXISTS pg_unsupported_scan_catalog"
    sql """CREATE CATALOG pg_unsupported_scan_catalog PROPERTIES (
        "type" = "jdbc",
        "user" = "${user}",
        "password" = "${password}",
        "jdbc_url" = "${jdbcUrl}&currentSchema=unsupported_scan_test",
        "driver_url" = "${driverUrl}",
        "driver_class" = "org.postgresql.Driver"
    )"""

    // These queries reference no source columns, but the scan still needs a fallback slot.
    [
        "SELECT COUNT(*) FROM pg_unsupported_scan_catalog.unsupported_scan_test.unsupported_only",
        "SELECT COUNT(1) FROM pg_unsupported_scan_catalog.unsupported_scan_test.unsupported_only",
        "SELECT 1 FROM pg_unsupported_scan_catalog.unsupported_scan_test.unsupported_only LIMIT 1"
    ].each { query ->
        test {
            sql query
            exception "No supported columns"
        }
    }

    test {
        sql """SELECT unsupported_oid
            FROM pg_unsupported_scan_catalog.unsupported_scan_test.unsupported_only LIMIT 1"""
        exception "UNSUPPORTED"
    }
    test {
        sql """SELECT unsupported_name
            FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types LIMIT 1"""
        exception "UNSUPPORTED"
    }

    // A pruned unsupported column must not reject a supported projection or row count.
    order_qt_mixed_projection """SELECT supported_id, supported_text
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types ORDER BY supported_id"""
    order_qt_mixed_count """SELECT COUNT(*)
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types"""
    order_qt_mixed_count_one """SELECT COUNT(1)
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types"""
    order_qt_mixed_constant """SELECT 1
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types"""
    order_qt_mixed_filter """SELECT supported_id
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types
        WHERE supported_id > 1 ORDER BY supported_id"""
    order_qt_source_cast_view """SELECT object_id, object_name
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.compatible_view ORDER BY object_id"""
    // LIMIT keeps the subquery projection separate so logical pruning must choose its fallback.
    order_qt_mixed_subquery_count """SELECT COUNT(*) FROM (
        SELECT unsupported_value, supported_values
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types LIMIT 1) subquery_rows"""
    order_qt_mixed_subquery_unused_alias_count """SELECT COUNT(*) FROM (
        SELECT unsupported_value, supported_values, unsupported_value AS unused
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types LIMIT 1) subquery_rows"""
    order_qt_mixed_subquery_unused_expression_count """SELECT COUNT(*) FROM (
        SELECT unsupported_value, supported_values, unsupported_value IS NULL AS unused
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types LIMIT 1) subquery_rows"""
    order_qt_array_fallback_count """SELECT COUNT(*)
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types"""
    // An eliminated scan needs no readable column and must remain legal.
    order_qt_unsupported_empty_filter """SELECT COUNT(*)
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.unsupported_only WHERE 1 = 0"""
    order_qt_unsupported_limit_zero """SELECT 1
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.unsupported_only LIMIT 0"""
    String privilegeUser = "unsupported_scan_privilege_user"
    sql "DROP USER IF EXISTS ${privilegeUser}"
    sql "CREATE USER ${privilegeUser}"
    try {
        sql """GRANT SELECT_PRIV(unsupported_value)
            ON pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types TO ${privilegeUser}"""
        if (isCloudMode()) {
            def clusters = sql "SHOW CLUSTERS"
            assertTrue(!clusters.isEmpty())
            sql "GRANT USAGE_PRIV ON CLUSTER `${clusters[0][0]}` TO ${privilegeUser}"
        }
        def dorisJdbcUri = new URI(context.config.jdbcUrl.substring("jdbc:".length()))
        String privilegeJdbcUrl = "jdbc:mysql://${dorisJdbcUri.rawAuthority}/"
        if (dorisJdbcUri.rawQuery != null) {
            privilegeJdbcUrl += "?${dorisJdbcUri.rawQuery}"
        }
        connectToDoris(privilegeUser, "", privilegeJdbcUrl) {
            // A discarded execution fallback must not add a new authorization requirement.
            order_qt_column_privilege_empty_count """SELECT COUNT(*) FROM (
                SELECT unsupported_value, supported_values, unsupported_value AS unused
                FROM pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types LIMIT 0) subquery_rows"""
            test {
                sql """SELECT supported_values
                    FROM pg_unsupported_scan_catalog.unsupported_scan_test.wide_fallback_types LIMIT 0"""
                exception "denied"
            }
        }
    } finally {
        sql "DROP USER IF EXISTS ${privilegeUser}"
    }
    order_qt_query_after_rejection """SELECT COUNT(*)
        FROM pg_unsupported_scan_catalog.unsupported_scan_test.mixed_types"""
}
