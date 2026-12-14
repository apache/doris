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

suite("test_clickhouse_jdbc_catalog", "p0,external,clickhouse,external_docker,external_docker_clickhouse") {
    // Zoned JDBC types preserve instants; pin their display zone independently of the runner.
    sql "SET time_zone = '+08:00'"

    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String catalog_name = "clickhouse_catalog";
        String internal_db_name = "regression_test_jdbc_catalog_p0";
        String ex_db_name = "doris_test";
        String clickhouse_port = context.config.otherConfigs.get("clickhouse_22_port");
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        String s3_endpoint = getS3Endpoint()
        String bucket = getS3BucketName()
        String driver_url = context.config.otherConfigs.getOrDefault("clickhouseJdbcDriver42",
                "https://${bucket}.${s3_endpoint}/regression/jdbc_driver/clickhouse-jdbc-0.4.2-all.jar")
        String driver_url_7 = context.config.otherConfigs.getOrDefault("clickhouseJdbcDriver71",
                "https://${bucket}.${s3_endpoint}/regression/jdbc_driver/clickhouse-jdbc-0.7.1-patch1-all.jar")

        String inDorisTable = "test_clickhouse_jdbc_doris_in_tb";

        sql """create database if not exists ${internal_db_name}; """

        sql """ drop catalog if exists ${catalog_name} """

        sql """ create catalog if not exists ${catalog_name} properties(
                    "type"="jdbc",
                    "user"="default",
                    "password"="123456",
                    "jdbc_url" = "jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.clickhouse.jdbc.ClickHouseDriver",
                    "clickhouse_timestamp_range_pushdown_tables" =
                            "doris_test.dt_with_tz,doris_test.jdbc_timestamp_generated,doris_test.jdbc_timestamp_nanos"
        );"""
        order_qt_show_db """ show databases from ${catalog_name}; """
        sql """use ${internal_db_name}"""
        sql  """ drop table if exists ${internal_db_name}.${inDorisTable} """
        sql  """
            CREATE TABLE ${internal_db_name}.${inDorisTable} (
                `id` INT NULL COMMENT "主键id",
                `name` string NULL COMMENT "名字",
                `age` INT NULL COMMENT "年龄"
                ) DISTRIBUTED BY HASH(id) BUCKETS 10
                PROPERTIES("replication_num" = "1");
        """

        sql """ switch ${catalog_name} """
        sql """ use ${ex_db_name} """

        order_qt_type  """ select * from type order by k1; """
        order_qt_type_null  """ select * from type_null order by id; """
        sql """drop table if exists internal.${internal_db_name}.ck_type_null """
        order_qt_ctas_type_null """create table internal.${internal_db_name}.ck_type_null PROPERTIES("replication_num" = "1") as select * from type_null """;
        order_qt_query_ctas_type_null """ select * from internal.${internal_db_name}.ck_type_null order by id; """
        order_qt_number  """ select * from number order by k6; """
        order_qt_arr  """ select * from arr order by id; """
        order_qt_arr_null  """ select * from arr_null order by id; """
        sql """ drop table if exists internal.${internal_db_name}.ck_arr_null"""
        order_qt_ctas_arr_null """create table internal.${internal_db_name}.ck_arr_null PROPERTIES("replication_num" = "1") as select * from arr_null """;
        order_qt_query_ctas_arr_null """ select * from internal.${internal_db_name}.ck_arr_null order by id; """
        sql  """ insert into internal.${internal_db_name}.${inDorisTable} select * from student; """
        order_qt_in_tb  """ select id, name, age from internal.${internal_db_name}.${inDorisTable} order by id; """

        order_qt_filter  """ select k1,k2 from type where 1 = 1 order by 1 ; """
        order_qt_filter2  """ select k1,k2 from type where 1 = 1 and  k1 = true order by 1 ; """
        order_qt_filter3  """ select k1,k2 from type where k1 = true order by 1 ; """
        order_qt_filter4  """ select k28 from type where k28 not like '%String%' order by 1 ; """
        sql "set jdbc_clickhouse_query_final = true;"
        order_qt_final1 """select * from final_test"""
        sql "set jdbc_clickhouse_query_final = false;"
        order_qt_final2 """select * from final_test"""
        order_qt_func_push """select * from ts where from_unixtime(ts,'yyyyMMdd') >= '2022-01-01';"""
        explain {
            sql("select * from ts where from_unixtime(ts,'yyyyMMdd') >= '2022-01-01';")
            contains """QUERY: SELECT "id", "ts" FROM "doris_test"."ts" WHERE ((FROM_UNIXTIME("ts", '%Y%m%d') >= '2022-01-01'))"""
        }
        order_qt_func_push2 """select * from ts where ts <= unix_timestamp(from_unixtime(ts,'yyyyMMdd'));"""
        explain {
            sql("select * from ts where ts <= unix_timestamp(from_unixtime(ts,'yyyy-MM-dd'));")
            contains """QUERY: SELECT "id", "ts" FROM "doris_test"."ts" WHERE (("ts" <= toUnixTimestamp(FROM_UNIXTIME("ts", '%Y-%m-%d'))))"""
        }

        order_qt_dt_with_tz """ select * from dt_with_tz order by id; """

        // DateTime and DateTime64 bounds must reach ClickHouse without replacing the source column
        // with the microsecond projection. The fixture has one row exactly at the lower boundary.
        def timestampRange = """select id, dt1 from dt_with_tz
            where dt1 >= '2022-01-02 00:00:00' and dt1 < '2022-01-02 00:01:00' order by id"""
        explain {
            sql(timestampRange)
            contains "\"doris_test\".\"dt_with_tz\".\"dt1\" >= fromUnixTimestamp64Micro(toInt64(1641052800000000), 'UTC')"
            contains "\"doris_test\".\"dt_with_tz\".\"dt1\" < fromUnixTimestamp64Micro(toInt64(1641052860000000), 'UTC')"
            notContains "FROM (SELECT"
            notContains "getSetting("
        }
        qt_timestamp_range timestampRange
        def repeatedTimestampScans = """select 1 as branch, id from dt_with_tz
            where dt1 >= '2022-01-02 00:00:00' and dt1 < '2022-01-02 00:01:00'
            union all select 2 as branch, id from dt_with_tz
            where dt1 >= '2022-01-01 23:59:00' and dt1 < '2022-01-02 00:00:01'
            order by 1, 2"""
        explain {
            sql(repeatedTimestampScans)
            check { plan -> plan.count('FROM "doris_test"."dt_with_tz" WHERE') == 2 }
        }
        assertEquals(["1:1", "2:1"], sql(repeatedTimestampScans).collect {
            it[0].toString() + ":" + it[1].toString()
        })
        qt_timestamp_microsecond_range """select id, dt2 from dt_with_tz
            where dt2 >= '2022-01-02 00:00:00.000000'
                and dt2 < '2022-01-02 00:00:00.000001' order by id"""
        qt_timestamp_upper_excluded """select id from dt_with_tz
            where dt2 >= '2022-01-01 23:59:59.999999'
                and dt2 < '2022-01-02 00:00:00.000000' order by id"""


        def executeClickHouse = { String statement ->
            sql("CALL EXECUTE_STMT('${catalog_name}', '" + statement.replace("'", "''") + "')")
        }
        executeClickHouse("DROP TABLE IF EXISTS doris_test.jdbc_timestamp_generated")
        executeClickHouse("""CREATE TABLE doris_test.jdbc_timestamp_generated (
            id UInt8, ts DateTime64(6, 'Asia/Shanghai'),
            materialized_ts DateTime64(6, 'Asia/Shanghai') MATERIALIZED ts,
            alias_ts DateTime64(6, 'Asia/Shanghai') ALIAS ts) ENGINE = MergeTree ORDER BY id""")
        executeClickHouse("""INSERT INTO doris_test.jdbc_timestamp_generated (id, ts) VALUES
            (1, '2022-01-02 00:00:00.000000'), (2, '2022-01-02 00:02:00.000000')""")
        executeClickHouse("DROP TABLE IF EXISTS doris_test.jdbc_timestamp_nanos")
        executeClickHouse("""CREATE TABLE doris_test.jdbc_timestamp_nanos (
            id UInt8, a DateTime64(9, 'Asia/Shanghai'), b DateTime64(9, 'Asia/Shanghai')) ENGINE = MergeTree ORDER BY id""")
        executeClickHouse("""INSERT INTO doris_test.jdbc_timestamp_nanos VALUES
            (1, '2022-01-02 00:00:00.000000000', '2022-01-02 00:00:00.000000001'),
            (2, '2022-01-02 00:00:00.000001000', '2022-01-02 00:00:00.000001999'),
            (3, '2022-01-02 00:00:00.000001999', '2022-01-02 00:00:00.000002000'),
            (4, '2022-01-02 00:02:00.000000000', '2022-01-02 00:02:00.000000000')""")
        executeClickHouse("DROP TABLE IF EXISTS doris_test.jdbc_timestamp_text")
        executeClickHouse("CREATE TABLE doris_test.jdbc_timestamp_text (ts String) ENGINE = Memory")
        executeClickHouse("""INSERT INTO doris_test.jdbc_timestamp_text VALUES
            ('2022-01-01 23:59:59.999999'), ('2022-01-02 00:00:00.000001'), ('2022-01-02 00:02:00')""")
        executeClickHouse("DROP VIEW IF EXISTS doris_test.jdbc_timestamp_final_view")
        executeClickHouse("DROP TABLE IF EXISTS doris_test.jdbc_timestamp_final")
        executeClickHouse("""CREATE TABLE doris_test.jdbc_timestamp_final (
            id UInt8, ts DateTime64(6, 'UTC'), ver UInt64)
            ENGINE = ReplacingMergeTree(ver) PARTITION BY toYYYYMM(ts) ORDER BY id""")
        executeClickHouse("""INSERT INTO doris_test.jdbc_timestamp_final VALUES
            (1, '2022-01-15 00:00:00', 1), (2, '2022-01-20 00:00:00', 1)""")
        executeClickHouse("""INSERT INTO doris_test.jdbc_timestamp_final VALUES (1, '2022-02-15 00:00:00', 2)""")
        executeClickHouse("""CREATE VIEW doris_test.jdbc_timestamp_final_view AS
            SELECT id, ts FROM doris_test.jdbc_timestamp_final FINAL""")
        sql """REFRESH CATALOG ${catalog_name}"""

        order_qt_timestamp_generated """select id, materialized_ts, alias_ts
            from jdbc_timestamp_generated order by id"""
        order_qt_timestamp_generated_range """select id, materialized_ts, alias_ts
            from jdbc_timestamp_generated where materialized_ts >= '2022-01-02 00:00:00'
                and materialized_ts < '2022-01-02 00:01:00' order by id"""
        order_qt_timestamp_column_equality """select id, a, b from jdbc_timestamp_nanos where a = b order by id"""
        order_qt_timestamp_bounded_column_equality """select id, a, b from jdbc_timestamp_nanos
            where a >= '2022-01-02 00:00:00' and a < '2022-01-02 00:01:00' and a = b order by id"""

        sql """DROP TABLE IF EXISTS internal.${internal_db_name}.jdbc_timestamp_text"""
        sql """DROP RESOURCE IF EXISTS clickhouse_timestamp_text_resource"""
        sql """CREATE EXTERNAL RESOURCE clickhouse_timestamp_text_resource PROPERTIES (
            "type"="jdbc", "user"="default", "password"="123456",
            "jdbc_url"="jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test?custom_http_params=session_timezone%3DUTC",
            "driver_url"="${driver_url}", "driver_class"="com.clickhouse.jdbc.ClickHouseDriver")"""
        sql """CREATE EXTERNAL TABLE internal.${internal_db_name}.jdbc_timestamp_text (
            ts TIMESTAMPTZ(6)) ENGINE=JDBC PROPERTIES (
            "resource"="clickhouse_timestamp_text_resource", "table"="jdbc_timestamp_text", "table_type"="clickhouse")"""
        qt_timestamp_manual_mapping """select ts from internal.${internal_db_name}.jdbc_timestamp_text
            where ts >= '2022-01-02 00:00:00+00:00' and ts < '2022-01-02 00:01:00+00:00' limit 1"""

        // FINAL must merge both months before a non-key time predicate and its LIMIT are applied.
        sql "set jdbc_clickhouse_query_final = true"
        try {
            order_qt_timestamp_final_latest """select id, ts from ${catalog_name}.doris_test.jdbc_timestamp_final"""
            order_qt_timestamp_final_range """select id, ts from ${catalog_name}.doris_test.jdbc_timestamp_final
                where ts < '2022-02-01 00:00:00+00:00' limit 1"""
        } finally {
            sql "set jdbc_clickhouse_query_final = false"
        }

        // The effective remote setting can also come from the JDBC connection, without the Doris flag.
        def remoteFinalCatalog = "${catalog_name}_remote_final"
        sql """drop catalog if exists ${remoteFinalCatalog}"""
        sql """create catalog ${remoteFinalCatalog} properties(
            "type"="jdbc", "user"="default", "password"="123456",
            "jdbc_url"="jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test?databaseTerm=schema&custom_http_params=final%3D1",
            "driver_url"="${driver_url}", "driver_class"="com.clickhouse.jdbc.ClickHouseDriver")"""
        order_qt_timestamp_remote_final_range """select id, ts
            from ${remoteFinalCatalog}.doris_test.jdbc_timestamp_final
            where ts < '2022-02-01 00:00:00+00:00'"""
        sql """drop catalog ${remoteFinalCatalog}"""
        def finalViewResult = sql("""select id from ${catalog_name}.doris_test.jdbc_timestamp_final_view
            where ts < '2022-02-01 00:00:00+00:00' order by id""")
        assertEquals(["2"], finalViewResult.collect { it[0].toString() })

        sql """ drop catalog if exists ${catalog_name} """


        sql """ drop catalog if exists clickhouse_7_default """
        sql """ create catalog if not exists clickhouse_7_default properties(
                    "type"="jdbc",
                    "user"="default",
                    "password"="123456",
                    "jdbc_url" = "jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test",
                    "driver_url" = "${driver_url_7}",
                    "driver_class" = "com.clickhouse.jdbc.ClickHouseDriver"
        );"""

        order_qt_clickhouse_7_default """ select * from clickhouse_7_default.doris_test.type; """
        order_qt_clickhouse_7_default_tvf """ select * from query('catalog' = 'clickhouse_7_default', 'query' = 'select * from doris_test.type;') order by 1; """
        order_qt_clickhouse_7_default_tvf_arr """ select * from query('catalog' = 'clickhouse_7_default', 'query' = 'select * from doris_test.arr;') order by 1; """

        sql """ drop catalog if exists clickhouse_7_default """

        sql """ drop catalog if exists clickhouse_7_catalog """

        sql """ create catalog if not exists clickhouse_7_catalog properties(
                    "type"="jdbc",
                    "user"="default",
                    "password"="123456",
                    "jdbc_url" = "jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test?databaseTerm=catalog",
                    "driver_url" = "${driver_url_7}",
                    "driver_class" = "com.clickhouse.jdbc.ClickHouseDriver"
        );"""

        order_qt_clickhouse_7_catalog """ select * from clickhouse_7_catalog.doris_test.type; """
        order_qt_clickhouse_7_catalog_tvf """ select * from query('catalog' = 'clickhouse_7_catalog', 'query' = 'select * from doris_test.type;') order by 1; """
        order_qt_clickhouse_7_catalog_tvf_arr """ select * from query('catalog' = 'clickhouse_7_catalog', 'query' = 'select * from doris_test.arr;') order by 1; """

        sql """ drop catalog if exists clickhouse_7_catalog """

        sql """ drop catalog if exists clickhouse_7_schema """

        sql """ create catalog if not exists clickhouse_7_schema properties(
                    "type"="jdbc",
                    "user"="default",
                    "password"="123456",
                    "jdbc_url" = "jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test?databaseTerm=schema",
                    "driver_url" = "${driver_url_7}",
                    "driver_class" = "com.clickhouse.jdbc.ClickHouseDriver"
        );"""

        order_qt_clickhouse_7_schema """ select * from clickhouse_7_schema.doris_test.type; """
        order_qt_clickhouse_7_schema_tvf """ select * from query('catalog' = 'clickhouse_7_schema', 'query' = 'select * from doris_test.type;') order by 1; """
        order_qt_clickhouse_7_schema_tvf_arr """ select * from query('catalog' = 'clickhouse_7_schema', 'query' = 'select * from doris_test.arr;') order by 1; """

        // test function rules
        // test push down
        sql """ drop catalog if exists clickhouse_7_catalog """
        // test invalid config
        test {
            sql """ create catalog if not exists clickhouse_7_catalog properties(
                        "type"="jdbc",
                        "user"="default",
                        "password"="123456",
                        "jdbc_url" = "jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test?databaseTerm=schema",
                        "driver_url" = "${driver_url_7}",
                        "driver_class" = "com.clickhouse.jdbc.ClickHouseDriver",
                        "function_rules" = '{"pushdown" : {"supported" : [null]}}'
            );"""

            exception """Failed to parse push down rules: {"pushdown" : {"supported" : [null]}}"""
        }

        sql """ create catalog if not exists clickhouse_7_catalog properties(
                    "type"="jdbc",
                    "user"="default",
                    "password"="123456",
                    "jdbc_url" = "jdbc:clickhouse://${externalEnvIp}:${clickhouse_port}/doris_test?databaseTerm=schema",
                    "driver_url" = "${driver_url_7}",
                    "driver_class" = "com.clickhouse.jdbc.ClickHouseDriver",
                    "function_rules" = '{"pushdown" : {"supported": ["abs"]}}'
        );"""
        sql "use clickhouse_7_catalog.doris_test"
        // ABS requires a numeric input; timezone-sensitive predicates must stay on Doris.
        explain {
            sql("select k6, k4 from type where abs(k6) > 0 and unix_timestamp(k4) > 0")
            contains """WHERE ((abs("k6") > 0))"""
            notContains "toUnixTimestamp("
            contains "PREDICATES:"
            contains "unix_timestamp"
        }
        sql """alter catalog clickhouse_7_catalog set properties("function_rules" = '');"""
        explain {
            sql("select k6, k4 from type where abs(k6) > 0 and unix_timestamp(k4) > 0")
            notContains "WHERE"
            notContains "toUnixTimestamp("
            contains "PREDICATES:"
            contains "unix_timestamp"
        }

        sql """alter catalog clickhouse_7_catalog set properties("function_rules" = '{"pushdown" : {"supported": ["abs"]}}')"""         
        explain {
            sql("select k6, k4 from type where abs(k6) > 0 and unix_timestamp(k4) > 0")
            contains """WHERE ((abs("k6") > 0))"""
            notContains "toUnixTimestamp("
            contains "PREDICATES:"
            contains "unix_timestamp"
        }

        // test rewrite
        sql """alter catalog clickhouse_7_catalog set properties("function_rules" = '{"pushdown" : {"supported": ["abs"]}, "rewrite" : {"abs" : "rewrite_func"}}')"""
        explain {
            sql("select k6, k4 from type where abs(k6) > 0 and unix_timestamp(k4) > 0")
            contains """WHERE ((rewrite_func("k6") > 0))"""
            notContains "toUnixTimestamp("
            contains "PREDICATES:"
            contains "unix_timestamp"
        }

        // reset function rules
        sql """alter catalog clickhouse_7_catalog set properties("function_rules" = '');"""
        explain {
            sql("select k6, k4 from type where abs(k6) > 0 and unix_timestamp(k4) > 0")
            notContains "WHERE"
            notContains "toUnixTimestamp("
            contains "PREDICATES:"
            contains "unix_timestamp"
        }

        // test invalid config
        test {
            sql """alter catalog clickhouse_7_catalog set properties("function_rules" = 'invalid_json')"""
            exception """Failed to parse push down rules: invalid_json"""
        }

        // sql """ drop catalog if exists clickhouse_7_schema """
    }
}
