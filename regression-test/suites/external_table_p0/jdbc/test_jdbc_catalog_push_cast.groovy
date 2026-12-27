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

suite("test_jdbc_catalog_push_cast", "p0,external,mysql,external_docker,external_docker_mysql") {
    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String s3_endpoint = getS3Endpoint()
    String bucket = getS3BucketName()
    String driver_url = "https://${bucket}.${s3_endpoint}/regression/jdbc_driver/mysql-connector-j-8.4.0.jar"
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String mysql_port = context.config.otherConfigs.get("mysql_57_port");

        sql """drop catalog if exists jdbc_catalog_push_cast """
        sql """create catalog if not exists jdbc_catalog_push_cast properties(
            "type"="jdbc",
            "user"="root",
            "password"="123456",
            "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}/doris_test?useSSL=false",
            "driver_url" = "${driver_url}",
            "driver_class" = "com.mysql.cj.jdbc.Driver"
        );"""

        sql "set enable_jdbc_cast_predicate_push_down = false;"

        sql "use jdbc_catalog_push_cast.doris_test"

        def remoteExecute = { String query ->
            sql("CALL EXECUTE_STMT('jdbc_catalog_push_cast', '" + query.replace("'", "''") + "')")
        }
        remoteExecute("DROP TABLE IF EXISTS doris_test.jdbc_path_filter")
        remoteExecute("CREATE TABLE doris_test.jdbc_path_filter (id INT PRIMARY KEY, path_text VARCHAR(32))")
        // CHAR(92) keeps the fixture independent of the MySQL session's escape mode.
        remoteExecute("INSERT INTO doris_test.jdbc_path_filter VALUES " +
                "(1, 'first'), (2, CONCAT('dir', CHAR(92), 'notes')), (3, 'last')")
        def checkPathFilter = { String tag, String value ->
            String query = """SELECT id FROM jdbc_path_filter
                              WHERE id > 0 AND path_text = ${value} LIMIT 1"""
            explain {
                sql(query)
                check { String plan ->
                    def remote = plan.readLines().find { it.contains("QUERY: SELECT") }
                    assertNotNull(remote)
                    assertTrue(remote.contains("`id` > 0"), remote)
                    assertFalse(remote.contains("notes"), remote)
                }
            }
            quickTest(tag, query, "SELECT CAST(2 AS INT)")
        }
        String pathLiteral = "'dir\\\\notes'"
        checkPathFilter("jdbc_path_literal", pathLiteral)

        qt_sql """select * from test_cast where date(datetime_c) = '2022-01-01';"""

        explain {
            sql("select * from test_cast where date(datetime_c) = '2022-01-01';")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where datetime_c = now();")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where datetime_c = cast(cast('2022-01-01 00:00:01' as datetime) as string);")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast` WHERE ((`datetime_c` = '2022-01-01 00:00:01'))")
        }

        explain {
            sql("select * from test_cast where cast(datetime_c as datetime) = cast('2022-01-01 00:00:01' as datetime);")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where date_c = cast(cast('2022-01-01 00:00:01' as datetime) as date)")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where datetime_c = date_c;")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where datetime_c = '2022-01-01';")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where cast(datetime_c as string) = '2022-01-01 00:00:01';")
            contains("SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where datetime_c != '2022-01-01 00:00:01';")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast` WHERE ((`datetime_c` != '2022-01-01 00:00:01'))")
        }

        explain {
            sql("select * from test_cast where datetime_c in (cast('2022-01-01' as datetime), cast('2022-02-01' as datetime));")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast`")
        }

        explain {
            sql("select * from test_cast where date_c = cast(cast('2022-01-01 00:00:01' as datetime) as date) and id = 1;")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast` WHERE ((`id` = 1))")
        }

        sql "set enable_jdbc_cast_predicate_push_down = true;"

        // Keep both arms row-dependent so this reaches the pre-rendered CASE path.
        checkPathFilter("jdbc_path_case", "CASE WHEN id = 2 THEN ${pathLiteral} " +
                "WHEN id = 3 THEN 'other' ELSE 'missing' END")

        // Only '2' lies between '15' and '3' in string order. A remote numeric range would be empty.
        def textRange = """SELECT id FROM jdbc_path_filter
                           WHERE CAST(id AS STRING) > '15' AND CAST(id AS STRING) < '3' LIMIT 1"""
        explain {
            sql(textRange)
            check { String plan ->
                def remote = plan.readLines().find { it.contains("QUERY: SELECT") }
                assertNotNull(remote)
                assertFalse(remote.contains("`id` >"), remote)
                assertFalse(remote.contains("`id` <"), remote)
            }
        }
        quickTest("jdbc_cast_text_range", textRange, "SELECT CAST(2 AS INT)")

        remoteExecute("DROP TABLE IF EXISTS doris_test.jdbc_path_filter")

        explain {
            sql("select * from test_cast where cast(datetime_c as datetime) = cast('2022-01-01 00:00:01' as datetime);")
            contains("QUERY: SELECT `id`, `int_c`, `date_c`, `datetime_c` FROM `doris_test`.`test_cast` WHERE (`datetime_c` = '2022-01-01 00:00:01')")
        }

        sql """drop catalog if exists jdbc_catalog_push_cast """
    }
}
