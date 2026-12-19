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

suite("test_cdc_stream_tvf_mysql", "p0,external,mysql,external_docker,external_docker_mysql,nondatalake") {
    def currentDb = (sql "select database()")[0][0]
    def table1 = "user_info_cdc_stream_tvf"
    def mysqlDb = "test_cdc_db"

    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String mysql_port = context.config.otherConfigs.get("mysql_57_port");
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        def offset = ""
        def dmlOffset = ""

        // --- Validation error tests (no JDBC connection needed) ---

        test {
            sql """select * from cdc_stream(
                "type" = "mysql", "database" = "db", "table" = "t", "offset" = "initial",
                "jdbc_url" = "jdbc:mysql://localhost/db?socketFactory=url_secret",
                "user" = "user", "password" = "db_secret")"""
            check { result, exception, startTime, endTime ->
                assertTrue(exception.message.contains("JDBC URL property is not allowed for streaming sources: socketFactory"))
                assertFalse(exception.message.contains("jdbc:mysql:"))
                assertFalse(exception.message.contains("db_secret"))
                assertFalse(exception.message.contains("url_secret"))
            }
        }

        test {
            sql """select * from cdc_stream("type" = "mysql")"""
            exception "jdbc_url is required"
        }

        test {
            sql """select * from cdc_stream("jdbc_url" = "jdbc:mysql://localhost:3306")"""
            exception "type is required"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306")"""
            exception "table is required"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "table" = "t1")"""
            exception "offset is required"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "table" = "t1",
                "offset" = "latest")"""
            exception "database is required for MySQL"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "unknown_db",
                "jdbc_url" = "jdbc:foo://localhost:3306",
                "table" = "t1",
                "offset" = "latest")"""
            exception "Unsupported type"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "table" = "t1",
                "offset" = "latest")"""
            exception "type is required"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "database" = "db1",
                "table" = "t1",
                "offset" = "latest",
                "snapshot_split_size" = "abc")"""
            exception "Invalid value for key 'snapshot_split_size'"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "database" = "db1",
                "table" = "t1",
                "offset" = "latest",
                "snapshot_parallelism" = "0")"""
            exception "Invalid value for key 'snapshot_parallelism'"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "database" = "db1",
                "table" = "t1",
                "offset" = "abc")"""
            exception "Invalid value for key 'offset'"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "database" = "db1",
                "table" = "t1",
                "offset" = "latest",
                "ssl_mode" = "bogus")"""
            exception "Invalid value for key 'ssl_mode'"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://localhost:3306",
                "database" = "db1",
                "table" = "t1",
                "offset" = "latest",
                "ssl_mode" = "verify-ca")"""
            exception "ssl_mode 'verify-ca' requires ssl_rootcert to be set"
        }

        // --- Data setup ---

        connect("root", "123456", "jdbc:mysql://${externalEnvIp}:${mysql_port}") {
            sql """CREATE DATABASE IF NOT EXISTS ${mysqlDb}"""
            sql """DROP TABLE IF EXISTS ${mysqlDb}.${table1}"""
            sql """CREATE TABLE ${mysqlDb}.${table1} (
                  `name` varchar(200) NOT NULL,
                  `age` int DEFAULT NULL,
                  `tinyint_1` tinyint(1) DEFAULT NULL,
                  `year_zero` year DEFAULT NULL,
                  PRIMARY KEY (`name`)
                ) ENGINE=InnoDB"""
            sql """INSERT INTO ${mysqlDb}.${table1} VALUES ('A1', 1, 0, 0);"""
            sql """INSERT INTO ${mysqlDb}.${table1} VALUES ('B1', 2, 1, 2023);"""

            def result = sql_return_maparray "show master status"
            def file = result[0]["File"]
            def position = result[0]["Position"]
            offset = """{"file":"${file}","pos":"${position}"}"""
            // Values 4 and YEAR 0 distinguish numeric JDBC semantics from boolean/date semantics.
            sql """INSERT INTO ${mysqlDb}.${table1} VALUES ('C1', 3, 4, 0);"""
            sql """INSERT INTO ${mysqlDb}.${table1} VALUES ('D1', 4, -1, 2024);"""

            // capture offset before UPDATE/DELETE events
            def result2 = sql_return_maparray "show master status"
            dmlOffset = """{"file":"${result2[0]["File"]}","pos":"${result2[0]["Position"]}"}"""
            sql """UPDATE ${mysqlDb}.${table1} SET age = 99 WHERE name = 'C1';"""
            sql """DELETE FROM ${mysqlDb}.${table1} WHERE name = 'D1';"""
        }

        // A legacy driver URL is ignored; a SELECT-authorized user can still read the source.
        String driverUser = "test_cdc_stream_tvf_mysql_driver_user"
        def jdbcTokens = context.getJdbcUrl().split('/')
        String driverUserUrl = jdbcTokens[0] + "//" + jdbcTokens[2] + "/" + currentDb + "?"
        sql """DROP USER IF EXISTS '${driverUser}'"""
        sql """CREATE USER '${driverUser}' IDENTIFIED BY '123456'"""
        sql """GRANT SELECT_PRIV ON ${currentDb}.* TO '${driverUser}'"""
        if (isCloudMode()) {
            def cluster = sql_return_maparray("SHOW CLUSTERS").find { it.is_current.equalsIgnoreCase("TRUE") }.cluster
            sql """GRANT USAGE_PRIV ON CLUSTER `${cluster}` TO '${driverUser}'"""
        }
        try {
            connectToDoris(driverUser, "123456", driverUserUrl) {
                qt_legacy_driver_ignored """SELECT count(*) FROM cdc_stream(
                        "type" = "mysql", "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                        "user" = "root", "password" = "123456",
                        "database" = "${mysqlDb}", "table" = "${table1}", "offset" = '${offset}',
                        "include_delete_sign" = "true", "driver_url" = "https://unused.invalid/driver.jar", "driver_class" = "unused.Driver") WHERE __DORIS_DELETE_SIGN__ = 0"""
            }
        } finally {
            sql """DROP USER '${driverUser}'"""
        }

        // --- INSERT-only: read C1 and D1 from binlog offset ---

        log.info("offset: " + offset)
        qt_select_tvf """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = '${offset}'
            ) order by name
        """

        // --- UPDATE and DELETE events: read from dmlOffset ---

        log.info("dmlOffset: " + dmlOffset)
        qt_select_tvf_dml """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = '${dmlOffset}'
            ) order by name
        """

        // --- offset=earliest: should return all rows (no exception) ---

        def earliestResult = sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = 'earliest'
            ) limit 1
        """
        assertNotNull(earliestResult)

        // --- offset=initial: unsupported ---

        test {
            sql """
            select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = 'initial')
            """
            exception "Unsupported offset: initial"
        }

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = 'notjson')"""
            exception "Invalid value for key 'offset'"
        }

        // --- Non-existent table ---

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "no_such_table",
                "offset" = '${offset}')
            """
            exception "Source table does not exist or is inaccessible: no_such_table"
        }

        // --- Wrong credentials ---

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                "user" = "wronguser",
                "password" = "wrongpass",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = '${offset}')
            """
            exception "SQL state 28000"
        }

        // --- Unreachable JDBC URL (closed port) ---

        test {
            sql """select * from cdc_stream(
                "type" = "mysql",
                "jdbc_url" = "jdbc:mysql://10.0.0.1:19999?connectTimeout=1000&socketTimeout=1000",
                "user" = "root",
                "password" = "123456",
                "database" = "${mysqlDb}",
                "table" = "${table1}",
                "offset" = '${offset}')
            """
            exception "Failed to inspect source schema"
        }
    }
}
