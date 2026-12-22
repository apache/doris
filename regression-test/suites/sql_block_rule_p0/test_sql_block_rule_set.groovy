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

suite("test_sql_block_rule_set", "nonConcurrent") {
    String user = "test_sql_block_rule_set_user"
    String password = "Test_1234"
    String database = context.config.defaultDb
    String blockedSql = "SET sql_select_limit=501"
    String allowedBatch = "SET sql_select_limit=321;SET sql_select_limit=654"
    String deniedBatch = "SET sql_select_limit=502;SELECT 1"
    String invalidBatch = "SET unknown_set_variable_71777=1;SET sql_select_limit=456"
    String rules = "test_set_regex_rule, test_set_hash_rule, test_set_batch_rule, " +
            "test_set_batch_hash_rule, test_set_invalid_batch_hash_rule, test_set_denied_batch_rule"
    def sqlHash = { String text ->
        java.security.MessageDigest.getInstance("MD5").digest(text.getBytes("UTF-8")).encodeHex().toString()
    }

    sql "DROP SQL_BLOCK_RULE IF EXISTS ${rules}"
    sql "DROP USER IF EXISTS '${user}'"
    sql "CREATE USER '${user}' IDENTIFIED BY '${password}'"
    try {
        sql "GRANT SELECT_PRIV ON `${database}` TO ${user}"
        if (isCloudMode()) {
            def clusters = sql "SHOW CLUSTERS"
            sql "GRANT USAGE_PRIV ON CLUSTER `${clusters[0][0]}` TO ${user}"
        }
        sql 'CREATE SQL_BLOCK_RULE test_set_batch_rule PROPERTIES ("sql"="SELECT 918273", "global"="true", "enable"="true")'
        sql 'CREATE SQL_BLOCK_RULE test_set_regex_rule PROPERTIES ("sql"="SET sql_select_limit=501", "global"="true", "enable"="true")'
        order_qt_show_regex_rule "SHOW SQL_BLOCK_RULE FOR test_set_regex_rule"

        connectToDoris(user, password, context.config.jdbcUrl) {
            sql "SET sql_select_limit=100"
            test {
                sql blockedSql
                exception "sql match regex sql block rule: test_set_regex_rule"
            }
            order_qt_regex_unchanged "SELECT @@sql_select_limit"

            sql "SET sql_select_limit=200"
            order_qt_unmatched_set "SELECT @@sql_select_limit"

            // The continued comment contains a semicolon, but the batch has only two statements.
            test {
                sql "SET sql_select_limit=321;-- continued\\\nignored; still a comment\nSELECT 918273"
                exception "sql match regex sql block rule: test_set_batch_rule"
            }
            order_qt_allowed_before_rejection "SELECT @@sql_select_limit"
        }

        sql 'ALTER SQL_BLOCK_RULE test_set_regex_rule PROPERTIES ("enable"="false")'
        sql """CREATE SQL_BLOCK_RULE test_set_hash_rule
            PROPERTIES ("sqlHash"="${sqlHash(blockedSql)}", "global"="false", "enable"="true")"""
        order_qt_show_hash_rule "SHOW SQL_BLOCK_RULE FOR test_set_hash_rule"

        // Disabled global rule and unbound user rule must not prevent normal SET.
        connectToDoris(user, password, context.config.jdbcUrl) {
            sql blockedSql
            order_qt_disabled_unbound "SELECT @@sql_select_limit"
        }

        sql "SET PROPERTY FOR '${user}' 'sql_block_rules' = 'test_set_hash_rule'"
        connectToDoris(user, password, context.config.jdbcUrl) {
            sql "SET sql_select_limit=100"
            test {
                sql blockedSql
                exception "sql match hash sql block rule: test_set_hash_rule"
            }
            order_qt_hash_unchanged "SELECT @@sql_select_limit"
        }

        sql """CREATE SQL_BLOCK_RULE test_set_batch_hash_rule
            PROPERTIES ("sqlHash"="${sqlHash(allowedBatch)}", "global"="true", "enable"="true")"""

        sql """CREATE SQL_BLOCK_RULE test_set_invalid_batch_hash_rule
            PROPERTIES ("sqlHash"="${sqlHash(invalidBatch)}", "global"="true", "enable"="true")"""

        sql 'ALTER SQL_BLOCK_RULE test_set_regex_rule PROPERTIES ("sql"="SET sql_select_limit=502", "enable"="true")'
        sql """CREATE SQL_BLOCK_RULE test_set_denied_batch_rule
            PROPERTIES ("sqlHash"="${sqlHash(deniedBatch)}", "global"="true", "enable"="true")"""

        // Exercise real COM_STMT_PREPARE / COM_STMT_EXECUTE, not client-side substitution.
        String preparedUrl = getServerPrepareJdbcUrl(context.config.jdbcUrl, database, false) +
                "&emulateUnsupportedPstmts=false"
        connect(user, password, preparedUrl) {
            sql "SET sql_select_limit=100"
            def connection = context.getConnection()
            connection.prepareStatement("SELECT 271828 + 1 AS k ORDER BY k").withCloseable { query ->
                assertTrue(query instanceof com.mysql.cj.jdbc.ServerPreparedStatement)
                // TestAction prepares its SQL. Use COM_QUERY for the batch, then COM_STMT_EXECUTE for the SELECT.
                String hashError = "sql match hash sql block rule: test_set_hash_rule"
                def rejectBatch = { String batch, String message = hashError ->
                    connection.createStatement().withCloseable { stmt ->
                        def error = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                                { stmt.execute(batch) } as org.junit.jupiter.api.function.Executable)
                        assertTrue(error.message.contains(message), error.message)
                    }
                }
                // EXECUTE must be the very next command on this connection for both ways of splitting the batch.
                rejectBatch("$blockedSql;SET sql_select_limit=654;-- continued\\\nignored; still a comment\nSELECT 1")
                qe_select_after_rejected_set query
                rejectBatch("$blockedSql;SELECT 1")
                qe_select_after_plain_rejected_set query
                rejectBatch(deniedBatch, "sql match regex sql block rule: test_set_regex_rule")
                qe_select_after_regex_rejection query
                order_qt_after_regex_rejection "SELECT @@sql_select_limit"
                // Both SETs are allowed. The following EXECUTE must not inherit the batch rule.
                connection.createStatement().withCloseable { stmt -> stmt.execute(allowedBatch) }
                qe_select_after_successful_sets query
                order_qt_last_successful_set "SELECT @@sql_select_limit"
                // A validation error leaves the failing SET hash, so the whole-batch rule must not hit EXECUTE.
                rejectBatch(invalidBatch, "Unknown system variable")
                qe_select_after_invalid_set query
                order_qt_after_invalid_set "SELECT @@sql_select_limit"
            }
            connection.prepareStatement(blockedSql).withCloseable { blocked ->
                assertTrue(blocked instanceof com.mysql.cj.jdbc.ServerPreparedStatement)
                sql "SET query_timeout=300"
                // TestAction accepts SQL text only; use the binary prepared-statement API for this error.
                def error = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                        { blocked.execute() } as org.junit.jupiter.api.function.Executable)
                assertTrue(error.message.contains("sql match hash sql block rule: test_set_hash_rule"))
                order_qt_prepared_hash_unchanged "SELECT @@sql_select_limit"
            }
            connection.prepareStatement("SET sql_select_limit=200").withCloseable { allowed ->
                assertTrue(allowed instanceof com.mysql.cj.jdbc.ServerPreparedStatement)
                allowed.execute()
                order_qt_prepared_unmatched_set "SELECT @@sql_select_limit"
            }
        }
    } finally {
        sql "DROP SQL_BLOCK_RULE IF EXISTS ${rules}"
        sql "DROP USER IF EXISTS '${user}'"
    }
}
