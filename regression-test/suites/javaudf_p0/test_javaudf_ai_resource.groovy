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

import javax.tools.ToolProvider
import java.util.jar.JarEntry
import java.util.jar.JarOutputStream

suite("test_javaudf_ai_resource", "p0,auth") {
    def dir = new File(context.file.parent, "jars")
    dir.mkdirs()
    def src = new File(context.file.parent, "AiResourceModel.java")
    assertEquals(0, ToolProvider.systemJavaCompiler.run(null, null, null,
            "-proc:none", "-classpath", dir.path, "-d", dir.path, src.path))
    def jar = new File(dir, "ai-resource-model.jar")
    new JarOutputStream(jar.newOutputStream()).withCloseable { out ->
        out.putNextEntry(new JarEntry("AiResourceModel.class"))
        out.write(new File(dir, "AiResourceModel.class").bytes)
        out.closeEntry()
    }
    scp_udf_file_to_all_be(jar.path)
    scp_udf_file_to_all_fe(jar.path)
    def ordinaryJar = new File(dir, "java-udf-case-jar-with-dependencies.jar")
    scp_udf_file_to_all_be(ordinaryJar.path)
    scp_udf_file_to_all_fe(ordinaryJar.path)

    def first = "javaudf_ai_first"
    def second = "javaudf_ai_second"
    def user = "javaudf_ai_user"
    def admin = context.getConnection()
    def drop = {
        sql "DROP FUNCTION IF EXISTS ai_resource_model(STRING)"
        sql "DROP FUNCTION IF EXISTS ai_resource_model(STRING, STRING)"
        sql "DROP USER IF EXISTS '${user}'"
        sql "DROP RESOURCE IF EXISTS '${first}'"
        sql "DROP RESOURCE IF EXISTS '${second}'"
    }
    drop()
    try {
        [first: first, second: second].each { model, name ->
            sql """CREATE RESOURCE '${name}' PROPERTIES (
                    'type'='ai', 'ai.provider_type'='local',
                    'ai.endpoint'='http://localhost:8000', 'ai.model_name'='${model}')"""
        }
        sql """CREATE FUNCTION ai_resource_model(STRING, STRING) RETURNS STRING
                PROPERTIES ('file'='file://${jar.path}', 'symbol'='AiResourceModel',
                            'type'='JAVA_UDF', 'use_ai_resource'='true', 'static_load'='true')"""
        sql "SET default_ai_resource = '${first}'"
        test {
            sql "SELECT ai_resource_model('text')"
            exception "which has 1 arity"
        }
        order_qt_two_resources "SELECT ai_resource_model('${first}', 'input'), ai_resource_model('${second}', 'input')"
        order_qt_folded """SELECT ai_resource_model(concat('${first}', ''), cast(number as string))
                          FROM numbers("number"="3")"""
        sql "DROP TABLE IF EXISTS javaudf_ai_point"
        sql """CREATE TABLE javaudf_ai_point (id INT, content STRING)
                UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                            "light_schema_change"="true", "store_row_column"="true")"""
        sql "INSERT INTO javaudf_ai_point VALUES (1, 'one'), (2, 'two')"
        sql "SET enable_short_circuit_query = true"
        order_qt_point """SELECT ai_resource_model('${first}', content)
                          FROM javaudf_ai_point WHERE id = 1"""
        def url = getServerPrepareJdbcUrl(context.config.jdbcUrl, context.dbName)
        connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
            sql "SET enable_short_circuit_query = true"
            def boundQuery = "SELECT ai_resource_model(?, content) FROM javaudf_ai_point WHERE id = ?"
            prepareStatement(boundQuery).withCloseable { stmt ->
                assertEquals(com.mysql.cj.jdbc.ServerPreparedStatement, stmt.class)
                stmt.setString(1, first)
                stmt.setInt(2, 1)
                qe_bound_first stmt
                stmt.setString(1, second)
                stmt.setInt(2, 2)
                qe_bound_second stmt
            }
        }
        test {
            sql "SELECT ai_resource_model('javaudf_missing', 'input')"
            exception "does not exist"
        }
        test {
            sql "SELECT ai_resource_model('', 'input')"
            exception "constant string"
        }
        test {
            sql """SELECT ai_resource_model(cast(number as string), 'input') FROM numbers("number"="2")"""
            exception "constant string"
        }
        sql "CREATE USER '${user}' IDENTIFIED BY 'AiResource_12345'"
        sql "GRANT SELECT_PRIV, LOAD_PRIV ON ${context.dbName}.* TO '${user}'"
        if (isCloudMode()) {
            def clusters = sql "SHOW CLUSTERS"
            sql "GRANT USAGE_PRIV ON CLUSTER `${clusters[0][0]}` TO '${user}'"
        }
        connect(user, "AiResource_12345", url) {
            def checkDenied = {
                test {
                    sql "SELECT ai_resource_model('${first}', 'input')"
                    exception "privilege(s) on resource ${first}"
                }
            }
            checkDenied()
            sql_impl(admin, "GRANT USAGE_PRIV ON RESOURCE '${first}' TO '${user}'")
            order_qt_granted "SELECT ai_resource_model('${first}', 'input')"
            sql "SET enable_fast_analyze_into_values = true"
            sql "INSERT INTO javaudf_ai_point VALUES (3, ai_resource_model('${first}', 'fast'))"
            test {
                sql """INSERT INTO javaudf_ai_point VALUES
                       (4, ai_resource_model('${first}', 'allowed')),
                       (5, ai_resource_model(concat('${second}', ''), 'denied'))"""
                exception "privilege(s) on resource ${second}"
            }
            sql "SET enable_fast_analyze_into_values = false"
            sql "INSERT INTO javaudf_ai_point VALUES (6, ai_resource_model('${first}', 'normal'))"
            order_qt_insert_values "SELECT id, content FROM javaudf_ai_point WHERE id >= 3"
            test {
                sql "SELECT ai_resource_model('${second}', 'input')"
                exception "privilege(s) on resource ${second}"
            }
            prepareStatement("SELECT ai_resource_model(?, 'input')").withCloseable { stmt ->
                assertEquals(com.mysql.cj.jdbc.ServerPreparedStatement, stmt.class)
                stmt.setString(1, first)
                qe_bound_granted stmt
                sql_impl(admin, "REVOKE USAGE_PRIV ON RESOURCE '${first}' FROM '${user}'")
                try {
                    stmt.executeQuery()
                    fail("Expected EXECUTE to check the revoked resource privilege")
                } catch (java.sql.SQLException e) {
                    assertTrue(e.message.contains("privilege(s) on resource ${first}"))
                }
            }
            checkDenied()
        }
        sql """CREATE FUNCTION ai_resource_model(STRING) RETURNS STRING
                PROPERTIES ('file'='file://${ordinaryJar.path}', 'symbol'='org.apache.doris.udf.Echo\$EchoString',
                            'type'='JAVA_UDF')"""
        order_qt_ordinary "SELECT ai_resource_model('input'), ai_resource_model('${first}', 'input')"
        explain {
            sql "SELECT upper(ai_resource_model(content)) FROM javaudf_ai_point WHERE id = 1"
            contains "SHORT-CIRCUIT"
        }
        explain {
            sql "SELECT upper(ai_resource_model('${first}', content)) FROM javaudf_ai_point WHERE id = 1"
            notContains "SHORT-CIRCUIT"
        }
    } finally {
        sql "SET default_ai_resource = ''"
        drop()
    }
}
