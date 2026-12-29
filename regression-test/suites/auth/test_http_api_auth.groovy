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

import org.apache.doris.regression.suite.ClusterOptions
import org.apache.doris.regression.util.Http
import org.apache.http.client.methods.RequestBuilder
import org.apache.http.entity.ContentType
import org.apache.http.entity.StringEntity
import org.apache.http.impl.client.HttpClients
import org.apache.http.util.EntityUtils
import groovy.json.JsonSlurper

suite("test_http_api_auth", "docker") {
    def options = new ClusterOptions()
    options.cloudMode = false  // 存算一体模式

    docker(options) {
        // Get FE and BE HTTP addresses from cluster
        def fe = cluster.getFeByIndex(1)
        def be = cluster.getBeByIndex(1)
        def feHost = fe.host + ":" + fe.httpPort
        def beHost = be.host + ":" + be.httpPort

        def jsonSlurper = new JsonSlurper()

        // Helper to check JSON response code
        def checkJsonCode = { bodyStr, expectedCode ->
            def json = jsonSlurper.parseText(bodyStr)
            assertEquals(expectedCode, json.code)
        }

        // ========== Setup ==========
        sql """CREATE USER IF NOT EXISTS 'test_user'@'%' IDENTIFIED BY 'test_password'"""
        sql """GRANT SELECT_PRIV ON *.* TO 'test_user'@'%'"""

        sql """CREATE USER IF NOT EXISTS 'admin_user'@'%' IDENTIFIED BY 'admin_password'"""
        sql """GRANT ADMIN_PRIV ON *.*.* TO 'admin_user'@'%'"""

        // ========== Test Scenario 1: enable_all_http_auth = false ==========
        sql """ADMIN SET FRONTEND CONFIG ("enable_all_http_auth" = "false")"""

        // FE Health - no auth needed
        httpTest {
            endpoint feHost
            uri "/api/health"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)  // code 0 means success
            }
        }

        // FE Metrics - no auth needed
        httpTest {
            endpoint feHost
            uri "/metrics"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                assertTrue(body.contains("doris_"))
            }
        }

        // BE Health - no auth needed
        httpTest {
            endpoint beHost
            uri "/api/health"
            op "get"
            check { code, body ->
                assertEquals(200, code)
            }
        }

        // ========== Test Scenario 2: enable_all_http_auth = true - Public APIs ==========
        // Health and Metrics endpoints are always public (no auth required)
        sql """ADMIN SET FRONTEND CONFIG ("enable_all_http_auth" = "true")"""

        // FE Health - still accessible without auth (public endpoint)
        httpTest {
            endpoint feHost
            uri "/api/health"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)  // Health is always public
            }
        }

        // FE Health - also works with auth
        httpTest {
            endpoint feHost
            uri "/api/health"
            op "get"
            basicAuthorization "test_user", "test_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)
            }
        }

        // FE Metrics - still accessible without auth (public endpoint)
        httpTest {
            endpoint feHost
            uri "/metrics"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                assertTrue(body.contains("doris_"))  // Metrics is always public
            }
        }

        // FE Metrics - also works with auth
        httpTest {
            endpoint feHost
            uri "/metrics"
            op "get"
            basicAuthorization "test_user", "test_password"
            check { code, body ->
                assertEquals(200, code)
                assertTrue(body.contains("doris_"))
            }
        }

        // ========== Test Scenario 3: Connector APIs ==========

        // FE Backends API - no auth returns 401 in JSON body
        httpTest {
            endpoint feHost
            uri "/api/backends"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 401)
            }
        }

        // Connectors can discover backends with a regular account.
        httpTest {
            endpoint feHost
            uri "/api/backends"
            op "get"
            basicAuthorization "test_user", "test_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)
            }
        }

        // FE Backends API - admin user succeeds
        httpTest {
            endpoint feHost
            uri "/api/backends"
            op "get"
            basicAuthorization "admin_user", "admin_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)
            }
        }

        sql "DROP TABLE IF EXISTS http_auth_schema"
        sql """
            CREATE TABLE http_auth_schema (id INT, v INT)
            DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "light_schema_change" = "true")
        """

        // The connector sends a GET with a JSON body, which httpTest's GET does not support.
        def db = context.dbName
        def payload = '{"isDropColumn":false,"columnName":"added_col"}'
        def request = RequestBuilder.get("http://${feHost}/api/enable_light_schema_change/${db}/http_auth_schema")
                .setHeader("Authorization", Http.basicAuthorization("test_user", "test_password"))
                .setEntity(new StringEntity(payload, ContentType.APPLICATION_JSON))
                .build()
        HttpClients.createDefault().withCloseable { client ->
            client.execute(request).withCloseable { response ->
                assertEquals(200, response.statusLine.statusCode)
                checkJsonCode(EntityUtils.toString(response.entity), 0)
            }
        }

        // The SQL still requires ALTER on the target table.
        def addColumn = {
            Http.POST("http://${feHost}/api/query/default_cluster/${db}",
                    [stmt: "ALTER TABLE http_auth_schema ADD COLUMN added_col INT"], true, "test_user", "test_password")
        }
        def denied = addColumn()
        assertEquals(1, denied.code)
        assertTrue(denied.data.toLowerCase().contains("denied"))
        sql """GRANT ALTER_PRIV ON ${db}.http_auth_schema TO 'test_user'@'%'"""
        assertEquals(0, addColumn().code)

        // ========== Test Scenario 4: Wrong Credentials ==========

        // Wrong password
        httpTest {
            endpoint feHost
            uri "/api/backends"
            op "get"
            basicAuthorization "admin_user", "wrong_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 401)
            }
        }

        // Non-existent user
        httpTest {
            endpoint feHost
            uri "/api/backends"
            op "get"
            basicAuthorization "non_existent_user", "password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 401)
            }
        }

        // Health endpoint works even with wrong credentials (public endpoint)
        httpTest {
            endpoint feHost
            uri "/api/health"
            op "get"
            basicAuthorization "test_user", "wrong_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)  // Health is always public
            }
        }

        // ========== Cleanup ==========
        sql """DROP USER IF EXISTS 'test_user'@'%'"""
        sql """DROP USER IF EXISTS 'admin_user'@'%'"""

        // Restore default config
        sql """ADMIN SET FRONTEND CONFIG ("enable_all_http_auth" = "false")"""
    }
}
