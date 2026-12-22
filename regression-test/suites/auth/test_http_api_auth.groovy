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
import groovy.json.JsonSlurper

suite("test_http_api_auth", "docker") {
    def jsonSlurper = new JsonSlurper()

    // Helper to check JSON response code
    def checkJsonCode = { bodyStr, expectedCode ->
        def json = jsonSlurper.parseText(bodyStr)
        assertEquals(expectedCode, json.code)
    }

    // Exercise the production default instead of the regression cluster's legacy client setting.
    def strict = new ClusterOptions()
    strict.cloudMode = false
    [strict.feConfigs, strict.beConfigs].each { configs ->
        configs.remove("enable_ops_http_basic_auth=true")
        configs.add("http_token=ops-test")
    }

    docker(strict) {
        def fe = cluster.getFeByIndex(1)
        def be = cluster.getBeByIndex(1)
        def feHost = fe.host + ":" + fe.httpPort
        def beHost = be.host + ":" + be.httpPort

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

        httpTest {
            endpoint feHost
            uri "/api/show_runtime_info"
            op "get"
            basicAuthorization "root", ""
            check { code, body -> checkJsonCode(body, 401) }
        }
        httpTest {
            endpoint feHost
            uri "/api/show_runtime_info?token=ops-test"
            op "get"
            check { code, body ->
                checkJsonCode(body, 0)
                assertTrue(body.contains("thread_cnt"))
            }
        }
        httpTest {
            endpoint beHost
            uri "/api/compaction/run_status"
            op "get"
            basicAuthorization "root", ""
            check { code, body -> assertEquals(403, code) }
        }
        httpTest {
            endpoint beHost
            uri "/api/compaction/run_status?token=ops-test"
            op "get"
            check { code, body -> assertEquals(200, code) }
        }
    }

    // In compatibility mode both credentials work; permissions are still enforced.
    def options = new ClusterOptions()
    options.cloudMode = false  // 存算一体模式

    options.feConfigs += ['http_token=ops-test']
    options.beConfigs += ['http_token=ops-test']
    docker(options) {
        def be = cluster.getBeByIndex(1)
        def beHost = be.host + ":" + be.httpPort
        httpTest {
            endpoint beHost
            uri "/api/compaction/run_status"
            op "get"
            basicAuthorization "root", ""
            check { code, body -> assertEquals(200, code) }
        }
        httpTest {
            endpoint beHost
            uri "/api/compaction/run_status?token=ops-test"
            op "get"
            check { code, body -> assertEquals(200, code) }
        }
        // Get FE HTTP address from cluster
        def fe = cluster.getFeByIndex(1)
        def feHost = fe.host + ":" + fe.httpPort

        // ========== Setup ==========
        sql """CREATE USER IF NOT EXISTS 'test_user'@'%' IDENTIFIED BY 'test_password'"""
        sql """GRANT SELECT_PRIV ON *.* TO 'test_user'@'%'"""

        sql """CREATE USER IF NOT EXISTS 'admin_user'@'%' IDENTIFIED BY 'admin_password'"""
        sql """GRANT ADMIN_PRIV ON *.*.* TO 'admin_user'@'%'"""

        // ========== Test Scenario 2: Public APIs ==========
        // Health and Metrics endpoints are always public (no auth required)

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

        // An operations token works even in compatibility mode, but anonymous access does not.
        httpTest {
            endpoint feHost
            uri "/api/show_runtime_info?token=ops-test"
            op "get"
            check { code, body -> checkJsonCode(body, 0) }
        }
        httpTest {
            endpoint feHost
            uri "/api/show_runtime_info"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 401)
            }
        }

        // A valid but non-admin account is authenticated and then refused by the ADMIN check.
        httpTest {
            endpoint feHost
            uri "/api/show_runtime_info"
            op "get"
            basicAuthorization "test_user", "test_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 401)  // "Access denied; you need ... Admin_priv"
            }
        }

        // An admin account gets the payload.
        httpTest {
            endpoint feHost
            uri "/api/show_runtime_info"
            op "get"
            basicAuthorization "admin_user", "admin_password"
            check { code, body ->
                assertEquals(200, code)
                checkJsonCode(body, 0)
                assertTrue("${body}".contains("thread_cnt"))
            }
        }

        // ========== Test Scenario 3b: Password-only APIs ==========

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

        // BackendsAction only calls executeCheckPassword -- it deliberately has no privilege
        // check, because the Flink/Spark connectors call it with an ordinary load account to
        // discover backends before a stream load. So a valid non-admin user succeeds here. This
        // endpoint authenticates; it does not authorize.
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

        // ========== Test Scenario 4: Wrong Credentials on Admin APIs ==========

        // Test wrong password returns 401 on admin API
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

        // Test non-existent user returns 401 on admin API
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
    }
}
