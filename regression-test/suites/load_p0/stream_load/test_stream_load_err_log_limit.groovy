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

suite("test_stream_load_err_log_limit", "p0, nonConcurrent") {
    sql "show tables"

    def tableName = "test_stream_load_err_log_limit_table"

    sql """ DROP TABLE IF EXISTS ${tableName} """
    sql """
        CREATE TABLE IF NOT EXISTS ${tableName} (
            `k1` int NOT NULL,
            `k2` varchar(20) NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`k1`)
        DISTRIBUTED BY HASH(`k1`) BUCKETS 3
        PROPERTIES ("replication_allocation" = "tag.location.default: 1");
    """

    def backendId_to_backendIP = [:]
    def backendId_to_backendHttpPort = [:]
    getBackendIpHttpPort(backendId_to_backendIP, backendId_to_backendHttpPort);

    def paramName = "load_error_log_limit_bytes"
    def useTLS = context.config.otherConfigs.get("enableTLS")?.toString()?.equalsIgnoreCase("true") ?: false
    def beRequest = { method, id, path ->
        def scheme = useTLS ? "https" : "http"
        def url = "${scheme}://${backendId_to_backendIP[id]}:${backendId_to_backendHttpPort[id]}${path}".toString()
        if (useTLS) {
            url += " --cert " + context.config.otherConfigs.get("trustCert") +
                    " --cacert " + context.config.otherConfigs.get("trustCACert") +
                    " --key " + context.config.otherConfigs.get("trustCAKey")
        }
        curl(method, url)
    }
    def originalValues = backendId_to_backendIP.keySet().collectEntries { id ->
        def (code, out, err) = beRequest("GET", id, "/api/show_config?conf_item=${paramName}")
        assertEquals(0, code)
        def item = parseJson(out).find { it[0] == paramName }
        assertNotNull(item, "Cannot read ${paramName} on BE ${id}")
        [(id): item[2]]
    }
    def setBeParam = { id, value ->
        def (code, out, err) = beRequest("POST", id, "/api/update_config?${paramName}=${value}")
        assertEquals(0, code)
        assertTrue(out.contains("OK"))
    }

    try {
        originalValues.each { id, value -> setBeParam(id, "50") }

        streamLoad {
            table "${tableName}"
            set 'column_separator', ','
            set 'columns', 'k1, k2, k3'
            file 'test_stream_load_err_log_limit.csv'

            check { result, exception, startTime, endTime ->
                if (exception != null) {
                    throw exception
                }
                log.info("Stream load result: ${result}".toString())
                def json = parseJson(result)
                def (code, out, err) = curl("GET", json.ErrorURL)
                log.info("error result: " + out)
                def checkError = out.contains("error log is too long")
                assertTrue(checkError)
                log.info("url: " + json.ErrorURL)
            }
        }
    } finally {
        originalValues.each { id, value -> setBeParam(id, value) }
    }

    sql "sync"
    qt_sql "select count(*) from ${tableName}"
    sql """ DROP TABLE IF EXISTS ${tableName} """
}
