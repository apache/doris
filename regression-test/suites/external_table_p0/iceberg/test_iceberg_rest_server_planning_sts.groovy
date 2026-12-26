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

import com.amazonaws.DefaultRequest
import com.amazonaws.auth.AWS4Signer
import com.amazonaws.auth.BasicAWSCredentials
import com.amazonaws.http.HttpMethodName
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpHandler
import com.sun.net.httpserver.HttpServer
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.xml.XmlSlurper

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

suite("test_iceberg_rest_server_planning_sts", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }
    def cfg = context.config.otherConfigs
    String host = cfg.get("externalEnvIp")
    String rest = "http://${host}:${cfg.get('iceberg_scan_planning_rest_uri_port')}"
    String storage = "http://${host}:${cfg.get('iceberg_minio_port')}"
    String tablePath = "/v1/namespaces/rest_guard_db/tables/sts_rows"

    // Request a real temporary session for the data-only user installed by scan-planning-init.
    // The regression framework includes the AWS signer, but no separate STS client.
    def assumeRole = {
        byte[] form = "Action=AssumeRole&Version=2011-06-15&DurationSeconds=900".getBytes("UTF-8")
        def request = new DefaultRequest("sts")
        request.endpoint = new URI(storage)
        request.httpMethod = HttpMethodName.POST
        request.resourcePath = "/"
        request.content = new ByteArrayInputStream(form)
        request.addHeader("Content-Type", "application/x-www-form-urlencoded")
        def signer = new AWS4Signer()
        signer.serviceName = "sts"
        signer.regionName = "us-east-1"
        signer.sign(request, new BasicAWSCredentials("scan_data_reader", "ScanDataOnly2026"))
        def connection = (HttpURLConnection) new URL("${storage}/").openConnection()
        try {
            connection.connectTimeout = 10000
            connection.readTimeout = 15000
            connection.requestMethod = "POST"
            request.headers.each { k, v -> connection.setRequestProperty(k, v) }
            connection.doOutput = true
            connection.outputStream.withCloseable { it.write(form) }
            assertEquals(200, connection.responseCode, "MinIO STS AssumeRole must succeed")
            def creds = connection.inputStream.withCloseable {
                new XmlSlurper().parse(it).AssumeRoleResult.Credentials
            }
            assertTrue(!creds.SessionToken.text().isEmpty(), "MinIO must issue a session token")
            return ["s3.access-key-id": creds.AccessKeyId.text(), "s3.secret-access-key": creds.SecretAccessKey.text(),
                    "s3.session-token": creds.SessionToken.text()]
        } finally {
            connection.disconnect()
        }
    }

    sql "DROP CATALOG IF EXISTS rest_sts_writer"
    sql "DROP CATALOG IF EXISTS rest_sts_reader"
    sql "DROP CATALOG IF EXISTS rest_sts_plan_only"
    sql """CREATE CATALOG rest_sts_writer PROPERTIES (
        'type'='iceberg', 'iceberg.catalog.type'='rest', 'uri'='${rest}',
        's3.endpoint'='${storage}', 's3.region'='us-east-1', 'use_path_style'='true',
        's3.access_key'='admin', 's3.secret_key'='password', 'scan-planning-mode'='client'
    )"""
    sql "CREATE DATABASE IF NOT EXISTS rest_sts_writer.rest_guard_db"
    sql "DROP TABLE IF EXISTS rest_sts_writer.rest_guard_db.sts_rows"
    sql "CREATE TABLE rest_sts_writer.rest_guard_db.sts_rows (id INT, name STRING, amount DECIMAL(10,2))"
    sql "INSERT INTO rest_sts_writer.rest_guard_db.sts_rows VALUES (1,'a',1.23),(2,'b',1.24),(3,'c',1.22),(4,'d',1.25)"
    order_qt_source "SELECT id FROM rest_sts_writer.rest_guard_db.sts_rows ORDER BY id"

    // The Docker REST fixture plans the actual files. As in test_iceberg_rest_labels, add
    // only what the fixture cannot supply: a table override, a row policy and scan credentials.
    def credentials = new AtomicReference<Map>()
    def rowPolicy = new AtomicReference<Map>([type: "lt-eq", term: "id", value: 2])
    def planCount = new AtomicInteger()
    def openPlans = ConcurrentHashMap.newKeySet()
    def proxy = HttpServer.create(new InetSocketAddress(0), 0)
    proxy.createContext("/v1/", { HttpExchange exchange ->
        def upstream = (HttpURLConnection) new URL(rest + exchange.requestURI.toString()).openConnection()
        try {
            String path = exchange.requestURI.path
            String method = exchange.requestMethod
            upstream.requestMethod = method
            upstream.connectTimeout = 10000
            upstream.readTimeout = 30000
            if (method == "POST") {
                upstream.setRequestProperty("Content-Type", "application/json")
                upstream.doOutput = true
                upstream.outputStream.withCloseable { it.write(exchange.requestBody.bytes) }
            } else {
                // JDK 17.0.2 HttpServer can close a keep-alive connection after HEAD or DELETE 204
                // if the empty request stream has not reached EOF before sendResponseHeaders.
                exchange.requestBody.close()
            }
            int status = upstream.responseCode
            def stream = status >= 400 ? upstream.errorStream : upstream.inputStream
            byte[] body = stream == null ? new byte[0] : stream.withCloseable { it.bytes }
            if (status == 200 && method == "GET" && path == tablePath) {
                def load = new JsonSlurper().parse(body)
                load.config = (load.config ?: [:]) + ["scan-planning-mode": "server"]
                body = JsonOutput.toJson(load).getBytes("UTF-8")
            } else if (status == 200 && method == "POST" && path == "${tablePath}/plan") {
                def plan = new JsonSlurper().parse(body)
                planCount.incrementAndGet()
                if (plan["plan-id"] != null) {
                    openPlans.add(plan["plan-id"])
                }
                def session = credentials.get()
                if (session != null) {
                    plan["storage-credentials"] = [[prefix: "s3://scan-planning/wh/", config: session]]
                }
                plan["file-scan-tasks"].each { task ->
                    def policy = rowPolicy.get()
                    def original = task["residual-filter"]
                    task["residual-filter"] = (original == null || original == true) ? policy :
                            [type: "and", left: original, right: policy]
                }
                body = JsonOutput.toJson(plan).getBytes("UTF-8")
            } else if (status == 204 && method == "DELETE" && path.startsWith("${tablePath}/plan/")) {
                openPlans.remove(path.tokenize("/").last())
            }
            exchange.responseHeaders.set("Content-Type", "application/json")
            exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length)
            if (body.length > 0) {
                exchange.responseBody.withCloseable { it.write(body) }
            }
        } finally {
            upstream.disconnect()
            exchange.close()
        }
    } as HttpHandler)
    proxy.start()
    try {
        String proxyHost = cfg.get("httpTvfHost") ?: host
        sql """CREATE CATALOG rest_sts_reader PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'uri'='http://${proxyHost}:${proxy.address.port}',
            's3.endpoint'='${storage}', 's3.region'='us-east-1', 'use_path_style'='true',
            's3.access_key'='invalid', 's3.secret_key'='invalid', 'scan-planning-mode'='client'
        )"""
        // Keep the catalog and object fixed. A cache hit would bypass MinIO authorization.
        sql "SET enable_file_cache = false"
        sql "SET enable_parquet_file_page_cache = false"
        sql "SET enable_page_cache = false"
        sql "SET enable_sql_cache = false"
        String readIds = "SELECT id FROM rest_sts_reader.rest_guard_db.sts_rows ORDER BY id"
        def denied = {
            test {
                sql readIds
                exception "403"
            }
        }
        denied()
        def first = assumeRole()
        credentials.set(first)
        order_qt_policy readIds
        order_qt_combined "SELECT id FROM rest_sts_reader.rest_guard_db.sts_rows WHERE id > 1 ORDER BY id"
        order_qt_hidden "SELECT name FROM rest_sts_reader.rest_guard_db.sts_rows ORDER BY name"
        qt_count "SELECT COUNT(*) FROM rest_sts_reader.rest_guard_db.sts_rows"

        // Keep the temporary key pair unchanged. The previous session token must not be reused.
        credentials.set(first.findAll { key, value -> key != "s3.session-token" })
        denied()
        def second = assumeRole()
        assertTrue(first["s3.access-key-id"] != second["s3.access-key-id"], "Expected a new STS session")
        credentials.set(first + ["s3.session-token": second["s3.session-token"]])
        denied()
        credentials.set(second)
        order_qt_rotated readIds
        rowPolicy.set([type: "lt", term: "amount", value: "1.234"])
        order_qt_decimal "SELECT id, amount FROM rest_sts_reader.rest_guard_db.sts_rows ORDER BY id"
        rowPolicy.set([type: "lt-eq", term: "id", value: 2])

        // Only the plan supplies the S3 endpoint, region and temporary identity.
        sql """CREATE CATALOG rest_sts_plan_only PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'uri'='http://${proxyHost}:${proxy.address.port}',
            'use_path_style'='true', 'scan-planning-mode'='server'
        )"""
        credentials.set(second + ["s3.endpoint": storage, "s3.region": "us-east-1", "s3.path-style-access": "true"])
        order_qt_plan_only "SELECT id FROM rest_sts_plan_only.rest_guard_db.sts_rows ORDER BY id"
        credentials.set(null)
        denied()
        assertTrue(planCount.get() > 0, "The catalog must use server planning")
        assertTrue(openPlans.isEmpty(), "Doris must close the REST plans, including after denied reads")
    } finally {
        proxy.stop(0)
        sql "DROP CATALOG IF EXISTS rest_sts_plan_only"
        sql "DROP CATALOG IF EXISTS rest_sts_reader"
        sql "DROP CATALOG IF EXISTS rest_sts_writer"
    }
}
