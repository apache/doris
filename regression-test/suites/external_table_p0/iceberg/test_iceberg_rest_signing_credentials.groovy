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

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpHandler
import com.sun.net.httpserver.HttpServer
import groovy.json.JsonOutput

import java.net.InetSocketAddress
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

suite("test_iceberg_rest_signing_credentials", "p0,external") {
    def executor = Executors.newFixedThreadPool(2)
    HttpServer server = HttpServer.create(new InetSocketAddress('0.0.0.0', 0), 0)
    server.setExecutor(executor)
    String host = context.config.otherConfigs.get('httpTvfHost')
            ?: context.config.otherConfigs.get('externalEnvIp') ?: '127.0.0.1'
    String endpoint = "http://${host}:${server.address.port}"
    server.createContext('/', { HttpExchange exchange ->
        try {
            exchange.requestBody.bytes
            String signature = exchange.requestHeaders.getFirst('Authorization') ?: ''
            String token = exchange.requestHeaders.getFirst('X-Amz-Security-Token')
            boolean authorized = signature.contains('Credential=rest-test-ak/') && token == 'rest-test-token'
            def response = exchange.requestURI.path.endsWith('/config')
                    ? [defaults: [:], overrides: [:]] : [namespaces: [['fixture_db']]]
            byte[] body = JsonOutput.toJson(authorized ? response :
                    [error: [message: 'Unexpected REST signing identity', type: 'ForbiddenException', code: 403]])
                    .getBytes('UTF-8')
            exchange.responseHeaders.set('Content-Type', 'application/json')
            exchange.sendResponseHeaders(authorized ? 200 : 403, body.length)
            exchange.responseBody.write(body)
        } finally {
            exchange.close()
        }
    } as HttpHandler)
    server.start()
    try {
        sql 'DROP CATALOG IF EXISTS test_iceberg_rest_signing_credentials'
        sql """CREATE CATALOG test_iceberg_rest_signing_credentials PROPERTIES (
            'type' = 'iceberg', 'iceberg.catalog.type' = 'rest', 'uri' = '${endpoint}',
            'iceberg.rest.signing-name' = 'glue', 'iceberg.rest.signing-region' = 'us-west-2',
            'iceberg.rest.sigv4-enabled' = 'true',
            'iceberg.rest.access-key-id' = 'rest-test-ak',
            'iceberg.rest.secret-access-key' = 'rest-test-sk',
            'iceberg.rest.session-token' = 'rest-test-token',
            's3.access-key-id' = 'storage-test-ak', 's3.secret-access-key' = 'storage-test-sk',
            's3.session-token' = 'storage-test-token', 's3.region' = 'us-west-2',
            'fs.s3.support' = 'true', 's3.endpoint' = '${endpoint}', 'use_path_style' = 'true',
            'warehouse' = 's3://fixture-bucket/warehouse')"""
        order_qt_before 'SHOW DATABASES FROM test_iceberg_rest_signing_credentials'
        test {
            sql """ALTER CATALOG test_iceberg_rest_signing_credentials SET PROPERTIES (
                's3.secret-access-key' = '')"""
            exception 's3.access_key and s3.secret_key must be set together'
        }
        // Force a rebuild after the rejected update; the previous identity and storage pair must remain usable.
        sql 'REFRESH CATALOG test_iceberg_rest_signing_credentials'
        order_qt_after 'SHOW DATABASES FROM test_iceberg_rest_signing_credentials'
    } finally {
        server.stop(0)
        executor.shutdownNow()
        executor.awaitTermination(5, TimeUnit.SECONDS)
    }
}
