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
import groovy.json.JsonSlurper
import org.apache.doris.regression.suite.Suite
import org.apache.doris.regression.util.JdbcUtils

import java.net.InetSocketAddress
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

// Explicitly loaded by DELETE suites. No global Suite methods or shared catalog state.
class DeltaDeleteSupport {
    final Suite suite
    final Map cfg
    final String warehouse

    DeltaDeleteSupport(Suite suite) {
        this.suite = suite
        cfg = suite.context.config.otherConfigs
        warehouse = cfg.get("deltalakeWarehouse") ?: "s3a://delta/warehouse"
    }

    private String storage(String root) {
        if (!root.startsWith("s3")) {
            return ""
        }
        return """, 's3.endpoint'='http://${cfg.get('externalEnvIp')}:${cfg.get('deltalakeMinioPort')}',
                's3.region'='us-east-1','s3.access_key'='admin','s3.secret_key'='password','use_path_style'='true'"""
    }

    void filesystem(String catalog, String db, String root = warehouse) {
        suite.sql "drop catalog if exists ${catalog}"
        suite.sql """create catalog ${catalog} properties ('type'='deltalake', 'warehouse'='${root}'${storage(root)})"""
        suite.sql "create database if not exists ${catalog}.${db}"
        suite.sql "use ${catalog}.${db}"
    }

    void withSpark(String db, Closure verify) {
        String host = cfg.get("externalEnvIp")
        Class.forName("org.apache.hive.jdbc.HiveDriver")
        DriverManager.getConnection("jdbc:hive2://${host}:${cfg.get('deltalakeSparkPort')}/default",
                "hadoop", "hadoop").withCloseable { spark ->
            def reference = { String statement -> JdbcUtils.executeToList(spark, statement)[0] }
            def actions = { String table, long version ->
                String file = "${warehouse}/${db}/${table}/_delta_log/" + String.format("%020d.json", version)
                def json = new JsonSlurper()
                reference("select value from text.`${file}`").collect { json.parseText(it[0]) }
            }
            verify(reference, actions)
        }
    }

    // Register existing Delta roots through a read-only, signed Glue endpoint. The callback can
    // pause GetTable at a physical write boundary without introducing a production test hook.
    void withGlue(String catalog, String db, String root, List<String> names, Closure verify) {
        String account = "123456789012"
        String access = "DELTA_DELETE_TEST"
        String token = UUID.randomUUID().toString()
        def tables = names.collectEntries { name ->
            [(name): [Name: name, DatabaseName: db, VersionId: "1", Parameters: [table_type: "DELTA"],
                      StorageDescriptor: [Location: "${root}/${db}/${name}"]]]
        }
        def callback = new AtomicReference<Closure>()
        def mutations = new AtomicInteger()
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/", { HttpExchange exchange ->
            try {
                String target = exchange.requestHeaders.getFirst("X-Amz-Target")
                String auth = exchange.requestHeaders.getFirst("Authorization")
                def request = new JsonSlurper().parse(exchange.requestBody)
                def response = [:]
                String error
                if (!auth?.contains("Credential=${access}/") || !auth.contains("/us-east-1/glue/aws4_request")
                        || exchange.requestHeaders.getFirst("X-Amz-Security-Token") != token
                        || request.CatalogId != account) {
                    error = "AccessDeniedException"
                } else {
                    switch (target) {
                        case "AWSGlue.GetDatabases":
                            response.DatabaseList = [[Name: db]]
                            break
                        case "AWSGlue.GetDatabase":
                            response.Database = [Name: db]
                            break
                        case "AWSGlue.GetTables":
                            response.TableList = tables.values().toList()
                            break
                        case "AWSGlue.GetTable":
                            if (!tables.containsKey(request.Name) || request.DatabaseName != db) {
                                error = "EntityNotFoundException"
                                break
                            }
                            response.Table = new LinkedHashMap(tables[request.Name])
                            callback.get()?.call(response.Table)
                            break
                        default:
                            mutations.incrementAndGet()
                            error = "AccessDeniedException"
                    }
                }
                if (error) {
                    exchange.responseHeaders.set("X-Amzn-Errortype", error)
                    response = [__type: error, Message: "Unexpected Glue operation"]
                }
                byte[] bytes = JsonOutput.toJson(response).getBytes("UTF-8")
                exchange.responseHeaders.set("Content-Type", "application/x-amz-json-1.1")
                exchange.sendResponseHeaders(error ? 400 : 200, bytes.length)
                exchange.responseBody.write(bytes)
            } finally {
                exchange.close()
            }
        } as HttpHandler)
        server.start()
        try {
            suite.sql "drop catalog if exists ${catalog}"
            suite.context.getConnection().createStatement().withCloseable { stmt ->
                stmt.execute("""create catalog ${catalog} properties ('type'='deltalake',
                        'deltalake.catalog.type'='glue', 'glue.region'='us-east-1', 'glue.catalog_id'='${account}',
                        'glue.endpoint'='http://127.0.0.1:${server.address.port}', 'glue.access_key'='${access}',
                        'glue.secret_key'='${UUID.randomUUID()}', 'glue.session_token'='${token}'${storage(root)})""")
            }
            verify(callback)
            suite.assertEquals(0, mutations.get(), "DELETE must not change the Glue registration")
        } finally {
            server.stop(0)
        }
    }
}

return DeltaDeleteSupport
