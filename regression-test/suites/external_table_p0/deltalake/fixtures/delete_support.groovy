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
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client

import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

// Explicitly loaded by Delta row-level DML suites. No global Suite methods or shared catalog state.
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
        if (root.startsWith("hdfs:")) {
            return """, 'fs.defaultFS'='hdfs://${URI.create(root).authority}',
                    'hadoop.username'='${System.getProperty("user.name")}'"""
        }
        if (!root.startsWith("s3")) {
            return ""
        }
        return """, 's3.endpoint'='http://${cfg.get('externalEnvIp')}:${cfg.get('deltalakeMinioPort')}',
                's3.region'='us-east-1','s3.access_key'='admin','s3.secret_key'='password','use_path_style'='true'"""
    }

    void filesystem(String catalog, String db, String root = warehouse, boolean binaryCollation = false) {
        suite.sql "drop catalog if exists ${catalog}"
        String mode = binaryCollation ? ", 'deltalake.collation_mode'='utf8_binary'" : ""
        suite.sql """create catalog ${catalog} properties
                     ('type'='deltalake', 'warehouse'='${root}'${storage(root)}${mode})"""
        suite.sql "create database if not exists ${catalog}.${db}"
        suite.sql "use ${catalog}.${db}"
    }

    void withSpark(String db, Closure verify) {
        String host = cfg.get("externalEnvIp")
        // The local HDFS test warehouse is owned by the regression user on both writers.
        String user = warehouse.startsWith("hdfs:") ? System.getProperty("user.name") : "hadoop"
        Class.forName("org.apache.hive.jdbc.HiveDriver")
        DriverManager.getConnection("jdbc:hive2://${host}:${cfg.get('deltalakeSparkPort')}/default",
                user, "hadoop").withCloseable { spark ->
            def reference = { String statement -> JdbcUtils.executeToList(spark, statement)[0] }
            def actions = { String table, long version ->
                String file = "${warehouse}/${db}/${table}/_delta_log/" + String.format("%020d.json", version)
                def json = new JsonSlurper()
                reference("select value from text.`${file}`").collect { json.parseText(it[0]) }
            }
            verify(reference, actions)
        }
    }

    // A publication barrier needs the physical outputs, including files invisible in the snapshot.
    void withInventory(Closure verify) {
        String endpoint = "http://${cfg.get('externalEnvIp')}:${cfg.get('deltalakeMinioPort')}"
        S3Client s3 = warehouse.startsWith("s3") ? S3Client.builder().endpointOverride(URI.create(endpoint))
                .region(Region.US_EAST_1).forcePathStyle(true)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("admin", "password")))
                .build() : null
        def hdfs = warehouse.startsWith("hdfs:") ? org.apache.hadoop.fs.FileSystem.newInstance(
                URI.create(warehouse), new org.apache.hadoop.conf.Configuration()) : null
        def inventory = { String location, boolean closedOnly = false ->
            URI uri = URI.create(location)
            def paths
            if (s3) {
                String prefix = uri.path.substring(1) + "/"
                paths = s3.listObjectsV2Paginator { request -> request.bucket(uri.host).prefix(prefix) }
                        .contents().collect { it.key().substring(prefix.length()) }
            } else if (hdfs) {
                def files = hdfs.listFiles(new org.apache.hadoop.fs.Path(uri), true)
                paths = []
                while (files.hasNext()) {
                    def file = files.next()
                    // HDFS publishes an under-construction path before the writer has closed it.
                    if (!closedOnly || (file.len > 0 && hdfs.isFileClosed(file.path))) {
                        paths.add(file.path.toUri().path.substring(uri.path.length() + 1))
                    }
                }
            } else {
                Path root = Path.of(uri)
                paths = Files.walk(root).withCloseable { stream ->
                    stream.filter { Files.isRegularFile(it) && (!closedOnly || Files.size(it) > 0) }
                            .map { root.relativize(it).toString() }.toList()
                }
            }
            paths.findAll { !it.startsWith("_delta_log/") && (it.endsWith(".parquet") || it.endsWith(".bin")) }.toSet()
        }
        try {
            verify(inventory)
        } finally {
            s3?.close()
            hdfs?.close()
        }
    }

    // Register existing Delta roots through a read-only, signed Glue endpoint. The callback can
    // pause GetTable at a physical write boundary without introducing a production test hook.
    void withGlue(String catalog, String db, String root, List<String> names, Closure verify) {
        withGlueUpdates(catalog, db, root, names, null, verify)
    }

    // Only suites that verify catalog metadata updates (such as RESTORE) accept a conditional
    // UpdateTable. The other fixtures keep rejecting and counting unexpected Glue mutations.
    void withGlueUpdates(String catalog, String db, String root, List<String> names,
                         Closure onUpdate, Closure verify) {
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
                        case "AWSGlue.UpdateTable":
                            String table = request.TableInput.Name
                            if (onUpdate == null) {
                                mutations.incrementAndGet()
                                error = "AccessDeniedException"
                            } else if (request.DatabaseName != db || tables[table]?.VersionId != request.VersionId) {
                                error = "ConcurrentModificationException"
                            } else if (!onUpdate.call(request)) {
                                error = "AccessDeniedException"
                            } else {
                                tables[table] = request.TableInput + [DatabaseName: db,
                                        VersionId: (request.VersionId.toInteger() + 1).toString()]
                            }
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
            suite.assertEquals(0, mutations.get(), "Unexpected Glue registration mutation")
        } finally {
            server.stop(0)
        }
    }
}

return DeltaDeleteSupport
