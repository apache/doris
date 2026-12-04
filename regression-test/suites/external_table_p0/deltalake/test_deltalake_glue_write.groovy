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
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client

import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

suite("test_deltalake_glue_write", "p0,external,deltalake") {
    def options = context.config.otherConfigs
    String warehouse = options.get("deltalakeGlueWriteWarehouse")
    if (!"true".equalsIgnoreCase(options.get("enableDeltaLakeTest")) || !warehouse) {
        return
    }
    URI warehouseUri = URI.create(warehouse)
    boolean local = warehouseUri.scheme == "file"
    assertTrue(local || ["s3", "s3a"].contains(warehouseUri.scheme), "Expected a local or MinIO test warehouse")
    String endpoint = local ? "" :
            "http://${options.get('externalEnvIp')}:${options.get('deltalakeMinioPort')}"
    String storage = local ? "" : """, 's3.endpoint'='${endpoint}', 's3.region'='us-east-1',
        's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true'"""
    String database
    String external
    String failedDatabase
    if (local) {
        Path root = Files.createTempDirectory(Files.createDirectories(Path.of(warehouseUri)), "glue-write-")
        database = Files.createDirectory(root.resolve("db")).toUri().toString()
        external = root.resolve("external").toUri().toString()
        failedDatabase = Files.createDirectory(root.resolve("failed-db")).toUri().toString()
    } else {
        String root = warehouse.replaceAll('/+$', '') + "/glue-write-" + UUID.randomUUID()
        database = root + "/db"
        external = root + "/external"
        failedDatabase = root + "/failed-db"
    }
    String account = "123456789012"
    String access = "GLUE_WRITE_FIXTURE_ACCESS"
    String secret = "GLUE_WRITE_FIXTURE_SECRET"
    String token = "GLUE_WRITE_FIXTURE_TOKEN"
    def databases = [:]
    def tables = [:]
    def updates = new AtomicInteger()
    def rejectedUpdates = new AtomicInteger()
    def rejectUpdate = new AtomicBoolean()

    HttpServer glue = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    glue.createContext("/", { HttpExchange exchange ->
        try {
            String op = exchange.requestHeaders.getFirst("X-Amz-Target")
            String auth = exchange.requestHeaders.getFirst("Authorization")
            def request = new JsonSlurper().parse(exchange.requestBody)
            String key = request.DatabaseName + "." + (request.Name ?: request.TableInput?.Name)
            def response = [:]
            String error = null
            if (!auth?.startsWith("AWS4-HMAC-SHA256 ") || !auth.contains("Credential=" + access + "/")
                    || !auth.contains("/us-east-1/glue/aws4_request")
                    || exchange.requestHeaders.getFirst("X-Amz-Security-Token") != token
                    || request.CatalogId != account) {
                error = "AccessDeniedException"
            } else {
                switch (op) {
                    case "AWSGlue.GetDatabases":
                        response.DatabaseList = databases.values().toList()
                        break
                    case "AWSGlue.GetDatabase":
                        response.Database = databases[request.Name]
                        if (response.Database == null) error = "EntityNotFoundException"
                        break
                    case "AWSGlue.CreateDatabase":
                        databases[request.DatabaseInput.Name] = request.DatabaseInput
                        break
                    case "AWSGlue.DeleteDatabase":
                        databases.remove(request.Name)
                        break
                    case "AWSGlue.GetTables":
                        response.TableList = tables.values().findAll { it.DatabaseName == request.DatabaseName }
                        break
                    case "AWSGlue.GetTable":
                        response.Table = tables[key]
                        if (response.Table == null) error = "EntityNotFoundException"
                        break
                    case "AWSGlue.CreateTable":
                        if (tables[key] != null) {
                            error = "AlreadyExistsException"
                        } else {
                            tables[key] = request.TableInput + [DatabaseName: request.DatabaseName, VersionId: "1"]
                        }
                        break
                    case "AWSGlue.UpdateTable":
                        if (rejectUpdate.get()) {
                            rejectedUpdates.incrementAndGet()
                            error = "AccessDeniedException"
                        } else if (tables[key]?.VersionId != request.VersionId) {
                            error = "ConcurrentModificationException"
                        } else {
                            tables[key] = request.TableInput + [DatabaseName: request.DatabaseName,
                                    VersionId: (request.VersionId.toInteger() + 1).toString()]
                            updates.incrementAndGet()
                        }
                        break
                    case "AWSGlue.DeleteTable":
                        if (tables.remove(key) == null) error = "EntityNotFoundException"
                        break
                    default:
                        error = "InvalidInputException"
                }
            }
            if (error != null) {
                exchange.responseHeaders.set("X-Amzn-Errortype", error)
                response = [__type: error, Message: "Glue fixture rejected request"]
            }
            byte[] bytes = JsonOutput.toJson(response).getBytes("UTF-8")
            exchange.responseHeaders.set("Content-Type", "application/x-amz-json-1.1")
            exchange.sendResponseHeaders(error == null ? 200 : 400, bytes.length)
            exchange.responseBody.write(bytes)
        } finally {
            exchange.close()
        }
    } as HttpHandler)
    S3Client s3 = local ? null : S3Client.builder().endpointOverride(URI.create(endpoint))
            .region(Region.US_EAST_1).forcePathStyle(true)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("admin", "password")))
            .build()
    def physicalFiles = { String location ->
        URI uri = URI.create(location)
        if (local) {
            Path path = Path.of(uri)
            if (!Files.exists(path)) {
                return []
            }
            return Files.walk(path).withCloseable { files ->
                files.filter { Files.isRegularFile(it) }.map { path.relativize(it).toString() }.sorted().toList()
            }
        }
        String prefix = uri.path.substring(1).replaceAll('/+$', '') + "/"
        return s3.listObjectsV2Paginator { request -> request.bucket(uri.host).prefix(prefix) }
                .contents().collect { it.key().substring(prefix.length()) }.sort()
    }
    glue.start()
    try {
        sql "drop catalog if exists delta_glue_write"
        // Execute with JDBC directly so the regression runner does not print fixture signing material.
        context.getConnection().createStatement().withCloseable { statement ->
            statement.execute("""create catalog delta_glue_write properties ('type'='deltalake',
                'deltalake.catalog.type'='glue', 'glue.region'='us-east-1', 'glue.catalog_id'='${account}',
                'glue.endpoint'='http://127.0.0.1:${glue.address.port}', 'glue.access_key'='${access}',
                'glue.secret_key'='${secret}', 'glue.session_token'='${token}'${storage})""")
        }
        sql "create database delta_glue_write.writes properties ('location'='${database}')"
        sql "create database delta_glue_write.writes_failed properties ('location'='${failedDatabase}')"
        sql "use delta_glue_write.writes"
        sql """create table events (id int not null, note string, p int)
               partition by list(p) () properties ('delta.columnMapping.mode'='name', 'fixture'='initial')"""
        assertTrue(sql("show create table events")[0][1].toString().contains("ENGINE=deltalake"))
        sql "insert into events values (1, 'one', 1), (2, 'two', 2)"
        sql "insert overwrite table events partition(p=1) values (3, 'static')"
        order_qt_static "select * from events"
        sql "set deltalake_partition_overwrite_mode = 'dynamic'"
        sql "insert overwrite table events values (4, 'dynamic', 2)"
        order_qt_dynamic "select * from events"
        sql "set deltalake_partition_overwrite_mode = 'static'"
        sql "insert overwrite table events values (5, 'whole', 3), (6, 'whole', 4)"
        order_qt_whole "select * from events"

        sql "alter table events add column extra int null"
        sql "alter table events rename column note label"
        sql "alter table events set ('fixture'='updated')"
        assertEquals(3, updates.get())
        assertEquals("updated", tables["writes.events"].Parameters.fixture)
        assertEquals(["id", "label", "extra"], tables["writes.events"].StorageDescriptor.Columns*.Name)
        assertEquals(["p"], tables["writes.events"].PartitionKeys*.Name)

        rejectUpdate.set(true)
        try {
            sql "alter table events add column visible_after_failure string null"
            assertEquals(1, rejectedUpdates.get())
            order_qt_committed "select id,label,p,extra,visible_after_failure from events"
        } finally {
            rejectUpdate.set(false)
        }
        sql "create table copied as select id,label from events"
        order_qt_ctas "select id,label from copied"
        test {
            sql """create table delta_glue_write.writes_failed.failed_copy as
                   select id, assert_true(id < 0, 'Glue CTAS failure') as checked from events"""
            exception "Glue CTAS failure"
        }
        sql "refresh catalog delta_glue_write"
        order_qt_failed_copy "show tables from delta_glue_write.writes_failed like 'failed_copy'"
        qt_failed_copy_rows "select count(*) from delta_glue_write.writes_failed.failed_copy"
        String failedRoot = failedDatabase.replaceAll('/+$', '') + "/failed_copy"
        assertTrue(physicalFiles(failedRoot).contains("_delta_log/00000000000000000000.json"))

        sql """create table external_rows (id int) properties ('location'='${external}')"""
        sql "insert into external_rows values (7), (8)"
        order_qt_external "select * from external_rows"
        def before = physicalFiles(external)
        assertTrue(before.any { it.endsWith(".parquet") })
        sql "drop table external_rows"
        assertEquals(before, physicalFiles(external))
        order_qt_unregistered "show tables like 'external_rows'"
        test {
            sql "drop database delta_glue_write.writes"
            exception "Glue database is not empty"
        }
        def databaseFiles = physicalFiles(database)
        assertTrue(databaseFiles.any { it.endsWith(".parquet") })
        sql "drop table copied"
        sql "drop table events"
        sql "drop database delta_glue_write.writes"
        assertEquals(databaseFiles, physicalFiles(database))
        order_qt_schema_removed "show databases from delta_glue_write like 'writes'"
    } finally {
        try {
            sql "drop catalog if exists delta_glue_write"
        } finally {
            glue.stop(0)
            s3?.close()
        }
    }
}
