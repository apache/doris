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

package org.apache.doris.cdcclient.utils;

import org.apache.doris.job.cdc.request.AlterTableRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.doris.cdcclient.exception.CdcClientException;
import org.apache.doris.job.cdc.request.WriteRecordRequest;

import org.apache.commons.lang3.exception.ExceptionUtils;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;

class SchemaChangeManagerTest {
    private HttpServer server;
    private String feAddr;
    private final AtomicInteger schemaRequests = new AtomicInteger();

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        feAddr = "127.0.0.1:" + server.getAddress().getPort();
        server.start();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void malformedResponseChecksWhetherChangeWasApplied() throws Exception {
        server.createContext("/api/streaming/schema_change", exchange -> respond(exchange, "not-json"));
        respondToSchemaWithColumns("id", "new_col");
        var request = AlterTableRequest.addColumn("target_table",
                new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));
        SchemaChangeManager.execute(feAddr, "target_db", "token", "123", request);
        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void rejectedRequestIsNotSwallowedWhenColumnAlreadyExists() {
        server.createContext("/api/streaming/schema_change", exchange -> respond(exchange,
                "{\"code\":403,\"data\":\"Invalid CDC type\"}"));
        respondToSchemaWithColumns("id", "new_col");
        var request = AlterTableRequest.addColumn("target_table",
                new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));
        assertThatThrownBy(() -> SchemaChangeManager.execute(feAddr, "target_db", "token", "123", request))
                .isInstanceOf(IOException.class).hasMessageContaining("Invalid CDC type");
        assertThat(schemaRequests).hasValue(0);
    }

    @Test
    void missingOrInvalidStatusChecksWhetherChangeWasApplied() throws Exception {
        var response = new java.util.concurrent.atomic.AtomicReference<String>();
        server.createContext("/api/streaming/schema_change", exchange -> respond(exchange, response.get()));
        respondToSchemaWithColumns("id");
        var request = AlterTableRequest.dropColumn("target_table", "old_col");
        for (String body : List.of("", "null", "[]", "{}", "{\"code\":\"0\"}", "{\"code\":null}")) {
            response.set(body);
            SchemaChangeManager.execute(feAddr, "target_db", "token", "123", request);
        }
        assertThat(schemaRequests).hasValue(6);
    }

    @Test
    void malformedResponseStillFailsWhenChangeWasNotApplied() {
        server.createContext("/api/streaming/schema_change", exchange -> respond(exchange, "not-json"));
        respondToSchemaWithColumns("id", "old_col");
        var request = AlterTableRequest.dropColumn("target_table", "old_col");
        assertThatThrownBy(() -> SchemaChangeManager.execute(feAddr, "target_db", "token", "123", request))
                .isInstanceOf(IOException.class).hasMessageContaining("Unrecognized token");
        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void unauthorizedRequestDoesNotCheckSchema() {
        server.createContext("/api/streaming/schema_change", exchange -> respond(exchange,
                "{\"code\":401,\"msg\":\"Unauthorized\"}"));
        respondToSchemaWithColumns("id");
        var request = AlterTableRequest.dropColumn("target_table", "old_col");
        assertThatThrownBy(() -> SchemaChangeManager.execute(feAddr, "target_db", "token", "123", request))
                .isInstanceOf(IOException.class).hasMessageContaining("Unauthorized");
        assertThat(schemaRequests).hasValue(0);
    }

    @Test
    void lostResponseChecksWhetherChangeWasApplied() throws Exception {
        server.createContext("/api/streaming/schema_change", exchange -> exchange.close());
        respondToSchemaWithColumns("id", "new_col");
        var request = AlterTableRequest.addColumn("target_table",
                new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));
        SchemaChangeManager.execute(feAddr, "target_db", "token", "123", request);
        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void sendsStructuredColumnWithJobHeaders() throws Exception {
        java.util.concurrent.atomic.AtomicReference<com.fasterxml.jackson.databind.JsonNode> received =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> job = new java.util.concurrent.atomic.AtomicReference<>();
        server.createContext("/api/streaming/schema_change", exchange -> {
            received.set(new com.fasterxml.jackson.databind.ObjectMapper().readTree(exchange.getRequestBody()));
            job.set(exchange.getRequestHeaders().getFirst("jobId"));
            respond(exchange, "{\"code\":0}");
        });
        SchemaChangeManager.execute(feAddr, "target_db", "token", "123",
                AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null)));
        assertThat(received.get().path("operation").asText()).isEqualTo("ADD");
        assertThat(received.get().path("column").path("name").asText()).isEqualTo("new_col");
        assertThat(received.get().path("column").path("dorisType").asText()).isEqualTo("INT");
        assertThat(received.get().has("stmt")).isFalse();
        assertThat(job.get()).isEqualTo("123");
    }

    @Test
    void addColumnTreatsUnknownErrorAsIdempotentWhenColumnExists() throws Exception {
        respondToDdlWithUnknownError();
        respondToSchemaWithColumns("id", "NEW_COL");

        SchemaChangeManager.execute(
                feAddr,
                "target_db",
                "token",
                "123",
                AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null)));

        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void dropColumnTreatsUnknownErrorAsIdempotentWhenColumnIsAbsent() throws Exception {
        respondToDdlWithUnknownError();
        respondToSchemaWithColumns("id");

        SchemaChangeManager.execute(
                feAddr,
                "target_db",
                "token",
                "123",
                AlterTableRequest.dropColumn("target_table", "old_col"));

        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void addColumnKeepsFailureWhenColumnIsAbsent() throws Exception {
        respondToDdlWithUnknownError();
        respondToSchemaWithColumns("id");
        AlterTableRequest operation =
                AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.execute(
                                        feAddr, "target_db", "token", "123", operation))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to execute schema change");
    }

    @Test
    void dropColumnKeepsFailureWhenColumnStillExists() throws Exception {
        respondToDdlWithUnknownError();
        respondToSchemaWithColumns("id", "OLD_COL");
        AlterTableRequest operation =
                AlterTableRequest.dropColumn("target_table", "old_col");

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.execute(
                                        feAddr, "target_db", "token", "123", operation))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to execute schema change");
    }

    @Test
    void schemaQueryFailureKeepsOriginalDdlFailure() throws Exception {
        respondToDdlWithUnknownError();
        server.createContext(
                "/api/streaming/schema/target_db/target_table",
                exchange -> respond(exchange, "{\"code\":1,\"msg\":\"schema unavailable\"}"));
        AlterTableRequest operation =
                AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.execute(
                                        feAddr, "target_db", "token", "123", operation))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Column operation cannot be applied")
                .satisfies(error -> assertThat(error.getSuppressed()).hasSize(1));
    }

    @Test
    void successfulDdlDoesNotQuerySchema() throws Exception {
        server.createContext(
                "/api/streaming/schema_change",
                exchange -> respond(exchange, "{\"code\":0,\"msg\":\"success\"}"));

        SchemaChangeManager.execute(
                feAddr,
                "target_db",
                "token",
                "123",
                AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null)));

        assertThat(schemaRequests).hasValue(0);
    }

    @Test
    void ddlFailureRetainsSqlAndConcreteReasonForJob() {
        server.createContext(
                "/api/streaming/schema_change",
                exchange ->
                        respond(
                                exchange,
                                "{\"code\":1,\"msg\":\"Error\","
                                        + "\"data\":\"ALTER TABLE command denied\","
                                        + "\"sql\":\"ALTER TABLE target_table ADD COLUMN new_col INT\"}"));
        respondToSchemaWithColumns("id");
        AlterTableRequest operation =
                AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.executeChanges(
                                        feAddr, "target_db", "token", "123", List.of(operation)))
                .isInstanceOf(IOException.class)
                .satisfies(
                        error -> {
                            // This is the message that PipelineCoordinator reports to FE.
                            assertThat(ExceptionUtils.getRootCauseMessage(error))
                                    .contains(operation.toString(), "ALTER TABLE command denied",
                                            "SQL: ALTER TABLE target_table ADD COLUMN new_col INT")
                                    .doesNotContain("\"code\"", "Remaining SQLs");
                            assertThat(error.getSuppressed()).hasSize(1);
                        });
        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void diagnosticSqlCannotMakeFailureIdempotent() {
        server.createContext("/api/streaming/schema_change", exchange -> respond(exchange,
                "{\"code\":1,\"msg\":\"Error\",\"data\":\"ALTER denied\","
                        + "\"sql\":\"ALTER TABLE target_table ADD COLUMN new_col INT "
                        + "COMMENT 'Can not add column which already exists'\"}"));
        respondToSchemaWithColumns("id");
        var operation = AlterTableRequest.addColumn("target_table",
                new org.apache.doris.job.cdc.CdcColumn("new_col", "INT", "INT", true, null));
        assertThatThrownBy(() -> SchemaChangeManager.executeChanges(
                feAddr, "target_db", "token", "123", List.of(operation)))
                .isInstanceOf(IOException.class).hasMessageContaining("ALTER denied")
                .hasMessageContaining("SQL: ALTER TABLE");
        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void ddlFailureReportsRemainingSqlsWithoutExecutingThem() {
        AtomicInteger ddlRequests = new AtomicInteger();
        server.createContext(
                "/api/streaming/schema_change",
                exchange ->
                        respond(
                                exchange,
                                ddlRequests.incrementAndGet() == 1
                                        ? "{\"code\":0,\"msg\":\"success\"}"
                                        : "{\"code\":1,\"msg\":\"Column operation cannot be applied\"}"));
        respondToSchemaWithColumns("id", "first_col");
        String firstSql = "ALTER TABLE `target_db`.`target_table` ADD COLUMN `first_col` INT";
        String failedSql = "ALTER TABLE `target_db`.`target_table` ADD COLUMN `second_col` INT";
        String remainingSql = "ALTER TABLE `target_db`.`target_table` ADD COLUMN `third_col` INT";
        List<AlterTableRequest> changes =
                List.of(
                        AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("first_col", "INT", "INT", true, null)),
                        AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("second_col", "INT", "INT", true, null)),
                        AlterTableRequest.addColumn("target_table", new org.apache.doris.job.cdc.CdcColumn("third_col", "INT", "INT", true, null)));

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.executeChanges(
                                        feAddr, "target_db", "token", "123", changes))
                .isInstanceOf(IOException.class)
                .satisfies(
                        error ->
                                assertThat(ExceptionUtils.getRootCauseMessage(error))
                                        .contains(
                                                "Operation: " + changes.get(1),
                                                "Column operation cannot be applied",
                                                "Remaining operations: [" + changes.get(2) + "]")
                                        .doesNotContain("first_col"));
        assertThat(ddlRequests).hasValue(2);
        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void targetKeyLookupDistinguishesMissingMetadataFromQueryFailure() throws Exception {
        respondToSchemaWithColumns("id");
        server.createContext("/api/streaming/schema/target_db/no_keys",
                exchange -> respond(exchange, "{\"code\":0,\"data\":{\"status\":200,"
                        + "\"keysType\":\"UNIQUE_KEYS\",\"properties\":[{\"name\":\"id\"}]}}"));
        server.createContext("/api/streaming/schema/target_db/dup",
                exchange -> respond(exchange, "{\"code\":0,\"data\":{\"status\":200,"
                        + "\"keysType\":\"DUP_KEYS\",\"properties\":[{\"name\":\"id\",\"is_key\":\"Yes\"}]}}"));
        server.createContext("/api/streaming/schema/target_db/failed",
                exchange -> respond(exchange, "{\"code\":1,\"msg\":\"schema unavailable\"}"));
        WriteRecordRequest request = new WriteRecordRequest();
        request.setFrontendAddress(feAddr);
        request.setTargetDb("target_db");
        request.setToken("token");
        request.setJobId("123");

        assertThat(SchemaChangeManager.fetchTargetKeys(request, "target_table")).isEmpty();
        assertThat(SchemaChangeManager.fetchTargetKeys(request, "no_keys")).isEmpty();
        assertThat(SchemaChangeManager.fetchTargetKeys(request, "dup")).isEmpty();
        assertThatThrownBy(() -> SchemaChangeManager.fetchTargetKeys(request, "failed"))
                .isInstanceOf(CdcClientException.class)
                .satisfies(error -> assertThat(ExceptionUtils.getRootCauseMessage(error))
                        .contains("target_db.failed", "schema unavailable"));
    }

    @Test
    void validateTargetSchemasRejectsMissingSourceColumns() {
        respondToSchemaWithColumns("id");

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.validateTargetSchemas(
                                        feAddr, "target_db", "token", "123",
                                        sourceSchemas("target_table"), Map.of()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("target_db.target_table: missing columns [secret]");
    }

    @Test
    void validateTargetSchemasAllowsDifferentTypesKeysAndExtraColumns() throws Exception {
        server.createContext(
                "/api/streaming/schema/target_db/target_table",
                exchange -> {
                    schemaRequests.incrementAndGet();
                    respond(exchange, "{\"code\":0,\"data\":{\"status\":200,\"properties\":["
                            + "{\"name\":\"ID\",\"type\":\"STRING\",\"is_key\":\"No\"},"
                            + "{\"name\":\"extra\",\"type\":\"INT\",\"is_key\":\"Yes\"}]}}");
                });

        SchemaChangeManager.validateTargetSchemas(
                feAddr, "target_db", "token", "123", sourceSchemas("source_table"),
                Map.of("table.source_table.target_table", "target_table",
                        "table.source_table.exclude_columns", "secret"));

        assertThat(schemaRequests).hasValue(1);
    }

    @Test
    void validateTargetSchemasPropagatesQueryFailure() {
        server.createContext(
                "/api/streaming/schema/target_db/target_table",
                exchange -> respond(exchange, "{\"code\":1,\"msg\":\"schema unavailable\"}"));

        assertThatThrownBy(
                        () ->
                                SchemaChangeManager.validateTargetSchemas(
                                        feAddr, "target_db", "token", "123",
                                        sourceSchemas("target_table"), Map.of()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to query Doris table schema")
                .hasMessageContaining("schema unavailable");
    }

    private static Map<TableId, TableChanges.TableChange> sourceSchemas(String tableName) {
        TableId tableId = new TableId("source_db", null, tableName);
        Table table = Table.editor().tableId(tableId)
                .addColumns(
                        Column.editor().name("id").type("INT").jdbcType(Types.INTEGER).create(),
                        Column.editor().name("secret").type("INT").jdbcType(Types.INTEGER).create())
                .setPrimaryKeyNames("id")
                .create();
        return Map.of(tableId, new TableChanges.TableChange(TableChanges.TableChangeType.ALTER, table));
    }

    private void respondToDdlWithUnknownError() {
        server.createContext(
                "/api/streaming/schema_change",
                exchange ->
                        respond(
                                exchange,
                                "{\"code\":1,\"msg\":\"Column operation cannot be applied\"}"));
    }

    private void respondToSchemaWithColumns(String... columns) {
        server.createContext(
                "/api/streaming/schema/target_db/target_table",
                exchange -> {
                    schemaRequests.incrementAndGet();
                    StringBuilder properties = new StringBuilder();
                    for (String column : columns) {
                        if (properties.length() > 0) {
                            properties.append(',');
                        }
                        properties.append("{\"name\":\"").append(column).append("\"}");
                    }
                    respond(
                            exchange,
                            "{\"code\":0,\"data\":{\"status\":200,\"properties\":["
                                    + properties
                                    + "]}}");
                });
    }

    private static void respond(HttpExchange exchange, String body) throws IOException {
        assertThat(exchange.getRequestHeaders().getFirst("token")).isEqualTo("token");
        assertThat(exchange.getRequestHeaders().getFirst("jobId")).isEqualTo("123");
        assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isNull();
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
