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

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.exception.CdcClientException;
import org.apache.doris.job.cdc.request.AlterTableRequest;
import org.apache.doris.job.cdc.request.WriteRecordRequest;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Static utility class for executing DDL schema changes on the Doris FE via HTTP. */
public class SchemaChangeManager {

    private static final Logger LOG = LoggerFactory.getLogger(SchemaChangeManager.class);
    private static final String SCHEMA_CHANGE_API = "%s/api/streaming/schema_change";
    private static final String TABLE_SCHEMA_API = "%s/api/streaming/schema/%s/%s";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final String COLUMN_EXISTS_MSG = "Can not add column which already exists";
    private static final String COLUMN_NOT_EXISTS_MSG = "Column does not exists";

    private SchemaChangeManager() {}

    /**
     * Execute a list of schema operations on FE. Each statement is sent independently.
     *
     * <p>Idempotent errors (ADD COLUMN when column already exists, DROP COLUMN when column does not
     * exist) are logged as warnings and silently skipped, so retries on a different BE after a
     * failed commitOffset do not cause infinite failures.
     *
     * @param feAddr Doris FE address (host:port)
     * @param db target database
     * @param token FE auth token
     * @param jobId streaming job ID used by FE to resolve the creator identity
     * @param schemaChanges schema changes to execute
     */
    public static void executeChanges(
            String feAddr,
            String db,
            String token,
            String jobId,
            List<AlterTableRequest> schemaChanges)
            throws IOException {
        if (schemaChanges == null || schemaChanges.isEmpty()) {
            LOG.info("No DDL statements to execute");
            return;
        }
        for (int i = 0; i < schemaChanges.size(); i++) {
            AlterTableRequest operation = schemaChanges.get(i);
            LOG.info("Executing DDL on FE {}: {}", feAddr, operation);
            try {
                execute(feAddr, db, token, jobId, operation);
            } catch (Exception failure) {
                String message =
                        "Failed to execute schema change. Operation: "
                                + operation
                                + ". Reason: "
                                + ExceptionUtils.getRootCauseMessage(failure);
                if (i + 1 < schemaChanges.size()) {
                    List<String> remainingOperations =
                            schemaChanges.subList(i + 1, schemaChanges.size()).stream()
                                    .map(Object::toString)
                                    .toList();
                    message += ". Remaining operations: " + remainingOperations;
                }
                IOException error = new IOException(message);
                // FE receives the root message; keep the operation context and retain the original
                // stack.
                error.addSuppressed(failure);
                throw error;
            }
        }
    }

    /**
     * Execute a single schema operation via the FE streaming schema change API.
     *
     * <p>Known idempotent errors are swallowed directly. For other failures, the current Doris
     * schema is checked before the failure is propagated.
     */
    public static void execute(
            String feAddr, String db, String token, String jobId, AlterTableRequest operation)
            throws IOException {
        HttpPost post = buildHttpPost(feAddr, token, jobId, operation);
        boolean rejectedRequest = false;
        try {
            String responseBody = handleResponse(post);
            LOG.info("Executed DDL {} with response: {}", operation, responseBody);
            JsonNode root = OBJECT_MAPPER.readTree(responseBody);
            JsonNode code = root == null ? null : root.path("code");
            if (code == null || !code.isIntegralNumber()) {
                throw new IOException("Invalid schema-change response: " + responseBody);
            }
            rejectedRequest = code.asInt() == 403 || code.asInt() == 401;
            if (rejectedRequest) {
                throw new IOException("Rejected schema-change response: " + responseBody);
            }
            parseResponse(operation, root);
        } catch (Exception failure) {
            // A lost or unreadable response may follow a successful DDL; rejection cannot.
            if (!rejectedRequest) {
                try {
                    if (isAlreadyApplied(feAddr, db, token, jobId, operation)) {
                        LOG.warn(
                                "[DDL-IDEMPOTENT] Doris schema already reflects {} {}. Operation: {}",
                                operation.getOperation(),
                                columnName(operation),
                                operation);
                        return;
                    }
                } catch (Exception schemaFailure) {
                    failure.addSuppressed(schemaFailure);
                }
            }
            throw failure instanceof IOException ? (IOException) failure : new IOException(failure);
        }
    }

    /**
     * Check whether the target can accept an unsupported source schema change. Extra target columns
     * are allowed for historical replay. Types and keys are deliberately not compared, since a
     * manually maintained target may use different types and keys.
     */
    public static void validateTargetSchemas(
            String feAddr,
            String db,
            String token,
            String jobId,
            Map<TableId, TableChanges.TableChange> updatedSchemas,
            Map<String, String> sourceConfig)
            throws IOException {
        Map<String, String> targetTableMappings =
                ConfigUtil.parseAllTargetTableMappings(sourceConfig);
        Map<String, Set<String>> excludedColumns = ConfigUtil.parseAllExcludeColumns(sourceConfig);
        List<String> differences = new ArrayList<>();
        for (Map.Entry<TableId, TableChanges.TableChange> entry : updatedSchemas.entrySet()) {
            TableId tableId = entry.getKey();
            Table sourceTable = entry.getValue().getTable();
            String targetTable = targetTableMappings.getOrDefault(tableId.table(), tableId.table());
            Set<String> targetColumns =
                    fetchTargetColumnNames(feAddr, db, token, jobId, targetTable);
            Set<String> excluded =
                    excludedColumns.getOrDefault(tableId.table(), Collections.emptySet());
            List<String> missingColumns = new ArrayList<>();
            for (Column column : sourceTable.columns()) {
                if (!excluded.contains(column.name()) && !targetColumns.contains(column.name())) {
                    missingColumns.add(column.name());
                }
            }
            if (!missingColumns.isEmpty()) {
                differences.add(db + "." + targetTable + ": missing columns " + missingColumns);
            }
        }
        if (!differences.isEmpty()) {
            throw new IOException(String.join("; ", differences));
        }
    }

    private static String columnName(AlterTableRequest request) {
        return request.getOperation() == AlterTableRequest.Operation.ADD
                ? request.getColumn().getName()
                : request.getColumnName();
    }

    // ─── Internal helpers ─────────────────────────────────────────────────────

    private static HttpPost buildHttpPost(
            String feAddr, String token, String jobId, AlterTableRequest operation)
            throws IOException {
        String url =
                String.format(SCHEMA_CHANGE_API, Env.getCurrentEnv().getInternalHttpUrl(feAddr));
        String body = OBJECT_MAPPER.writeValueAsString(operation);

        HttpPost post = new HttpPost(url);
        post.setHeader("Content-Type", "application/json;charset=UTF-8");
        post.setHeader("token", token);
        post.setHeader("jobId", jobId);
        post.setEntity(new StringEntity(body, "UTF-8"));
        return post;
    }

    private static String handleResponse(HttpPost request) throws IOException {
        try (CloseableHttpClient client = HttpUtil.getHttpClient();
                CloseableHttpResponse response = client.execute(request)) {
            String responseBody =
                    response.getEntity() != null ? EntityUtils.toString(response.getEntity()) : "";
            LOG.debug("HTTP [{}]: {}", request.getURI(), responseBody);
            return responseBody;
        }
    }

    private static boolean isAlreadyApplied(
            String feAddr, String db, String token, String jobId, AlterTableRequest operation)
            throws IOException {
        boolean columnExists =
                fetchTargetColumnNames(feAddr, db, token, jobId, operation.getTableName())
                        .contains(columnName(operation));
        return operation.getOperation() == AlterTableRequest.Operation.ADD
                ? columnExists
                : !columnExists;
    }

    public static Set<String> fetchTargetKeys(WriteRecordRequest request, String table) {
        String db = request.getTargetDb();
        JsonNode schema;
        try {
            schema =
                    fetchTargetSchema(
                            request.getFrontendAddress(),
                            db,
                            request.getToken(),
                            request.getJobId(),
                            table);
        } catch (IOException e) {
            String message =
                    String.format(
                            "Failed to fetch target keys for %s.%s. Reason: %s",
                            db, table, ExceptionUtils.getRootCauseMessage(e));
            CdcClientException error = new CdcClientException(message);
            error.addSuppressed(e);
            throw error;
        }
        if (!schema.hasNonNull("keysType")) {
            LOG.warn(
                    "Missing key type for {}.{}, updates will only write the after image",
                    db,
                    table);
            return Set.of();
        }
        if (!"UNIQUE_KEYS".equals(schema.path("keysType").asText())) {
            return Set.of();
        }
        Set<String> keys = new HashSet<>();
        for (JsonNode column : schema.path("properties")) {
            if ("Yes".equals(column.path("is_key").asText())) {
                keys.add(column.path("name").asText());
            }
        }
        if (keys.isEmpty()) {
            LOG.warn(
                    "Missing key columns for {}.{}, updates will only write the after image",
                    db,
                    table);
        }
        return keys;
    }

    private static JsonNode fetchTargetSchema(
            String feAddr, String db, String token, String jobId, String tableName)
            throws IOException {
        String url =
                String.format(
                        TABLE_SCHEMA_API,
                        Env.getCurrentEnv().getInternalHttpUrl(feAddr),
                        db,
                        tableName);
        HttpGet request = new HttpGet(url);
        request.setHeader("token", token);
        request.setHeader("jobId", jobId);

        String responseBody;
        try (CloseableHttpClient client = HttpUtil.getHttpClient();
                CloseableHttpResponse response = client.execute(request)) {
            responseBody =
                    response.getEntity() != null ? EntityUtils.toString(response.getEntity()) : "";
        }

        JsonNode root = OBJECT_MAPPER.readTree(responseBody);
        JsonNode data = root.path("data");
        JsonNode properties = data.path("properties");
        if (root.path("code").asInt(-1) != 0
                || data.path("status").asInt(-1) != 200
                || !properties.isArray()) {
            throw new IOException("Failed to query Doris table schema: " + responseBody);
        }
        return data;
    }

    private static Set<String> fetchTargetColumnNames(
            String feAddr, String db, String token, String jobId, String tableName)
            throws IOException {
        JsonNode properties =
                fetchTargetSchema(feAddr, db, token, jobId, tableName).path("properties");
        Set<String> columnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (JsonNode property : properties) {
            columnNames.add(property.path("name").asText());
        }
        return columnNames;
    }

    /**
     * Parse the FE response. Idempotent errors are logged as warnings and skipped; all other errors
     * throw.
     *
     * <p>Idempotent conditions (can occur when a previous commitOffset failed and a fresh BE
     * re-detects and re-executes the same DDL):
     *
     * <ul>
     *   <li>ADD COLUMN — "Can not add column which already exists": column was already added.
     *   <li>DROP COLUMN — "Column does not exists": column was already dropped.
     * </ul>
     */
    private static void parseResponse(AlterTableRequest operation, JsonNode root)
            throws IOException {
        if (root.path("code").asInt() == 0) {
            return;
        }

        String msg = root.path("msg").asText("");
        String data = root.path("data").asText("");

        if (operation.getOperation() == AlterTableRequest.Operation.ADD
                && (msg.contains(COLUMN_EXISTS_MSG) || data.contains(COLUMN_EXISTS_MSG))) {
            LOG.warn(
                    "[DDL-IDEMPOTENT] Skipped ADD COLUMN (column already exists). Operation: {}",
                    operation);
            return;
        }
        if (operation.getOperation() == AlterTableRequest.Operation.DROP
                && (msg.contains(COLUMN_NOT_EXISTS_MSG) || data.contains(COLUMN_NOT_EXISTS_MSG))) {
            LOG.warn(
                    "[DDL-IDEMPOTENT] Skipped DROP COLUMN (column already absent). Operation: {}",
                    operation);
            return;
        }

        LOG.warn("DDL execution failed. Operation: {}. Response: {}", operation, root);
        String reason = data.isEmpty() ? "Failed to execute schema change: " + root : data;
        String sql = root.path("sql").asText("");
        throw new IOException(sql.isEmpty() ? reason : "SQL: " + sql + ". Reason: " + reason);
    }
}
