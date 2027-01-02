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

package org.apache.doris.job.util;

import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.common.Config;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;
import org.apache.doris.job.cdc.response.GetTableSchemasResult;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.proto.InternalService;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Fetches source schemas through a BE and its CDC client; FE does not connect to the source. */
public final class CdcSchemaClient {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private CdcSchemaClient() {
    }

    public static List<CdcTableSchema> getTableSchemas(GetTableSchemasRequest request,
            String computeGroup) throws JobException {
        if (Config.isCloudMode()) {
            if (StringUtils.isBlank(computeGroup)) {
                throw new JobException("compute_group is required for source schema inspection");
            }
            try {
                ((CloudEnv) Env.getCurrentEnv()).checkCloudClusterPriv(computeGroup);
            } catch (Exception e) {
                throw new JobException("No access to compute_group: " + computeGroup, e);
            }
        }
        Backend backend = StreamingJobUtils.selectBackend(computeGroup);
        try {
            InternalService.PRequestCdcClientRequest rpc = InternalService.PRequestCdcClientRequest.newBuilder()
                    .setApi("/api/getTableSchemas").setParams(MAPPER.writeValueAsString(request)).build();
            var future = BackendServiceProxy.getInstance().requestCdcClient(
                    new TNetworkAddress(backend.getHost(), backend.getBrpcPort()), rpc,
                    Config.streaming_cdc_heavy_rpc_timeout_sec);
            if (future == null) {
                throw new JobException("Failed to start source schema RPC on backend " + backend.getId());
            }
            var result = future.get(Config.streaming_cdc_heavy_rpc_timeout_sec, TimeUnit.SECONDS);
            if (TStatusCode.findByValue(result.getStatus().getStatusCode()) != TStatusCode.OK) {
                throw new JobException("Source schema RPC failed on backend " + backend.getId()
                        + ": " + result.getStatus().getErrorMsgsList());
            }
            return parseResponse(result.getResponse(), request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new JobException("Source schema RPC interrupted", e);
        } catch (JobException e) {
            throw e;
        } catch (Exception e) {
            throw new JobException("Source schema RPC failed on backend " + backend.getId() + ": " + e, e);
        }
    }

    static List<CdcTableSchema> parseResponse(String response, GetTableSchemasRequest request) throws JobException {
        GetTableSchemasResult result;
        try {
            JsonNode envelope = MAPPER.readTree(response);
            // Validate the envelope before binding: an absent code must not become a success by default.
            if (envelope == null || !envelope.isObject() || !envelope.path("code").isInt()) {
                throw new JobException("Invalid getTableSchemas response; ensure FE and CDC client versions match");
            }
            if (envelope.get("code").asInt() != 0) {
                throw new JobException("Source schema inspection failed: " + envelope.path("data").asText("CDC error"));
            }
            result = MAPPER.treeToValue(envelope.get("data"), GetTableSchemasResult.class);
        } catch (JsonProcessingException e) {
            throw new JobException("Invalid getTableSchemas response; ensure FE and CDC client versions match", e);
        }
        if (result == null || result.getTables() == null || result.getTables().isEmpty()) {
            throw new JobException("Empty getTableSchemas response");
        }
        Set<String> tables = new HashSet<>();
        for (CdcTableSchema table : result.getTables()) {
            validateTableSchema(table, request);
            if (!tables.add(table.getTableName())) {
                throw new JobException("Duplicate source table in getTableSchemas response: " + table.getTableName());
            }
        }
        return result.getTables();
    }

    private static void validateTableSchema(CdcTableSchema table, GetTableSchemasRequest request) throws JobException {
        if (table == null || StringUtils.isEmpty(table.getTableName())) {
            throw new JobException("Missing source table name in getTableSchemas response");
        }
        // MySQL uses database/table; PG uses database/schema/table and may take its database from the URL.
        boolean postgres = "POSTGRES".equalsIgnoreCase(request.getDataSource());
        String schema = postgres ? request.getConfig().get(DataSourceConfigKeys.SCHEMA) : null;
        String database = request.getConfig().get(DataSourceConfigKeys.DATABASE);
        boolean databaseMatches = Objects.equals(database, table.getDatabaseName());
        if (!databaseMatches && database != null
                && "MYSQL".equalsIgnoreCase(request.getDataSource())) {
            // CDC validates the source case setting before returning a lowercase TVF database.
            databaseMatches = database.toLowerCase(Locale.ROOT).equals(table.getDatabaseName());
        }
        if (StringUtils.isBlank(table.getDatabaseName())
                || ((StringUtils.isNotEmpty(database) || !postgres) && !databaseMatches)
                || !Objects.equals(schema, table.getSchemaName())) {
            throw new JobException("Unexpected source database/schema in getTableSchemas response: "
                    + table.getDatabaseName() + "." + table.getSchemaName() + "." + table.getTableName());
        }
        // TVF permits tables without primary keys, but required collections must still be present.
        if (table.getColumns() == null || table.getColumns().isEmpty()
                || table.getPrimaryKeys() == null || table.getMappingErrors() == null) {
            throw new JobException("Incomplete table schema in getTableSchemas response: " + table.getTableName()
                    + "; ensure FE and CDC client versions match");
        }
        Set<String> columns = new HashSet<>();
        for (CdcColumn column : table.getColumns()) {
            if (column == null || StringUtils.isEmpty(column.getName())) {
                throw new JobException("Missing source column name in getTableSchemas response: "
                        + table.getTableName());
            }
            if (!columns.add(column.getName())) {
                throw new JobException("Duplicate source column in getTableSchemas response: "
                        + table.getTableName() + "." + column.getName());
            }
            // Mapping errors are deferred: excluded columns and precreated targets may not need a type.
            if (StringUtils.isBlank(column.getDorisType())) {
                if (StringUtils.isBlank(table.getMappingErrors().get(column.getName()))) {
                    throw new JobException("Missing source column type/error in getTableSchemas response: "
                            + table.getTableName() + "." + column.getName());
                }
                continue;
            }
            // Reject incompatible types even when later table creation or column filtering would skip them.
            try {
                StreamingJobUtils.parseCdcColumnType(column);
            } catch (IllegalArgumentException e) {
                throw new JobException("Invalid CDC column type for " + table.getTableName() + "." + column.getName()
                        + ": " + column.getDorisType() + "; ensure FE and CDC client versions match", e);
            }
        }
        if (!columns.containsAll(table.getPrimaryKeys()) || !columns.containsAll(table.getMappingErrors().keySet())) {
            throw new JobException("Unknown source columns in getTableSchemas response: " + table.getTableName());
        }
    }
}
