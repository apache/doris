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
import org.apache.doris.common.DdlException;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.proto.InternalService;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

class CdcSchemaClientTest {
    private final ObjectMapper mapper = new ObjectMapper();

    private GetTableSchemasRequest request() {
        GetTableSchemasRequest request = new GetTableSchemasRequest();
        request.setDataSource("MYSQL");
        request.setConfig(Map.of(DataSourceConfigKeys.DATABASE, "source_db"));
        return request;
    }

    private String response(CdcTableSchema table) throws Exception {
        return mapper.writeValueAsString(Map.of("code", 0, "data", Map.of("tables", List.of(table))));
    }

    @Test
    void rpcStartupFailuresBecomeJobExceptions() {
        Backend backend = new Backend(7L, "127.0.0.1", 9050);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        try (var config = Mockito.mockStatic(Config.class);
                var selection = Mockito.mockStatic(StreamingJobUtils.class);
                var service = Mockito.mockStatic(BackendServiceProxy.class)) {
            config.when(Config::isCloudMode).thenReturn(false);
            selection.when(() -> StreamingJobUtils.selectBackend(null)).thenReturn(backend);
            service.when(BackendServiceProxy::getInstance).thenReturn(proxy);

            // The proxy returns null when it cannot create an RPC future.
            JobException missingFuture = Assertions.assertThrows(JobException.class,
                    () -> CdcSchemaClient.getTableSchemas(request(), null));
            Assertions.assertEquals("Failed to start source schema RPC on backend 7", missingFuture.getMessage());

            IllegalStateException failure = new IllegalStateException("channel unavailable");
            Mockito.when(proxy.requestCdcClient(Mockito.any(TNetworkAddress.class),
                    Mockito.any(InternalService.PRequestCdcClientRequest.class), Mockito.anyInt()))
                    .thenThrow(failure);
            JobException unexpectedFailure = Assertions.assertThrows(JobException.class,
                    () -> CdcSchemaClient.getTableSchemas(request(), null));
            Assertions.assertTrue(unexpectedFailure.getMessage().contains("backend 7"));
            Assertions.assertSame(failure, unexpectedFailure.getCause());
        }
    }

    @Test
    void rpcResultsAndWaitFailuresPreserveTheirMeaning() throws Exception {
        Backend backend = new Backend(7L, "127.0.0.1", 9050);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        try (var config = Mockito.mockStatic(Config.class);
                var selection = Mockito.mockStatic(StreamingJobUtils.class);
                var service = Mockito.mockStatic(BackendServiceProxy.class)) {
            config.when(Config::isCloudMode).thenReturn(false);
            selection.when(() -> StreamingJobUtils.selectBackend(null)).thenReturn(backend);
            service.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            var result = InternalService.PRequestCdcClientResult.newBuilder();
            result.getStatusBuilder().setStatusCode(TStatusCode.OK.getValue());
            result.setResponse(response(StreamingJobUtilsTest.table()));
            Mockito.when(proxy.requestCdcClient(Mockito.any(TNetworkAddress.class),
                    Mockito.any(InternalService.PRequestCdcClientRequest.class), Mockito.anyInt()))
                    .thenReturn(CompletableFuture.completedFuture(result.build()));
            Assertions.assertEquals("source_table", CdcSchemaClient.getTableSchemas(request(), null)
                    .get(0).getTableName());
            Mockito.verify(proxy).requestCdcClient(Mockito.any(TNetworkAddress.class),
                    Mockito.argThat(r -> r.getApi().equals("/api/getTableSchemas")
                            && r.getParams().contains("source_db")),
                    Mockito.eq(Config.streaming_cdc_heavy_rpc_timeout_sec));

            result.getStatusBuilder().setStatusCode(TStatusCode.INTERNAL_ERROR.getValue())
                    .addErrorMsgs("CDC unavailable");
            Mockito.when(proxy.requestCdcClient(Mockito.any(TNetworkAddress.class),
                    Mockito.any(InternalService.PRequestCdcClientRequest.class), Mockito.anyInt()))
                    .thenReturn(CompletableFuture.completedFuture(result.build()));
            JobException statusFailure = Assertions.assertThrows(JobException.class,
                    () -> CdcSchemaClient.getTableSchemas(request(), null));
            Assertions.assertTrue(statusFailure.getMessage().contains("CDC unavailable"));

            Future<InternalService.PRequestCdcClientResult> future = Mockito.mock(Future.class);
            Mockito.when(proxy.requestCdcClient(Mockito.any(TNetworkAddress.class),
                    Mockito.any(InternalService.PRequestCdcClientRequest.class), Mockito.anyInt()))
                    .thenReturn(future);
            TimeoutException timeout = new TimeoutException("injected timeout");
            Mockito.when(future.get(Mockito.anyLong(), Mockito.eq(TimeUnit.SECONDS))).thenThrow(timeout);
            JobException timedOut = Assertions.assertThrows(JobException.class,
                    () -> CdcSchemaClient.getTableSchemas(request(), null));
            Assertions.assertSame(timeout, timedOut.getCause());
            Assertions.assertTrue(timedOut.getMessage().contains("backend 7"));
            InterruptedException interrupted = new InterruptedException("injected interrupt");
            Mockito.doThrow(interrupted).when(future).get(Mockito.anyLong(), Mockito.eq(TimeUnit.SECONDS));
            try {
                JobException failure = Assertions.assertThrows(JobException.class,
                        () -> CdcSchemaClient.getTableSchemas(request(), null));
                Assertions.assertSame(interrupted, failure.getCause());
                Assertions.assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test
    void cloudInspectionRequiresPrivilegeBeforeSelectingTheRequestedGroup() throws Exception {
        CloudEnv env = Mockito.mock(CloudEnv.class);
        Backend backend = new Backend(8L, "127.0.0.1", 9050);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        try (var config = Mockito.mockStatic(Config.class);
                var environment = Mockito.mockStatic(Env.class);
                var selection = Mockito.mockStatic(StreamingJobUtils.class);
                var service = Mockito.mockStatic(BackendServiceProxy.class)) {
            config.when(Config::isCloudMode).thenReturn(true);
            environment.when(Env::getCurrentEnv).thenReturn(env);
            service.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            for (String group : new String[] {null, "", " "}) {
                Assertions.assertThrows(JobException.class,
                        () -> CdcSchemaClient.getTableSchemas(request(), group));
            }
            Mockito.doThrow(new DdlException("denied")).when(env).checkCloudClusterPriv("forbidden");
            JobException denied = Assertions.assertThrows(JobException.class,
                    () -> CdcSchemaClient.getTableSchemas(request(), "forbidden"));
            Assertions.assertInstanceOf(DdlException.class, denied.getCause());
            selection.verifyNoInteractions();
            Mockito.verifyNoInteractions(proxy);

            selection.when(() -> StreamingJobUtils.selectBackend("allowed")).thenReturn(backend);
            var result = InternalService.PRequestCdcClientResult.newBuilder();
            result.getStatusBuilder().setStatusCode(TStatusCode.OK.getValue());
            result.setResponse(response(StreamingJobUtilsTest.table()));
            Mockito.when(proxy.requestCdcClient(Mockito.any(TNetworkAddress.class),
                    Mockito.any(InternalService.PRequestCdcClientRequest.class), Mockito.anyInt()))
                    .thenReturn(CompletableFuture.completedFuture(result.build()));
            Assertions.assertEquals(1, CdcSchemaClient.getTableSchemas(request(), "allowed").size());
            Mockito.verify(env).checkCloudClusterPriv("allowed");
            selection.verify(() -> StreamingJobUtils.selectBackend("allowed"));
        }
    }

    @Test
    void missingCollectionsAreIncompatibleButEmptyKeysAndErrorsAreValid() throws Exception {
        for (String field : List.of("columns", "primaryKeys", "mappingErrors")) {
            for (boolean explicitNull : List.of(false, true)) {
                var envelope = mapper.readTree(response(StreamingJobUtilsTest.table()));
                var table = (com.fasterxml.jackson.databind.node.ObjectNode)
                        envelope.path("data").path("tables").get(0);
                if (explicitNull) {
                    table.putNull(field);
                } else {
                    table.remove(field);
                }
                JobException failure = Assertions.assertThrows(JobException.class,
                        () -> CdcSchemaClient.parseResponse(envelope.toString(), request()));
                Assertions.assertTrue(failure.getMessage().contains("versions match"));
            }
        }
        CdcTableSchema table = StreamingJobUtilsTest.table();
        table.setPrimaryKeys(List.of());
        table.setMappingErrors(Map.of());
        Assertions.assertEquals(1, CdcSchemaClient.parseResponse(response(table), request()).size());
        table.setColumns(List.of());
        Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(response(table), request()));
    }

    @Test
    void acceptsCompleteSchemaAndExplicitMappingErrors() throws Exception {
        CdcTableSchema table = StreamingJobUtilsTest.table();
        Assertions.assertEquals(3, CdcSchemaClient.parseResponse(response(table), request()).get(0).getColumns().size());
        table.getColumns().get(0).setDorisType(null);
        table.getMappingErrors().put("name", "unsupported source");
        Assertions.assertNull(CdcSchemaClient.parseResponse(response(table), request()).get(0).getColumns().get(0).getDorisType());
    }

    @Test
    void rejectsProtocolDamageEvenForPrecreatedTables() throws Exception {
        CdcTableSchema table = StreamingJobUtilsTest.table();
        table.getColumns().get(0).setDorisType(null);
        Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(response(table), request()));
        table.getColumns().get(0).setDorisType("DECIMAL(2,4)");
        Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(response(table), request()));
        table.getColumns().get(0).setDorisType("VARCHAR(30)");
        table.setDatabaseName("other_db");
        Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(response(table), request()));
        for (String broken : List.of("not-json", "{}", "[]", "{code:0}", "null")) {
            Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(broken, request()));
        }
    }

    @Test
    void validatesDatabaseAndSchemaIndependently() throws Exception {
        CdcTableSchema table = StreamingJobUtilsTest.table();
        for (String source : List.of("MYSQL", "OCEANBASE")) {
            GetTableSchemasRequest request = request();
            request.setDataSource(source);
            Assertions.assertEquals("source_db",
                    CdcSchemaClient.parseResponse(response(table), request).get(0).getDatabaseName());
            table.setSchemaName("source_db");
            Assertions.assertThrows(JobException.class,
                    () -> CdcSchemaClient.parseResponse(response(table), request));
            table.setSchemaName(null);
        }
        GetTableSchemasRequest postgres = request();
        postgres.setDataSource("POSTGRES");
        postgres.setConfig(Map.of(DataSourceConfigKeys.DATABASE, "source_db", DataSourceConfigKeys.SCHEMA, "public"));
        table.setSchemaName("public");
        Assertions.assertEquals("public",
                CdcSchemaClient.parseResponse(response(table), postgres).get(0).getSchemaName());
        table.setSchemaName("other");
        Assertions.assertThrows(JobException.class,
                () -> CdcSchemaClient.parseResponse(response(table), postgres));
        table.setSchemaName("public");
        table.setDatabaseName("other_db");
        Assertions.assertThrows(JobException.class,
                () -> CdcSchemaClient.parseResponse(response(table), postgres));
        postgres.setConfig(Map.of(DataSourceConfigKeys.SCHEMA, "public"));
        Assertions.assertEquals("other_db",
                CdcSchemaClient.parseResponse(response(table), postgres).get(0).getDatabaseName());
        postgres.setConfig(Map.of(DataSourceConfigKeys.DATABASE, "", DataSourceConfigKeys.SCHEMA, "public"));
        Assertions.assertEquals("other_db",
                CdcSchemaClient.parseResponse(response(table), postgres).get(0).getDatabaseName());
        table.setDatabaseName(null);
        Assertions.assertThrows(JobException.class,
                () -> CdcSchemaClient.parseResponse(response(table), postgres));
    }

    @Test
    void duplicateNamesAndUnknownColumnReferencesAreRejected() throws Exception {
        CdcTableSchema table = StreamingJobUtilsTest.table();
        String duplicateTables = mapper.writeValueAsString(
                Map.of("code", 0, "data", Map.of("tables", List.of(table, table))));
        Assertions.assertTrue(Assertions.assertThrows(JobException.class,
                () -> CdcSchemaClient.parseResponse(duplicateTables, request()))
                .getMessage().contains("Duplicate source table"));
        table.getColumns().add(table.getColumns().get(0));
        Assertions.assertTrue(Assertions.assertThrows(JobException.class,
                () -> CdcSchemaClient.parseResponse(response(table), request()))
                .getMessage().contains("Duplicate source column"));
        table.getColumns().remove(table.getColumns().size() - 1);
        table.setPrimaryKeys(List.of("missing"));
        Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(response(table), request()));
        table.setPrimaryKeys(List.of());
        table.getMappingErrors().put("missing", "unsupported");
        Assertions.assertThrows(JobException.class, () -> CdcSchemaClient.parseResponse(response(table), request()));
    }

    @Test
    void sourceErrorsAreNotInterpretedAsPartialSuccess() throws Exception {
        String response = mapper.writeValueAsString(Map.of("code", 1, "data", "publication missing"));
        Assertions.assertTrue(Assertions.assertThrows(JobException.class,
                () -> CdcSchemaClient.parseResponse(response, request())).getMessage().contains("publication missing"));
    }
}
