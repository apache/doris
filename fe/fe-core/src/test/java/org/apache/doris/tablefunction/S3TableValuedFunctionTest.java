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

package org.apache.doris.tablefunction;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.S3Util;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.functions.table.S3;
import org.apache.doris.proto.InternalService.PFetchTableSchemaRequest;
import org.apache.doris.proto.InternalService.PFetchTableSchemaResult;
import org.apache.doris.proto.Types.PScalarType;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.proto.Types.PTypeDesc;
import org.apache.doris.proto.Types.PTypeNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TBrokerFileStatus;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTypeNodeType;

import org.apache.thrift.TDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class S3TableValuedFunctionTest {
    private static final Map<String, String> PROPERTIES = Map.of(
            "uri", "s3://bucket/logs/*", "format", "csv", "s3.endpoint", "s3.us-west-2.amazonaws.com",
            "s3.region", "us-west-2", "s3.access_key", "ak", "s3.secret_key", "sk");
    private boolean runningUnitTest;
    private ConnectContext previousContext;

    @BeforeEach
    public void setUp() {
        runningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        previousContext = ConnectContext.get();
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext());
        ctx.setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        FeConstants.runningUnitTest = runningUnitTest;
        ConnectContext.remove();
        if (previousContext != null) {
            previousContext.setThreadLocalInfo();
        }
    }

    @ParameterizedTest
    @CsvSource({"uri,s3", "uri,s3a", "uri,s3n", "URI,s3"})
    public void testNativeS3WithSharedHadoopConfig(String key, String scheme) throws Exception {
        Map<String, String> props = new HashMap<>(PROPERTIES);
        props.remove("uri");
        props.put(key, scheme + "://bucket/logs/*");
        props.put("hadoop.config.resources", "site.xml");
        S3TableValuedFunction tvf = new S3TableValuedFunction(props);
        Assertions.assertEquals(PROPERTIES.get("uri"), tvf.getFilePath());
        Assertions.assertEquals("S3", tvf.getBrokerDesc().getStorageAdapter().getSpiProperties().providerName());
        Assertions.assertEquals("us-west-2", tvf.getBackendConnectProperties().get("AWS_REGION"));
    }

    @Test
    public void testSharedXmlKeepsGcsReaderAndBroker() throws Exception {
        S3TableValuedFunction tvf = new S3TableValuedFunction(Map.of("uri", "gs://bucket/logs/*", "format", "csv",
                "gs.endpoint", "https://storage.googleapis.com", "gs.access_key", "ak", "gs.secret_key", "sk",
                "hadoop.config.resources", "site.xml"));
        Assertions.assertEquals("s3://bucket/logs/*", tvf.getFilePath());
        Assertions.assertEquals("GCS", tvf.getBrokerDesc().getStorageAdapter().getSpiProperties().providerName());
    }

    @Test
    public void testReadUriTakesPriorityOverFilePath() throws Exception {
        Map<String, String> props = new HashMap<>(PROPERTIES);
        props.put("file_path", "unused");
        props.put("hadoop.config.resources", "site.xml");
        S3TableValuedFunction tvf = new S3TableValuedFunction(props);
        Assertions.assertEquals(PROPERTIES.get("uri"), tvf.getFilePath());
        Assertions.assertEquals("S3", tvf.getBrokerDesc().getStorageAdapter().getSpiProperties().providerName());
    }

    @Test
    public void testExactFilesKeepLiteralPathsAndSkipListing() throws Exception {
        FeConstants.runningUnitTest = false;
        TBrokerFileStatus file = file("a,b[1]*?.csv", 123);
        try (MockedStatic<S3Util> s3 = Mockito.mockStatic(S3Util.class);
                MockedStatic<FileSystemFactory> filesystems = Mockito.mockStatic(FileSystemFactory.class)) {
            S3TableValuedFunction tvf = new S3TableValuedFunction(PROPERTIES, Collections.singletonList(file));
            Assertions.assertEquals(Collections.singletonList(file), tvf.getFileStatuses());
            s3.verify(() -> S3Util.validateAndTestEndpoint("s3.us-west-2.amazonaws.com"));
            filesystems.verifyNoInteractions();
        }
    }

    @Test
    public void testSchemaFailurePreservesFilesAndAllowsRetry() throws Exception {
        assertSchemaFailure(TStatusCode.NOT_FOUND);
        assertSchemaFailure(TStatusCode.INTERNAL_ERROR);
    }

    @Test
    public void testSchemaInferenceUsesNextFileAfterNotFound() throws Exception {
        S3TableValuedFunction tvf = tvf();
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        PFetchTableSchemaResult schema = PFetchTableSchemaResult.newBuilder()
                .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.OK.getValue()))
                .setColumnNums(1).addColumnNames("id")
                .addColumnTypes(PTypeDesc.newBuilder().addTypes(PTypeNode.newBuilder()
                        .setType(TTypeNodeType.SCALAR.getValue())
                        .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.INT.getValue())))).build();
        Mockito.when(proxy.fetchTableStructureAsync(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(result(TStatusCode.NOT_FOUND)),
                        CompletableFuture.completedFuture(schema));
        try (MockedStatic<BackendServiceProxy> service = Mockito.mockStatic(BackendServiceProxy.class)) {
            service.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertEquals("id", tvf.getTableColumns().get(0).getName());
            Assertions.assertEquals(PrimitiveType.INT, tvf.getTableColumns().get(0).getType().getPrimitiveType());
            ArgumentCaptor<PFetchTableSchemaRequest> requests =
                    ArgumentCaptor.forClass(PFetchTableSchemaRequest.class);
            Mockito.verify(proxy, Mockito.times(2)).fetchTableStructureAsync(Mockito.any(), requests.capture());
            for (int i = 0; i < 2; i++) {
                TFileScanRange range = new TFileScanRange();
                new TDeserializer().deserialize(range, requests.getAllValues().get(i).getFileScanRange().toByteArray());
                Assertions.assertEquals(tvf.getFileStatuses().get(i).getPath(), range.getRanges().get(0).getPath());
            }
            Assertions.assertEquals(2, tvf.getFileStatuses().size());
        }
    }

    @Test
    public void testColumnNamesThatDifferOnlyInCaseAreRefused() throws Exception {
        // A file's columns are named in lower case, so two that differ only in case could not be told apart.
        Assertions.assertEquals(Arrays.asList("id", "name"), columnNames(tvf(), schema("Id", "name")));
        NotSupportedException e = Assertions.assertThrows(NotSupportedException.class,
                () -> columnNames(tvf(), schema("Col1", "col1")));
        Assertions.assertTrue(e.getMessage().contains("Repeated lowercase column names: col1"), e.getMessage());
    }

    @Test
    public void testExactFilesAreScopedToTvf() throws Exception {
        S3TableValuedFunction first = new S3TableValuedFunction(PROPERTIES,
                Collections.singletonList(file("a.csv", 10)));
        S3TableValuedFunction second = new S3TableValuedFunction(PROPERTIES,
                Collections.singletonList(file("b.csv", 20)));
        Assertions.assertEquals("s3://bucket/logs/a.csv", first.getFileStatuses().get(0).getPath());
        Assertions.assertEquals("s3://bucket/logs/b.csv", second.getFileStatuses().get(0).getPath());
        Assertions.assertTrue(new S3TableValuedFunction(PROPERTIES).getFileStatuses().isEmpty());
    }

    @Test
    public void testExactFilesParticipateInExpressionEquality() {
        S3 first = S3.withFiles(new Properties(PROPERTIES), Collections.singletonList(file("a.csv", 10)));
        S3 same = S3.withFiles(new Properties(PROPERTIES), Collections.singletonList(file("a.csv", 10)));
        S3 other = S3.withFiles(new Properties(PROPERTIES), Collections.singletonList(file("b.csv", 10)));
        Assertions.assertEquals(first, same);
        Assertions.assertEquals(first.hashCode(), same.hashCode());
        Assertions.assertNotEquals(first, other);
        Assertions.assertNotEquals(first, new S3(new Properties(PROPERTIES)));
    }

    private void assertSchemaFailure(TStatusCode code) throws Exception {
        S3TableValuedFunction tvf = tvf();
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchTableStructureAsync(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(result(code)));
        try (MockedStatic<BackendServiceProxy> service = Mockito.mockStatic(BackendServiceProxy.class)) {
            service.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            Assertions.assertThrows(AnalysisException.class, tvf::getTableColumns);
            int attempts = code == TStatusCode.NOT_FOUND ? 2 : 1;
            Mockito.verify(proxy, Mockito.times(attempts))
                    .fetchTableStructureAsync(Mockito.any(), Mockito.any());
            Assertions.assertThrows(AnalysisException.class, tvf::getTableColumns);
            Mockito.verify(proxy, Mockito.times(attempts * 2))
                    .fetchTableStructureAsync(Mockito.any(), Mockito.any());
            Assertions.assertEquals(2, tvf.getFileStatuses().size());
        }
    }

    @Test
    public void avroSchemaInferenceRejectsAnIncapablePinnedBackendBeforeRpc() throws Exception {
        Map<String, String> properties = new HashMap<>(PROPERTIES);
        properties.put("format", "avro");
        S3TableValuedFunction tvf = Mockito.spy(new S3TableValuedFunction(properties,
                Collections.singletonList(file("a.avro", 10))));
        Mockito.doReturn(new Backend(1L, "127.0.0.1", 9050)).when(tvf).getBackend();
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, tvf::getTableColumns);
        Assertions.assertTrue(error.getMessage().contains("native-avro-reader"));
    }

    private S3TableValuedFunction tvf() throws Exception {
        S3TableValuedFunction tvf = Mockito.spy(new S3TableValuedFunction(PROPERTIES,
                Arrays.asList(file("a.csv", 10), file("b.csv", 10))));
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getHost()).thenReturn("127.0.0.1");
        Mockito.when(backend.getBrpcPort()).thenReturn(8060);
        Mockito.doReturn(backend).when(tvf).getBackend();
        return tvf;
    }

    /** The columns a BE that reads the given schema from the first file makes the table function show. */
    private static List<String> columnNames(S3TableValuedFunction tvf, PFetchTableSchemaResult schema)
            throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchTableStructureAsync(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(schema));
        try (MockedStatic<BackendServiceProxy> service = Mockito.mockStatic(BackendServiceProxy.class)) {
            service.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            return tvf.getTableColumns().stream().map(Column::getName).collect(Collectors.toList());
        }
    }

    private static PFetchTableSchemaResult schema(String... names) {
        PFetchTableSchemaResult.Builder result = PFetchTableSchemaResult.newBuilder()
                .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.OK.getValue()))
                .setColumnNums(names.length);
        for (String name : names) {
            result.addColumnNames(name).addColumnTypes(PTypeDesc.newBuilder().addTypes(PTypeNode.newBuilder()
                    .setType(TTypeNodeType.SCALAR.getValue())
                    .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.INT.getValue()))));
        }
        return result.build();
    }

    private static TBrokerFileStatus file(String key, long size) {
        return new TBrokerFileStatus("s3://bucket/logs/" + key, false, size, true);
    }

    private static PFetchTableSchemaResult result(TStatusCode code) {
        return PFetchTableSchemaResult.newBuilder()
                .setStatus(PStatus.newBuilder().setStatusCode(code.getValue()).addErrorMsgs("schema unavailable"))
                .setColumnNums(0).build();
    }
}
