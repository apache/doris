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

package org.apache.doris.catalog;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.cloud.catalog.CloudInstanceStatusChecker;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.load.ExportFailMsg;
import org.apache.doris.load.ExportJob;
import org.apache.doris.load.ExportJobState;
import org.apache.doris.load.ExportMgr;
import org.apache.doris.persist.EditLog;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.tablefunction.FileTableValuedFunction;
import org.apache.doris.tablefunction.HttpTableValuedFunction;
import org.apache.doris.tablefunction.S3TableValuedFunction;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

class InternalBucketProtectionTest {
    private static final Cloud.ObjectStoreInfoPB STORE = Cloud.ObjectStoreInfoPB.newBuilder()
            .setEndpoint("https://STORE.example.com:443/").setExternalEndpoint("public.example.com:9000")
            .setBucket("internal").setPrefix("warehouse").build();
    private static final Map<String, String> S3 = Map.of("s3.endpoint", "store.example.com",
            "s3.region", "us-east-1", "s3.access_key", "test-ak", "s3.secret_key", "test-sk");
    private final StorageVaultMgr manager = new StorageVaultMgr(null);
    private final InternalBucketProtection buckets = manager.getInternalBuckets();
    private final String msEndpoint = Config.meta_service_endpoint;
    private final String cloudId = Config.cloud_unique_id;
    private final boolean enabled = Config.enable_internal_bucket_protection;
    private final boolean unitTest = FeConstants.runningUnitTest;
    private MockedStatic<Env> env;

    @BeforeEach
    void setUp() {
        Config.meta_service_endpoint = "127.0.0.1:5000";
        Config.cloud_unique_id = "test";
        FeConstants.runningUnitTest = true;
        Env current = Mockito.mock(Env.class);
        Mockito.when(current.getStorageVaultMgr()).thenReturn(manager);
        env = Mockito.mockStatic(Env.class);
        env.when(Env::getCurrentEnv).thenReturn(current);
    }

    @AfterEach
    void tearDown() {
        env.close();
        Config.cloud_unique_id = cloudId;
        Config.meta_service_endpoint = msEndpoint;
        Config.enable_internal_bucket_protection = enabled;
        FeConstants.runningUnitTest = unitTest;
    }

    private void refresh(Cloud.InstanceInfoPB instance) {
        buckets.beginRefresh().accept(instance);
    }

    private static void denied(Executable action) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, action);
        Assertions.assertTrue(error.getMessage().contains("Direct access to an internal storage bucket"),
                error.getMessage());
    }

    private static void unavailable() {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> InternalBucketProtection.checkHttpAccess("https://store.example.com/external/key"));
        Assertions.assertTrue(error.getMessage().contains("metadata is unavailable"), error.getMessage());
    }

    private static Cloud.GetObjStoreInfoResponse details(String id) {
        return Cloud.GetObjStoreInfoResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK))
                .addStorageVault(Cloud.StorageVaultPB.newBuilder().setId(id).setObjInfo(STORE)).build();
    }

    @Test
    void refreshesOnlyOnIdChangeAndRetriesFailures() throws Exception {
        unavailable();
        try (MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
            proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
            Mockito.when(ms.getObjStoreInfo(Mockito.any())).thenReturn(details("1"),
                    Cloud.GetObjStoreInfoResponse.getDefaultInstance(), details("1"), details("2"));
            Cloud.InstanceInfoPB first = Cloud.InstanceInfoPB.newBuilder().addResourceIds("1").build();
            refresh(first);
            refresh(first.toBuilder().addStorageVaultNames("renamed").build());
            denied(() -> InternalBucketProtection.checkHttpAccess("https://internal.store.example.com/key"));
            Mockito.verify(ms).getObjStoreInfo(Mockito.any());

            Cloud.InstanceInfoPB second = Cloud.InstanceInfoPB.newBuilder().addResourceIds("2").build();
            refresh(second);
            unavailable();
            refresh(second);
            unavailable();
            refresh(second);
            denied(() -> InternalBucketProtection.checkHttpAccess("https://public.example.com:9000/internal/key"));
            Mockito.verify(ms, Mockito.times(4)).getObjStoreInfo(Mockito.any());
        }
    }

    @Test
    void legacyAndLocalCreateNeedNoRpc() throws Exception {
        try (MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            refresh(Cloud.InstanceInfoPB.getDefaultInstance());
            buckets.onCreate("1", STORE);
            denied(() -> InternalBucketProtection.checkHttpAccess("http://STORE.example.com:80/internal/key"));
            Cloud.InstanceInfoPB withLegacy = Cloud.InstanceInfoPB.newBuilder().addResourceIds("1")
                    .addObjInfo(STORE.toBuilder().setBucket("legacy.bucket")).build();
            refresh(withLegacy);
            denied(() -> InternalBucketProtection.checkHttpAccess("https://legacy.bucket.store.example.com/key"));
            denied(() -> InternalBucketProtection.checkHttpAccess("https://public.example.com:9000/internal/key"));
            InternalBucketProtection.checkHttpAccess("https://public.example.com:9001/internal/key");
            InternalBucketProtection.checkHttpAccess("https://store.example.com/internal-other/key");
            proxy.verifyNoInteractions();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void emptyVaultListPreservesExistingVaultAndDefault(boolean protection) throws Exception {
        Config.enable_internal_bucket_protection = protection;
        Cloud.InstanceInfoPB instance = Cloud.InstanceInfoPB.newBuilder()
                .addStorageVaultNames("one").addResourceIds("1")
                .setDefaultStorageVaultName("one").setDefaultStorageVaultId("1").build();
        Cloud.GetInstanceResponse.Builder response = Cloud.GetInstanceResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK));
        CloudSystemInfoService service = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(service.getCloudInstance()).thenReturn(response.setInstance(instance).build(),
                response.setInstance(Cloud.InstanceInfoPB.getDefaultInstance()).build());
        CloudInstanceStatusChecker checker = new CloudInstanceStatusChecker(service);
        try (MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
            proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
            Mockito.when(ms.getObjStoreInfo(Mockito.any()))
                    .thenReturn(Cloud.GetObjStoreInfoResponse.getDefaultInstance());
            Deencapsulation.invoke(checker, "runAfterCatalogReady");
            Assertions.assertEquals("1", manager.getVaultIdByName("one"));
            if (protection) {
                unavailable();
            }
            Deencapsulation.invoke(checker, "runAfterCatalogReady");
            Assertions.assertEquals("1", manager.getVaultIdByName("one"));
            Assertions.assertEquals("1", manager.getDefaultStorageVault().second);
            Mockito.verify(ms, Mockito.times(protection ? 1 : 0)).getObjStoreInfo(Mockito.any());
        }
    }

    @Test
    void missingInstanceDoesNotPublishAnEmptyBucketCache() {
        CloudSystemInfoService service = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(service.getCloudInstance()).thenReturn(Cloud.GetInstanceResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK)).build());
        Deencapsulation.invoke(new CloudInstanceStatusChecker(service), "runAfterCatalogReady");
        unavailable();
    }

    @Test
    void concurrentCreateProtectsNewBucketWithoutSkippingVaultRefresh() throws Exception {
        Cloud.InstanceInfoPB instance = Cloud.InstanceInfoPB.newBuilder()
                .addStorageVaultNames("old").addResourceIds("1").build();
        Cloud.MetaServiceResponseStatus ok = Cloud.MetaServiceResponseStatus.newBuilder()
                .setCode(Cloud.MetaServiceCode.OK).build();
        StorageVault vault = Mockito.mock(StorageVault.class);
        Mockito.when(vault.getName()).thenReturn("recent");
        Mockito.when(vault.getType()).thenReturn(StorageVault.StorageVaultType.S3);
        Map<String, String> props = new HashMap<>(S3);
        props.put("s3.bucket", "recent");
        props.put("provider", "S3");
        Mockito.when(vault.getCopiedProperties()).thenReturn(props);
        try (MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
            proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
            Mockito.when(ms.getObjStoreInfo(Mockito.any())).thenReturn(details("1"));
            Mockito.when(ms.alterStorageVault(Mockito.any())).thenReturn(Cloud.AlterObjStoreInfoResponse.newBuilder()
                    .setStatus(ok).setStorageVaultId("2").build());
            refresh(instance);
            CloudSystemInfoService service = Mockito.mock(CloudSystemInfoService.class);
            Mockito.when(service.getCloudInstance()).thenAnswer(call -> {
                manager.createS3Vault(vault);
                return Cloud.GetInstanceResponse.newBuilder().setStatus(ok).setInstance(instance).build();
            });
            Deencapsulation.invoke(new CloudInstanceStatusChecker(service), "runAfterCatalogReady");
            // Vault names still follow the MS response. Only the bucket cache discards the stale result.
            Assertions.assertEquals("1", manager.getVaultIdByName("old"));
            denied(() -> InternalBucketProtection.checkHttpAccess("https://store.example.com/recent/file"));
            Mockito.verify(ms).getObjStoreInfo(Mockito.any());
        }
    }

    @Test
    void concurrentCreateInvalidatesAnOlderRefresh() throws Exception {
        try (MockedStatic<MetaServiceProxy> proxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            MetaServiceProxy ms = Mockito.mock(MetaServiceProxy.class);
            proxy.when(MetaServiceProxy::getInstance).thenReturn(ms);
            Cloud.ObjectStoreInfoPB added = STORE.toBuilder().setBucket("new-bucket").build();
            Mockito.when(ms.getObjStoreInfo(Mockito.any())).thenAnswer(call -> {
                CompletableFuture.runAsync(() -> buckets.onCreate("2", added)).get(5, TimeUnit.SECONDS);
                return details("1");
            }).thenReturn(details("1").toBuilder()
                    .addStorageVault(Cloud.StorageVaultPB.newBuilder().setId("2").setObjInfo(added)).build());
            Cloud.InstanceInfoPB first = Cloud.InstanceInfoPB.newBuilder().addResourceIds("1").build();
            refresh(first);
            unavailable();
            refresh(first.toBuilder().addResourceIds("2").build());
            denied(() -> InternalBucketProtection.checkHttpAccess("https://store.example.com/new-bucket/key"));
            denied(() -> InternalBucketProtection.checkHttpAccess("https://store.example.com/internal/key"));
        }
    }

    @Test
    void invalidLocalMetadataInvalidatesSnapshotWithoutFailingCommittedCreate() throws Exception {
        refresh(Cloud.InstanceInfoPB.getDefaultInstance());
        buckets.onCreate("1", STORE.toBuilder().clearEndpoint().build());
        unavailable();
    }

    @Test
    void rejectsExpiredMetadataUntilRefresh() throws Exception {
        int interval = Config.cloud_cluster_check_interval_second;
        try {
            Config.cloud_cluster_check_interval_second = 0;
            refresh(Cloud.InstanceInfoPB.getDefaultInstance());
            unavailable();
        } finally {
            Config.cloud_cluster_check_interval_second = interval;
        }
        refresh(Cloud.InstanceInfoPB.getDefaultInstance());
        InternalBucketProtection.checkHttpAccess("https://store.example.com/external/key");
    }

    @Test
    void rejectsAssumeRoleRegardlessOfExternalId() {
        String endpoint = "https://s3.us-east-1.amazonaws.com";
        refresh(Cloud.InstanceInfoPB.newBuilder().addObjInfo(STORE.toBuilder().setEndpoint(endpoint)).build());
        denied(() -> new S3TableValuedFunction(Map.of(
                "uri", "s3://internal/file.csv", "format", "csv",
                "s3.endpoint", endpoint, "s3.region", "us-east-1",
                "s3.role_arn", "arn:aws:iam::123456789012:role/doris", "s3.external_id", "example")));
    }

    @Test
    void checksTheNormalizedExportDestinationForBothAddressingStyles() throws Exception {
        refresh(Cloud.InstanceInfoPB.newBuilder().addObjInfo(STORE).build());
        BrokerDesc virtual = new BrokerDesc(null, S3);
        String url = "https://internal.store.example.com/out/result";
        denied(() -> virtual.getFileLocationForExport(url));
        String virtualUrl = "https://external.store.example.com/out/result";
        Assertions.assertEquals(virtualUrl, virtual.getFileLocationForExport(virtualUrl));

        Map<String, String> props = new HashMap<>(S3);
        props.put("use_path_style", "true");
        BrokerDesc pathStyle = new BrokerDesc(null, props);
        denied(() -> pathStyle.getFileLocationForExport("https://store.example.com/internal/out"));
        String pathUrl = "http://store.example.com/external/out/result";
        Assertions.assertEquals(pathUrl, pathStyle.getFileLocationForExport(pathUrl));
    }

    @Test
    void defaultsToCloudOnly() throws Exception {
        Assertions.assertTrue(Config.enable_internal_bucket_protection);
        unavailable();

        String mode = Config.deploy_mode;
        try {
            Config.deploy_mode = "";
            Config.cloud_unique_id = "";
            BrokerDesc broker = new BrokerDesc(null, S3);
            Assertions.assertEquals("s3://internal/out/", broker.getFileLocationForExport("s3://internal/out/"));
        } finally {
            Config.deploy_mode = mode;
        }
    }

    @Test
    void skipsHttpNormalizationWhenProtectionIsDisabled() throws Exception {
        Config.enable_internal_bucket_protection = false;
        BrokerDesc broker = Mockito.spy(new BrokerDesc(null, S3));
        for (String scheme : List.of("http", "https", "HTTP", "HTTPS")) {
            String url = scheme + "://internal.store.example.com/out/result";
            Assertions.assertEquals(url, broker.getFileLocationForExport(url));
        }
        Mockito.verify(broker, Mockito.never()).getFileLocation(Mockito.anyString());
    }

    @Test
    void rechecksOutfileBeforeCleanupAfterVaultCreation() throws Exception {
        refresh(Cloud.InstanceInfoPB.getDefaultInstance());
        BrokerDesc broker = new BrokerDesc(null, S3);
        String path = broker.getFileLocationForExport("s3://internal/out/result");
        buckets.onCreate("1", STORE);
        OutFileClause outfile = Mockito.mock(OutFileClause.class);
        Mockito.when(outfile.getBrokerDesc()).thenReturn(broker);
        Mockito.when(outfile.getFilePath()).thenReturn(path);
        ResultFileSink sink = Mockito.mock(ResultFileSink.class);
        Mockito.when(sink.getOutFileClause()).thenReturn(outfile);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class, Mockito.CALLS_REAL_METHODS);
        try (MockedStatic<FileSystemFactory> fs = Mockito.mockStatic(FileSystemFactory.class)) {
            Deencapsulation.invoke(executor, "prepareOutfile", sink);
            Mockito.when(outfile.shouldDeleteExistingFiles()).thenReturn(true);
            denied(() -> Deencapsulation.invoke(executor, "prepareOutfile", sink));
            fs.verifyNoInteractions();
        }
    }

    @Test
    void cancelsExportBeforeOpeningFileSystemForDeniedCleanup() throws Exception {
        refresh(Cloud.InstanceInfoPB.getDefaultInstance());
        Mockito.when(Env.getCurrentEnv().getEditLog()).thenReturn(Mockito.mock(EditLog.class));
        ExportJob job = Mockito.mock(ExportJob.class);
        Mockito.when(job.getLabel()).thenReturn("cleanup");
        Mockito.when(job.getDeleteExistingFiles()).thenReturn("true");
        BrokerDesc broker = new BrokerDesc(null, S3);
        String path = broker.getFileLocationForExport("https://internal.store.example.com/out/result");
        Mockito.when(job.getBrokerDesc()).thenReturn(broker);
        Mockito.when(job.getExportPath()).thenReturn(path);
        buckets.onCreate("1", STORE);
        try (MockedStatic<FileSystemFactory> fs = Mockito.mockStatic(FileSystemFactory.class)) {
            new ExportMgr().addExportJobAndRegisterTask(job);
            Mockito.verify(job).updateExportJobState(Mockito.eq(ExportJobState.CANCELLED), Mockito.eq(0L),
                    Mockito.isNull(), Mockito.eq(ExportFailMsg.CancelType.RUN_FAIL),
                    Mockito.contains("Direct access to an internal storage bucket"));
            Mockito.verify(job, Mockito.never()).getCopiedTaskExecutors();
            fs.verifyNoInteractions();
        }
    }

    @Test
    void rejectsTvfsAndExportDestinationsBeforeIo() throws Exception {
        refresh(Cloud.InstanceInfoPB.newBuilder().addObjInfo(STORE).build());
        Map<String, String> props = new HashMap<>(S3);
        props.put("uri", "s3://internal/outside-prefix/file.csv");
        props.put("format", "csv");
        denied(() -> new S3TableValuedFunction(props));
        RuntimeException fileError = Assertions.assertThrows(RuntimeException.class,
                () -> new FileTableValuedFunction(props));
        Assertions.assertTrue(fileError.getMessage().contains("Direct access to an internal storage bucket"));
        denied(() -> new HttpTableValuedFunction(Map.of("uri", "https://store.example.com/internal/file.csv",
                "format", "csv")));
        props.put("uri", "s3://external/file.csv");
        new S3TableValuedFunction(props);
        InternalBucketProtection.checkAccess(StorageAdapter.of(Map.of("s3.endpoint", "other.example.com",
                "s3.region", "us-east-1")), "s3://internal/key");

        Map<String, String> output = new HashMap<>(S3);
        output.put("delete_existing_files", "true");
        denied(() -> new OutFileClause("s3://internal/out/", "csv", output).analyze(List.of(), List.of()));
        BrokerDesc broker = new BrokerDesc(null, S3);
        denied(() -> broker.getFileLocationForExport("s3://internal/out/"));
        Assertions.assertEquals("s3://external/out/", broker.getFileLocationForExport("s3://external/out/"));
        Config.enable_internal_bucket_protection = false;
        Assertions.assertEquals("s3://internal/out/", broker.getFileLocationForExport("s3://internal/out/"));
    }
}
