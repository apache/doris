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

package org.apache.doris.cloud.catalog;

import org.apache.doris.catalog.HdfsStorageVault;
import org.apache.doris.catalog.StorageVault;
import org.apache.doris.catalog.StorageVaultMgr;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.proto.Cloud.AlterObjStoreInfoRequest.Operation;
import org.apache.doris.cloud.proto.Cloud.MetaServiceCode;
import org.apache.doris.cloud.proto.Cloud.MetaServiceResponseStatus;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.Location;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.nereids.trees.plans.commands.CreateStorageVaultCommand;
import org.apache.doris.system.SystemInfoService;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class HdfsStorageVaultTest {
    private static final Logger LOG = LogManager.getLogger(HdfsStorageVaultTest.class);
    private StorageVaultMgr mgr = new StorageVaultMgr(new SystemInfoService());

    @BeforeAll
    public static void setUp() throws Exception {
        Config.cloud_unique_id = "cloud_unique_id";
        Config.meta_service_endpoint = "127.0.0.1:20121";
    }

    StorageVault createHdfsVault(String name, Map<String, String> properties) throws Exception {
        CreateStorageVaultCommand command = new CreateStorageVaultCommand(false, name, properties);
        command.setStorageVaultType(StorageVault.StorageVaultType.HDFS);
        StorageVault vault = StorageVault.fromCommand(command);
        return vault;
    }

    @Test
    public void testGenerateHdfsParamPreservesKerberosAuthentication() {
        String authKey = HdfsStorageVault.PropertyKey.HADOOP_SECURITY_AUTHENTICATION;
        Cloud.HdfsBuildConf buildConf = HdfsStorageVault.generateHdfsParam(ImmutableMap.of(
                authKey.toUpperCase(Locale.ROOT), "KERBEROS",
                HdfsStorageVault.PropertyKey.HADOOP_KERBEROS_PRINCIPAL, "hdfs/localhost@EXAMPLE.COM",
                HdfsStorageVault.PropertyKey.HADOOP_KERBEROS_KEYTAB, "/etc/krb5.keytab")).getBuildConf();

        Assertions.assertEquals("hdfs/localhost@EXAMPLE.COM", buildConf.getHdfsKerberosPrincipal());
        Assertions.assertEquals("/etc/krb5.keytab", buildConf.getHdfsKerberosKeytab());
        Assertions.assertEquals(List.of(Cloud.HdfsBuildConf.HdfsConfKVPair.newBuilder()
                .setKey(authKey)
                .setValue("kerberos").build()), buildConf.getHdfsConfsList());
    }

    @Test
    public void testAlterMetaServiceNormal() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedProxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxyStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Mockito.when(mockProxy.alterStorageVault(Mockito.any(Cloud.AlterObjStoreInfoRequest.class)))
                    .thenAnswer(invocation -> {
                        Cloud.AlterObjStoreInfoResponse.Builder resp = Cloud.AlterObjStoreInfoResponse.newBuilder();
                        resp.setStatus(MetaServiceResponseStatus.newBuilder().build());
                        resp.setStorageVaultId("1");
                        return resp.build();
                    });
            StorageVault vault = createHdfsVault("hdfs", ImmutableMap.of(
                    "type", "hdfs",
                    "path", "abs/",
                    HdfsStorageVault.S3_VALIDITY_CHECK, "false",
                    HdfsStorageVault.PropertyKey.HADOOP_FS_NAME, "default"));
            Map<String, String> properties = vault.getCopiedProperties();
            // To check if the properties is carried correctly
            Assertions.assertEquals(properties.get(HdfsStorageVault.PropertyKey.HADOOP_FS_NAME), "default");
            mgr.createHdfsVault(vault);
        }
    }

    @Test
    public void testAlterMetaServiceWithDuplicateName() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedProxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxyStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Set<String> existed = new HashSet<>();
            Mockito.when(mockProxy.alterStorageVault(Mockito.any(Cloud.AlterObjStoreInfoRequest.class)))
                    .thenAnswer(invocation -> {
                        Cloud.AlterObjStoreInfoRequest request = invocation.getArgument(0);
                        Cloud.AlterObjStoreInfoResponse.Builder resp = Cloud.AlterObjStoreInfoResponse.newBuilder();
                        MetaServiceResponseStatus.Builder status = MetaServiceResponseStatus.newBuilder();
                        if (existed.contains(request.getVault().getName())) {
                            status.setCode(MetaServiceCode.ALREADY_EXISTED);
                        } else {
                            status.setCode(MetaServiceCode.OK);
                            existed.add(request.getVault().getName());
                        }
                        resp.setStatus(status.build());
                        resp.setStorageVaultId("1");
                        return resp.build();
                    });
            StorageVault vault = createHdfsVault("hdfs", ImmutableMap.of(
                    "type", "hdfs",
                    "path", "abs/",
                    HdfsStorageVault.S3_VALIDITY_CHECK, "false"));
            mgr.createHdfsVault(vault);
            Assertions.assertThrows(DdlException.class,
                    () -> {
                        mgr.createHdfsVault(vault);
                    });
        }
    }

    @Test
    public void testAlterMetaServiceWithMissingFiels() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedProxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxyStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Mockito.when(mockProxy.alterStorageVault(Mockito.any(Cloud.AlterObjStoreInfoRequest.class)))
                    .thenAnswer(invocation -> {
                        Cloud.AlterObjStoreInfoRequest request = invocation.getArgument(0);
                        Cloud.AlterObjStoreInfoResponse.Builder resp = Cloud.AlterObjStoreInfoResponse.newBuilder();
                        if (!request.getVault().hasName() || request.getVault().getName().isEmpty()) {
                            resp.setStatus(MetaServiceResponseStatus.newBuilder()
                                    .setCode(MetaServiceCode.INVALID_ARGUMENT).build());
                        } else {
                            resp.setStatus(MetaServiceResponseStatus.newBuilder().build());
                        }
                        resp.setStorageVaultId("1");
                        return resp.build();
                    });
            StorageVault vault = createHdfsVault("", ImmutableMap.of(
                    "type", "hdfs",
                    "path", "abs/",
                    HdfsStorageVault.S3_VALIDITY_CHECK, "false"));
            Assertions.assertThrows(DdlException.class,
                    () -> {
                        mgr.createHdfsVault(vault);
                    });
        }
    }

    @Test
    public void testAlterMetaServiceIfNotExists() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedProxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxyStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Set<String> existed = new HashSet<>();
            Mockito.when(mockProxy.alterStorageVault(Mockito.any(Cloud.AlterObjStoreInfoRequest.class)))
                    .thenAnswer(invocation -> {
                        Cloud.AlterObjStoreInfoRequest request = invocation.getArgument(0);
                        Cloud.AlterObjStoreInfoResponse.Builder resp = Cloud.AlterObjStoreInfoResponse.newBuilder();
                        MetaServiceResponseStatus.Builder status = MetaServiceResponseStatus.newBuilder();
                        if (existed.contains(request.getVault().getName())) {
                            status.setCode(MetaServiceCode.ALREADY_EXISTED);
                        } else {
                            status.setCode(MetaServiceCode.OK);
                            existed.add(request.getVault().getName());
                        }
                        resp.setStatus(status.build());
                        resp.setStorageVaultId("1");
                        return resp.build();
                    });
            StorageVault vault = new HdfsStorageVault("name", true, false);
            vault.modifyProperties(ImmutableMap.of(
                    "type", "hdfs",
                    "path", "abs/",
                    HdfsStorageVault.S3_VALIDITY_CHECK, "false"));
            mgr.createHdfsVault(vault);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSetDefaultVault() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedProxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxyStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            HashSet<String> existed = new HashSet<>();

            Mockito.when(mockProxy.alterStorageVault(Mockito.any(Cloud.AlterObjStoreInfoRequest.class)))
                    .thenAnswer(invocation -> {
                        Cloud.AlterObjStoreInfoRequest request = invocation.getArgument(0);
                        Cloud.AlterObjStoreInfoResponse.Builder resp = Cloud.AlterObjStoreInfoResponse.newBuilder();
                        MetaServiceResponseStatus.Builder status = MetaServiceResponseStatus.newBuilder();
                        if (request.getOp() == Operation.ADD_HDFS_INFO) {
                            if (existed.contains(request.getVault().getName())) {
                                status.setCode(MetaServiceCode.ALREADY_EXISTED);
                            } else {
                                status.setCode(MetaServiceCode.OK);
                                existed.add(request.getVault().getName());
                            }
                        } else if (request.getOp() == Operation.SET_DEFAULT_VAULT) {
                            if (!existed.contains(request.getVault().getName())) {
                                status.setCode(MetaServiceCode.INVALID_ARGUMENT);
                            } else {
                                status.setCode(MetaServiceCode.OK);
                            }
                        }
                        resp.setStatus(status.build());
                        resp.setStorageVaultId(String.valueOf(existed.size()));
                        return resp.build();
                    });
            StorageVault vault = new HdfsStorageVault("name", true, false);
            Assertions.assertThrows(DdlException.class,
                    () -> {
                        mgr.setDefaultStorageVault("non_existent");
                    });
            vault.modifyProperties(ImmutableMap.of(
                    "type", "hdfs",
                    "path", "abs/",
                    HdfsStorageVault.S3_VALIDITY_CHECK, "false"));
            mgr.createHdfsVault(vault);
            Assertions.assertTrue(mgr.getDefaultStorageVault() == null);
            mgr.setDefaultStorageVault(vault.getName());
            Assertions.assertTrue(mgr.getDefaultStorageVault().first.equals(vault.getName()));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hadoop.username", "HADOOP.USERNAME"})
    public void testConnectivityBindsCaseInsensitiveVaultProperties(String userKey) throws Exception {
        FileSystem fs = Mockito.mock(FileSystem.class);
        Mockito.when(fs.exists(Mockito.any(Location.class))).thenReturn(true);
        try (MockedStatic<FileSystemFactory> factory = Mockito.mockStatic(FileSystemFactory.class)) {
            factory.when(() -> FileSystemFactory.getFileSystem(Mockito.any(StorageAdapter.class)))
                    .thenAnswer(invocation -> {
                        StorageAdapter adapter = invocation.getArgument(0);
                        Map<String, String> backend = adapter.getBackendConfigProperties();
                        Assertions.assertEquals("hdfs://ns", backend.get("fs.defaultFS"));
                        Assertions.assertEquals("etl", backend.get("hadoop.username"));
                        return fs;
                    });
            createHdfsVault("VAULT", Map.of("TYPE", "HDFS", "FS.DEFAULTFS", "hdfs://ns",
                    userKey, "etl", "PATH_PREFIX", "VAULT"));
            Mockito.verify(fs).mkdirs(Mockito.any(Location.class));
            Assertions.assertThrows(IllegalArgumentException.class, () -> HdfsStorageVault.checkConnectivity(
                    Map.of("FS.DEFAULTFS", "file:///", "PATH_PREFIX", "vault")));
        }
    }

    @Test
    public void testCheckConnectivity() {
        try {
            String hadoopFsName = System.getenv("HADOOP_FS_NAME");
            String hadoopUser = System.getenv("HADOOP_USER");

            Assumptions.assumeTrue(!Strings.isNullOrEmpty(hadoopFsName), "HADOOP_FS_NAME isNullOrEmpty.");
            Assumptions.assumeTrue(!Strings.isNullOrEmpty(hadoopUser), "HADOOP_USER isNullOrEmpty.");

            ImmutableMap<String, String> properties = ImmutableMap.of(
                    HdfsStorageVault.PropertyKey.HADOOP_FS_NAME, hadoopFsName,
                    HdfsStorageVault.PropertyKey.HADOOP_USER_NAME, hadoopUser,
                    HdfsStorageVault.PropertyKey.VAULT_PATH_PREFIX, "testCheckConnectivityUtPrefix"
            );

            HdfsStorageVault vault = new HdfsStorageVault("testHdfsVault", false, false);
            vault.modifyProperties(properties);
        } catch (DdlException e) {
            LOG.warn("testCheckConnectivity:", e);
            Assertions.assertTrue(false, e.getMessage());
        }
    }

    @Test
    public void testCheckConnectivityException() {
        ImmutableMap<String, String> properties = ImmutableMap.of(
                HdfsStorageVault.PropertyKey.HADOOP_FS_NAME, "hdfs://localhost:10000",
                HdfsStorageVault.PropertyKey.HADOOP_USER_NAME, "notExistUser",
                HdfsStorageVault.PropertyKey.VAULT_PATH_PREFIX, "testCheckConnectivityUtPrefix"
        );

        HdfsStorageVault vault = new HdfsStorageVault("testHdfsVault", false, false);
        Assertions.assertThrows(DdlException.class, () -> {
            vault.modifyProperties(properties);
        });
    }

    @Test
    public void testRejectS3PropertiesBeforeConnectivity() {
        try (MockedStatic<StorageAdapter> adapter = Mockito.mockStatic(StorageAdapter.class)) {
            for (String key : new String[] {"s3.region", "s3.endpoint", "s3.root.path", "provider", "s3.bucket"}) {
                for (String invalidKey : new String[] {key, key.toUpperCase(Locale.ROOT)}) {
                    for (String validityCheck : new String[] {"true", "false"}) {
                        ImmutableMap<String, String> properties = ImmutableMap.of(
                                "FS.DEFAULTFS", "hdfs://localhost:10000",
                                HdfsStorageVault.PropertyKey.VAULT_PATH_PREFIX, "testInvalidProperties",
                                HdfsStorageVault.S3_VALIDITY_CHECK, validityCheck,
                                invalidKey, "invalid");
                        HdfsStorageVault vault = new HdfsStorageVault("testHdfsVault", false, false);
                        IllegalArgumentException exception = Assertions.assertThrows(
                                IllegalArgumentException.class, () -> vault.modifyProperties(properties));
                        Assertions.assertEquals("Invalid argument " + invalidKey, exception.getMessage());
                    }
                }
            }
            adapter.verifyNoInteractions();
        }
    }

    @Test
    public void testKerberosValidationBeforeConnectivity() {
        for (Map<String, String> credentials : List.<Map<String, String>>of(
                ImmutableMap.of(),
                ImmutableMap.of(HdfsStorageVault.PropertyKey.HADOOP_KERBEROS_PRINCIPAL, "hadoop/localhost@EXAMPLE.COM"),
                ImmutableMap.of(HdfsStorageVault.PropertyKey.HADOOP_KERBEROS_KEYTAB, "/path/to/test.keytab"))) {
            ImmutableMap<String, String> properties = ImmutableMap.<String, String>builder()
                    .put(HdfsStorageVault.PropertyKey.HADOOP_FS_NAME, "hdfs://localhost:10000")
                    .put(HdfsStorageVault.PropertyKey.VAULT_PATH_PREFIX, "testKerberosProperties")
                    .put(HdfsStorageVault.PropertyKey.HADOOP_SECURITY_AUTHENTICATION, "kerberos")
                    .putAll(credentials)
                    .build();
            HdfsStorageVault vault = new HdfsStorageVault("testHdfsVault", false, false);
            IllegalArgumentException exception = Assertions.assertThrows(
                    IllegalArgumentException.class, () -> vault.modifyProperties(properties));
            Assertions.assertEquals("HDFS authentication type is kerberos, but principal or keytab is not set.",
                    exception.getMessage());
        }
    }

    @Test
    public void testIgnoreCheckConnectivity() throws DdlException {
        ImmutableMap<String, String> properties = ImmutableMap.of(
                HdfsStorageVault.PropertyKey.HADOOP_FS_NAME, "hdfs://localhost:10000",
                HdfsStorageVault.PropertyKey.HADOOP_USER_NAME, "notExistUser",
                HdfsStorageVault.PropertyKey.VAULT_PATH_PREFIX, "testCheckConnectivityUtPrefix",
                HdfsStorageVault.S3_VALIDITY_CHECK, "false"
        );

        HdfsStorageVault vault = new HdfsStorageVault("testHdfsVault", false, false);
        vault.modifyProperties(properties);
    }
}
