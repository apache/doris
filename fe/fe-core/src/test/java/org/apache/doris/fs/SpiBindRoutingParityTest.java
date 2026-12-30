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

package org.apache.doris.fs;

import org.apache.doris.connector.iceberg.IcebergCatalogFactory;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.filesystem.properties.FileSystemProperties;
import org.apache.doris.foundation.property.StoragePropertiesException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.azurebfs.AbfsConfiguration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Frozen routing contract for bindPrimary/bindAll over the real providers (test-scope impl
 * modules on the classpath). Every expectation below was originally verified against the
 * legacy fe-core factory (deleted in Phase D): priority order, explicit fs.xx.support
 * kill-switch for guesses, default-HDFS fallback, and the load-bearing routing quirks.
 */
public class SpiBindRoutingParityTest {

    private static FileSystemPluginManager manager;

    @BeforeAll
    static void setUp() {
        manager = new FileSystemPluginManager();
        manager.loadBuiltins();
    }

    @Test
    public void testS3ClientOptionsStayWithGuessedObjectStore() {
        String key = "fs.s3a.path.style.access";
        for (String endpoint : List.of("http://localhost:9000", "s3.us-east-1.amazonaws.com")) {
            Map<String, String> props = new HashMap<>(Map.of("s3.endpoint", endpoint, "s3.region", "us-east-1",
                    "warehouse", "s3a://warehouse/", key, "true", "fs.s3a.connection.maximum", "80"));
            props.put("fs.s3a.connection.timeout", "5000");
            List<FileSystemProperties> bindings = manager.bindAll(props);
            Assertions.assertEquals("HDFS", bindings.get(0).providerName());
            Assertions.assertFalse(bindings.get(0).rawProperties().containsKey("fs.s3a.connection.timeout"));
            Assertions.assertEquals("5000", bindings.get(1).rawProperties().get("fs.s3a.connection.timeout"));
            Assertions.assertFalse(bindings.get(0).rawProperties().containsKey(key));
            Assertions.assertEquals("true", bindings.get(1).rawProperties().get(key));
            Assertions.assertFalse(bindings.get(0).rawProperties().containsKey("fs.s3a.connection.maximum"));
            Assertions.assertEquals("80", bindings.get(1).rawProperties().get("fs.s3a.connection.maximum"));
            props.put(key, "${unresolved}");
            Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
            props.put(key, "true");
            props.put("fs.s3a.unlisted", "value");
            Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(Map.of(key, "true")));
    }

    @Test
    public void testS3aTimeoutsStayWithTheWarehouse() {
        Map<String, String> timeouts = Map.of("fs.s3a.connection.request.timeout", "15000",
                "fs.s3a.connection.establish.timeout", "2500", "fs.s3a.connection.timeout", "5000");
        for (Map<String, String> store : List.of(
                Map.of("s3.endpoint", "http://localhost:9000", "s3.region", "us-east-1"),
                Map.of("s3.endpoint", "s3.us-east-1.amazonaws.com", "s3.region", "us-east-1"),
                Map.of("obs.endpoint", "obs.cn-north-4.myhuaweicloud.com",
                        "obs.access_key", "ak", "obs.secret_key", "sk"),
                Map.of("oss.endpoint", "oss-cn-hangzhou.aliyuncs.com",
                        "oss.access_key", "ak", "oss.secret_key", "sk"),
                Map.of("cos.endpoint", "cos.ap-guangzhou.myqcloud.com",
                        "cos.access_key", "ak", "cos.secret_key", "sk"))) {
            Map<String, String> props = new HashMap<>(store);
            props.put("warehouse", "s3a://warehouse/");
            props.putAll(timeouts);
            List<FileSystemProperties> bindings = manager.bindAll(props);
            Assertions.assertEquals("HDFS", bindings.get(0).providerName());
            Map<String, String> merged = new HashMap<>();
            IcebergCatalogFactory.selectEffectiveStorages(bindings).forEach(storage ->
                    storage.toHadoopProperties().ifPresent(h -> merged.putAll(h.toHadoopConfigurationMap())));
            var configuration = IcebergCatalogFactory.buildHadoopConfiguration(props, merged);
            timeouts.forEach((key, value) -> {
                Assertions.assertEquals(value, configuration.get(key));
                Assertions.assertFalse(bindings.get(0).rawProperties().containsKey(key));
                Assertions.assertEquals(value, bindings.get(1).rawProperties().get(key));
            });
            props.put("fs.s3a.connection.request.timeout", "${unresolved}");
            Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
        }
        timeouts.forEach((key, value) -> Assertions.assertThrows(IllegalArgumentException.class,
                () -> manager.bindAll(Map.of(key, value))));
    }

    @Test
    public void testBlankXmlDoesNotSelectHdfsForS3() {
        Map<String, String> nativeS3 = Map.of("s3.region", "us-east-1", "hadoop.config.resources", "site.xml");
        for (String path : List.of("s3://bucket/out", "https://s3.us-east-1.amazonaws.com/bucket/out",
                "http://s3.us-east-1.amazonaws.com/bucket/out")) {
            Assertions.assertEquals("S3", manager.bindPrimary(nativeS3, path).providerName());
        }
        for (String empty : List.of("", "  ")) {
            Map<String, String> props = Map.of("s3.region", "us-east-1", "hadoop.config.resources", empty);
            Assertions.assertEquals("S3", manager.bindPrimary(props).providerName());
            Assertions.assertEquals("S3", manager.bindPrimary(props, "s3://bucket/out").providerName());
        }
    }

    @Test
    public void testGcsClientOptionsStayOutOfHdfsCatalogBinding() {
        Map<String, String> options = Map.of("fs.s3a.endpoint.region", "us-east-1",
                "fs.s3a.connection.ssl.enabled", "false", "fs.s3a.retry.limit", "0",
                "fs.s3a.attempts.maximum", "1", "fs.s3a.bucket.probe", "0");
        Map<String, String> props = new HashMap<>(options);
        props.putAll(Map.of("provider", "GCP", "warehouse", "gs://fixture-bucket/",
                "gs.endpoint", "http://127.0.0.1:9000", "gs.access_key", "ak", "gs.secret_key", "sk"));
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals(List.of("HDFS", "GCS"),
                bindings.stream().map(FileSystemProperties::providerName).collect(Collectors.toList()));
        Map<String, String> backend = bindings.get(0).toBackendProperties().orElseThrow().toMap();
        Assertions.assertTrue(options.keySet().stream().noneMatch(backend::containsKey));
        Assertions.assertTrue(props.entrySet().containsAll(options.entrySet()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(options));
        props.put("fs.s3a.unknown", "value");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
        props.remove("fs.s3a.unknown");
        props.put("fs.s3a.retry.limit", "${unresolved}");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }

    @Test
    public void testGcsClientOptionsStayOutOfOssHdfsBinding() {
        Map<String, String> props = new HashMap<>(Map.of("fs.oss-hdfs.support", "true",
                "oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com", "oss.access_key", "ak", "oss.secret_key", "sk",
                "fs.gcs.support", "true", "gs.endpoint", "http://127.0.0.1:9000",
                "gs.access_key", "gcs-ak", "gs.secret_key", "gcs-sk", "fs.s3a.endpoint.region", "us-east-1"));
        assertGcsClientOptionIsolated(props, "OSS_HDFS");
        // Explicit OSS-HDFS disables guessing, so the GCS endpoint alone cannot claim the option.
        props.remove("fs.gcs.support");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }

    @Test
    public void testGcsClientOptionsStayOutOfJuiceFsBinding() {
        Map<String, String> props = new HashMap<>(Map.of("fs.defaultFS", "jfs://volume",
                "iceberg.rest.uri", "http://127.0.0.1:8181", "iceberg.rest.vended-credentials-enabled", "false",
                "gs.endpoint", "http://127.0.0.1:9000", "gs.access_key", "ak", "gs.secret_key", "sk",
                "fs.s3a.endpoint.region", "us-east-1"));
        assertGcsClientOptionIsolated(props, "JFS");
        props.remove("gs.endpoint");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }

    private static void assertGcsClientOptionIsolated(Map<String, String> props, String hadoopProvider) {
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals(List.of(hadoopProvider, "GCS"),
                bindings.stream().map(FileSystemProperties::providerName).collect(Collectors.toList()));
        String key = "fs.s3a.endpoint.region";
        Assertions.assertFalse(bindings.get(0).toBackendProperties().orElseThrow().toMap().containsKey(key));
        Assertions.assertEquals("us-east-1", bindings.get(1).rawProperties().get(key));
        Assertions.assertEquals("us-east-1", props.get(key));
    }

    @Test
    public void testViewFsAndOssHdfsValidateTheirOwnCatalogDefaults() {
        Map<String, String> props = new HashMap<>(Map.of("oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com",
                "oss.access_key", "ak", "oss.secret_key", "sk", "fs.defaultFS", "viewfs://mounts",
                "oss.hdfs.fs.defaultFS", "oss://bucket"));
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals(List.of("HDFS", "OSS_HDFS"),
                bindings.stream().map(FileSystemProperties::providerName).collect(Collectors.toList()));
        Assertions.assertEquals("viewfs://mounts",
                bindings.get(0).toBackendProperties().orElseThrow().toMap().get("fs.defaultFS"));
        Assertions.assertEquals("oss://bucket",
                bindings.get(1).toBackendProperties().orElseThrow().toMap().get("fs.defaultFS"));
        props.put("oss.hdfs.fs.defaultFS", "oss://user@bucket");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
        props.put("oss.hdfs.fs.defaultFS", "oss://bucket");
        props.put("fs.defaultFS", "viewfs://user@mounts");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }

    @Test
    public void testHdfsTvfRequiresCompatibleProvider() {
        Assertions.assertEquals("JFS", StorageAdapter.ofHdfs(Map.of("fs.defaultFS", "jfs://vol"))
                .getSpiProperties().providerName());
        String path = "hdfs://ns/output_";
        Assertions.assertEquals("HDFS", StorageAdapter.ofTvfSink("hdfs", Map.of(), path)
                .getSpiProperties().providerName());
        Map<String, String> local = Map.of("fs.local.support", "true");
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> StorageAdapter.ofHdfs(local));
        Assertions.assertEquals("hdfs() requires an HDFS-compatible filesystem", error.getMessage());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> StorageAdapter.ofTvfSink("hdfs", local, path));
    }

    @Test
    public void testOssDefaultStaysWithItsCatalogProvider() {
        Map<String, String> props = new HashMap<>(Map.of("oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com",
                "oss.access_key", "ak", "oss.secret_key", "sk", "fs.defaultFS", "oss://bucket"));
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals(List.of("HDFS", "OSS_HDFS"),
                bindings.stream().map(FileSystemProperties::providerName).collect(Collectors.toList()));
        Assertions.assertFalse(bindings.get(0).toBackendProperties().orElseThrow().toMap().containsKey("fs.defaultFS"));
        Assertions.assertEquals("oss://bucket",
                bindings.get(1).toBackendProperties().orElseThrow().toMap().get("fs.defaultFS"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(Map.of("fs.defaultFS",
                "oss://bucket")));
        props.put("fs.defaultFS", "oss://user@bucket");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }

    @Test
    public void testOssOptionsStayWithTheirProviderInMixedCatalogs() {
        Map<String, String> props = Map.of("oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com",
                "oss.access_key", "ak", "oss.secret_key", "sk", "fs.oss.upload.thread.concurrency", "16");
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals(List.of("HDFS", "OSS_HDFS"),
                bindings.stream().map(FileSystemProperties::providerName).collect(Collectors.toList()));
        String key = "fs.oss.upload.thread.concurrency";
        Assertions.assertFalse(bindings.get(0).toBackendProperties().orElseThrow().toMap().containsKey(key));
        Assertions.assertEquals("16", bindings.get(1).toBackendProperties().orElseThrow().toMap().get(key));
    }

    @Test
    public void testJfsDefaultFsWithHdfsHintsBindsExactlyOnce() {
        // external_table_p0 jfs catalog shape: fs.defaultFS carries a jfs:// uri AND is itself
        // an HDFS key-hint, so JFS and HDFS guesses both fire. Legacy had ONE class for both
        // (jfs rode HdfsProperties) and produced a single instance; the plugin split must not
        // double-bind or the TypeId-keyed catalog map throws "Duplicate storage type: HDFS".
        Map<String, String> props = new HashMap<>();
        props.put("fs.defaultFS", "jfs://volume-name");
        props.put("fs.jfs.impl", "io.juicefs.JuiceFileSystem");
        props.put("hadoop.username", "hadoop");
        List<FileSystemProperties> spi = manager.bindAll(new HashMap<>(props));
        Assertions.assertEquals(1, spi.size());
        Assertions.assertEquals("JFS", spi.get(0).providerName());
    }

    @Test
    public void testNonCloudEndpointWithRegionFallsToMinioLikeFeCore() {
        // NereidsParserDigestTest regression shape: EXPORT ... WITH S3 uses placeholder
        // endpoint/region values. Legacy S3.guessIsMe short-circuits on the present endpoint
        // (not amazonaws -> no claim) WITHOUT consulting its region fallback, and MinIO — the
        // "any other S3-compatible" fallback — claims the map. The first SPI port excluded
        // MinIO whenever an s3.region key existed, so NOTHING claimed this map.
        Map<String, String> props = new HashMap<>();
        props.put("s3.endpoint", "xxxxx");
        props.put("s3.region", "xxxxx");
        FileSystemProperties spi = manager.bindPrimary(new HashMap<>(props));
        Assertions.assertEquals("MINIO", spi.providerName().toUpperCase());
        // Region present WITHOUT any endpoint alias routes S3 (legacy region fallback).
        Map<String, String> regionOnly = new HashMap<>();
        regionOnly.put("s3.region", "us-east-1");
        Assertions.assertEquals("S3", manager.bindPrimary(new HashMap<>(regionOnly)).providerName().toUpperCase());
    }

    @Test
    public void testAllFourteenProvidersLoaded() {
        List<String> names = manager.getProviders().stream()
                .map(p -> p.name().toUpperCase())
                .collect(Collectors.toList());
        for (String expected : new String[] {"HDFS", "JFS", "OSS_HDFS", "OSS", "S3", "OBS", "COS",
                "GCS", "AZURE", "MINIO", "OZONE", "BROKER", "LOCAL", "HTTP"}) {
            Assertions.assertTrue(names.contains(expected), "missing provider: " + expected + " in " + names);
        }
    }

    @Test
    public void testBareHdfsUriBindMatchesFeCore() {
        Map<String, String> props = new HashMap<>();
        props.put("uri", "hdfs://ns1/warehouse/t");
        FileSystemProperties spi = manager.bindPrimary(props);
        Assertions.assertEquals("HDFS", spi.providerName());

        // frozen legacy-shaped backend keys (formerly asserted against the fe-core oracle)
        Map<String, String> backend = spi.toBackendProperties().orElseThrow().toMap();
        Assertions.assertEquals("hdfs://ns1", backend.get("fs.defaultFS"));
        Assertions.assertEquals("true", backend.get("ipc.client.fallback-to-simple-auth-allowed"));
        Assertions.assertEquals("simple", backend.get("hdfs.security.authentication"));
    }

    @Test
    public void testHdfsKerberosBindMatchesFeCore() {
        Map<String, String> props = new HashMap<>();
        props.put("fs.hdfs.support", "true");
        props.put("uri", "hdfs://nameservice1/path/f.orc");
        props.put("hdfs.authentication.type", "kerberos");
        props.put("hadoop.kerberos.principal", "doris/_HOST@EXAMPLE.COM");
        props.put("hadoop.kerberos.keytab", "/etc/doris/doris.keytab");

        FileSystemProperties spi = manager.bindPrimary(props);
        Assertions.assertEquals("HDFS", spi.providerName());
        Assertions.assertTrue(spi.toHadoopProperties().orElseThrow().isKerberos());

        // frozen legacy-shaped kerberos backend keys
        Map<String, String> backend = spi.toBackendProperties().orElseThrow().toMap();
        Assertions.assertEquals("kerberos", backend.get("hdfs.security.authentication"));
        Assertions.assertEquals("kerberos", backend.get("hadoop.security.authentication"));
        Assertions.assertEquals("doris/_HOST@EXAMPLE.COM", backend.get("hadoop.kerberos.principal"));
        Assertions.assertEquals("/etc/doris/doris.keytab", backend.get("hadoop.kerberos.keytab"));
    }

    @Test
    public void testExplicitOssSupportSuppressesGuessAndFallback() {
        // 2.3-④ acceptance: with fs.oss.support=true, the ambiguous s3.region key must NOT
        // pull in S3, and no default HDFS is added — exactly one OSS binding, matching fe-core.
        Map<String, String> props = new HashMap<>();
        props.put("fs.oss.support", "true");
        props.put("oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        props.put("oss.access_key", "myAk");
        props.put("oss.secret_key", "mySk");
        props.put("s3.region", "cn-hangzhou");

        List<FileSystemProperties> spiAll = manager.bindAll(props);
        Assertions.assertEquals(1, spiAll.size());
        Assertions.assertEquals("OSS", spiAll.get(0).providerName());
    }

    @Test
    public void testAmbiguousDoubleHitMatchesFeCore() {
        // Without the explicit flag the same map double-hits OSS (aliyuncs endpoint) and S3
        // (s3.region), plus the default HDFS fallback at index 0 — mirroring fe-core exactly.
        Map<String, String> props = new HashMap<>();
        props.put("oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
        props.put("oss.access_key", "myAk");
        props.put("oss.secret_key", "mySk");
        props.put("s3.region", "cn-hangzhou");

        List<FileSystemProperties> spiAll = manager.bindAll(props);
        Assertions.assertEquals(3, spiAll.size());
        Assertions.assertEquals("HDFS", spiAll.get(0).providerName());
        Assertions.assertEquals("OSS", spiAll.get(1).providerName());
        Assertions.assertEquals("S3", spiAll.get(2).providerName());
    }

    @Test
    public void testOssHdfsWinsOverOssAndStaysExclusive() {
        Map<String, String> props = new HashMap<>();
        props.put("oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com");
        props.put("oss.access_key", "myAk");
        props.put("oss.secret_key", "mySk");
        FileSystemProperties spi = manager.bindPrimary(props);
        Assertions.assertEquals("OSS_HDFS", spi.providerName());

        List<FileSystemProperties> all = manager.bindAll(props);
        Assertions.assertTrue(all.stream().noneMatch(p -> "OSS".equals(p.providerName())),
                "OSS must stay mutually exclusive with OSS_HDFS");
    }

    @Test
    public void testJfsUriRoutesToJfsPluginWithFeCoreDefaultFs() {
        // fe-core rides jfs:// on HdfsProperties; the plugin split routes it to the JFS
        // provider. The load-bearing derivation (fs.defaultFS) must match fe-core's.
        Map<String, String> props = new HashMap<>();
        props.put("uri", "jfs://myjfs/warehouse/t");
        FileSystemProperties spi = manager.bindPrimary(props);
        Assertions.assertEquals("JFS", spi.providerName());
        // load-bearing derivation frozen: fs.defaultFS comes from the jfs uri authority
        Assertions.assertEquals("jfs://myjfs",
                spi.toBackendProperties().orElseThrow().toMap().get("fs.defaultFS"));
    }

    @Test
    public void testOzoneExplicitOnly() {
        Map<String, String> props = new HashMap<>();
        props.put("fs.ozone.support", "true");
        props.put("ozone.endpoint", "http://127.0.0.1:9878");
        props.put("ozone.access_key", "myAk");
        props.put("ozone.secret_key", "mySk");
        Assertions.assertEquals("OZONE", manager.bindPrimary(props).providerName());
    }

    @Test
    public void testEmptyPropsPrimaryThrowsAndAllYieldsHdfsFallback() {
        Assertions.assertThrows(StoragePropertiesException.class,
                () -> manager.bindPrimary(new HashMap<>()));

        List<FileSystemProperties> spiAll = manager.bindAll(new HashMap<>());
        Assertions.assertEquals(1, spiAll.size());
        Assertions.assertEquals("HDFS", spiAll.get(0).providerName());
    }

    @Test
    public void testEveryTypeBindableViaPrimary() {
        // Phase A exit condition: all 14 fe-core storage types constructible through the
        // registry from raw user props (Broker/Local/HTTP included).
        Assertions.assertEquals("BROKER", manager.bindPrimary(
                ParityMaps.of("broker.name", "b1")).providerName());
        Assertions.assertEquals("LOCAL", manager.bindPrimary(
                ParityMaps.of("file_path", "/tmp/x.csv")).providerName());
        Assertions.assertEquals("HTTP", manager.bindPrimary(
                ParityMaps.of("fs.http.support", "true", "uri", "https://example.com/f.csv")).providerName());
        Assertions.assertEquals("GCS", manager.bindPrimary(
                ParityMaps.of("gs.endpoint", "https://storage.googleapis.com",
                        "gs.access_key", "ak", "gs.secret_key", "sk")).providerName());
        Assertions.assertEquals("MINIO", manager.bindPrimary(
                ParityMaps.of("minio.endpoint", "http://127.0.0.1:9000",
                        "minio.access_key", "ak", "minio.secret_key", "sk")).providerName());
        Assertions.assertEquals("OBS", manager.bindPrimary(
                ParityMaps.of("obs.endpoint", "obs.cn-north-4.myhuaweicloud.com",
                        "obs.access_key", "ak", "obs.secret_key", "sk")).providerName());
        Assertions.assertEquals("COS", manager.bindPrimary(
                ParityMaps.of("cos.endpoint", "cos.ap-guangzhou.myqcloud.com",
                        "cos.access_key", "ak", "cos.secret_key", "sk")).providerName());
        Assertions.assertEquals("AZURE", manager.bindPrimary(
                ParityMaps.of("provider", "azure", "azure.account_name", "acc",
                        "azure.account_key", "key", "container", "c")).providerName());
        Assertions.assertEquals("S3", manager.bindPrimary(
                ParityMaps.of("s3.endpoint", "https://s3.us-east-1.amazonaws.com",
                        "s3.access_key", "ak", "s3.secret_key", "sk")).providerName());
    }

    @ParameterizedTest
    @CsvSource({"gs,storage.googleapis.com,GCS", "cos,cos.ap-guangzhou.myqcloud.com,COS",
            "oss,oss-cn-hangzhou.aliyuncs.com,OSS"})
    public void testSharedXmlKeepsNativeProvider(String scheme, String endpoint, String provider) {
        Map<String, String> props = new HashMap<>(Map.of("uri", scheme + "://bucket/data",
                scheme + ".endpoint", "https://" + endpoint, scheme + ".access_key", "ak",
                scheme + ".secret_key", "sk"));
        Assertions.assertEquals(provider, manager.bindPrimary(props).providerName());
        props.put("hadoop.config.resources", "site.xml");
        Assertions.assertEquals(provider, manager.bindPrimary(props).providerName());
    }

    @ParameterizedTest
    @CsvSource({"fs.azure.readaheadqueue.depth,8", "fs.azure.read.request.size,8388608",
            "fs.azure.read.readahead.blocksize,8388608"})
    public void testAzureReadOptionsStayWithAzure(String key, String value) throws Exception {
        Map<String, String> props = new HashMap<>(Map.of("azure.endpoint", "https://acct.blob.core.windows.net",
                "azure.account_name", "acct", "azure.account_key", "key", key, value));
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals(List.of("HDFS", "AZURE"),
                bindings.stream().map(FileSystemProperties::providerName).collect(Collectors.toList()));
        Assertions.assertFalse(bindings.get(0).rawProperties().containsKey(key));
        Map<String, String> azure = bindings.get(1).toHadoopProperties().orElseThrow().toHadoopConfigurationMap();
        Assertions.assertEquals(value, azure.get(key));
        Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(props, azure);
        Assertions.assertEquals(Integer.parseInt(value), conf.getInt(key, -1));
        if ("fs.azure.read.readahead.blocksize".equals(key)) {
            Assertions.assertEquals(Integer.parseInt(value),
                    new AbfsConfiguration(conf, "acct.dfs.core.windows.net").getReadAheadBlockSize());
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(Map.of(key, value)));
        props.put(key, "${unresolved}");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }

    @Test
    public void testAzureGovCloudDfsEndpointBindsAzureNotMinio() {
        // The Azure claim is host-suffix based over the LIVE Config.azure_blob_host_suffixes
        // list (injected into the guess probe view); MinIO — the "any other S3-compatible"
        // fallback — must consult the same predicate. A US-Government dfs endpoint therefore
        // yields exactly one AZURE binding (plus the default-HDFS fallback at index 0) and
        // never a parallel MINIO binding.
        Map<String, String> props = ParityMaps.of(
                "s3.endpoint", "https://acct.dfs.core.usgovcloudapi.net",
                "s3.access_key", "ak",
                "s3.secret_key", "sk");

        List<FileSystemProperties> all = manager.bindAll(new HashMap<>(props));
        Assertions.assertEquals(1,
                all.stream().filter(p -> "AZURE".equalsIgnoreCase(p.providerName())).count(),
                "exactly one AZURE binding expected: " + all);
        Assertions.assertTrue(
                all.stream().noneMatch(p -> "MINIO".equalsIgnoreCase(p.providerName())),
                "MinIO must yield to the Azure host-suffix claim: " + all);

        Assertions.assertEquals("AZURE", manager.bindPrimary(new HashMap<>(props)).providerName());
    }

    /** Tiny varargs map builder to keep the exit-gate cases readable. */
    private static final class ParityMaps {
        static Map<String, String> of(String... kv) {
            Map<String, String> m = new HashMap<>();
            for (int i = 0; i < kv.length; i += 2) {
                m.put(kv[i], kv[i + 1]);
            }
            return m;
        }
    }

    @Test
    public void testOssHdfsKeepsOnlyItsOwnOptionsAlongsideViewFsOrJuiceFs() {
        Map<String, String> props = new HashMap<>(Map.of("oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com",
                "oss.access_key", "ak", "oss.secret_key", "sk", "fs.defaultFS", "viewfs://mounts"));
        List<FileSystemProperties> bindings = manager.bindAll(props);
        Assertions.assertEquals("viewfs://mounts", bindings.get(0).matchedProperties().get("fs.defaultFS"));
        Assertions.assertFalse(bindings.get(1).matchedProperties().containsKey("fs.defaultFS"));

        props.put("fs.defaultFS", "jfs://volume");
        props.put("fs.jfs.impl", "io.juicefs.JuiceFileSystem");
        props.put("fs.AbstractFileSystem.jfs.impl", "io.juicefs.JuiceFS");
        props.put("juicefs.volume.meta", "redis://localhost:6379/0");
        props.put("oss.hdfs.fs.defaultFS", "oss://bucket");
        bindings = manager.bindAll(props);
        Assertions.assertEquals("JFS", bindings.get(0).providerName());
        Assertions.assertEquals("redis://localhost:6379/0", bindings.get(0).matchedProperties().get("juicefs.volume.meta"));
        Assertions.assertEquals("OSS_HDFS", bindings.get(1).providerName());
        Assertions.assertFalse(bindings.get(1).rawProperties().containsKey("juicefs.volume.meta"));
        props.put("juicefs.volume.unlisted", "unused");
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.bindAll(props));
    }
}
