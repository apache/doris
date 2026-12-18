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

package org.apache.doris.connector.hudi;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ResolvedStorage;
import org.apache.doris.filesystem.FileSystemType;
import org.apache.doris.filesystem.properties.HadoopStorageProperties;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Tests the BE-facing surface for hudi tables:
 * <ul>
 *   <li>{@code buildTableDescriptor} -> TTableType.HIVE_TABLE + THiveTable (legacy hudi rode HIVE_TABLE; without
 *       this the SPI default null degrades BE to a generic SchemaTableDescriptor).</li>
 *   <li>{@code getScanNodeProperties} storage -> BE-canonical creds (for the native FILE_S3 reader) + the
 *       hadoop-format passthrough (for the Hudi JNI reader), the legacy getLocationProperties dual merge.</li>
 * </ul>
 */
public class HudiBackendDescriptorTest {

    @Test
    public void buildTableDescriptorIsHiveTable() {
        HudiConnectorMetadata md = new HudiConnectorMetadata(null, HudiTestProperties.minimal(),
                new DirectHudiMetaClientExecutor());

        TTableDescriptor desc = md.buildTableDescriptor(null, 7L, "t", "db", "t", 3, 100L);

        Assertions.assertEquals(TTableType.HIVE_TABLE, desc.getTableType(),
                "legacy hudi rides HIVE_TABLE; a SCHEMA_TABLE default would build the wrong BE descriptor");
        Assertions.assertNotNull(desc.getHiveTable(), "the HIVE_TABLE descriptor must carry a THiveTable");
        Assertions.assertEquals("db", desc.getHiveTable().getDbName());
        Assertions.assertEquals("t", desc.getHiveTable().getTableName());
    }

    @Test
    public void scanNodePropertiesEmitsCanonicalCredsAndHadoopPassthrough() {
        // A private-bucket read needs BOTH: BE-canonical AWS_* (native FILE_S3 reader) from the context hook, and
        // the hadoop fs.s3a.* passthrough (Hudi JNI reader). The old code emitted only the raw passthrough, so the
        // native reader had no usable creds (403).
        Map<String, String> catalogProps = new HashMap<>();
        catalogProps.put("fs.s3a.access.key", "hadoopAK");
        HudiScanPlanProvider provider = new HudiScanPlanProvider(
                catalogProps, contextWithBackendProps(Collections.singletonMap("AWS_ACCESS_KEY", "canonAK")));

        Map<String, String> result = provider.getScanNodeProperties(
                null, new HudiTableHandle("db", "t", "s3://b/t", "COPY_ON_WRITE"),
                Collections.emptyList(), Optional.empty());

        Assertions.assertEquals("canonAK", result.get("location.AWS_ACCESS_KEY"),
                "BE-canonical creds must be emitted for the native reader");
        Assertions.assertEquals("hadoopAK", result.get("location.fs.s3a.access.key"),
                "the hadoop passthrough must be emitted for the JNI reader");
    }

    @Test
    public void scanNodePropertiesWithoutContextStillEmitsHadoopPassthrough() {
        // Offline / credential-less warehouse: no context -> no canonical overlay, but the hadoop passthrough
        // still flows (so a public bucket / HDFS still reads).
        Map<String, String> catalogProps = new HashMap<>();
        catalogProps.put("fs.s3a.access.key", "hadoopAK");
        HudiScanPlanProvider provider = new HudiScanPlanProvider(catalogProps, null);

        Map<String, String> result = provider.getScanNodeProperties(
                null, new HudiTableHandle("db", "t", "s3://b/t", "COPY_ON_WRITE"),
                Collections.emptyList(), Optional.empty());

        Assertions.assertFalse(result.containsKey("location.AWS_ACCESS_KEY"),
                "no context must not synthesize canonical creds");
        Assertions.assertEquals("hadoopAK", result.get("location.fs.s3a.access.key"));
    }

    @Test
    public void scanNodePropertiesEmitsTranslatedFsS3aFromTypedStorageForJniReader() {
        // The real failing scenario (FIX-hudi-s3a-jni-creds): the catalog carries Doris s3. aliases
        // (s3.access_key/...), NOT inline fs.s3a.* keys. The Hudi JNI reader's S3AFileSystem reads ONLY fs.s3a.*,
        // so getScanNodeProperties must emit the TRANSLATED fs.s3a.* from the context's typed StorageProperties
        // (storageHadoopConfig). Without it the JNI scanner throws NoAuthWithAWSException. Kills a mutation that
        // drops the storageHadoopConfig emission (the pre-fix behavior: only s3. aliases were emitted, useless to
        // S3AFileSystem).
        Map<String, String> catalogProps = new HashMap<>();  // s3. aliases only; NO inline fs.s3a.* key
        catalogProps.put("s3.access_key", "aliasAK");
        HudiScanPlanProvider provider = new HudiScanPlanProvider(catalogProps,
                contextWithHadoopStorage(Collections.singletonMap("fs.s3a.access.key", "translatedAK")));

        Map<String, String> result = provider.getScanNodeProperties(
                null, new HudiTableHandle("db", "t", "s3a://b/t", "COPY_ON_WRITE"),
                Collections.emptyList(), Optional.empty());

        Assertions.assertEquals("translatedAK", result.get("location.fs.s3a.access.key"),
                "translated fs.s3a.* from the catalog's typed StorageProperties must be emitted for the JNI reader");
    }

    @Test
    public void adjustFileCompressTypeRemapsLz4FrameLikeLegacyInheritance() {
        // Legacy HudiScanNode extended HiveScanNode and INHERITED its LZ4FRAME -> LZ4BLOCK remap (hadoop writes
        // .lz4 as the LZ4 block codec). The new HudiScanPlanProvider does not extend the hive provider, so it
        // re-declares the remap to preserve that inherited behavior rather than assuming "hudi never emits .lz4".
        HudiScanPlanProvider provider = new HudiScanPlanProvider(Collections.emptyMap(), null);
        Assertions.assertEquals(TFileCompressType.LZ4BLOCK,
                provider.adjustFileCompressType(TFileCompressType.LZ4FRAME));
        Assertions.assertEquals(TFileCompressType.GZ,
                provider.adjustFileCompressType(TFileCompressType.GZ));
        Assertions.assertEquals(TFileCompressType.PLAIN,
                provider.adjustFileCompressType(TFileCompressType.PLAIN));
    }

    private static ConnectorContext contextWithBackendProps(Map<String, String> backendProps) {
        ConnectorStorageContext storage = new ConnectorStorageContext() {
            @Override
            public Map<String, String> getBackendStorageProperties() {
                return backendProps;
            }
        };
        return withStorage(storage);
    }

    @Test
    public void scanResolvesBothReadersUsingTheOriginalTablePath() {
        ConnectorStorageContext storage = new ConnectorStorageContext() {
            @Override
            public Optional<ResolvedStorage> resolveStorage(String location) {
                Assertions.assertEquals("cosn://bucket/db/t", location);
                return Optional.of(new ResolvedStorage("COS", location,
                        Map.of("fs.s3a.access.key", "cos"),
                        Map.of("AWS_ACCESS_KEY", "cos"), path -> path));
            }

            @Override
            public Map<String, String> getBackendStorageProperties() {
                return Map.of("AWS_ACCESS_KEY", "oss", "AWS_TOKEN", "other");
            }
        };
        Assertions.assertEquals("cos", HudiScanPlanProvider.buildHadoopConf(
                storage, Map.of(), "cosn://bucket/db/t").get("fs.s3a.access.key"));
        HudiScanPlanProvider provider = new HudiScanPlanProvider(
                Map.of("oss.secret_key", "other", "fs.s3a.connection.maximum", "30"), withStorage(storage));
        Map<String, String> result = provider.getScanNodeProperties(null,
                new HudiTableHandle("db", "t", "cosn://bucket/db/t", "COPY_ON_WRITE"),
                Collections.emptyList(), Optional.empty());
        Assertions.assertEquals("cos", result.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("cos", result.get("location.fs.s3a.access.key"));
        Assertions.assertFalse(result.containsKey("location.AWS_TOKEN"));
        Assertions.assertFalse(result.containsKey("location.oss.secret_key"));
        Assertions.assertEquals("30", result.get("location.fs.s3a.connection.maximum"));
    }

    private static ConnectorContext withStorage(ConnectorStorageContext storage) {
        return new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "c";
            }

            @Override
            public long getCatalogId() {
                return 0;
            }

            @Override
            public ConnectorStorageContext getStorageContext() {
                return storage;
            }
        };
    }

    /** A context whose typed StorageProperties translate to the given Hadoop config (fs.s3a.* etc). */
    private static ConnectorContext contextWithHadoopStorage(Map<String, String> hadoopConf) {
        StorageProperties sp = new StorageProperties() {
            @Override
            public String providerName() {
                return "s3";
            }

            @Override
            public StorageKind kind() {
                return null;
            }

            @Override
            public FileSystemType type() {
                return null;
            }

            @Override
            public Map<String, String> rawProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> matchedProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Optional<HadoopStorageProperties> toHadoopProperties() {
                return Optional.of(() -> hadoopConf);
            }
        };
        ConnectorStorageContext storage = new ConnectorStorageContext() {
            @Override
            public List<StorageProperties> getStorageProperties() {
                return Collections.singletonList(sp);
            }
        };
        return withStorage(storage);
    }

    @Test
    public void beFileCacheAdmissionAppliesToHudiTables() {
        // Hudi tables live in an HMS catalog, so they used to inherit BE file-cache admission governance from
        // the catalog type name "hms". Now the serving connector declares it, and the heterogeneous gateway
        // routes a hudi table to THIS provider — so without this declaration hudi tables would silently drop
        // out of the user's admission rules. MUTATION: return false here -> red.
        Assertions.assertTrue(new HudiScanPlanProvider(new HashMap<>(), null).supportsFileCache());
    }

    @Test
    public void doesNotUseHiveParquetInt96TimeZone() {
        Assertions.assertFalse(
                new HudiScanPlanProvider(new HashMap<>(), null).usesHiveParquetInt96TimeZone());
    }

}
