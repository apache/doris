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

package org.apache.doris.datasource.scan;

import org.apache.doris.analysis.Expr;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.iceberg.IcebergCatalogOps;
import org.apache.doris.connector.iceberg.IcebergCatalogProperties;
import org.apache.doris.connector.iceberg.IcebergScanPlanProvider;
import org.apache.doris.connector.iceberg.IcebergTableHandle;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ScanNodePropertiesResult;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.filesystem.hdfs.properties.HdfsProperties;
import org.apache.doris.filesystem.s3.S3FileSystemProperties;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.THdfsParams;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Pins the limit, residual-filter and count-only facts published by the generic scan node.
 *
 * <p>WHY they exist: a connector that can ask its source to stop early needs both, and it must not have to be
 * recognized by the engine to get them. Until this pair existed, the generic node made that decision itself by
 * matching one connector's file-format string — the exact pattern this node's own rule text forbids.</p>
 *
 * <p>WHY the values are stringly typed: they ride the same {@code Map<String, String>} property table the
 * connector already receives, which is what lets the fact be added without changing an SPI signature.</p>
 *
 * <p>The real early-parameter hook must preserve predicates for split planning while reporting
 * the final residual-filter state. Destructive pruning happens only after planning.</p>
 */
public class PluginDrivenScanNodePushdownFactsTest {

    private static Map<String, String> facts(long limit, boolean allPushed) {
        Map<String, String> props = new HashMap<>();
        PluginDrivenScanNode.injectPushdownFacts(props, limit, allPushed, false);
        return props;
    }

    @Test
    public void earlyParamsRetainPredicatesForSplitPlanning() throws Exception {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Connector connector = Mockito.mock(Connector.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(connector.getScanPlanProvider(handle)).thenReturn(provider);
        Deencapsulation.setField(node, "connector", connector);
        Deencapsulation.setField(node, "currentHandle", handle);
        Map<String, String> properties = new HashMap<>();
        Deencapsulation.setField(node, "scanNodeProperties", properties);
        Deencapsulation.setField(node, "cachedPropertiesResult",
                ScanNodePropertiesResult.withPushdownTracking(properties, Set.of()));
        Expr predicate = Mockito.mock(Expr.class);
        List<Expr> planningPredicates = new ArrayList<>(List.of(predicate));
        Deencapsulation.setField(node, "conjuncts", planningPredicates);
        node.params = new TFileScanRangeParams();
        Mockito.doReturn(TFileFormatType.FORMAT_LANCE).when(node).getFileFormatType();
        Mockito.doAnswer(invocation -> {
            Map<String, String> published = invocation.getArgument(1);
            Assertions.assertEquals("true", published.get(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED));
            Assertions.assertEquals(List.of(predicate), planningPredicates);
            return null;
        }).when(provider).populateScanLevelParams(Mockito.any(), Mockito.any());
        node.prepareScanRangeParams(Map.of());
        Assertions.assertEquals(List.of(predicate), planningPredicates);
        Deencapsulation.invoke(node, "pruneConjunctsFromNodeProperties");
        Assertions.assertTrue(planningPredicates.isEmpty());
    }

    private static PluginDrivenScanNode nativeNode(ConnectorScanPlanProvider provider, ConnectorTableHandle handle,
            Map<String, String> properties) throws Exception {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getScanPlanProvider(handle)).thenReturn(provider);
        Deencapsulation.setField(node, "connector", connector);
        Deencapsulation.setField(node, "currentHandle", handle);
        Deencapsulation.setField(node, "scanNodeProperties", properties);
        Deencapsulation.setField(node, "conjuncts", new ArrayList<Expr>());
        node.params = new TFileScanRangeParams();
        return node;
    }

    private static String parquetIdentity(Map<String, String> properties, Map<String, String> overrides)
            throws Exception {
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        PluginDrivenScanNode node = nativeNode(provider, Mockito.mock(ConnectorTableHandle.class), properties);
        Mockito.doReturn(TFileFormatType.FORMAT_PARQUET).when(node).getFileFormatType();
        Mockito.doAnswer(invocation -> {
            TFileScanRangeParams params = invocation.getArgument(0);
            overrides.forEach(params::putToProperties);
            return null;
        }).when(provider).populateScanLevelParams(Mockito.any(), Mockito.any());
        node.prepareScanRangeParams(node.getLocationProperties());
        return node.params.getProperties().get("doris.fs.cache.key");
    }

    @Test
    public void nativeParquetFingerprintUsesEffectiveStorageSettings() throws Exception {
        Map<String, String> storage = Map.of("location.AWS_ENDPOINT", "ok.example",
                "location.AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        String identity = parquetIdentity(storage, Map.of());
        // The native reader exercises the same anonymous S3 parameters on a miss and a hit.
        Assertions.assertEquals("a5627b938942abcdb61eaf2b4e1618ea", identity);
        Assertions.assertEquals(identity, parquetIdentity(storage, Map.of("reader.setting", "schema")));
        Assertions.assertNotEquals(identity, parquetIdentity(storage, Map.of("AWS_ENDPOINT", "other.example")));
        Assertions.assertNotEquals(identity,
                parquetIdentity(storage, Map.of("AWS_CREDENTIALS_PROVIDER_TYPE", "DEFAULT")));
        Map<String, String> catalog = new HashMap<>(storage);
        catalog.put("location.AWS_CREDENTIALS_PROVIDER_TYPE", "SIMPLE");
        catalog.put("location.AWS_ACCESS_KEY", "first");
        catalog.put("location.AWS_SECRET_KEY", "placeholder");
        String original = parquetIdentity(catalog, Map.of());
        String rotated = parquetIdentity(catalog, Map.of("AWS_ACCESS_KEY", "second"));
        Assertions.assertNotEquals(original, rotated);
        catalog.put("location.AWS_ACCESS_KEY", "second");
        Assertions.assertEquals(rotated, parquetIdentity(catalog, Map.of()));
        Assertions.assertEquals(identity, parquetIdentity(storage, Map.of("doris.fs.cache.key", "stale")));
        Assertions.assertNull(parquetIdentity(Map.of("location.hadoop.setting", "hdfs"), Map.of()));
    }

    @ParameterizedTest
    @EnumSource(value = TFileFormatType.class, names = {"FORMAT_AVRO", "FORMAT_PARQUET_PME",
            "FORMAT_AVRO_ENCRYPTED", "FORMAT_ORC_ENCRYPTED_DELETES"})
    public void nativeConnectorParamsPublishBothTransportsBeforeTheFirstRange(TFileFormatType format)
            throws Exception {
        for (TFileType first : List.of(TFileType.FILE_HDFS, TFileType.FILE_S3)) {
            ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
            PluginDrivenScanNode node = nativeNode(provider, Mockito.mock(ConnectorTableHandle.class), Map.of());
            Mockito.doReturn(format).when(node).getFileFormatType();
            Map<String, String> storage = new HashMap<>(Map.of(
                    "AWS_ACCESS_KEY", "example-access",
                    "AWS_SECRET_KEY", "example-secret", "AWS_TOKEN", "example-token",
                    "fs.s3a.access.key", "example-alias",
                    "fs.defaultFS", "hdfs://warehouse", "hadoop.username", "reader"));
            for (String alias : List.of("s3a.access.key", "cos.secret_key", "OBS.secret_key", "oss.access_key",
                    "gs.credential_provider_type", "gs.impersonation_service_account")) {
                storage.put(alias, "example-alias");
            }
            Map<String, String> expectedHadoopConf = Map.of("dfs.nameservices", "warehouse",
                    "fs.oss.impl", "example", "oss.hdfs.enabled", "true",
                    "fs.gs.impl", "example", "fs.azure.impl", "example");
            storage.putAll(expectedHadoopConf);
            Mockito.doAnswer(invocation -> {
                TFileScanRangeParams params = invocation.getArgument(0);
                params.putToProperties("reader.setting", "schema");
                return null;
            }).when(provider).populateScanLevelParams(Mockito.any(), Mockito.any());
            node.prepareScanRangeParams(storage);
            Assertions.assertTrue(node.params.isSetHdfsParams());
            Assertions.assertTrue(node.params.getProperties().entrySet().containsAll(storage.entrySet()));
            Assertions.assertEquals("schema", node.params.getProperties().get("reader.setting"));
            THdfsParams publishedHdfs = node.params.getHdfsParams().deepCopy();
            Assertions.assertEquals("hdfs://warehouse", publishedHdfs.getFsName());
            Assertions.assertEquals("reader", publishedHdfs.getUser());
            Map<String, String> actualHadoopConf = new HashMap<>();
            publishedHdfs.getHdfsConf().forEach(entry -> actualHadoopConf.put(entry.getKey(), entry.getValue()));
            Assertions.assertEquals(expectedHadoopConf, actualHadoopConf);
            Map<String, String> publishedProperties = Map.copyOf(node.params.getProperties());
            Method setStorage = FileQueryScanNode.class.getDeclaredMethod("setLocationPropertiesIfNecessary",
                    Backend.class, TFileType.class, Map.class);
            setStorage.setAccessible(true);
            setStorage.invoke(node, null, first, storage);
            Assertions.assertEquals(publishedHdfs, node.params.getHdfsParams());
            Assertions.assertEquals(publishedProperties, node.params.getProperties());
            setStorage.invoke(node, null,
                    first == TFileType.FILE_HDFS ? TFileType.FILE_S3 : TFileType.FILE_HDFS, storage);
            Assertions.assertEquals(publishedHdfs, node.params.getHdfsParams());
            Assertions.assertEquals(publishedProperties, node.params.getProperties());
        }
    }

    @Test
    public void protectedIcebergPlanPublishesHdfsDeleteSettingsWithOnlyS3Data() throws Exception {
        try (InMemoryCatalog catalog = new InMemoryCatalog()) {
            catalog.initialize("test", Map.of());
            catalog.createNamespace(Namespace.of("db"));
            Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
            Table table = catalog.createTable(TableIdentifier.of("db", "tbl"), schema,
                    PartitionSpec.unpartitioned(), null, Map.of("format-version", "3"));
            String data = "s3://bucket/data.parquet";
            String delete = "hdfs://warehouse/delete.parquet";
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(data)
                    .withFileSizeInBytes(128).withRecordCount(10).build()).commit();
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(1)
                    .withPath(delete).withFileSizeInBytes(64).withRecordCount(1).build()).commit();

            // A protected table can contain plaintext files. Planning these needs no key service.
            TableOperations operations = Mockito.spy(((BaseTable) table).operations());
            Mockito.doReturn(Mockito.mock(StandardEncryptionManager.class)).when(operations).encryption();
            IcebergCatalogOps ops = Mockito.mock(IcebergCatalogOps.class);
            Mockito.when(ops.loadTable("db", "tbl")).thenReturn(new BaseTable(operations, table.name()));
            HdfsProperties hdfs = new HdfsProperties(Map.of("dfs.nameservices", "warehouse",
                    "dfs.ha.namenodes.warehouse", "a,b", "dfs.namenode.rpc-address.warehouse.a", "a.example:8020",
                    "dfs.namenode.rpc-address.warehouse.b", "b.example:8020",
                    "dfs.client.failover.proxy.provider.warehouse", "org.apache.hadoop.hdfs.server.namenode.ha."
                            + "ConfiguredFailoverProxyProvider"));
            hdfs.initNormalizeAndCheckProps();
            ConnectorStorageContext storage = Mockito.mock(ConnectorStorageContext.class, Mockito.CALLS_REAL_METHODS);
            Mockito.when(storage.supportsNativeFileEncryption()).thenReturn(true);
            Mockito.when(storage.getStorageProperties()).thenReturn(List.of(hdfs, S3FileSystemProperties.of(
                    Map.of("s3.endpoint", "s3.example", "s3.region", "us-east-1", "s3.credentials_provider_type",
                            "ANONYMOUS"))));
            ConnectorContext context = Mockito.mock(ConnectorContext.class, Mockito.CALLS_REAL_METHODS);
            Mockito.doReturn(storage).when(context).getStorageContext();
            Mockito.when(context.getConnectorConfig()).thenReturn(Map.of("enable_encryption_read", "true"));
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")), ops, context);
            IcebergTableHandle handle = new IcebergTableHandle("db", "tbl");
            PluginDrivenScanNode node = nativeNode(provider, handle,
                    provider.getScanNodeProperties(null, handle, List.of(), Optional.empty()));
            Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET_PME, node.getFileFormatType());
            node.prepareScanRangeParams(node.getLocationProperties());
            Assertions.assertTrue(node.params.isSetHdfsParams());
            Assertions.assertTrue(node.params.getHdfsParams().getHdfsConf().stream()
                    .anyMatch(conf -> "dfs.nameservices".equals(conf.getKey()) && "warehouse".equals(conf.getValue())));
            Assertions.assertEquals("s3.example", node.params.getProperties().get("AWS_ENDPOINT"));
            Assertions.assertTrue(node.params.getHdfsParams().getHdfsConf().stream()
                    .noneMatch(conf -> conf.getKey().startsWith("AWS_")));

            var ranges = provider.planScan(null, ConnectorScanRequest.builder(handle, List.of()).build());
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals(Optional.of(data), ranges.get(0).getPath());
            TTableFormatFileDesc desc = new TTableFormatFileDesc();
            ranges.get(0).populateRangeParams(desc, new TFileRangeDesc());
            Assertions.assertEquals(delete, desc.getIcebergParams().getDeleteFiles().get(0).getPath());
        }
    }

    @Test
    public void distinguishesCountOnlyCarriersFromOrdinaryValueReads() {
        for (boolean countOnly : List.of(false, true)) {
            Map<String, String> properties = new HashMap<>();
            PluginDrivenScanNode.injectPushdownFacts(properties, -1, true, countOnly);
            Assertions.assertEquals(Boolean.toString(countOnly),
                    properties.get(ScanNodePropertyKeys.SYNTHETIC_COUNT_STAR_ONLY));
        }
    }

    @Test
    public void publishesTheLimitAndTheAllPushedFlag() {
        Map<String, String> props = facts(5L, true);
        Assertions.assertEquals("5", props.get(ScanNodePropertyKeys.SYNTHETIC_PUSHDOWN_LIMIT));
        Assertions.assertEquals("true", props.get(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED));
    }

    @Test
    public void publishesTheAbsentLimitAsANonPositiveValue() {
        // No LIMIT in the query is -1 on the node. A connector reads "not positive" as "no limit"; emitting
        // nothing at all would be indistinguishable from an old engine that never set the key.
        Assertions.assertEquals("-1", facts(-1L, true).get(ScanNodePropertyKeys.SYNTHETIC_PUSHDOWN_LIMIT));
    }

    @Test
    public void publishesFalseWhenFilteringRemains() {
        // The correctness-carrying half: a connector that stops its source early while the engine still has
        // conjuncts to apply loses rows.
        Assertions.assertEquals("false", facts(5L, false).get(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED));
    }

    @Test
    public void keysAreTheSharedContractNotLocalLiterals() {
        // Both sides reference these constants from the public module; the literals are pinned here so a
        // rename that misses one side is caught in this repo rather than by a connector silently reading null.
        Assertions.assertEquals("__pushdown_limit", ScanNodePropertyKeys.SYNTHETIC_PUSHDOWN_LIMIT);
        Assertions.assertEquals("__all_conjuncts_pushed", ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED);
        Assertions.assertEquals("__count_star_only", ScanNodePropertyKeys.SYNTHETIC_COUNT_STAR_ONLY);
    }
}
