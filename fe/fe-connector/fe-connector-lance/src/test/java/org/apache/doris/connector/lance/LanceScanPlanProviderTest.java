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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.NamedColumnHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorLike;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ScanNodePropertiesResult;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TLanceFileDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.lance.index.IndexType;
import org.lance.index.scalar.ZoneStats;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Split planning and the scan-level parameters, from metadata a statement has already read. The catalog
 * client refuses to open, so any path that would read the dataset again fails the test.
 */
class LanceScanPlanProviderTest {

    private static final String URI = "s3://warehouse/lance/all_types.lance";
    private static final Schema SCHEMA = new Schema(Arrays.asList(
            Field.nullable("id", new ArrowType.Int(32, true)),
            Field.nullable("null_col", ArrowType.Null.INSTANCE),
            Field.nullable("uuid_col", org.apache.arrow.vector.extension.UuidType.INSTANCE)));

    private final LanceTestSession session = new LanceTestSession();
    private final LanceTableHandle handle = new LanceTableHandle("default", "all_types").withVersion(3);

    private LanceScanPlanProvider provider(Map<String, String> backendStorageProperties) {
        return provider(backendStorageProperties, LancePredicateConverter::new);
    }

    private LanceScanPlanProvider provider(Map<String, String> backendStorageProperties,
            Function<Schema, LancePredicateConverter> converters) {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("warehouse", "s3://warehouse/lance");
        LanceCatalogClient unopenable = new LanceCatalogClient(LanceCatalogProperties.of(properties),
                () -> {
                    throw new AssertionError("the statement already read this version; nothing may read it again");
                },
                () -> {
                    throw new AssertionError("the statement already read this version; nothing may read it again");
                });
        return new LanceScanPlanProvider(unopenable, "filesystem", () -> backendStorageProperties, converters);
    }

    private void readInThisStatement(LanceTableMetadata metadata) {
        LanceStatementScope.sharedMetadata(session, handle, () -> metadata);
    }

    private static LanceTableMetadata metadata(Map<String, String> storageOptions, LanceFragmentInfo... fragments) {
        return new LanceTableMetadata(new LanceTableAccess(URI, storageOptions, false), 3, SCHEMA,
                Arrays.asList(fragments), Collections.emptyList());
    }

    @Test
    void declaresOnlyProjectedBlobColumnsWithPinnedIdentity() {
        Field blob = new Field("Image", new FieldType(true,
                ArrowType.Struct.INSTANCE, null,
                Collections.singletonMap("ARROW:extension:name", "lance.blob.v2")), Arrays.asList(
                        Field.nullable("kind", new ArrowType.Int(8, false)),
                        Field.nullable("size", new ArrowType.Int(64, false)),
                        Field.nullable("blob_id", new ArrowType.Int(32, false)),
                        Field.nullable("blob_uri", ArrowType.Utf8.INSTANCE)));
        Schema schema = new Schema(Arrays.asList(Field.nullable("id", new ArrowType.Int(32, true)), blob));
        LanceTableMetadata metadata = new LanceTableMetadata(new LanceTableAccess(URI,
                Collections.singletonMap("aws_endpoint", "http://minio:9000"), false), 3, schema,
                Collections.singletonList(new LanceFragmentInfo(0, 1, 1)),
                Arrays.asList("s3://warehouse/base", "oss://warehouse/base", "hdfs://namenode/base"));
        readInThisStatement(metadata);
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        TFileScanRangeParams params = new TFileScanRangeParams();
        Map<String, String> blobProperties = provider.getScanNodePropertiesResult(session, handle,
                Collections.singletonList(new NamedColumnHandle("IMAGE")), Optional.empty()).getProperties();
        Assertions.assertEquals("Additional Lance types",
                blobProperties.get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
        provider.populateScanLevelParams(params, blobProperties);
        Assertions.assertEquals(URI, params.getLanceScanParams().getDatasetUri());
        Assertions.assertEquals(3, params.getLanceScanParams().getVersion());
        Assertions.assertEquals(Collections.singleton("Image"), params.getBlobReadResources().keySet());
        Assertions.assertEquals(org.apache.doris.thrift.TBlobReadProvider.LANCE,
                params.getBlobReadResources().get("Image").getProvider());
        Assertions.assertEquals("Image", params.getBlobReadResources().get("Image").getLanceResource().getColumnName());
        Assertions.assertEquals(3, params.getBlobReadResources().get("Image").getLanceResource().getVersion());
        Assertions.assertEquals("http://minio:9000", params.getBlobReadResources().get("Image")
                .getLanceResource().getStorageOptions().get("aws_endpoint"));
        Map<String, String> plainProperties = provider.getScanNodePropertiesResult(session, handle,
                Collections.singletonList(new NamedColumnHandle("id")), Optional.empty()).getProperties();
        Assertions.assertFalse(plainProperties.containsKey(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
        provider.populateScanLevelParams(params, plainProperties);
        Assertions.assertFalse(params.isSetBlobReadResources());

        Map<String, String> lazyProperties = provider.getScanNodePropertiesResult(session,
                handle.withLazyColumns(Collections.singletonList("IMAGE")),
                Collections.singletonList(new NamedColumnHandle("id")), Optional.empty()).getProperties();
        provider.populateScanLevelParams(params, lazyProperties);
        Assertions.assertEquals(3, params.getBlobReadResources().get("Image").getLanceResource().getVersion());
    }

    @Test
    void rejectsLocalBlobRootsDuringScanPlanning() {
        for (String root : Arrays.asList("/tmp/assets.lance", "file:///tmp/assets.lance",
                "FILE:///tmp/assets.lance", "memory://assets.lance")) {
            assertBlobStorageRejected(root, Collections.emptyList(),
                    "Lance BLOB reads require a remote dataset");
        }
    }

    @Test
    void rejectsLocalRegisteredBasesDuringScanPlanning() {
        for (String base : Arrays.asList("/tmp/blobs", "relative/blobs", "file:///tmp/blobs",
                "FiLe:///tmp/blobs", "memory://blobs")) {
            assertBlobStorageRejected(URI, Arrays.asList("s3://warehouse/base", base),
                    "Local Lance BLOB base paths are not supported");
        }
    }

    private void assertBlobStorageRejected(String root, List<String> bases, String message) {
        LanceTestSession query = new LanceTestSession();
        Field blob = new Field("image", new FieldType(true, ArrowType.Struct.INSTANCE, null,
                Collections.singletonMap("ARROW:extension:name", "lance.blob.v2")), Collections.emptyList());
        Schema schema = new Schema(Arrays.asList(Field.nullable("id", new ArrowType.Int(32, true)), blob));
        LanceTableMetadata metadata = new LanceTableMetadata(
                new LanceTableAccess(root, Collections.emptyMap(), false), 3, schema,
                Collections.singletonList(new LanceFragmentInfo(0, 1, 1)), bases);
        LanceStatementScope.sharedMetadata(query, handle, () -> metadata);
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        // Local storage does not prevent planning ordinary columns from the same snapshot.
        Assertions.assertDoesNotThrow(() -> provider.getScanNodePropertiesResult(query, handle,
                Collections.singletonList(new NamedColumnHandle("id")), Optional.empty()));
        Assertions.assertEquals(message, Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.getScanNodePropertiesResult(query, handle,
                        Collections.singletonList(new NamedColumnHandle("IMAGE")), Optional.empty()))
                .getMessage());
    }

    @Test
    void oneRangePerFragmentPinnedToTheStatementVersion() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1),
                new LanceFragmentInfo(1, 1, 1), new LanceFragmentInfo(4_294_967_295L, 2, 5)));
        List<ConnectorScanRange> ranges = provider(Collections.emptyMap()).planScan(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        Assertions.assertEquals(3, ranges.size());
        long[] expectedIds = {0, 1, 4_294_967_295L};
        long[] expectedWeights = {1, 1, 5};
        for (int i = 0; i < ranges.size(); i++) {
            ConnectorScanRange range = ranges.get(i);
            TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
            range.populateRangeParams(formatDesc, new TFileRangeDesc());
            TLanceFileDesc lance = formatDesc.getLanceParams();
            Assertions.assertEquals(URI, lance.getDatasetUri());
            Assertions.assertEquals(3, lance.getVersion());
            // An unsigned 32-bit fragment id travels as a non-negative i64.
            Assertions.assertEquals(Collections.singletonList(expectedIds[i]), lance.getFragmentIds());
            Assertions.assertFalse(lance.isSetLimit());
            Assertions.assertFalse(lance.isSetIndexSegmentUuids());
            Assertions.assertEquals(-1, formatDesc.getTableLevelRowCount());
            Assertions.assertEquals("lance", range.getTableFormatType());
            Assertions.assertEquals(Optional.of(URI), range.getPath());
            Assertions.assertEquals(0, range.getStart());
            Assertions.assertEquals(0, range.getLength());
            Assertions.assertEquals(0, range.getFileSize());
            // Weighted by the rows a scanner reads, relative to the largest range of the plan.
            Assertions.assertEquals(expectedWeights[i], range.getSelfSplitWeight());
            Assertions.assertEquals(5, range.getTargetSplitSize());
        }
        // Consistent hashing must not collapse the ranges onto one backend.
        Assertions.assertEquals(3, ranges.stream().map(ConnectorScanRange::getSplitIdentity).distinct().count());
    }

    /** An empty fragment still costs a scanner, and a weight of 0 would not schedule it at all. */
    @Test
    void anEmptyFragmentStillWeighsOne() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(7, 0, 0)));
        ConnectorScanRange range = provider(Collections.emptyMap()).planScan(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build()).get(0);
        Assertions.assertEquals(1, range.getSelfSplitWeight());
        Assertions.assertEquals(1, range.getTargetSplitSize());
    }

    @Test
    void versionWithoutFragmentsPlansNoRange() {
        readInThisStatement(metadata(Collections.emptyMap()));
        Assertions.assertTrue(provider(Collections.emptyMap()).planScan(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build()).isEmpty());
    }

    @Test
    void duplicateFragmentIdsFail() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(1, 1, 1),
                new LanceFragmentInfo(1, 1, 1)));
        Assertions.assertEquals("Duplicate Lance fragment id 1 at dataset version 3",
                Assertions.assertThrows(DorisConnectorException.class, () -> provider(Collections.emptyMap())
                        .planScan(session, ConnectorScanRequest.builder(handle, Collections.emptyList()).build()))
                        .getMessage());
    }

    /** The options BE opens the dataset with travel once per scan, never in a range. */
    @Test
    void storageOptionsTravelOncePerScan() {
        Map<String, String> storageOptions = new HashMap<>();
        storageOptions.put("aws_access_key_id", "ak");
        storageOptions.put("aws_endpoint", "http://minio:9000");
        readInThisStatement(metadata(storageOptions, new LanceFragmentInfo(0, 1, 1)));
        Map<String, String> backend = Collections.singletonMap("AWS_ACCESS_KEY", "ak");
        LanceScanPlanProvider provider = provider(backend);

        Map<String, String> nodeProperties = provider.getScanNodePropertiesResult(session, handle,
                Collections.singletonList(new NamedColumnHandle("id")), Optional.empty()).getProperties();
        Assertions.assertEquals("lance", nodeProperties.get(ScanNodePropertyKeys.FILE_FORMAT_TYPE));
        Assertions.assertEquals("ak", nodeProperties.get(ScanNodePropertyKeys.LOCATION_PREFIX + "AWS_ACCESS_KEY"));
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, nodeProperties);
        Assertions.assertEquals(storageOptions, params.getLanceScanParams().getLanceStorageOptions());
        Assertions.assertFalse(params.getLanceScanParams().isSetLanceSubstraitFilter());
        Assertions.assertFalse(params.getLanceScanParams().isSetExternalSearchRequest());

        ConnectorScanRange range = provider.planScan(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build()).get(0);
        Assertions.assertTrue(range.getProperties().isEmpty());
    }

    @Test
    void catalogWithoutStorageOptionsSendsDatasetIdentity() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, provider.getScanNodePropertiesResult(session, handle,
                Collections.emptyList(), Optional.empty()).getProperties());
        Assertions.assertTrue(params.isSetLanceScanParams());
        Assertions.assertTrue(params.getLanceScanParams().isSetDatasetUri());
        Assertions.assertTrue(params.getLanceScanParams().getVersion() > 0);
    }

    /**
     * Reading a column of one of the additional types needs the current BE Lance reader, so the scan must
     * not be scheduled while an older backend is a smooth-upgrade source; an unread one does not count.
     */
    @Test
    void onlyProjectingAnAdditionalTypeRaisesTheUpgradeFence() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        List<ConnectorColumnHandle> plain = Collections.singletonList(new NamedColumnHandle("id"));
        Assertions.assertNull(provider.getScanNodePropertiesResult(session, handle, plain, Optional.empty()).getProperties()
                .get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
        List<ConnectorColumnHandle> withUuid = Collections.singletonList(new NamedColumnHandle("UUID_COL"));
        Assertions.assertEquals("Additional Lance types", provider.getScanNodePropertiesResult(session, handle,
                withUuid, Optional.empty()).getProperties().get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
        List<ConnectorColumnHandle> withNull = Arrays.asList(new NamedColumnHandle("id"),
                new NamedColumnHandle("NULL_COL"));
        Assertions.assertEquals("Additional Lance types", provider.getScanNodePropertiesResult(session, handle,
                withNull, Optional.empty()).getProperties().get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
    }

    @Test
    void explainNamesTheSnapshotAndTheGroupingButNoCredential() {
        Map<String, String> storageOptions = Collections.singletonMap("aws_secret_access_key", "sentinel-secret");
        readInThisStatement(metadata(storageOptions, new LanceFragmentInfo(0, 1, 1), new LanceFragmentInfo(1, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        StringBuilder explain = new StringBuilder();
        provider.appendExplainInfo(explain, "  ", provider.getScanNodePropertiesResult(session, handle,
                Collections.emptyList(), Optional.empty()).getProperties());
        Assertions.assertEquals("  lanceCatalogType=filesystem\n  lanceVersion=3\n  lanceManagedVersioning=false\n"
                + "  lanceFragments=2\n  lanceFragmentGrouping=FRAGMENT\n", explain.toString());
    }

    @Test
    void rangeRefusesWhatWouldMakeBeScanTheWholeDataset() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new LanceScanRange(URI, 3, Collections.emptyList(), 1, 1));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new LanceScanRange(URI, 0, Collections.singletonList(0L), 1, 1));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new LanceScanRange(URI, 3, Collections.singletonList(-1L), 1, 1));
    }

    private static final ConnectorExpression ID_IS_5 = new ConnectorComparison(ConnectorComparison.Operator.EQ,
            new ConnectorColumnRef("id", ConnectorType.of("INT")), new ConnectorLiteral(ConnectorType.of("INT"), 5L));
    /** Lance cannot evaluate a comparison on a column of the Arrow Null type, so it stays in Doris. */
    private static final ConnectorExpression NULL_COL_IS_5 = new ConnectorComparison(
            ConnectorComparison.Operator.EQ, new ConnectorColumnRef("null_col", ConnectorType.of("INT")),
            new ConnectorLiteral(ConnectorType.of("INT"), 5L));

    /** As if this statement had already read the version's index metadata, which lists no index. */
    private LanceTableMetadata readWithoutIndexes(LanceTableMetadata metadata) {
        readInThisStatement(metadata);
        LanceStatementScope.sharedIndexMetadata(session, handle, metadata,
                () -> new LanceIndexMetadata(Collections.emptyMap(), Collections.emptyList()));
        return metadata;
    }

    private static TLanceFileDesc rangeParams(ConnectorScanRange range) {
        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        range.populateRangeParams(formatDesc, new TFileRangeDesc());
        return formatDesc.getLanceParams();
    }

    private static long tableLevelRowCount(ConnectorScanRange range) {
        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        range.populateRangeParams(formatDesc, new TFileRangeDesc());
        return formatDesc.getTableLevelRowCount();
    }

    private List<ConnectorScanRange> plan(LanceScanPlanProvider provider, ConnectorScanRequest.Builder request) {
        return provider.planScan(session, request.build());
    }

    private ConnectorScanRequest.Builder request() {
        return ConnectorScanRequest.builder(handle, Collections.emptyList());
    }

    private String explain(LanceScanPlanProvider provider, Optional<ConnectorExpression> filter,
            Map<String, String> engineFacts) {
        Map<String, String> nodeProperties = new HashMap<>(provider.getScanNodePropertiesResult(session, handle,
                Collections.emptyList(), filter).getProperties());
        nodeProperties.putAll(engineFacts);
        StringBuilder explain = new StringBuilder();
        provider.appendExplainInfo(explain, "  ", nodeProperties);
        return explain.toString();
    }

    /** A pushed conjunct leaves the Doris residuals and reaches BE once, in the scan-level Substrait filter. */
    @Test
    void pushedConjunctsLeaveTheResidualsAndReachBeOncePerScan() throws Exception {
        readWithoutIndexes(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        ScanNodePropertiesResult result = provider.getScanNodePropertiesResult(session, handle,
                Collections.emptyList(), Optional.of(new ConnectorAnd(Arrays.asList(NULL_COL_IS_5, ID_IS_5))));
        Assertions.assertTrue(result.hasConjunctTracking());
        Assertions.assertEquals(Collections.singleton(0), result.getNotPushedConjunctIndices());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, result.getProperties());
        byte[] filter = params.getLanceScanParams().getLanceSubstraitFilter();
        Assertions.assertArrayEquals(new LancePredicateConverter(SCHEMA)
                .convert(Collections.singletonList(ID_IS_5)).getSubstraitFilter(), filter);
        Assertions.assertFalse(params.getLanceScanParams().isSetLanceStorageOptions());
        Assertions.assertTrue(explain(provider, Optional.of(ID_IS_5), Collections.emptyMap())
                .endsWith("  lancePushdownPredicate=(id = 5)\n"));

        ScanNodePropertiesResult nothingPushed = provider.getScanNodePropertiesResult(session, handle,
                Collections.emptyList(), Optional.of(NULL_COL_IS_5));
        Assertions.assertEquals(Collections.singleton(0), nothingPushed.getNotPushedConjunctIndices());
        TFileScanRangeParams none = new TFileScanRangeParams();
        provider.populateScanLevelParams(none, nothingPushed.getProperties());
        Assertions.assertTrue(none.isSetLanceScanParams());
        Assertions.assertFalse(none.getLanceScanParams().isSetLanceSubstraitFilter());
    }

    /**
     * Planning the ranges needs only which conjuncts are pushed, so it never serializes the Substrait filter; the
     * scan properties, which carry it to BE, serialize it once.
     */
    @Test
    void rangePlanningNeverSerializesTheFilter() {
        readWithoutIndexes(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1)));
        AtomicInteger serializations = new AtomicInteger();
        LanceScanPlanProvider provider = provider(Collections.emptyMap(),
                schema -> new LancePredicateConverter(schema, expression -> {
                    serializations.incrementAndGet();
                    return new LanceSubstraitSerializer(schema).serialize(expression);
                }));
        Assertions.assertEquals(1, plan(provider, request().filter(Optional.of(ID_IS_5)).limit(10)).size());
        Assertions.assertEquals(0, serializations.get());

        ScanNodePropertiesResult result = provider.getScanNodePropertiesResult(session, handle,
                Collections.emptyList(), Optional.of(ID_IS_5));
        Assertions.assertEquals(1, serializations.get());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, result.getProperties());
        Assertions.assertArrayEquals(new LancePredicateConverter(SCHEMA)
                .convert(Collections.singletonList(ID_IS_5)).getSubstraitFilter(),
                params.getLanceScanParams().getLanceSubstraitFilter());
    }

    /** A range may stop at the LIMIT only when Doris filters nothing after it. */
    @Test
    void limitReachesEveryRangeOnlyWhenEveryConjunctIsPushed() {
        readWithoutIndexes(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1),
                new LanceFragmentInfo(1, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        for (ConnectorScanRange range : plan(provider, request().filter(Optional.of(ID_IS_5)).limit(10))) {
            Assertions.assertEquals(10, rangeParams(range).getLimit());
        }
        for (ConnectorScanRange range : plan(provider, request().limit(10))) {
            Assertions.assertEquals(10, rangeParams(range).getLimit());
        }
        for (ConnectorScanRange range : plan(provider, request()
                .filter(Optional.of(new ConnectorAnd(Arrays.asList(ID_IS_5, NULL_COL_IS_5)))).limit(10))) {
            Assertions.assertFalse(rangeParams(range).isSetLimit());
        }
        for (ConnectorScanRange range : plan(provider, request().filter(Optional.of(ID_IS_5)))) {
            Assertions.assertFalse(rangeParams(range).isSetLimit());
        }
        Map<String, String> limitedAndAllPushed = new HashMap<>();
        limitedAndAllPushed.put(ScanNodePropertyKeys.SYNTHETIC_PUSHDOWN_LIMIT, "10");
        limitedAndAllPushed.put(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED, "true");
        Assertions.assertTrue(explain(provider, Optional.of(ID_IS_5), limitedAndAllPushed).contains("  lanceLimit=10\n"));
        limitedAndAllPushed.put(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED, "false");
        Assertions.assertFalse(explain(provider, Optional.of(ID_IS_5), limitedAndAllPushed).contains("lanceLimit"));
    }

    /**
     * COUNT(*) without a filter is the manifest's logical row count. The carriers keep their fragments and the
     * version, so a BE that cannot serve the count scans the same snapshot; EXPLAIN shows the plan's total.
     */
    @Test
    void countWithoutFilterIsServedFromManifestRowCounts() {
        readWithoutIndexes(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 9, 10),
                new LanceFragmentInfo(1, 8, 10)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        List<ConnectorScanRange> small = plan(provider, request().countPushdown(true));
        Assertions.assertEquals(1, small.size());
        Assertions.assertEquals(17, tableLevelRowCount(small.get(0)));
        Assertions.assertEquals(17, small.get(0).getPushDownRowCount());
        Assertions.assertEquals(Arrays.asList(0L, 1L), rangeParams(small.get(0)).getFragmentIds());
        Assertions.assertEquals(3, rangeParams(small.get(0)).getVersion());
        // Any filter makes the row count larger than the result: the scan reads and BE counts.
        for (ConnectorScanRange range : plan(provider, request().countPushdown(true).filter(Optional.of(ID_IS_5)))) {
            Assertions.assertEquals(-1, tableLevelRowCount(range));
            Assertions.assertEquals(-1, range.getPushDownRowCount());
        }
        for (ConnectorScanRange range : plan(provider, request())) {
            Assertions.assertEquals(-1, tableLevelRowCount(range));
        }

        LanceTableHandle large = new LanceTableHandle("default", "large").withVersion(3);
        LanceStatementScope.sharedMetadata(session, large, () -> metadata(Collections.emptyMap(),
                new LanceFragmentInfo(0, 6000, 6000), new LanceFragmentInfo(1, 5000, 5001)));
        List<ConnectorScanRange> carriers = provider.planScan(session,
                ConnectorScanRequest.builder(large, Collections.emptyList()).countPushdown(true).build());
        Assertions.assertEquals(2, carriers.size());
        Assertions.assertEquals(Arrays.asList(6000L, 5000L),
                Arrays.asList(tableLevelRowCount(carriers.get(0)), tableLevelRowCount(carriers.get(1))));
        for (ConnectorScanRange carrier : carriers) {
            Assertions.assertEquals(11000, carrier.getPushDownRowCount());
        }

        LanceTableHandle empty = new LanceTableHandle("default", "empty").withVersion(3);
        LanceStatementScope.sharedMetadata(session, empty, () -> metadata(Collections.emptyMap()));
        List<ConnectorScanRange> emptyCount = provider.planScan(session,
                ConnectorScanRequest.builder(empty, Collections.emptyList()).countPushdown(true).build());
        Assertions.assertEquals(1, emptyCount.size());
        Assertions.assertEquals(0, tableLevelRowCount(emptyCount.get(0)));
        Assertions.assertFalse(rangeParams(emptyCount.get(0)).isSetFragmentIds());
    }

    /**
     * A uri names no endpoint: two file table functions of one statement can name one uri at one version on two
     * object stores, as two {@code s3()} calls with the same uri and two {@code s3.endpoint}s do. Each resolved its
     * handle by reading its own dataset, and each counts that dataset.
     */
    @Test
    void fileTableFunctionsOfOneUriOnTwoEndpointsCountTheirOwnDatasets() {
        LanceFileTableHandle oneRow = fileHandle("http://127.0.0.1:19001");
        LanceFileTableHandle twoRows = fileHandle("http://127.0.0.1:19002");
        // What resolving each handle remembers: the dataset it read with its own storage.
        LanceStatementScope.sharedFileMetadata(session, oneRow,
                () -> metadata(oneRow.getStorageOptions(), new LanceFragmentInfo(0, 1, 1)));
        LanceStatementScope.sharedFileMetadata(session, twoRows,
                () -> metadata(twoRows.getStorageOptions(), new LanceFragmentInfo(0, 2, 2)));
        LanceScanPlanProvider provider = LanceScanPlanProvider.forFiles(new LanceFileFormatConnector(() -> {
            throw new AssertionError("the statement already read both datasets; nothing may read them again");
        }));
        Assertions.assertEquals(1, fileCount(provider, oneRow));
        Assertions.assertEquals(2, fileCount(provider, twoRows));
    }

    private static LanceFileTableHandle fileHandle(String endpoint) {
        return new LanceFileTableHandle(URI, 3, Collections.singletonMap("aws_endpoint", endpoint),
                Collections.singletonMap("AWS_ENDPOINT", endpoint));
    }

    private long fileCount(LanceScanPlanProvider provider, LanceFileTableHandle fileHandle) {
        long rows = 0;
        for (ConnectorScanRange range : provider.planScan(session,
                ConnectorScanRequest.builder(fileHandle, Collections.emptyList()).countPushdown(true).build())) {
            rows += tableLevelRowCount(range);
        }
        return rows;
    }

    /** lance_fragments_per_split groups fragments exactly, in manifest order, and never plans index segments. */
    @Test
    void debugGroupingTakesFragmentsPerSplitAtATime() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1),
                new LanceFragmentInfo(1, 1, 1), new LanceFragmentInfo(2, 1, 1)));
        session.setSessionProperty(LanceScanPlanProvider.SESSION_FRAGMENTS_PER_SPLIT, "2");
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        List<ConnectorScanRange> ranges = plan(provider, request().filter(Optional.of(ID_IS_5)));
        Assertions.assertEquals(Arrays.asList(Arrays.asList(0L, 1L), Collections.singletonList(2L)),
                Arrays.asList(rangeParams(ranges.get(0)).getFragmentIds(), rangeParams(ranges.get(1)).getFragmentIds()));
        Assertions.assertFalse(rangeParams(ranges.get(0)).isSetUseScalarIndex());
        Assertions.assertTrue(explain(provider, Optional.empty(), Collections.emptyMap())
                .contains("  lanceFragmentGrouping=DEBUG\n  lanceFragmentsPerSplit=2\n"));
    }

    /**
     * A pushed predicate one BTREE index can drive gets one range per index segment; the fragments no segment
     * covers are read without the scalar index, whose segments the other ranges already search.
     */
    @Test
    void pushedPredicateReadsOneRangePerScalarIndexSegment() {
        LanceTableMetadata metadata = metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 10, 10),
                new LanceFragmentInfo(1, 10, 10), new LanceFragmentInfo(2, 10, 10));
        readInThisStatement(metadata);
        UUID first = new UUID(1, 2);
        UUID second = new UUID(3, 4);
        LanceIndexMetadata indexes = new LanceIndexMetadata(Collections.singletonMap("id", 7), Arrays.asList(
                new LanceIndexSegmentInfo(first, "id_idx", Collections.singletonList(7),
                        Collections.singletonList(0L), IndexType.BTREE),
                new LanceIndexSegmentInfo(second, "id_idx", Collections.singletonList(7),
                        Arrays.asList(1L, 9L), IndexType.BTREE)));
        LanceStatementScope.sharedIndexMetadata(session, handle, metadata, () -> indexes);
        LanceScanPlanProvider provider = provider(Collections.emptyMap());

        List<ConnectorScanRange> ranges = plan(provider, request().filter(Optional.of(ID_IS_5)));
        Assertions.assertEquals(3, ranges.size());
        ByteBuffer firstUuid = ByteBuffer.allocate(16).putLong(1).putLong(2);
        firstUuid.flip();
        Assertions.assertEquals(Collections.singletonList(firstUuid), rangeParams(ranges.get(0)).getIndexSegmentUuids());
        Assertions.assertEquals(Collections.singletonList(0L), rangeParams(ranges.get(0)).getFragmentIds());
        // Fragment 9 is not in this version; only the visible fragment 1 is assigned to the segment.
        Assertions.assertEquals(Collections.singletonList(1L), rangeParams(ranges.get(1)).getFragmentIds());
        TLanceFileDesc uncovered = rangeParams(ranges.get(2));
        Assertions.assertEquals(Collections.singletonList(2L), uncovered.getFragmentIds());
        Assertions.assertFalse(uncovered.isSetIndexSegmentUuids());
        Assertions.assertTrue(uncovered.isSetUseScalarIndex());
        Assertions.assertFalse(uncovered.isUseScalarIndex());
        Assertions.assertTrue(explain(provider, Optional.of(ID_IS_5), Collections.emptyMap()).contains(
                "  lanceFragmentGrouping=INDEX_SEGMENT\n  lanceGroupingIndex=id_idx\n"
                        + "  lanceGroupingIndexSegments=2\n  lanceGroupingIndexedFragments=2\n"
                        + "  lanceGroupingUnindexedFragments=1\n"));

        // A complement cannot drive the index; such a filter also keeps BE from searching it on every range.
        ConnectorExpression notFive = new ConnectorComparison(ConnectorComparison.Operator.NE,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), new ConnectorLiteral(ConnectorType.of("INT"), 5L));
        List<ConnectorScanRange> complement = plan(provider, request().filter(Optional.of(notFive)));
        Assertions.assertEquals(3, complement.size());
        for (ConnectorScanRange range : complement) {
            Assertions.assertFalse(rangeParams(range).isSetIndexSegmentUuids());
            Assertions.assertFalse(rangeParams(range).isUseScalarIndex());
        }
    }

    @Test
    void zeroConnectorBudgetSkipsTheExtraDatasetOpenEvenWhenSessionEnablesPruning() {
        assertNoZoneMapOpen("0");
    }

    @Test
    void oversizedZoneMapIsRejectedBeforeOpeningOrEnumeratingFragments() {
        // The pinned index description records a 100-byte zonemap.lance.
        assertNoZoneMapOpen("99");
    }

    private void assertNoZoneMapOpen(String budget) {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        LanceTestContext context = new LanceTestContext().withConf("lance_zonemap_pruning_max_bytes", budget);
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("warehouse", "s3://warehouse/lance");
        try (LanceConnector connector = new LanceConnector(properties, context)) {
            List<ConnectorScanRange> ranges = connector.getScanPlanProvider().planScan(session,
                    request().filter(Optional.of(ID_IS_5)).build());
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertEquals(Collections.singletonList(0L), ((LanceScanRange) ranges.get(0)).getFragmentIds());
            Assertions.assertEquals(Collections.singletonList(1L), ((LanceScanRange) ranges.get(1)).getFragmentIds());
            List<ConnectorScanProfile> profiles = connector.getScanPlanProvider().collectScanProfiles(session);
            Assertions.assertEquals(1, profiles.size());
            Assertions.assertFalse(profiles.get(0).getMetrics().containsKey("DatasetOpenCalls"));
        }
    }

    @Test
    void explainNamesZoneMapThatPrunesFragments() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        assertZoneMapPruningExplain(ID_IS_5, 1);
    }

    @Test
    void explainOmitsZoneMapWhenNoFragmentsArePruned() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorExpression nonNegative = new ConnectorComparison(ConnectorComparison.Operator.GE,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofLong(0));
        assertZoneMapPruningExplain(nonNegative, 0);
    }

    @Test
    void zoneMapPruningDefaultsToDisabledWithoutReadingStatistics() {
        readZoneMapMetadataInThisStatement();
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        ConnectorScanRequest.Builder request = request().filter(Optional.of(ID_IS_5));
        Assertions.assertEquals(2, plan(provider, request).size());
        Assertions.assertFalse(explain(provider, Optional.of(ID_IS_5), Collections.emptyMap())
                .contains("lanceZonemapPrunedFragments="));

        // Only enabling pruning may ask the unopenable client to read the uncached statistics.
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        Assertions.assertThrows(AssertionError.class, () -> plan(provider, request));
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "false");
        Assertions.assertEquals(2, plan(provider, request).size());
    }

    @Test
    void forcedGroupingSkipsOptionalStatisticsEvenWithPruningEnabled() {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        session.setSessionProperty(LanceScanPlanProvider.SESSION_FRAGMENTS_PER_SPLIT, "2");
        // The client fails on any uncached read, including the otherwise eligible ZoneMap.
        List<ConnectorScanRange> ranges = plan(provider(Collections.emptyMap()),
                request().filter(Optional.of(ID_IS_5)));
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(Arrays.asList(0L, 1L), rangeParams(ranges.get(0)).getFragmentIds());
    }

    @Test
    void disabledZoneMapPruningIgnoresAlreadyAvailableStatistics() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "false");
        assertZoneMapPruningExplain(ID_IS_5, 0);
    }

    @Test
    void notEqualDoesNotReadZoneMapStatistics() {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorExpression predicate = new ConnectorComparison(ConnectorComparison.Operator.NE,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofLong(7));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        Assertions.assertEquals(2, plan(provider, request().filter(Optional.of(predicate))).size());
        Assertions.assertFalse(explain(provider, Optional.of(predicate), Collections.emptyMap())
                .contains("lanceZonemapPrunedFragments="));
    }

    @Test
    void negatedInDoesNotReadZoneMapStatistics() {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        ConnectorIn predicate = new ConnectorIn(new ConnectorColumnRef("id", ConnectorType.of("INT")),
                Arrays.asList(ConnectorLiteral.ofLong(1), ConnectorLiteral.ofLong(2)), true);
        Assertions.assertEquals(2, plan(provider, request().filter(Optional.of(predicate))).size());
        Assertions.assertFalse(explain(provider, Optional.of(predicate), Collections.emptyMap())
                .contains("lanceZonemapPrunedFragments="));
    }

    @Test
    void negatedInDoesNotHideUsefulPredicatesOnTheSameColumn() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorIn negated = new ConnectorIn(new ConnectorColumnRef("id", ConnectorType.of("INT")),
                Arrays.asList(ConnectorLiteral.ofLong(1), ConnectorLiteral.ofLong(2)), true);
        assertZoneMapPruningExplain(new ConnectorAnd(Arrays.asList(negated, ID_IS_5)), 1);
    }

    @Test
    void inWith64ValuesStillReadsZoneMapStatistics() {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        // The client refuses to open: an eligible IN must attempt to load its uncached statistics.
        Assertions.assertThrows(AssertionError.class, () -> plan(provider(Collections.emptyMap()),
                request().filter(Optional.of(idInWithValues(64)))));
    }

    @Test
    void inWith65ValuesDoesNotReadZoneMapStatistics() {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        ConnectorIn oversized = idInWithValues(65);
        Assertions.assertEquals(2, plan(provider, request().filter(Optional.of(oversized))).size());
        Assertions.assertFalse(explain(provider, Optional.of(oversized), Collections.emptyMap())
                .contains("lanceZonemapPrunedFragments="));
    }

    @Test
    void oversizedInDoesNotHideUsefulPredicatesOnTheSameColumn() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        assertZoneMapPruningExplain(new ConnectorAnd(Arrays.asList(idInWithValues(65), ID_IS_5)), 1);
    }

    @Test
    void orWithLikeDoesNotReadZoneMapStatistics() {
        Schema schema = schemaWithText();
        readZoneMapMetadataInThisStatement(schema);
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorExpression predicate = new ConnectorOr(Arrays.asList(ID_IS_5, textContainsBanana()));
        Assertions.assertEquals(1, new LancePredicateConverter(schema)
                .convert(Collections.singletonList(predicate)).getPushedConjuncts().size());
        Assertions.assertEquals(2, plan(provider(Collections.emptyMap()),
                request().filter(Optional.of(predicate))).size());
    }

    @Test
    void orWithOversizedInDoesNotReadZoneMapStatistics() {
        readZoneMapMetadataInThisStatement();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorExpression predicate = new ConnectorOr(Arrays.asList(ID_IS_5, idInWithValues(65)));
        Assertions.assertEquals(2, plan(provider(Collections.emptyMap()),
                request().filter(Optional.of(predicate))).size());
    }

    @Test
    void andOutsideUnprunableOrStillPrunes() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorExpression unprunableOr = new ConnectorOr(Arrays.asList(ID_IS_5, textContainsBanana()));
        assertZoneMapPruningExplain(new ConnectorAnd(Arrays.asList(unprunableOr, ID_IS_5)), 1, schemaWithText());
    }

    @Test
    void usefulAndWithinEveryOrArmStillPrunes() {
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        ConnectorExpression usefulAnd = new ConnectorAnd(Arrays.asList(ID_IS_5, textContainsBanana()));
        ConnectorExpression missing = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofLong(100));
        assertZoneMapPruningExplain(new ConnectorOr(Arrays.asList(usefulAnd, missing)), 1, schemaWithText());
    }

    private static Schema schemaWithText() {
        return new Schema(Arrays.asList(Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("text_value", ArrowType.Utf8.INSTANCE)));
    }

    private static ConnectorExpression textContainsBanana() {
        return new ConnectorLike(ConnectorLike.Operator.LIKE,
                new ConnectorColumnRef("text_value", ConnectorType.of("STRING")),
                ConnectorLiteral.ofString("%banana%"));
    }

    private static ConnectorIn idInWithValues(int count) {
        List<ConnectorExpression> values = new ArrayList<>();
        for (int value = 0; value < count; value++) {
            values.add(ConnectorLiteral.ofLong(1000 + value));
        }
        return new ConnectorIn(new ConnectorColumnRef("id", ConnectorType.of("INT")), values, false);
    }

    private LanceTableMetadata readZoneMapMetadataInThisStatement() {
        return readZoneMapMetadataInThisStatement(SCHEMA);
    }

    private LanceTableMetadata readZoneMapMetadataInThisStatement(Schema schema) {
        LanceTableMetadata metadata = new LanceTableMetadata(
                new LanceTableAccess(URI, Collections.emptyMap(), false), 3, schema,
                Arrays.asList(new LanceFragmentInfo(0, 10, 10), new LanceFragmentInfo(1, 10, 10)), Collections.emptyList());
        readInThisStatement(metadata);
        LanceIndexMetadata indexMetadata = new LanceIndexMetadata(Collections.singletonMap("id", 7),
                Collections.singletonList(new LanceIndexSegmentInfo(new UUID(1, 2), "id_zonemap",
                        Collections.singletonList(7), Arrays.asList(0L, 1L), IndexType.ZONEMAP, null, 100)));
        LanceStatementScope.sharedIndexMetadata(session, handle, metadata, () -> indexMetadata);
        return metadata;
    }

    private void assertZoneMapPruningExplain(ConnectorExpression pushedPredicate, int expectedPrunedFragmentCount) {
        assertZoneMapPruningExplain(pushedPredicate, expectedPrunedFragmentCount, SCHEMA);
    }

    private void assertZoneMapPruningExplain(ConnectorExpression pushedPredicate, int expectedPrunedFragmentCount,
            Schema schema) {
        LanceTableMetadata metadata = readZoneMapMetadataInThisStatement(schema);
        Map<Long, List<ZoneStats>> zonesByFragmentId = new HashMap<>();
        zonesByFragmentId.put(0L, Collections.singletonList(new ZoneStats(0, 0, 10, 1L, 10L, 0)));
        zonesByFragmentId.put(1L, Collections.singletonList(new ZoneStats(1, 0, 10, 20L, 29L, 0)));
        Map<String, ColumnZoneMapStatistics> zoneMapStatistics = Collections.singletonMap("id",
                new ColumnZoneMapStatistics("id_zonemap", new ArrowType.Int(64, true), zonesByFragmentId));
        LanceScanPlanProvider provider = new LanceScanPlanProvider(new LanceScanPlanProvider.ScanSource() {
            @Override
            public LanceMetadataMetrics metrics(ConnectorSession current,
                    ConnectorTableHandle table) {
                return new LanceMetadataMetrics();
            }

            @Override
            public LanceTableMetadata metadata(ConnectorSession current,
                    ConnectorTableHandle table, LanceMetadataMetrics metrics) {
                return metadata;
            }

            @Override
            public LanceIndexMetadata indexMetadata(ConnectorSession current,
                    ConnectorTableHandle table, LanceTableMetadata snapshot,
                    LanceMetadataMetrics metrics) {
                return LanceStatementScope.sharedIndexMetadata(session, handle, metadata,
                        () -> Assertions.fail("Index metadata was seeded"));
            }

            @Override
            public Map<String, ColumnZoneMapStatistics> zoneMapStatistics(ConnectorSession current,
                    ConnectorTableHandle table, LanceTableMetadata snapshot, LanceIndexMetadata indexes,
                    LanceMetadataMetrics metrics, LancePredicateConverter converter,
                    List<ConnectorExpression> predicates) {
                return zoneMapStatistics;
            }

            @Override
            public Map<String, String> storageOptions(ConnectorTableHandle table,
                    LanceTableMetadata snapshot) {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> backendStorageProperties(ConnectorTableHandle table) {
                return Collections.emptyMap();
            }

            @Override
            public String catalogType() {
                return "lance";
            }

            @Override
            public void publishScan(ConnectorSession current, ConnectorTableHandle table, LanceMetadataMetrics metrics) {
                // This source supplies recorded metadata and has no I/O timings to publish.
            }
        }, LancePredicateConverter::new);

        List<ConnectorScanRange> ranges = plan(provider, request().filter(Optional.of(pushedPredicate)));
        Assertions.assertEquals(2 - expectedPrunedFragmentCount, ranges.size());
        Assertions.assertEquals(Collections.singletonList(0L), rangeParams(ranges.get(0)).getFragmentIds());
        String output = explain(provider, Optional.of(pushedPredicate), Collections.emptyMap());
        Assertions.assertTrue(output.contains("lanceFragmentGrouping=FRAGMENT\n"));
        if (expectedPrunedFragmentCount > 0) {
            Assertions.assertTrue(output.contains("lanceZonemapIndexes=[id_zonemap]\n"));
            Assertions.assertTrue(output.contains("lanceZonemapPrunedFragments=1\n"));
        } else {
            Assertions.assertFalse(output.contains("lanceZonemapIndexes="));
            Assertions.assertFalse(output.contains("lanceZonemapPrunedFragments="));
        }
    }

    /** Index metadata is read only for a scan that can use a segment; the client here refuses any read. */
    @Test
    void scanWithNothingPushedNeverReadsIndexMetadata() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        Assertions.assertEquals(1, plan(provider, request()).size());
        Assertions.assertEquals(1, plan(provider, request().filter(Optional.of(NULL_COL_IS_5))).size());
        Assertions.assertFalse(rangeParams(plan(provider, request()).get(0)).isSetUseScalarIndex());
        // The control: a pushed predicate does ask for the index metadata.
        Assertions.assertThrows(AssertionError.class, () -> plan(provider, request().filter(Optional.of(ID_IS_5))));
    }

    /**
     * Every planned scan leaves its table's metadata metrics for the engine to collect, a failed plan too. The
     * statement read this version before, so the scans made no metadata read of their own.
     */
    @Test
    void everyPlannedScanLeavesItsProfileEvenWhenPlanningFails() {
        readInThisStatement(metadata(Collections.emptyMap(), new LanceFragmentInfo(0, 1, 1)));
        LanceScanPlanProvider provider = provider(Collections.emptyMap());
        Assertions.assertEquals(1, plan(provider, request()).size());
        session.setSessionProperty(LanceScanPlanProvider.SESSION_FRAGMENTS_PER_SPLIT, "-1");
        Assertions.assertEquals("lance_fragments_per_split must be non-negative", Assertions.assertThrows(
                DorisConnectorException.class, () -> plan(provider, request())).getMessage());

        List<ConnectorScanProfile> profiles = provider.collectScanProfiles(session);
        Assertions.assertEquals(2, profiles.size());
        for (ConnectorScanProfile profile : profiles) {
            Assertions.assertEquals("Lance Metadata Metrics", profile.getGroupName());
            Assertions.assertEquals("Table Scan (default.all_types)", profile.getScanLabel());
            Assertions.assertEquals("1", profile.getMetrics().get("SplitPlanningCalls"));
            Assertions.assertFalse(profile.getMetrics().containsKey("MetadataReadCalls"));
        }
        Assertions.assertEquals("0", profiles.get(0).getMetrics().get("SplitPlanningFailures"));
        Assertions.assertEquals("1", profiles.get(1).getMetrics().get("SplitPlanningFailures"));
        Assertions.assertTrue(provider.collectScanProfiles(session).isEmpty());
    }
}
