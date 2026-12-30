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

import org.apache.doris.connector.lance.LanceMetadataMetrics.Operation;
import org.apache.doris.connector.lance.LanceStatementScope.ZoneMapCache;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.FragmentOperation;
import org.lance.Transaction;
import org.lance.WriteParams;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.index.scalar.ZoneStats;
import org.lance.operation.DataOverlay;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Reads real SDK 12 ZoneMap files to verify their Java value types, units and floating-point bounds. */
class LanceZoneMapPruningNativeTest {
    @TempDir
    Path warehouse;

    private Path createIndexedTable() throws Exception {
        return createIndexedTable("value");
    }

    private Path createIndexedTable(String name) throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        String uri = warehouse.resolve("failure.lance").toString();
        try (BufferAllocator allocator = new RootAllocator()) {
            Schema schema = valueSchema(name);
            List<FragmentMetadata> fragments = writeIntegerFragments(schema, uri, allocator,
                    null, null, null, 100L, 20L, 30L);
            new FragmentOperation.Overwrite(fragments, schema)
                    .commit(allocator, uri, Optional.empty(), Collections.emptyMap()).close();
            try (Dataset indexed = Dataset.open(uri, allocator)) {
                indexed.createIndex(Collections.singletonList(name), IndexType.ZONEMAP,
                        Optional.of("value_zonemap"), IndexParams.builder()
                                .setScalarIndexParams(ScalarIndexParams.create("zonemap", "{\"rows_per_zone\":3}"))
                                .build(), true);
                return Paths.get(uri).resolve("_indices").resolve(indexed.getIndexes().get(0).uuid().toString())
                        .resolve("zonemap.lance");
            }
        }
    }

    private LanceCatalogClient newClient() {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("warehouse", warehouse.toString());
        return new LanceCatalogClient(LanceCatalogProperties.of(properties),
                Collections::emptyList, () -> LanceConf.DEFAULT_ARROW_MEMORY_LIMIT_BYTES,
                () -> LanceConf.DEFAULT_ZONEMAP_PRUNING_MAX_BYTES);
    }

    private static LanceTestSession pruningSession() {
        LanceTestSession session = new LanceTestSession();
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        return session;
    }

    private static ConnectorScanRequest nonNullRequest(LanceTableHandle handle) {
        return nonNullRequest(handle, "value");
    }

    private static ConnectorScanRequest nonNullRequest(LanceTableHandle handle, String name) {
        ConnectorIsNull predicate = new ConnectorIsNull(
                new ConnectorColumnRef(name, ConnectorType.of("BIGINT")), true);
        return ConnectorScanRequest.builder(handle, Collections.emptyList()).filter(Optional.of(predicate)).build();
    }

    @Test
    void missingZoneMapPayloadKeepsAllFragmentsWithoutRetry() throws Exception {
        Path payload = createIndexedTable();
        LanceTableHandle handle = new LanceTableHandle("default", "failure");
        ConnectorScanRequest request = nonNullRequest(handle);
        // Use a separate SDK session so the healthy read cannot warm the missing payload.
        try (LanceCatalogClient healthy = newClient()) {
            LanceScanPlanProvider provider = new LanceScanPlanProvider(healthy, "filesystem", Collections::emptyMap);
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(pruningSession(), nonNullRequest(handle.withVersion(10_000))));
            Assertions.assertEquals(Collections.singletonList(1), scanFragments(provider.planScan(pruningSession(),
                    request)));
        }
        try (LanceCatalogClient client = newClient()) {
            LanceScanPlanProvider provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            LanceTestSession session = pruningSession();
            Path hidden = Files.move(payload, warehouse.resolve("saved-zonemap.lance"));
            try {
                Map<String, String> props = provider.getScanNodePropertiesResult(session, handle,
                        Collections.emptyList(), request.getFilter()).getProperties();
                Assertions.assertFalse(props.containsKey(LanceScanPlan.PROP_ZONEMAP_PRUNED_FRAGMENT_COUNT));
                List<Integer> fragments = scanFragments(provider.planScan(session, request));
                Assertions.assertEquals(Arrays.asList(0, 1), fragments);
                try (Dataset readable = Dataset.open(warehouse.resolve("failure.lance").toString())) {
                    Assertions.assertEquals(Collections.singletonList(100L), scanMatchingValues(readable, fragments));
                }
            } finally {
                Files.move(hidden, payload);
            }
            // Retrying the restored payload in the same statement would drop the first fragment.
            List<ConnectorScanRange> ranges = provider.planScan(session, request);
            Assertions.assertEquals(Arrays.asList(0, 1), scanFragments(ranges));
            for (ConnectorScanRange range : ranges) {
                Assertions.assertTrue(((LanceScanRange) range).isScalarIndexDisabled());
            }
            Assertions.assertEquals(Collections.singletonList(1), scanFragments(provider.planScan(pruningSession(),
                    request)));
        }
    }

    @Test
    void hyphenatedColumnUsesCanonicalSdkPath() throws Exception {
        createIndexedTable("value-text");
        LanceTableHandle handle = new LanceTableHandle("default", "failure");
        try (LanceCatalogClient client = newClient()) {
            LanceScanPlanProvider provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            Assertions.assertEquals(Collections.singletonList(1),
                    scanFragments(provider.planScan(pruningSession(), nonNullRequest(handle, "value-text"))));
        }
    }

    @Test
    void retiredClientKeepsPinnedRangesWhenOptionalStatisticsAreCold() throws Exception {
        createIndexedTable();
        LanceTableHandle handle = new LanceTableHandle("default", "failure");
        ConnectorScanRequest request = nonNullRequest(handle);
        LanceTestSession session = new LanceTestSession();
        LanceScanPlanProvider provider;
        try (LanceCatalogClient client = newClient()) {
            provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            provider.getScanNodePropertiesResult(session, handle, Collections.emptyList(), request.getFilter());
        }
        session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
        Assertions.assertEquals(Arrays.asList(0, 1), scanFragments(provider.planScan(session, request)));
    }

    @Test
    void pinnedStatisticsSurviveDatasetRemovalButRequiredSnapshotStillFails() throws Exception {
        createIndexedTable();
        LanceTableHandle handle = new LanceTableHandle("default", "failure");
        ConnectorScanRequest request = nonNullRequest(handle);
        LanceTestSession session = pruningSession();
        try (LanceCatalogClient client = newClient()) {
            LanceScanPlanProvider provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            Map<String, String> props = provider.getScanNodePropertiesResult(session, handle,
                    Collections.emptyList(), request.getFilter()).getProperties();
            Assertions.assertEquals("1", props.get(LanceScanPlan.PROP_ZONEMAP_PRUNED_FRAGMENT_COUNT));
        }
        // The range pass must use the evidence already reported by EXPLAIN without reopening the dataset.
        Path table = warehouse.resolve("failure.lance");
        Path hidden = Files.move(table, warehouse.resolve("hidden.lance"));
        try (LanceCatalogClient client = newClient()) {
            LanceScanPlanProvider provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            Assertions.assertEquals(Collections.singletonList(1), scanFragments(provider.planScan(session, request)));
            Assertions.assertThrows(DorisConnectorException.class, () -> provider.planScan(pruningSession(), request));
        } finally {
            Files.move(hidden, table);
        }
    }

    @Test
    void typedZoneMapsAreReadAndUsedForWholeFragmentPruning() {
        LanceNativeTestSupport.requireNativeLibraries();
        String uri = warehouse.resolve("typed.lance").toString();
        Schema schema = schema();
        writeRows(uri, schema);
        try (Dataset dataset = Dataset.open(uri)) {
            for (Field field : schema.getFields()) {
                dataset.createIndex(Collections.singletonList(field.getName()), IndexType.ZONEMAP,
                        Optional.of(field.getName() + "_zonemap"), IndexParams.builder()
                                .setScalarIndexParams(ScalarIndexParams.create("zonemap", "{\"rows_per_zone\":2}"))
                                .build(), true);
            }
            LanceIndexMetadata indexes = LanceIndexMetadata.read(dataset,
                    new LanceMetadataMetrics().start(Operation.METADATA_READ));
            Assertions.assertEquals(1, dataset.getFragments().size());
            long fragmentId = Integer.toUnsignedLong(dataset.getFragments().get(0).getId());
            LanceTableMetadata table = new LanceTableMetadata(
                    new LanceTableAccess(uri, Collections.emptyMap(), false), dataset.version(), schema,
                    Collections.singletonList(new LanceFragmentInfo(fragmentId, 3, 3)), Collections.emptyList());
            ZoneMapCache cache = LanceStatementScope.zoneMapCache(null,
                    new LanceTableHandle("default", "typed"), table);
            LanceZoneMapPlanner planner = new LanceZoneMapPlanner(table, indexes, new LancePredicateConverter(schema),
                    cache, LanceConf.DEFAULT_ZONEMAP_PRUNING_MAX_BYTES);
            Map<String, ColumnZoneMapStatistics> columns = new LinkedHashMap<>();
            for (Field field : schema.getFields()) {
                ConnectorIsNull filter = new ConnectorIsNull(
                        new ConnectorColumnRef(field.getName(), ConnectorType.of("STRING")), false);
                LanceZoneMapStatisticsReader reader = new LanceZoneMapStatisticsReader(
                        planner.plan(Collections.singletonList(filter)), cache);
                columns.putAll(reader.read(dataset::getZonemapStats, Assertions::fail));
            }
            Assertions.assertEquals(schema.getFields().size(), columns.size());
            LanceZoneMapPruner pruner = new LanceZoneMapPruner(columns);

            assertPruning(pruner, fragmentId, "name", ConnectorLiteral.ofString(""), true);
            assertPruning(pruner, fragmentId, "name", ConnectorLiteral.ofString("中文"), false);
            assertPruning(pruner, fragmentId, "flag", ConnectorLiteral.ofBoolean(true), true);
            assertPruning(pruner, fragmentId, "flag", ConnectorLiteral.ofBoolean(false), false);
            assertPruning(pruner, fragmentId, "day", ConnectorLiteral.ofDate(LocalDate.of(1980, 1, 1)), true);
            assertPruning(pruner, fragmentId, "day", ConnectorLiteral.ofDate(LocalDate.of(1970, 1, 1)), false);
            for (String column : Arrays.asList("seconds", "millis", "micros")) {
                assertPruning(pruner, fragmentId, column,
                        ConnectorLiteral.ofDatetime(LocalDateTime.of(1980, 1, 1, 0, 0)), true);
                assertPruning(pruner, fragmentId, column,
                        ConnectorLiteral.ofDatetime(LocalDateTime.of(1970, 1, 1, 0, 0)), false);
            }
            assertPruning(pruner, fragmentId, "fp32", ConnectorLiteral.ofDouble(100), true);
            assertPruning(pruner, fragmentId, "fp32", ConnectorLiteral.ofDouble(0.1), false);
            assertPruning(pruner, fragmentId, "fp64", ConnectorLiteral.ofDouble(100), true);
            assertPruning(pruner, fragmentId, "fp64", ConnectorLiteral.ofDouble(0), false);

            List<ZoneStats> nanZones = dataset.getZonemapStats("with_nan");
            Assertions.assertTrue(nanZones.stream().anyMatch(zone -> zone.getMax() instanceof Double
                    && Double.isNaN((Double) zone.getMax())));
            // A zone carrying NaN remains a candidate because the Java API omits nan_count.
            assertPruning(pruner, fragmentId, "with_nan", ConnectorLiteral.ofDouble(100), false);
        }
    }

    @Test
    void overlayUpdatedIndexedValueSurvivesEnabledFragmentPruning() throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        Path output = warehouse.resolve("overlay-child.log");
        ProcessBuilder builder = new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                LanceZoneMapPruningNativeTest.class.getName(), warehouse.toString())
                .redirectErrorStream(true).redirectOutput(output.toFile());
        // SDK 12 gates overlay reads in release builds. Opt in only in this child JVM;
        // the normal FE and the other tests retain the SDK's default feature fence.
        builder.environment().put("LANCE_ENABLE_UNSTABLE_DATA_OVERLAY_FILES", "1");
        Process process = builder.start();
        try {
            Assertions.assertTrue(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS), "Overlay test child timed out");
            Assertions.assertEquals(0, process.exitValue(), Files.readString(output));
        } finally {
            process.destroyForcibly();
        }
    }

    public static void main(String[] args) throws Exception {
        LanceZoneMapPruningNativeTest test = new LanceZoneMapPruningNativeTest();
        test.warehouse = Paths.get(args[0]);
        test.assertOverlayUpdatedValueSurvives();
    }

    private void assertOverlayUpdatedValueSurvives() throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        String uri = warehouse.resolve("overlay.lance").toString();
        Schema schema = valueSchema();
        try (BufferAllocator allocator = new RootAllocator()) {
            List<FragmentMetadata> fragments = writeIntegerFragments(uri, allocator, 10L, 20L, 30L, 10L, 20L, 30L);
            try (Dataset created = new FragmentOperation.Overwrite(fragments, schema)
                    .commit(allocator, uri, Optional.empty(), Collections.emptyMap())) {
                Assertions.assertEquals(2, created.getFragments().size());
            }
            try (Dataset indexed = Dataset.open(uri, allocator)) {
                indexed.createIndex(Collections.singletonList("value"), IndexType.ZONEMAP,
                        Optional.of("value_zonemap"), IndexParams.builder()
                                .setScalarIndexParams(ScalarIndexParams.create("zonemap", "{\"rows_per_zone\":3}"))
                                .build(), true);
                long parentVersion = indexed.version();
                FragmentMetadata original = indexed.getFragments().get(0).metadata();
                int controlFragmentId = indexed.getFragments().get(1).getId();
                List<FragmentMetadata> patch = writeIntegerFragments(uri, allocator, 100L);
                // Portable RoaringBitmap containing physical row offset 1, in the SDK's coverage format.
                byte[] offsetOne = {58, 48, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0, 0, 1, 0};
                DataOverlay.DataOverlayFile overlay = DataOverlay.DataOverlayFile.forCommit(
                        patch.get(0).getFiles().get(0), DataOverlay.OverlayCoverage.shared(offsetOne));
                DataOverlay.DataOverlayGroup group = new DataOverlay.DataOverlayGroup(original.getId(),
                        Collections.singletonList(overlay));
                try (Transaction transaction = new Transaction.Builder().readVersion(parentVersion)
                        .operation(DataOverlay.builder().groups(Collections.singletonList(group)).build()).build();
                        Dataset updated = new CommitBuilder(indexed).execute(transaction)) {
                    FragmentMetadata overlaid = updated.getFragments().get(0).metadata();
                    Assertions.assertEquals(original.getFiles(), overlaid.getFiles());
                    Assertions.assertNotEquals(overlaid.getFiles(), overlaid.getReferencedLanceFiles(),
                            "The update must be a real overlay, not a rewritten fragment");
                    Assertions.assertEquals(2, updated.getFragments().size());
                    Assertions.assertTrue(updated.getIndexes().get(0).fragments().orElseThrow()
                            .contains(original.getId()), "The old index must still cover the updated fragment");
                    List<ZoneStats> zones = updated.getZonemapStats("value");
                    Assertions.assertEquals(2, zones.size());
                    for (ZoneStats zone : zones) {
                        Assertions.assertEquals(10L, zone.getMin());
                        Assertions.assertEquals(30L, zone.getMax());
                    }
                    Assertions.assertEquals(1, updated.countRows("value = 100"));
                    verifyOverlayScanPlans(updated, parentVersion, original.getId(), controlFragmentId);
                }
            }
        }
    }

    private void verifyOverlayScanPlans(Dataset updated, long parentVersion, int overlaidFragmentId,
            int controlFragmentId) throws Exception {
        try (LanceCatalogClient client = newClient()) {
            LanceTestSession session = new LanceTestSession();
            LanceScanPlanProvider provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            LanceTableHandle handle = new LanceTableHandle("default", "overlay").withVersion(updated.version());
            ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("value", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(100));
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList())
                    .filter(Optional.of(predicate)).build();
            session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "false");
            List<Integer> allFragments = scanFragments(provider.planScan(session, request));
            Assertions.assertEquals(Arrays.asList(overlaidFragmentId, controlFragmentId), allFragments);
            List<Long> expected = scanMatchingValues(updated, allFragments);
            Assertions.assertEquals(Collections.singletonList(100L), expected);

            session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
            // Both opens happen after the overlay commit. The old snapshot still has two clean fragments.
            LanceTableHandle parent = handle.withVersion(parentVersion);
            ConnectorScanRequest parentRequest = ConnectorScanRequest.builder(parent, Collections.emptyList())
                    .filter(Optional.of(predicate)).build();
            Map<String, String> parentProps = provider.getScanNodePropertiesResult(session, parent,
                    Collections.emptyList(), parentRequest.getFilter()).getProperties();
            Assertions.assertEquals(String.valueOf(parentVersion), parentProps.get(LanceScanPlanProvider.PROP_VERSION));
            Assertions.assertEquals("2", parentProps.get(LanceScanPlan.PROP_ZONEMAP_PRUNED_FRAGMENT_COUNT));
            Assertions.assertTrue(provider.planScan(session, parentRequest).isEmpty());

            Map<String, String> updatedProps = provider.getScanNodePropertiesResult(session, handle,
                    Collections.emptyList(), request.getFilter()).getProperties();
            Assertions.assertEquals(String.valueOf(updated.version()),
                    updatedProps.get(LanceScanPlanProvider.PROP_VERSION));
            List<ConnectorScanRange> ranges = provider.planScan(session, request);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals(updated.version(), ((LanceScanRange) ranges.get(0)).getVersion());
            List<Integer> prunedFragments = scanFragments(ranges);
            Assertions.assertEquals(Collections.singletonList(overlaidFragmentId), prunedFragments,
                    "Keep the updated fragment while still pruning the ordinary control fragment");
            Assertions.assertEquals(expected, scanMatchingValues(updated, prunedFragments));
        }
    }

    @Test
    void unsignedBoundsRetainTheUpperHalfOfUInt32() throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        String uri = warehouse.resolve("unsigned.lance").toString();
        Schema schema = new Schema(Collections.singletonList(Field.nullable("value", new ArrowType.Int(32, false))));
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            UInt4Vector column = (UInt4Vector) root.getVector("value");
            column.allocateNew(4);
            for (int row = 0; row < 4; row++) {
                column.set(row, row == 3 ? -1 : row); // All bits set represents UInt32.MAX_VALUE.
            }
            root.setRowCount(4);
            List<FragmentMetadata> fragments = Fragment.create(uri, allocator, root, new WriteParams.Builder()
                    .withDataStorageVersion("2.0").withMaxRowsPerFile(2).withMaxRowsPerGroup(2).build());
            try (Dataset dataset = new FragmentOperation.Overwrite(fragments, schema)
                    .commit(allocator, uri, Optional.empty(), Collections.emptyMap())) {
                dataset.createIndex(Collections.singletonList("value"), IndexType.ZONEMAP,
                        Optional.of("value_zonemap"), IndexParams.builder()
                                .setScalarIndexParams(ScalarIndexParams.create("zonemap", "{\"rows_per_zone\":2}"))
                                .build(), true);
                Assertions.assertEquals(1, dataset.countRows("value = 4294967295"));
            }
        }
        try (LanceCatalogClient client = newClient()) {
            LanceScanPlanProvider provider = new LanceScanPlanProvider(client, "filesystem", Collections::emptyMap);
            LanceTableHandle handle = new LanceTableHandle("default", "unsigned");
            ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("value", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(4294967295L));
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList())
                    .filter(Optional.of(predicate)).build();
            LanceTestSession session = new LanceTestSession();
            String filter = provider.getScanNodePropertiesResult(session, handle, Collections.emptyList(),
                    request.getFilter()).getProperties().get(LanceScanPlanProvider.PROP_SUBSTRAIT_FILTER);
            Assertions.assertNotNull(filter);
            Assertions.assertEquals(Arrays.asList(0, 1), scanFragments(provider.planScan(session, request)));
            session.setSessionProperty(LanceScanPlanProvider.SESSION_ENABLE_ZONEMAP_PRUNING, "true");
            Map<String, String> props = provider.getScanNodePropertiesResult(session, handle, Collections.emptyList(),
                    request.getFilter()).getProperties();
            Assertions.assertEquals(filter, props.get(LanceScanPlanProvider.PROP_SUBSTRAIT_FILTER));
            Assertions.assertEquals("1", props.get(LanceScanPlan.PROP_ZONEMAP_PRUNED_FRAGMENT_COUNT));
            Assertions.assertEquals(Collections.singletonList(1), scanFragments(provider.planScan(session, request)));
        }
    }

    private static List<Integer> scanFragments(List<ConnectorScanRange> ranges) {
        return ranges.stream().map(range -> (LanceScanRange) range)
                .flatMap(range -> range.getFragmentIds().stream()).map(Math::toIntExact).collect(Collectors.toList());
    }

    private static List<Long> scanMatchingValues(Dataset dataset, List<Integer> fragments) throws Exception {
        List<Long> values = new ArrayList<>();
        List<Long> indices = new ArrayList<>();
        long firstRow = 0;
        for (Fragment fragment : dataset.getFragments()) {
            long count = fragment.metadata().getNumRows();
            if (fragments.contains(fragment.getId())) {
                for (long row = 0; row < count; row++) {
                    indices.add(firstRow + row);
                }
            }
            firstRow += count;
        }
        try (ArrowReader rows = dataset.take(indices, Collections.singletonList("value"))) {
            while (rows.loadNextBatch()) {
                BigIntVector column = (BigIntVector) rows.getVectorSchemaRoot().getVector("value");
                for (int row = 0; row < rows.getVectorSchemaRoot().getRowCount(); row++) {
                    if (!column.isNull(row) && column.get(row) == 100) {
                        values.add(column.get(row));
                    }
                }
            }
        }
        return values;
    }

    private static Schema valueSchema() {
        return valueSchema("value");
    }

    private static Schema valueSchema(String name) {
        return new Schema(Collections.singletonList(Field.nullable(name, new ArrowType.Int(64, true))));
    }

    private static List<FragmentMetadata> writeIntegerFragments(String uri, BufferAllocator allocator, Long... values) {
        return writeIntegerFragments(valueSchema(), uri, allocator, values);
    }

    private static List<FragmentMetadata> writeIntegerFragments(Schema schema, String uri, BufferAllocator allocator,
            Long... values) {
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            BigIntVector column = (BigIntVector) root.getVector(0);
            column.allocateNew(values.length);
            for (int row = 0; row < values.length; row++) {
                if (values[row] == null) {
                    column.setNull(row);
                } else {
                    column.set(row, values[row]);
                }
            }
            root.setRowCount(values.length);
            return Fragment.create(uri, allocator, root, new WriteParams.Builder().withDataStorageVersion("2.0")
                    .withMaxRowsPerFile(3).withMaxRowsPerGroup(3).build());
        }
    }

    private static void assertPruning(LanceZoneMapPruner pruner, long fragmentId, String column,
            ConnectorLiteral literal, boolean expectedPruned) {
        ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef(column, literal.getType()), literal);
        Assertions.assertEquals(expectedPruned,
                pruner.pruneFragments(Collections.singletonList(new LanceFragmentInfo(fragmentId, 3, 3)),
                        Collections.singletonList(predicate)).prunedFragmentIds.contains(fragmentId),
                column + " = " + literal);
    }

    private static Schema schema() {
        return new Schema(Arrays.asList(Field.nullable("name", ArrowType.Utf8.INSTANCE),
                Field.nullable("flag", ArrowType.Bool.INSTANCE),
                Field.nullable("day", new ArrowType.Date(DateUnit.DAY)),
                Field.nullable("seconds", new ArrowType.Timestamp(TimeUnit.SECOND, null)),
                Field.nullable("millis", new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)),
                Field.nullable("micros", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)),
                Field.nullable("fp32", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
                Field.nullable("fp64", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
                Field.nullable("with_nan", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE))));
    }

    private static void writeRows(String uri, Schema schema) {
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot rows = VectorSchemaRoot.create(schema, allocator)) {
            rows.allocateNew();
            List<String> names = Arrays.asList("apple", "中文", new String(Character.toChars(0x10000)));
            for (int row = 0; row < 3; row++) {
                ((VarCharVector) rows.getVector("name")).setSafe(row, names.get(row).getBytes(StandardCharsets.UTF_8));
                ((BitVector) rows.getVector("flag")).setSafe(row, 0);
                ((DateDayVector) rows.getVector("day")).setSafe(row, row - 1);
                for (String column : Arrays.asList("seconds", "millis", "micros")) {
                    ((TimeStampVector) rows.getVector(column)).setSafe(row, row - 1);
                }
                ((Float4Vector) rows.getVector("fp32")).setSafe(row, (row + 1) * 0.1f);
                ((Float8Vector) rows.getVector("fp64")).setSafe(row, row - 1);
                ((Float8Vector) rows.getVector("with_nan")).setSafe(row, row == 0 ? Double.NaN : row);
            }
            rows.setRowCount(3);
            List<FragmentMetadata> fragments = Fragment.create(uri, allocator, rows, new WriteParams.Builder().build());
            new FragmentOperation.Overwrite(fragments, schema)
                    .commit(allocator, uri, Optional.empty(), Collections.emptyMap()).close();
        }
    }
}
