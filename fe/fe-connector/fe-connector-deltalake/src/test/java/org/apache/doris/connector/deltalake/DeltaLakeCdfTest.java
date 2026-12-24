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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TDeltaLakeCdfRowFilterMode;
import org.apache.doris.thrift.TDeltaLakeFileDesc;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

class DeltaLakeCdfTest {
    @TempDir
    Path warehouse;
    private static final StructType BASE = new StructType().add("id", IntegerType.INTEGER);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Map<String, Object> PROTOCOL = Map.of("minReaderVersion", 1, "minWriterVersion", 4);
    private static final Map<String, String> ZERO_MERGE_METRICS = Map.of(
            "numTargetRowsInserted", "0", "numTargetRowsUpdated", "0", "numTargetRowsDeleted", "0");
    private Connector connector;
    private ConnectorMetadata metadata;
    private Path table;

    @BeforeEach
    void createTable() throws Exception {
        table = warehouse.resolve("db/events");
        definition(0, BASE, true);
        connector = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString(),
                "enable.mapping.varbinary", "true"),
                new RecordingConnectorContext());
        metadata = connector.getMetadata(null);
    }

    @AfterEach
    void close() throws Exception {
        metadata.close();
        connector.close();
    }

    private void definition(long version, StructType schema, boolean enabled) throws Exception {
        DeltaLakeTestTables.commit(table, version, "cdf-table", schema, List.of(), PROTOCOL,
                Map.of("delta.enableChangeDataFeed", Boolean.toString(enabled)), null, 1000L + version);
    }

    private void commit(long version, String... actions) throws Exception {
        Path log = table.resolve(String.format("_delta_log/%020d.json", version));
        Files.writeString(log, String.join("\n", actions) + "\n");
        Files.setLastModifiedTime(log, FileTime.fromMillis(1000));
    }

    private static String file(String kind, String path, boolean changes, int cardinality) throws Exception {
        Map<String, Object> action = new LinkedHashMap<>();
        action.put("path", path);
        action.put("dataChange", changes);
        action.put("partitionValues", Map.of());
        action.put("size", 50);
        action.put("modificationTime", 1000);
        if (cardinality > 0) {
            action.put("deletionVector", Map.of("storageType", "p", "pathOrInlineDv", "file:///dv-" + cardinality,
                    "sizeInBytes", 20, "cardinality", cardinality));
        }
        return JSON.writeValueAsString(Map.of(kind, action));
    }

    private ConnectorTableHandle base() {
        return metadata.getTableHandle(null, "db", "events").orElseThrow();
    }

    private ConnectorMvccSnapshot pin(ConnectorTableHandle base, Map<String, String> args) {
        return metadata.resolveTimeTravel(null, base, ConnectorTimeTravelSpec.incremental(args)).orElseThrow();
    }

    private ConnectorTableHandle range(long start, long end) {
        ConnectorTableHandle base = base();
        ConnectorTableHandle changes = metadata.getSysTableHandle(null, base, "changes").orElseThrow();
        ConnectorMvccSnapshot pin = pin(base, Map.of("start_version", String.valueOf(start),
                "end_version", String.valueOf(end)));
        return metadata.applySnapshot(null, changes, pin);
    }

    private List<TDeltaLakeFileDesc> scan(ConnectorTableHandle handle, ConnectorExpression filter) {
        ConnectorScanRequest.Builder request = ConnectorScanRequest.builder(handle, List.of());
        if (filter != null) {
            request.filter(Optional.of(filter));
        }
        return connector.getScanPlanProvider(handle).planScan(null, request.build()).stream()
                .map(DeltaLakeCdfTest::descriptor).toList();
    }

    private static TDeltaLakeFileDesc descriptor(ConnectorScanRange range) {
        Assertions.assertEquals("deltalake", range.getTableFormatType());
        TTableFormatFileDesc desc = new TTableFormatFileDesc();
        range.populateRangeParams(desc, new TFileRangeDesc());
        Assertions.assertTrue(desc.getDeltalakeParams().isSetCdf());
        return desc.getDeltalakeParams();
    }

    private static String commitInfo(String operation, Map<String, String> metrics) throws Exception {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("operation", operation);
        info.put("operationMetrics", metrics);
        return JSON.writeValueAsString(Map.of("commitInfo", info));
    }

    private void commitFileRewrite(String... extraActions) throws Exception {
        commit(1, file("add", "old.parquet", true, 0));
        List<String> actions = new ArrayList<>(List.of(file("remove", "old.parquet", true, 0),
                file("add", "new.parquet", true, 0)));
        actions.addAll(List.of(extraActions));
        commit(2, actions.toArray(String[]::new));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void appliedCdfViewsReuseEqualRangesWithoutMixingLiveAndFixedEnds(boolean historicalFirst) throws Exception {
        commitFileRewrite();
        var session = new TestingConnectorSession("cdf-view-reuse");
        try {
            var base = metadata.getTableHandle(session, "db", "events").orElseThrow();
            var changes = metadata.getSysTableHandle(session, base, "changes").orElseThrow();
            var closedPin = metadata.resolveTimeTravel(session, base, ConnectorTimeTravelSpec.incremental(
                    Map.of("start_version", "1", "end_version", "2"))).orElseThrow();
            var livePin = metadata.resolveTimeTravel(session, base,
                    ConnectorTimeTravelSpec.incremental(Map.of("start_version", "1"))).orElseThrow();
            var firstPin = historicalFirst ? closedPin : livePin;
            var secondPin = historicalFirst ? livePin : closedPin;
            var first = (DeltaLakeTableHandle) metadata.applySnapshot(session, changes, firstPin);
            var second = (DeltaLakeTableHandle) metadata.applySnapshot(session, changes, secondPin);
            Assertions.assertNotSame(first, second);
            Assertions.assertEquals(historicalFirst, first.isTimeTravel());
            Assertions.assertEquals(!historicalFirst, second.isTimeTravel());
            Assertions.assertEquals(new DeltaLakeCdfRange(1, 2, 2), first.cdf());
            Assertions.assertEquals(first.cdf(), second.cdf());
            Assertions.assertSame(first, metadata.applySnapshot(session, changes, firstPin));
            Assertions.assertSame(second, metadata.applySnapshot(session, changes, secondPin));
            Assertions.assertSame(first, metadata.applySnapshot(session, first, firstPin));
            var anotherPin = metadata.resolveTimeTravel(session, base, ConnectorTimeTravelSpec.incremental(
                    Map.of("start_version", "2", "end_version", "2"))).orElseThrow();
            var another = (DeltaLakeTableHandle) metadata.applySnapshot(session, changes, anotherPin);
            Assertions.assertEquals(new DeltaLakeCdfRange(2, 2, 2), another.cdf());
            Assertions.assertNotSame(first, another);
            Assertions.assertNotSame(second, another);
            Assertions.assertSame(another, metadata.applySnapshot(session, changes, anotherPin));
            var future = metadata.resolveTimeTravel(session, base, ConnectorTimeTravelSpec.incremental(
                    Map.of("start_version", "1", "end_version", "99"))).orElseThrow();
            Assertions.assertSame(historicalFirst ? second : first, metadata.applySnapshot(session, changes, future));
            Assertions.assertSame(first.snapshot(null, null), second.snapshot(null, null));
            Assertions.assertSame(first.snapshot(null, null), another.snapshot(null, null));
            Assertions.assertEquals(DeltaLakeTableKind.CHANGES, first.kind());
            Assertions.assertFalse(((DeltaLakeTableHandle) changes).isTimeTravel());
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    @Test
    void skipsInferredSplitsForAZeroRowMerge() throws Exception {
        commitFileRewrite(commitInfo("MERGE", ZERO_MERGE_METRICS));
        Assertions.assertEquals(0, scan(range(2, 2), null).size());
    }

    @Test
    void readsExplicitCdcFileForAZeroRowMerge() throws Exception {
        commitFileRewrite(file("cdc", "changes.parquet", false, 0), commitInfo("MERGE", ZERO_MERGE_METRICS));
        ConnectorTableHandle handle = range(2, 2);
        var ranges = connector.getScanPlanProvider(handle).planScan(null,
                ConnectorScanRequest.builder(handle, List.of()).build());
        Assertions.assertEquals(1, ranges.size());
        ConnectorScanRange change = ranges.get(0);
        Assertions.assertTrue(change.getPath().orElseThrow().endsWith("/changes.parquet"));
        Assertions.assertFalse(descriptor(change).getCdf().isSetConstantChangeType());
    }

    private static Stream<Arguments> commitsRequiringFileInference() {
        var cases = Stream.<Arguments>builder();
        cases.add(Arguments.of("WRITE", ZERO_MERGE_METRICS));
        cases.add(Arguments.of("merge", ZERO_MERGE_METRICS));
        cases.add(Arguments.of(null, ZERO_MERGE_METRICS));
        cases.add(Arguments.of("MERGE", null));
        for (String key : ZERO_MERGE_METRICS.keySet()) {
            Map<String, String> missing = new LinkedHashMap<>(ZERO_MERGE_METRICS);
            missing.remove(key);
            cases.add(Arguments.of("MERGE", missing));
            for (String value : Arrays.asList("1", "00", null)) {
                Map<String, String> metrics = new LinkedHashMap<>(ZERO_MERGE_METRICS);
                metrics.put(key, value);
                cases.add(Arguments.of("MERGE", metrics));
            }
        }
        return cases.build();
    }

    @ParameterizedTest
    @MethodSource("commitsRequiringFileInference")
    void keepsInferredFilesWithoutConclusiveZeroRowMergeMetrics(String operation, Map<String, String> metrics)
            throws Exception {
        commitFileRewrite(commitInfo(operation, metrics));
        Assertions.assertEquals(List.of("delete", "insert"), scan(range(2, 2), null).stream()
                .map(file -> file.getCdf().getConstantChangeType()).sorted().toList());
    }

    @Test
    void prioritizesCdcPairsBothVectorsAndPreservesRemovedVector() throws Exception {
        commit(1, file("add", "part%20a.parquet", true, 1));
        commit(2, file("remove", "part%20a.parquet", true, 1), file("add", "part%20a.parquet", true, 2));
        commit(3, file("remove", "part%20a.parquet", true, 2), file("add", "part%20a.parquet", true, 2));
        commit(4, file("remove", "part%20a.parquet", true, 2), file("add", "new.parquet", true, 0),
                file("cdc", "physical.parquet", false, 0));
        commit(5, file("add", "optimized.parquet", false, 0), file("remove", "new.parquet", false, 0));
        commit(6, file("remove", "new.parquet", true, 2));
        List<TDeltaLakeFileDesc> result = scan(range(1, 6), null);
        Assertions.assertEquals(List.of(1L, 2L, 2L, 4L, 6L),
                result.stream().map(x -> x.getCdf().getCommitVersion()).toList());
        Assertions.assertEquals(List.of(1001L, 1002L, 1002L, 1004L, 1006L),
                result.stream().map(x -> x.getCdf().getCommitTimestampMillis()).toList());
        Assertions.assertEquals(2, result.get(1).getDeletionVector().getCardinality());
        Assertions.assertEquals(1, result.get(1).getCdf().getBaseDeletionVector().getCardinality());
        Assertions.assertEquals("delete", result.get(1).getCdf().getConstantChangeType());
        Assertions.assertEquals(TDeltaLakeCdfRowFilterMode.KEEP_DELETION_VECTOR_DIFF,
                result.get(2).getCdf().getRowFilterMode());
        Assertions.assertEquals("insert", result.get(2).getCdf().getConstantChangeType());
        Assertions.assertEquals(2, result.get(2).getCdf().getBaseDeletionVector().getCardinality());
        Assertions.assertFalse(result.get(3).getCdf().isSetConstantChangeType());
        Assertions.assertEquals(2, result.get(4).getDeletionVector().getCardinality());
        ConnectorComparison preimage = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("_change_type", ConnectorType.of("STRING")),
                ConnectorLiteral.ofString("update_preimage"));
        Assertions.assertEquals(1, scan(range(1, 6), preimage).size());
    }

    @ParameterizedTest(name = "paired remove has partitionValues={0}, size={1}")
    @CsvSource({"false, false", "true, false", "false, true"})
    void restoresRowsFromANonExtendedRemoveUsingPairedAddMetadata(boolean hasPartitions, boolean hasSize)
            throws Exception {
        writeDvRestore(hasPartitions, hasSize, false);
        assertRestoredSplit(range(3, 3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void recoversExpiredRestorePartitionsInEitherActionOrder(boolean addFirst) throws Exception {
        writeDvRestore(false, false, addFirst);
        checkpointAndExpireEarlierCommits(3);
        commit(4, commitInfo("SET TBLPROPERTIES", Map.of()));

        for (long end : List.of(3L, 4L)) {
            // Single-commit windows keep file actions; wider windows read the narrow projection.
            var handle = range(3, end);
            assertRestoredSplit(handle);
            var provider = connector.getScanPlanProvider(handle);
            Assertions.assertEquals("p", provider.getScanNodeProperties(null, handle, List.of(), Optional.empty())
                    .get(ScanNodePropertyKeys.PATH_PARTITION_KEYS));
            var column = new ConnectorColumnRef("p", ConnectorType.of("STRING"));
            for (String value : List.of("west", "east")) {
                var filter = new ConnectorComparison(ConnectorComparison.Operator.EQ, column,
                        ConnectorLiteral.ofString(value));
                Assertions.assertEquals(value.equals("west") ? 1 : 0, scan(handle, filter).size());
            }
        }
    }

    private void writeDvRestore(boolean hasPartitions, boolean hasSize, boolean addFirst) throws Exception {
        Map<String, Object> protocol = Map.of("minReaderVersion", 3, "minWriterVersion", 7,
                "readerFeatures", List.of("deletionVectors"),
                "writerFeatures", List.of("deletionVectors", "changeDataFeed"));
        var schema = BASE.add("p", StringType.STRING);
        var properties = Map.of("delta.enableChangeDataFeed", "true", "delta.enableDeletionVectors", "true");
        DeltaLakeTestTables.commit(table, 0, "cdf-table", schema, List.of("p"), protocol, properties, null, 1000L);
        String path = "p=west/restored%20file.parquet";
        String encoded = "p%3Dwest/restored%20file%2Eparquet";
        Map<String, String> partitions = Map.of("p", "west");
        Map<String, Object> add = Map.of("path", path, "dataChange", true, "size", 73,
                "partitionValues", partitions, "modificationTime", 1000);
        String added = JSON.writeValueAsString(Map.of("add", add));
        commit(1, added);
        Map<String, Object> dv = Map.of("storageType", "p", "pathOrInlineDv", "file:///old-dv",
                "sizeInBytes", 20, "cardinality", 2);
        Map<String, Object> previous = new LinkedHashMap<>(add);
        previous.put("path", encoded);
        previous.put("deletionVector", dv);
        commit(2, file("remove", path, true, 0), JSON.writeValueAsString(Map.of("add", previous)));
        Map<String, Object> remove = new LinkedHashMap<>(Map.of("path", encoded, "dataChange", true,
                "extendedFileMetadata", false, "deletionVector", dv));
        if (hasPartitions) {
            remove.put("partitionValues", partitions);
        }
        if (hasSize) {
            remove.put("size", add.get("size"));
        }
        String removed = JSON.writeValueAsString(Map.of("remove", remove));
        Path restore = DeltaLakeTestTables.commit(table, 3, "cdf-table", schema, List.of("p"), protocol,
                properties, null, 3000L);
        List<String> actions = addFirst ? List.of(added, removed) : List.of(removed, added);
        Files.writeString(restore, commitInfo("RESTORE", Map.of()) + "\n" + String.join("\n", actions) + "\n",
                StandardOpenOption.APPEND);
    }

    private void assertRestoredSplit(ConnectorTableHandle handle) {
        // No data file is created, so an unnecessary file-status lookup would fail.
        var ranges = connector.getScanPlanProvider(handle).planScan(null,
                ConnectorScanRequest.builder(handle, List.of()).build());
        Assertions.assertEquals(1, ranges.size());
        ConnectorScanRange restored = ranges.get(0);
        Assertions.assertTrue(restored.getPath().orElseThrow().endsWith("/p=west/restored file.parquet"));
        Assertions.assertEquals(Map.of("p", "west"), restored.getPartitionValues());
        Assertions.assertEquals(73, restored.getFileSize());
        TDeltaLakeFileDesc desc = descriptor(restored);
        Assertions.assertEquals("insert", desc.getCdf().getConstantChangeType());
        Assertions.assertEquals(TDeltaLakeCdfRowFilterMode.KEEP_DELETION_VECTOR_DIFF, desc.getCdf().getRowFilterMode());
        Assertions.assertEquals(2, desc.getDeletionVector().getCardinality());
        Assertions.assertFalse(desc.getCdf().isSetBaseDeletionVector());
    }

    @Test
    void decodesPathsAndBinaryPartitionsAndResolvesMissingRemoveSize() throws Exception {
        StructType schema = BASE.add("p", BinaryType.BINARY);
        DeltaLakeTestTables.commit(table, 0, "cdf-table", schema, List.of("p"), PROTOCOL,
                Map.of("delta.enableChangeDataFeed", "true"), null, 1000L);
        Path data = table.resolve("a b.parquet");
        Files.write(data, new byte[23]);
        Map<String, Object> remove = new LinkedHashMap<>();
        remove.put("path", "a%20b.parquet");
        remove.put("partitionValues", Map.of("p", "A/B"));
        remove.put("dataChange", true);
        commit(1, JSON.writeValueAsString(Map.of("remove", remove)));
        ConnectorTableHandle handle = range(1, 1);
        var ranges = connector.getScanPlanProvider(handle).planScan(null,
                ConnectorScanRequest.builder(handle, List.of()).build());
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(23, ranges.get(0).getFileSize());
        Assertions.assertTrue(ranges.get(0).getPath().orElseThrow().endsWith("a b.parquet"));
        TFileRangeDesc wire = new TFileRangeDesc();
        ranges.get(0).populateRangeParams(new TTableFormatFileDesc(), wire);
        Assertions.assertEquals(List.of("0x412F42"), wire.getColumnsFromPath());
        remove.remove("partitionValues");
        commit(2, JSON.writeValueAsString(Map.of("remove", remove)));
        Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class, () -> scan(range(2, 2), null))
                .getMessage().contains("Missing CDF partition value"));
    }

    @Test
    void resolvesMixedTimestampBoundsAcrossIctEnablementAndReturnsEmptyGaps() throws Exception {
        commit(1, file("add", "before.parquet", true, 0));
        long ict = 1_700_000_000_000L;
        Map<String, Object> protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                "writerFeatures", List.of("inCommitTimestamp", "changeDataFeed"));
        Map<String, String> config = Map.of("delta.enableChangeDataFeed", "true",
                "delta.enableInCommitTimestamps", "true", "delta.inCommitTimestampEnablementVersion", "2",
                "delta.inCommitTimestampEnablementTimestamp", Long.toString(ict));
        DeltaLakeTestTables.commit(table, 2, "cdf-table", BASE, List.of(), protocol, config, ict, 1000L);
        commit(3, "{\"commitInfo\":{\"inCommitTimestamp\":" + (ict + 200) + "}}",
                file("add", "after.parquet", true, 0));
        ConnectorTableHandle base = base();
        var both = pin(base, Map.of("start_version", "1", "end_timestamp", Instant.ofEpochMilli(ict).toString()));
        Assertions.assertEquals(new DeltaLakeCdfRange(1, 2, 2), DeltaLakeCdfRange.fromPin(both));
        String gap = Instant.ofEpochMilli(ict + 10).toString();
        var empty = pin(base, Map.of("start_timestamp", gap, "end_timestamp", gap));
        Assertions.assertEquals(new DeltaLakeCdfRange(3, 2, 2), DeltaLakeCdfRange.fromPin(empty));
        Assertions.assertEquals("time-travel", both.getProperties().get(DeltaLakeConnectorMetadata.READ_MODE));
        Assertions.assertEquals("time-travel", empty.getProperties().get(DeltaLakeConnectorMetadata.READ_MODE));
        var closedAtLatest = pin(base, Map.of("start_version", "1", "end_version", "3"));
        Assertions.assertEquals("time-travel",
                closedAtLatest.getProperties().get(DeltaLakeConnectorMetadata.READ_MODE));
        var changes = metadata.getSysTableHandle(null, base, "changes").orElseThrow();
        var closed = (DeltaLakeTableHandle) metadata.applySnapshot(null, changes, both);
        Assertions.assertTrue(closed.isTimeTravel());
        Assertions.assertEquals(DeltaLakeCdfRange.fromPin(both), closed.cdf());
        for (var bounds : List.of(Map.of("start_version", "1"),
                Map.of("start_version", "1", "end_version", "99"))) {
            var live = pin(base, bounds);
            Assertions.assertEquals(3, live.getSnapshotId());
            Assertions.assertEquals("ordinary", live.getProperties().get(DeltaLakeConnectorMetadata.READ_MODE));
            var liveHandle = (DeltaLakeTableHandle) metadata.applySnapshot(null, changes, live);
            Assertions.assertFalse(liveHandle.isTimeTravel());
            Assertions.assertEquals(DeltaLakeCdfRange.fromPin(live), liveHandle.cdf());
        }
        Assertions.assertEquals("time-travel", pin(base, Map.of("start_version", "1", "end_timestamp",
                Instant.ofEpochMilli(ict + 200).toString())).getProperties().get(DeltaLakeConnectorMetadata.READ_MODE));
        Assertions.assertThrows(DorisConnectorException.class, () -> pin(base, Map.of("start_version", "1",
                "end_timestamp", Instant.ofEpochMilli(ict + 999).toString())));
        Assertions.assertEquals(3, pin(base, Map.of("start_timestamp", gap, "end_version", "3")).getSnapshotId());
        Assertions.assertThrows(RuntimeException.class, () -> pin(base, Map.of("start_version", "0",
                "end_timestamp", Instant.ofEpochMilli(999).toString())));
        Assertions.assertThrows(RuntimeException.class, () -> pin(base, Map.of("start_timestamp",
                Instant.ofEpochMilli(ict + 201).toString())));
    }

    @Test
    void emptyTimestampRangesValidateTheEndSnapshot() throws Exception {
        Map<String, String> enabled = Map.of("delta.enableChangeDataFeed", "true");
        Map<String, Object> geospatial = Map.of("minReaderVersion", 3, "minWriterVersion", 7,
                "readerFeatures", List.of("geospatial"), "writerFeatures", List.of("geospatial", "changeDataFeed"));
        DeltaLakeTestTables.commit(table, 1, "cdf-table", BASE, List.of(), PROTOCOL,
                Map.of("delta.enableChangeDataFeed", "false"), null, 3000L);
        DeltaLakeTestTables.commit(table, 2, "cdf-table", BASE, List.of(), geospatial, enabled, null, 6000L);
        DeltaLakeTestTables.commit(table, 3, "cdf-table", BASE, List.of(), PROTOCOL, enabled, null, 9000L);
        ConnectorTableHandle base = base();

        Assertions.assertEquals(new DeltaLakeCdfRange(1, 0, 0),
                DeltaLakeCdfRange.fromPin(pin(base, timestampBounds(1500, 2500))));
        var unsupported = Assertions.assertThrows(DorisConnectorException.class,
                () -> pin(base, timestampBounds(7000, 8000)));
        Assertions.assertTrue(unsupported.getMessage().contains("Unsupported Delta Lake reader features [geospatial]"),
                unsupported.getMessage());
        var disabled = Assertions.assertThrows(DorisConnectorException.class,
                () -> pin(base, timestampBounds(4000, 5000)));
        Assertions.assertEquals("Change data feed was not enabled at version 1", disabled.getMessage());
    }

    private static Map<String, String> timestampBounds(long startMillis, long endMillis) {
        return Map.of("start_timestamp", Instant.ofEpochMilli(startMillis).toString(),
                "end_timestamp", Instant.ofEpochMilli(endMillis).toString());
    }

    @Test
    void replacePinsTheOwnerAndTheEndVersionMetadataIndependently() throws Exception {
        DeltaLakeTestTables.commit(table, 1, "replacement", BASE, List.of(), PROTOCOL,
                Map.of("delta.enableChangeDataFeed", "true"), null, 2000L);
        var session = new TestingConnectorSession("replace-cdf");
        var owner = metadata.getTableHandle(session, "db", "events").orElseThrow();
        var changes = metadata.getSysTableHandle(session, owner, "changes").orElseThrow();
        ConnectorMvccSnapshot oldPin = metadata.resolveTimeTravel(session, owner,
                ConnectorTimeTravelSpec.incremental(Map.of("start_version", "0", "end_version", "0"))).orElseThrow();
        for (long end : List.of(0L, 1L)) {
            var bounds = ConnectorTimeTravelSpec.incremental(Map.of("start_version", "0", "end_version",
                    Long.toString(end)));
            var pin = metadata.resolveTimeTravel(session, owner, bounds).orElseThrow();
            Assertions.assertEquals("replacement", pin.getProperties().get(DeltaLakeConnectorMetadata.TABLE_ID));
            String expected = end == 0 ? "cdf-table" : "replacement";
            Assertions.assertEquals(expected, pin.getProperties().get(DeltaLakeConnectorMetadata.SNAPSHOT_TABLE_ID));
            var resolved = (DeltaLakeTableHandle) metadata.applySnapshot(session, changes, pin);
            Assertions.assertEquals(expected, resolved.getSnapshotTableId());
            Assertions.assertEquals("replacement", resolved.getTableId());
        }
        DeltaLakeTestTables.commit(table, 0, "different-v0", BASE, List.of(), PROTOCOL,
                Map.of("delta.enableChangeDataFeed", "true"), null, 1000L);
        var error = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.applySnapshot(null, changes, oldPin));
        Assertions.assertTrue(error.getMessage().contains("recreated during the statement"));
    }

    @Test
    void changedPhysicalNameIsIncompatibleEvenWhenLogicalNameAndIdMatch() {
        FieldMetadata old = FieldMetadata.builder().putLong("delta.columnMapping.id", 1L)
                .putString("delta.columnMapping.physicalName", "old-physical").build();
        FieldMetadata revised = FieldMetadata.builder().putLong("delta.columnMapping.id", 1L)
                .putString("delta.columnMapping.physicalName", "new-physical").build();
        StructType first = new StructType().add(new StructField("id", IntegerType.INTEGER, true, old));
        StructType second = new StructType().add(new StructField("id", IntegerType.INTEGER, true, revised));
        Assertions.assertFalse(DeltaLakeCdfRange.compatible(first, second, true));
        Assertions.assertTrue(DeltaLakeCdfRange.compatible(first, first, true));
    }

    @ParameterizedTest
    @CsvSource({"none,p,false", "p,none,false", "a,b,false", "none,p,true", "p,none,true", "a,b,true"})
    void prunesChangesWithTheConstantsAvailableOnEachFile(String oldKey, String newKey, boolean truncated)
            throws Exception {
        List<String> oldLayout = oldKey.equals("none") ? List.of() : List.of(oldKey);
        List<String> newLayout = newKey.equals("none") ? List.of() : List.of(newKey);
        StructType schema = BASE.add("p", StringType.STRING).add("a", StringType.STRING).add("b", StringType.STRING);
        Map<String, String> config = Map.of("delta.enableChangeDataFeed", "true");
        var oldLog = DeltaLakeTestTables.commit(table, 0, "cdf-table", schema, oldLayout, PROTOCOL, config,
                null, 1000L);
        var newLog = DeltaLakeTestTables.commit(table, 1, "cdf-table", schema, newLayout, PROTOCOL, config,
                null, 2000L);
        Map<String, String> oldValues = oldLayout.isEmpty() ? Map.of() : Map.of(oldKey, "old");
        Map<String, String> newValues = newLayout.isEmpty() ? Map.of() : Map.of(newKey, "new");
        String oldAdd = JSON.writeValueAsString(Map.of("add", Map.of("path", "old.parquet",
                "partitionValues", oldValues, "size", 50, "modificationTime", 1000, "dataChange", true)));
        String remove = JSON.writeValueAsString(Map.of("remove", Map.of("path", "old.parquet",
                "partitionValues", oldValues, "size", 50, "dataChange", true)));
        String newAdd = JSON.writeValueAsString(Map.of("add", Map.of("path", "new.parquet",
                "partitionValues", newValues, "size", 50, "modificationTime", 2000, "dataChange", true)));
        Files.writeString(oldLog, oldAdd + "\n", StandardOpenOption.APPEND);
        Files.writeString(newLog, remove + "\n" + newAdd + "\n", StandardOpenOption.APPEND);
        if (truncated) {
            checkpointAndExpireEarlierCommits(1);
        }
        for (long start : truncated ? List.of(1L) : List.of(0L, 1L)) {
            var handle = range(start, 1);
            var provider = connector.getScanPlanProvider(handle);
            var unbound = ((DeltaLakeTableHandle) handle).withCdf(null);
            Assertions.assertTrue(provider.getPathPartitionKeys(null, unbound).isEmpty());
            List<String> keys = Stream.concat(oldLayout.stream(), newLayout.stream()).distinct().toList();
            Assertions.assertEquals(keys, provider.getPathPartitionKeys(null, handle).orElseThrow());
            String union = String.join(",", keys);
            Assertions.assertEquals(union, provider.getScanNodeProperties(null, handle, List.of(), Optional.empty())
                    .get(ScanNodePropertyKeys.PATH_PARTITION_KEYS));
            var splits = provider.planScan(null, ConnectorScanRequest.builder(handle, List.of()).build());
            Assertions.assertEquals(start == 0 ? 3 : 2, splits.size());
            for (var split : splits) {
                boolean oldFile = split.getPath().orElseThrow().endsWith("/old.parquet");
                Assertions.assertEquals(oldFile ? oldValues : newValues, split.getPartitionValues());
            }
            String key = newLayout.isEmpty() ? oldKey : newKey;
            var filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef(key, ConnectorType.of("STRING")), ConnectorLiteral.ofString("unmatched"));
            var kept = provider.planScan(null, ConnectorScanRequest.builder(handle, List.of())
                    .filter(Optional.of(filter)).build());
            Assertions.assertEquals(newLayout.isEmpty() ? 1 : (start == 0 ? 2 : 1), kept.size());
            for (var split : kept) {
                Assertions.assertFalse(split.getPartitionValues().containsKey(key));
            }
        }
    }

    private void checkpointAndExpireEarlierCommits(int version) throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        TableManager.loadSnapshot(table.toString()).atVersion(version).build(engine).writeCheckpoint(engine);
        for (int i = 0; i < version; i++) {
            Files.delete(table.resolve(String.format("_delta_log/%020d.json", i)));
        }
    }

    @ParameterizedTest
    @CsvSource({"name", "id"})
    void recoversOnlyTheMappedKeysPresentOnEachRemoveInAWideRange(String mode) throws Exception {
        FieldMetadata physical = FieldMetadata.builder().putLong("delta.columnMapping.id", 1L)
                .putString("delta.columnMapping.physicalName", "physical-p").build();
        StructType schema = new StructType().add(new StructField("p", StringType.STRING, true, physical));
        var config = Map.of("delta.enableChangeDataFeed", "true", "delta.columnMapping.mode", mode,
                "delta.columnMapping.maxColumnId", "1");
        var protocol = Map.<String, Object>of("minReaderVersion", 2, "minWriterVersion", 5);
        DeltaLakeTestTables.commit(table, 0, "cdf-table", schema, List.of("p"), protocol, config, null, 1000L);
        Path change = DeltaLakeTestTables.commit(table, 1, "cdf-table", schema, List.of(), protocol, config,
                null, 2000L);
        String keyed = JSON.writeValueAsString(Map.of("remove", Map.of("path", "keyed.parquet",
                "partitionValues", Map.of("physical-p", "west"), "size", 50, "dataChange", true)));
        Files.writeString(change, keyed + "\n" + file("remove", "unpartitioned.parquet", true, 0) + "\n",
                StandardOpenOption.APPEND);
        checkpointAndExpireEarlierCommits(1);
        commit(2, file("add", "new.parquet", true, 0));

        var handle = range(1, 2);
        var provider = connector.getScanPlanProvider(handle);
        Assertions.assertEquals("p", provider.getScanNodeProperties(null, handle, List.of(), Optional.empty())
                .get(ScanNodePropertyKeys.PATH_PARTITION_KEYS));
        var splits = provider.planScan(null, ConnectorScanRequest.builder(handle, List.of()).build());
        Assertions.assertEquals(3, splits.size());
        for (var split : splits) {
            boolean keyedFile = split.getPath().orElseThrow().endsWith("/keyed.parquet");
            Assertions.assertEquals(keyedFile ? Map.of("p", "west") : Map.of(), split.getPartitionValues());
        }
        var filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("p", ConnectorType.of("STRING")), ConnectorLiteral.ofString("east"));
        var kept = provider.planScan(null, ConnectorScanRequest.builder(handle, List.of())
                .filter(Optional.of(filter)).build());
        Assertions.assertEquals(2, kept.size());
        Assertions.assertTrue(kept.stream().allMatch(split -> split.getPartitionValues().isEmpty()));
    }

    @Test
    void skipsAddPathLookupsWhenRemovesSupplyPartitionKeys() throws Exception {
        var schema = BASE.add("p", StringType.STRING);
        var properties = Map.of("delta.enableChangeDataFeed", "true");
        Path previous = DeltaLakeTestTables.commit(table, 0, "cdf-table", schema, List.of("p"), PROTOCOL,
                properties, null, 1000L);
        String oldPath = "p=west/old.parquet";
        var partitions = Map.of("p", "west");
        String oldAdd = JSON.writeValueAsString(Map.of("add", Map.of("path", oldPath, "partitionValues", partitions,
                "size", 50, "modificationTime", 1000, "dataChange", true)));
        Files.writeString(previous, oldAdd + "\n", StandardOpenOption.APPEND);

        Path retained = DeltaLakeTestTables.commit(table, 1, "cdf-table", schema, List.of(), PROTOCOL,
                properties, null, 2000L);
        List<String> actions = new ArrayList<>();
        actions.add(JSON.writeValueAsString(Map.of("remove", Map.of("path", oldPath, "partitionValues", partitions,
                "size", 50, "dataChange", true))));
        for (int i = 0; i < 4096; i++) {
            actions.add(file("add", "new-" + i + ".parquet", true, 0));
        }
        Files.write(retained, actions, StandardOpenOption.APPEND);
        checkpointAndExpireEarlierCommits(1);
        commit(2, commitInfo("SET TBLPROPERTIES", Map.of()));

        var engine = DefaultEngine.create(new Configuration());
        var snapshot = TableManager.loadSnapshot(table.toString()).build(engine);
        var fs = engine.getFileSystemClient();
        var files = List.of(fs.getFileStatus(retained.toUri().toString()),
                fs.getFileStatus(retained.resolveSibling("00000000000000000002.json").toUri().toString()));
        for (long end : List.of(1L, 2L)) {
            var change = new DeltaLakeCdfLog(engine, files, snapshot).commits(1, end).get(0);
            var calls = new AtomicInteger();
            Set<String> keys = change.removedPartitionKeys(engine, path -> {
                calls.incrementAndGet();
                return path;
            });
            Assertions.assertEquals(Set.of("p"), keys);
            Assertions.assertEquals(0, calls.get(), "Path lookups for CDF interval [1, " + end + "]");
        }
    }

    private static Stream<List<String>> addsWithoutUsablePartitionValues() throws Exception {
        return Stream.of(List.of(), List.of(file("add", "other.parquet", true, 0)),
                List.of(file("add", "old.parquet", false, 0)));
    }

    @ParameterizedTest
    @MethodSource("addsWithoutUsablePartitionValues")
    void missingRemovePartitionMapAfterLogCleanupIsNotAnEmptyMap(List<String> adds) throws Exception {
        definition(1, BASE, true);
        String remove = JSON.writeValueAsString(Map.of("remove", Map.of("path", "old.parquet",
                "size", 50, "dataChange", true)));
        List<String> changes = new ArrayList<>(adds);
        changes.add(remove);
        Files.writeString(table.resolve("_delta_log/00000000000000000001.json"), String.join("\n", changes) + "\n",
                StandardOpenOption.APPEND);
        checkpointAndExpireEarlierCommits(1);
        var error = Assertions.assertThrows(DorisConnectorException.class, () -> scan(range(1, 1), null));
        Assertions.assertTrue(error.getMessage().contains("Missing CDF partition values on remove"), error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyAPresentPartitionMapCanSupplyAnEmptyLayout(boolean hasMap) throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        var snapshot = TableManager.loadSnapshot(table.toString()).build(engine);
        var action = Map.of("path", "old.parquet", "size", 50, "dataChange", true);
        Map<String, Object> add = new LinkedHashMap<>(action);
        add.put("modificationTime", 1000);
        if (hasMap) {
            add.put("partitionValues", Map.of());
        }
        commit(1, JSON.writeValueAsString(Map.of("remove", action)), JSON.writeValueAsString(Map.of("add", add)));
        // AddFile requires partitionValues for a real checkpoint. Decode the CDF projection directly
        // to exercise a malformed add as well as a legitimate unpartitioned one.
        var file = engine.getFileSystemClient().getFileStatus(
                table.resolve("_delta_log/00000000000000000001.json").toUri().toString());
        var change = new DeltaLakeCdfLog(engine, List.of(file), snapshot).commits(1, 1).get(0);
        if (hasMap) {
            Assertions.assertTrue(change.removedPartitionKeys(engine, path -> path).isEmpty());
        } else {
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> change.removedPartitionKeys(engine, path -> path));
            Assertions.assertTrue(error.getMessage().contains("Missing CDF partition values on remove"));
        }
    }

    @Test
    void pinsTheHistoricalSchemaAndRejectsDisabledMissingAndIncompatibleIntervals() throws Exception {
        commit(1, file("add", "old.parquet", true, 0));
        StructType added = BASE.add("label", StringType.STRING);
        definition(2, added, true);
        definition(3, added, false);
        definition(4, added, true);
        definition(5, new StructType().add("id", LongType.LONG).add("label", StringType.STRING), true);
        Assertions.assertEquals(List.of("id", "_change_type", "_commit_version", "_commit_timestamp"),
                List.copyOf(metadata.getColumnHandles(null, range(0, 1)).keySet()));
        Assertions.assertTrue(metadata.getColumnHandles(null, range(1, 2)).containsKey("label"));
        Assertions.assertThrows(RuntimeException.class, () -> range(2, 4));
        Assertions.assertThrows(RuntimeException.class, () -> range(4, 5));
        Assertions.assertEquals(5, ((DeltaLakeTableHandle) range(5, 99)).getVersion());
        Assertions.assertThrows(RuntimeException.class, () -> range(5, 2));
        Assertions.assertThrows(RuntimeException.class, () -> range(6, 8));
        Assertions.assertThrows(RuntimeException.class, () -> metadata.applySnapshot(null, base(),
                pin(base(), Map.of("start_version", "5"))));
        Files.delete(table.resolve("_delta_log/00000000000000000001.json"));
        Assertions.assertThrows(RuntimeException.class, () -> range(0, 2));
    }
}
