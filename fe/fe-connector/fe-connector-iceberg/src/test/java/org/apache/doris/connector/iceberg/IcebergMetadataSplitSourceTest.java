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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.scan.ConnectorScanContext;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataTask;
import org.apache.iceberg.DorisMetadataRows;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;

class IcebergMetadataSplitSourceTest {
    private static final Schema TEXT = new Schema(Types.NestedField.optional(1, "value", Types.StringType.get()));

    @Test
    void nestedKeysAreRemovedWhileOrdinaryBinaryAndSameNamedStatisticsSurvive() throws Exception {
        Schema nested = new Schema(DataFile.KEY_METADATA, DataFile.LOWER_BOUNDS);
        Schema statistics = new Schema(Types.NestedField.optional(9999, "key_metadata", Types.StringType.get()));
        Schema schema = new Schema(Types.NestedField.optional(1, "data_file", nested.asStruct()),
                Types.NestedField.optional(2, "readable_metrics", statistics.asStruct()),
                Types.NestedField.optional(3, "ordinary_binary", Types.BinaryType.get()));
        GenericRecord child = GenericRecord.create(nested);
        child.setField("key_metadata", ByteBuffer.wrap("secret-key-carrier".getBytes(StandardCharsets.UTF_8)));
        child.setField("lower_bounds", java.util.Map.of(1, ByteBuffer.wrap(new byte[] {0, (byte) 255})));
        GenericRecord row = GenericRecord.create(schema);
        row.setField("data_file", child);
        GenericRecord metrics = GenericRecord.create(statistics);
        metrics.setField("key_metadata", "public-statistic");
        row.setField("readable_metrics", metrics);
        ByteBuffer binary = ByteBuffer.wrap(new byte[] {9, 0, (byte) 255, 8});
        binary.position(1);
        binary.limit(3);
        row.setField("ordinary_binary", binary.asReadOnlyBuffer());
        DorisMetadataRows.CopiedRow copy = DorisMetadataRows.copy(row, schema);
        String serialized = IcebergSystemTableSerialization.serializeMetadataRows(
                DorisMetadataRows.task(schema, List.of(copy.row())), 65536);
        byte[] wire = java.util.Base64.getMimeDecoder().decode(serialized);
        Assertions.assertFalse(new String(wire, StandardCharsets.ISO_8859_1).contains("secret-key-carrier"));
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(serialized);
        try (CloseableIterable<StructLike> values = task.asDataTask().rows()) {
            StructLike value = values.iterator().next();
            StructLike file = value.get(0, StructLike.class);
            Assertions.assertNull(file.get(0, Object.class));
            Assertions.assertEquals(java.util.Map.of(1, ByteBuffer.wrap(new byte[] {0, (byte) 255})),
                    file.get(1, Object.class));
            Assertions.assertEquals("public-statistic", value.get(1, StructLike.class).get(0, Object.class));
            Assertions.assertEquals(ByteBuffer.wrap(new byte[] {0, (byte) 255}), value.get(2, ByteBuffer.class));
        }
        Assertions.assertNotNull(child.getField("key_metadata"));
        Assertions.assertEquals(1, binary.position());
    }

    @Test
    void synchronousCollectionRejectsAggregateRetentionAndClosesItsSource() throws Exception {
        GenericRecord row = GenericRecord.create(TEXT);
        row.setField("value", "large-value-".repeat(10000));
        IcebergMetadataSplitSource source = source(TEXT, Collections.nCopies(20, row), new ConnectorScanContext());
        IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                () -> source.collectForPlanning(1L << 20));
        Assertions.assertTrue(failure.getMessage().contains("METADATA_PLAN_TOO_LARGE"));
        Assertions.assertFalse(source.hasNext());
    }

    @Test
    void oversizedRowsAndStreamingSerializationFailClosed() {
        GenericRecord row = GenericRecord.create(TEXT);
        row.setField("value", "x".repeat(1 << 20));
        Assertions.assertThrows(IllegalArgumentException.class, () -> DorisMetadataRows.copy(row, TEXT));
        row.setField("value", "bounded-row".repeat(1000));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> IcebergSystemTableSerialization.serializeMetadataRows(
                        DorisMetadataRows.task(TEXT, List.of(row)), 1024));
    }

    @Test
    void cancellationPrecedesAnyMetadataLoad() throws Exception {
        ConnectorScanContext context = new ConnectorScanContext();
        AtomicInteger loads = new AtomicInteger();
        IcebergMetadataSplitSource source = new IcebergMetadataSplitSource(() -> {
            loads.incrementAndGet();
            return CloseableIterable.withNoopClose(List.of());
        }, TEXT, context, null);
        context.cancel();
        Assertions.assertThrows(CancellationException.class, source::hasNext);
        Assertions.assertEquals(0, loads.get());
        Assertions.assertFalse(source.hasNext());
        source.close();
    }

    @Test
    void writableBinaryBoundsBelongToEachDetachedRow() throws Exception {
        Schema schema = new Schema(DataFile.LOWER_BOUNDS);
        GenericRecord row = GenericRecord.create(schema);
        byte[] reused = new byte[] {1, 2, 3, 4};
        ByteBuffer borrowed = ByteBuffer.wrap(reused);
        row.setField("lower_bounds", Map.of(1, borrowed));
        DorisMetadataRows.CopiedRow first = DorisMetadataRows.copy(row, schema);
        // Manifest readers reuse a writable array before the detached batch is serialized.
        reused[0] = 9;
        DorisMetadataRows.CopiedRow second = DorisMetadataRows.copy(row, schema);
        String serialized = IcebergSystemTableSerialization.serializeMetadataRows(
                DorisMetadataRows.task(schema, List.of(first.row(), second.row())), 65536);
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(serialized);
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
            java.util.Iterator<StructLike> values = rows.iterator();
            Assertions.assertEquals(Map.of(1, ByteBuffer.wrap(new byte[] {1, 2, 3, 4})),
                    values.next().get(0, Object.class));
            Assertions.assertEquals(Map.of(1, ByteBuffer.wrap(new byte[] {9, 2, 3, 4})),
                    values.next().get(0, Object.class));
            Assertions.assertFalse(values.hasNext());
        }
        Assertions.assertEquals(0, borrowed.position());
    }

    @Test
    void wideReadableMetricsKeepSchemaLocalKeyIds() throws Exception {
        Schema schema = metadataSchema(MetadataTableType.FILES);
        Assertions.assertTrue(schema.findColumnName(519).startsWith("readable_metrics."));
        GenericRecord row = populatedStruct(schema.asStruct(), 519, 7L);
        DorisMetadataRows.CopiedRow copy = DorisMetadataRows.copy(row, schema);
        String serialized = IcebergSystemTableSerialization.serializeMetadataRows(
                DorisMetadataRows.task(schema, List.of(copy.row())), 65536);
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(serialized);
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
            Assertions.assertEquals(7L, fieldValue(rows.iterator().next(), schema.asStruct(), 519));
        }
    }

    @Test
    void allManifestsRedactsItsOwnKeyMetadataField() throws Exception {
        Schema schema = metadataSchema(MetadataTableType.ALL_MANIFESTS);
        int keyId = schema.findField("key_metadata").fieldId();
        Assertions.assertEquals(19, keyId);
        String secret = "synthetic-manifest-carrier";
        GenericRecord row = populatedStruct(schema.asStruct(), keyId,
                ByteBuffer.wrap(secret.getBytes(StandardCharsets.UTF_8)));
        DorisMetadataRows.CopiedRow copy = DorisMetadataRows.copy(row, schema);
        String serialized = IcebergSystemTableSerialization.serializeMetadataRows(
                DorisMetadataRows.task(schema, List.of(copy.row())), 65536);
        Assertions.assertFalse(new String(java.util.Base64.getMimeDecoder().decode(serialized),
                StandardCharsets.ISO_8859_1).contains(secret));
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(serialized);
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
            Assertions.assertNull(fieldValue(rows.iterator().next(), schema.asStruct(), keyId));
        }
    }

    @Test
    void promotedNestedBinaryUsesItsOriginalMetadataPath() throws Exception {
        Schema metadata = metadataSchema(MetadataTableType.FILES, true);
        for (boolean carrier : new boolean[] {false, true}) {
            Schema projected = new Schema(metadata.findField(carrier ? "key_metadata" : "partition.key_metadata"));
            GenericRecord row = GenericRecord.create(projected);
            row.setField("key_metadata", ByteBuffer.wrap(new byte[] {1, 2, 3}));
            FileScanTask task = DorisMetadataRows.task(projected, List.of(row));
            try (IcebergMetadataSplitSource source = new IcebergMetadataSplitSource(
                    () -> CloseableIterable.withNoopClose(List.of(task)), projected, metadata,
                    new ConnectorScanContext(), null)) {
                IcebergScanRange range = (IcebergScanRange) source.next();
                FileScanTask decoded = IcebergSystemTableSerialization.deserializeFromBase64(
                        range.getSerializedSplit());
                try (CloseableIterable<StructLike> rows = decoded.asDataTask().rows()) {
                    Object value = rows.iterator().next().get(0, Object.class);
                    Assertions.assertEquals(carrier ? null : ByteBuffer.wrap(new byte[] {1, 2, 3}), value);
                }
                Assertions.assertFalse(source.hasNext());
            }
        }
    }

    private static Schema metadataSchema(MetadataTableType type) throws Exception {
        return metadataSchema(type, false);
    }

    private static Schema metadataSchema(MetadataTableType type, boolean partitioned) throws Exception {
        List<Types.NestedField> fields = new ArrayList<>();
        for (int id = 1; id <= 54; id++) {
            fields.add(Types.NestedField.optional(id, "c" + id, Types.LongType.get()));
        }
        if (partitioned) {
            fields.add(Types.NestedField.optional(55, "key_metadata", Types.BinaryType.get()));
        }
        Schema dataSchema = new Schema(fields);
        PartitionSpec spec = partitioned ? PartitionSpec.builderFor(dataSchema).identity("key_metadata").build()
                : PartitionSpec.unpartitioned();
        try (InMemoryCatalog catalog = new InMemoryCatalog()) {
            catalog.initialize("metadata", Map.of());
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "wide"), dataSchema, spec);
            return MetadataTableUtils.createMetadataTableInstance(table, type).schema();
        }
    }

    private static GenericRecord populatedStruct(Types.StructType schema, int targetId, Object value) {
        GenericRecord row = GenericRecord.create(schema);
        for (Types.NestedField field : schema.fields()) {
            if (field.fieldId() == targetId) {
                row.setField(field.name(), value);
            } else if (field.type().isStructType()) {
                row.setField(field.name(), populatedStruct(field.type().asStructType(), targetId, value));
            }
        }
        return row;
    }

    private static Object fieldValue(StructLike row, Types.StructType schema, int targetId) {
        for (int index = 0; index < schema.fields().size(); index++) {
            Types.NestedField field = schema.fields().get(index);
            if (field.fieldId() == targetId) {
                return row.get(index, Object.class);
            }
            if (field.type().isStructType()) {
                Object value = fieldValue(row.get(index, StructLike.class), field.type().asStructType(), targetId);
                if (value != null) {
                    return value;
                }
            }
        }
        return null;
    }

    @Test
    void cancellationBetweenEmptyTasksStopsOpeningManifests() throws Exception {
        ConnectorScanContext scan = new ConnectorScanContext();
        AtomicInteger opened = new AtomicInteger();
        DataTask task = (DataTask) Proxy.newProxyInstance(DataTask.class.getClassLoader(),
                new Class<?>[] {DataTask.class}, (proxy, method, args) -> {
                    if (method.getName().equals("asDataTask")) {
                        return proxy;
                    }
                    if (method.getName().equals("rows")) {
                        opened.incrementAndGet();
                        scan.cancel();
                        return CloseableIterable.withNoopClose(List.of());
                    }
                    throw new AssertionError("Unexpected task method: " + method.getName());
                });
        try (IcebergMetadataSplitSource source = new IcebergMetadataSplitSource(
                () -> CloseableIterable.withNoopClose(List.of(task, task, task)), TEXT, scan, null)) {
            Assertions.assertThrows(CancellationException.class, source::hasNext);
            Assertions.assertEquals(1, opened.get());
            Assertions.assertFalse(source.hasNext());
        }
    }

    @Test
    void cancellationAfterPlanningClosesTasksWithoutOpeningTheirIterator() throws Exception {
        ConnectorScanContext scan = new ConnectorScanContext();
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        CloseableIterable<FileScanTask> tasks = new CloseableIterable<>() {
            @Override
            public CloseableIterator<FileScanTask> iterator() {
                opened.incrementAndGet();
                return CloseableIterable.withNoopClose(List.<FileScanTask>of()).iterator();
            }

            @Override
            public void close() {
                closed.incrementAndGet();
            }
        };
        try (IcebergMetadataSplitSource source = new IcebergMetadataSplitSource(() -> {
            scan.cancel();
            return tasks;
        }, TEXT, scan, null)) {
            Assertions.assertThrows(CancellationException.class, source::hasNext);
            Assertions.assertEquals(0, opened.get());
            Assertions.assertEquals(1, closed.get());
        }
    }

    @Test
    void repeatedProjectedValuesStillHaveDifferentSchedulingIdentities() throws Exception {
        GenericRecord row = GenericRecord.create(TEXT);
        row.setField("value", "same-projected-value");
        try (IcebergMetadataSplitSource source = source(TEXT, Collections.nCopies(512, row),
                new ConnectorScanContext())) {
            Assertions.assertTrue(source.hasNext());
            String first = source.next().getSplitIdentity();
            Assertions.assertTrue(source.hasNext());
            String second = source.next().getSplitIdentity();
            Assertions.assertNotEquals(first, second,
                    "Identical projected batches must not all hash to the same backend");
            Assertions.assertFalse(source.hasNext());
        }
    }

    private static IcebergMetadataSplitSource source(Schema schema, List<StructLike> rows, ConnectorScanContext context) {
        FileScanTask task = DorisMetadataRows.task(schema, rows);
        return new IcebergMetadataSplitSource(() -> CloseableIterable.withNoopClose(List.of(task)),
                schema, context, null);
    }
}
