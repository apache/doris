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
import org.apache.iceberg.DorisMetadataRows;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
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
