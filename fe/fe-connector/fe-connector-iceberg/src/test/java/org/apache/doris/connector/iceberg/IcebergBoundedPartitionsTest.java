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

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DorisPartitionsTable;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;

class IcebergBoundedPartitionsTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "p", Types.StringType.get()));

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void matchesSdkForDataDeletesProjectionAndPinnedSnapshots(boolean partitioned) throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, partitioned, 2);
            append(table, 3, partitioned ? "p=a" : null);
            if (partitioned) {
                append(table, 1, null);
            }
            long first = table.currentSnapshot().snapshotId();
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("memory:///positions.parquet").withFileSizeInBytes(64).withRecordCount(2)
                    .withPartitionPath(partitioned ? "p=a" : "").build()).commit();
            // V3 retains legacy position deletes, while new V3 position deletes must use Puffin DVs.
            table.updateProperties().set("format-version", "3").commit();
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(1)
                    .withPath("memory:///equality.parquet").withFileSizeInBytes(48).withRecordCount(1)
                    .withPartitionPath(partitioned ? "p=a" : "").build()).commit();
            if (partitioned) {
                table.updateSpec().removeField("p").addField("id").commit();
                append(table, 2, "id=7");
            }
            Table sdk = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.PARTITIONS);
            Table bounded = new DorisPartitionsTable(table, DorisPartitionsTable.MAX_AGGREGATION_BYTES, () -> { });
            Assertions.assertEquals(rows(sdk.newScan()), rows(bounded.newScan()));
            Assertions.assertEquals(rows(sdk.newScan().useSnapshot(first)),
                    rows(bounded.newScan().useSnapshot(first)));
            Assertions.assertEquals(rows(sdk.newScan().select("record_count", "file_count")),
                    rows(bounded.newScan().select("record_count", "file_count")));
            if (partitioned) {
                Assertions.assertEquals(rows(sdk.newScan().filter(Expressions.equal("partition.p", "a"))),
                        rows(bounded.newScan().filter(Expressions.equal("partition.p", "a"))));
            }
        }
    }

    @Test
    void limitsUniquePartitionBytesBeforeMaterializingRows() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, true);
            append(table, 10, "p=a");
            // Repeated files share one aggregate and must not consume another partition budget.
            Assertions.assertEquals(1, rows(new DorisPartitionsTable(table, 2048, () -> { }).newScan()).size());
            append(table, 1, "p=b");
            IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                    () -> rows(new DorisPartitionsTable(table, 2048, () -> { }).newScan()));
            Assertions.assertTrue(failure.getMessage().contains("METADATA_PLAN_TOO_LARGE"));
        }
    }

    @Test
    void cancellationInterruptsAggregationBeforeTheFirstTask() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, true);
            append(table, 20, "p=a");
            AtomicInteger checks = new AtomicInteger();
            DorisPartitionsTable bounded = new DorisPartitionsTable(table,
                    DorisPartitionsTable.MAX_AGGREGATION_BYTES, () -> {
                        if (checks.incrementAndGet() == 4) {
                            throw new CancellationException("cancel partition aggregation");
                        }
                    });
            Assertions.assertThrows(CancellationException.class, () -> rows(bounded.newScan()));
            Assertions.assertEquals(4, checks.get());
        }
    }

    private static InMemoryCatalog catalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("partitions", Map.of());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table table(InMemoryCatalog catalog, boolean partitioned) {
        return table(catalog, partitioned, 3);
    }

    private static Table table(InMemoryCatalog catalog, boolean partitioned, int version) {
        PartitionSpec spec = partitioned ? PartitionSpec.builderFor(SCHEMA).identity("p").build()
                : PartitionSpec.unpartitioned();
        return catalog.createTable(TableIdentifier.of("db", "table"), SCHEMA, spec,
                null, Map.of("format-version", Integer.toString(version)));
    }

    private static void append(Table table, int count, String partition) {
        AppendFiles append = table.newFastAppend();
        for (int index = 0; index < count; index++) {
            DataFiles.Builder file = DataFiles.builder(table.spec()).withPath("memory:///"
                    + java.util.UUID.randomUUID() + ".parquet").withFileSizeInBytes(128).withRecordCount(3);
            if (partition != null) {
                file.withPartitionPath(partition);
            } else if (table.spec().isPartitioned()) {
                file.withPartition(new PartitionData(table.spec().partitionType()));
            }
            append.appendFile(file.build());
        }
        append.commit();
    }

    private static List<List<Object>> rows(TableScan scan) throws Exception {
        List<List<Object>> result = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
                    for (StructLike row : rows) {
                        List<Object> values = new ArrayList<>();
                        for (int index = 0; index < row.size(); index++) {
                            Object value = row.get(index, Object.class);
                            values.add(detachedValue(value));
                        }
                        result.add(values);
                    }
                }
            }
        }
        result.sort(Comparator.comparing(Object::toString));
        return result;
    }

    private static Object detachedValue(Object value) {
        if (value instanceof StructLike) {
            StructLike struct = (StructLike) value;
            List<Object> fields = new ArrayList<>();
            for (int index = 0; index < struct.size(); index++) {
                fields.add(detachedValue(struct.get(index, Object.class)));
            }
            return fields;
        }
        return value instanceof CharSequence ? value.toString() : value;
    }
}
