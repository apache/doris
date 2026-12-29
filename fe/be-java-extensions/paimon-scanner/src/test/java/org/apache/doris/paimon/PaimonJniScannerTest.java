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

package org.apache.doris.paimon;

import org.apache.doris.jni.spi.vec.ColumnType;

import com.google.common.collect.ImmutableMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.BufferFileReader;
import org.apache.paimon.disk.BufferFileWriter;
import org.apache.paimon.disk.FileIOChannel;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.ChainGroupReadTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.InstantiationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class PaimonJniScannerTest {
    private static final String SERIALIZED_TABLE = "serialized_table";
    private static final String SERIALIZED_SYSTEM_SOURCE =
            "paimon.doris.serialized-system-source";
    private static final String SERIALIZED_TABLE_CACHE_KEY = "serialized_table_cache_key";

    @TempDir
    public Path temporaryFolder;

    @AfterEach
    public void clearTableCache() {
        PaimonTableCache.clearForTest();
    }

    @Test
    public void mergeBeforeProjectingSequence() throws Exception {
        SchemaChange add = SchemaChange.addColumn(new String[] {"seq", "c"}, DataTypes.INT(), null, null);
        checkSequenceProjection(Collections.emptyList(), null);
        checkSequenceProjection(Collections.singletonList(add), null);
        checkSequenceProjection(Collections.emptyList(), add);
    }

    private void checkSequenceProjection(List<SchemaChange> changes, SchemaChange afterWrites) throws Exception {
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("seq", DataTypes.ROW(
                        DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.DOUBLE())))
                .column("v", DataTypes.INT()).option("sequence.field", "seq")
                .option("fields.v.aggregate-function", "last_value");
        GenericRow second = changes.isEmpty() ? GenericRow.of(1, 2.0) : GenericRow.of(1, 2.0, 3);
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(2, 1.0), 10),
                GenericRow.of(1, second, 20), changes, afterWrites,
                "seq,v", "struct<b:double>#int", Collections.singletonMap("b", 1.0), 10);
    }

    @Test
    public void unchangedSequenceTimestampKeepsOrdering() throws Exception {
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("seq", DataTypes.ROW(
                        DataTypes.FIELD(2, "a", DataTypes.DOUBLE()), DataTypes.FIELD(3, "b", DataTypes.TIMESTAMP(3))))
                .column("v", DataTypes.INT()).option("sequence.field", "seq")
                .option("fields.v.aggregate-function", "last_value");
        java.time.LocalDateTime first = java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1);
        assertProjectedMerge(schema,
                GenericRow.of(1, GenericRow.of(2.0, org.apache.paimon.data.Timestamp.fromLocalDateTime(first)), 10),
                GenericRow.of(1, GenericRow.of(1.0,
                        org.apache.paimon.data.Timestamp.fromLocalDateTime(first.plusSeconds(1))), 20),
                Collections.emptyList(), "seq,v", "struct<b:datetimev2(3)>#int",
                Collections.singletonMap("b", first), 10);
    }

    @Test
    public void retractBeforeProjectingCollectedRows() throws Exception {
        DataType element = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.INT()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(element)).option("fields.v.aggregate-function", "collect");
        GenericRow insert = GenericRow.of(1, new GenericArray(new Object[] {
                GenericRow.of(1, 4), GenericRow.of(2, 5), GenericRow.of(3, 4)}));
        GenericRow delete = GenericRow.ofKind(RowKind.DELETE, 1, new GenericArray(new Object[] {GenericRow.of(3, 4)}));
        assertProjectedMerge(schema, insert, delete, Collections.emptyList(), "v", "array<struct<b:int>>",
                Arrays.asList(Collections.singletonMap("b", 4), Collections.singletonMap("b", 5)));
    }

    @Test
    public void addedChildDoesNotTurnTheFirstRowIntoNull() throws Exception {
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT())))
                .option("fields.v.aggregate-function", "first_non_null_value");
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(7)), GenericRow.of(1, GenericRow.of(8, 99)),
                Collections.singletonList(
                        SchemaChange.addColumn(new String[] {"v", "b"}, DataTypes.INT(), null, null)),
                "v", "struct<b:int>", Collections.singletonMap("b", null));
    }

    @Test
    public void addedChildAfterWideningKeepsFirstRow() throws Exception {
        checkWidenedParent(DataTypes.INT(), "int", 99);
        checkWidenedParent(DataTypes.TIMESTAMP(3), "datetimev2(3)",
                org.apache.paimon.data.Timestamp.fromEpochMillis(1));
    }

    private void checkWidenedParent(DataType addedType, String type, Object value) throws Exception {
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT())))
                .column("seq", DataTypes.DOUBLE()).option("sequence.field", "seq")
                .option("fields.v.aggregate-function", "first_non_null_value");
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(7), 1.0),
                GenericRow.of(1, GenericRow.of(8L, value), 2.0),
                Arrays.asList(SchemaChange.updateColumnType(new String[] {"v", "a"}, DataTypes.BIGINT(), true),
                        SchemaChange.addColumn(new String[] {"v", "b"}, addedType, null, null)),
                "v", "struct<b:" + type + ">", Collections.singletonMap("b", null));
    }

    @Test
    public void addedGrandchildKeepsFirstRow() throws Exception {
        DataType nested = DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ROW(DataTypes.FIELD(2, "n", nested), DataTypes.FIELD(4, "x", DataTypes.INT())))
                .column("seq", DataTypes.DOUBLE()).option("sequence.field", "seq")
                .option("fields.v.aggregate-function", "first_non_null_value");
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(GenericRow.of(7), 1), 1.0),
                GenericRow.of(1, GenericRow.of(GenericRow.of(8, 99), 2), 2.0),
                Collections.singletonList(
                        SchemaChange.addColumn(new String[] {"v", "n", "b"}, DataTypes.INT(), null, null)),
                "v", "struct<n:struct<b:int>>", Collections.singletonMap("n", Collections.singletonMap("b", null)));
    }

    @Test
    public void projectMapValuesAfterMerge() throws Exception {
        DataType key = DataTypes.ROW(DataTypes.FIELD(2, "x", DataTypes.INT())).notNull();
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(3, "a", DataTypes.INT()), DataTypes.FIELD(4, "b", DataTypes.INT()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.MAP(key, value)))
                .option("fields.v.aggregate-function", "collect").option("fields.v.distinct", "true");
        GenericMap first = new GenericMap(Collections.singletonMap(GenericRow.of(1), GenericRow.of(2, 3)));
        GenericMap second = new GenericMap(Collections.singletonMap(GenericRow.of(1), GenericRow.of(4, 5)));
        assertProjectedMerge(schema, GenericRow.of(1, new GenericArray(new Object[] {first})),
                GenericRow.of(1, new GenericArray(new Object[] {second})), Collections.emptyList(),
                "v", "array<map<struct<x:int>,struct<b:int>>>",
                Arrays.asList(
                        Collections.singletonMap(Collections.singletonMap("x", 1), Collections.singletonMap("b", 3)),
                        Collections.singletonMap(Collections.singletonMap("x", 1), Collections.singletonMap("b", 5))));
    }

    @Test
    public void valueReducersSkipUnrelatedHistoricalCasts() throws Exception {
        checkHistoricalCast("last_value", 8);
        checkHistoricalCast("primary-key", 8);
        checkHistoricalCast("first_non_null_value", 7);
    }

    private void checkHistoricalCast(String function, int expected) throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.BOOLEAN()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", value).option("fields.v.aggregate-function", function);
        String[] path = {"v", "b"};
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(7, null)), GenericRow.of(1, GenericRow.of(8, null)),
                Arrays.asList(SchemaChange.updateColumnType(path, DataTypes.STRING(), true),
                        SchemaChange.updateColumnType(path, DataTypes.DATE(), true)),
                "v", "struct<a:int>", Collections.singletonMap("a", expected));
    }

    @Test
    public void mixedOldAndNewChildren() throws Exception {
        checkAddedChild("struct<a:int,c:int>", true);
        checkAddedChild("struct<c:int>", false);
    }

    private void checkAddedChild(String projection, boolean readExisting) throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.BOOLEAN()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", value).option("fields.v.aggregate-function", "first_non_null_value");
        String[] path = {"v", "b"};
        Map<String, Object> expected = new HashMap<>();
        if (readExisting) {
            expected.put("a", 7);
        }
        expected.put("c", null);
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(7, null)),
                GenericRow.of(1, GenericRow.of(8, null, 99)),
                Arrays.asList(SchemaChange.updateColumnType(path, DataTypes.STRING(), true),
                        SchemaChange.updateColumnType(path, DataTypes.DATE(), true),
                        SchemaChange.addColumn(new String[] {"v", "c"}, DataTypes.INT(), null, null)),
                "v", projection, expected);
    }

    @Test
    public void collectKeepsProjectedElements() throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.BOOLEAN()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(value)).option("fields.v.aggregate-function", "collect");
        String[] path = {"v", "element", "b"};
        assertProjectedMerge(schema, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7, null)})),
                GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(8, null)})),
                Arrays.asList(SchemaChange.updateColumnType(path, DataTypes.STRING(), true),
                        SchemaChange.updateColumnType(path, DataTypes.DATE(), true)),
                "v", "array<struct<a:int>>",
                Arrays.asList(Collections.singletonMap("a", 7), Collections.singletonMap("a", 8)));
    }

    @Test
    public void projectedArraysDoNotReuseConvertedRows() throws Exception {
        checkConvertedArray("collect", false);
        checkConvertedArray("collect", true);
        checkConvertedArray("nested_update", false);
    }

    private void checkConvertedArray(String function, boolean distinct) throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.STRING()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(value)).option("fields.v.aggregate-function", function);
        if (distinct) {
            schema.option("fields.v.distinct", "true");
        }
        GenericArray old = new GenericArray(new Object[] {GenericRow.of(1, BinaryString.fromString("10")),
                GenericRow.of(2, BinaryString.fromString("20"))});
        GenericArray recent = new GenericArray(new Object[] {GenericRow.of(3, 30)});
        assertProjectedMerge(schema, GenericRow.of(1, old), GenericRow.of(1, recent),
                Collections.singletonList(SchemaChange.updateColumnType(
                        new String[] {"v", "element", "b"}, DataTypes.INT(), true)),
                "v", "array<struct<a:int>>", Arrays.asList(Collections.singletonMap("a", 1),
                        Collections.singletonMap("a", 2), Collections.singletonMap("a", 3)));
    }

    @Test
    public void hiddenTimestampDoesNotTriggerElementCasts() throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.TIMESTAMP(3)));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(value)).column("ts", DataTypes.TIMESTAMP(6))
                .option("fields.v.aggregate-function", "collect").option("fields.v.distinct", "true");
        GenericArray old = new GenericArray(new Object[] {GenericRow.of(1, null), GenericRow.of(2, null)});
        GenericArray recent = new GenericArray(new Object[] {GenericRow.of(3, null)});
        assertProjectedMerge(schema, GenericRow.of(1, old, null), GenericRow.of(1, recent, null),
                Collections.singletonList(SchemaChange.updateColumnType("ts", DataTypes.TIMESTAMP(3), true)),
                "v,ts", "array<struct<a:int>>#datetimev2(3)", Arrays.asList(Collections.singletonMap("a", 1),
                        Collections.singletonMap("a", 2), Collections.singletonMap("a", 3)), null);
    }

    @Test
    public void mergeMapUsesKeyValuesOnFallback() throws Exception {
        checkMap(DataTypes.ROW(DataTypes.FIELD(2, "x", DataTypes.INT())), GenericRow.of(1),
                "struct<x:int>", Collections.singletonMap("x", 1));
        checkMap(DataTypes.ARRAY(DataTypes.INT()), new GenericArray(new int[] {1}),
                "array<int>", Collections.singletonList(1));
        checkMap(DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT()),
                new GenericMap(Collections.singletonMap(1, 2)), "map<int,int>", Collections.singletonMap(1, 2));
    }

    private void checkMap(DataType keyType, Object key, String type, Object outputKey) throws Exception {
        GenericMap old = new GenericMap(Collections.singletonMap(key, 10));
        GenericMap recent = new GenericMap(Collections.singletonMap(key, 20));
        DataType map = DataTypes.MAP(keyType.notNull(), DataTypes.INT());
        String output = "map<" + type + ",int>";
        for (RowKind kind : Arrays.asList(RowKind.INSERT, RowKind.DELETE)) {
            Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", map)
                    .option("fields.v.aggregate-function", "merge_map");
            Object expected = kind == RowKind.INSERT ? Collections.singletonMap(outputKey, 20) : Collections.emptyMap();
            assertProjectedMerge(schema, GenericRow.of(1, old), GenericRow.ofKind(kind, 1, recent),
                    Collections.emptyList(), "v", output, expected);
        }
        Schema.Builder grouped = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", map).column("seq", DataTypes.INT()).option("merge-engine", "partial-update")
                .option("fields.seq.sequence-group", "v").option("fields.seq.sequence-group.sort-order", "ascending")
                .option("fields.v.aggregate-function", "merge_map");
        assertProjectedMerge(grouped, GenericRow.of(1, old, 1), GenericRow.of(1, recent, 2),
                Collections.emptyList(), "v", output, Collections.singletonMap(outputKey, 20));
    }

    @Test
    public void projectedMapDoesNotReuseConvertedValues() throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.STRING()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.MAP(DataTypes.INT().notNull(), value))
                .option("fields.v.aggregate-function", "merge_map");
        Map<Integer, GenericRow> old = new HashMap<>();
        old.put(1, GenericRow.of(1, BinaryString.fromString("10")));
        old.put(2, GenericRow.of(2, BinaryString.fromString("20")));
        Map<Integer, Object> expected = new HashMap<>();
        for (int i = 1; i <= 3; i++) {
            expected.put(i, Collections.singletonMap("a", i));
        }
        assertProjectedMerge(schema, GenericRow.of(1, new GenericMap(old)),
                GenericRow.of(1, new GenericMap(Collections.singletonMap(3, GenericRow.of(3, 30)))),
                Collections.singletonList(SchemaChange.updateColumnType(
                        new String[] {"v", "value", "b"}, DataTypes.INT(), true)),
                "v", "map<int,struct<a:int>>", expected);
    }

    @Test
    public void reorderedSequenceWithUnselectedCast() throws Exception {
        DataType value = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.STRING()));
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("seq", value).column("v", DataTypes.INT()).option("sequence.field", "seq")
                .option("fields.v.aggregate-function", "last_value");
        assertProjectedMerge(schema, GenericRow.of(1, GenericRow.of(2, BinaryString.fromString("10")), 10),
                GenericRow.of(1, GenericRow.of(1, BinaryString.fromString("20")), 20), Collections.emptyList(),
                SchemaChange.updateColumnType(new String[] {"seq", "b"}, DataTypes.INT(), true),
                "seq,v", "struct<a:int>#int", Collections.singletonMap("a", 2), 10);
    }

    private void assertProjectedMerge(Schema.Builder schema, GenericRow first, GenericRow second,
            List<SchemaChange> changes, String fields, String types, Object... expected) throws Exception {
        assertProjectedMerge(schema, first, second, changes, (SchemaChange) null, fields, types, expected);
    }

    private void assertProjectedMerge(Schema.Builder schema, GenericRow first, GenericRow second,
            List<SchemaChange> changes, SchemaChange afterWrites, String fields, String types, Object... expected)
            throws Exception {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        try (org.apache.paimon.catalog.Catalog catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                LocalFileIO.create(), new org.apache.paimon.fs.Path(
                        Files.createTempDirectory(temporaryFolder, "merge").toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "merge");
            String engine = schema.build().options().getOrDefault("merge-engine", "aggregation");
            catalog.createTable(id, schema.primaryKey("id").option("bucket", "1").option("write-only", "true")
                    .option("deletion-vectors.enabled", "false").option("merge-engine", engine).build(), false);
            Table table = catalog.getTable(id);
            for (GenericRow row : Arrays.asList(first, second)) {
                if (row == second) {
                    for (SchemaChange change : changes) {
                        catalog.alterTable(id, Collections.singletonList(change), false);
                    }
                    table = catalog.getTable(id);
                }
                BatchWriteBuilder builder = table.newBatchWriteBuilder();
                try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                    write.write(row);
                    commit.commit(write.prepareCommit());
                }
            }
            if (afterWrites != null) {
                catalog.alterTable(id, Collections.singletonList(afterWrites), false);
                table = catalog.getTable(id);
            }
            checkMergedOutput(table, fields, types, expected);
            checkMergedOutput(SystemTableLoader.load("audit_log", (FileStoreTable) table), fields, types, expected);
        }
    }

    private void checkMergedOutput(Table table, String fields, String types, Object... expected) throws Exception {
        Map<String, String> params = createBaseParams();
        params.put("required_fields", fields);
        params.put("columns_types", types);
        params.put(SERIALIZED_TABLE, encodePaimonObject(table));
        params.put("paimon_split", encodePaimonObject(table.newReadBuilder().newScan().plan().splits().get(0)));
        params.put("paimon_predicate", encodePaimonObject(Collections.emptyList()));
        PaimonJniScanner scanner = new PaimonJniScanner(16, params);
        try {
            scanner.open();
            Assertions.assertNotEquals(0, scanner.getNextBatchMeta());
            Assertions.assertEquals(1, scanner.getTable().getNumRows());
            for (int i = 0; i < expected.length; i++) {
                Assertions.assertEquals(expected[i], scanner.getTable().getColumn(i).getObjectColumn(0, 1)[0]);
            }
            scanner.releaseTable();
            Assertions.assertEquals(0, scanner.getNextBatchMeta());
        } finally {
            scanner.close();
        }
    }

    @Test
    public void avroPrimaryKeyFilesUseSdkMergingAndNullableProjection() throws Exception {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        try (org.apache.paimon.catalog.Catalog catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                LocalFileIO.create(), new org.apache.paimon.fs.Path(temporaryFolder.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "avro_merge");
            catalog.createTable(id, org.apache.paimon.schema.Schema.newBuilder()
                    .column("id", DataTypes.INT().notNull()).column("v", DataTypes.STRING())
                    .primaryKey("id").option("bucket", "1").option("file.format", "avro")
                    .build(), false);
            Table table = catalog.getTable(id);
            for (int batch = 0; batch < 2; batch++) {
                org.apache.paimon.table.sink.BatchWriteBuilder builder = table.newBatchWriteBuilder();
                try (org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite()) {
                    write.write(org.apache.paimon.data.GenericRow.of(1,
                            org.apache.paimon.data.BinaryString.fromString(batch == 0 ? "old" : "updated")));
                    write.write(org.apache.paimon.data.GenericRow.of(2, batch == 0
                            ? org.apache.paimon.data.BinaryString.fromString("old") : null));
                    try (org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
            }
            Map<Integer, Object> rows = new HashMap<>();
            for (org.apache.paimon.table.source.Split split : table.newReadBuilder().newScan().plan().splits()) {
                Map<String, String> params = createBaseParams();
                params.put("required_fields", "v,id");
                params.put("columns_types", "string#int");
                params.put("time_zone", "UTC");
                params.put(SERIALIZED_TABLE, encodePaimonObject(table));
                params.put("paimon_split", encodePaimonObject(split));
                params.put("paimon_predicate", encodePaimonObject(Collections.emptyList()));
                PaimonJniScanner scanner = new PaimonJniScanner(1, params);
                try {
                    scanner.open();
                    while (scanner.getNextBatchMeta() != 0) {
                        int count = scanner.getTable().getNumRows();
                        Object[] values = scanner.getTable().getColumn(0).getObjectColumn(0, count);
                        Object[] ids = scanner.getTable().getColumn(1).getObjectColumn(0, count);
                        for (int row = 0; row < count; row++) {
                            Assertions.assertFalse(rows.containsKey((Integer) ids[row]));
                            rows.put((Integer) ids[row], values[row]);
                        }
                        scanner.releaseTable();
                    }
                } finally {
                    scanner.close();
                }
            }
            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals("updated", rows.get(1));
            Assertions.assertTrue(rows.containsKey(2));
            Assertions.assertNull(rows.get(2));
        }
    }

    @Test
    public void crossFamilyHistoricalParquetTimestampsRetainFractionsUntilRepair() throws Exception {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        java.util.TimeZone originalZone = java.util.TimeZone.getDefault();
        try (org.apache.paimon.catalog.Catalog catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                org.apache.paimon.fs.local.LocalFileIO.create(),
                new org.apache.paimon.fs.Path(temporaryFolder.toUri()))) {
            catalog.createDatabase("db", false);
            for (String zone : new String[] {"UTC", "Asia/Shanghai"}) {
                java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone(zone));
                for (boolean toLtz : new boolean[] {false, true}) {
                    DataType historical = toLtz ? DataTypes.TIMESTAMP(6) : new LocalZonedTimestampType(6);
                    DataType current = toLtz ? new LocalZonedTimestampType(0) : DataTypes.TIMESTAMP(0);
                    Identifier id = Identifier.create("db", "cross_family_" + toLtz + "_" + zone.replace('/', '_'));
                    catalog.createTable(id, org.apache.paimon.schema.Schema.newBuilder()
                            .column("ts", historical).option("file.format", "parquet").build(), false);
                    Table table = catalog.getTable(id);
                    java.time.LocalDateTime[] values = {
                            java.time.LocalDateTime.of(1969, 12, 31, 23, 59, 59, 600_000_000),
                            java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1, 1000)};
                    org.apache.paimon.table.sink.BatchWriteBuilder writer = table.newBatchWriteBuilder();
                    try (org.apache.paimon.table.sink.BatchTableWrite write = writer.newWrite()) {
                        for (java.time.LocalDateTime value : values) {
                            write.write(org.apache.paimon.data.GenericRow.of(
                                    org.apache.paimon.data.Timestamp.fromLocalDateTime(value)));
                        }
                        try (org.apache.paimon.table.sink.BatchTableCommit commit = writer.newCommit()) {
                            commit.commit(write.prepareCommit());
                        }
                    }
                    catalog.alterTable(id, Collections.singletonList(
                            org.apache.paimon.schema.SchemaChange.updateColumnType("ts", current, true)), false);
                    table = catalog.getTable(id);
                    org.apache.paimon.table.source.Split split = table.newReadBuilder().newScan().plan().splits().get(0);
                    Map<String, String> params = createBaseParams();
                    params.put("required_fields", "ts");
                    params.put("columns_types", toLtz ? "timestamptz(0)" : "datetimev2(0)");
                    params.put("time_zone", zone);
                    params.put("paimon." + PaimonJniScanner.DORIS_TIMESTAMP_PRECISION_REPAIR, "true");
                    params.put(SERIALIZED_TABLE, Base64.getUrlEncoder().withoutPadding().encodeToString(
                            InstantiationUtil.serializeObject(table)));
                    params.put("paimon_split", Base64.getUrlEncoder().withoutPadding().encodeToString(
                            InstantiationUtil.serializeObject(split)));
                    params.put("paimon_predicate", Base64.getUrlEncoder().withoutPadding().encodeToString(
                            InstantiationUtil.serializeObject(Collections.emptyList())));
                    PaimonJniScanner scanner = new PaimonJniScanner(16, params);
                    try {
                        scanner.open();
                        Assertions.assertNotEquals(0, scanner.getNextBatchMeta());
                        Assertions.assertEquals(values.length, scanner.getTable().getNumRows());
                        Object[] expected = Arrays.stream(values).map(value -> toLtz
                                ? value.atZone(java.time.ZoneId.of(zone)).withZoneSameInstant(java.time.ZoneOffset.UTC)
                                        .toLocalDateTime().withNano(0)
                                : value.atZone(java.time.ZoneOffset.UTC)
                                        .withZoneSameInstant(java.time.ZoneId.of(zone)).toLocalDateTime().withNano(0))
                                .toArray();
                        Assertions.assertArrayEquals(expected,
                                scanner.getTable().getColumn(0).getObjectColumn(0, values.length),
                                "SDK zone conversion must be preserved: " + zone + ", toLtz=" + toLtz);
                    } finally {
                        scanner.close();
                    }
                }
            }
        } finally {
            java.util.TimeZone.setDefault(originalZone);
        }
    }

    @Test
    public void narrowedOrcNanosecondsDoNotRoundAcrossSecondBoundary() throws Exception {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        try (org.apache.paimon.catalog.Catalog catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                org.apache.paimon.fs.local.LocalFileIO.create(),
                new org.apache.paimon.fs.Path(temporaryFolder.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "nanoseconds");
            catalog.createTable(id, org.apache.paimon.schema.Schema.newBuilder()
                    .column("ts", DataTypes.TIMESTAMP(9)).column("ltz", new LocalZonedTimestampType(9))
                    .option("file.format", "orc")
                    .option(org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(), "false")
                    .build(), false);
            Table table = catalog.getTable(id);
            org.apache.paimon.table.sink.BatchWriteBuilder writer = table.newBatchWriteBuilder();
            java.time.LocalDateTime[] values = {
                    java.time.LocalDateTime.of(2025, 1, 1, 0, 0, 1, 999_999_500),
                    java.time.LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_500)};
            // Paimon's nonlegacy ORC LTZ reader already shifts negative fractional epochs before evolution.
            java.time.LocalDateTime ltzValue = values[0];
            try (org.apache.paimon.table.sink.BatchTableWrite write = writer.newWrite()) {
                for (java.time.LocalDateTime value : values) {
                    org.apache.paimon.data.Timestamp timestamp =
                            org.apache.paimon.data.Timestamp.fromLocalDateTime(value);
                    write.write(org.apache.paimon.data.GenericRow.of(timestamp,
                            org.apache.paimon.data.Timestamp.fromLocalDateTime(ltzValue)));
                }
                try (org.apache.paimon.table.sink.BatchTableCommit commit = writer.newCommit()) {
                    commit.commit(write.prepareCommit());
                }
            }
            try (RecordReader<InternalRow> rawReader = table.newReadBuilder().newRead().createReader(
                    table.newReadBuilder().newScan().plan().splits().get(0))) {
                RecordReader.RecordIterator<InternalRow> batch = rawReader.readBatch();
                try {
                    InternalRow first = batch.next();
                    Assertions.assertEquals(values[0], first.getTimestamp(0, 9).toLocalDateTime());
                    InternalRow second = batch.next();
                    Assertions.assertEquals(values[1], second.getTimestamp(0, 9).toLocalDateTime(),
                            "check the original ORC p9 file before schema evolution");
                    Assertions.assertEquals(ltzValue, second.getTimestamp(1, 9).toLocalDateTime(),
                            "check the original ORC LTZ p9 file before schema evolution");
                } finally {
                    batch.releaseBatch();
                }
            }
            catalog.alterTable(id, Arrays.asList(
                    org.apache.paimon.schema.SchemaChange.updateColumnType("ts", DataTypes.TIMESTAMP(0), true),
                    org.apache.paimon.schema.SchemaChange.updateColumnType("ltz", new LocalZonedTimestampType(0), true)),
                    false);
            table = catalog.getTable(id);
            org.apache.paimon.table.source.Split split = table.newReadBuilder().newScan().plan().splits().get(0);
            Map<String, String> params = createBaseParams();
            params.put("required_fields", "ts,ltz");
            params.put("columns_types", "datetimev2(0)#timestamptz(0)");
            params.put("time_zone", "UTC");
            params.put("paimon." + PaimonJniScanner.DORIS_TIMESTAMP_PRECISION_REPAIR, "true");
            params.put(SERIALIZED_TABLE, Base64.getUrlEncoder().withoutPadding().encodeToString(
                    InstantiationUtil.serializeObject(table)));
            params.put("paimon_split", Base64.getUrlEncoder().withoutPadding().encodeToString(
                    InstantiationUtil.serializeObject(split)));
            params.put("paimon_predicate", Base64.getUrlEncoder().withoutPadding().encodeToString(
                    InstantiationUtil.serializeObject(Collections.emptyList())));
            PaimonJniScanner scanner = new PaimonJniScanner(16, params);
            try {
                scanner.open();
                Assertions.assertNotEquals(0, scanner.getNextBatchMeta());
                Assertions.assertEquals(2, scanner.getTable().getNumRows());
                for (int column = 0; column < 2; column++) {
                    Object[] actual = scanner.getTable().getColumn(column).getObjectColumn(0, 2);
                    Object[] expected = column == 0
                            ? new Object[] {values[0].withNano(0), values[1].withNano(0)}
                            : new Object[] {ltzValue.withNano(0), ltzValue.withNano(0)};
                    Assertions.assertArrayEquals(expected, actual,
                            "column " + column);
                }
            } finally {
                scanner.close();
            }
        }
    }

    @Test
    public void legacyOrcTimestampAndFileMetadataShareOneRead() throws Exception {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        try (org.apache.paimon.catalog.Catalog catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                org.apache.paimon.fs.local.LocalFileIO.create(),
                new org.apache.paimon.fs.Path(temporaryFolder.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "events");
            catalog.createTable(id, org.apache.paimon.schema.Schema.newBuilder()
                    .column("event_time", new org.apache.paimon.types.LocalZonedTimestampType(6))
                    .option("file.format", "orc").option("orc.timestamp-ltz.legacy-type", "true")
                    .build(), false);
            Table table = catalog.getTable(id);
            org.apache.paimon.table.sink.BatchWriteBuilder writer = table.newBatchWriteBuilder();
            try (org.apache.paimon.table.sink.BatchTableWrite write = writer.newWrite()) {
                write.write(org.apache.paimon.data.GenericRow.of(
                        org.apache.paimon.data.Timestamp.fromEpochMillis(1000, 123000)));
                write.write(org.apache.paimon.data.GenericRow.of((Object) null));
                try (org.apache.paimon.table.sink.BatchTableCommit commit = writer.newCommit()) {
                    commit.commit(write.prepareCommit());
                }
            }
            org.apache.paimon.table.source.Split split = table.newReadBuilder().newScan().plan().splits().get(0);
            Map<String, String> params = createBaseParams();
            params.put("required_fields", "__paimon_file_path,event_time,__paimon_row_index");
            params.put("columns_types", "string#timestamptz(6)#bigint");
            params.put("paimon." + PaimonJniScanner.DORIS_TIMESTAMP_PRECISION_REPAIR, "false");
            params.put(SERIALIZED_TABLE, Base64.getUrlEncoder().withoutPadding().encodeToString(
                    InstantiationUtil.serializeObject(table)));
            params.put("paimon_split", Base64.getUrlEncoder().withoutPadding().encodeToString(
                    InstantiationUtil.serializeObject(split)));
            for (boolean filtered : new boolean[] {false, true}) {
                java.util.List<org.apache.paimon.predicate.Predicate> predicates = filtered
                        ? Collections.singletonList(new org.apache.paimon.predicate.PredicateBuilder(
                                table.rowType()).isNull(0)) : Collections.emptyList();
                params.put("paimon_predicate", Base64.getUrlEncoder().withoutPadding().encodeToString(
                        InstantiationUtil.serializeObject(predicates)));
                PaimonJniScanner scanner = new PaimonJniScanner(16, new HashMap<>(params));
                try {
                    scanner.open();
                    Field readTypes = PaimonJniScanner.class.getDeclaredField("paimonDataTypeList");
                    readTypes.setAccessible(true);
                    Assertions.assertEquals(Collections.singletonList(new LocalZonedTimestampType(6)),
                            readTypes.get(scanner), "unchanged timestamps must not widen to p9");
                    Assertions.assertNotEquals(0, scanner.getNextBatchMeta());
                    int count = filtered ? 1 : 2;
                    Assertions.assertEquals(count, scanner.getTable().getNumRows());
                    Object[] paths = scanner.getTable().getColumn(0).getObjectColumn(0, count);
                    Assertions.assertTrue(paths[0].toString().endsWith(".orc"));
                    if (!filtered) {
                        Assertions.assertEquals(paths[0], paths[1]);
                    }
                    // A pushed filter removes row zero, but the surviving row keeps its physical index.
                    Assertions.assertArrayEquals(filtered ? new Object[] {1L} : new Object[] {0L, 1L},
                            scanner.getTable().getColumn(2).getObjectColumn(0, count));
                    Assertions.assertArrayEquals(filtered ? new Object[] {null} : new Object[] {
                            java.time.LocalDateTime.of(1970, 1, 1, 0, 0, 1, 123000), null},
                            scanner.getTable().getColumn(1).getObjectColumn(0, count));
                } finally {
                    scanner.close();
                }
            }
        }
    }

    @Test
    public void testConstructorAcceptsEmptyProjection() {
        new PaimonJniScanner(128, createBaseParams());
    }

    @Test
    public void testSafeTimestampReadTypeWidensTimestampColumns() {
        RowType nestedType = RowType.of(
                new DataType[] {new TimestampType(4)}, new String[] {"nestedTs"});
        RowType tableType = RowType.of(
                new DataType[] {new TimestampType(4), new LocalZonedTimestampType(6),
                        new ArrayType(new TimestampType(5)), nestedType,
                        new MapType(new TimestampType(4), new LocalZonedTimestampType(6))},
                new String[] {"ts", "ltz", "array", "row", "map"});

        RowType readType = PaimonJniScanner.createSafeTimestampReadType(tableType);

        Assertions.assertEquals(9, ((TimestampType) readType.getTypeAt(0)).getPrecision());
        Assertions.assertEquals(9, ((LocalZonedTimestampType) readType.getTypeAt(1)).getPrecision());
        Assertions.assertEquals(9, ((TimestampType) ((ArrayType) readType.getTypeAt(2)).getElementType())
                .getPrecision());
        Assertions.assertEquals(9, ((TimestampType) ((RowType) readType.getTypeAt(3)).getTypeAt(0))
                .getPrecision());
        MapType readMapType = (MapType) readType.getTypeAt(4);
        Assertions.assertEquals(4, ((TimestampType) readMapType.getKeyType()).getPrecision());
        Assertions.assertEquals(9, ((LocalZonedTimestampType) readMapType.getValueType()).getPrecision());

        RowType projectedReadType = readType.project(new int[] {1});
        Assertions.assertEquals("ltz", projectedReadType.getFieldNames().get(0));
        Assertions.assertEquals(9, ((LocalZonedTimestampType) projectedReadType.getTypeAt(0)).getPrecision());
    }

    @Test
    public void testNestedTimestampProjectionActivatesRepair() {
        ColumnType nested = ColumnType.parseType("payload", "struct<a:datetimev2(4)>");
        ColumnType map = ColumnType.parseType("entries", "map<datetimev2(4),datetimev2(4)>");

        Assertions.assertTrue(PaimonJniScanner.containsTimestampType(nested));
        Assertions.assertTrue(PaimonJniScanner.containsTimestampType(map));
        Assertions.assertFalse(PaimonJniScanner.containsTimestampType(
                ColumnType.parseType("payload", "struct<a:int>")));
    }

    @Test
    public void testConstructorRejectsMissingOrEmptyTableCacheKey() {
        Map<String, String> params = createBaseParams();
        params.remove(SERIALIZED_TABLE_CACHE_KEY);
        assertInvalidTableCacheKey(params);

        params.put(SERIALIZED_TABLE_CACHE_KEY, "");
        assertInvalidTableCacheKey(params);
    }

    @Test
    public void testWarmTableCacheHitReleasesSerializedTablePayloads() throws Exception {
        String cacheKey = "warm-table-cache-hit";
        Map<String, String> params = createBaseParams();
        params.put(SERIALIZED_TABLE_CACHE_KEY, cacheKey);
        params.put(SERIALIZED_TABLE, "serialized-table-payload");
        params.put(SERIALIZED_SYSTEM_SOURCE, "serialized-system-source-payload");
        Table cachedTable = newTestTable(Collections.emptyMap());
        PaimonTableCache.TableCacheEntry cacheEntry =
                new PaimonTableCache.TableCacheEntry(cachedTable, Collections.emptyList());
        Assertions.assertTrue(PaimonTableCache.publish(cacheKey, cacheEntry));

        PaimonJniScanner scanner = new PaimonJniScanner(128, params);
        Method initTableFromCache = PaimonJniScanner.class.getDeclaredMethod("initTableFromCache");
        initTableFromCache.setAccessible(true);

        Assertions.assertTrue((Boolean) initTableFromCache.invoke(scanner));
        Assertions.assertFalse(params.containsKey(SERIALIZED_TABLE));
        Assertions.assertFalse(params.containsKey(SERIALIZED_SYSTEM_SOURCE));
        Field tableField = PaimonJniScanner.class.getDeclaredField("table");
        tableField.setAccessible(true);
        Assertions.assertSame(cachedTable, tableField.get(scanner));

        scanner.close();
        Assertions.assertEquals(1, PaimonTableCache.size());
        PaimonTableCache.release(cacheKey, cacheEntry);
        Assertions.assertEquals(0, PaimonTableCache.size());
    }

    @Test
    public void testOldFeSerializedZeroReadBatchIsRejected() throws Exception {
        Table configuredTable = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class[] {Table.class}, new SerializableTableHandler(
                        Collections.singletonMap(CoreOptions.READ_BATCH_SIZE.key(), "0")));
        Map<String, String> params = createBaseParams();
        params.put("serialized_table", Base64.getUrlEncoder().withoutPadding().encodeToString(
                InstantiationUtil.serializeObject(configuredTable)));
        PaimonJniScanner scanner = new PaimonJniScanner(1024, params);
        Method initTable = PaimonJniScanner.class.getDeclaredMethod("initTable");
        initTable.setAccessible(true);

        try {
            initTable.invoke(scanner);
            Assertions.fail("an unvalidated old-FE batch size must not reach the Paimon reader");
        } catch (InvocationTargetException e) {
            Assertions.assertTrue(e.getCause() instanceof IllegalArgumentException,
                    String.valueOf(e.getCause()));
            Assertions.assertTrue(e.getCause().getMessage().contains(CoreOptions.READ_BATCH_SIZE.key()));
        }
    }

    @Test
    public void testOldFeSerializedFallbackZeroReadBatchIsRejected() throws Exception {
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(
                Collections.singletonMap(CoreOptions.READ_BATCH_SIZE.key(), "0"));
        Map<String, String> params = createBaseParams();
        params.put("serialized_table", Base64.getUrlEncoder().withoutPadding().encodeToString(
                InstantiationUtil.serializeObject(new FallbackReadFileStoreTable(main, fallback, true))));
        PaimonJniScanner scanner = new PaimonJniScanner(1024, params);
        Method initTable = PaimonJniScanner.class.getDeclaredMethod("initTable");
        initTable.setAccessible(true);

        try {
            initTable.invoke(scanner);
            Assertions.fail("a hidden old-FE batch size must not reach the fallback reader");
        } catch (InvocationTargetException e) {
            Assertions.assertTrue(e.getCause() instanceof IllegalArgumentException);
            Assertions.assertTrue(e.getCause().getMessage().contains(CoreOptions.READ_BATCH_SIZE.key()));
        }
    }

    @Test
    public void testOldFeSerializedAsyncThresholdIsRejectedInEveryChild() throws Exception {
        Table visible = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class[] {Table.class}, new SerializableTableHandler(
                        Collections.singletonMap(CoreOptions.FILE_READER_ASYNC_THRESHOLD.key(), "0 B")));
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.FILE_READER_ASYNC_THRESHOLD.key(), "2 GB"));
        for (Table configuredTable : Arrays.asList(
                visible, new FallbackReadFileStoreTable(main, fallback, true))) {
            Map<String, String> params = createBaseParams();
            params.put("serialized_table", Base64.getUrlEncoder().withoutPadding().encodeToString(
                    InstantiationUtil.serializeObject(configuredTable)));
            PaimonJniScanner scanner = new PaimonJniScanner(1024, params);
            Method initTable = PaimonJniScanner.class.getDeclaredMethod("initTable");
            initTable.setAccessible(true);

            InvocationTargetException failure = Assertions.assertThrows(
                    InvocationTargetException.class, () -> initTable.invoke(scanner));
            Assertions.assertTrue(failure.getCause() instanceof IllegalArgumentException);
            Assertions.assertTrue(failure.getCause().getMessage()
                    .contains(CoreOptions.FILE_READER_ASYNC_THRESHOLD.key()));
        }
    }

    @Test
    public void testOldFeSerializedSystemSourceRejectsZeroSplitTarget() throws Exception {
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "0 B"));
        Table filesTable = SystemTableLoader.load(
                "files", new FallbackReadFileStoreTable(main, fallback, true));
        Map<String, String> params = createBaseParams();
        params.put("serialized_table", Base64.getUrlEncoder().withoutPadding().encodeToString(
                InstantiationUtil.serializeObject(filesTable)));
        PaimonJniScanner scanner = new PaimonJniScanner(1024, params);
        Method initTable = PaimonJniScanner.class.getDeclaredMethod("initTable");
        initTable.setAccessible(true);

        InvocationTargetException failure = Assertions.assertThrows(
                InvocationTargetException.class, () -> initTable.invoke(scanner));
        Assertions.assertTrue(failure.getCause() instanceof IllegalArgumentException);
        Assertions.assertTrue(failure.getCause().getMessage()
                .contains(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key()));
    }

    @Test
    public void testOldFeSerializedSystemSourceRejectsFallbackZeroReadBatch() throws Exception {
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.READ_BATCH_SIZE.key(), "0"));
        Table readerBackedSystemTable = SystemTableLoader.load(
                "audit_log", new FallbackReadFileStoreTable(main, fallback, true));
        Map<String, String> params = createBaseParams();
        params.put("serialized_table", Base64.getUrlEncoder().withoutPadding().encodeToString(
                InstantiationUtil.serializeObject(readerBackedSystemTable)));
        PaimonJniScanner scanner = new PaimonJniScanner(1024, params);
        Method initTable = PaimonJniScanner.class.getDeclaredMethod("initTable");
        initTable.setAccessible(true);

        InvocationTargetException failure = Assertions.assertThrows(
                InvocationTargetException.class, () -> initTable.invoke(scanner));
        Assertions.assertTrue(failure.getCause() instanceof IllegalArgumentException);
        Assertions.assertTrue(failure.getCause().getMessage()
                .contains(CoreOptions.READ_BATCH_SIZE.key()));
    }

    @Test
    public void testSerializedFileIndexesSourceKeepsSnapshotDuringJniRebuild() throws Exception {
        org.apache.doris.jni.spi.utils.OffHeap.setTesting();
        try (org.apache.paimon.catalog.Catalog catalog = new org.apache.paimon.catalog.FileSystemCatalog(
                LocalFileIO.create(), new org.apache.paimon.fs.Path(temporaryFolder.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "indexed");
            catalog.createTable(id, org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.INT())
                    .option("bucket", "-1").option("write-only", "true")
                    .option("file-index.bitmap.columns", "id").build(), false);
            FileStoreTable source = (FileStoreTable) catalog.getTable(id);
            for (int value = 1; value <= 2; value++) {
                org.apache.paimon.table.sink.BatchWriteBuilder builder = source.newBatchWriteBuilder();
                try (org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite()) {
                    write.write(org.apache.paimon.data.GenericRow.of(value));
                    try (org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit()) {
                        commit.commit(write.prepareCommit());
                    }
                }
            }
            Table system = SystemTableLoader.load("file_indexes", source);
            org.apache.paimon.table.source.Split split = system.newReadBuilder().newScan().plan().splits().get(0);
            // The unpinned control proves two index files exist; only the transported source pins JNI.
            for (boolean pinned : new boolean[] {false, true}) {
                FileStoreTable transported = pinned ? source.copyWithoutTimeTravel(
                        Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1")) : source;
                Map<String, String> params = createBaseParams();
                params.put("required_fields", "file_path");
                params.put("columns_types", "string");
                params.put("time_zone", "UTC");
                params.put(SERIALIZED_TABLE_CACHE_KEY, "file-index-pin-" + pinned);
                params.put(SERIALIZED_TABLE, encodePaimonObject(system));
                params.put(SERIALIZED_SYSTEM_SOURCE, encodePaimonObject(transported));
                params.put("paimon.doris.system-table-type", "file_indexes");
                params.put("paimon." + PaimonJniScanner.DORIS_MANIFEST_PARALLELISM_CAP, "2");
                params.put("paimon_split", encodePaimonObject(split));
                params.put("paimon_predicate", encodePaimonObject(Collections.emptyList()));
                PaimonJniScanner scanner = new PaimonJniScanner(16, params);
                try {
                    scanner.open();
                    int rows = 0;
                    while (scanner.getNextBatchMeta() != 0) {
                        rows += scanner.getTable().getNumRows();
                        scanner.releaseTable();
                    }
                    Assertions.assertEquals(pinned ? 1 : 2, rows);
                } finally {
                    scanner.close();
                }
            }
        }
    }

    private static String encodePaimonObject(Object value) throws Exception {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(InstantiationUtil.serializeObject(value));
    }

    @Test
    public void testBackendManifestCapReachesHiddenFallbackPlanner() {
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(
                Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "8"));

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(
                new FallbackReadFileStoreTable(main, fallback, true), "8", 4);

        Assertions.assertTrue(safe instanceof FallbackReadFileStoreTable);
        Assertions.assertEquals("4", ((FallbackReadFileStoreTable) safe).other()
                .options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testBackendManifestCapKeepsTheChainGroupOfAChainTable(@TempDir Path dir) {
        // Paimon builds a chain table as a fallback pair whose other branch is a ChainGroupReadTable, and the outer
        // pair accepts no other nested fallback. Bounding the manifest parallelism rebuilds every branch, so the
        // chain group has to come back as one. MUTATION: rebuilding it as a plain fallback pair -> red.
        Table chain = new FallbackReadFileStoreTable(primaryKeyTable(dir, "main"),
                new ChainGroupReadTable(primaryKeyTable(dir, "snapshot"), primaryKeyTable(dir, "delta")), true);

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(chain, "2", 4);

        FileStoreTable group = ((FallbackReadFileStoreTable) safe).other();
        Assertions.assertTrue(group instanceof ChainGroupReadTable, group.getClass().getName());
        Assertions.assertEquals("2", ((ChainGroupReadTable) group).wrapped().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertEquals("2", ((ChainGroupReadTable) group).other().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testBackendCapKeepsTheChainGroupOfAChainTableSystemSource(@TempDir Path dir) throws Exception {
        // A system table over a chain table ($partitions, $files, ...) is rebuilt from the transported source, and
        // the rebuilt wrapper must still read through the chain group: the backend resolves $partitions, and
        // without the delta branch a partition only it holds goes missing. MUTATION: rebuilding the group as a
        // plain fallback pair -> red.
        FileStoreTable chain = new FallbackReadFileStoreTable(primaryKeyTable(dir, "main"),
                new ChainGroupReadTable(primaryKeyTable(dir, "snapshot"), primaryKeyTable(dir, "delta")), true);

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(
                SystemTableLoader.load("partitions", chain), "2", 4, chain, "partitions");

        Field storeTable = safe.getClass().getDeclaredField("storeTable");
        storeTable.setAccessible(true);
        FileStoreTable group = ((FallbackReadFileStoreTable) storeTable.get(safe)).other();
        Assertions.assertTrue(group instanceof ChainGroupReadTable, group.getClass().getName());
        Assertions.assertEquals("2", ((ChainGroupReadTable) group).other().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testBackendCapStillReadsTheChainTablePayloadOfAnOlderFrontend(@TempDir Path dir) {
        // An older FE sends a chain table with its group replaced by a plain table at the snapshot branch. A backend
        // upgraded before the FE keeps reading that payload as it did. MUTATION: rebuilding a pair as a chain group
        // whatever it holds -> red.
        FileStoreTable flattened = new FallbackReadFileStoreTable(primaryKeyTable(dir, "main"),
                primaryKeyTable(dir, "snapshot"), true);

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(flattened, "2", 4);

        Assertions.assertEquals(FallbackReadFileStoreTable.class, safe.getClass());
        FileStoreTable other = ((FallbackReadFileStoreTable) safe).other();
        Assertions.assertFalse(other instanceof FallbackReadFileStoreTable, other.getClass().getName());
        Assertions.assertEquals("2", other.options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testAdvertisedFeCapStillChecksSerializedChildren() {
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(
                Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "200"));

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(
                new FallbackReadFileStoreTable(main, fallback, true), "32", 64);

        Assertions.assertEquals("32", ((FallbackReadFileStoreTable) safe).other()
                .options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testOldFeManifestBackstopKeepsStableMaximum() {
        FileStoreTable visible = serializableFileStoreTable(
                Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "300"));
        FileStoreTable main = serializableFileStoreTable(Collections.emptyMap());
        FileStoreTable fallback = serializableFileStoreTable(
                Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "300"));

        Table safeVisible = PaimonJniScanner.applyBackendManifestParallelism(
                visible, null, 512);
        Table safeFallback = PaimonJniScanner.applyBackendManifestParallelism(
                new FallbackReadFileStoreTable(main, fallback, true), null, 512);

        Assertions.assertEquals("256", safeVisible.options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertEquals("256", ((FallbackReadFileStoreTable) safeFallback).other()
                .options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testMissingManifestParallelismGetsStableBackendCap() {
        FileStoreTable table = serializableFileStoreTable(Collections.emptyMap());

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(table, null, 512);

        Assertions.assertEquals("256",
                safe.options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testFallbackManifestParallelismIsCappedPerBranch() {
        FileStoreTable main = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "1"));
        FileStoreTable fallback = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "128"));
        Table pair = new FallbackReadFileStoreTable(main, fallback, true);

        FallbackReadFileStoreTable unchanged = (FallbackReadFileStoreTable)
                PaimonJniScanner.applyBackendManifestParallelism(pair, "128", 128);
        Assertions.assertEquals("1", unchanged.wrapped().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertEquals("128", unchanged.other().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));

        FallbackReadFileStoreTable capped = (FallbackReadFileStoreTable)
                PaimonJniScanner.applyBackendManifestParallelism(pair, "128", 64);
        Assertions.assertEquals("1", capped.wrapped().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertEquals("64", capped.other().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testFallbackWrapperOrderMatchesPaimonFactoryPrecedence() {
        // Capping a fallback pair rebuilds the wrapper, and Paimon has no accessor for its read order,
        // so isWrappedFirst recovers FileStoreTableFactory's decision from the options. A wrong answer
        // swaps which branch is read first.

        // A fallback branch wins over a configured primary branch.
        Assertions.assertTrue(PaimonJniScanner.isWrappedFirst(fallbackTable(ImmutableMap.of(
                CoreOptions.SCAN_FALLBACK_BRANCH.key(), "fallback",
                CoreOptions.SCAN_PRIMARY_BRANCH.key(), "primary"))));
        Assertions.assertFalse(PaimonJniScanner.isWrappedFirst(fallbackTable(ImmutableMap.of(
                CoreOptions.SCAN_PRIMARY_BRANCH.key(), "primary"))));
        // A blank primary branch is unset for the factory.
        Assertions.assertTrue(PaimonJniScanner.isWrappedFirst(fallbackTable(ImmutableMap.of(
                CoreOptions.SCAN_PRIMARY_BRANCH.key(), "  "))));
        // A chain table is built before the primary-branch selector is consulted.
        Assertions.assertTrue(PaimonJniScanner.isWrappedFirst(fallbackTable(ImmutableMap.of(
                CoreOptions.CHAIN_TABLE_ENABLED.key(), "true",
                CoreOptions.SCAN_PRIMARY_BRANCH.key(), "primary"))));
        // Old FE payloads only represented fallback reads and may not carry either selector.
        Assertions.assertTrue(PaimonJniScanner.isWrappedFirst(fallbackTable(Collections.emptyMap())));
    }

    @Test
    public void testOldFeSystemWrapperPreservesIndependentFallbackLimits() throws Exception {
        FileStoreTable main = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "1"));
        FileStoreTable fallback = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "128"));
        Table wrapper = SystemTableLoader.load(
                "partitions", new FallbackReadFileStoreTable(main, fallback, true));

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(
                wrapper, null, 64);
        Field storeTable = safe.getClass().getDeclaredField("storeTable");
        storeTable.setAccessible(true);
        FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) storeTable.get(safe);

        Assertions.assertEquals("1", pair.wrapped().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertEquals("64", pair.other().options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testBackendCapRebuildsWrapperFromTransportedSystemSource() throws Exception {
        FileStoreTable source = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "32"));
        Table hiddenWrapper = SystemTableLoader.load("partitions", source);

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(
                hiddenWrapper, "16", 4, source, "partitions");

        Field storeTable = safe.getClass().getDeclaredField("storeTable");
        storeTable.setAccessible(true);
        Assertions.assertEquals(SystemTableLoader.load("partitions", source).getClass(), safe.getClass());
        Assertions.assertEquals("4", ((FileStoreTable) storeTable.get(safe)).options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));

        FileStoreTable largeSource = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "300"));
        Table largeWrapper = SystemTableLoader.load("partitions", largeSource);
        Table stableSafe = PaimonJniScanner.applyBackendManifestParallelism(
                largeWrapper, null, 512);
        Field stableStoreTable = stableSafe.getClass().getDeclaredField("storeTable");
        stableStoreTable.setAccessible(true);
        Assertions.assertEquals("256", ((FileStoreTable) stableStoreTable.get(stableSafe)).options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    @Test
    public void testOldFeSystemWrapperGetsBackendManifestBackstop() throws Exception {
        FileStoreTable source = serializableFileStoreTable(Collections.singletonMap(
                CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "32"));
        Table hiddenWrapper = SystemTableLoader.load("partitions", source);

        Table safe = PaimonJniScanner.applyBackendManifestParallelism(
                hiddenWrapper, null, 4);

        Field storeTable = safe.getClass().getDeclaredField("storeTable");
        storeTable.setAccessible(true);
        Assertions.assertEquals("4", ((FileStoreTable) storeTable.get(safe)).options()
                .get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
    }

    /** A primary-key table object, as each branch of a chain table is; no files are written. */
    private static FileStoreTable primaryKeyTable(Path dir, String name) {
        TableSchema schema = new TableSchema(0L,
                Arrays.asList(new DataField(0, "id", DataTypes.INT().notNull()),
                        new DataField(1, "v", DataTypes.STRING())),
                1, Collections.emptyList(), Collections.singletonList("id"), Collections.emptyMap(), "");
        return FileStoreTableFactory.create(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(dir.resolve(name).toUri().toString()), schema);
    }

    private static FileStoreTable serializableFileStoreTable(Map<String, String> options) {
        return (FileStoreTable) Proxy.newProxyInstance(FileStoreTable.class.getClassLoader(),
                new Class[] {FileStoreTable.class}, new SerializableTableHandler(options));
    }

    private static FallbackReadFileStoreTable fallbackTable(Map<String, String> options) {
        return new FallbackReadFileStoreTable(
                serializableFileStoreTable(options),
                serializableFileStoreTable(Collections.emptyMap()), true);
    }

    @Test
    public void testConstructorAcceptsDorisShortTimeZoneForNonTemporalProjection() {
        Map<String, String> params = createBaseParams();
        params.put("required_fields", "id");
        params.put("columns_types", "int");
        params.put("time_zone", "EST");

        new PaimonJniScanner(128, params);
    }

    @Test
    public void testConstructorDecodesDelimiterSafeProjectionNames() {
        Map<String, String> params = createBaseParams();
        params.put("required_fields", "legacy,value,is,ambiguous");
        params.put("required_fields_base64", encodeFields(
                "region,code", "hash#name", "地区 名"));
        params.put("columns_types", "string#string#string");
        params.put("columns_types_base64", encodeFields("string", "string", "string"));

        PaimonJniScanner scanner = new PaimonJniScanner(128, params);

        Assertions.assertArrayEquals(new String[] {"region,code", "hash#name", "地区 名"},
                PaimonJniScanner.requiredFields(params));
        Assertions.assertEquals("3", scanner.getStatistics().get("gauge:PaimonJniRequiredFieldCount"));
        Assertions.assertEquals(0, PaimonJniScanner.getFieldIndex(
                Arrays.asList("region,code", "hash#name", "地区 名"), "REGION,CODE"));
    }

    @Test
    public void testConstructorDecodesDelimiterSafeNestedFieldNamesAndTypes() {
        Map<String, String> params = createBaseParams();
        params.put("required_fields_base64", encodeFields("nested#value"));
        params.put("columns_types", "legacy#type#framing");
        params.put("columns_types_base64", encodeFields(
                "struct<$aGFzaCNuYW1l:string,$cmVnaW9uLGNvZGU:string,$Y29sb246bmFtZQ:string>"));

        InspectablePaimonJniScanner scanner = new InspectablePaimonJniScanner(128, params);

        Assertions.assertEquals(1, scanner.requiredTypes().length);
        ColumnType structType = scanner.requiredTypes()[0];
        Assertions.assertTrue(structType.isStruct());
        Assertions.assertEquals(Arrays.asList("hash#name", "region,code", "colon:name"),
                structType.getChildNames());
    }

    @Test
    public void testVariantAccessPathsStayAlignedWithRequiredFields() {
        Map<String, String> params = createBaseParams();
        params.put("variant_access_path.1.0", encodeFields("name"));
        params.put("variant_access_path.1.1", encodeFields("profile", "city"));

        List<List<List<String>>> paths = PaimonJniScanner.variantAccessPathsByColumn(params, 3);
        Assertions.assertTrue(paths.get(0).isEmpty());
        Assertions.assertEquals(Collections.singletonList("name"), paths.get(1).get(0));
        Assertions.assertEquals(Arrays.asList("profile", "city"), paths.get(1).get(1));
        Assertions.assertTrue(paths.get(2).isEmpty());
    }

    @Test
    public void testConstructorDistinguishesEmptyIdentifierFromEmptyProjection() {
        Map<String, String> oneEmptyField = createBaseParams();
        oneEmptyField.put("required_fields_base64", "$");
        oneEmptyField.put("columns_types_base64", "$c3RyaW5n");

        new PaimonJniScanner(128, oneEmptyField);

        Assertions.assertArrayEquals(new String[] {""}, PaimonJniScanner.requiredFields(oneEmptyField));
        Map<String, String> noFields = createBaseParams();
        noFields.put("required_fields_base64", "");
        noFields.put("columns_types_base64", "");
        Assertions.assertEquals(0, PaimonJniScanner.requiredFields(noFields).length);
        new PaimonJniScanner(128, noFields);
    }

    @Test
    public void testInitReaderUsesReadTypeForNestedProjection() throws Exception {
        Map<String, String> params = createBaseParams();
        params.put("required_fields", "root");
        params.put("columns_types", "struct<profile:struct<city:string>>");
        params.remove("paimon_predicate");
        params.put("paimon_split", Base64.getEncoder().encodeToString(
                InstantiationUtil.serializeObject(null)));
        PaimonJniScanner scanner = new PaimonJniScanner(128, params);

        RowType profileType = new RowType(Arrays.asList(
                new DataField(2, "city", DataTypes.STRING()),
                new DataField(3, "zip", DataTypes.INT())));
        RowType rootType = new RowType(Arrays.asList(
                new DataField(1, "profile", profileType),
                new DataField(4, "ignored", DataTypes.STRING())));
        RowType tableType = new RowType(Collections.singletonList(
                new DataField(0, "root", rootType)));

        AtomicReference<RowType> readType = new AtomicReference<>();
        AtomicBoolean projectionCalled = new AtomicBoolean();
        RecordReader<InternalRow> recordReader = (RecordReader<InternalRow>) Proxy.newProxyInstance(
                RecordReader.class.getClassLoader(), new Class[] {RecordReader.class},
                (proxy, method, args) -> null);
        TableRead tableRead = (TableRead) Proxy.newProxyInstance(
                TableRead.class.getClassLoader(), new Class[] {TableRead.class},
                (proxy, method, args) -> {
                    if ("executeFilter".equals(method.getName())) {
                        return proxy;
                    }
                    if ("createReader".equals(method.getName())) {
                        return recordReader;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        ReadBuilder readBuilder = (ReadBuilder) Proxy.newProxyInstance(
                ReadBuilder.class.getClassLoader(), new Class[] {ReadBuilder.class},
                (proxy, method, args) -> {
                    if ("withReadType".equals(method.getName())) {
                        readType.set((RowType) args[0]);
                        return proxy;
                    }
                    if ("withProjection".equals(method.getName())) {
                        projectionCalled.set(true);
                        return proxy;
                    }
                    if ("withFilter".equals(method.getName())) {
                        return proxy;
                    }
                    if ("newRead".equals(method.getName())) {
                        return tableRead;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        Table table = (Table) Proxy.newProxyInstance(
                Table.class.getClassLoader(), new Class[] {Table.class},
                (proxy, method, args) -> {
                    if ("rowType".equals(method.getName())) {
                        return tableType;
                    }
                    if ("options".equals(method.getName())) {
                        return Collections.emptyMap();
                    }
                    if ("newReadBuilder".equals(method.getName())) {
                        return readBuilder;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        Field tableField = PaimonJniScanner.class.getDeclaredField("table");
        tableField.setAccessible(true);
        tableField.set(scanner, table);
        Field fieldNames = PaimonJniScanner.class.getDeclaredField("paimonAllFieldNames");
        fieldNames.setAccessible(true);
        fieldNames.set(scanner, Collections.singletonList("root"));
        Method initReader = PaimonJniScanner.class.getDeclaredMethod("initReader");
        initReader.setAccessible(true);
        initReader.invoke(scanner);

        Assertions.assertFalse(projectionCalled.get(),
                "a narrowed nested type must use withReadType, not top-level projection");
        Assertions.assertNotNull(readType.get());
        RowType projectedRoot = (RowType) readType.get().getTypeAt(0);
        Assertions.assertEquals(Collections.singletonList("profile"), projectedRoot.getFieldNames());
        Assertions.assertEquals(Collections.singletonList("city"),
                ((RowType) projectedRoot.getTypeAt(0)).getFieldNames());
    }

    /**
     * Captured where the messages really go: the scanner logs through slf4j, and a deployed plugin
     * binds slf4j to java.util.logging because that is what BE's plugin runtime writes into
     * log/jni.log. Debug level is a real risk here - the parameter map carries storage and JDBC
     * credentials, and logging it would put them in a file operators hand around.
     */
    @Test
    public void testDebugSummaryNeverIncludesRawScannerParams() {
        Map<String, String> params = createBaseParams();
        params.put("hadoop.fs.s3a.secret.key", "FAKE_SECRET_MARKER");
        params.put("paimon.jdbc.url", "jdbc:test?password=FAKE_PASSWORD_MARKER");

        java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger(PaimonJniScanner.class.getName());
        java.util.logging.Level originalLevel = logger.getLevel();
        CapturingHandler handler = new CapturingHandler();
        logger.addHandler(handler);
        // slf4j debug is JUL fine; without this the logger inherits a level that drops the record.
        logger.setLevel(java.util.logging.Level.FINE);
        try {
            new PaimonJniScanner(128, params);
        } finally {
            logger.removeHandler(handler);
            logger.setLevel(originalLevel);
        }

        String captured = String.join("\n", handler.messages);
        Assertions.assertFalse(handler.messages.isEmpty(),
                "nothing was captured, so the assertions below prove nothing");
        Assertions.assertTrue(captured.contains("batchSize=128, requiredFieldCount=0"));
        Assertions.assertFalse(captured.contains("FAKE_SECRET_MARKER"));
        Assertions.assertFalse(captured.contains("FAKE_PASSWORD_MARKER"));
        Assertions.assertFalse(captured.contains("hadoop.fs.s3a.secret.key"));
        Assertions.assertFalse(captured.contains("paimon.jdbc.url"));
    }

    @Test
    public void testThreadCountSampleIsSharedWithinTtl() {
        AtomicLong ticker = new AtomicLong(1000L);
        AtomicInteger sampleCalls = new AtomicInteger();
        PaimonJniScanner.CachedThreadCounter counter = new PaimonJniScanner.CachedThreadCounter(
                100L, ticker::get, () -> {
                    sampleCalls.incrementAndGet();
                    return 7;
                });

        Assertions.assertEquals(7, counter.get());
        Assertions.assertEquals(7, counter.get());
        Assertions.assertEquals(1, sampleCalls.get());

        ticker.addAndGet(100L);
        Assertions.assertEquals(7, counter.get());
        Assertions.assertEquals(2, sampleCalls.get());
    }

    @Test
    public void testIOManagerOptionHelpers() throws Exception {
        Map<String, String> params = createBaseParams();
        Assertions.assertFalse(PaimonJniScanner.isIOManagerEnabled(params));

        params.put(PaimonJniScanner.ENABLE_JNI_IO_MANAGER, "true");
        File tempDir = temporaryFolder.resolve("paimon-io-manager").toFile();
        params.put(PaimonJniScanner.JNI_IO_MANAGER_TMP_DIR, tempDir.getAbsolutePath());

        Assertions.assertTrue(PaimonJniScanner.isIOManagerEnabled(params));
        Assertions.assertEquals(tempDir.getAbsolutePath(), PaimonJniScanner.getIOManagerTempDirs(params));
        Assertions.assertNull(PaimonJniScanner.getIOManagerImplClass(params));
        PaimonJniScanner.createIOManager(tempDir.getAbsolutePath()).close();
        Assertions.assertTrue(tempDir.exists());
    }

    @Test
    public void testCreateDefaultAndCustomIOManager() throws Exception {
        File tempDir = temporaryFolder.resolve("paimon-io-manager-impl").toFile();
        IOManager defaultIOManager = PaimonJniScanner.createIOManager(tempDir.getAbsolutePath());
        Assertions.assertTrue(defaultIOManager instanceof IOManagerImpl);
        defaultIOManager.close();

        Map<String, String> params = createBaseParams();
        params.put(PaimonJniScanner.JNI_IO_MANAGER_IMPL_CLASS, TestIOManager.class.getName());
        Assertions.assertEquals(TestIOManager.class.getName(), PaimonJniScanner.getIOManagerImplClass(params));
        IOManager customIOManager = PaimonJniScanner.createIOManager(
                tempDir.getAbsolutePath(), PaimonJniScanner.getIOManagerImplClass(params));
        Assertions.assertTrue(customIOManager instanceof TestIOManager);
        Assertions.assertArrayEquals(new String[] {tempDir.getAbsolutePath()}, customIOManager.tempDirs());
    }

    @Test
    public void testCloseCleansIOManagerTempDirectory() throws Exception {
        File tempDir = Files.createDirectory(temporaryFolder.resolve("paimon-io-manager-clean")).toFile();
        IOManager ioManager = PaimonJniScanner.createIOManager(tempDir.getAbsolutePath());
        FileIOChannel.ID channel = ioManager.createChannel();
        File spillFile = channel.getPathFile();
        Assertions.assertTrue(spillFile.createNewFile());
        File spillDir = spillFile.getParentFile();
        Assertions.assertTrue(spillDir.exists());

        PaimonJniScanner scanner = new PaimonJniScanner(128, createBaseParams());
        Field ioManagerField = PaimonJniScanner.class.getDeclaredField("ioManager");
        ioManagerField.setAccessible(true);
        ioManagerField.set(scanner, ioManager);
        Assertions.assertEquals("1", scanner.getStatistics().get("gauge:PaimonJniIOManagerEnabled"));

        scanner.close();
        Assertions.assertFalse(spillDir.exists());
    }

    @Test
    public void testStatisticsIncludePaimonDiagnostics() throws Exception {
        Map<String, String> params = createBaseParams();
        params.put("paimon_split", "encoded-split");
        params.put("paimon_predicate", "encoded-predicate");
        PaimonJniScanner scanner = new PaimonJniScanner(128, params);
        setTableOptions(scanner, Collections.singletonMap(
                "file-reader-async-threshold", "10 mebibytes"));

        Map<String, String> statistics = scanner.getStatistics();

        Assertions.assertEquals("0", statistics.get("gauge:PaimonJniIOManagerEnabled"));
        Assertions.assertEquals("0", statistics.get("gauge:PaimonJniRequiredFieldCount"));
        Assertions.assertEquals("13", statistics.get("counter:PaimonJniSplitEncodedLength"));
        Assertions.assertEquals("17", statistics.get("counter:PaimonJniPredicateEncodedLength"));
        Assertions.assertEquals("1", statistics.get("gauge:PaimonJniAsyncThresholdConfigured"));
        Assertions.assertEquals(String.valueOf(10L * 1024L * 1024L),
                statistics.get("bytes_gauge:PaimonJniAsyncThresholdBytes"));
        Assertions.assertTrue(statistics.containsKey("gauge:PaimonJniAsyncReaderThreadCount"));
        Assertions.assertTrue(statistics.containsKey("gauge:PaimonJniActiveScannerCount"));
        Assertions.assertFalse(statistics.containsKey("peak:PaimonJniActiveScannerPeakCount"));
        Assertions.assertFalse(statistics.containsKey("peak:PaimonJniAsyncReaderThreadPeakCount"));
        Assertions.assertTrue(statistics.containsKey("counter:PaimonJniReadBatchCalls"));
        Assertions.assertTrue(statistics.containsKey("timer:PaimonJniScannerOpenTime"));
        Assertions.assertTrue(statistics.containsKey("timer:PaimonJniReadBatchTime"));
        Assertions.assertTrue(Long.parseLong(statistics.get("bytes_gauge:PaimonJniJvmHeapUsed")) > 0);
        Assertions.assertTrue(Long.parseLong(statistics.get("bytes_gauge:PaimonJniJvmHeapCommitted")) > 0);
    }

    @Test
    public void testCountThreadsByNamePrefix() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            started.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "paimon-reader-async-thread-test");

        thread.start();
        try {
            Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
            Assertions.assertTrue(PaimonJniScanner.countThreadsByNamePrefix("paimon-reader-async-thread") >= 1);
        } finally {
            release.countDown();
            thread.join(5000);
        }
    }

    @Test
    public void testParseDataSizeBytes() {
        Assertions.assertEquals(Long.valueOf(1024L),
                PaimonJniScanner.parseDataSizeBytes("1 kibibytes").get());
        Assertions.assertEquals(Long.valueOf(10L * 1024L * 1024L),
                PaimonJniScanner.parseDataSizeBytes("10 mebibytes").get());
        Assertions.assertEquals(Long.valueOf(2L * 1024L * 1024L * 1024L),
                PaimonJniScanner.parseDataSizeBytes("2GB").get());
        Assertions.assertFalse(PaimonJniScanner.parseDataSizeBytes("1 gib").isPresent());
        Assertions.assertFalse(PaimonJniScanner.parseDataSizeBytes("unknown").isPresent());
    }

    @Test
    public void testCloseReleasesActiveRecordIterator() throws Exception {
        PaimonJniScanner scanner = new PaimonJniScanner(128, createBaseParams());
        AtomicBoolean released = new AtomicBoolean(false);
        RecordReader.RecordIterator<InternalRow> recordIterator =
                new RecordReader.RecordIterator<InternalRow>() {
                    @Override
                    public InternalRow next() {
                        return null;
                    }

                    @Override
                    public void releaseBatch() {
                        released.set(true);
                    }
                };

        Field recordIteratorField = PaimonJniScanner.class.getDeclaredField("recordIterator");
        recordIteratorField.setAccessible(true);
        recordIteratorField.set(scanner, recordIterator);

        scanner.close();

        Assertions.assertTrue(released.get());
        Assertions.assertNull(recordIteratorField.get(scanner));
    }

    @Test
    public void testFailedCloseReleasesCacheAndRetainsResourcesForRetry() throws Exception {
        String cacheKey = "retryable-close";
        Map<String, String> params = createBaseParams();
        params.put(SERIALIZED_TABLE_CACHE_KEY, cacheKey);
        PaimonJniScanner scanner = new PaimonJniScanner(128, params);
        AtomicInteger iteratorCloseCalls = new AtomicInteger();
        RecordReader.RecordIterator<InternalRow> recordIterator =
                new RecordReader.RecordIterator<InternalRow>() {
                    @Override
                    public InternalRow next() {
                        return null;
                    }

                    @Override
                    public void releaseBatch() {
                        if (iteratorCloseCalls.incrementAndGet() == 1) {
                            throw new RuntimeException("injected iterator close failure");
                        }
                    }
                };
        AtomicInteger readerCloseCalls = new AtomicInteger();
        RecordReader<InternalRow> reader = new RecordReader<InternalRow>() {
            @Override
            public RecordIterator<InternalRow> readBatch() {
                return null;
            }

            @Override
            public void close() throws IOException {
                if (readerCloseCalls.incrementAndGet() == 1) {
                    throw new IOException("injected reader close failure");
                }
            }
        };
        RetryableIOManager ioManager = new RetryableIOManager();

        Field recordIteratorField = PaimonJniScanner.class.getDeclaredField("recordIterator");
        recordIteratorField.setAccessible(true);
        recordIteratorField.set(scanner, recordIterator);
        Field readerField = PaimonJniScanner.class.getDeclaredField("reader");
        readerField.setAccessible(true);
        readerField.set(scanner, reader);
        Field ioManagerField = PaimonJniScanner.class.getDeclaredField("ioManager");
        ioManagerField.setAccessible(true);
        ioManagerField.set(scanner, ioManager);
        PaimonTableCache.TableCacheEntry cacheEntry =
                new PaimonTableCache.TableCacheEntry(newTestTable(Collections.emptyMap()),
                        Collections.emptyList());
        Assertions.assertTrue(PaimonTableCache.publish(cacheKey, cacheEntry));
        Field cacheEntryField = PaimonJniScanner.class.getDeclaredField("tableCacheEntry");
        cacheEntryField.setAccessible(true);
        cacheEntryField.set(scanner, cacheEntry);

        try {
            scanner.close();
            Assertions.fail("expected the first close to fail");
        } catch (IOException expected) {
            Assertions.assertEquals("Failed to release Paimon record iterator", expected.getMessage());
        }
        Assertions.assertSame(recordIterator, recordIteratorField.get(scanner));
        Assertions.assertSame(reader, readerField.get(scanner));
        Assertions.assertSame(ioManager, ioManagerField.get(scanner));
        Assertions.assertEquals(0, PaimonTableCache.size());

        scanner.close();
        Assertions.assertNull(recordIteratorField.get(scanner));
        Assertions.assertNull(readerField.get(scanner));
        Assertions.assertNull(ioManagerField.get(scanner));
        Assertions.assertEquals(2, iteratorCloseCalls.get());
        Assertions.assertEquals(2, readerCloseCalls.get());
        Assertions.assertEquals(2, ioManager.closeCalls.get());
        Assertions.assertEquals(0, PaimonTableCache.size());
    }

    @Test
    public void readFailureRemainsPrimaryWhenCleanupAlsoFails() throws Exception {
        for (String mode : Arrays.asList("checked", "unchecked", "same")) {
            PaimonJniScanner scanner = new PaimonJniScanner(1, createBaseParams());
            IOException readFailure = new IOException("injected batch read failure");
            AtomicInteger closes = new AtomicInteger();
            RecordReader<InternalRow> reader = new RecordReader<InternalRow>() {
                @Override
                public RecordIterator<InternalRow> readBatch() throws IOException {
                    throw readFailure;
                }

                @Override
                public void close() throws IOException {
                    if (closes.incrementAndGet() == 1) {
                        if ("same".equals(mode)) {
                            throw readFailure;
                        }
                        if ("unchecked".equals(mode)) {
                            throw new IllegalStateException("unchecked close failure");
                        }
                        throw new IOException("checked close failure");
                    }
                }
            };
            RetryableIOManager ioManager = new RetryableIOManager();
            Field readerField = PaimonJniScanner.class.getDeclaredField("reader");
            readerField.setAccessible(true);
            readerField.set(scanner, reader);
            Field ioManagerField = PaimonJniScanner.class.getDeclaredField("ioManager");
            ioManagerField.setAccessible(true);
            ioManagerField.set(scanner, ioManager);

            RuntimeException failure = Assertions.assertThrows(RuntimeException.class, scanner::getNext);
            Throwable root = failure;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            Assertions.assertSame(readFailure, root);
            Assertions.assertEquals(1, root.getSuppressed().length);
            Throwable cleanup = root.getSuppressed()[0];
            if ("same".equals(mode)) {
                // Only the spill cleanup failure is distinct from the original exception.
                Assertions.assertEquals("injected IO manager close failure", cleanup.getMessage());
            } else {
                Assertions.assertTrue(cleanup.toString().contains("close failure"));
                Assertions.assertEquals(1, cleanup.getSuppressed().length);
            }
            Assertions.assertEquals(1, ioManager.closeCalls.get());
            scanner.close();
            scanner.close();
            Assertions.assertEquals(2, closes.get());
            Assertions.assertEquals(2, ioManager.closeCalls.get());
            Assertions.assertNull(readerField.get(scanner));
            Assertions.assertNull(ioManagerField.get(scanner));
        }
    }

    private Map<String, String> createBaseParams() {
        Map<String, String> params = new HashMap<>();
        params.put("required_fields", "");
        params.put("columns_types", "");
        params.put("paimon_split", "");
        params.put("paimon_predicate", "");
        params.put(SERIALIZED_TABLE_CACHE_KEY, "test-table-cache-key");
        return params;
    }

    private void assertInvalidTableCacheKey(Map<String, String> params) {
        try {
            new PaimonJniScanner(128, params);
            Assertions.fail("expected constructor to reject an invalid table cache key");
        } catch (IllegalStateException e) {
            Assertions.assertTrue(e.getMessage().contains(SERIALIZED_TABLE_CACHE_KEY));
        }
    }

    private String encodeFields(String... fields) {
        return Arrays.stream(fields)
                .map(field -> "$" + Base64.getEncoder().encodeToString(field.getBytes(StandardCharsets.UTF_8)))
                .collect(java.util.stream.Collectors.joining(","));
    }

    private void setTableOptions(PaimonJniScanner scanner, Map<String, String> options) throws Exception {
        Field tableField = PaimonJniScanner.class.getDeclaredField("table");
        tableField.setAccessible(true);
        tableField.set(scanner, newTestTable(options));
    }

    private Table newTestTable(Map<String, String> options) {
        return (Table) Proxy.newProxyInstance(
                Table.class.getClassLoader(), new Class[] {Table.class}, (proxy, method, args) -> {
                    if ("options".equals(method.getName())) {
                        return options;
                    }
                    if ("toString".equals(method.getName())) {
                        return "TestPaimonTable";
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static class SerializableTableHandler implements InvocationHandler, Serializable {
        private static final long serialVersionUID = 1L;
        private final Map<String, String> options;

        SerializableTableHandler(Map<String, String> options) {
            this.options = options;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            if ("options".equals(method.getName())) {
                return options;
            }
            if ("coreOptions".equals(method.getName())) {
                return CoreOptions.fromMap(options);
            }
            if ("rowType".equals(method.getName())) {
                return new RowType(Collections.emptyList());
            }
            if ("schema".equals(method.getName())) {
                return new TableSchema(0L, Collections.emptyList(), 0,
                        Collections.emptyList(), Collections.emptyList(), options, "");
            }
            if (("copy".equals(method.getName()) || "copyWithoutTimeTravel".equals(method.getName()))
                    && args != null && args.length == 1 && args[0] instanceof Map) {
                Map<String, String> copied = new HashMap<>(options);
                copied.putAll((Map<String, String>) args[0]);
                return serializableFileStoreTable(copied);
            }
            if ("toString".equals(method.getName())) {
                return "SerializablePaimonTable";
            }
            throw new UnsupportedOperationException(method.getName());
        }
    }

    public static class TestIOManager implements IOManager {
        private final String[] tempDirs;

        public TestIOManager(String[] tempDirs) {
            this.tempDirs = tempDirs;
        }

        @Override
        public FileIOChannel.ID createChannel() {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileIOChannel.ID createChannel(String channelName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String[] tempDirs() {
            return tempDirs;
        }

        @Override
        public String pickTempDir() {
            return tempDirs.length == 0 ? null : tempDirs[0];
        }

        @Override
        public FileIOChannel.Enumerator createChannelEnumerator() {
            throw new UnsupportedOperationException();
        }

        @Override
        public BufferFileWriter createBufferFileWriter(FileIOChannel.ID channel) {
            throw new UnsupportedOperationException();
        }

        @Override
        public BufferFileReader createBufferFileReader(FileIOChannel.ID channel) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }

    public static class RetryableIOManager extends TestIOManager {
        private final AtomicInteger closeCalls = new AtomicInteger();

        public RetryableIOManager() {
            super(new String[0]);
        }

        @Override
        public void close() {
            if (closeCalls.incrementAndGet() == 1) {
                throw new RuntimeException("injected IO manager close failure");
            }
        }
    }

    private static class CapturingHandler extends java.util.logging.Handler {
        private final CopyOnWriteArrayList<String> messages = new CopyOnWriteArrayList<>();

        @Override
        public void publish(java.util.logging.LogRecord record) {
            messages.add(record.getMessage());
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    }

    private static class InspectablePaimonJniScanner extends PaimonJniScanner {
        InspectablePaimonJniScanner(int batchSize, Map<String, String> params) {
            super(batchSize, params);
        }

        ColumnType[] requiredTypes() {
            return types;
        }
    }

    @Test
    public void testGetFieldIndexMatchesMixedCaseColumns() {
        Assertions.assertEquals(1, PaimonJniScanner.getFieldIndex(Arrays.asList("data", "mIxEd_COL", "PART"),
                "mixed_col"));
        Assertions.assertEquals(2, PaimonJniScanner.getFieldIndex(Arrays.asList("data", "mIxEd_COL", "PART"),
                "part"));
        Assertions.assertEquals(-1, PaimonJniScanner.getFieldIndex(Arrays.asList("data", "mIxEd_COL", "PART"),
                "missing_col"));
    }
}
