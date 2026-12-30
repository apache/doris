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

import org.apache.doris.paimon.PaimonWriteSchema.OrcFiles;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.arrow.writer.ArrowFieldWriterFactoryVisitor;
import org.apache.paimon.casting.DefaultValueRow;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.columnar.ColumnarArray;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.RowKindFilter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

public class PaimonWriteSchemaTest {

    @Test
    public void testChangelogOperationsSetPaimonRowKind() {
        PaimonWriteSchema schema = PaimonWriteSchema.create(
                tableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "id", "name", "score", "region"},
                true);

        Assertions.assertEquals(RowKind.INSERT,
                changelogRow(schema, PaimonWriteSchema.INSERT_OPERATION).getRowKind());
        Assertions.assertEquals(RowKind.UPDATE_AFTER,
                changelogRow(schema, PaimonWriteSchema.UPDATE_OPERATION).getRowKind());
        Assertions.assertEquals(RowKind.DELETE,
                changelogRow(schema, PaimonWriteSchema.DELETE_OPERATION).getRowKind());
    }

    @Test
    public void testUnknownChangelogOperationRejected() {
        PaimonWriteSchema schema = PaimonWriteSchema.create(
                tableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "id"},
                true);

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(schema, (byte) 9, 1));
    }

    @Test
    public void testReorderedInputProducesTableSchemaRow() {
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType(),
                new String[] {"region", "score", "name", "id"});
        Object[] values = new Object[] {
                BinaryString.fromString("south"),
                86.5D,
                BinaryString.fromString("erin"),
                5
        };

        InternalRow tableRow = tableRow(schema, values);

        Assertions.assertEquals(5, tableRow.getInt(0));
        Assertions.assertEquals("erin", tableRow.getString(1).toString());
        Assertions.assertEquals(86.5D, tableRow.getDouble(2));
        Assertions.assertEquals("south", tableRow.getString(3).toString());
    }

    @Test
    public void testPartialInputLeavesMissingTableFieldsNull() {
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType(),
                new String[] {"region", "id"});
        Object[] values = new Object[] {
                BinaryString.fromString("east"),
                6
        };

        InternalRow tableRow = tableRow(schema, values);

        Assertions.assertEquals(6, tableRow.getInt(0));
        Assertions.assertTrue(tableRow.isNullAt(1));
        Assertions.assertTrue(tableRow.isNullAt(2));
        Assertions.assertEquals("east", tableRow.getString(3).toString());
    }

    @Test
    public void testUnknownColumnRejectedDuringInitialization() {
        IllegalArgumentException exception = Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> PaimonWriteSchema.create(tableType(), new String[] {"unknown"}));

        Assertions.assertTrue(exception.getMessage().contains("unknown"));
    }

    @Test
    public void testOmittedNotNullDefaultIsAppliedBeforeTableWriter() {
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "name", new VarCharType(false, VarCharType.MAX_LENGTH),
                        null, "unknown")));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType, new String[] {"id"});

        InternalRow tableRow = tableRow(schema, 7);

        Assertions.assertEquals(7, tableRow.getInt(0));
        Assertions.assertEquals("unknown", tableRow.getString(1).toString());
    }

    @Test
    public void testOmittedNotNullWithoutDefaultIsLeftForTableWriterValidation() {
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "name", DataTypes.STRING().notNull())));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType, new String[] {"id"});

        InternalRow tableRow = tableRow(schema, 7);

        Assertions.assertEquals(7, tableRow.getInt(0));
        Assertions.assertTrue(tableRow.isNullAt(1));
    }

    @Test
    public void testReorderedInputOverridesDefaultsWhileOmittedFieldUsesDefault() {
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "name", DataTypes.STRING(), null, "unknown"),
                new DataField(2, "score", new DoubleType()),
                new DataField(3, "region", DataTypes.STRING(), null, "north")));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType,
                new String[] {"region", "score", "id"});

        InternalRow tableRow = tableRow(schema,
                BinaryString.fromString("south"),
                92.5D,
                8);

        Assertions.assertEquals(8, tableRow.getInt(0));
        Assertions.assertEquals("unknown", tableRow.getString(1).toString());
        Assertions.assertEquals(92.5D, tableRow.getDouble(2));
        Assertions.assertEquals("south", tableRow.getString(3).toString());
    }

    @Test
    public void testExplicitNullIsNotReplacedByOmittedFieldDefault() {
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "name", DataTypes.STRING(), null, "unknown")));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType,
                new String[] {"name", "id"});

        InternalRow tableRow = tableRow(schema,
                null,
                9);

        Assertions.assertEquals(9, tableRow.getInt(0));
        Assertions.assertTrue(tableRow.isNullAt(1));
    }

    @Test
    public void testExplicitNullForRequiredFieldReachesWriterValidation() {
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "payload", DataTypes.VARIANT().notNull())));
        PaimonWriteSchema schema = PaimonWriteSchema.create(
                tableType, new String[] {"id", "payload"});

        Assertions.assertTrue(schema.inputType().getTypeAt(1).isNullable());
        InternalRow tableRow = tableRow(schema, 9, null);

        Assertions.assertEquals(9, tableRow.getInt(0));
        Assertions.assertTrue(tableRow.isNullAt(1));
    }

    @Test
    public void testPaimonWriterDefaultsExplicitNullRouteFields() {
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "bucket_key", new IntType(), null, "1"),
                new DataField(1, "partition_key", new VarCharType(VarCharType.MAX_LENGTH),
                        null, "default-partition")));
        PaimonWriteSchema schema = PaimonWriteSchema.create(
                tableType, new String[] {"bucket_key", "partition_key"});

        InternalRow tableRow = tableRow(schema, null, null);
        Assertions.assertTrue(tableRow.isNullAt(0));
        Assertions.assertTrue(tableRow.isNullAt(1));

        DefaultValueRow defaultValueRow = DefaultValueRow.create(tableType);
        Assertions.assertNotNull(defaultValueRow);
        InternalRow writerRow = defaultValueRow.replaceRow(tableRow);
        Assertions.assertEquals(1, writerRow.getInt(0));
        Assertions.assertEquals("default-partition", writerRow.getString(1).toString());
    }

    @Test
    public void testTimestampWriterFormats() {
        Map<String, String> options = formatOptions("orc", "0:parquet,1:parquet");
        options.put("num-levels", "2");
        Assertions.assertTrue(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), false));
        // A retained higher run can use the base format or an explicit override above the reduced count.
        Assertions.assertTrue(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), true));
        options.put("file.format", "parquet");
        options.put("file.format.per.level", "2:orc");
        Assertions.assertTrue(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), true));
        options.put("file.format.per.level", "0:orc");
        Assertions.assertFalse(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), false));
        Assertions.assertTrue(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), true));
        options.remove("file.format.per.level");
        options.put("changelog-file.format", "orc");
        Assertions.assertFalse(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), true));
        for (String producer : Arrays.asList("input", "lookup", "full-compaction")) {
            options.put("changelog-producer", producer);
            Assertions.assertTrue(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), true));
            Assertions.assertFalse(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), false));
        }
        options.put("changelog-file.format", "parquet");
        Assertions.assertFalse(PaimonTimestampWriteGuard.writesOrc(CoreOptions.fromMap(options), true));
    }

    @Test
    public void testTimestampDefaultsBypassArrow() {
        // A SQL default is stored as a local timestamp. Use the writer JVM's last half second before the epoch.
        String shifted = new java.sql.Timestamp(-500).toLocalDateTime().toString().replace('T', ' ');
        DataType ts = DataTypes.TIMESTAMP(9);
        assertInvalidDefault(ts, shifted, OrcFiles.SOME, "Paimon ORC");
        assertInvalidDefault(DataTypes.ARRAY(ts), "[" + shifted + "]", OrcFiles.SOME, "Paimon ORC");
        assertInvalidDefault(DataTypes.MAP(DataTypes.STRING(), ts), "{a -> " + shifted + "}",
                OrcFiles.SOME, "Paimon ORC");
        assertInvalidDefault(DataTypes.MAP(ts, DataTypes.INT()), "{" + shifted + " -> 1}",
                OrcFiles.SOME, "Paimon ORC");
        assertInvalidDefault(RowType.of(ts), "{" + shifted + "}", OrcFiles.SOME, "Paimon ORC");
        RowType schema = timestampDefault(DataTypes.TIMESTAMP(9), shifted);
        Assertions.assertNotNull(tableRow(PaimonWriteSchema.create(schema, new String[] {"id"}), 1)
                .getTimestamp(1, 9));
        PaimonWriteSchema specified = timestampSchema(schema, new String[] {"id", "ts"}, OrcFiles.ALL);
        Timestamp supplied = Timestamp.fromEpochMillis(1234567890);
        Assertions.assertEquals(supplied, tableRow(specified, 1, supplied).getTimestamp(1, 9));
        PaimonWriteSchema required = timestampSchema(timestampDefault(DataTypes.TIMESTAMP(9).notNull(), shifted),
                new String[] {"id", "ts"}, OrcFiles.ALL);
        Assertions.assertTrue(tableRow(required, 1, null).isNullAt(1));
    }

    @Test
    public void testTimestampValidationAfterGlobalIndexAssignment(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            for (String engine : Arrays.asList("deduplicate", "first-row")) {
                Identifier id = Identifier.create("db", engine.replace('-', '_'));
                catalog.createTable(id, Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("ts", DataTypes.TIMESTAMP(9))
                        .column("op", DataTypes.STRING().notNull())
                        .partitionKeys("op").primaryKey("id")
                        .option("bucket", "-1").option("file.format", "orc")
                        .option("merge-engine", engine).option("rowkind.field", "op")
                        .option("ignore-delete", "true").build(), false);
                FileStoreTable table = (FileStoreTable) catalog.getTable(id);
                PaimonWriteSchema schema = PaimonWriteSchema.create(table.rowType(),
                        new String[] {"id", "ts", "op"}, false, false, "op", table.primaryKeys(),
                        table.partitionKeys(), OrcFiles.ALL, false, new PaimonTimestampWriteGuard(
                                table.rowType(), true, RowKindFilter.of(table.coreOptions())));
                Timestamp unsafe = Timestamp.fromLocalDateTime(new java.sql.Timestamp(-500).toLocalDateTime());
                List<Integer> checked = new ArrayList<>();
                try (GlobalIndexAssigner assigner = new GlobalIndexAssigner(table, 1 << 20)) {
                    assigner.open(1, 0, (row, bucket) -> {
                        schema.checkTimestamps(row);
                        checked.add(row.getInt(0));
                    });
                    assigner.finishBootstrap();
                    assigner.processInput(schema.tableRow(GenericRow.of(1, null, string("+I"))));
                    if ("deduplicate".equals(engine)) {
                        // The old partition restores +I even though the input operation is ignored.
                        GenericRow move = schema.tableRow(GenericRow.of(1, unsafe, string("-D")));
                        Assertions.assertThrows(IllegalArgumentException.class, () -> assigner.processInput(move));
                    } else {
                        // A FIRST_ROW move emits no row. Its timestamp must not fail the next valid insert.
                        assigner.processInput(schema.tableRow(GenericRow.of(1, unsafe, string("+U"))));
                        assigner.processInput(schema.tableRow(GenericRow.of(2, null, string("+I"))));
                        Assertions.assertEquals(Arrays.asList(1, 2), checked);
                    }
                }
            }
        }
    }

    @Test
    public void testTimestampGuardSkipsUnrelatedNestedData() {
        // Inspecting even the null bitmap here would add a scan of the whole sibling array.
        InternalArray samples = new ColumnarArray(i -> {
            throw new AssertionError("Unrelated array element read");
        }, 0, 100_000);
        Timestamp valid = Timestamp.fromEpochMillis(0, 1);
        InternalMap map = new InternalMap() {
            @Override
            public int size() {
                return 1;
            }

            @Override
            public InternalArray keyArray() {
                return new GenericArray(new Object[] {valid});
            }

            @Override
            public InternalArray valueArray() {
                throw new AssertionError("Unrelated map values materialized");
            }
        };
        DataType ts = DataTypes.TIMESTAMP(9);
        RowType nested = RowType.of(ts, DataTypes.ARRAY(DataTypes.INT()), DataTypes.MAP(ts, DataTypes.INT()));
        RowType type = RowType.of(DataTypes.ARRAY(nested));
        PaimonTimestampWriteGuard guard = new PaimonTimestampWriteGuard(type, false, null);
        GenericRow row = GenericRow.of(new GenericArray(new Object[] {null, GenericRow.of(valid, samples, map)}));
        Assertions.assertDoesNotThrow(() -> guard.check(row, null, null));
        Timestamp overflow = Timestamp.fromEpochMillis(Long.MAX_VALUE);
        GenericRow bad = GenericRow.of(new GenericArray(new Object[] {GenericRow.of(overflow, samples, map)}));
        Assertions.assertThrows(IllegalArgumentException.class, () -> guard.check(bad, null, null));
    }

    @Test
    public void testIgnoredRetractsSkipTimestampValidation() {
        String shifted = new java.sql.Timestamp(-500).toLocalDateTime().toString().replace('T', ' ');
        RowType type = new RowType(Arrays.asList(new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "ts", DataTypes.TIMESTAMP(9), null, shifted),
                new DataField(2, "op", DataTypes.STRING(), null, "-D")));
        for (boolean ignoreDeletes : new boolean[] {true, false}) {
            PaimonWriteSchema schema = PaimonWriteSchema.create(type, new String[] {"id", "ts", "op"}, false,
                    false, "op", Collections.singletonList("id"), Collections.emptyList(), OrcFiles.ALL, false,
                    new PaimonTimestampWriteGuard(type, true, new RowKindFilter(ignoreDeletes, true)));
            Timestamp unsafe = Timestamp.fromLocalDateTime(new java.sql.Timestamp(-500).toLocalDateTime());
            Assertions.assertDoesNotThrow(() -> tableRow(schema, 1, unsafe, BinaryString.fromString("-U")));
            if (ignoreDeletes) {
                Assertions.assertDoesNotThrow(() -> tableRow(schema, 1, null, null));
                Assertions.assertDoesNotThrow(() -> tableRow(schema, 1, unsafe, BinaryString.fromString("-D")));
            } else {
                Assertions.assertThrows(IllegalArgumentException.class, () -> tableRow(schema, 1, null, null));
            }
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> tableRow(schema, 1, unsafe, BinaryString.fromString("+I")));
            Assertions.assertDoesNotThrow(
                    () -> tableRow(schema, 2, Timestamp.fromEpochMillis(1234567890), BinaryString.fromString("+I")));
        }
    }

    @Test
    public void testRequiredTimestampDefaultOnDelete() {
        // A deduplicate delete permits NULL payloads even for NOT NULL fields. The input log
        // contains the substituted value, and rowkind.field can appear after the payload.
        String shifted = new java.sql.Timestamp(-500).toLocalDateTime().toString().replace('T', ' ');
        RowType type = new RowType(Arrays.asList(new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "ts", DataTypes.TIMESTAMP(9).notNull(), null, shifted),
                new DataField(2, "op", DataTypes.STRING(), null, "-D")));
        PaimonWriteSchema byField = PaimonWriteSchema.create(type, new String[] {"id", "ts", "op"}, false,
                false, "op", Collections.singletonList("id"), Collections.emptyList(), OrcFiles.NONE, false,
                new PaimonTimestampWriteGuard(type, true, null));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(byField, 1, null, BinaryString.fromString("-D")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> tableRow(byField, 1, null, null));
        Assertions.assertTrue(tableRow(byField, 1, null, BinaryString.fromString("+I")).isNullAt(1));
        PaimonWriteSchema changelog = PaimonWriteSchema.create(type,
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "id", "ts"}, true, false, null,
                Collections.singletonList("id"), Collections.emptyList(), OrcFiles.ALL, false);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(changelog, PaimonWriteSchema.DELETE_OPERATION, 1, null));
        Assertions.assertTrue(tableRow(changelog, PaimonWriteSchema.UPDATE_OPERATION, 1, null).isNullAt(1));
    }

    @Test
    public void testTimestampDefaultsOutsideReadableRange() {
        for (int precision : new int[] {7, 8}) {
            assertInvalidDefault(DataTypes.TIMESTAMP(precision), "1677-09-21 00:12:43.145224192",
                    OrcFiles.NONE, "TIMESTAMP_NS range");
        }
        assertInvalidDefault(DataTypes.TIMESTAMP(9), "2262-04-11 23:47:16.854775808",
                OrcFiles.NONE, "TIMESTAMP_NS range");
        for (String value : Arrays.asList("1677-09-21 00:12:43.145224192", "2262-04-11 23:47:16.854775807")) {
            RowType schema = timestampDefault(DataTypes.TIMESTAMP(9), value);
            Assertions.assertNotNull(tableRow(PaimonWriteSchema.create(schema, new String[] {"id"}), 1)
                    .getTimestamp(1, 9));
        }
    }

    private static RowType timestampDefault(DataType type, String value) {
        return new RowType(Arrays.asList(new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "ts", type, null, value)));
    }

    private static PaimonWriteSchema timestampSchema(RowType type, String[] columns, OrcFiles files) {
        return PaimonWriteSchema.create(type, columns, false, false, null, Collections.emptyList(),
                Collections.emptyList(), files, false);
    }

    private static void assertInvalidDefault(DataType type, String value, OrcFiles files, String message) {
        RowType schema = timestampDefault(type, value);
        PaimonWriteSchema omitted = timestampSchema(schema, new String[] {"id"}, files);
        PaimonWriteSchema specified = timestampSchema(schema, new String[] {"ts", "id"}, files);
        Assertions.assertTrue(Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(omitted, 1)).getMessage().contains(message));
        Assertions.assertTrue(Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(specified, null, 1)).getMessage().contains(message));
    }

    @Test
    public void testOmittedComplexDefaultsUsePaimonInternalValues() {
        RowType nestedType = RowType.of(DataTypes.INT(), DataTypes.STRING());
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "numbers", DataTypes.ARRAY(DataTypes.INT()), null, "[1, 2, 3]"),
                new DataField(2, "properties",
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()), null, "{one -> 1, two -> 2}"),
                new DataField(3, "nested", nestedType, null, "{42, default-value}")));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType, new String[] {"id"});

        InternalRow tableRow = tableRow(schema, 10);

        InternalArray numbers = tableRow.getArray(1);
        Assertions.assertEquals(3, numbers.size());
        Assertions.assertEquals(1, numbers.getInt(0));
        Assertions.assertEquals(3, numbers.getInt(2));

        InternalMap properties = tableRow.getMap(2);
        Assertions.assertEquals(2, properties.size());
        Map<String, Integer> actualProperties = new HashMap<>();
        for (int i = 0; i < properties.size(); i++) {
            actualProperties.put(
                    properties.keyArray().getString(i).toString(),
                    properties.valueArray().getInt(i));
        }
        Assertions.assertEquals(1, actualProperties.get("one"));
        Assertions.assertEquals(2, actualProperties.get("two"));

        InternalRow nested = tableRow.getRow(3, 2);
        Assertions.assertEquals(42, nested.getInt(0));
        Assertions.assertEquals("default-value", nested.getString(1).toString());
    }

    @Test
    public void testCharPaddingPadsCharValuesToTheColumnLengthInCodePoints() {
        // Spark and Flink pad a CHAR(n) value with spaces to n characters when they write it, and Paimon compares
        // primary keys and hashes buckets by bytes, so an unpadded 'a' would be another key than their 'a  '. A
        // longer value is kept: Doris has already decided whether to cut it, and VARCHAR is never padded.
        // MUTATION: not padding, or padding to the length in bytes -> red.
        PaimonWriteSchema schema = PaimonWriteSchema.create(charTableType(),
                new String[] {"id", "code", "note"}, false, true);

        Assertions.assertEquals("a  ", tableRow(schema, 1, string("a"), string("a")).getString(1).toString());
        Assertions.assertEquals("中  ", tableRow(schema, 1, string("中"), null).getString(1).toString());
        Assertions.assertEquals("abc", tableRow(schema, 1, string("abc"), null).getString(1).toString());
        Assertions.assertEquals("abcd", tableRow(schema, 1, string("abcd"), null).getString(1).toString());
        Assertions.assertTrue(tableRow(schema, 1, null, null).isNullAt(1));
        Assertions.assertEquals("a", tableRow(schema, 1, string("a"), string("a")).getString(2).toString());
    }

    @Test
    public void testCharPaddingPadsCharValuesNestedInArraysMapsAndRows() {
        // Spark and Flink pad nested CHAR values too. A map keeps its entries in their order.
        // MUTATION: padding only top-level values -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "codes", DataTypes.ARRAY(DataTypes.CHAR(3))),
                new DataField(1, "labels", DataTypes.MAP(DataTypes.CHAR(2), DataTypes.CHAR(3))),
                new DataField(2, "item", DataTypes.ROW(DataTypes.FIELD(3, "code", DataTypes.CHAR(3)),
                        DataTypes.FIELD(4, "count", DataTypes.INT()))),
                new DataField(5, "rows", DataTypes.ARRAY(DataTypes.ROW(
                        DataTypes.FIELD(6, "code", DataTypes.CHAR(2))))),
                new DataField(7, "numbers", DataTypes.ARRAY(DataTypes.INT()))));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType,
                new String[] {"codes", "labels", "item", "rows", "numbers"}, false, true);
        GenericArray numbers = new GenericArray(new Object[] {1, 2});

        InternalRow tableRow = tableRow(schema,
                new GenericArray(new Object[] {string("a"), null, string("abc")}),
                new GenericMap(Collections.singletonMap(string("k"), string("v"))),
                GenericRow.of(string("a"), 7),
                new GenericArray(new Object[] {GenericRow.of(string("x"))}),
                numbers);

        InternalArray codes = tableRow.getArray(0);
        Assertions.assertEquals("a  ", codes.getString(0).toString());
        Assertions.assertTrue(codes.isNullAt(1));
        Assertions.assertEquals("abc", codes.getString(2).toString());
        InternalMap labels = tableRow.getMap(1);
        Assertions.assertEquals(1, labels.size());
        Assertions.assertEquals("k ", labels.keyArray().getString(0).toString());
        Assertions.assertEquals("v  ", labels.valueArray().getString(0).toString());
        InternalRow item = tableRow.getRow(2, 2);
        Assertions.assertEquals("a  ", item.getString(0).toString());
        Assertions.assertEquals(7, item.getInt(1));
        Assertions.assertEquals("x ", tableRow.getArray(3).getRow(0, 1).getString(0).toString());
        Assertions.assertSame(numbers, tableRow.getArray(4));

        Map<BinaryString, BinaryString> keys = new LinkedHashMap<>();
        keys.put(string("k"), string("1"));
        keys.put(string("ab"), string("2"));
        InternalMap padded = tableRow(schema, null, new GenericMap(keys), null, null, null).getMap(1);
        Assertions.assertEquals(2, padded.size());
        Assertions.assertEquals("k ", padded.keyArray().getString(0).toString());
        Assertions.assertEquals("ab", padded.keyArray().getString(1).toString());
        Assertions.assertEquals("1  ", padded.valueArray().getString(0).toString());
        Assertions.assertEquals("2  ", padded.valueArray().getString(1).toString());
    }

    @Test
    public void testMapKeysThatPaddingMakesEqualFailTheRow() {
        // A map holds one entry per key, and Paimon's Avro reader keeps only one of the two 'k ' keys that padding
        // makes of the distinct keys 'k' and 'k ', so such a map fails the row. Keys that were equal before padding
        // are kept as they are, and keys that stay distinct are padded.
        // MUTATION: no check, or failing keys that were equal before padding too -> red.
        RowType tableType = new RowType(Collections.singletonList(
                new DataField(0, "labels", DataTypes.MAP(DataTypes.CHAR(2), DataTypes.INT()))));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType, new String[] {"labels"}, false, true);

        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(schema, map(new Object[] {string("k"), string("k ")}, new Object[] {1, 2})));
        Assertions.assertTrue(e.getMessage().contains("column 'labels'"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("keys 'k' and 'k ' into the same key 'k '"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("enable_paimon_write_char_padding"), e.getMessage());

        InternalMap equalKeys = tableRow(schema, map(new Object[] {string("k"), string("k")}, new Object[] {1, 2}))
                .getMap(0);
        Assertions.assertEquals(2, equalKeys.size());
        Assertions.assertEquals("k ", equalKeys.keyArray().getString(0).toString());
        Assertions.assertEquals("k ", equalKeys.keyArray().getString(1).toString());
        InternalMap distinctKeys = tableRow(schema,
                map(new Object[] {string("k"), string("kk")}, new Object[] {1, 2})).getMap(0);
        Assertions.assertEquals("k ", distinctKeys.keyArray().getString(0).toString());
        Assertions.assertEquals("kk", distinctKeys.keyArray().getString(1).toString());
        Assertions.assertEquals(2, distinctKeys.valueArray().getInt(1));
    }

    @Test
    public void testCharValuesAreWrittenAsTheyAreWhenPaddingIsOff() {
        PaimonWriteSchema schema = PaimonWriteSchema.create(charTableType(),
                new String[] {"id", "code", "note"}, false, false);

        Assertions.assertEquals("a", tableRow(schema, 1, string("a"), null).getString(1).toString());
    }

    @Test
    public void testCharPaddingLeavesUpdateAndDeleteRowsAlone() {
        // An UPDATE or DELETE row carries the key that Doris read back from the table, which must stay byte-equal
        // to the stored key for Paimon to match it: a key an earlier Doris wrote without padding would otherwise
        // never be updated or deleted. MUTATION: padding every row kind -> red.
        PaimonWriteSchema schema = PaimonWriteSchema.create(charTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "id", "code"}, true, true);

        Assertions.assertEquals("a  ", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, 1, string("a"))
                .getString(1).toString());
        Assertions.assertEquals("a", tableRow(schema, PaimonWriteSchema.UPDATE_OPERATION, 1, string("a"))
                .getString(1).toString());
        Assertions.assertEquals("a", tableRow(schema, PaimonWriteSchema.DELETE_OPERATION, 1, string("a"))
                .getString(1).toString());
    }

    @Test
    public void testCharPaddingLeavesTheRowKindFieldAlone() {
        // Paimon takes the row kind of a row from the value of its rowkind.field as it is (RowKind.fromShortString),
        // so a CHAR(3) '+I' padded to '+I ' would fail the write. The other CHAR columns are padded.
        // MUTATION: padding the rowkind.field column -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "kind", new CharType(3)),
                new DataField(2, "code", new CharType(3))));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType,
                new String[] {"id", "kind", "code"}, false, true, "kind");

        InternalRow tableRow = tableRow(schema, 1, string("+I"), string("a"));
        Assertions.assertEquals("+I", tableRow.getString(1).toString());
        Assertions.assertEquals("a  ", tableRow.getString(2).toString());
    }

    @Test
    public void testRowKindFieldValueDecidesWhetherARowIsPadded() {
        // A table with a rowkind.field takes the kind of a row from that field's value when Paimon writes it, after
        // filling a NULL with the field's default and ignoring case, so a '-D', '-U' or '+U' row carries a key to
        // match, as an UPDATE or DELETE row does, and is not padded: a '-D' row whose key Doris read back as 'k' has
        // to delete the stored 'k', not 'k  '. A row Paimon decodes as '+I' is padded: '+I', '+i', or a NULL or an
        // omitted value under a '+I' or '+i' default. A NULL without a default and an unknown value are left for
        // Paimon to reject. MUTATION: padding by the row's RowKind alone, comparing the value byte by byte, or not
        // filling an explicit NULL with the default -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "code", new CharType(false, 3)),
                new DataField(1, "kind", new VarCharType(2)),
                new DataField(2, "label", new CharType(3))));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType,
                new String[] {"code", "kind", "label"}, false, true, "kind", Collections.singletonList("code"));

        for (String kind : Arrays.asList("+I", "+i")) {
            InternalRow inserted = tableRow(schema, string("k"), string(kind), string("a"));
            Assertions.assertEquals("k  ", inserted.getString(0).toString(), kind);
            Assertions.assertEquals("a  ", inserted.getString(2).toString(), kind);
        }
        for (String kind : Arrays.asList("-D", "-U", "+U", "-d", "+X")) {
            InternalRow row = tableRow(schema, string("k"), string(kind), string("a"));
            Assertions.assertEquals("k", row.getString(0).toString(), kind);
            Assertions.assertEquals("a", row.getString(2).toString(), kind);
        }
        Assertions.assertEquals("k", tableRow(schema, string("k"), null, string("a")).getString(0).toString());

        for (String kind : Arrays.asList("+I", "+i", "-D")) {
            RowType withDefault = new RowType(Arrays.asList(
                    new DataField(0, "code", new CharType(false, 3)),
                    new DataField(1, "kind", new VarCharType(2), null, kind)));
            String expected = "-D".equals(kind) ? "k" : "k  ";
            PaimonWriteSchema omitted = PaimonWriteSchema.create(withDefault, new String[] {"code"}, false, true,
                    "kind", Collections.singletonList("code"));
            Assertions.assertEquals(expected, tableRow(omitted, string("k")).getString(0).toString(), kind);
            PaimonWriteSchema explicitNull = PaimonWriteSchema.create(withDefault, new String[] {"code", "kind"},
                    false, true, "kind", Collections.singletonList("code"));
            Assertions.assertEquals(expected, tableRow(explicitNull, string("k"), null).getString(0).toString(),
                    kind);
        }
    }

    @Test
    public void testOverwritePadsEveryRowOfARowKindFieldTable() {
        // An overwrite replaces the partitions it writes, so none of its rows matches a stored key. FE pads the
        // static partition value of INSERT OVERWRITE ... PARTITION (p = 'x') into the overwrite filter, so a '+U'
        // or '-D' row has to land in 'x  ' too, or Paimon rejects its file as outside the overwritten partition;
        // and a '+I' and a '-D' of one key in the statement still cancel out. An ORC table pads every row anyway.
        // MUTATION: padding by the decoded row kind in an overwrite -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "id", new IntType(false)),
                new DataField(1, "p", new CharType(false, 3)),
                new DataField(2, "kind", new VarCharType(2)),
                new DataField(3, "code", new CharType(3))));
        String[] columns = {"id", "p", "kind", "code"};
        PaimonWriteSchema overwrite = PaimonWriteSchema.create(tableType, columns, false, true, "kind",
                Arrays.asList("id", "p"), Collections.singletonList("p"), OrcFiles.NONE, true);
        for (String kind : Arrays.asList("+I", "+U", "-D", "-U")) {
            InternalRow row = tableRow(overwrite, 1, string("x"), string(kind), string("k"));
            Assertions.assertEquals("x  ", row.getString(1).toString(), kind);
            Assertions.assertEquals("k  ", row.getString(3).toString(), kind);
            Assertions.assertEquals(kind, row.getString(2).toString(), kind);
        }

        PaimonWriteSchema orcOverwrite = PaimonWriteSchema.create(tableType, columns, false, true, "kind",
                Arrays.asList("id", "p"), Collections.singletonList("p"), OrcFiles.ALL, true);
        InternalRow orcRow = tableRow(orcOverwrite, 1, string("x"), string("+U"), string("k"));
        Assertions.assertEquals("x  ", orcRow.getString(1).toString());
        Assertions.assertEquals("k  ", orcRow.getString(3).toString());

        PaimonWriteSchema insert = PaimonWriteSchema.create(tableType, columns, false, true, "kind",
                Arrays.asList("id", "p"), Collections.singletonList("p"), OrcFiles.NONE, false);
        Assertions.assertEquals("x",
                tableRow(insert, 1, string("x"), string("+U"), string("k")).getString(1).toString());
    }

    @Test
    public void testMapKeysOfArrowRowsAreComparedByTheirBytes() throws Exception {
        // The writer gets its rows from an Arrow batch, where a nested ROW or ARRAY key is a columnar row or array
        // that supports neither hashCode, equals nor toString, and a ColumnarArray keeps identity equality. Keys are
        // compared by their bytes and printed as Paimon casts them to STRING instead. MUTATION: hashing the key
        // objects -> UnsupportedOperationException for the first three maps, and no error for the last, whose keys
        // hold arrays; printing the keys with toString -> UnsupportedOperationException for the colliding ones.
        PaimonWriteSchema nestedRowKey = PaimonWriteSchema.create(new RowType(Collections.singletonList(
                new DataField(0, "labels", DataTypes.MAP(DataTypes.ROW(
                        DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                        DataTypes.FIELD(2, "r", DataTypes.ROW(DataTypes.FIELD(3, "i", DataTypes.INT())))),
                        DataTypes.INT())))), new String[] {"labels"}, false, true);
        Map<InternalRow, Integer> oneKey = new LinkedHashMap<>();
        oneKey.put(GenericRow.of(string("k"), GenericRow.of(1)), 7);
        checkArrowTableRow(nestedRowKey, GenericRow.of(new GenericMap(oneKey)), row -> {
            InternalMap padded = row.getMap(0);
            Assertions.assertEquals(1, padded.size());
            Assertions.assertEquals("k ", padded.keyArray().getRow(0, 2).getString(0).toString());
            Assertions.assertEquals(1, padded.keyArray().getRow(0, 2).getRow(1, 1).getInt(0));
            Assertions.assertEquals(7, padded.valueArray().getInt(0));
        });

        Map<InternalRow, Integer> rowKeys = new LinkedHashMap<>();
        rowKeys.put(GenericRow.of(string("k"), 1), 1);
        rowKeys.put(GenericRow.of(string("k "), 1), 2);
        assertCollidingKeysFailTheRow(DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "i", DataTypes.INT())), rowKeys,
                "'{k, 1}' and '{k , 1}' into the same key '{k , 1}'");

        Map<InternalArray, Integer> arrayKeys = new LinkedHashMap<>();
        arrayKeys.put(new GenericArray(new Object[] {string("k")}), 1);
        arrayKeys.put(new GenericArray(new Object[] {string("k ")}), 2);
        assertCollidingKeysFailTheRow(DataTypes.ARRAY(DataTypes.CHAR(2)), arrayKeys,
                "'[k]' and '[k ]' into the same key '[k ]'");

        Map<InternalRow, Integer> rowWithArrayKeys = new LinkedHashMap<>();
        rowWithArrayKeys.put(GenericRow.of(string("k"), new GenericArray(new int[] {1})), 1);
        rowWithArrayKeys.put(GenericRow.of(string("k "), new GenericArray(new int[] {1})), 2);
        assertCollidingKeysFailTheRow(DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "a", DataTypes.ARRAY(DataTypes.INT()))), rowWithArrayKeys,
                "'{k, [1]}' and '{k , [1]}' into the same key '{k , [1]}'");
    }

    @Test
    public void testMapsNestedInMapKeysAreComparedRegardlessOfTheirEntryOrder() throws Exception {
        // Paimon compares maps regardless of the order of their entries, and its Avro reader puts the keys of a map in
        // a hash map, so padding makes the keys (k, {a: 1, b: 2}) and (k , {b: 2, a: 1}) one key, though their bytes
        // differ. Keys that were one key before padding are kept as they are, and keys whose nested maps differ stay
        // distinct. MUTATION: comparing the keys without sorting the entries of their nested maps, or sorting them by
        // bytes left in the serializer's reused buffer -> no error for the first two maps.
        DataType innerMapType = DataTypes.MAP(DataTypes.STRING(), DataTypes.INT());
        Map<InternalRow, Integer> reversed = new LinkedHashMap<>();
        reversed.put(GenericRow.of(string("k"),
                map(new Object[] {string("a"), string("b")}, new Object[] {1, 2})), 10);
        reversed.put(GenericRow.of(string("k "),
                map(new Object[] {string("b"), string("a")}, new Object[] {2, 1})), 20);
        DataType keyType = DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "m", innerMapType));
        assertCollidingKeysFailTheRow(keyType, reversed,
                "'{k, {a -> 1, b -> 2}}' and '{k , {b -> 2, a -> 1}}' into the same key '{k , {b -> 2, a -> 1}}'");

        Map<InternalRow, Integer> reversedInArray = new LinkedHashMap<>();
        reversedInArray.put(GenericRow.of(string("k"), new GenericArray(new Object[] {
                map(new Object[] {string("a"), string("b")}, new Object[] {1, 2})})), 10);
        reversedInArray.put(GenericRow.of(string("k "), new GenericArray(new Object[] {
                map(new Object[] {string("b"), string("a")}, new Object[] {2, 1})})), 20);
        assertCollidingKeysFailTheRow(DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "a", DataTypes.ARRAY(innerMapType))), reversedInArray,
                "'{k, [{a -> 1, b -> 2}]}' and '{k , [{b -> 2, a -> 1}]}' into the same key");

        PaimonWriteSchema schema = PaimonWriteSchema.create(new RowType(Collections.singletonList(
                new DataField(0, "labels", DataTypes.MAP(keyType, DataTypes.INT())))),
                new String[] {"labels"}, false, true);
        Map<InternalRow, Integer> equalBeforePadding = new LinkedHashMap<>();
        equalBeforePadding.put(GenericRow.of(string("k "),
                map(new Object[] {string("a"), string("b")}, new Object[] {1, 2})), 10);
        equalBeforePadding.put(GenericRow.of(string("k "),
                map(new Object[] {string("b"), string("a")}, new Object[] {2, 1})), 20);
        checkArrowTableRow(schema, GenericRow.of(new GenericMap(equalBeforePadding)), row -> {
            InternalMap kept = row.getMap(0);
            Assertions.assertEquals(2, kept.size());
            Assertions.assertEquals("b", kept.keyArray().getRow(1, 2).getMap(1).keyArray().getString(0).toString());
            Assertions.assertEquals(20, kept.valueArray().getInt(1));
        });
        Map<InternalRow, Integer> distinctNestedMaps = new LinkedHashMap<>();
        distinctNestedMaps.put(GenericRow.of(string("k"), map(new Object[] {string("a")}, new Object[] {1})), 10);
        distinctNestedMaps.put(GenericRow.of(string("k "), map(new Object[] {string("a")}, new Object[] {2})), 20);
        checkArrowTableRow(schema, GenericRow.of(new GenericMap(distinctNestedMaps)), row -> {
            InternalMap padded = row.getMap(0);
            Assertions.assertEquals(2, padded.size());
            Assertions.assertEquals("k ", padded.keyArray().getRow(0, 2).getString(0).toString());
            Assertions.assertEquals("k ", padded.keyArray().getRow(1, 2).getString(0).toString());
            Assertions.assertEquals(20, padded.valueArray().getInt(1));
        });
    }

    @Test
    public void testNaNsInMapKeysAreComparedRegardlessOfTheirBits() throws Exception {
        // Paimon compares a FLOAT or DOUBLE as Double.equals does, taking NaNs of any bits as one value, and its Avro
        // reader puts the keys of a map in a hash map, while the bytes of a ROW keep the bits of a NaN, as the Arrow
        // batch keeps the sign of a NaN a query casts at run time. So padding makes the keys (k, NaN) and (k , -NaN)
        // one key, though their bytes differ. Keys that were one key before padding are kept as they are, and -0.0
        // stays apart from 0.0, as it does for Paimon. MUTATION: comparing the keys without making their NaNs the
        // canonical NaN -> no error for the first three maps; making -0.0 into 0.0 -> an error for the last one.
        double negativeNaN = Double.longBitsToDouble(0xfff8000000000000L);
        Assertions.assertNotEquals(Double.doubleToRawLongBits(Double.NaN), Double.doubleToRawLongBits(negativeNaN));
        DataType keyType = DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "d", DataTypes.DOUBLE()));
        Map<InternalRow, Integer> doubles = new LinkedHashMap<>();
        doubles.put(GenericRow.of(string("k"), Double.NaN), 10);
        doubles.put(GenericRow.of(string("k "), negativeNaN), 20);
        assertCollidingKeysFailTheRow(keyType, doubles, "'{k, NaN}' and '{k , NaN}' into the same key '{k , NaN}'");

        Map<InternalRow, Integer> floats = new LinkedHashMap<>();
        floats.put(GenericRow.of(string("k"), Float.NaN), 10);
        floats.put(GenericRow.of(string("k "), Float.intBitsToFloat(0xffc00000)), 20);
        assertCollidingKeysFailTheRow(DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "f", DataTypes.FLOAT())), floats, "into the same key '{k , NaN}'");

        Map<InternalRow, Integer> nestedRows = new LinkedHashMap<>();
        nestedRows.put(GenericRow.of(string("k"), GenericRow.of(Double.NaN)), 10);
        nestedRows.put(GenericRow.of(string("k "), GenericRow.of(negativeNaN)), 20);
        assertCollidingKeysFailTheRow(DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "r", DataTypes.ROW(DataTypes.FIELD(3, "d", DataTypes.DOUBLE())))), nestedRows,
                "into the same key '{k , {NaN}}'");

        PaimonWriteSchema schema = PaimonWriteSchema.create(new RowType(Collections.singletonList(
                new DataField(0, "labels", DataTypes.MAP(keyType, DataTypes.INT())))),
                new String[] {"labels"}, false, true);
        // A hash map would keep one of these keys, so the map is built over the two of them.
        InternalMap equalBeforePadding = map(new Object[] {GenericRow.of(string("k "), Double.NaN),
                GenericRow.of(string("k "), negativeNaN)}, new Object[] {10, 20});
        checkArrowTableRow(schema, GenericRow.of(equalBeforePadding), row -> {
            InternalMap kept = row.getMap(0);
            Assertions.assertEquals(2, kept.size());
            Assertions.assertEquals(20, kept.valueArray().getInt(1));
        });
        Map<InternalRow, Integer> zeros = new LinkedHashMap<>();
        zeros.put(GenericRow.of(string("k"), 0.0), 10);
        zeros.put(GenericRow.of(string("k "), -0.0), 20);
        checkArrowTableRow(schema, GenericRow.of(new GenericMap(zeros)), row -> {
            InternalMap padded = row.getMap(0);
            Assertions.assertEquals(2, padded.size());
            Assertions.assertEquals("k ", padded.keyArray().getRow(0, 2).getString(0).toString());
            Assertions.assertEquals("k ", padded.keyArray().getRow(1, 2).getString(0).toString());
            Assertions.assertEquals(-0.0, padded.keyArray().getRow(1, 2).getDouble(1));
        });
    }

    @Test
    public void testMapsNestedInMapKeysAreComparedByTheLastEntryOfEachKey() throws Exception {
        // Paimon's Avro reader puts the entries of a map in a hash map, which keeps the value of the last of the
        // entries with equal keys, so the nested map {NaN: 1, -NaN: 2}, which Doris's map() keeps whole, is read back
        // as {NaN: 2}. Padding then makes the keys (k, {NaN: 1, -NaN: 2}) and (k , {NaN: 2}) one key, though one of
        // the nested maps has two entries and the other one. Keys that were one key before padding are kept as they
        // are, keys whose nested maps keep other last values stay distinct, and the nested maps are written whole.
        // MUTATION: comparing the keys without reducing the entries of their nested maps to one per key, or keeping
        // the first of the entries with equal keys -> no error for the first map; comparing the nested maps by their
        // keys alone -> an error for the third map.
        double negativeNaN = Double.longBitsToDouble(0xfff8000000000000L);
        DataType keyType = DataTypes.ROW(DataTypes.FIELD(1, "c", DataTypes.CHAR(2)),
                DataTypes.FIELD(2, "m", DataTypes.MAP(DataTypes.DOUBLE(), DataTypes.INT())));
        // Hash maps would keep one of the two NaNs, so the nested maps are built over their entries.
        Map<InternalRow, Integer> collapsing = new LinkedHashMap<>();
        collapsing.put(GenericRow.of(string("k"), map(new Object[] {Double.NaN, negativeNaN}, new Object[] {1, 2})),
                10);
        collapsing.put(GenericRow.of(string("k "), map(new Object[] {Double.NaN}, new Object[] {2})), 20);
        assertCollidingKeysFailTheRow(keyType, collapsing,
                "'{k, {NaN -> 1, NaN -> 2}}' and '{k , {NaN -> 2}}' into the same key '{k , {NaN -> 2}}'");

        PaimonWriteSchema schema = PaimonWriteSchema.create(new RowType(Collections.singletonList(
                new DataField(0, "labels", DataTypes.MAP(keyType, DataTypes.INT())))),
                new String[] {"labels"}, false, true);
        Map<InternalRow, Integer> equalBeforePadding = new LinkedHashMap<>();
        equalBeforePadding.put(GenericRow.of(string("k "),
                map(new Object[] {Double.NaN, negativeNaN}, new Object[] {1, 2})), 10);
        equalBeforePadding.put(GenericRow.of(string("k "), map(new Object[] {Double.NaN}, new Object[] {2})), 20);
        checkArrowTableRow(schema, GenericRow.of(new GenericMap(equalBeforePadding)), row -> {
            InternalMap kept = row.getMap(0);
            Assertions.assertEquals(2, kept.size());
            Assertions.assertEquals(20, kept.valueArray().getInt(1));
        });
        Map<InternalRow, Integer> otherLastValues = new LinkedHashMap<>();
        otherLastValues.put(GenericRow.of(string("k"),
                map(new Object[] {Double.NaN, negativeNaN}, new Object[] {1, 2})), 10);
        otherLastValues.put(GenericRow.of(string("k "), map(new Object[] {Double.NaN}, new Object[] {1})), 20);
        checkArrowTableRow(schema, GenericRow.of(new GenericMap(otherLastValues)), row -> {
            InternalMap padded = row.getMap(0);
            Assertions.assertEquals(2, padded.size());
            Assertions.assertEquals("k ", padded.keyArray().getRow(0, 2).getString(0).toString());
            Assertions.assertEquals(2, padded.keyArray().getRow(0, 2).getMap(1).size());
            Assertions.assertEquals("k ", padded.keyArray().getRow(1, 2).getString(0).toString());
            Assertions.assertEquals(20, padded.valueArray().getInt(1));
        });
    }

    private static void assertCollidingKeysFailTheRow(DataType keyType, Map<?, Integer> keys, String collision)
            throws Exception {
        PaimonWriteSchema schema = PaimonWriteSchema.create(new RowType(Collections.singletonList(
                new DataField(0, "labels", DataTypes.MAP(keyType, DataTypes.INT())))),
                new String[] {"labels"}, false, true);
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> checkArrowTableRow(schema, GenericRow.of(new GenericMap(keys)), row -> { }));
        Assertions.assertTrue(e.getMessage().contains("map in column 'labels'"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains(collision), e.getMessage());
    }

    /** Runs {@code check} on the table row of {@code source} read from an Arrow batch, as the writer gets it. */
    private static void checkArrowTableRow(PaimonWriteSchema schema, GenericRow source, Consumer<InternalRow> check)
            throws Exception {
        RowType inputType = schema.inputType();
        try (RootAllocator allocator = new RootAllocator()) {
            PaimonArrowBatchAdapter adapter = new PaimonArrowBatchAdapter(inputType, ZoneId.of("UTC"), allocator);
            try (ArrowStreamReader reader = new ArrowStreamReader(
                    new ByteArrayInputStream(adapter.serializedArrowSchema()), allocator)) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                root.allocateNew();
                for (int i = 0; i < inputType.getFieldCount(); i++) {
                    DataType type = inputType.getTypeAt(i);
                    type.accept(ArrowFieldWriterFactoryVisitor.INSTANCE).create(root.getVector(i), type.isNullable())
                            .write(0, source, i);
                    root.getVector(i).setValueCount(1);
                }
                root.setRowCount(1);
                check.accept(schema.tableRow(adapter.rows(root).row(0)));
            }
        }
    }

    @Test
    public void testOrcTablePadsTheCharValuesOfEveryRow() {
        // ORC pads every CHAR value it writes and strips the trailing spaces from one it reads, so Doris reads back
        // 'k' for the 'k  ' that Spark and Flink write. Paimon puts a row in the bucket of its key as the writer
        // holds it, and merges only the data files whose key ranges, also kept as the writer held the keys,
        // overlap: an UPDATE or DELETE that wrote that key as 'k' would land in another bucket, or below the range
        // of the file holding 'k  ', and miss the row. So every row of an ORC table is padded, including UPDATE and
        // DELETE rows, and so are the keys of its maps, which fail the row when padding makes them equal.
        // MUTATION: padding only the partition columns, or only the inserted rows, of an ORC table -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "p", new CharType(false, 3)),
                new DataField(1, "code", new CharType(false, 3)),
                new DataField(2, "labels", DataTypes.MAP(DataTypes.CHAR(2), DataTypes.INT()))));
        PaimonWriteSchema insert = PaimonWriteSchema.create(tableType, new String[] {"p", "code", "labels"},
                false, true, null, Arrays.asList("p", "code"), Collections.singletonList("p"), OrcFiles.ALL, false);

        InternalRow row = tableRow(insert, string("x"), string("k"),
                map(new Object[] {string("k")}, new Object[] {1}));
        Assertions.assertEquals("x  ", row.getString(0).toString());
        Assertions.assertEquals("k  ", row.getString(1).toString());
        Assertions.assertEquals("k ", row.getMap(2).keyArray().getString(0).toString());
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(insert, string("x"), string("k"),
                        map(new Object[] {string("k"), string("k ")}, new Object[] {1, 2})));
        Assertions.assertTrue(e.getMessage().contains("into the same key"), e.getMessage());

        PaimonWriteSchema changelog = PaimonWriteSchema.create(tableType,
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "p", "code"}, true, true, null,
                Arrays.asList("p", "code"), Collections.singletonList("p"), OrcFiles.ALL, false);
        for (byte operation : new byte[] {PaimonWriteSchema.UPDATE_OPERATION, PaimonWriteSchema.DELETE_OPERATION}) {
            InternalRow changed = tableRow(changelog, operation, string("x"), string("k"));
            Assertions.assertEquals("x  ", changed.getString(0).toString());
            Assertions.assertEquals("k  ", changed.getString(1).toString());
        }
    }

    @Test
    public void testOrcTablePadsTheRowsOfEveryRowKindFieldValue() {
        // A '-D', '-U' or '+U' row of a rowkind.field table carries a key to match, which Doris reads back from an
        // ORC table without its trailing spaces, so on such a table those rows are padded as the '+I' rows are,
        // and a value Paimon cannot decode is padded and left for Paimon to reject. The rowkind.field value itself
        // stays as it is. MUTATION: padding by the decoded row kind on an ORC table, or padding the rowkind.field
        // -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "code", new CharType(false, 3)),
                new DataField(1, "kind", new CharType(3)),
                new DataField(2, "label", new CharType(3))));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType, new String[] {"code", "kind", "label"},
                false, true, "kind", Collections.singletonList("code"), Collections.emptyList(), OrcFiles.ALL, false);

        for (String kind : Arrays.asList("+I", "-D", "-U", "+U", "+X")) {
            InternalRow row = tableRow(schema, string("k"), string(kind), string("a"));
            Assertions.assertEquals("k  ", row.getString(0).toString(), kind);
            Assertions.assertEquals(kind, row.getString(1).toString(), kind);
            Assertions.assertEquals("a  ", row.getString(2).toString(), kind);
        }
    }

    @Test
    public void testMergeIntoAnOrcTableFailsOnlyForInsertedKeysEndingWithASpace() {
        // Doris reads the keys of an ORC table back without their trailing spaces, and MERGE matches its source
        // rows to them and checks the keys it inserts for duplicates by the key as Doris holds it. A short key
        // such as 'k' is then a key no stored row has, as the stored 'k  ' would have matched it, and it is padded
        // as Spark and Flink pad it. A key that ends with a space, such as 'k ', matches no stored key, yet padding
        // makes it the stored 'k  ' that MERGE did not match, and 'k' and 'k ' one key, so such a row fails. UPDATE
        // and DELETE rows carry a key read from the table and are padded, and one read from a level that
        // file.format.per.level writes in another format keeps the padding Spark wrote. MUTATION: no check, the
        // check of a table that writes no ORC files, or checking UPDATE / DELETE rows -> red.
        PaimonWriteSchema schema = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "code", "label"}, true, true, null,
                Collections.singletonList("code"), Collections.emptyList(), OrcFiles.ALL, false);

        Assertions.assertEquals("k  ", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("k"),
                string("x")).getString(0).toString());
        Assertions.assertEquals("中中 ", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("中中"),
                null).getString(0).toString());
        Assertions.assertEquals("abc", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("abc"),
                null).getString(0).toString());
        for (String key : Arrays.asList("k ", "ab ", "k  ", " ")) {
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string(key), string("x")));
            Assertions.assertTrue(e.getMessage().contains("CHAR(3) primary key column 'code'"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("rtrim(<key>)"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("enable_paimon_write_char_padding"), e.getMessage());
        }
        for (byte operation : new byte[] {PaimonWriteSchema.UPDATE_OPERATION, PaimonWriteSchema.DELETE_OPERATION}) {
            Assertions.assertEquals("k  ", tableRow(schema, operation, string("k"), string("x"))
                    .getString(0).toString());
            Assertions.assertEquals("k  ", tableRow(schema, operation, string("k  "), string("x"))
                    .getString(0).toString());
        }
    }

    @Test
    public void testMergeIntoAnOrcTableChecksItsPartitionKeysAsTheyAreStored() {
        // Paimon keeps the value of a partition column in the partition, so Doris reads it back as it is stored, with
        // its padding, from an ORC table too. MERGE then did not match 'x' to the stored 'x  ', and padding it would
        // let a NOT MATCHED row replace the stored row of key ('x  ', 'k  '), so a partition key shorter than its
        // column fails the row as on a table that writes no ORC files, while the other key keeps the check of an ORC
        // table. MUTATION: checking the partition key as the keys of an ORC table -> red.
        RowType tableType = new RowType(Arrays.asList(
                new DataField(0, "p", new CharType(false, 3)),
                new DataField(1, "code", new CharType(false, 3)),
                new DataField(2, "label", new CharType(3))));
        PaimonWriteSchema schema = PaimonWriteSchema.create(tableType,
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "p", "code", "label"}, true, true, null,
                Arrays.asList("p", "code"), Collections.singletonList("p"), OrcFiles.ALL, false);

        IllegalArgumentException shortPartition = Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("x"), string("k"), string("a")));
        Assertions.assertTrue(shortPartition.getMessage().contains("CHAR(3) primary key column 'p'"),
                shortPartition.getMessage());
        Assertions.assertTrue(shortPartition.getMessage().contains("rpad(<key>, 3, ' ')"), shortPartition.getMessage());
        InternalRow row = tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("x  "), string("k"),
                string("a"));
        Assertions.assertEquals("x  ", row.getString(0).toString());
        Assertions.assertEquals("k  ", row.getString(1).toString());
        Assertions.assertEquals("a  ", row.getString(2).toString());
        IllegalArgumentException trailingSpace = Assertions.assertThrows(IllegalArgumentException.class,
                () -> tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("x  "), string("k "),
                        string("a")));
        Assertions.assertTrue(trailingSpace.getMessage().contains("CHAR(3) primary key column 'code'"),
                trailingSpace.getMessage());
        Assertions.assertTrue(trailingSpace.getMessage().contains("rtrim(<key>)"), trailingSpace.getMessage());
    }

    @Test
    public void testMergeIntoATableWithOrcFilesAtSomeLevelsFailsForShortKeysAndKeysEndingWithASpace() {
        // A table that writes ORC files at some levels only, such as file.format = 'orc' with
        // file.format.per.level = '0:avro', gives Doris a stored 'k  ' back as 'k  ' from its other files and as 'k'
        // from its ORC files. A key that MERGE inserts is safe only when padding does not change it and no stored key
        // reads back as it does without its trailing spaces: as long as the column, and not ending with a space.
        // UPDATE and DELETE rows are padded as on an ORC table. MUTATION: the check of a table that writes only ORC
        // files, or of one that writes none -> red.
        PaimonWriteSchema schema = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "code", "label"}, true, true, null,
                Collections.singletonList("code"), Collections.emptyList(), OrcFiles.SOME, false);

        for (String key : Arrays.asList("k", "k ", "ab ", " ", "中中")) {
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string(key), string("x")));
            Assertions.assertTrue(e.getMessage().contains("CHAR(3) primary key column 'code'"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("at some levels only"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("enable_paimon_write_char_padding"), e.getMessage());
        }
        Assertions.assertEquals("abc", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("abc"),
                string("x")).getString(0).toString());
        Assertions.assertEquals("abcd", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("abcd"),
                null).getString(0).toString());
        for (byte operation : new byte[] {PaimonWriteSchema.UPDATE_OPERATION, PaimonWriteSchema.DELETE_OPERATION}) {
            Assertions.assertEquals("k  ", tableRow(schema, operation, string("k"), string("x"))
                    .getString(0).toString());
        }
    }

    @Test
    public void testOrcFilesAreReadFromTheTableFormatOptions() {
        // Paimon writes the files of a level, 0 to num-levels - 1, in the format that file.format.per.level names for
        // the level, or else in file.format. MUTATION: ignoring file.format.per.level, or the levels that it does not
        // name, or the number of levels -> red.
        Assertions.assertEquals(OrcFiles.ALL,
                PaimonWriteSchema.orcFiles(Collections.singletonMap("file.format", "orc")));
        Assertions.assertEquals(OrcFiles.ALL,
                PaimonWriteSchema.orcFiles(Collections.singletonMap("file.format", "ORC")));
        Assertions.assertEquals(OrcFiles.NONE, PaimonWriteSchema.orcFiles(Collections.emptyMap()));
        Assertions.assertEquals(OrcFiles.NONE,
                PaimonWriteSchema.orcFiles(Collections.singletonMap("file.format", "avro")));
        Assertions.assertEquals(OrcFiles.NONE,
                PaimonWriteSchema.orcFiles(Collections.singletonMap("file.format.per.level", "0:avro")));
        Assertions.assertEquals(OrcFiles.SOME, PaimonWriteSchema.orcFiles(formatOptions("parquet", "0:avro,5:orc")));
        Assertions.assertEquals(OrcFiles.SOME, PaimonWriteSchema.orcFiles(formatOptions("orc", "0:avro")));
        Assertions.assertEquals(OrcFiles.ALL,
                PaimonWriteSchema.orcFiles(formatOptions("parquet", "0:orc,1:orc,2:orc,3:orc,4:orc,5:orc")));
        Assertions.assertEquals(OrcFiles.NONE, PaimonWriteSchema.orcFiles(formatOptions("parquet", "6:orc")));
        Map<String, String> threeLevels = formatOptions("parquet", "0:orc,1:orc,2:orc");
        threeLevels.put("num-levels", "3");
        Assertions.assertEquals(OrcFiles.ALL, PaimonWriteSchema.orcFiles(threeLevels));
    }

    @Test
    public void testOrcFilesWithSparseLevelOverrides() {
        // Write-only tables do not allocate a compaction tree but still inspect historical formats.
        Map<String, String> sparse = formatOptions("parquet", "0:avro,2147483646:orc");
        sparse.put("num-levels", Integer.toString(Integer.MAX_VALUE));
        Assertions.assertEquals(OrcFiles.SOME, PaimonWriteSchema.orcFiles(sparse));
        sparse.put("file.format.per.level", "-1:orc,2147483647:orc");
        Assertions.assertEquals(OrcFiles.NONE, PaimonWriteSchema.orcFiles(sparse));
        sparse.put("file.format", "orc");
        Assertions.assertEquals(OrcFiles.ALL, PaimonWriteSchema.orcFiles(sparse));
    }

    @Test
    public void testBootstrapKeysOfAnOrcTableArePaddedAsTheWrittenKeys() {
        // The global index of a key-dynamic table is bootstrapped from rows of the primary keys that are no partition
        // keys, as the data files give them back, then the partition and the bucket. ORC gives back 'k' for the
        // stored 'k  ', so on a table that writes ORC files those keys are padded as the rows written are, while the
        // partition, the stored one, is kept: 'x' stays 'x'. Other files give the keys back as they are stored, and
        // with padding off the writer pads nothing. MUTATION: padding no key, or the partition -> red.
        TableSchema schema = new TableSchema(0L, Arrays.asList(
                new DataField(0, "c", new CharType(false, 3)),
                new DataField(1, "v", new IntType()),
                new DataField(2, "p", new CharType(false, 3))),
                2, Collections.singletonList("p"), Collections.singletonList("c"), Collections.emptyMap(), "");
        String[] columns = {"v", "p", "c"};
        InternalRow bootstrapRow = GenericRow.of(string("k"), string("x"), 7);

        InternalRow padded = PaimonWriteSchema.create(schema.logicalRowType(), columns, false, true, null,
                schema.primaryKeys(), schema.partitionKeys(), OrcFiles.SOME, false)
                .bootstrapKeyPadder(schema).apply(bootstrapRow);
        Assertions.assertEquals("k  ", padded.getString(0).toString());
        Assertions.assertEquals("x", padded.getString(1).toString());
        Assertions.assertEquals(7, padded.getInt(2));
        for (PaimonWriteSchema unpadded : Arrays.asList(
                PaimonWriteSchema.create(schema.logicalRowType(), columns, false, true, null, schema.primaryKeys(),
                        schema.partitionKeys(), OrcFiles.NONE, false),
                PaimonWriteSchema.create(schema.logicalRowType(), columns, false, false, null, schema.primaryKeys(),
                        schema.partitionKeys(), OrcFiles.ALL, false))) {
            Assertions.assertSame(bootstrapRow, unpadded.bootstrapKeyPadder(schema).apply(bootstrapRow));
        }
    }

    @Test
    public void testBootstrappedIndexOfAnOrcTableFindsTheKeyThatTheWriterPads(@TempDir Path warehouse)
            throws Exception {
        // A row of 'k' that a second writer writes into partition p2 of a cross-partition ORC table, padded to 'k  ',
        // has to find the 'k  ' stored in p1 in the index that this writer bootstraps from the files, so that the
        // stored row is deleted from p1, or the table keeps two rows of one key. MUTATION: bootstrapping the keys
        // as ORC gives them back -> red.
        FileStoreTable table;
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "cross_partition");
            catalog.createTable(id, Schema.newBuilder()
                    .column("c", DataTypes.CHAR(3).notNull())
                    .column("v", DataTypes.INT())
                    .column("p", DataTypes.STRING().notNull())
                    .partitionKeys("p")
                    .primaryKey("c")
                    .option("bucket", "-1")
                    .option("file.format", "orc")
                    .build(), false);
            table = (FileStoreTable) catalog.getTable(id);
        }
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(string("k  "), 1, string("p1")), 0);
            commit.commit(write.prepareCommit());
        }

        PaimonWriteSchema writeSchema = PaimonWriteSchema.create(table.rowType(), new String[] {"c", "v", "p"},
                false, true, null, table.primaryKeys(), table.partitionKeys(),
                PaimonWriteSchema.orcFiles(table.options()), false);
        List<String> written = new ArrayList<>();
        GlobalIndexAssigner assigner = new GlobalIndexAssigner(table, 1 << 20);
        assigner.open(1, 0, (row, bucket) -> written.add(String.format("%s [%s] %s %d",
                row.getRowKind().shortString(), row.getString(0), row.getString(2), bucket)));
        UnaryOperator<InternalRow> bootstrapKeyPadder = writeSchema.bootstrapKeyPadder(table.schema());
        new IndexBootstrap(table).bootstrap(1, 0, row -> assigner.bootstrapKey(bootstrapKeyPadder.apply(row)));
        assigner.finishBootstrap();
        assigner.processInput(writeSchema.tableRow(GenericRow.of(string("k"), 2, string("p2"))));
        Assertions.assertEquals(Arrays.asList("-D [k  ] p1 0", "+I [k  ] p2 0"), written);
    }

    @Test
    public void testMergeInsertOfAShortCharKeyFails() {
        // MERGE matches its source rows to the table and checks the keys it inserts for duplicates by the key as
        // Doris holds it, unpadded: 'k' and 'k ' are two keys there, and neither matches a stored 'k  '. Padding
        // a shorter key afterwards would make them one key, or let a NOT MATCHED row replace the stored row it
        // did not match, so such a row fails. Code points are counted, as padding counts them.
        // MUTATION: no check, or counting bytes -> red; checking UPDATE / DELETE rows too -> red below.
        PaimonWriteSchema schema = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "code", "label"}, true, true, null,
                Collections.singletonList("code"));

        for (String shortKey : Arrays.asList("k", "k ", "中中")) {
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string(shortKey), string("x")));
            Assertions.assertTrue(e.getMessage().contains("CHAR(3) primary key column 'code'"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("rpad(<key>, 3, ' ')"), e.getMessage());
            Assertions.assertTrue(e.getMessage().contains("enable_paimon_write_char_padding"), e.getMessage());
        }
    }

    @Test
    public void testMergeInsertPadsTheRestOfAFullLengthKeyRow() {
        // Padding does not change a key as long as the column, or a longer one Doris kept, so that row is written
        // with the key as MERGE saw it, and its CHAR value columns are padded as in any inserted row.
        PaimonWriteSchema schema = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "code", "label"}, true, true, null,
                Collections.singletonList("code"));

        InternalRow tableRow = tableRow(schema, PaimonWriteSchema.INSERT_OPERATION, string("abc"), string("x"));
        Assertions.assertEquals("abc", tableRow.getString(0).toString());
        Assertions.assertEquals("x  ", tableRow.getString(1).toString());
        Assertions.assertEquals("中中中", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION,
                string("中中中"), null).getString(0).toString());
        Assertions.assertEquals("abcd", tableRow(schema, PaimonWriteSchema.INSERT_OPERATION,
                string("abcd"), null).getString(0).toString());
    }

    @Test
    public void testShortCharKeysThatMergeDoesNotInsertAreWrittenAsBefore() {
        // UPDATE and DELETE rows carry the stored key and are never padded; with padding off nothing is padded;
        // and an INSERT statement is no changelog write, so its keys are padded and nothing fails.
        PaimonWriteSchema merge = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "code", "label"}, true, true, null,
                Collections.singletonList("code"));
        Assertions.assertEquals("k", tableRow(merge, PaimonWriteSchema.UPDATE_OPERATION, string("k"), string("x"))
                .getString(0).toString());
        Assertions.assertEquals("k", tableRow(merge, PaimonWriteSchema.DELETE_OPERATION, string("k"), string("x"))
                .getString(0).toString());

        PaimonWriteSchema unpadded = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {PaimonWriteSchema.ROW_KIND_COLUMN, "code", "label"}, true, false, null,
                Collections.singletonList("code"));
        Assertions.assertEquals("k", tableRow(unpadded, PaimonWriteSchema.INSERT_OPERATION, string("k"),
                string("x")).getString(0).toString());

        PaimonWriteSchema insert = PaimonWriteSchema.create(charKeyTableType(),
                new String[] {"code", "label"}, false, true, null, Collections.singletonList("code"));
        Assertions.assertEquals("k  ", tableRow(insert, string("k"), string("x")).getString(0).toString());
    }

    @Test
    public void testCharPaddingIsReadFromTheTableOptionsTheFeSets() {
        // FE puts doris.write.char-padding on the table it serializes for the writer (PaimonWriteBinding). An FE
        // that predates the option leaves it out and does not pad its static partition values, so neither do we.
        Assertions.assertTrue(PaimonWriteSchema.charPadding(
                Collections.singletonMap("doris.write.char-padding", "true")));
        Assertions.assertFalse(PaimonWriteSchema.charPadding(
                Collections.singletonMap("doris.write.char-padding", "false")));
        Assertions.assertFalse(PaimonWriteSchema.charPadding(Collections.emptyMap()));
    }

    @Test
    public void testDuplicateColumnRejectedDuringInitialization() {
        IllegalArgumentException exception = Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> PaimonWriteSchema.create(tableType(), new String[] {"id", "id"}));

        Assertions.assertTrue(exception.getMessage().contains("Duplicate"));
    }

    private static RowType tableType() {
        return new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "name", new VarCharType()),
                new DataField(2, "score", new DoubleType()),
                new DataField(3, "region", new VarCharType())));
    }

    private static RowType charKeyTableType() {
        return new RowType(Arrays.asList(
                new DataField(0, "code", new CharType(false, 3)),
                new DataField(1, "label", new CharType(3))));
    }

    private static RowType charTableType() {
        return new RowType(Arrays.asList(
                new DataField(0, "id", new IntType()),
                new DataField(1, "code", new CharType(3)),
                new DataField(2, "note", new VarCharType(3))));
    }

    private static BinaryString string(String value) {
        return BinaryString.fromString(value);
    }

    private static Map<String, String> formatOptions(String format, String formatPerLevel) {
        Map<String, String> options = new HashMap<>();
        options.put("file.format", format);
        options.put("file.format.per.level", formatPerLevel);
        return options;
    }

    /** A map over key and value arrays, which unlike GenericMap can hold one key twice. */
    private static InternalMap map(Object[] keys, Object[] values) {
        InternalArray keyArray = new GenericArray(keys);
        InternalArray valueArray = new GenericArray(values);
        return new InternalMap() {
            @Override
            public int size() {
                return keys.length;
            }

            @Override
            public InternalArray keyArray() {
                return keyArray;
            }

            @Override
            public InternalArray valueArray() {
                return valueArray;
            }
        };
    }

    private static InternalRow changelogRow(PaimonWriteSchema schema, byte operation) {
        return tableRow(schema,
                operation,
                11,
                BinaryString.fromString("value"),
                1.0D,
                BinaryString.fromString("east"));
    }

    private static InternalRow tableRow(PaimonWriteSchema schema, Object... values) {
        InternalRow row = schema.tableRow(GenericRow.of(values));
        schema.checkTimestamps(row);
        return row;
    }
}
