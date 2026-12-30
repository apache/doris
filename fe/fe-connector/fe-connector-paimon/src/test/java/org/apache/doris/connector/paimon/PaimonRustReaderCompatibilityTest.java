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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import com.google.common.collect.ImmutableMap;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryMap;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.HllSketchUtil;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.RoaringBitmap32;
import org.apache.paimon.utils.RoaringBitmap64;
import org.apache.paimon.utils.ThetaSketch;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.function.Function;
import java.util.stream.IntStream;

/** Real persisted files verify the Java result contract and the split metadata used by the gate. */
public class PaimonRustReaderCompatibilityTest {
    @TempDir
    java.nio.file.Path temporaryFolder;

    @Test
    public void testPersistedIntegerNarrowing() throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Collections.emptyMap());
        commit(table, GenericRow.of(1, 383), GenericRow.of(2, -129), GenericRow.of(3, null));
        assertRead(table, true, row -> row.isNullAt(1) ? null : row.getInt(1), Arrays.asList(383, -129, null));
        table.schemaManager().commitChanges(Collections.singletonList(
                SchemaChange.updateColumnType("v", DataTypes.TINYINT(), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, true, row -> row.isNullAt(1) ? null : row.getByte(1),
                Arrays.asList((byte) 127, (byte) 127, null));
    }

    @Test
    public void testPersistedStringToTemporal() throws Exception {
        for (boolean date : new boolean[] {true, false}) {
            for (boolean nested : new boolean[] {false, true}) {
                DataType sourceType = nested ? DataTypes.ROW(DataTypes.FIELD(2, "value", DataTypes.STRING()))
                        : DataTypes.STRING();
                DataType target = date ? DataTypes.DATE() : DataTypes.TIMESTAMP(3);
                FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                        .column("v", sourceType), ImmutableMap.of("bucket", "-1"));
                Object value = BinaryString.fromString("42");
                commit(table, GenericRow.of(1, nested ? GenericRow.of(value) : value),
                        GenericRow.of(2, nested ? GenericRow.of((Object) null) : null));
                assertRead(table, true, row -> row.getInt(0), Arrays.asList(1, 2));
                table.schemaManager().commitChanges(Collections.singletonList(SchemaChange.updateColumnType(
                        nested ? new String[] {"v", "value"} : new String[] {"v"}, target, true)));
                table = FileStoreTableFactory.create(table.fileIO(), table.location());
                // Numeric text represents epoch days or milliseconds in Paimon.
                assertRead(table, false, row -> {
                    InternalRow valueRow = nested ? row.getRow(1, 1) : row;
                    int pos = nested ? 0 : 1;
                    if (valueRow.isNullAt(pos)) {
                        return null;
                    }
                    return date ? java.time.LocalDate.ofEpochDay(valueRow.getInt(pos)).toString()
                            : valueRow.getTimestamp(pos, 3).toString();
                }, Arrays.asList(date ? "1970-02-12" : "1970-01-01T00:00:00.042", null));
            }
        }
    }

    @Test
    public void testPersistedIntegerToTimestamp() throws Exception {
        for (boolean bigint : new boolean[] {false, true}) {
            for (int precision : new int[] {0, 3, 6}) {
                for (boolean nested : new boolean[] {false, true}) {
                    DataType sourceType = bigint ? DataTypes.BIGINT() : DataTypes.INT();
                    FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                            .column("v", nested ? DataTypes.ROW(DataTypes.FIELD(2, "value", sourceType)) : sourceType),
                            ImmutableMap.of("bucket", "-1"));
                    Object value = bigint ? (Object) 1700000000L : 1700000000;
                    commit(table, GenericRow.of(1, nested ? GenericRow.of(value) : value),
                            GenericRow.of(2, nested ? GenericRow.of((Object) null) : null));
                    assertRead(table, true, row -> row.getInt(0), Arrays.asList(1, 2));
                    table.schemaManager().commitChanges(Collections.singletonList(SchemaChange.updateColumnType(
                            nested ? new String[] {"v", "value"} : new String[] {"v"},
                            DataTypes.TIMESTAMP(precision), true)));
                    table = FileStoreTableFactory.create(table.fileIO(), table.location());
                    // Paimon numeric timestamps use seconds independently of the target precision.
                    assertRead(table, !bigint, row -> {
                        InternalRow valueRow = nested ? row.getRow(1, 1) : row;
                        int pos = nested ? 0 : 1;
                        return valueRow.isNullAt(pos) ? null : valueRow.getTimestamp(pos, precision).toString();
                    }, Arrays.asList("2023-11-14T22:13:20", null));
                }
            }
        }
    }

    @Test
    public void testBigintTimestampWrapsCalendarDays() throws Exception {
        // 2^32 days wrap to day zero in Java and overflow a signed Arrow microsecond count.
        assertPersistedEvolution(DataTypes.BIGINT(), DataTypes.TIMESTAMP(6), 371085174374400L, false,
                row -> row.getTimestamp(1, 6).toLocalDateTime().toString(), "1970-01-01T00:00");
    }

    @Test
    public void testPersistedTimestampToDateBeforeEpoch() throws Exception {
        // Paimon 2.1 uses the preceding calendar date for timestamps before the epoch.
        assertPersistedEvolution(DataTypes.TIMESTAMP(3), DataTypes.DATE(), Timestamp.fromEpochMillis(-1),
                true, row -> row.getInt(1), -1);
    }

    @Test
    public void testPersistedTimestampZoneChanges() throws Exception {
        TimeZone previous = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            // The JVM default can differ from the BE process zone at a date boundary.
            assertPersistedEvolution(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), DataTypes.DATE(),
                    Timestamp.fromEpochMillis(20 * 60 * 60 * 1000L), false, row -> row.getInt(1), 1);
            assertPersistedEvolution(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                    Timestamp.fromEpochMillis(0), false, row -> row.getTimestamp(1, 3).getMillisecond(),
                    -8L * 60 * 60 * 1000);
            assertPersistedEvolution(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), DataTypes.TIMESTAMP(3),
                    Timestamp.fromEpochMillis(0), false, row -> row.getTimestamp(1, 3).getMillisecond(),
                    8L * 60 * 60 * 1000);
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "lookup"})
    public void lookupCompactionDoesNotSumTheBaseTwice(String producer) throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("write-only", "false", "merge-engine", "aggregation",
                "fields.v.aggregate-function", "sum", "force-lookup", "true", "changelog-producer", producer,
                "num-levels", "5"));
        for (boolean base : List.of(true, false)) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (IOManager io = IOManager.create(temporaryFolder.resolve("spill").toString());
                    BatchTableWrite write = builder.newWrite().withIOManager(io);
                    BatchTableCommit commit = builder.newCommit()) {
                if (base) {
                    for (int i = 1; i <= 2000; i++) {
                        write.write(GenericRow.of(i, 10));
                    }
                    write.compact(BinaryRow.EMPTY_ROW, 0, true);
                } else {
                    write.write(GenericRow.of(1, 3));
                }
                commit.commit(write.prepareCommit());
            }
        }
        ReadBuilder builder = table.newReadBuilder();
        DataSplit split = (DataSplit) builder.newScan().plan().splits().get(0);
        // Lookup compaction has already folded the old 10 into 13 in the newer file.
        Assertions.assertEquals(2, split.dataFiles().size());
        Assertions.assertTrue(split.dataFiles().stream().allMatch(file -> file.level() > 0));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(split)) {
            reader.forEachRemaining(row -> {
                if (row.getInt(0) == 1) {
                    values.add(row.getInt(1));
                }
            });
        }
        Assertions.assertEquals(List.of(13), values);
        Assertions.assertEquals("lookup".equals(producer), new PaimonRustReaderCapabilities(table).canRead(split));
    }

    @ParameterizedTest
    @ValueSource(strings = {"orc", "parquet"})
    public void wideTimestampRangeDependsOnPhysicalEncoding(String format) throws Exception {
        Timestamp value = Timestamp.fromLocalDateTime(LocalDateTime.parse("2500-01-01T00:00"));
        boolean rust = "parquet".equals(format);
        FileStoreTable history = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.TIMESTAMP(3)), Map.of("bucket", "-1", "file.format", format));
        commit(history, GenericRow.of(1, value));
        history.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.STRING(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(history.fileIO(), history.location());
        assertRead(evolved, rust, row -> row.getString(1).toString(), List.of("2500-01-01 00:00:00.000"));
        DataSplit old = (DataSplit) evolved.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertTrue(new PaimonRustReaderCapabilities(evolved, Set.of(0)).canRead(old));

        FileStoreTable keyed = table(DataTypes.TIMESTAMP(3), Map.of("file.format", format, "sequence.field", "v"));
        for (int i = 0; i < 5; i++) {
            commit(keyed, GenericRow.of(1, value));
        }
        assertRead(keyed, rust, row -> row.getTimestamp(1, 3), List.of(value));
        // A hidden sequence field must still be decoded to choose the winning row.
        DataSplit merge = (DataSplit) keyed.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertEquals(5, merge.dataFiles().size());
        Assertions.assertEquals(rust, new PaimonRustReaderCapabilities(keyed, Set.of(0)).canRead(merge));
    }

    @Test
    public void testPersistedTimeToTimestamp() throws Exception {
        assertPersistedEvolution(DataTypes.TIME(3), DataTypes.TIMESTAMP(3), 1234, false,
                row -> row.getTimestamp(1, 3).toString(), "1970-01-01T00:00:01.234");
    }

    @Test
    public void testPersistedFormattedStrings() throws Exception {
        assertPersistedEvolution(DataTypes.BOOLEAN(), DataTypes.STRING(), true, true,
                row -> row.getString(1).toString(), "true");
        assertPersistedEvolution(DataTypes.FLOAT(), DataTypes.STRING(), 0.0001f, true,
                row -> row.getString(1).toString(), "1.0E-4");
        assertPersistedEvolution(DataTypes.DOUBLE(), DataTypes.STRING(), 1.0e20, true,
                row -> row.getString(1).toString(), "1.0E20");
        assertPersistedEvolution(DataTypes.TIMESTAMP(3), DataTypes.STRING(), Timestamp.fromEpochMillis(1230),
                true, row -> row.getString(1).toString(), "1970-01-01 00:00:01.230");
        assertPersistedEvolution(DataTypes.TIME(3), DataTypes.STRING(), 1230, true,
                row -> row.getString(1).toString(), "00:00:01.23");
    }

    @Test
    public void testPersistedStringBounds() throws Exception {
        assertPersistedEvolution(DataTypes.INT(), DataTypes.CHAR(3), 7,
                true, row -> row.getString(1).toString(), "7  ");
        assertPersistedEvolution(DataTypes.INT(), DataTypes.VARCHAR(3), 12345,
                true, row -> row.getString(1).toString(), "123");
        assertPersistedEvolution(DataTypes.VARCHAR(10), DataTypes.VARCHAR(3), BinaryString.fromString("abcdef"),
                true, row -> row.getString(1).toString(), "abc");
        assertPersistedEvolution(DataTypes.CHAR(3), DataTypes.CHAR(10), BinaryString.fromString("x"),
                true, row -> row.getString(1).toString(), "x         ");
        assertPersistedEvolution(DataTypes.VARCHAR(3), DataTypes.CHAR(3), BinaryString.fromString("x"),
                true, row -> row.getString(1).toString(), "x  ");
        assertPersistedEvolution(DataTypes.VARCHAR(3), DataTypes.VARCHAR(10), BinaryString.fromString("abc"),
                true, row -> row.getString(1).toString(), "abc");
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "json"})
    public void textPrimaryKeyMergeUsesJava(String format) throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("file.format", format, "file.compression", "none"));
        for (int i = 1; i <= 5; i++) {
            commit(table, GenericRow.of(1, i));
        }
        assertRead(table, false, row -> row.getInt(1), List.of(5));
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "json"})
    public void localTimestampInTextKeepsWriterZone(String format) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)),
                Map.of("bucket", "-1", "file.format", format, "file.compression", "none"));
        commit(table, GenericRow.of(1, Timestamp.fromEpochMillis(0)));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.BIGINT(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getLong(1), List.of(0L));
    }

    @Test
    public void jsonMapKeysAreTypedBeforeFormatting() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.MAP(DataTypes.BOOLEAN(), DataTypes.STRING())),
                Map.of("bucket", "-1", "file.format", "json", "file.compression", "none"));
        commit(table, GenericRow.of(1, new GenericMap(Map.of(true, BinaryString.fromString("yes")))));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.STRING(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getString(1).toString(), List.of("{true -> yes}"));
    }

    @ParameterizedTest
    @CsvSource({"csv,sep,|", "csv,field-delimiter,|", "csv,csv.field-delimiter,|", "json,delimiter,§"})
    public void textEvolutionKeepsJavaParsing(String format, String option, String delimiter) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("tag", DataTypes.STRING()).column("v", DataTypes.INT()),
                Map.of("bucket", "-1", "file.format", format, "file.compression", "none", option, delimiter));
        commit(table, GenericRow.of(BinaryString.fromString("x"), 7));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.STRING(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getString(0) + ":" + row.getString(1), List.of("x:7"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "gzip"})
    public void csvNarrowingPreservesNonBreakingSpace(String compression) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("v", DataTypes.VARCHAR(10)),
                Map.of("bucket", "-1", "file.format", "csv", "file.compression", compression,
                        "file.suffix.include.compression", "true"));
        commit(table, GenericRow.of(BinaryString.fromString("\u00a0")));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getString(0).toString(), List.of("\u00a0"));
    }

    @ParameterizedTest
    @CsvSource({"csv,false", "json,false", "orc,true", "parquet,true"})
    public void testMixedFormatEvolution(String format, boolean rust) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("v", DataTypes.VARCHAR(10)),
                Map.of("bucket", "-1", "file.format", "parquet", "write-only", "true"));
        commit(table, GenericRow.of(BinaryString.fromString("abcdef")));
        table.schemaManager().commitChanges(List.of(
                SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true),
                SchemaChange.setOption("file.format", format),
                SchemaChange.setOption("file.compression", "none")));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(evolved, GenericRow.of(BinaryString.fromString("\u00a0")));
        // The historical file needs a cast, but the same reader must also decode the current file.
        List<Split> splits = evolved.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        DataSplit split = (DataSplit) splits.get(0);
        Assertions.assertEquals(2, split.dataFiles().size());
        Assertions.assertTrue(split.dataFiles().stream().anyMatch(file -> file.schemaId() == evolved.schema().id()));
        assertRead(evolved, rust, row -> row.getString(0).toString(), List.of("abc", "\u00a0"));
    }

    @ParameterizedTest
    @CsvSource({"scan.ignore-lost-files,true", "scan.ignore-corrupt-files,true",
            "scan.ignore-lost-files,false", "scan.ignore-corrupt-files,false"})
    public void testIgnoredFilesDuringEvolution(String option, boolean ignore) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("v", DataTypes.VARCHAR(10)),
                Map.of("bucket", "-1", "write-only", "true", option, Boolean.toString(ignore)));
        commit(table, GenericRow.of(BinaryString.fromString("abcdef")));
        DataSplit old = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Path path = new Path(old.bucketPath(), old.dataFiles().get(0).fileName());
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(evolved, GenericRow.of(BinaryString.fromString("new")));
        if (ignore) {
            if ("scan.ignore-lost-files".equals(option)) {
                Assertions.assertTrue(table.fileIO().delete(path, false));
            } else {
                table.fileIO().overwriteFileUtf8(path, "incomplete");
            }
        }
        assertRead(evolved, !ignore, row -> row.getString(0).toString(),
                ignore ? List.of("new") : List.of("abc", "new"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0.05", "0.05d", "0x1.0p-1"})
    public void testRowSidecarEvolution(String ratio) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("v", DataTypes.VARCHAR(10)),
                Map.of("bucket", "-1", "row-tracking.enabled", "true", "data-evolution.enabled", "true",
                        "data-evolution.row-sidecar.enabled", "true",
                        "data-evolution.row-sidecar.max-selection-ratio", ratio));
        commit(table, GenericRow.of(BinaryString.fromString("abcdef")));
        DataSplit original = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertTrue(original.dataFiles().get(0).extraFiles().stream().anyMatch(f -> f.endsWith(".row")));
        // The extra decoder only restricts newly admitted reads.
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead(original));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getString(0).toString(), List.of("abc"));
    }

    @Test
    public void rowDecoderReadsDroppedTimestampBeforeProjection() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.INT()).column("ts", DataTypes.TIMESTAMP(9)),
                Map.of("file.format", "row", "bucket", "-1"));
        commit(table, GenericRow.of(1, 7, Timestamp.fromLocalDateTime(LocalDateTime.parse("2500-01-01T00:00"))));
        table.schemaManager().commitChanges(List.of(SchemaChange.dropColumn("ts")));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.STRING(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getString(1).toString(), List.of("7"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"avro", "row", "orc"})
    public void nullMapKeySurvivesMergeAndStringCast(String format) throws Exception {
        FileStoreTable table = table(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()), Map.of("file.format", format));
        GenericMap map = new GenericMap(Collections.singletonMap(null, 10));
        for (int i = 0; i < 5; i++) {
            commit(table, GenericRow.of(1, map));
        }
        assertRead(table, false, row -> row.getMap(1).keyArray().isNullAt(0), List.of(true));
        DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertEquals(!"row".equals(format),
                new PaimonRustReaderCapabilities(table, Set.of(0)).canRead(split));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.STRING(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getString(1).toString(), List.of("{null -> 10}"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"avro", "row", "orc", "parquet"})
    public void mapToStringPreservesJavaFileOrder(String format) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT())),
                Map.of("bucket", "-1", "file.format", format));
        Map<Integer, Integer> entries = new LinkedHashMap<>();
        entries.put(2, 20);
        entries.put(1, 10);
        commit(table, GenericRow.of(1, new GenericMap(entries)));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.STRING(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        boolean unordered = "avro".equals(format) || "row".equals(format);
        assertRead(evolved, !unordered, row -> row.getString(1).toString(),
                List.of(unordered ? "{1 -> 10, 2 -> 20}" : "{2 -> 20, 1 -> 10}"));
    }

    @Test
    public void testConstructedStringBounds() throws Exception {
        for (DataType target : List.of(DataTypes.CHAR(3), DataTypes.VARCHAR(3), DataTypes.STRING())) {
            assertFormattedCast(DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT())), target,
                    GenericRow.of(1234), "{1234}");
            assertFormattedCast(DataTypes.ARRAY(DataTypes.INT()), target,
                    new GenericArray(new int[] {1234}), "[1234]");
            assertFormattedCast(DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT()), target,
                    new GenericMap(Map.of(1, 1234)), "{1 -> 1234}");
        }
    }

    private void assertFormattedCast(DataType source, DataType target, Object value, String expected) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("v", source).column("ts", DataTypes.TIMESTAMP(3)),
                Map.of("bucket", "-1", "file.format", "orc"));
        commit(table, GenericRow.of(value, Timestamp.fromEpochMillis(0)));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", target, true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        // Adding the ORC timestamp forces Java. Omitting it must never shorten the formatted value.
        assertRead(evolved, false, row -> row.getString(0).toString(), List.of(expected));
        DataSplit split = (DataSplit) evolved.newReadBuilder().newScan().plan().splits().get(0);
        int id = evolved.rowType().getFields().get(0).id();
        Assertions.assertEquals(target.equals(DataTypes.STRING()),
                new PaimonRustReaderCapabilities(evolved, Set.of(id)).canRead(split));
    }

    @Test
    public void testPersistedRowToString() throws Exception {
        DataType rowType = DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT()),
                DataTypes.FIELD(3, "b", DataTypes.STRING()));
        assertPersistedEvolution(rowType, DataTypes.STRING(), GenericRow.of(11, BinaryString.fromString("x")),
                true, row -> row.getString(1).toString(), "{11, x}");
        DataType withVector = DataTypes.ROW(DataTypes.FIELD(2, "n", DataTypes.INT()),
                DataTypes.FIELD(3, "v", DataTypes.VECTOR(2, DataTypes.FLOAT())));
        assertPersistedEvolution(withVector, DataTypes.STRING(), GenericRow.of(7, null),
                false, row -> row.getString(1).toString(), "{7, null}");
        // Java replaces invalid UTF-8 while Rust rejects the entire batch.
        assertPersistedEvolution(DataTypes.ROW(DataTypes.FIELD(2, "bytes", DataTypes.BYTES())), DataTypes.STRING(),
                GenericRow.of(new byte[] {(byte) 0xff}), false, row -> row.getString(1).toString(), "{�}");
    }

    @Test
    public void testPersistedTimestampEvolutionIntoNanosecondRange() throws Exception {
        List<String> expected = Arrays.asList("2300-01-01T00:00:00.123", "1600-01-01T00:00:00.123",
                "2024-01-01T00:00:00.123", null);
        for (int oldPrecision : new int[] {3, 6}) {
            for (boolean localZone : new boolean[] {false, true}) {
                DataType source = localZone ? DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(oldPrecision)
                        : DataTypes.TIMESTAMP(oldPrecision);
                FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT()).column("v", source),
                        ImmutableMap.of("bucket", "-1"));
                commit(table, GenericRow.of(1, Timestamp.fromLocalDateTime(LocalDateTime.parse(expected.get(0)))),
                        GenericRow.of(2, Timestamp.fromLocalDateTime(LocalDateTime.parse(expected.get(1)))),
                        GenericRow.of(3, Timestamp.fromLocalDateTime(LocalDateTime.parse(expected.get(2)))),
                        GenericRow.of(4, null));
                assertRead(table, true, row -> row.isNullAt(1) ? null
                        : row.getTimestamp(1, oldPrecision).toString(), expected);
                DataType target = localZone ? DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9) : DataTypes.TIMESTAMP(9);
                table.schemaManager().commitChanges(Collections.singletonList(
                        SchemaChange.updateColumnType("v", target, true)));
                table = FileStoreTableFactory.create(table.fileIO(), table.location());
                // Java retains the full historical range; Arrow's nanosecond cast overflows these dates to NULL.
                assertRead(table, false, row -> row.isNullAt(1) ? null : row.getTimestamp(1, 9).toString(), expected);
            }
        }
    }

    @Test
    public void testPersistedSafeEvolutionControls() throws Exception {
        assertPersistedEvolution(DataTypes.INT(), DataTypes.BIGINT(), 123, true, row -> row.getLong(1), 123L);
        assertPersistedEvolution(DataTypes.INT(), DataTypes.DECIMAL(12, 2), 123, true,
                row -> row.getDecimal(1, 12, 2).toBigDecimal().toPlainString(), "123.00");
        assertPersistedEvolution(DataTypes.DECIMAL(10, 3), DataTypes.DECIMAL(10, 2),
                Decimal.fromUnscaledLong(1235, 10, 3), true,
                row -> row.getDecimal(1, 10, 2).toBigDecimal().toPlainString(), "1.24");
        assertPersistedEvolution(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP(6), Timestamp.fromEpochMillis(1234),
                true, row -> row.getTimestamp(1, 6).toString(), "1970-01-01T00:00:01.234");
    }

    private <T> void assertPersistedEvolution(DataType sourceType, DataType targetType, Object value,
            boolean rustExpected, Function<InternalRow, T> extract, T expected) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT()).column("v", sourceType),
                ImmutableMap.of("bucket", "-1"));
        commit(table, GenericRow.of(1, value), GenericRow.of(2, null));
        assertRead(table, true, row -> row.getInt(0), Arrays.asList(1, 2));
        table.schemaManager().commitChanges(Collections.singletonList(
                SchemaChange.updateColumnType("v", targetType, true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, rustExpected, row -> row.isNullAt(1) ? null : extract.apply(row),
                Arrays.asList(expected, null));
    }

    @Test
    public void testPersistedFloatingToDecimalRounding() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.DOUBLE()), ImmutableMap.of("bucket", "-1"));
        commit(table, GenericRow.of(1, 1.005), GenericRow.of(2, -1.005), GenericRow.of(3, 1.25),
                GenericRow.of(4, null));
        assertRead(table, true, row -> row.getInt(0), Arrays.asList(1, 2, 3, 4));
        table.schemaManager().commitChanges(Collections.singletonList(
                SchemaChange.updateColumnType("v", DataTypes.DECIMAL(3, 2), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, false, row -> row.isNullAt(1) ? null
                : row.getDecimal(1, 3, 2).toBigDecimal().toPlainString(), Arrays.asList("1.01", "-1.01", "1.25", null));
    }

    @Test
    public void partialUpdateRequiresAnExactAggregateTarget() throws Exception {
        for (String suffix : List.of("aggregate-function", "list-agg-delimiter", "distinct")) {
            Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("a", DataTypes.INT()).column("b", DataTypes.INT()).primaryKey("id");
            FileStoreTable table = table(schema, Map.of("merge-engine", "partial-update", "fields.a,b." + suffix,
                    suffix.equals("aggregate-function") ? "last_non_null_value" : "true"));
            for (int i = 1; i <= 5; i++) {
                commit(table, GenericRow.of(1, i, 10 * i));
            }
            assertRead(table, false, row -> List.of(row.getInt(0), row.getInt(1), row.getInt(2)),
                    List.of(List.of(1, 5, 50)));
        }
    }

    @Test
    public void testPersistedUnusedAggregateDefault() throws Exception {
        for (String engine : Arrays.asList("aggregation", "partial-update")) {
            for (String function : Arrays.asList("collect", "sum")) {
                Map<String, String> options = new HashMap<>();
                options.put("merge-engine", engine);
                options.put("fields.default-aggregate-function", function);
                options.put("fields.v.aggregate-function", "max");
                Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                        .column("v", DataTypes.INT()).primaryKey("id");
                boolean partial = "partial-update".equals(engine);
                if (partial) {
                    schema.column("seq", DataTypes.INT());
                    options.put("fields.seq.sequence-group", "v");
                }
                FileStoreTable table = table(schema, options);
                commit(table, partial ? GenericRow.of(1, 7, 1) : GenericRow.of(1, 7));
                assertRead(table, true, row -> row.getInt(1), Collections.singletonList(7));
            }
        }
    }

    @Test
    public void testPersistedNonIntegerNarrowing() throws Exception {
        for (DataType type : Arrays.asList(DataTypes.DOUBLE(), DataTypes.DECIMAL(10, 2))) {
            boolean floating = type.equals(DataTypes.DOUBLE());
            FileStoreTable table = table(type, Collections.emptyMap());
            commit(table, GenericRow.of(1, floating ? 383.0 : Decimal.fromUnscaledLong(38300, 10, 2)),
                    GenericRow.of(2, floating ? -129.0 : Decimal.fromUnscaledLong(-12900, 10, 2)),
                    GenericRow.of(3, floating ? 12.0 : Decimal.fromUnscaledLong(1200, 10, 2)),
                    GenericRow.of(4, null));
            assertRead(table, true, row -> row.getInt(0), Arrays.asList(1, 2, 3, 4));
            table.schemaManager().commitChanges(Collections.singletonList(
                    SchemaChange.updateColumnType("v", DataTypes.TINYINT(), true)));
            table = FileStoreTableFactory.create(table.fileIO(), table.location());
            assertRead(table, true, row -> row.isNullAt(1) ? null : row.getByte(1),
                    Arrays.asList((byte) 127, (byte) 127, (byte) 12, null));
        }
    }

    @Test
    public void testPersistedPartialUpdateDefaultAggregate() throws Exception {
        for (boolean decimal : new boolean[] {false, true}) {
            DataType type = decimal ? DataTypes.DECIMAL(2, 0) : DataTypes.TINYINT();
            for (boolean override : new boolean[] {false, true}) {
                Map<String, String> options = new HashMap<>();
                options.put("merge-engine", "partial-update");
                options.put("fields.seq.sequence-group", "v");
                options.put("fields.default-aggregate-function", "sum");
                if (override) {
                    options.put("fields.v.aggregate-function", "max");
                }
                FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                        .column("v", type).column("seq", DataTypes.INT()).primaryKey("id"), options);
                commit(table, GenericRow.of(1, decimal ? Decimal.fromUnscaledLong(99, 2, 0) : (byte) 127, 1));
                assertRead(table, !decimal || override, row -> decimal
                        ? row.getDecimal(1, 2, 0).toBigDecimal().toPlainString()
                        : Byte.toString(row.getByte(1)), Collections.singletonList(decimal ? "99" : "127"));
                commit(table, GenericRow.of(1, decimal ? Decimal.fromUnscaledLong(1, 2, 0) : (byte) 1, 2));
                if (decimal) {
                    commit(table, GenericRow.of(1, Decimal.fromUnscaledLong(-1, 2, 0), 3));
                }
                assertRead(table, !decimal || override, row -> decimal
                        ? row.getDecimal(1, 2, 0).toBigDecimal().toPlainString()
                        : Byte.toString(row.getByte(1)), Collections.singletonList(
                                decimal ? "99" : override ? "127" : "-128"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"true", "false", "0"})
    public void testMergeAdmissionAcrossCommits(String columnIndex) throws Exception {
        String key = "parquet.filter.columnindex.enabled";
        Map<String, String> options = new HashMap<>(aggregate("sum"));
        options.put(key, columnIndex);
        FileStoreTable table = table(DataTypes.INT(), options);
        TableSchema scan = scanSchema(table);
        Assertions.assertEquals(columnIndex, scan.options().get(key));
        Assertions.assertEquals(columnIndex, table.schema().options().get(key));
        for (int version = 1; version <= 5; ++version) {
            commit(table, GenericRow.of(1, 1));
            List<Split> splits = table.newReadBuilder().newScan().plan().splits();
            Assertions.assertEquals(1, splits.size());
            DataSplit split = (DataSplit) splits.get(0);
            Assertions.assertEquals(version, split.dataFiles().size());
            // The existing four-file path is unchanged. New merges require a Rust boolean literal.
            assertRead(table, version <= 4 || !"0".equals(columnIndex), row -> row.getInt(1), List.of(version));
        }
    }

    @Test
    public void testSingleFileReductionAcrossBatchBoundaries() throws Exception {
        // Even one file can require key reduction for aggregation and partial update.
        for (String engine : Arrays.asList("aggregation", "partial-update")) {
            for (int count : new int[] {1024, 1025}) {
                FileStoreTable table = table(DataTypes.INT(), "aggregation".equals(engine)
                        ? aggregate("sum") : ImmutableMap.of("merge-engine", engine));
                GenericRow[] rows = new GenericRow[count];
                for (int i = 0; i < count; ++i) {
                    rows[i] = GenericRow.of(i, i);
                }
                commit(table, rows);
                List<Split> splits = table.newReadBuilder().newScan().plan().splits();
                Assertions.assertEquals(1, splits.size());
                DataSplit split = (DataSplit) splits.get(0);
                Assertions.assertEquals(1, split.dataFiles().size());
                Assertions.assertEquals(count, split.dataFiles().get(0).rowCount());
                Assertions.assertTrue(split.dataFiles().get(0).fileSize() < 1024 * 1024);
                Assertions.assertEquals(Long.valueOf(0), split.dataFiles().get(0).deleteRowCount().get());
                assertRead(table, true, row -> row.getInt(1), IntStream.range(0, count).boxed().toList());
            }
        }
    }

    @Test
    public void testMergeAcrossFilesIgnoresTotalInputRows() throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Collections.emptyMap());
        GenericRow[] rows = new GenericRow[512];
        for (int i = 0; i < rows.length; ++i) {
            rows[i] = GenericRow.of(i, i);
        }
        commit(table, rows);
        commit(table, rows);
        PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(table);
        for (int count = 1024; count <= 1025; ++count) {
            List<Split> splits = table.newReadBuilder().newScan().plan().splits();
            Assertions.assertEquals(1, splits.size());
            DataSplit split = (DataSplit) splits.get(0);
            Assertions.assertEquals(count, split.dataFiles().stream().mapToLong(file -> file.rowCount()).sum());
            Assertions.assertTrue(reader.canRead(split));
            boolean updated = count > 1024;
            assertRead(table, true, row -> row.getInt(1),
                    IntStream.range(0, 512).map(i -> updated && i == 1 ? 7 : i).boxed().toList());
            if (!updated) {
                commit(table, GenericRow.of(1, 7));
            }
        }
    }

    @Test
    public void testMergeWithWideValues() throws Exception {
        FileStoreTable table = table(DataTypes.STRING(), ImmutableMap.of("file.compression", "uncompressed"));
        for (String value : Arrays.asList("x", "y")) {
            String payload = String.join("", Collections.nCopies(600000, value));
            commit(table, GenericRow.of(1, BinaryString.fromString(payload)));
        }
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        DataSplit split = (DataSplit) splits.get(0);
        Assertions.assertEquals(2, split.dataFiles().size());
        split.dataFiles().forEach(file -> Assertions.assertTrue(file.fileSize() < 1024 * 1024));
        Assertions.assertTrue(split.dataFiles().stream().mapToLong(file -> file.fileSize()).sum() > 1024 * 1024);
        assertRead(table, true, row -> row.getString(1).toString(), Collections.singletonList("y".repeat(600000)));
    }

    @Test
    public void testMergeAcrossSchemaVersionsAndFormats() throws Exception {
        FileStoreTable table = table(DataTypes.STRING(), Map.of("read.batch-size", "7"));
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            table.schemaManager().commitChanges(Collections.singletonList(
                    SchemaChange.setOption("file.format", format)));
            table = FileStoreTableFactory.create(table.fileIO(), table.location());
            GenericRow[] rows = new GenericRow[513];
            for (int i = 0; i < rows.length; i++) {
                rows[i] = GenericRow.of(i, BinaryString.fromString(format + i));
            }
            commit(table, rows);
        }
        table.schemaManager().commitChanges(Collections.singletonList(
                SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, true, row -> row.getString(1).toString(), Collections.nCopies(513, "avr"));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 0, null), GenericRow.of(1, null));
        commit(table, GenericRow.of(0, BinaryString.fromString("new")));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 512, null));
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertEquals(6, ((DataSplit) splits.get(0)).dataFiles().size());
        List<String> expected = new ArrayList<>(Collections.nCopies(512, "avr"));
        expected.set(0, "new");
        expected.set(1, null);
        assertRead(table, false, row -> row.isNullAt(1) ? null : row.getString(1).toString(), expected);
    }

    @Test
    public void testPersistedInsertOnlyOverlappingRuns() throws Exception {
        FileStoreTable table = table(DataTypes.STRING(), ImmutableMap.of("read.batch-size", "1"));
        for (int run = 0; run < 3; run++) {
            List<GenericRow> rows = new ArrayList<>();
            String payload = run + String.join("", Collections.nCopies(4096, "x"));
            for (int key = 0; key < 1025; key++) {
                rows.add(GenericRow.of(key, BinaryString.fromString(payload)));
            }
            commit(table, rows.toArray(new GenericRow[0]));
        }
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size(), "Overlapping runs must be read in one logical split");
        DataSplit split = (DataSplit) splits.get(0);
        Assertions.assertEquals(3, split.dataFiles().size());
        split.dataFiles().forEach(file -> {
            Assertions.assertEquals(1025L, file.rowCount());
            Assertions.assertEquals(Long.valueOf(0), file.deleteRowCount().get());
        });
        assertRead(table, true, row -> {
            String payload = row.getString(1).toString();
            Assertions.assertEquals(4097, payload.length());
            return payload.substring(0, 1);
        }, Collections.nCopies(1025, "2"));
    }

    @Test
    public void testPersistedAppendOnlyMultiFileControl() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT()),
                ImmutableMap.of("bucket", "-1"));
        commit(table, GenericRow.of(1, 11));
        commit(table, GenericRow.of(2, 22));
        Assertions.assertTrue(table.newReadBuilder().newScan().plan().splits().stream()
                .anyMatch(split -> ((DataSplit) split).dataFiles().size() > 1));
        assertRead(table, true, row -> row.getInt(1), Arrays.asList(11, 22));
    }

    @Test
    public void testPersistedIntegerSumAndProductOverflow() throws Exception {
        DataType[] types = {DataTypes.TINYINT(), DataTypes.SMALLINT(), DataTypes.INT(), DataTypes.BIGINT()};
        Object[] maximums = {(byte) 127, (short) 32767, Integer.MAX_VALUE, Long.MAX_VALUE};
        Object[] minimums = {(byte) -128, (short) -32768, Integer.MIN_VALUE, Long.MIN_VALUE};
        Object[] ones = {(byte) 1, (short) 1, 1, 1L};
        Object[] halves = {(byte) 64, (short) 16384, 1073741824, 4611686018427387904L};
        Object[] twos = {(byte) 2, (short) 2, 2, 2L};
        for (String function : Arrays.asList("sum", "product")) {
            for (int i = 0; i < types.length; i++) {
                for (boolean failOnOverflow : new boolean[] {false, true}) {
                    Map<String, String> options = new HashMap<>(aggregate(function));
                    if (failOnOverflow) {
                        options.put("fields.v." + function + ".fail-on-overflow", "true");
                    }
                    FileStoreTable table = table(types[i], options);
                    commit(table, GenericRow.of(1, "sum".equals(function) ? maximums[i] : halves[i]));
                    commit(table, GenericRow.of(1, "sum".equals(function) ? ones[i] : twos[i]));
                    if (failOnOverflow) {
                        assertReadOverflows(table);
                    } else {
                        InternalRow.FieldGetter getter = InternalRow.createFieldGetter(types[i], 1);
                        assertRead(table, true, row -> getter.getFieldOrNull(row).toString(),
                                Collections.singletonList(minimums[i].toString()));
                    }
                }
            }
        }
    }

    @Test
    public void testPersistedCompactDecimalIntermediateOverflow() throws Exception {
        FileStoreTable table = table(DataTypes.DECIMAL(2, 0), aggregate("sum"));
        for (long value : new long[] {99, 1, -1}) {
            commit(table, GenericRow.of(1, Decimal.fromUnscaledLong(value, 2, 0)));
        }
        assertRead(table, false, row -> row.getDecimal(1, 2, 0).toBigDecimal().toPlainString(),
                Collections.singletonList("99"));
    }

    @Test
    public void testPersistedCollect() throws Exception {
        FileStoreTable table = table(DataTypes.ARRAY(DataTypes.INT()), aggregate("collect"));
        commit(table, GenericRow.of(1, new GenericArray(new Integer[] {11})));
        commit(table, GenericRow.of(1, new GenericArray(new Integer[] {22})));
        assertRead(table, true, row -> {
            List<Integer> values = Arrays.asList(row.getArray(1).getInt(0), row.getArray(1).getInt(1));
            Collections.sort(values);
            return values;
        }, Collections.singletonList(Arrays.asList(11, 22)));
    }

    @Test
    public void testPersistedAggregateInsertsAndRetracts() throws Exception {
        for (RowKind kind : Arrays.asList(RowKind.DELETE, RowKind.UPDATE_BEFORE)) {
            FileStoreTable table = table(DataTypes.DOUBLE(), aggregate("sum"));
            commit(table, GenericRow.of(1, 10.0));
            assertRead(table, true, row -> row.getDouble(1), Collections.singletonList(10.0));
            commit(table, GenericRow.of(1, 3.0));
            assertRead(table, true, row -> row.getDouble(1), Collections.singletonList(13.0));
            commit(table, GenericRow.ofKind(kind, 1, 3.0));
            assertRead(table, true, row -> row.getDouble(1), Collections.singletonList(10.0));

            FileStoreTable empty = table(DataTypes.DOUBLE(), Map.of("merge-engine", "aggregation",
                    "fields.default-aggregate-function", "sum"));
            for (int i = 0; i < 4; i++) {
                commit(empty, GenericRow.of(1, null));
            }
            commit(empty, GenericRow.ofKind(kind, 1, 0.0));
            assertRead(empty, false, row -> Double.doubleToRawLongBits(row.getDouble(1)), List.of(Long.MIN_VALUE));
        }
    }

    @Test
    public void groupedSumUsesJavaWhenRetractingFromNull() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.DOUBLE()).column("seq", DataTypes.INT()).primaryKey("id"),
                Map.of("merge-engine", "partial-update", "fields.v.aggregate-function", "sum",
                        "fields.seq.sequence-group", "v"));
        for (int sequence = 1; sequence <= 4; sequence++) {
            commit(table, GenericRow.of(1, null, sequence));
        }
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, 0.0, 5));
        assertRead(table, false, row -> Double.doubleToRawLongBits(row.getDouble(1)), List.of(Long.MIN_VALUE));
    }

    @Test
    public void javaOnlyOptionSpellingsFallBackBeforeOpen() throws Exception {
        for (String remove : List.of("FALSE", "falſe")) {
            FileStoreTable table = table(DataTypes.INT(), Map.of("merge-engine", "partial-update",
                    "partial-update.remove-record-on-delete", remove));
            for (int i = 1; i <= 5; i++) {
                commit(table, GenericRow.of(1, i));
            }
            assertRead(table, remove.equals("FALSE"), row -> row.getInt(1), List.of(5));
        }
        DataType nested = DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT())));
        for (String key : List.of("nested-sequence-field", "count-limit")) {
            Map<String, String> options = new HashMap<>(aggregate("nested_update"));
            options.put("fields.v." + key, key.equals("count-limit") ? "２" : ",");
            FileStoreTable table = table(nested, options);
            Assertions.assertEquals(table.schema().options(), scanSchema(table).options());
            for (int i = 1; i <= 5; i++) {
                commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(i)})));
            }
            assertRead(table, false, row -> row.getArray(1).size(), List.of(key.equals("count-limit") ? 2 : 5));
        }
    }

    @Test
    public void testReorderedMapRetractions() throws Exception {
        Map<Integer, Integer> entries = new LinkedHashMap<>();
        entries.put(1, 11);
        entries.put(2, 22);
        Map<Integer, Integer> reversed = new LinkedHashMap<>();
        reversed.put(2, 22);
        reversed.put(1, 11);
        for (boolean nested : List.of(false, true)) {
            DataType map = DataTypes.MAP(DataTypes.INT(), DataTypes.INT());
            DataType element = nested ? DataTypes.ROW(DataTypes.FIELD(2, "m", map)) : map;
            FileStoreTable table = table(DataTypes.ARRAY(element), aggregate(nested ? "nested_update" : "collect"));
            GenericMap value = new GenericMap(entries);
            GenericMap reverse = new GenericMap(reversed);
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {nested ? GenericRow.of(value) : value})));
            for (int i = 0; i < 3; i++) {
                commit(table, GenericRow.of(1, new GenericArray(new Object[0])));
            }
            assertRead(table, true, row -> row.getArray(1).size(), List.of(1));
            commit(table, GenericRow.ofKind(RowKind.DELETE, 1,
                    new GenericArray(new Object[] {nested ? GenericRow.of(reverse) : reverse})));
            assertRead(table, false, row -> row.getArray(1).size(), List.of(0));
        }
    }

    @Test
    public void testUnicodeEnumFolding() throws Exception {
        for (boolean ordered : List.of(false, true)) {
            Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", DataTypes.INT()).column("seq", DataTypes.INT()).primaryKey("id");
            FileStoreTable table = table(schema, ordered
                    ? Map.of("sequence.field", "seq", "sequence.field.sort-order", "descendıng")
                    : Map.of("merge-engine", "aggregatıon", "fields.v.aggregate-function", "sum"));
            for (int i = 1; i <= 5; i++) {
                commit(table, GenericRow.of(1, 10 * i, i));
            }
            assertRead(table, false, row -> row.getInt(1), List.of(ordered ? 10 : 150));
        }
    }

    @ParameterizedTest(name = "{0}, overlapping files = {1}")
    @CsvSource({"parquet,false", "parquet,true", "orc,false", "orc,true", "avro,false", "avro,true"})
    public void rawFlagCannotExposeDeletedKeys(String format, boolean overlap) throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("file.format", format, "read.batch-size", "1"));
        GenericRow delete = GenericRow.ofKind(RowKind.DELETE, 1, 11);
        if (overlap) {
            commit(table, GenericRow.of(1, 11), GenericRow.of(2, 22));
            commit(table, delete);
        } else {
            commit(table, delete, GenericRow.of(2, 22));
        }
        DataSplit original = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertFalse(original.rawConvertible());
        Assertions.assertEquals(1, original.dataFiles().stream().mapToLong(f -> f.deleteRowCount().get()).sum());

        // A stale raw flag makes both SDKs emit a tombstone as a live row.
        DataSplit raw = DataSplit.builder().withSnapshot(original.snapshotId()).withPartition(original.partition())
                .withBucket(original.bucket()).withBucketPath(original.bucketPath())
                .withTotalBuckets(original.totalBuckets()).withDataFiles(original.dataFiles())
                .rawConvertible(true).build();
        DataSplit corrected = PaimonScanPlanProvider.normalizePrimaryKeySplit(raw);
        Assertions.assertTrue(raw.rawConvertible(), "do not mutate a cached plan");
        Assertions.assertFalse(corrected.rawConvertible());
        Assertions.assertFalse(PaimonScanPlanProvider.isCountPushdownSplit(true, corrected));
        Assertions.assertTrue(corrected.convertToRawFiles().isEmpty());
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead(corrected));

        DataSplit rust = DataSplit.deserialize(new DataInputDeserializer(
                Base64.getDecoder().decode(PaimonScanPlanProvider.encodeDataSplit(corrected))));
        DataSplit jni = InstantiationUtil.deserializeObject(
                Base64.getDecoder().decode(PaimonScanPlanProvider.encodeSplit(corrected)), getClass().getClassLoader());
        TableQueryAuthResult policy = new TableQueryAuthResult(null, null);
        QueryAuthSplit auth = Assertions.assertInstanceOf(QueryAuthSplit.class,
                PaimonScanPlanProvider.normalizePrimaryKeySplit(new QueryAuthSplit(raw, policy)));
        Assertions.assertSame(policy, auth.authResult());
        QueryAuthSplit wrapped = InstantiationUtil.deserializeObject(
                Base64.getDecoder().decode(PaimonScanPlanProvider.encodeSplit(auth)), getClass().getClassLoader());
        for (Split split : List.of(rust, jni, wrapped)) {
            List<Integer> values = new ArrayList<>();
            try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(split)) {
                reader.forEachRemaining(row -> values.add(row.getInt(1)));
            }
            Assertions.assertEquals(List.of(22), values);
        }
        Assertions.assertEquals(original, rust);
        Assertions.assertEquals(original, jni);
        Assertions.assertEquals(original, wrapped.split());
    }

    @ParameterizedTest(name = "{0} {1}, deletion vectors = {2}")
    @CsvSource({"parquet,deduplicate,false", "orc,deduplicate,false", "avro,deduplicate,false",
            "parquet,partial-update,false", "orc,partial-update,false", "avro,partial-update,false",
            "parquet,aggregation,false", "orc,aggregation,false", "avro,aggregation,false",
            "parquet,deduplicate,true", "parquet,partial-update,true", "parquet,aggregation,true",
            "orc,deduplicate,true", "orc,partial-update,true", "orc,aggregation,true"})
    public void testManyRunsAcrossSchemaChange(String format, String engine, boolean dv) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("file.format", format);
        options.put("merge-engine", engine);
        options.put("read.batch-size", "7");
        if (dv) {
            options.put("deletion-vectors.enabled", "true");
            options.put("deletion-vectors.merge-on-read", "true");
        }
        if ("aggregation".equals(engine)) {
            options.put("fields.v.aggregate-function", "sum");
        }
        FileStoreTable table = table(DataTypes.INT(), options);
        // The same keys span both schema versions and many non-aligned input batches.
        for (int run = 1; run <= 7; run++) {
            if (run == 5) {
                table.schemaManager().commitChanges(Arrays.asList(
                        SchemaChange.updateColumnType("v", DataTypes.BIGINT()),
                        SchemaChange.addColumn("extra", DataTypes.INT())));
                table = FileStoreTableFactory.create(table.fileIO(), table.location());
            }
            GenericRow[] rows = new GenericRow[257];
            for (int id = 0; id < rows.length; id++) {
                if (run < 5) {
                    rows[id] = GenericRow.of(id, run);
                } else {
                    rows[id] = GenericRow.of(id, run == 7 && id % 2 == 0 ? null : Long.valueOf(run),
                            run == 5 ? id : null);
                }
            }
            commit(table, rows);
        }
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertEquals(7, ((DataSplit) splits.get(0)).dataFiles().size());
        List<List<Long>> expected = new ArrayList<>();
        for (long id = 0; id < 257; id++) {
            boolean even = id % 2 == 0;
            Long value = switch (engine) {
                case "deduplicate" -> even ? null : 7L;
                case "aggregation" -> even ? 21L : 28L;
                default -> even ? 6L : 7L;
            };
            expected.add(Arrays.asList(id, value, "deduplicate".equals(engine) ? null : id));
        }
        assertRead(table, true, row -> Arrays.asList((long) row.getInt(0),
                row.isNullAt(1) ? null : row.getLong(1), row.isNullAt(2) ? null : (long) row.getInt(2)), expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void testCompositeKeyDeletesAndOutOfOrderSequences(String format) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("k", DataTypes.INT().notNull())
                .column("sub", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .column("seq", DataTypes.INT()).primaryKey("k", "sub"),
                Map.of("file.format", format, "sequence.field", "seq", "read.batch-size", "1"));
        commit(table, GenericRow.of(1, 1, 10, 10), GenericRow.of(1, 2, 20, 20), GenericRow.of(2, 1, 30, 30));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, 1, 10, 11),
                GenericRow.ofKind(RowKind.DELETE, 1, 2, 20, 19));
        commit(table, GenericRow.of(1, 1, 9, 9), GenericRow.of(2, 1, null, 31));
        assertRead(table, true, row -> row.isNullAt(2) ? null : row.getInt(2), Arrays.asList(20, null));
        commit(table, GenericRow.of(1, 1, 12, 12));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 2, 1, 30, 32));
        commit(table, GenericRow.of(1, 2, 21, 21), GenericRow.of(2, 1, 1, 1));
        assertRead(table, true, row -> Arrays.asList(row.getInt(0), row.getInt(1), row.getInt(2)),
                Arrays.asList(Arrays.asList(1, 1, 12), Arrays.asList(1, 2, 21)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void testAllDeletedThenReinsertedAcrossSchemaVersions(String format) throws Exception {
        FileStoreTable table = table(DataTypes.STRING(), Map.of("file.format", format, "read.batch-size", "2"));
        commit(table, GenericRow.of(1, BinaryString.fromString("abcdef")), GenericRow.of(2, null));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, null), GenericRow.ofKind(RowKind.DELETE, 2, null));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, true, row -> row.getInt(0), Collections.emptyList());
        commit(table, GenericRow.of(1, BinaryString.fromString("xyz")), GenericRow.of(3, null));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, null));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, null));
        commit(table, GenericRow.of(2, BinaryString.fromString("new")));
        assertRead(table, true, row -> row.isNullAt(1) ? null : row.getString(1).toString(),
                Arrays.asList("new", null));
    }

    @Test
    public void testJavaOnlyHistoricalCasts() throws Exception {
        assertPersistedEvolution(DataTypes.BOOLEAN(), DataTypes.DECIMAL(10, 2), true, false,
                row -> row.getDecimal(1, 10, 2).toBigDecimal().toPlainString(), "1.00");
        for (DataType source : List.of(DataTypes.CHAR(8), DataTypes.VARCHAR(8), DataTypes.STRING())) {
            assertPersistedEvolution(source, DataTypes.TIME(3), BinaryString.fromString("12:34:56"), false,
                    row -> row.getInt(1), 45296000);
        }
        for (DataType source : List.of(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))) {
            assertPersistedEvolution(source, DataTypes.INT(), Timestamp.fromEpochMillis(1700000000123L), false,
                    row -> row.getInt(1), 1700000000);
        }
        assertPersistedEvolution(DataTypes.BYTES(), DataTypes.STRING(), new byte[] {(byte) 0xff, 66}, false,
                row -> row.getString(1).toBytes()[0], (byte) 0xff);
    }

    @ParameterizedTest(name = "{0} with merge-on-read = {1}")
    @CsvSource({"parquet,false", "orc,false", "avro,false", "parquet,true", "orc,true"})
    public void testAggregateHistoryAcrossWidthsAndFormats(String format, boolean mergeOnRead) throws Exception {
        Map<String, String> options = Map.of("file.format", format, "merge-engine", "aggregation",
                "fields.total.aggregate-function", "sum", "fields.lo.aggregate-function", "min",
                "fields.hi.aggregate-function", "max", "fields.factor.aggregate-function", "product",
                "deletion-vectors.enabled", Boolean.toString(mergeOnRead),
                "deletion-vectors.merge-on-read", Boolean.toString(mergeOnRead), "read.batch-size", "1");
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("total", DataTypes.SMALLINT()).column("lo", DataTypes.SMALLINT())
                .column("hi", DataTypes.SMALLINT()).column("factor", DataTypes.SMALLINT())
                .primaryKey("id"), options);
        commit(table, GenericRow.of(1, (short) 10, (short) 10, (short) 10, (short) 2),
                GenericRow.of(2, (short) 7, (short) 7, (short) 7, (short) 1));
        for (DataType next : List.of(DataTypes.INT(), DataTypes.BIGINT())) {
            List<SchemaChange> changes = new ArrayList<>();
            for (String name : List.of("total", "lo", "hi", "factor")) {
                changes.add(SchemaChange.updateColumnType(name, next));
            }
            if (!mergeOnRead) {
                changes.add(SchemaChange.setOption("file.format", next.equals(DataTypes.INT()) ? "orc" : "avro"));
            }
            table.schemaManager().commitChanges(changes);
            table = FileStoreTableFactory.create(table.fileIO(), table.location());
            if (next.equals(DataTypes.INT())) {
                commit(table, GenericRow.of(1, -3, -3, -3, 3), GenericRow.of(2, null, null, null, null));
                commit(table, GenericRow.of(1, 4, 4, 4, -1));
            } else {
                commit(table, GenericRow.of(1, 4294967297L, 4294967297L, 4294967297L, 5L));
                commit(table, GenericRow.of(1, null, null, null, null));
                commit(table, GenericRow.of(1, 1L, 1L, 1L, 2L), GenericRow.of(3, 0L, 0L, 0L, 0L));
            }
        }
        assertRead(table, true, row -> List.of((long) row.getInt(0), row.getLong(1), row.getLong(2),
                row.getLong(3), row.getLong(4)), List.of(List.of(1L, 4294967309L, -3L, 4294967297L, -60L),
                        List.of(2L, 7L, 7L, 7L, 1L), List.of(3L, 0L, 0L, 0L, 0L)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void testSequenceGroupsAcrossEvolution(String format) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("a", DataTypes.INT()).column("b", DataTypes.INT())
                .column("sa", DataTypes.INT()).column("sb", DataTypes.INT()).primaryKey("id"),
                Map.of("file.format", format, "merge-engine", "partial-update", "read.batch-size", "1",
                        "fields.sa.sequence-group", "a", "fields.sb.sequence-group", "b"));
        commit(table, GenericRow.of(1, 10, 20, 10, 20), GenericRow.of(2, 30, 40, 30, 40));
        commit(table, GenericRow.of(1, 99, 21, 9, 21), GenericRow.of(2, 31, 99, 31, 39));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("a", DataTypes.BIGINT()),
                SchemaChange.addColumn("added", DataTypes.INT())));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(table, GenericRow.of(1, 4294967297L, 88, 11, 18, 1), GenericRow.of(2, null, null, null, null, 2));
        commit(table, GenericRow.of(1, null, 22, null, 22, null));
        commit(table, GenericRow.of(1, -1L, -2, 1, 2, 3));
        // No single input row contains the winning values of both independent sequence groups.
        assertRead(table, true, row -> List.of(row.getInt(0), row.getLong(1), row.getInt(2),
                row.getInt(3), row.getInt(4), row.getInt(5)),
                List.of(List.of(1, 4294967297L, 22, 11, 22, 3), List.of(2, 31L, 40, 31, 40, 2)));
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource({"parquet,deduplicate", "orc,deduplicate", "avro,deduplicate",
            "parquet,partial-update", "orc,partial-update", "avro,partial-update"})
    public void testNestedHistoryWithReusedNames(String format, String engine) throws Exception {
        DataType nested = DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT()),
                DataTypes.FIELD(3, "b", DataTypes.ARRAY(DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT()))));
        FileStoreTable table = table(nested,
                Map.of("file.format", format, "merge-engine", engine, "read.batch-size", "1"));
        GenericArray array = new GenericArray(new Object[] {new GenericMap(Map.of(1, 7)), null});
        commit(table, GenericRow.of(1, GenericRow.of(10, array)), GenericRow.of(2, GenericRow.of(20, array)),
                GenericRow.of(3, null));
        table.schemaManager().commitChanges(List.of(SchemaChange.renameColumn(new String[] {"v", "a"}, "renamed"),
                SchemaChange.updateColumnType(new String[] {"v", "renamed"}, DataTypes.BIGINT(), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(table, GenericRow.of(2, null), GenericRow.of(4, GenericRow.of(4294967297L, null)));
        table.schemaManager().commitChanges(List.of(
                SchemaChange.addColumn(new String[] {"v", "a"}, DataTypes.INT(), null, null)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(table, GenericRow.of(4, GenericRow.of(44L, null, 4)), GenericRow.of(5, GenericRow.of(null, array, 5)));
        assertRead(table, true, row -> {
            if (row.isNullAt(1)) {
                return null;
            }
            InternalRow v = row.getRow(1, 3);
            Integer value = null;
            if (!v.isNullAt(1)) {
                Assertions.assertTrue(v.getArray(1).isNullAt(1));
                value = v.getArray(1).getMap(0).valueArray().getInt(0);
            }
            return Arrays.asList(v.isNullAt(0) ? null : v.getLong(0), value, v.isNullAt(2) ? null : v.getInt(2));
        }, Arrays.asList(Arrays.asList(10L, 7, null),
                "deduplicate".equals(engine) ? null : Arrays.asList(20L, 7, null),
                null, Arrays.asList(44L, null, 4), Arrays.asList(null, 7, 5)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "orc", "avro"})
    public void testFirstRowCompactionAcrossEvolution(String format) throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("file.format", format, "merge-engine", "first-row"));
        commit(table, GenericRow.of(1, 10), GenericRow.of(2, null));
        commit(table, GenericRow.of(1, 11), GenericRow.of(2, 20));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.BIGINT()),
                SchemaChange.addColumn("added", DataTypes.INT())));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(table, GenericRow.of(1, 12L, 1), GenericRow.of(3, 4294967297L, 3));
        // First-row snapshots expose winners only after compaction, including a first NULL.
        BatchWriteBuilder builder = table.copy(Map.of("write-only", "false")).newBatchWriteBuilder();
        try (IOManager io = IOManager.create(temporaryFolder.resolve("spill").toString());
                BatchTableWrite write = builder.newWrite().withIOManager(io);
                BatchTableCommit commit = builder.newCommit()) {
            write.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(write.prepareCommit());
        }
        assertRead(table, true, row -> Arrays.asList(row.getInt(0), row.isNullAt(1) ? null : row.getLong(1),
                row.isNullAt(2) ? null : row.getInt(2)), List.of(Arrays.asList(1, 10L, null),
                        Arrays.asList(2, null, null), Arrays.asList(3, 4294967297L, 3)));
    }

    @Test
    public void testBoundedDeletesAndMergeOnRead() throws Exception {
        FileStoreTable deleted = table(DataTypes.INT(), Collections.emptyMap());
        commit(deleted, GenericRow.of(1, 11), GenericRow.of(2, 22));
        commit(deleted, GenericRow.ofKind(RowKind.DELETE, 1, 11));
        assertRead(deleted, true, row -> row.getInt(1), Collections.singletonList(22));
        for (String engine : Arrays.asList("aggregation", "partial-update")) {
            Map<String, String> options = new HashMap<>();
            options.put("merge-engine", engine);
            options.put("deletion-vectors.enabled", "true");
            options.put("deletion-vectors.merge-on-read", "true");
            if (engine.equals("aggregation")) {
                options.put("fields.v.aggregate-function", "sum");
            }
            FileStoreTable table = table(DataTypes.INT(), options);
            commit(table, GenericRow.of(1, 10));
            commit(table, GenericRow.of(1, 3));
            assertRead(table, true, row -> row.getInt(1),
                    Collections.singletonList(engine.equals("aggregation") ? 13 : 3));
        }
    }

    @Test
    public void testSnapshotOrderingAcrossWriters() throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("sequence.snapshot-ordering", "true"));
        GenericRow[] first = new GenericRow[1024];
        Arrays.setAll(first, i -> GenericRow.of(i, 1));
        commit(table, first);
        commit(table, GenericRow.of(1023, 2));
        // The last physical sequence in the first snapshot is larger than the second writer's sequence.
        List<Integer> values = new ArrayList<>(Collections.nCopies(1024, 1));
        values.set(1023, 2);
        assertRead(table, false, row -> row.getInt(1), values);
    }

    @Test
    public void testPartialUpdateSequenceGroupCompatibility() throws Exception {
        for (boolean shared : List.of(false, true)) {
            Map<String, String> options = new HashMap<>();
            options.put("merge-engine", "partial-update");
            options.put("fields.sa.sequence-group", "a");
            options.put(shared ? "fields.sb,sa.sequence-group" : "fields.sb.sequence-group", "b");
            if (!shared) {
                options.put("fields.sa.sequence-group.sort-order", "descending");
            }
            FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("a", DataTypes.INT()).column("b", DataTypes.INT())
                    .column("sa", DataTypes.INT()).column("sb", DataTypes.INT()).primaryKey("id"), options);
            for (int i = 1; i <= 5; i++) {
                commit(table, GenericRow.of(1, 10 * i, 20 * i, i, i));
            }
            assertRead(table, false, row -> List.of(row.getInt(1), row.getInt(2)), List.of(List.of(50, 100)));
        }
    }

    @Test
    public void testCollectOrderAndCardinality() throws Exception {
        for (String option : List.of("distinct", "count-limit")) {
            FileStoreTable collect = table(DataTypes.ARRAY(DataTypes.INT()), Map.of(
                    "merge-engine", "aggregation", "fields.default-aggregate-function", "collect",
                    "fields.v." + option, option.equals("distinct") ? "true" : "2"));
            for (int value : List.of(5, 1, 4, 3, 2)) {
                commit(collect, GenericRow.of(1, new GenericArray(new Integer[] {value})));
            }
            // Java ignores count-limit on collect and does not promise scalar distinct order.
            assertRead(collect, false,
                    row -> List.of(row.getArray(1).size(), row.getArray(1).getInt(0)),
                    List.of(List.of(5, option.equals("distinct") ? 1 : 5)));
        }
        FileStoreTable grouped = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.INT())).column("seq", DataTypes.INT()).primaryKey("id"),
                Map.of("merge-engine", "partial-update", "fields.v.aggregate-function", "collect",
                        "fields.seq.sequence-group", "v"));
        for (int value = 1; value <= 5; value++) {
            commit(grouped, GenericRow.of(1, new GenericArray(new Integer[] {value}), 6 - value));
        }
        assertRead(grouped, false, row -> row.getArray(1).getInt(0), List.of(1));
    }

    @Test
    public void groupedCollectPreservesLimitOnSmallNestedMerges() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("seq", DataTypes.INT()).primaryKey("id"),
                Map.of("merge-engine", "partial-update", "fields.v.aggregate-function", "collect",
                        "fields.seq.sequence-group", "v", "fields.v.distinct", "true", "fields.v.count-limit", "-2"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(10), GenericRow.of(20)}), 2));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(20)}), 1));
        // Dropping the negative limit lets Rust move the older duplicate to the front.
        assertRead(table, true, row -> {
            Assertions.assertEquals(2, row.getArray(1).size());
            return List.of(row.getArray(1).getRow(0, 1).getInt(0), row.getArray(1).getRow(1, 1).getInt(0));
        }, List.of(List.of(10, 20)));
        Assertions.assertEquals(table.schema().options(), scanSchema(table).options());
    }

    @ParameterizedTest
    @ValueSource(strings = {"-2", "2"})
    public void collectLimitsRemainIndependentOfProjection(String limit) throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.ARRAY(DataTypes.INT())).primaryKey("id"),
                Map.of("merge-engine", "aggregation", "fields.default-aggregate-function", "collect",
                        "fields.w.distinct", "true", "fields.w.count-limit", limit));
        for (int i = 0; i < 5; i++) {
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}),
                    new GenericArray(new int[] {i % 2 == 0 ? 2 : 1})));
            DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            Assertions.assertEquals(i + 1, split.dataFiles().size());
            int v = table.schema().fields().get(1).id();
            int w = table.schema().fields().get(2).id();
            // Adding a sibling must never change the order of a previously readable collection.
            for (Set<Integer> projected : List.of(Set.of(w), Set.of(v, w))) {
                Assertions.assertEquals(i < 4, new PaimonRustReaderCapabilities(table, projected).canRead(split));
            }
        }
        Assertions.assertEquals(table.schema().options(), scanSchema(table).options());
    }

    @Test
    public void smallMergeKeepsMapEntryWhenValueGainsAChild() throws Exception {
        DataType value = DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT()));
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.MAP(DataTypes.INT().notNull(), value))
                .column("seq", DataTypes.DOUBLE()).primaryKey("id").option("sequence.field", "seq"),
                aggregate("merge_map"));
        commit(table, GenericRow.of(1, new GenericMap(Map.of(1, GenericRow.of(11))), 2.0));
        table.schemaManager().commitChanges(List.of(
                SchemaChange.addColumn(new String[] {"v", "value", "b"}, DataTypes.INT(), null, null)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(evolved, GenericRow.of(1, new GenericMap(Map.of(1, GenericRow.of(22, 99))), 1.0));
        // The first entry has the higher sequence, including for its missing child.
        assertRead(evolved, true, row -> {
            InternalRow winner = row.getMap(1).valueArray().getRow(0, 2);
            Assertions.assertTrue(winner.isNullAt(1));
            return winner.getInt(0);
        }, List.of(11));
    }

    @Test
    public void preserveSmallMergesWithRowMapKeys() throws Exception {
        DataType key = DataTypes.ROW(DataTypes.FIELD(2, "x", DataTypes.INT())).notNull();
        FileStoreTable table = table(DataTypes.MAP(key, DataTypes.INT()), aggregate("merge_map"));
        PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(table);
        for (int i = 1; i <= 5; i++) {
            commit(table, GenericRow.of(1, new GenericMap(Map.of(GenericRow.of(1), i))));
            DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            Assertions.assertEquals(i, split.dataFiles().size());
            Assertions.assertEquals(i <= 4, reader.canRead(split));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void mergeMapCoalescesNanKeysAfterEvolution(boolean single) throws Exception {
        Map<String, String> options = new HashMap<>(aggregate("merge_map"));
        options.put("file.format", "avro");
        DataType key = single ? DataTypes.FLOAT() : DataTypes.DOUBLE();
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.MAP(key.notNull(), DataTypes.INT()))
                .column("w", DataTypes.VARCHAR(10)).primaryKey("id"), options);
        for (int i = 1; i <= 2; i++) {
            // Preserve distinct NaN bits in the two Avro files until the reader compares keys.
            BinaryArray keys = single
                    ? BinaryArray.fromPrimitiveArray(new float[] {i == 1 ? Float.NaN
                            : Float.intBitsToFloat(0xffc00000)})
                    : BinaryArray.fromPrimitiveArray(new double[] {i == 1 ? Double.NaN
                            : Double.longBitsToDouble(0xfff8000000000000L)});
            commit(table, GenericRow.of(1, BinaryMap.valueOf(keys, BinaryArray.fromPrimitiveArray(new int[] {i})),
                    BinaryString.fromString("ab")));
        }
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("w", DataTypes.VARCHAR(3), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getMap(1).size(), List.of(1));
    }

    @Test
    public void testMergeMap() throws Exception {
        FileStoreTable map = table(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()), aggregate("merge_map"));
        commit(map, GenericRow.of(1, new GenericMap(Map.of(1, 11))));
        commit(map, GenericRow.of(1, new GenericMap(Map.of(1, 33, 2, 22))));
        assertRead(map, true, row -> row.getMap(1).size(), Collections.singletonList(2));
        for (int batch = 0; batch < 5; batch++) {
            Map<Integer, Integer> entries = new HashMap<>();
            for (int i = 0; i < 10000; i++) {
                entries.put(batch * 10000 + i, 1);
            }
            commit(map, GenericRow.of(2, new GenericMap(entries)));
        }
        assertRead(map, false, row -> row.getMap(1).size(), List.of(2, 50000));
    }

    @Test
    public void partialUpdateRetractsRespectSequenceAndHistoricalDeletes() throws Exception {
        for (String group : List.of("v", "v,seq")) {
            FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", DataTypes.INT()).column("seq", DataTypes.INT()).primaryKey("id"),
                    Map.of("merge-engine", "partial-update", "fields.seq.sequence-group", group));
            for (int i = 1; i <= 4; i++) {
                commit(table, GenericRow.of(1, i, i));
            }
            commit(table, GenericRow.ofKind(RowKind.DELETE, 1, 4, 5));
            assertRead(table, group.equals("v"), row -> Arrays.asList(row.isNullAt(1), row.getInt(2)),
                    List.of(Arrays.asList(true, 5)));
        }
        for (String option : List.of("ignore-delete", "partial-update.ignore-delete")) {
            FileStoreTable table = table(DataTypes.INT(), Map.of("merge-engine", "partial-update"));
            commit(table, GenericRow.ofKind(RowKind.DELETE, 1, 41));
            table.schemaManager().commitChanges(List.of(SchemaChange.setOption(option, "true")));
            table = FileStoreTableFactory.create(table.fileIO(), table.location());
            for (int i = 0; i < 4; i++) {
                commit(table, GenericRow.of(1, null));
            }
            assertRead(table, false, row -> row.getInt(1), List.of(41));
        }
    }

    @Test
    public void partitionKeysRetainPrimaryKeySemanticsInPartialUpdate() throws Exception {
        for (boolean override : List.of(false, true)) {
            Map<String, String> options = new HashMap<>();
            options.put("merge-engine", "partial-update");
            options.put("fields.seq.sequence-group", "v");
            options.put("fields.default-aggregate-function", "sum");
            if (override) {
                options.put("fields.p.aggregate-function", "last_non_null_value");
            }
            FileStoreTable table = table(Schema.newBuilder()
                    .column("p", DataTypes.INT().notNull()).column("id", DataTypes.INT().notNull())
                    .column("seq", DataTypes.INT()).column("v", DataTypes.INT())
                    .partitionKeys("p").primaryKey("p", "id"), options);
            for (int seq = 1; seq <= 5; seq++) {
                commit(table, GenericRow.of(7, 1, seq, 1));
            }
            assertRead(table, override, row -> row.getInt(3), List.of(5));
        }
    }

    @Test
    public void overwrittenNanDoesNotAbortDecimalMerge() throws Exception {
        FileStoreTable table = table(DataTypes.DOUBLE(), Map.of());
        commit(table, GenericRow.of(1, Double.NaN));
        commit(table, GenericRow.of(1, 1.25));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.DECIMAL(3, 2), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, false, row -> row.getDecimal(1, 3, 2).toBigDecimal().toPlainString(), List.of("1.25"));
    }

    @Test
    public void mergedValueFiltersAfterSchemaChange() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            for (String engine : Arrays.asList("deduplicate", "aggregation", "partial-update")) {
                checkMergedValueFilter(format, engine, false);
                if (!"avro".equals(format) && !"deduplicate".equals(engine)) {
                    checkMergedValueFilter(format, engine, true);
                }
            }
        }
    }

    private void checkMergedValueFilter(String format, String engine, boolean mergeOnRead) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("file.format", format);
        options.put("merge-engine", engine);
        options.put("read.batch-size", "1");
        if (mergeOnRead) {
            options.put("deletion-vectors.enabled", "true");
            options.put("deletion-vectors.merge-on-read", "true");
        }
        boolean sum = "aggregation".equals(engine);
        if (sum) {
            options.put("fields.v.aggregate-function", "sum");
        }
        FileStoreTable table = table(DataTypes.INT(), options);
        commit(table, GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, null));
        table.schemaManager().commitChanges(Arrays.asList(SchemaChange.updateColumnType("v", DataTypes.BIGINT()),
                SchemaChange.addColumn("flag", DataTypes.INT())));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(table, GenericRow.of(1, 3L, 5), GenericRow.of(2, null, 6), GenericRow.of(4, 4294967297L, null));

        long updated = sum ? 13L : 3L;
        Long retained = "deduplicate".equals(engine) ? null : 20L;
        assertRead(table, true, row -> row.isNullAt(1) ? null : row.getLong(1),
                Arrays.asList(updated, retained, null, 4294967297L));
        // No input row holds the sum. Filtering either input before the merge would lose the match.
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        ReadBuilder read = table.newReadBuilder().withFilter(predicates.equal(1, updated));
        List<Integer> ids = new ArrayList<>();
        for (Split split : read.newScan().plan().splits()) {
            Assertions.assertEquals(2, ((DataSplit) split).dataFiles().size(), options.toString());
            try (RecordReader<InternalRow> reader = read.newRead().createReader(split)) {
                reader.forEachRemaining(row -> {
                    if (!row.isNullAt(1) && row.getLong(1) == updated) {
                        Assertions.assertEquals(5, row.getInt(2));
                        ids.add(row.getInt(0));
                    }
                });
            }
        }
        Assertions.assertEquals(Collections.singletonList(1), ids, options.toString());
    }

    @Test
    public void mixedFormatMergeRetainsTombstonesAndReinsertions() throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("read.batch-size", "1"));
        commit(table, GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, 30));
        for (String format : Arrays.asList("orc", "avro", "parquet")) {
            table.schemaManager().commitChanges(Collections.singletonList(
                    SchemaChange.setOption("file.format", format)));
            table = FileStoreTableFactory.create(table.fileIO(), table.location());
            if ("orc".equals(format)) {
                commit(table, GenericRow.ofKind(RowKind.DELETE, 1, 10), GenericRow.of(2, null));
                assertRead(table, true, row -> row.getInt(0), Arrays.asList(2, 3));
            } else if ("avro".equals(format)) {
                commit(table, GenericRow.of(1, 11), GenericRow.ofKind(RowKind.DELETE, 3, 30));
                assertRead(table, true, row -> row.isNullAt(1) ? null : row.getInt(1), Arrays.asList(11, null));
            } else {
                commit(table, GenericRow.of(2, 22), GenericRow.of(3, 33));
                assertRead(table, true, row -> row.getInt(1), Arrays.asList(11, 22, 33));
            }
        }
        DataSplit split = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertEquals(4, split.dataFiles().size());
        Assertions.assertEquals(Arrays.asList("avro", "orc", "parquet", "parquet"),
                split.dataFiles().stream().map(file -> file.fileFormat()).sorted().toList());
        // A fifth run must preserve the same rows on the Rust path.
        commit(table, GenericRow.of(1, 11));
        assertRead(table, true, row -> row.getInt(1), Arrays.asList(11, 22, 33));
    }

    @Test
    public void droppedAndRecreatedNameDoesNotExposeOldValues() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            FileStoreTable table = table(DataTypes.INT(), Map.of("file.format", format));
            commit(table, GenericRow.of(1, 41), GenericRow.of(2, 42));
            int originalId = table.rowType().getFields().get(1).id();
            table.schemaManager().commitChanges(Collections.singletonList(SchemaChange.dropColumn("v")));
            table.schemaManager().commitChanges(Collections.singletonList(SchemaChange.addColumn("v", DataTypes.INT())));
            table = FileStoreTableFactory.create(table.fileIO(), table.location());
            Assertions.assertNotEquals(originalId, table.rowType().getFields().get(1).id());
            commit(table, GenericRow.of(2, 22), GenericRow.of(3, 33));
            assertRead(table, true, row -> row.isNullAt(1) ? null : row.getInt(1), Arrays.asList(null, 22, 33));
        }
    }

    @Test
    public void testPartialUpdateBeforeIsNotDelete() throws Exception {
        FileStoreTable table = table(DataTypes.INT(), Map.of("merge-engine", "partial-update",
                "partial-update.remove-record-on-delete", "true"));
        for (int i = 1; i <= 4; i++) {
            commit(table, GenericRow.of(1, i));
        }
        commit(table, GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 4));
        assertRead(table, false, row -> row.getInt(1), List.of(4));
    }

    @Test
    public void filterSkipsMalformedTextAfterPredicateColumnWidens() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                .column("v", DataTypes.STRING()), Map.of("bucket", "-1"));
        commit(table, GenericRow.of(1, BinaryString.fromString("42")),
                GenericRow.of(2, BinaryString.fromString("4x")), GenericRow.of(3, BinaryString.fromString("90")));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("id", DataTypes.BIGINT()),
                SchemaChange.updateColumnType("v", DataTypes.INT(), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        ReadBuilder builder = table.newReadBuilder().withFilter(new PredicateBuilder(table.rowType()).equal(0, 1L));
        PaimonRustReaderCapabilities capabilities = new PaimonRustReaderCapabilities(table);
        List<Integer> values = new ArrayList<>();
        for (Split split : builder.newScan().plan().splits()) {
            Assertions.assertFalse(capabilities.canRead((DataSplit) split));
            try (RecordReader<InternalRow> reader = builder.newRead().executeFilter().createReader(split)) {
                reader.forEachRemaining(row -> values.add(row.getInt(1)));
            }
        }
        Assertions.assertEquals(List.of(42), values);
    }

    @Test
    public void testOverwrittenInvalidTextDoesNotFailMerge() throws Exception {
        FileStoreTable table = table(DataTypes.STRING(), Map.of());
        commit(table, GenericRow.of(1, BinaryString.fromString("bad")));
        commit(table, GenericRow.of(1, BinaryString.fromString("42")));
        table.schemaManager().commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.INT(), true)));
        table = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(table, false, row -> row.getInt(1), List.of(42));
    }

    @Test
    public void testSequenceNamesMustResolveExactly() throws Exception {
        for (boolean partial : List.of(true, false)) {
            String name = partial ? " seq" : "\u00a0seq";
            Map<String, String> options = partial
                    ? Map.of("merge-engine", "partial-update", "fields." + name + ".sequence-group", "v")
                    : Map.of("sequence.field", name);
            FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", DataTypes.INT()).column(name, DataTypes.INT())
                    .column("seq", DataTypes.INT()).primaryKey("id"), options);
            for (int i = 1; i <= 5; i++) {
                commit(table, GenericRow.of(1, 10 * i, i, 6 - i));
            }
            assertRead(table, false, row -> row.getInt(1), List.of(50));
        }
    }

    @Test
    public void partialUpdateMatchesSdkAcrossDeleteAndReinsert() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("a", DataTypes.INT()).column("b", DataTypes.INT()).primaryKey("id"),
                Map.of("merge-engine", "partial-update", "partial-update.remove-record-on-delete", "true"));
        commit(table, GenericRow.of(1, 11, 12), GenericRow.of(2, 21, 22));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, 11, 12), GenericRow.of(2, null, 23));
        assertRead(table, true, row -> row.getInt(0), Collections.singletonList(2));
        // In an uncompacted partial-update merge, the delete hides the row but the next
        // non-null update to b still inherits a from the earlier value in the same merge.
        commit(table, GenericRow.of(1, null, 13));
        assertRead(table, true, row -> Arrays.asList(row.getInt(0), row.getInt(1),
                row.getInt(2)), Arrays.asList(Arrays.asList(1, 11, 13), Arrays.asList(2, 21, 23)));
    }

    @Test
    public void signedZeroSurvivesActualFilePlanning() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT())
                    .column("d", DataTypes.DOUBLE()), Map.of("file.format", format, "bucket", "-1"));
            commit(table, GenericRow.of(1, -0.0d));
            commit(table, GenericRow.of(2, 0.0d));
            PaimonPredicateConverter converter = new PaimonPredicateConverter(table.rowType());
            for (double zero : new double[] {-0.0d, 0.0d}) {
                ConnectorComparison filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("d", ConnectorType.of("DOUBLE")), ConnectorLiteral.ofDouble(zero));
                ReadBuilder builder = table.newReadBuilder().withFilter(converter.convert(filter));
                List<Integer> ids = new ArrayList<>();
                int files = 0;
                for (Split split : builder.newScan().plan().splits()) {
                    files += ((DataSplit) split).dataFiles().size();
                    try (RecordReader<InternalRow> reader = builder.newRead().createReader(split)) {
                        reader.forEachRemaining(row -> {
                            if (row.getDouble(1) == zero) {
                                ids.add(row.getInt(0));
                            }
                        });
                    }
                }
                Collections.sort(ids);
                Assertions.assertEquals(2, files, format);
                Assertions.assertEquals(Arrays.asList(1, 2), ids, format);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    public void nestedSequenceNullOrdering(boolean array, boolean descending) throws Exception {
        DataType type = array ? DataTypes.ARRAY(DataTypes.INT())
                : DataTypes.ROW(DataTypes.FIELD(3, "a", DataTypes.INT()));
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).column("seq", type).primaryKey("id"),
                Map.of("sequence.field", "seq", "sequence.field.sort-order", descending ? "descending" : "ascending"));
        for (int i = 0; i < 5; i++) {
            Integer child = i == 0 ? null : i;
            commit(table, GenericRow.of(1, i, array ? new GenericArray(new Object[] {child}) : GenericRow.of(child)));
        }
        assertRead(table, !descending, row -> row.getInt(1), List.of(descending ? 0 : 4));
    }

    @Test
    public void distinctRowCollectionPreservesNullElements() throws Exception {
        FileStoreTable table = table(DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))),
                Map.of("merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                        "fields.v.distinct", "true"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null})));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)})));
        // Java cannot serve as a reference for this input. The SQL matrix checks the actual Rust result.
        PaimonRustReaderCapabilities capabilities = new PaimonRustReaderCapabilities(table);
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertTrue(capabilities.canRead((DataSplit) splits.get(0)));
    }

    @Test
    public void distinctRowCollectionUsesEqualityAcrossRetractions() throws Exception {
        for (boolean limited : List.of(false, true)) {
            Map<String, String> options = new HashMap<>(Map.of("merge-engine", "aggregation",
                    "fields.default-aggregate-function", "collect", "fields.v.distinct", "true",
                    "aggregation.remove-record-on-delete", "false"));
            if (limited) {
                options.put("fields.v.count-limit", "1");
            }
            FileStoreTable table = table(DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.DOUBLE()))),
                    options);
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {null})));
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7.0)})));
            PaimonRustReaderCapabilities capabilities = new PaimonRustReaderCapabilities(table);
            for (boolean retract : List.of(false, true)) {
                if (retract) {
                    commit(table, GenericRow.ofKind(RowKind.DELETE, 1,
                            new GenericArray(new Object[] {GenericRow.of(7.0)})));
                }
                List<Split> splits = table.newReadBuilder().newScan().plan().splits();
                Assertions.assertEquals(1, splits.size());
                Assertions.assertTrue(capabilities.canRead((DataSplit) splits.get(0)));
            }
            Assertions.assertEquals(table.schema().options(), scanSchema(table).options());
        }
    }

    @Test
    public void sequenceFieldDoesNotInheritCollectOnRetraction() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("seq", DataTypes.INT()).primaryKey("id"), Map.of(
                        "merge-engine", "aggregation", "sequence.field", "seq",
                        "fields.default-aggregate-function", "collect", "fields.v.distinct", "true",
                        "aggregation.remove-record-on-delete", "false"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}), 1));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}), 2));
        commit(table, GenericRow.ofKind(RowKind.DELETE, 1, new GenericArray(new Object[0]), 3));
        // Falling back to Java would dereference the first null element during distinct comparison.
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead((DataSplit) splits.get(0)));
    }

    @Test
    public void ordinaryCollectLimitDoesNotForceNullableRowsThroughJava() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.ARRAY(DataTypes.INT())).primaryKey("id"), Map.of(
                        "merge-engine", "aggregation", "fields.default-aggregate-function", "collect",
                        "fields.v.distinct", "true", "fields.w.count-limit", "1"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}), new GenericArray(new int[] {1})));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}),
                new GenericArray(new int[] {2})));
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead((DataSplit) splits.get(0)));
        TableSchema scan = scanSchema(table);
        Assertions.assertEquals(table.schema().options(), scan.options());
        Assertions.assertEquals("1", table.schema().options().get("fields.w.count-limit"));
    }

    @Test
    public void ignoredFloatingRetractionAllowsDistinctRows() throws Exception {
        for (boolean ignore : List.of(false, true)) {
            FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                    .column("w", DataTypes.DOUBLE()).primaryKey("id"), Map.of(
                            "merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                            "fields.v.distinct", "true", "fields.w.aggregate-function", "sum",
                            "fields.w.ignore-retract", Boolean.toString(ignore),
                            "aggregation.remove-record-on-delete", "false"));
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}), 1.0));
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}), 2.0));
            commit(table, GenericRow.ofKind(RowKind.DELETE, 1, new GenericArray(new Object[0]), 3.0));
            PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(table);
            DataSplit small = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
            Assertions.assertEquals(3, small.dataFiles().size());
            Assertions.assertTrue(reader.canRead(small));
            // Only the expanded range requires a proven compatible retraction. Keep the
            // same three overlapping files and add two keys outside their range.
            for (int id : List.of(2, 3)) {
                commit(table, GenericRow.of(id, new GenericArray(new Object[0]), 0.0));
            }
            List<Split> splits = table.newReadBuilder().newScan().plan().splits();
            Assertions.assertEquals(1, splits.size());
            DataSplit expanded = (DataSplit) splits.get(0);
            Assertions.assertEquals(5, expanded.dataFiles().size());
            Assertions.assertEquals(ignore, reader.canRead(expanded));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"default", "first_non_null_value", "first_not_null_value", "last_non_null_value"})
    public void nonNullReducersRetainRequiredChildrenOnFullInserts(String function) throws Exception {
        Map<String, String> options = new HashMap<>(Map.of(
                "merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                "fields.v.distinct", "true", "aggregation.remove-record-on-delete", "false"));
        if (!"default".equals(function)) {
            options.put("fields.w.aggregate-function", function);
        }
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.ARRAY(DataTypes.INT().notNull()).notNull()).primaryKey("id"), options);
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}), new GenericArray(new int[] {1})));
        DataSplit first = (DataSplit) table.newReadBuilder().newScan().plan().splits().get(0);
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead(first));
        table.schemaManager().commitChanges(List.of(SchemaChange.addColumn("extra", DataTypes.INT())));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(evolved, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}),
                new GenericArray(new int[] {2}), null));
        // An unrelated column addition cannot change the source of w. A Java merge would
        // compare the null ROW in the old file with the non-null ROW in the new file.
        List<Split> splits = evolved.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        DataSplit split = (DataSplit) splits.get(0);
        Assertions.assertEquals(List.of(0L, 1L), split.dataFiles().stream().map(f -> f.schemaId()).sorted().toList());
        Assertions.assertTrue(new PaimonRustReaderCapabilities(evolved).canRead(split));

        // Relaxing the parent constraint leaves both historical files fully populated.
        evolved.schemaManager().commitChanges(List.of(SchemaChange.updateColumnNullability("w", true)));
        FileStoreTable relaxed = FileStoreTableFactory.create(table.fileIO(), table.location());
        PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(relaxed);
        Assertions.assertTrue(reader.canRead(split));
        // Exercise new admissions with enough disjoint files to exceed the four-file limit.
        for (int id : List.of(3, 4)) {
            commit(relaxed, GenericRow.of(id, new GenericArray(new Object[0]), null, null));
        }
        commit(relaxed, GenericRow.of(2, new GenericArray(new Object[0]), null, null));
        List<Split> updated = relaxed.newReadBuilder().newScan().plan().splits();
        // The new nullable row is alone in its key range and bypasses reduction.
        Assertions.assertEquals(1, updated.size());
        Assertions.assertEquals(5, ((DataSplit) updated.get(0)).dataFiles().size());
        Assertions.assertTrue(reader.canRead((DataSplit) updated.get(0)));
        commit(relaxed, GenericRow.of(2, new GenericArray(new Object[0]), null, null));
        updated = relaxed.newReadBuilder().newScan().plan().splits();
        Assertions.assertTrue(updated.stream().anyMatch(part -> !reader.canRead((DataSplit) part)));
    }

    @Test
    public void requiredVectorElementsHaveTheSameArrowTypeInNullAndDecodedVectors() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.VECTOR(2, DataTypes.FLOAT().notNull())).primaryKey("id"), Map.of(
                        "merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                        "fields.v.distinct", "true"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}),
                BinaryVector.fromPrimitiveArray(new float[] {1, 10})),
                GenericRow.of(2, new GenericArray(new Object[0]), null));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}),
                BinaryVector.fromPrimitiveArray(new float[] {2, 20})),
                GenericRow.of(2, new GenericArray(new Object[0]), null));
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead((DataSplit) splits.get(0)));
    }

    @Test
    public void requiredMapKeysHaveTheSameArrowTypeInNullAndDecodedMaps() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT())).primaryKey("id"), Map.of(
                        "merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                        "fields.v.distinct", "true"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}), new GenericMap(Map.of(1, 10))),
                GenericRow.of(2, new GenericArray(new Object[0]), null));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}),
                new GenericMap(Map.of(2, 20))),
                GenericRow.of(2, new GenericArray(new Object[0]), null));
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        Assertions.assertTrue(new PaimonRustReaderCapabilities(table).canRead((DataSplit) splits.get(0)));
    }

    @ParameterizedTest
    @CsvSource({"first_value,false,false", "last_value,false,false", "primary-key,false,true",
            "primary-key,true,false"})
    public void requiredChildrenUseDecodedCells(String function, boolean ignore, boolean supportsRetract)
            throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()))))
                .column("w", DataTypes.ARRAY(DataTypes.INT().notNull())).primaryKey("id"), Map.of(
                        "merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                        "fields.v.distinct", "true", "fields.w.aggregate-function", function,
                        "fields.w.ignore-retract", Boolean.toString(ignore),
                        "aggregation.remove-record-on-delete", "false"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {null}), new GenericArray(new int[] {1})),
                GenericRow.of(2, new GenericArray(new Object[0]), null));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(7)}),
                new GenericArray(new int[] {2})), GenericRow.of(2, new GenericArray(new Object[0]), null));
        PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(table);
        // Disjoint files increase fan-in without changing which rows can reach the reducer.
        for (int id : List.of(4, 5, 6)) {
            commit(table, GenericRow.of(id, new GenericArray(new Object[0]), null));
        }
        for (boolean retract : List.of(false, true)) {
            if (retract) {
                // A lone delete in another key range does not retract any aggregate value.
                commit(table, GenericRow.ofKind(RowKind.DELETE, 3, new GenericArray(new Object[0]), null));
                List<Split> disjoint = table.newReadBuilder().newScan().plan().splits();
                Assertions.assertEquals(1, disjoint.size());
                Assertions.assertTrue(reader.canRead((DataSplit) disjoint.get(0)));
                commit(table, GenericRow.ofKind(RowKind.DELETE, 1,
                        new GenericArray(new Object[] {GenericRow.of(7)}), new GenericArray(new int[] {2})));
            }
            List<Split> splits = table.newReadBuilder().newScan().plan().splits();
            Assertions.assertEquals(1, splits.size());
            DataSplit expanded = (DataSplit) splits.get(0);
            Assertions.assertEquals(retract ? 7 : 5, expanded.dataFiles().size());
            Assertions.assertEquals(!retract || supportsRetract, reader.canRead(expanded));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void avroReadsPhysicalFieldNamesBeforeProjection(boolean nested) throws Exception {
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).primaryKey("id");
        if (nested) {
            schema.column("extra", DataTypes.ROW(DataTypes.FIELD(3, "café", DataTypes.INT())));
        } else {
            schema.column("café", DataTypes.INT());
        }
        FileStoreTable table = table(schema, Map.of("file.format", "avro", "merge-engine", "aggregation",
                "fields.v.aggregate-function", "sum"));
        for (int i = 0; i < 5; i++) {
            commit(table, GenericRow.of(1, 1, nested ? GenericRow.of(0) : 0));
        }
        assertRead(table, false, row -> row.getInt(1), List.of(5));
        table.schemaManager().commitChanges(List.of(SchemaChange.dropColumn(nested ? "extra" : "café")));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertRead(evolved, false, row -> row.getInt(1), List.of(5));
    }

    @Test
    public void nestedSequenceKeepsHiddenOrderingFieldsAcrossWidening() throws Exception {
        DataType seq = DataTypes.ROW(
                DataTypes.FIELD(3, "a", DataTypes.INT()), DataTypes.FIELD(4, "b", DataTypes.DOUBLE()));
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).column("seq", seq).primaryKey("id"),
                Map.of("merge-engine", "aggregation", "fields.v.aggregate-function", "last_value",
                        "sequence.field", "seq"));
        commit(table, GenericRow.of(1, 10, GenericRow.of(2, 1.0)));
        table.schemaManager().commitChanges(List.of(
                SchemaChange.updateColumnType(new String[] {"seq", "a"}, DataTypes.BIGINT(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(evolved, GenericRow.of(1, 20, GenericRow.of(1L, 2.0)));
        assertRead(evolved, true, row -> row.getInt(1), List.of(10));
        for (int i = 0; i < 3; i++) {
            commit(evolved, GenericRow.of(1, 30, GenericRow.of(0L, 3.0)));
        }
        assertRead(evolved, false, row -> row.getInt(1), List.of(10));
    }

    @Test
    public void nestedCollectionKeepsDistinctElementsAcrossWidening() throws Exception {
        DataType element = DataTypes.ROW(
                DataTypes.FIELD(2, "a", DataTypes.INT()), DataTypes.FIELD(3, "b", DataTypes.INT()));
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.ARRAY(element)).column("seq", DataTypes.DOUBLE()).primaryKey("id"),
                Map.of("merge-engine", "aggregation", "fields.v.aggregate-function", "collect",
                        "fields.v.distinct", "true", "sequence.field", "seq"));
        commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(1, 9)}), 1.0));
        table.schemaManager().commitChanges(List.of(
                SchemaChange.updateColumnType(new String[] {"v", "element", "a"}, DataTypes.BIGINT(), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(table.fileIO(), table.location());
        commit(evolved, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(2L, 9)}), 2.0));
        assertRead(evolved, true, row -> row.getArray(1).size(), List.of(2));
    }

    @Test
    public void floatingKeyUsesJavaEqualityForDifferentNanBits() throws Exception {
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.DOUBLE().notNull())
                .column("v", DataTypes.INT()).primaryKey("id"), Map.of("file.format", "avro"));
        for (int i = 1; i <= 5; i++) {
            commit(table, GenericRow.of(i == 5 ? Double.longBitsToDouble(0xfff8000000000000L) : Double.NaN, i));
        }
        assertRead(table, false, row -> row.getInt(1), List.of(5));
    }

    @ParameterizedTest
    @CsvSource({"double,false", "double,true", "map,false", "map,true", "int,false", "int,true"})
    public void mergeOrderingMatchesJava(String kind, boolean grouped) throws Exception {
        DataType type = switch (kind) {
            case "double" -> DataTypes.DOUBLE();
            case "map" -> DataTypes.MAP(DataTypes.INT(), DataTypes.INT());
            default -> DataTypes.INT();
        };
        Map<String, String> options = new HashMap<>();
        options.put("file.format", "double".equals(kind) ? "avro" : "parquet");
        if (grouped) {
            options.put("merge-engine", "partial-update");
            options.put("fields.seq.sequence-group", "v");
        } else {
            options.put("sequence.field", "seq");
        }
        FileStoreTable table = table(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).column("seq", type).primaryKey("id"), options);
        for (int i = 1; i <= 5; i++) {
            Object seq = switch (kind) {
                case "double" -> i == 5 ? Double.longBitsToDouble(0xfff8000000000000L) : (double) i;
                case "map" -> new GenericMap(i == 5 ? Map.of(1, 2, 2, 3) : Map.of(i == 4 ? 10 : 0, 1));
                default -> i;
            };
            commit(table, GenericRow.of(1, i, seq));
        }
        assertRead(table, "int".equals(kind), row -> row.getInt(1), List.of(5));
    }

    @ParameterizedTest
    @CsvSource({"true,aggregation", "false,aggregation", "true,partial-update", "false,partial-update"})
    public void mixedNullAndNonNullArrayGroups(boolean required, String engine) throws Exception {
        DataType value = DataTypes.ARRAY(required ? DataTypes.INT().notNull() : DataTypes.INT());
        FileStoreTable table = table(value, Map.of("merge-engine", engine));
        for (int i = 0; i < 5; i++) {
            commit(table, GenericRow.of(1, null), GenericRow.of(2, new GenericArray(new int[] {42})));
        }
        assertRead(table, !required, row -> row.isNullAt(1) ? null : row.getArray(1).getInt(0),
                Arrays.asList(null, 42));
    }

    @Test
    public void persistedNestedUpdatesRespectKeysAndNullReplacement() throws Exception {
        DataType type = DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(2, "k", DataTypes.INT()),
                DataTypes.FIELD(3, "x", DataTypes.INT()), DataTypes.FIELD(4, "y", DataTypes.INT())));
        for (String function : Arrays.asList("nested_update", "nested_partial_update")) {
            Map<String, String> options = new HashMap<>(aggregate(function));
            options.put("fields.v.nested-key", "k");
            FileStoreTable table = table(type, options);
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(1, 10, 20)})));
            commit(table, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(1, null, 30)})));
            Integer expected = function.equals("nested_update") ? null : 10;
            assertRead(table, false, row -> {
                Assertions.assertEquals(1, row.getArray(1).size());
                InternalRow value = row.getArray(1).getRow(0, 3);
                return Arrays.asList(value.getInt(0), value.isNullAt(1) ? null : value.getInt(1), value.getInt(2));
            }, Collections.singletonList(Arrays.asList(1, expected, 30)));
        }
    }

    @Test
    public void persistedMapUsesNamedTimestampInsteadOfCommitOrder() throws Exception {
        DataType value = DataTypes.ROW(DataTypes.FIELD(2, "ts", DataTypes.STRING()),
                DataTypes.FIELD(3, "x", DataTypes.INT()));
        Map<String, String> options = new HashMap<>(aggregate("merge_map_with_keytime"));
        options.put("fields.v.ts-field", "ts");
        FileStoreTable table = table(DataTypes.MAP(DataTypes.INT(), value), options);
        // U+E000 sorts after U+10000 in Java's UTF-16 order, before it in UTF-8 order.
        String first = Character.toString(0xE000);
        String second = Character.toString(0x10000);
        commit(table, GenericRow.of(1, new GenericMap(Map.of(1,
                GenericRow.of(BinaryString.fromString(first), 1)))));
        commit(table, GenericRow.of(1, new GenericMap(Map.of(1,
                GenericRow.of(BinaryString.fromString(second), 2)))));
        assertRead(table, false, row -> {
            InternalRow winner = row.getMap(1).valueArray().getRow(0, 2);
            return winner.getString(0) + ":" + winner.getInt(1);
        }, Collections.singletonList(first + ":1"));
    }

    @Test
    public void persistedListAggregationPreservesDelimiterAndOrder() throws Exception {
        Map<String, String> options = new HashMap<>(aggregate("listagg"));
        options.put("fields.v.list-agg-delimiter", "::");
        FileStoreTable table = table(DataTypes.STRING(), options);
        for (String value : Arrays.asList("aaa", "bbb", "aaa")) {
            commit(table, GenericRow.of(1, BinaryString.fromString(value)));
        }
        assertRead(table, true, row -> row.getString(1).toString(), Collections.singletonList("aaa::bbb::aaa"));
    }

    @Test
    public void persistedBinaryAggregateUnions() throws Exception {
        // Four consecutive values make Java switch from an array to a run container.
        assertBinaryUnion("rbm32", RoaringBitmap32.bitmapOf(1, 2).serialize(),
                RoaringBitmap32.bitmapOf(3, 4).serialize(), RoaringBitmap32.bitmapOf(1, 2, 3, 4).serialize());
        assertBinaryUnion("rbm64", RoaringBitmap64.bitmapOf(1L, 2L).serialize(),
                RoaringBitmap64.bitmapOf(2L, 3L).serialize(), RoaringBitmap64.bitmapOf(1L, 2L, 3L).serialize());
        // Use mixed HLL precisions (12 then 10) and a v4 compressed Theta sketch of {1, 2}.
        byte[] left = HllSketchUtil.sketchOf(1);
        byte[] right = java.util.HexFormat.of().parseHex("0201070a03080100862ff90d");
        assertBinaryUnion("hll_sketch", left, right, HllSketchUtil.union(left, right));
        left = java.util.HexFormat.of().parseHex("0104033d011acc93022d0c35ee5befc8ae3efa70d1dfa7ab80");
        right = ThetaSketch.sketchOf(2, 3);
        assertBinaryUnion("theta_sketch", left, right, ThetaSketch.union(left, right));
    }

    private void assertBinaryUnion(String function, byte[] left, byte[] right, byte[] expected)
            throws Exception {
        FileStoreTable table = table(DataTypes.BYTES(), aggregate(function));
        commit(table, GenericRow.of(1, left));
        commit(table, GenericRow.of(1, right));
        assertRead(table, false, row -> {
            Assertions.assertArrayEquals(expected, row.getBinary(1), function);
            return row.getInt(0);
        }, Collections.singletonList(1));
    }

    @Test
    public void testPersistedBooleanAndUnsignedBinaryOrdering() throws Exception {
        FileStoreTable bool = table(DataTypes.BOOLEAN(), aggregate("min"));
        commit(bool, GenericRow.of(1, true));
        commit(bool, GenericRow.of(1, false));
        assertRead(bool, true, row -> row.getBoolean(1), Collections.singletonList(false));
        FileStoreTable binary = table(DataTypes.BYTES(), aggregate("max"));
        commit(binary, GenericRow.of(1, new byte[] {127}));
        commit(binary, GenericRow.of(1, new byte[] {-1}));
        assertRead(binary, true, row -> row.getBinary(1)[0], Collections.singletonList((byte) -1));
    }

    @Test
    public void testPersistedZeroAndSparseOutputMerge() throws Exception {
        for (boolean survivor : new boolean[] {false, true}) {
            FileStoreTable table = table(DataTypes.INT(), Collections.emptyMap());
            List<GenericRow> inserts = new ArrayList<>();
            List<GenericRow> deletes = new ArrayList<>();
            for (int i = 0; i < 2048; i++) {
                inserts.add(GenericRow.of(i, i));
                deletes.add(GenericRow.ofKind(RowKind.DELETE, i, i));
            }
            if (survivor) {
                // A pending live row pins the input batches until the reader flushes it.
                inserts.add(GenericRow.of(-1, -1));
                inserts.add(GenericRow.of(2048, 2048));
            }
            commit(table, inserts.toArray(new GenericRow[0]));
            commit(table, deletes.toArray(new GenericRow[0]));
            assertRead(table, false, row -> row.getInt(1), survivor
                    ? Arrays.asList(-1, 2048) : Collections.emptyList());
        }
    }

    private static TableSchema scanSchema(FileStoreTable table) {
        return JsonSerdeUtil.fromJson(PaimonTableDescriptor.describeForScan(
                table, "db", "events", Map.of()).getSchemaJson(), TableSchema.class);
    }

    private static Map<String, String> aggregate(String function) {
        return ImmutableMap.of("merge-engine", "aggregation", "fields.v.aggregate-function", function);
    }

    private FileStoreTable table(DataType type, Map<String, String> options) throws Exception {
        return table(Schema.newBuilder().column("id", DataTypes.INT().notNull()).column("v", type)
                .primaryKey("id"), options);
    }

    private FileStoreTable table(Schema.Builder schema, Map<String, String> options) throws Exception {
        Path path = new Path(Files.createTempDirectory(temporaryFolder, "table").toUri());
        LocalFileIO fileIO = LocalFileIO.create();
        schema.option("bucket", "1").option("write-only", "true")
                .option("file.format", "parquet").option("deletion-vectors.enabled", "false")
                .option("read.batch-size", "16").option("scan.manifest.parallelism", "1");
        options.forEach(schema::option);
        new FileSystemSchemaManager(fileIO, path).createTable(schema.build());
        return FileStoreTableFactory.create(fileIO, path);
    }

    private static void commit(FileStoreTable table, GenericRow... rows) throws Exception {
        // Separate writers force persisted, uncompacted inputs instead of a write-time reduction.
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static void assertReadOverflows(FileStoreTable table) {
        // Paimon 2.1 checks integer sum/product overflow when explicitly enabled per field.
        ArithmeticException overflow = Assertions.assertThrows(ArithmeticException.class,
                () -> assertRead(table, true, row -> row.getInt(0), Collections.emptyList()));
        Assertions.assertTrue(overflow.getMessage().contains("overflow"));
    }

    private static <T> void assertRead(FileStoreTable table, boolean rustExpected,
            Function<InternalRow, T> extract, List<T> expected) throws Exception {
        ReadBuilder builder = table.newReadBuilder();
        List<Split> splits = builder.newScan().plan().splits();
        Assertions.assertFalse(splits.isEmpty(), "Persisted files must reach scan planning");
        PaimonRustReaderCapabilities capabilities = new PaimonRustReaderCapabilities(table);
        List<T> actual = new ArrayList<>();
        for (Split split : splits) {
            Assertions.assertEquals(rustExpected, capabilities.canRead((DataSplit) split),
                    "reader eligibility for persisted input");
            try (RecordReader<InternalRow> reader = builder.newRead().createReader(split)) {
                reader.forEachRemaining(row -> actual.add(extract.apply(row)));
            }
        }
        Assertions.assertEquals(expected, actual);
    }
}
