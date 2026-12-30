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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class PaimonRustReaderEvolutionTest {
    @TempDir
    java.nio.file.Path temporaryFolder;

    @Test
    public void testTimestampEvolutionIntoNanosecondRangeFallback() throws Exception {
        for (int oldPrecision : new int[] {0, 3, 6}) {
            for (int newPrecision : new int[] {7, 8, 9}) {
                assertNestedEvolution(DataTypes.TIMESTAMP(oldPrecision), DataTypes.TIMESTAMP(newPrecision), false);
                assertNestedEvolution(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(oldPrecision),
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(newPrecision), false);
            }
        }
        assertNestedEvolution(DataTypes.TIMESTAMP(7), DataTypes.TIMESTAMP(9), false);
    }

    @Test
    public void testTimestampToDate() throws Exception {
        assertNestedEvolution(DataTypes.TIMESTAMP(3), DataTypes.DATE(), true);
        assertNestedEvolution(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), DataTypes.DATE(), false);
    }

    @Test
    public void testTimestampZoneChange() throws Exception {
        assertNestedEvolution(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), false);
        assertNestedEvolution(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), DataTypes.TIMESTAMP(3), false);
    }

    @Test
    public void testTimeToTimestampFallback() throws Exception {
        assertNestedEvolution(DataTypes.TIME(3), DataTypes.TIMESTAMP(3), false);
        assertNestedEvolution(DataTypes.TIME(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), false);
    }

    @Test
    public void testFormattedString() throws Exception {
        for (DataType source : Arrays.asList(DataTypes.FLOAT(), DataTypes.DOUBLE(), DataTypes.TIME(3),
                DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))) {
            assertPadding(source, DataTypes.CHAR(30), !source.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE));
            for (DataType target : Arrays.asList(DataTypes.STRING(), DataTypes.VARCHAR(30))) {
                assertNestedEvolution(source, target, !source.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE));
            }
        }
    }

    @Test
    public void testFixedWidthEvolution() throws Exception {
        assertPadding(DataTypes.INT(), DataTypes.CHAR(3), true);
        assertPadding(DataTypes.CHAR(3), DataTypes.CHAR(10), true);
        assertPadding(DataTypes.BYTES(), DataTypes.BINARY(8), true);
    }

    private void assertPadding(DataType source, DataType target, boolean scalar) throws Exception {
        Assertions.assertEquals(scalar, canRead(source, target));
        DataType oldRow = DataTypes.ROW(DataTypes.FIELD(2, "a", source));
        DataType newRow = DataTypes.ROW(DataTypes.FIELD(2, "a", target));
        Assertions.assertEquals(scalar, canRead(oldRow, newRow));
        Assertions.assertFalse(canRead(DataTypes.ARRAY(source), DataTypes.ARRAY(target)));
        Assertions.assertFalse(canRead(DataTypes.ARRAY(oldRow), DataTypes.ARRAY(newRow)));
        Assertions.assertFalse(canRead(DataTypes.MAP(source, DataTypes.INT()), DataTypes.MAP(target, DataTypes.INT())));
        Assertions.assertFalse(canRead(DataTypes.MAP(DataTypes.INT(), source), DataTypes.MAP(DataTypes.INT(), target)));
        Assertions.assertTrue(canRead(DataTypes.ARRAY(newRow), DataTypes.ARRAY(newRow)));
    }

    @Test
    public void testConstructedString() throws Exception {
        for (DataType source : Arrays.asList(DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT())),
                DataTypes.ARRAY(DataTypes.INT()), DataTypes.MAP(DataTypes.INT(), DataTypes.STRING()))) {
            assertNestedEvolution(source, DataTypes.STRING(), true);
        }
    }

    @Test
    public void testNestedFormattingRequiresCompatibleLeaves() throws Exception {
        for (DataType leaf : List.of(DataTypes.BYTES(), DataTypes.BINARY(4), DataTypes.VECTOR(2, DataTypes.FLOAT()),
                DataTypes.MULTISET(DataTypes.INT()), DataTypes.VARIANT(),
                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))) {
            DataType row = DataTypes.ROW(DataTypes.FIELD(2, "child", leaf));
            for (DataType nested : List.of(row, DataTypes.ARRAY(row), DataTypes.MAP(leaf, DataTypes.INT()),
                    DataTypes.MAP(DataTypes.STRING(), DataTypes.ARRAY(row)))) {
                assertNestedEvolution(nested, DataTypes.STRING(), false);
            }
        }
    }

    @Test
    public void testJavaOnlyConversionsAlsoRequireFallbackInsideCollections() throws Exception {
        assertNestedEvolution(DataTypes.BOOLEAN(), DataTypes.DECIMAL(10, 2), false);
        for (DataType ts : List.of(DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))) {
            assertNestedEvolution(ts, DataTypes.INT(), false);
            assertNestedEvolution(ts, DataTypes.BIGINT(), true);
        }
        for (DataType text : List.of(DataTypes.CHAR(8), DataTypes.VARCHAR(12), DataTypes.STRING())) {
            assertNestedEvolution(text, DataTypes.TIME(3), false);
            assertNestedEvolution(DataTypes.BINARY(8), text, false);
            assertNestedEvolution(DataTypes.BYTES(), text, false);
            assertNestedEvolution(text, DataTypes.BYTES(), true);
        }
        // String parsers exist in Java, but these are not supported schema changes.
        assertNestedEvolution(DataTypes.STRING(), DataTypes.ARRAY(DataTypes.INT()), false);
        assertNestedEvolution(DataTypes.STRING(), DataTypes.MAP(DataTypes.INT(), DataTypes.INT()), false);
    }

    @Test
    public void testScalarCastCompatibility() throws Exception {
        assertNestedEvolution(DataTypes.STRING(), DataTypes.TIME(3), false);
        assertNestedEvolution(DataTypes.TIMESTAMP(9), DataTypes.TIMESTAMP(3), false);
        Assertions.assertFalse(canRead(DataTypes.ARRAY(DataTypes.TIMESTAMP(9)), DataTypes.STRING()));
        assertNestedEvolution(DataTypes.BYTES(), DataTypes.TIMESTAMP(3), false);
        assertNestedEvolution(DataTypes.STRING(), DataTypes.BOOLEAN(), false);
        assertNestedEvolution(DataTypes.BOOLEAN(), DataTypes.INT(), true);
        assertNestedEvolution(DataTypes.BIGINT(), DataTypes.BOOLEAN(), true);
        assertNestedEvolution(DataTypes.DATE(), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), false);
        assertNestedEvolution(DataTypes.TIMESTAMP(6), DataTypes.TIMESTAMP(3), true);
        assertNestedEvolution(DataTypes.VARCHAR(10), DataTypes.VARCHAR(3), true);
    }

    @Test
    public void testSafeEvolutionControls() throws Exception {
        DataType[][] pairs = {
                {DataTypes.TINYINT(), DataTypes.SMALLINT()},
                {DataTypes.INT(), DataTypes.BIGINT()},
                {DataTypes.INT(), DataTypes.DOUBLE()},
                {DataTypes.INT(), DataTypes.DECIMAL(12, 2)},
                {DataTypes.FLOAT(), DataTypes.DOUBLE()},
                {DataTypes.DECIMAL(10, 3), DataTypes.DECIMAL(10, 2)},
                {DataTypes.VARCHAR(10), DataTypes.VARCHAR(30)},
                {DataTypes.CHAR(3), DataTypes.VARCHAR(10)},
                {DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP(6)},
                {DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)},
                {DataTypes.DATE(), DataTypes.DATE()}
        };
        for (DataType[] pair : pairs) {
            assertNestedEvolution(pair[0], pair[1], true);
        }
    }

    @Test
    public void testNestedFieldsMatchById() throws Exception {
        DataType oldType = DataTypes.ROW(DataTypes.FIELD(2, "removed", DataTypes.TIMESTAMP(3)),
                DataTypes.FIELD(3, "old_name", DataTypes.INT()));
        DataType newType = DataTypes.ROW(DataTypes.FIELD(3, "renamed", DataTypes.BIGINT()),
                DataTypes.FIELD(4, "added", DataTypes.STRING()));
        assertNestedEvolution(oldType, newType, true);
    }

    @Test
    public void testTimestampSecondsMustFitThePhysicalRepresentation() throws Exception {
        for (int precision : List.of(0, 3, 4, 6)) {
            assertNestedEvolution(DataTypes.BIGINT(), DataTypes.TIMESTAMP(precision), false);
            assertNestedEvolution(DataTypes.INT(), DataTypes.TIMESTAMP(precision), true);
        }
    }

    @Test
    public void testHistoricalIntegerNarrowing() throws Exception {
        for (DataType target : Arrays.asList(DataTypes.TINYINT(), DataTypes.SMALLINT(), DataTypes.INT())) {
            assertNestedEvolution(DataTypes.BIGINT(), target, true);
        }
    }

    @Test
    public void testHistoricalStringsToTemporalTypes() throws Exception {
        for (DataType source : Arrays.asList(DataTypes.STRING(), DataTypes.VARCHAR(20), DataTypes.CHAR(20))) {
            for (DataType target : Arrays.asList(DataTypes.DATE(), DataTypes.TIMESTAMP(0), DataTypes.TIMESTAMP(3),
                    DataTypes.TIMESTAMP(6), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))) {
                assertNestedEvolution(source, target, false);
            }
        }
    }

    @Test
    public void testHistoricalFloatingToDecimal() throws Exception {
        assertNestedEvolution(DataTypes.FLOAT(), DataTypes.DECIMAL(10, 2), false);
        assertNestedEvolution(DataTypes.DOUBLE(), DataTypes.DECIMAL(10, 2), false);
        assertNestedEvolution(DataTypes.INT(), DataTypes.DECIMAL(10, 2), true);
        assertNestedEvolution(DataTypes.DECIMAL(3, 2), DataTypes.DECIMAL(10, 2), true);
    }

    @Test
    public void testHistoricalNonIntegerToInteger() throws Exception {
        for (DataType source : Arrays.asList(DataTypes.FLOAT(), DataTypes.DOUBLE(),
                DataTypes.DECIMAL(10, 2), DataTypes.STRING())) {
            for (DataType target : Arrays.asList(DataTypes.TINYINT(), DataTypes.SMALLINT(),
                    DataTypes.INT(), DataTypes.BIGINT())) {
                assertNestedEvolution(source, target, !source.equals(DataTypes.STRING()));
            }
        }
    }

    private void assertNestedEvolution(DataType source, DataType target, boolean expected) throws Exception {
        DataType[][] shapes = {
                {source, target},
                {DataTypes.ROW(new DataField(10, "old_name", source)),
                        DataTypes.ROW(new DataField(10, "renamed", target))},
                {DataTypes.ARRAY(source), DataTypes.ARRAY(target)},
                {DataTypes.MAP(source, DataTypes.INT()), DataTypes.MAP(target, DataTypes.INT())},
                {DataTypes.MAP(DataTypes.INT(), source), DataTypes.MAP(DataTypes.INT(), target)}
        };
        for (DataType[] shape : shapes) {
            Assertions.assertEquals(!containsHighPrecisionTimestamp(source),
                    canRead(shape[0], shape[0]), "Unchanged history: " + shape[0]);
            Assertions.assertEquals(expected, canRead(shape[0], shape[1]), Arrays.toString(shape));
        }
    }

    private static boolean containsHighPrecisionTimestamp(DataType type) {
        switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return org.apache.paimon.types.DataTypeChecks.getPrecision(type) > 6;
            default:
                return false;
        }
    }

    @Test
    public void nullableKeysDependOnThePhysicalMapEncoding() throws Exception {
        for (DataType key : List.of(DataTypes.INT(), DataTypes.STRING())) {
            // Narrowing the value is a newly supported cast. The physical key still needs validation.
            PaimonRustReaderCapabilities reader = history(DataTypes.ARRAY(DataTypes.MAP(key, DataTypes.VARCHAR(10))),
                    DataTypes.ARRAY(DataTypes.MAP(key, DataTypes.VARCHAR(3))));
            Assertions.assertFalse(reader.canRead(historicalSplit("orc")));
            Assertions.assertEquals(key.equals(DataTypes.STRING()), reader.canRead(historicalSplit("avro")));
            Assertions.assertFalse(reader.canRead(historicalSplit("row")));
            Assertions.assertTrue(reader.canRead(historicalSplit("parquet")));
        }
    }

    @Test
    public void sparseReadsMayUseRowSidecar() throws Exception {
        Files.createDirectories(temporaryFolder.resolve("schema"));
        Files.writeString(temporaryFolder.resolve("schema/schema-1"), org.apache.paimon.utils.JsonSerdeUtil.toJson(
                schema(1, DataTypes.MAP(DataTypes.INT(), DataTypes.VARCHAR(10)))));
        DataType map = DataTypes.MAP(DataTypes.INT(), DataTypes.VARCHAR(3));
        TableSchema schema = schema(2, map).copy(Map.of(
                "bucket", "-1", "row-tracking.enabled", "true", "data-evolution.enabled", "true"));
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), new Path(temporaryFolder.toUri()),
                schema, CatalogEnvironment.empty());
        PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(table);
        Assertions.assertTrue(reader.canRead(historicalSplit("parquet")));
        Assertions.assertFalse(reader.canRead(historicalSplit("parquet", "extra.row")));
    }

    @Test
    public void mapFormattingDependsOnTheFileEvenWithOneSchemaId() throws Exception {
        DataType map = DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT());
        DataType row = DataTypes.ROW(DataTypes.FIELD(2, "m", map));
        DataType formatted = DataTypes.ROW(DataTypes.FIELD(2, "m", DataTypes.STRING()));
        for (DataType target : List.of(DataTypes.STRING(), formatted)) {
            PaimonRustReaderCapabilities reader = history(row, target);
            Assertions.assertFalse(reader.canRead(historicalSplit("row")));
            Assertions.assertTrue(reader.canRead(historicalSplit("parquet")));
            Assertions.assertFalse(reader.canRead(historicalSplit("avro")));
            Assertions.assertTrue(reader.canRead(historicalSplit("orc")));
        }
    }

    private boolean canRead(DataType source, DataType target) throws Exception {
        return history(source, target).canRead(historicalSplit("parquet"));
    }

    private PaimonRustReaderCapabilities history(DataType source, DataType target) throws Exception {
        java.nio.file.Path directory = Files.createTempDirectory(temporaryFolder, "history");
        Files.createDirectories(directory.resolve("schema"));
        Files.write(directory.resolve("schema/schema-1"),
                org.apache.paimon.utils.JsonSerdeUtil.toJson(schema(1, source)).getBytes(StandardCharsets.UTF_8));
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), new Path(directory.toUri()),
                schema(2, target), CatalogEnvironment.empty());
        return new PaimonRustReaderCapabilities(table);
    }

    private DataSplit historicalSplit(String format, String... extraFiles) {
        DataFileMeta file = DataFileMeta.forAppend("historical." + format, 100L, 1L, SimpleStats.EMPTY_STATS,
                0L, 0L, 1L, List.of(extraFiles), null, FileSource.APPEND,
                Collections.emptyList(), null, null, Collections.emptyList());
        return DataSplit.builder().withPartition(BinaryRow.EMPTY_ROW).withBucket(0)
                .withBucketPath("file:///warehouse/table/bucket-0")
                .withDataFiles(Collections.singletonList(file)).build();
    }

    private TableSchema schema(long id, DataType valueType) {
        return new TableSchema(id, Arrays.asList(new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "v", valueType)), 10, Collections.emptyList(), Collections.emptyList(),
                Collections.emptyMap(), null);
    }
}
