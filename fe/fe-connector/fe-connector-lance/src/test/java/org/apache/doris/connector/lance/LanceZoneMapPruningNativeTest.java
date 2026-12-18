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
import org.apache.doris.connector.lance.LanceZoneMapPruner.ZoneMapStatistics;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.FragmentOperation;
import org.lance.WriteParams;
import org.lance.index.IndexParams;
import org.lance.index.IndexType;
import org.lance.index.scalar.ScalarIndexParams;
import org.lance.index.scalar.ZoneStats;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Reads real SDK 12 ZoneMap files to verify their Java value types, units and floating-point bounds. */
class LanceZoneMapPruningNativeTest {
    @TempDir
    Path warehouse;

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
            Set<String> columns = schema.getFields().stream().map(Field::getName)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            ZoneMapStatistics statistics = LanceZoneMapStatisticsReader.readZoneMapStatistics(dataset, schema,
                    indexes, columns, 8L * 1024 * 1024);
            long fragmentId = Integer.toUnsignedLong(dataset.getFragments().get(0).getId());
            Assertions.assertEquals(1, dataset.getFragments().size());

            assertPruning(statistics, fragmentId, "name", ConnectorLiteral.ofString(""), true);
            assertPruning(statistics, fragmentId, "name", ConnectorLiteral.ofString("中文"), false);
            assertPruning(statistics, fragmentId, "flag", ConnectorLiteral.ofBoolean(true), true);
            assertPruning(statistics, fragmentId, "flag", ConnectorLiteral.ofBoolean(false), false);
            assertPruning(statistics, fragmentId, "day", ConnectorLiteral.ofDate(LocalDate.of(1980, 1, 1)), true);
            assertPruning(statistics, fragmentId, "day", ConnectorLiteral.ofDate(LocalDate.of(1970, 1, 1)), false);
            for (String column : Arrays.asList("seconds", "millis", "micros")) {
                assertPruning(statistics, fragmentId, column,
                        ConnectorLiteral.ofDatetime(LocalDateTime.of(1980, 1, 1, 0, 0)), true);
                assertPruning(statistics, fragmentId, column,
                        ConnectorLiteral.ofDatetime(LocalDateTime.of(1970, 1, 1, 0, 0)), false);
            }
            assertPruning(statistics, fragmentId, "fp32", ConnectorLiteral.ofDouble(100), true);
            assertPruning(statistics, fragmentId, "fp32", ConnectorLiteral.ofDouble(0.1), false);
            assertPruning(statistics, fragmentId, "fp64", ConnectorLiteral.ofDouble(100), true);
            assertPruning(statistics, fragmentId, "fp64", ConnectorLiteral.ofDouble(0), false);

            List<ZoneStats> nanZones = dataset.getZonemapStats("with_nan");
            Assertions.assertTrue(nanZones.stream().anyMatch(zone -> zone.getMax() instanceof Double
                    && Double.isNaN((Double) zone.getMax())));
            // A zone carrying NaN remains a candidate because the Java API omits nan_count.
            assertPruning(statistics, fragmentId, "with_nan", ConnectorLiteral.ofDouble(100), false);
        }
    }

    private static void assertPruning(ZoneMapStatistics statistics, long fragmentId, String column,
            ConnectorLiteral literal, boolean expectedPruned) {
        ConnectorComparison predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef(column, literal.getType()), literal);
        Assertions.assertEquals(expectedPruned,
                statistics.pruneFragments(Collections.singletonList(new LanceFragmentInfo(fragmentId, 3, 3)),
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
