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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

class DeltaLakeTypeMappingTest {
    @Test
    void mapsDorisWriteTypesIncludingAliases() {
        Map<String, DataType> supported = Map.ofEntries(
                Map.entry("BOOLEAN", BooleanType.BOOLEAN), Map.entry("TINYINT", ByteType.BYTE),
                Map.entry("SMALLINT", ShortType.SHORT), Map.entry("INT", IntegerType.INTEGER),
                Map.entry("INTEGER", IntegerType.INTEGER), Map.entry("BIGINT", LongType.LONG),
                Map.entry("FLOAT", FloatType.FLOAT), Map.entry("DOUBLE", DoubleType.DOUBLE),
                Map.entry("STRING", StringType.STRING), Map.entry("VARCHAR", StringType.STRING),
                Map.entry("CHAR", StringType.STRING), Map.entry("VARBINARY", BinaryType.BINARY),
                Map.entry("DATE", DateType.DATE), Map.entry("DATEV2", DateType.DATE),
                Map.entry("TIMESTAMPTZ", TimestampType.TIMESTAMP),
                Map.entry("DATETIME", TimestampNTZType.TIMESTAMP_NTZ),
                Map.entry("DATETIMEV2", TimestampNTZType.TIMESTAMP_NTZ), Map.entry("VARIANT", VariantType.VARIANT),
                Map.entry("VARIANT_COMPUTE_V2", VariantType.VARIANT));
        supported.forEach((name, expected) -> Assertions.assertEquals(expected,
                DeltaLakeTypeMapping.toDeltaType(ConnectorType.of(name)), name));
        for (String name : List.of("DECIMALV2", "DECIMALV3", "DECIMAL32", "DECIMAL64", "DECIMAL128")) {
            Assertions.assertEquals(new DecimalType(1, 0), DeltaLakeTypeMapping.toDeltaType(
                    ConnectorType.of(name, 1, 0)));
        }
        Assertions.assertEquals(new DecimalType(38, 10), DeltaLakeTypeMapping.toDeltaType(
                ConnectorType.of("DECIMALV3", 38, 10)));
        Assertions.assertEquals(TimestampNTZType.TIMESTAMP_NTZ, DeltaLakeTypeMapping.toDeltaType(
                ConnectorType.of("DATETIMEV2", 6, 0)));
        Assertions.assertEquals(TimestampType.TIMESTAMP, DeltaLakeTypeMapping.toDeltaType(
                ConnectorType.of("TIMESTAMPTZ", 6, 0)));
    }

    @Test
    void rejectsUnsupportedOrOutOfRangeWriteTypes() {
        for (String name : List.of("JSON", "JSONB", "BITMAP", "HLL", "QUANTILE_STATE", "TIME", "TIMEV2",
                "IPV4", "IPV6", "LARGEINT", "DECIMAL256", "UNKNOWN")) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeTypeMapping.toDeltaType(ConnectorType.of(name)), name);
        }
        for (ConnectorType invalid : List.of(ConnectorType.of("DECIMALV2", 39, 9),
                ConnectorType.of("DECIMALV2", 3, 4), ConnectorType.of("DECIMALV3", 39, 10),
                ConnectorType.of("DECIMALV3", 0, 0), ConnectorType.of("DECIMAL64", 9, -1),
                ConnectorType.of("DECIMAL128", 5, 6), ConnectorType.of("TIMESTAMPTZ", 7, 0),
                ConnectorType.of("DATETIME", 7, 0), ConnectorType.of("DATETIMEV2", 7, 0),
                ConnectorType.arrayOf(ConnectorType.of("JSON")))) {
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeTypeMapping.toDeltaType(invalid));
        }
    }

    @Test
    void persistsDecimalLiteralTypeWithoutRewritingColumnReferences() {
        Assertions.assertEquals("CAST(1 AS DECIMAL(1,0))",
                DeltaLakeTypeMapping.generationExpression(new DecimalType(1, 0), "1"));
        DecimalType target = new DecimalType(4, 2);
        Assertions.assertEquals("CAST(-12.30 AS DECIMAL(4,2))",
                DeltaLakeTypeMapping.generationExpression(target, "-12.30"));
        for (String sql : List.of("`1E0`", "price", "price + 1.00", "CAST(1 AS DECIMAL(4,2))")) {
            Assertions.assertEquals(sql, DeltaLakeTypeMapping.generationExpression(target, sql));
        }
    }

    @Test
    void persistsIntegralGenerationWithTheDeclaredDeltaType() {
        for (String type : List.of("TINYINT", "SMALLINT", "INT", "BIGINT")) {
            DataType target = DeltaLakeTypeMapping.toDeltaType(ConnectorType.of(type));
            Assertions.assertEquals("CAST((x + 1) AS " + type + ")",
                    DeltaLakeTypeMapping.generationExpression(target, "x + 1"));
        }
        Assertions.assertEquals("x IS NULL", DeltaLakeTypeMapping.generationExpression(BooleanType.BOOLEAN, "x IS NULL"));
    }

    @Test
    void preservesNestedWriteNamesCommentsAndNullability() {
        ConnectorType nested = ConnectorType.structOf(Arrays.asList("Mixed", "Optional"),
                List.of(ConnectorType.mapOf(ConnectorType.of("STRING"),
                        ConnectorType.arrayOf(ConnectorType.of("INT"), false), false),
                        ConnectorType.arrayOf(ConnectorType.of("INT"), true)), List.of(false, true),
                List.of("nested comment", ""));
        StructType expected = new StructType()
                .add(new StructField("Mixed", new MapType(StringType.STRING, new ArrayType(IntegerType.INTEGER, false),
                        false), false, FieldMetadata.builder().putString("comment", "nested comment").build()))
                .add("Optional", new ArrayType(IntegerType.INTEGER, true), true);
        Assertions.assertEquals(expected, DeltaLakeTypeMapping.toDeltaType(nested));
    }

    @Test
    void mapsPrimitiveTypes() {
        Map<DataType, String> types = Map.of(
                BooleanType.BOOLEAN, "BOOLEAN", ByteType.BYTE, "TINYINT",
                ShortType.SHORT, "SMALLINT", IntegerType.INTEGER, "INT", LongType.LONG, "BIGINT",
                FloatType.FLOAT, "FLOAT", DoubleType.DOUBLE, "DOUBLE", DateType.DATE, "DATEV2",
                StringType.STRING, "STRING", BinaryType.BINARY, "STRING");
        types.forEach((source, target) -> Assertions.assertEquals(ConnectorType.of(target), map(source)));
        Assertions.assertEquals(ConnectorType.of("DECIMALV3", 38, 18), map(new DecimalType(38, 18)));
        Assertions.assertEquals(ConnectorType.of("VARBINARY"),
                DeltaLakeTypeMapping.toConnectorType(BinaryType.BINARY, false, true));
    }

    @Test
    void distinguishesInstantAndWallClockTimestamps() {
        Assertions.assertEquals(ConnectorType.of("DATETIMEV2", 6, 0), map(TimestampType.TIMESTAMP));
        Assertions.assertEquals(ConnectorType.of("TIMESTAMPTZ", 6, 0),
                DeltaLakeTypeMapping.toConnectorType(TimestampType.TIMESTAMP, true, false));
        Assertions.assertEquals(ConnectorType.of("DATETIMEV2", 6, 0),
                DeltaLakeTypeMapping.toConnectorType(TimestampNTZType.TIMESTAMP_NTZ, true, false));
    }

    @Test
    void lowercasesNestedNamesAndPreservesNullability() {
        StructType nested = new StructType().add("MiXeD", IntegerType.INTEGER, false);
        ConnectorType array = map(new ArrayType(nested, false));
        Assertions.assertFalse(array.isChildNullable(0));
        Assertions.assertEquals("mixed", array.getChildren().get(0).getFieldNames().get(0));
        Assertions.assertFalse(array.getChildren().get(0).isChildNullable(0));
        ConnectorType map = map(new MapType(StringType.STRING, new ArrayType(nested, true), false));
        Assertions.assertFalse(map.isChildNullable(1));
        Assertions.assertEquals("mixed",
                map.getChildren().get(1).getChildren().get(0).getFieldNames().get(0));
    }

    @Test
    void mapsVariantInsideEveryContainer() {
        ConnectorType variant = ConnectorType.of("VARIANT_COMPUTE_V2");
        Assertions.assertEquals(variant, map(VariantType.VARIANT));
        StructType nested = new StructType().add("v", VariantType.VARIANT);
        Assertions.assertEquals(variant, map(nested).getChildren().get(0));
        Assertions.assertEquals(variant, map(new ArrayType(VariantType.VARIANT, true)).getChildren().get(0));
        Assertions.assertEquals(variant,
                map(new MapType(StringType.STRING, VariantType.VARIANT, true)).getChildren().get(1));
    }

    @Test
    void rejectsUnsupportedCollation() {
        Assertions.assertThrows(DorisConnectorException.class, () -> map(new StringType("SPARK.UTF8_LCASE")));
    }

    private static ConnectorType map(DataType type) {
        return DeltaLakeTypeMapping.toConnectorType(type, false, false);
    }
}
