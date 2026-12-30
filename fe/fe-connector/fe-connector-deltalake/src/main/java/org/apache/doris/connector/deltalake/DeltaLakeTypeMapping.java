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

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Maps the current Delta schema; physical schema evolution remains the BE mapper's responsibility. */
final class DeltaLakeTypeMapping {
    private static final Map<DataType, String> PRIMITIVES = Map.of(
            BooleanType.BOOLEAN, "BOOLEAN",
            ByteType.BYTE, "TINYINT",
            ShortType.SHORT, "SMALLINT",
            IntegerType.INTEGER, "INT",
            LongType.LONG, "BIGINT",
            FloatType.FLOAT, "FLOAT",
            DoubleType.DOUBLE, "DOUBLE",
            DateType.DATE, "DATEV2",
            VariantType.VARIANT, "VARIANT_COMPUTE_V2");

    private DeltaLakeTypeMapping() {
    }

    /** CREATE/ALTER types follow Doris write semantics, independent of the catalog's read-mapping options. */
    static DataType toDeltaType(ConnectorType type) {
        return switch (type.getTypeName().toUpperCase(Locale.ROOT)) {
            case "BOOLEAN" -> BooleanType.BOOLEAN;
            case "TINYINT" -> ByteType.BYTE;
            case "SMALLINT" -> ShortType.SHORT;
            case "INT", "INTEGER" -> IntegerType.INTEGER;
            case "BIGINT" -> LongType.LONG;
            case "FLOAT" -> FloatType.FLOAT;
            case "DOUBLE" -> DoubleType.DOUBLE;
            case "DECIMALV2", "DECIMALV3", "DECIMAL32", "DECIMAL64", "DECIMAL128" -> {
                int precision = type.getPrecision();
                int scale = type.getScale();
                if (precision < 1 || precision > 38 || scale < 0 || scale > precision) {
                    throw new DorisConnectorException("Invalid Delta decimal (" + precision + ", " + scale
                            + "): precision must be 1..38 and scale must be 0..precision");
                }
                yield new DecimalType(precision, scale);
            }
            case "CHAR", "VARCHAR", "STRING" -> StringType.STRING;
            case "VARBINARY" -> BinaryType.BINARY;
            case "DATE", "DATEV2" -> DateType.DATE;
            case "TIMESTAMPTZ", "DATETIME", "DATETIMEV2" -> {
                if (type.getPrecision() > 6) {
                    throw new DorisConnectorException("Delta timestamps support at most 6 fractional digits: " + type);
                }
                yield "TIMESTAMPTZ".equalsIgnoreCase(type.getTypeName())
                        ? TimestampType.TIMESTAMP : TimestampNTZType.TIMESTAMP_NTZ;
            }
            case "VARIANT", "VARIANT_COMPUTE_V2" -> VariantType.VARIANT;
            case "ARRAY" -> new ArrayType(toDeltaType(type.getChildren().get(0)), type.isChildNullable(0));
            case "MAP" -> new MapType(toDeltaType(type.getChildren().get(0)), toDeltaType(type.getChildren().get(1)),
                    type.isChildNullable(1));
            case "STRUCT" -> {
                List<StructField> fields = new ArrayList<>();
                for (int i = 0; i < type.getChildren().size(); i++) {
                    fields.add(toDeltaField(type.getFieldNames().get(i), type.getChildren().get(i),
                            type.isChildNullable(i), type.getChildComment(i)));
                }
                yield new StructType(fields);
            }
            default -> throw new DorisConnectorException("Unsupported Doris type for Delta Lake writes: " + type);
        };
    }

    /** Make the result width explicit in Delta metadata, independent of a writer's integer promotion rules. */
    static String generationExpression(DataType type, String sql) {
        if (type instanceof ByteType || type instanceof ShortType || type instanceof IntegerType
                || type instanceof LongType) {
            return "CAST((" + sql + ") AS " + PRIMITIVES.get(type) + ")";
        }
        // The same literal (e.g. 1E0) can be read as an integer or a double by another writer.
        // Only literals need the type restored. Leave references and compound expressions intact.
        if (type instanceof DecimalType decimal && DeltaLakeColumnDefaults.isNumericLiteral(sql)) {
            return "CAST(" + sql + " AS DECIMAL(" + decimal.getPrecision() + "," + decimal.getScale() + "))";
        }
        return sql;
    }

    static StructField toDeltaField(String name, ConnectorType type, boolean nullable, String comment) {
        FieldMetadata metadata = comment == null || comment.isEmpty() ? FieldMetadata.empty()
                : FieldMetadata.builder().putString("comment", comment).build();
        return new StructField(name, toDeltaType(type), nullable, metadata);
    }

    static ConnectorType toConnectorType(DataType type, boolean mapTimestampTz, boolean mapVarbinary) {
        return toConnectorType(type, mapTimestampTz, mapVarbinary, false);
    }

    static ConnectorType toConnectorType(DataType type, boolean mapTimestampTz, boolean mapVarbinary,
            boolean nullableStructFields) {
        String primitive = PRIMITIVES.get(type);
        if (primitive != null) {
            return ConnectorType.of(primitive);
        }
        if (type instanceof StringType && ((StringType) type).isUTF8BinaryCollated()) {
            return ConnectorType.of("STRING");
        }
        if (type instanceof BinaryType) {
            return ConnectorType.of(mapVarbinary ? "VARBINARY" : "STRING");
        }
        if (type instanceof DecimalType) {
            DecimalType decimal = (DecimalType) type;
            return ConnectorType.of("DECIMALV3", decimal.getPrecision(), decimal.getScale());
        }
        if (type instanceof TimestampType) {
            return ConnectorType.of(mapTimestampTz ? "TIMESTAMPTZ" : "DATETIMEV2", 6, 0);
        }
        if (type instanceof TimestampNTZType) {
            return ConnectorType.of("DATETIMEV2", 6, 0);
        }
        if (type instanceof ArrayType) {
            ArrayType array = (ArrayType) type;
            return ConnectorType.arrayOf(
                    toConnectorType(array.getElementType(), mapTimestampTz, mapVarbinary, nullableStructFields),
                    array.containsNull());
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return ConnectorType.mapOf(
                    toConnectorType(map.getKeyType(), mapTimestampTz, mapVarbinary, nullableStructFields),
                    toConnectorType(map.getValueType(), mapTimestampTz, mapVarbinary, nullableStructFields),
                    map.getValueField().isNullable());
        }
        if (type instanceof StructType) {
            List<String> names = new ArrayList<>();
            List<ConnectorType> types = new ArrayList<>();
            List<Boolean> nullable = new ArrayList<>();
            List<String> comments = new ArrayList<>();
            for (StructField field : ((StructType) type).fields()) {
                names.add(field.getName().toLowerCase(Locale.ROOT));
                types.add(toConnectorType(field.getDataType(), mapTimestampTz, mapVarbinary, nullableStructFields));
                nullable.add(nullableStructFields || field.isNullable());
                comments.add(field.getMetadata().contains("comment")
                        ? field.getMetadata().getString("comment") : "");
            }
            return ConnectorType.structOf(names, types, nullable, comments);
        }
        throw new DorisConnectorException("Unsupported Delta Lake type: " + type);
    }
}
