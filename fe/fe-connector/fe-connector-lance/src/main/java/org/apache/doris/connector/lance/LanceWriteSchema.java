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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Lossless connector-to-Arrow types for namespace DDL, the inverse of LanceTypeMapping. */
final class LanceWriteSchema {
    static final String TABLE_PROPERTY_PREFIX = "doris.lance.table.property.";

    private LanceWriteSchema() {
    }

    static Schema schema(List<ConnectorColumn> columns) {
        List<Field> fields = new ArrayList<>();
        for (ConnectorColumn column : columns) {
            if (column.isAutoInc() || column.isAggregated() || column.getDefaultValue() != null
                    || column.getDefaultValueSql() != null) {
                throw new DorisConnectorException("Lance CREATE TABLE does not support defaults, AUTO_INCREMENT or"
                        + " aggregate columns");
            }
            fields.add(field(column.getName(), column.getType(), column.isNullable(), column.getComment()));
        }
        return new Schema(fields);
    }

    static Field field(String name, ConnectorType type, boolean nullable, String comment) {
        ArrowType arrow = type(type);
        if (arrow.getTypeID() == ArrowType.ArrowTypeID.Null && !nullable) {
            throw new DorisConnectorException("A NULL_TYPE Lance field must be nullable");
        }
        Map<String, String> metadata = new HashMap<>();
        if (comment != null && !comment.isEmpty()) {
            metadata.put("comment", comment);
        }
        // Persist the logical annotation; a bare fixed16 CREATE would reopen as VARBINARY.
        if (type.getTypeName().equals("UUID")) {
            metadata.put("ARROW:extension:name", "arrow.uuid");
        }
        if (type.getTypeName().equals("JSONB")) {
            metadata.put("ARROW:extension:name", "arrow.json");
        }
        List<Field> children = new ArrayList<>();
        switch (type.getTypeName()) {
            case "ARRAY":
                children.add(field("item", type.getChildren().get(0), type.isChildNullable(0), null));
                break;
            case "MAP":
                children.add(new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE), Arrays.asList(
                        field("key", type.getChildren().get(0), false, null),
                        field("value", type.getChildren().get(1), type.isChildNullable(1), null))));
                break;
            case "STRUCT":
                for (int i = 0; i < type.getChildren().size(); i++) {
                    children.add(field(type.getFieldNames().get(i), type.getChildren().get(i),
                            type.isChildNullable(i), type.getChildComment(i)));
                }
                break;
            default:
                break;
        }
        return new Field(name, new FieldType(nullable, arrow, null, metadata), children);
    }

    static ArrowType type(ConnectorType type) {
        switch (type.getTypeName()) {
            case "NULL_TYPE":
                return ArrowType.Null.INSTANCE;
            case "BOOLEAN":
                return ArrowType.Bool.INSTANCE;
            case "TINYINT":
                return new ArrowType.Int(8, true);
            case "SMALLINT":
                return new ArrowType.Int(16, true);
            case "INT":
                return new ArrowType.Int(32, true);
            case "BIGINT":
                return new ArrowType.Int(64, true);
            case "FLOAT":
                return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
            case "DOUBLE":
                return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case "STRING":
            case "JSONB":
                return ArrowType.Utf8.INSTANCE;
            case "UUID":
                return new ArrowType.FixedSizeBinary(16);
            case "VARBINARY":
                if (type.getPrecision() > 0 && type.getPrecision() != Integer.MAX_VALUE) {
                    throw new DorisConnectorException("Lance DDL does not support length-bounded VARBINARY");
                }
                return ArrowType.Binary.INSTANCE;
            case "DATEV2":
                return new ArrowType.Date(DateUnit.DAY);
            case "DATETIMEV2":
                return new ArrowType.Timestamp(timeUnit(type), null);
            case "TIMESTAMPTZ":
                return new ArrowType.Timestamp(timeUnit(type), "UTC");
            case "TIMEV2":
                TimeUnit unit = timeUnit(type);
                return new ArrowType.Time(unit, unit == TimeUnit.SECOND || unit == TimeUnit.MILLISECOND ? 32 : 64);
            case "DECIMALV3":
            case "DECIMAL":
            case "DECIMAL32":
            case "DECIMAL64":
            case "DECIMAL128":
            case "DECIMAL128I":
            case "DECIMAL256":
                return new ArrowType.Decimal(type.getPrecision(), type.getScale(),
                        type.getPrecision() > 38 ? 256 : 128);
            case "ARRAY":
                return ArrowType.List.INSTANCE;
            case "MAP":
                return new ArrowType.Map(false);
            case "STRUCT":
                return ArrowType.Struct.INSTANCE;
            default:
                throw new DorisConnectorException("Doris type is not supported for lossless Lance DDL: " + type);
        }
    }

    static String nullExpression(ConnectorType type) {
        ArrowType arrow = type(type);
        String sql;
        switch (arrow.getTypeID()) {
            case Bool:
                sql = "BOOLEAN";
                break;
            case Int:
                sql = type.getTypeName();
                break;
            case FloatingPoint:
                sql = ((ArrowType.FloatingPoint) arrow).getPrecision() == FloatingPointPrecision.SINGLE
                        ? "FLOAT" : "DOUBLE";
                break;
            case Utf8:
                if (type.getTypeName().equals("JSONB")) {
                    throw new DorisConnectorException("Lance ADD COLUMN does not support JSONB");
                }
                sql = "STRING";
                break;
            case Binary:
                sql = "BINARY";
                break;
            case Date:
                sql = "DATE";
                break;
            case Timestamp:
                if (!type.getTypeName().equals("DATETIMEV2")) {
                    throw new DorisConnectorException("Lance ADD COLUMN does not support " + type);
                }
                sql = "TIMESTAMP(" + Math.max(0, type.getPrecision()) + ")";
                break;
            case Decimal:
                if (type.getPrecision() > 38) {
                    throw new DorisConnectorException("Lance ADD COLUMN does not support DECIMAL256");
                }
                sql = "DECIMAL(" + type.getPrecision() + ", " + type.getScale() + ")";
                break;
            default:
                throw new DorisConnectorException("Lance ADD COLUMN does not support " + type);
        }
        return "CAST(NULL AS " + sql + ")";
    }

    static boolean sameType(ConnectorType first, ConnectorType second) {
        // Engine requests name decimals by storage width, while schemas expose DECIMALV3.
        // Compare their physical types recursively so an unchanged decimal MODIFY remains a no-op.
        if (first.getTypeName().equals("JSONB") != second.getTypeName().equals("JSONB")
                || !type(first).equals(type(second)) || !first.getFieldNames().equals(second.getFieldNames())
                || first.getChildren().size() != second.getChildren().size()) {
            return false;
        }
        for (int i = 0; i < first.getChildren().size(); i++) {
            if (first.isChildNullable(i) != second.isChildNullable(i)
                    || (second.isChildCommentSpecified(i)
                            && !Objects.equals(first.getChildComment(i), second.getChildComment(i)))
                    || !sameType(first.getChildren().get(i), second.getChildren().get(i))) {
                return false;
            }
        }
        return true;
    }

    static String alterType(ConnectorType type) {
        ArrowType arrow = type(type);
        switch (arrow.getTypeID()) {
            case Bool:
                return "bool";
            case Int:
                return "int" + ((ArrowType.Int) arrow).getBitWidth();
            case FloatingPoint:
                return ((ArrowType.FloatingPoint) arrow).getPrecision() == FloatingPointPrecision.SINGLE
                        ? "float32" : "float64";
            case Utf8:
                if (type.getTypeName().equals("STRING")) {
                    return "utf8";
                }
                break;
            case Binary:
                return "binary";
            case Date:
                return "date32";
            case Timestamp:
                if (type.getTypeName().equals("DATETIMEV2") && timeUnit(type) == TimeUnit.MICROSECOND) {
                    return "timestamp";
                }
                break;
            default:
                break;
        }
        throw new DorisConnectorException("Lance MODIFY COLUMN does not support " + type);
    }

    private static TimeUnit timeUnit(ConnectorType type) {
        // Temporal ConnectorType stores fractional precision in precision; scale is reserved for decimals.
        int scale = type.getPrecision();
        if (scale <= 0) {
            return TimeUnit.SECOND;
        }
        if (scale == 3) {
            return TimeUnit.MILLISECOND;
        }
        if (scale == 6) {
            return TimeUnit.MICROSECOND;
        }
        throw new DorisConnectorException("Lance temporal types require scale 0, 3 or 6: " + type);
    }
}
