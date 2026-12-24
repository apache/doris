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

package org.apache.doris.datasource.lance.metadata;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;

import org.apache.arrow.vector.complex.BaseRepeatedValueVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Arrow schema conversion shared by Lance external-table metadata. */
public final class LanceTypeConverter {
    private static final int MAX_DECIMAL_PRECISION = 76;
    private static final String ARROW_EXTENSION_NAME = "ARROW:extension:name";
    private static final String ARROW_UUID_EXTENSION = "arrow.uuid";
    private static final String ARROW_JSON_EXTENSION = "arrow.json";
    private static final String LANCE_JSON_EXTENSION = "lance.json";
    private static final String LANCE_BFLOAT16_EXTENSION = "lance.bfloat16";

    private LanceTypeConverter() {
    }

    /** Converts Doris columns into the Arrow schema consumed by Lance table creation. */
    public static Schema toArrowSchema(List<Column> columns) {
        List<Field> fields = new ArrayList<>(columns.size());
        for (Column column : columns) {
            fields.add(toArrowField(column.getName(), column.getType(),
                    column.isAllowNull(), column.getComment()));
        }
        return new Schema(fields);
    }

    /** Builds the typed NULL expression required by the Lance Namespace add-columns API. */
    public static String toAddColumnExpression(Type type) {
        validateRoundTrippableDorisType(type, "ADD COLUMN");
        String sqlType;
        switch (type.getPrimitiveType()) {
            case BOOLEAN:
                sqlType = "BOOLEAN";
                break;
            case TINYINT:
                sqlType = "TINYINT";
                break;
            case SMALLINT:
                sqlType = "SMALLINT";
                break;
            case INT:
                sqlType = "INT";
                break;
            case BIGINT:
                sqlType = "BIGINT";
                break;
            case FLOAT:
                sqlType = "FLOAT";
                break;
            case DOUBLE:
                sqlType = "DOUBLE";
                break;
            case CHAR:
            case VARCHAR:
            case STRING:
                sqlType = "STRING";
                break;
            case VARBINARY:
                sqlType = "BINARY";
                break;
            case DATE:
            case DATEV2:
                sqlType = "DATE";
                break;
            case DATETIME:
            case DATETIMEV2:
                sqlType = "TIMESTAMP(" + supportedTemporalScale((ScalarType) type) + ")";
                break;
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
                ScalarType decimal = (ScalarType) type;
                sqlType = "DECIMAL(" + decimal.getScalarPrecision() + ", "
                        + decimal.getScalarScale() + ")";
                break;
            default:
                throw new IllegalArgumentException(
                        "Doris type is not supported for Lance ADD COLUMN: " + type.toSql());
        }
        return "CAST(NULL AS " + sqlType + ")";
    }

    /**
     * Converts a Doris type to the scalar type name accepted by Lance Namespace 0.7.7
     * AlterTableAlterColumns.
     */
    public static String toAlterColumnType(Type type) {
        validateRoundTrippableDorisType(type, "MODIFY COLUMN");
        if (type.getPrimitiveType() == PrimitiveType.JSONB) {
            throw new IllegalArgumentException(
                    "Doris type is not supported for Lance MODIFY COLUMN: " + type.toSql());
        }
        ArrowType arrowType = toArrowType(type);
        switch (arrowType.getTypeID()) {
            case Bool:
                return "bool";
            case Int:
                ArrowType.Int integer = (ArrowType.Int) arrowType;
                if (!integer.getIsSigned()) {
                    break;
                }
                return "int" + integer.getBitWidth();
            case FloatingPoint:
                FloatingPointPrecision precision =
                        ((ArrowType.FloatingPoint) arrowType).getPrecision();
                if (precision == FloatingPointPrecision.SINGLE) {
                    return "float32";
                }
                if (precision == FloatingPointPrecision.DOUBLE) {
                    return "float64";
                }
                break;
            case Utf8:
                return "utf8";
            case Binary:
                return "binary";
            case Date:
                if (((ArrowType.Date) arrowType).getUnit() == DateUnit.DAY) {
                    return "date32";
                }
                break;
            case Timestamp:
                ArrowType.Timestamp timestamp = (ArrowType.Timestamp) arrowType;
                if (timestamp.getUnit() == TimeUnit.MICROSECOND
                        && StringUtils.isEmpty(timestamp.getTimezone())) {
                    return "timestamp";
                }
                break;
            default:
                break;
        }
        throw new IllegalArgumentException(
                "Doris type is not supported for Lance MODIFY COLUMN: " + type.toSql());
    }

    private static Field toArrowField(String name, Type type, boolean nullable, String comment) {
        if (type.getPrimitiveType() == PrimitiveType.NULL_TYPE && !nullable) {
            throw new IllegalArgumentException("A NULL_TYPE Lance field must be nullable: " + name);
        }
        Map<String, String> metadata = new HashMap<>();
        if (comment != null && !comment.isEmpty()) {
            metadata.put("comment", comment);
        }
        if (type.getPrimitiveType() == PrimitiveType.JSONB) {
            metadata.put(ARROW_EXTENSION_NAME, ARROW_JSON_EXTENSION);
        } else if (type.isUuid()) {
            // A bare fixed-width field would reopen as VARBINARY.
            metadata.put(ARROW_EXTENSION_NAME, ARROW_UUID_EXTENSION);
        }
        return new Field(name, new FieldType(nullable, toArrowType(type), null, metadata),
                toArrowChildren(type));
    }

    private static ArrowType toArrowType(Type type) {
        validateRoundTrippableDorisType(type, "table creation");
        PrimitiveType primitiveType = type.getPrimitiveType();
        switch (primitiveType) {
            case NULL_TYPE:
                return ArrowType.Null.INSTANCE;
            case BOOLEAN:
                return ArrowType.Bool.INSTANCE;
            case TINYINT:
                return new ArrowType.Int(8, true);
            case SMALLINT:
                return new ArrowType.Int(16, true);
            case INT:
                return new ArrowType.Int(32, true);
            case BIGINT:
                return new ArrowType.Int(64, true);
            case FLOAT:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
            case DOUBLE:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case CHAR:
            case VARCHAR:
            case STRING:
                return ArrowType.Utf8.INSTANCE;
            case UUID:
                return new ArrowType.FixedSizeBinary(16);
            case VARBINARY:
                return ArrowType.Binary.INSTANCE;
            case JSONB:
                return ArrowType.Utf8.INSTANCE;
            case DATE:
            case DATEV2:
                return new ArrowType.Date(DateUnit.DAY);
            case DATETIME:
                return new ArrowType.Timestamp(TimeUnit.SECOND, null);
            case DATETIMEV2:
                return new ArrowType.Timestamp(timeUnit((ScalarType) type), null);
            case TIMESTAMPTZ:
                return new ArrowType.Timestamp(timeUnit((ScalarType) type), "UTC");
            case TIMEV2:
                TimeUnit unit = timeUnit((ScalarType) type);
                return new ArrowType.Time(unit,
                        unit == TimeUnit.SECOND || unit == TimeUnit.MILLISECOND ? 32 : 64);
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
                ScalarType decimal = (ScalarType) type;
                int bitWidth = primitiveType == PrimitiveType.DECIMAL256
                        || decimal.getScalarPrecision() > 38 ? 256 : 128;
                return new ArrowType.Decimal(
                        decimal.getScalarPrecision(), decimal.getScalarScale(), bitWidth);
            case ARRAY:
                return ArrowType.List.INSTANCE;
            case MAP:
                return new ArrowType.Map(false);
            case STRUCT:
                return ArrowType.Struct.INSTANCE;
            default:
                throw new IllegalArgumentException(
                        "Doris type is not supported for Lance table creation: " + type.toSql());
        }
    }

    private static void validateRoundTrippableDorisType(Type type, String operation) {
        PrimitiveType primitiveType = type.getPrimitiveType();
        if (primitiveType == PrimitiveType.DATE || primitiveType == PrimitiveType.DECIMALV2) {
            throw new IllegalArgumentException("Doris type " + type.toSql()
                    + " is not supported for Lance " + operation
                    + " because it cannot be read back losslessly; use DATEV2 or DECIMALV3 instead");
        }
    }

    private static List<Field> toArrowChildren(Type type) {
        switch (type.getPrimitiveType()) {
            case ARRAY:
                ArrayType array = (ArrayType) type;
                return Collections.singletonList(toArrowField(
                        BaseRepeatedValueVector.DATA_VECTOR_NAME,
                        array.getItemType(), array.getContainsNull(), null));
            case MAP:
                MapType map = (MapType) type;
                Field key = toArrowField("key", map.getKeyType(), false, null);
                Field value = toArrowField("value", map.getValueType(),
                        map.getIsValueContainsNull(), null);
                Field entries = new Field(MapVector.DATA_VECTOR_NAME,
                        FieldType.notNullable(ArrowType.Struct.INSTANCE),
                        Arrays.asList(key, value));
                return Collections.singletonList(entries);
            case STRUCT:
                List<Field> children = new ArrayList<>();
                for (StructField field : ((StructType) type).getFields()) {
                    children.add(toArrowField(field.getName(), field.getType(),
                            field.getContainsNull(), field.getComment()));
                }
                return children;
            default:
                return Collections.emptyList();
        }
    }

    private static TimeUnit timeUnit(ScalarType type) {
        int scale = supportedTemporalScale(type);
        if (scale == 0) {
            return TimeUnit.SECOND;
        }
        if (scale == 3) {
            return TimeUnit.MILLISECOND;
        }
        return TimeUnit.MICROSECOND;
    }

    private static int supportedTemporalScale(ScalarType type) {
        int scale = type.getScalarScale();
        if (scale <= 0) {
            return 0;
        }
        if (scale == 0 || scale == 3 || scale == 6) {
            return scale;
        }
        throw new IllegalArgumentException("Doris type " + type.toSql()
                + " uses scale " + scale
                + ", but Lance only supports temporal scales 0, 3, or 6 without precision loss");
    }

    /** Returns whether this field needs the current BE Lance materialization logic. */
    public static boolean requiresCurrentBeReader(Field field) {
        ArrowType.ArrowTypeID typeId = field.getType().getTypeID();
        if (typeId == ArrowType.ArrowTypeID.Null
                || typeId == ArrowType.ArrowTypeID.Duration) {
            return true;
        }
        String extensionName = extensionNameOf(field);
        if (ARROW_JSON_EXTENSION.equals(extensionName)
                || LANCE_JSON_EXTENSION.equals(extensionName)
                || LANCE_BFLOAT16_EXTENSION.equals(extensionName)
                || ARROW_UUID_EXTENSION.equals(extensionName)) {
            return true;
        }
        for (Field child : field.getChildren()) {
            if (requiresCurrentBeReader(child)) {
                return true;
            }
        }
        return false;
    }

    /** Converts Arrow fields, including Null leaves in complex types. */
    public static Type toDorisType(Field field) {
        // TODO(lance): Dataset.getSchema() currently erases the Dictionary marker, while
        // Dataset.getLanceSchema() fails to convert a schema containing Dictionary in the
        // Lance Java SDK. Reject physical Dictionary columns after that SDK
        // conversion is fixed; an unmarked Int16 field cannot be distinguished safely here.
        String extensionName = extensionNameOf(field);
        if (field.getDictionary() != null) {
            return Type.UNSUPPORTED;
        }
        if (extensionName != null && !extensionName.isEmpty()) {
            return extensionType(field, extensionName);
        }

        ArrowType arrowType = field.getType();
        switch (arrowType.getTypeID()) {
            case Null:
                // Required Null leaves cannot use the nullable SerDe that handles Arrow NA buffers.
                return field.isNullable() ? Type.NULL : Type.UNSUPPORTED;
            case Bool:
                return Type.BOOLEAN;
            case Int:
                return integerType((ArrowType.Int) arrowType);
            case FloatingPoint:
                FloatingPointPrecision precision =
                        ((ArrowType.FloatingPoint) arrowType).getPrecision();
                if (precision == FloatingPointPrecision.HALF
                        || precision == FloatingPointPrecision.SINGLE) {
                    return Type.FLOAT;
                }
                if (precision == FloatingPointPrecision.DOUBLE) {
                    return Type.DOUBLE;
                }
                return Type.UNSUPPORTED;
            case Utf8:
            case LargeUtf8:
                return Type.STRING;
            case Binary:
            case LargeBinary:
                return ScalarType.createVarbinaryType(ScalarType.MAX_VARBINARY_LENGTH);
            case FixedSizeBinary:
                int byteWidth = ((ArrowType.FixedSizeBinary) arrowType).getByteWidth();
                return byteWidth >= 0 && byteWidth <= ScalarType.MAX_VARBINARY_LENGTH
                        ? ScalarType.createVarbinaryType(byteWidth)
                        : Type.UNSUPPORTED;
            case Date:
                return dateType((ArrowType.Date) arrowType);
            case Time:
                return timeType((ArrowType.Time) arrowType);
            case Timestamp:
                return timestampType((ArrowType.Timestamp) arrowType);
            case Duration:
                return Type.BIGINT;
            case Decimal:
                ArrowType.Decimal decimal = (ArrowType.Decimal) arrowType;
                if (decimal.getPrecision() <= 0 || decimal.getPrecision() > MAX_DECIMAL_PRECISION
                        || decimal.getScale() < 0 || decimal.getScale() > decimal.getPrecision()) {
                    return Type.UNSUPPORTED;
                }
                return ScalarType.createDecimalV3Type(decimal.getPrecision(), decimal.getScale());
            case List:
            case LargeList:
            case FixedSizeList:
                requireChildren(field, 1);
                Type itemType = toDorisType(field.getChildren().get(0));
                // Generic isSupported() rejects Null items even inside successfully converted composites.
                return itemType.equals(Type.UNSUPPORTED) ? Type.UNSUPPORTED : new ArrayType(itemType);
            case Map:
                requireChildren(field, 1);
                Field entries = field.getChildren().get(0);
                requireChildren(entries, 2);
                Field key = entries.getChildren().get(0);
                Field value = entries.getChildren().get(1);
                Type keyType = toDorisType(key);
                Type valueType = toDorisType(value);
                return !keyType.equals(Type.UNSUPPORTED) && !valueType.equals(Type.UNSUPPORTED)
                        ? new MapType(keyType, valueType, key.isNullable(), value.isNullable())
                        : Type.UNSUPPORTED;
            case Struct:
                List<StructField> fields = new ArrayList<>();
                for (Field child : field.getChildren()) {
                    Type childType = toDorisType(child);
                    if (childType.equals(Type.UNSUPPORTED)) {
                        return Type.UNSUPPORTED;
                    }
                    fields.add(new StructField(child.getName(), childType,
                            child.getMetadata() == null
                                    ? null : child.getMetadata().get("comment"),
                            child.isNullable()));
                }
                return new StructType(new ArrayList<>(fields));
            default:
                return Type.UNSUPPORTED;
        }
    }

    private static String extensionNameOf(Field field) {
        String metadataName = field.getMetadata() == null ? null : field.getMetadata().get(ARROW_EXTENSION_NAME);
        if (field.getType() instanceof ArrowType.ExtensionType) {
            String registeredName = ((ArrowType.ExtensionType) field.getType()).extensionName();
            // Conflicting annotations cannot safely select either extension's storage decoder.
            if (metadataName != null && !metadataName.isEmpty() && !metadataName.equals(registeredName)) {
                return "unsupported.conflicting.extensions";
            }
            return registeredName;
        }
        return metadataName;
    }

    /** Maps a known extension and validates its storage type. */
    private static Type extensionType(Field field, String extensionName) {
        ArrowType storageType = field.getType() instanceof ArrowType.ExtensionType
                ? ((ArrowType.ExtensionType) field.getType()).storageType() : field.getType();
        switch (extensionName) {
            case ARROW_UUID_EXTENSION:
                return storageType instanceof ArrowType.FixedSizeBinary
                                && ((ArrowType.FixedSizeBinary) storageType).getByteWidth() == 16
                        ? Type.UUID : Type.UNSUPPORTED;
            case ARROW_JSON_EXTENSION:
                return storageType.getTypeID() == ArrowType.ArrowTypeID.Utf8
                                || storageType.getTypeID() == ArrowType.ArrowTypeID.LargeUtf8
                        ? Type.JSONB : Type.UNSUPPORTED;
            case LANCE_JSON_EXTENSION:
                return storageType.getTypeID() == ArrowType.ArrowTypeID.LargeBinary
                        ? Type.JSONB : Type.UNSUPPORTED;
            case LANCE_BFLOAT16_EXTENSION:
                return storageType.getTypeID() == ArrowType.ArrowTypeID.FixedSizeBinary
                                && ((ArrowType.FixedSizeBinary) storageType).getByteWidth() == 2
                        ? Type.FLOAT : Type.UNSUPPORTED;
            default:
                return Type.UNSUPPORTED;
        }
    }

    /** Maps an Arrow integer to the narrowest lossless Doris type. */
    private static Type integerType(ArrowType.Int type) {
        if (type.getIsSigned()) {
            switch (type.getBitWidth()) {
                case 8:
                    return Type.TINYINT;
                case 16:
                    return Type.SMALLINT;
                case 32:
                    return Type.INT;
                case 64:
                    return Type.BIGINT;
                default:
                    return Type.UNSUPPORTED;
            }
        }
        switch (type.getBitWidth()) {
            case 8:
                return Type.SMALLINT;
            case 16:
                return Type.INT;
            case 32:
                return Type.BIGINT;
            case 64:
                return Type.LARGEINT;
            default:
                return Type.UNSUPPORTED;
        }
    }

    /** Maps an Arrow timestamp while preserving precision and timezone semantics. */
    private static Type timestampType(ArrowType.Timestamp type) {
        TimeUnit unit = type.getUnit();
        int scale;
        switch (unit) {
            case SECOND:
                scale = 0;
                break;
            case MILLISECOND:
                scale = 3;
                break;
            case MICROSECOND:
            case NANOSECOND:
                scale = 6;
                break;
            default:
                return Type.UNSUPPORTED;
        }
        String timezone = type.getTimezone();
        return timezone == null || timezone.isEmpty()
                ? ScalarType.createDatetimeV2Type(scale)
                : ScalarType.createTimeStampTzType(scale);
    }

    /** Maps an Arrow time value to Doris TIMEV2. */
    private static Type timeType(ArrowType.Time type) {
        TimeUnit unit = type.getUnit();
        switch (unit) {
            case SECOND:
                return type.getBitWidth() == 32
                        ? ScalarType.createTimeV2Type(0) : Type.UNSUPPORTED;
            case MILLISECOND:
                return type.getBitWidth() == 32
                        ? ScalarType.createTimeV2Type(3) : Type.UNSUPPORTED;
            case MICROSECOND:
            case NANOSECOND:
                return type.getBitWidth() == 64
                        ? ScalarType.createTimeV2Type(6) : Type.UNSUPPORTED;
            default:
                return Type.UNSUPPORTED;
        }
    }

    /** Maps an Arrow date value to Doris DATEV2. */
    private static Type dateType(ArrowType.Date type) {
        DateUnit unit = type.getUnit();
        switch (unit) {
            case DAY:
            case MILLISECOND:
                return ScalarType.createDateV2Type();
            default:
                return Type.UNSUPPORTED;
        }
    }

    /** Checks the child count of a nested Arrow field. */
    private static void requireChildren(Field field, int expected) {
        if (field.getChildren().size() != expected) {
            throw new IllegalArgumentException("Invalid Arrow children for Lance field '" + field.getName()
                    + "': expected " + expected + " but found " + field.getChildren().size());
        }
    }
}
