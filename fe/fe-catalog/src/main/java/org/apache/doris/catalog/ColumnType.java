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

package org.apache.doris.catalog;

import org.apache.doris.common.DdlException;
import org.apache.doris.common.io.Text;
import org.apache.doris.persist.gson.GsonUtilsCatalog;

import com.google.common.base.Preconditions;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 这个是对Column类型的一个封装，对于大多数类型，primitive type足够了，这里有两个例外需要用到这个信息
 * 1. 对于decimal，character这种有一些附加信息的
 * 2. 如果在未来需要增加嵌套类型，那么这个ColumnType就是必须的了
 */
public abstract class ColumnType {
    private static Boolean[][] schemaChangeMatrix;

    static {
        schemaChangeMatrix = new Boolean[PrimitiveType.BINARY.ordinal() + 1][PrimitiveType.BINARY.ordinal() + 1];

        for (int i = 0; i < schemaChangeMatrix.length; i++) {
            for (int j = 0; j < schemaChangeMatrix[i].length; j++) {
                schemaChangeMatrix[i][j] = i == j;
            }
        }

        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.SMALLINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.INT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.BIGINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.LARGEINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TINYINT.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.INT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.BIGINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.LARGEINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.SMALLINT.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.BIGINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.LARGEINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.DATE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.INT.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.BIGINT.ordinal()][PrimitiveType.LARGEINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.BIGINT.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.BIGINT.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.BIGINT.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.BIGINT.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.LARGEINT.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.LARGEINT.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.LARGEINT.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.LARGEINT.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.FLOAT.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.FLOAT.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.FLOAT.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DOUBLE.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DOUBLE.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.TINYINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.SMALLINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.INT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.BIGINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.LARGEINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.DATE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.DATEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.STRING.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.VARCHAR.ordinal()][PrimitiveType.JSONB.ordinal()] = true;
        // could not change varchar to char cuz varchar max length is larger than char

        schemaChangeMatrix[PrimitiveType.STRING.ordinal()][PrimitiveType.JSONB.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.JSONB.ordinal()][PrimitiveType.STRING.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.JSONB.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.TINYINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.SMALLINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.INT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.BIGINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.LARGEINT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.FLOAT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.DOUBLE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.DATE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.CHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.CHAR.ordinal()][PrimitiveType.STRING.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DECIMALV2.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMALV2.ordinal()][PrimitiveType.STRING.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMALV2.ordinal()][PrimitiveType.DECIMAL32.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMALV2.ordinal()][PrimitiveType.DECIMAL64.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMALV2.ordinal()][PrimitiveType.DECIMAL128.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DECIMAL32.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL32.ordinal()][PrimitiveType.STRING.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL32.ordinal()][PrimitiveType.DECIMALV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL32.ordinal()][PrimitiveType.DECIMAL64.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL32.ordinal()][PrimitiveType.DECIMAL128.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DECIMAL64.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL64.ordinal()][PrimitiveType.STRING.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL64.ordinal()][PrimitiveType.DECIMAL32.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL64.ordinal()][PrimitiveType.DECIMALV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL64.ordinal()][PrimitiveType.DECIMAL128.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DECIMAL128.ordinal()][PrimitiveType.VARCHAR.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL128.ordinal()][PrimitiveType.STRING.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL128.ordinal()][PrimitiveType.DECIMAL32.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL128.ordinal()][PrimitiveType.DECIMAL64.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DECIMAL128.ordinal()][PrimitiveType.DECIMALV2.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DATETIME.ordinal()][PrimitiveType.DATE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATE.ordinal()][PrimitiveType.DATETIME.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATETIME.ordinal()][PrimitiveType.DATEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATE.ordinal()][PrimitiveType.DATETIMEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATETIME.ordinal()][PrimitiveType.DATETIMEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATE.ordinal()][PrimitiveType.TIMESTAMP_NS.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATETIME.ordinal()][PrimitiveType.TIMESTAMP_NS.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATE.ordinal()][PrimitiveType.DATEV2.ordinal()] = true;

        schemaChangeMatrix[PrimitiveType.DATETIMEV2.ordinal()][PrimitiveType.DATE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TIMESTAMP_NS.ordinal()][PrimitiveType.DATE.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATEV2.ordinal()][PrimitiveType.DATETIME.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATETIMEV2.ordinal()][PrimitiveType.DATEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TIMESTAMP_NS.ordinal()][PrimitiveType.DATEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATEV2.ordinal()][PrimitiveType.DATETIMEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATEV2.ordinal()][PrimitiveType.TIMESTAMP_NS.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATETIMEV2.ordinal()][PrimitiveType.DATETIME.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TIMESTAMP_NS.ordinal()][PrimitiveType.DATETIME.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATEV2.ordinal()][PrimitiveType.DATE.ordinal()] = true;

        // we should support schema change between different precision
        schemaChangeMatrix[PrimitiveType.DATETIMEV2.ordinal()][PrimitiveType.DATETIMEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.DATETIMEV2.ordinal()][PrimitiveType.TIMESTAMP_NS.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TIMESTAMP_NS.ordinal()][PrimitiveType.DATETIMEV2.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.TIMESTAMP_NS.ordinal()][PrimitiveType.TIMESTAMP_NS.ordinal()] = true;

        // Currently, we do not support schema change between complex types with subtypes.
        schemaChangeMatrix[PrimitiveType.ARRAY.ordinal()][PrimitiveType.ARRAY.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.STRUCT.ordinal()][PrimitiveType.STRUCT.ordinal()] = true;
        schemaChangeMatrix[PrimitiveType.MAP.ordinal()][PrimitiveType.MAP.ordinal()] = true;
    }

    static boolean isSchemaChangeAllowed(Type lhs, Type rhs) {
        return schemaChangeMatrix[lhs.getPrimitiveType().ordinal()][rhs.getPrimitiveType().ordinal()];
    }

    /**
     * Used for checking type length changing.
     * Currently, type length is only meaningful for string types{@link Type#isStringType()},
     * see {@link ScalarType#len}.
     */
    public static void checkForTypeLengthChange(Type src, Type dst) throws DdlException {
        final int srcTypeLen = src.getLength();
        final int dstTypeLen = dst.getLength();
        if (srcTypeLen < 0 || dstTypeLen < 0) {
            // type length is negative means that it is meaningless, just return
            return;
        }
        if (srcTypeLen > dstTypeLen) {
            throw new DdlException(
                    String.format("Shorten type length is prohibited, srcType=%s, dstType=%s", src.toSql(),
                            dst.toSql()));
        }
    }

    private static boolean checkSupportSchemaChangeForNestedPrimitive(Type checkType, Type other,
            boolean allowNestedTypePromotion) throws DdlException {
        if (checkType.getPrimitiveType() == PrimitiveType.VARCHAR
                && other.getPrimitiveType() == PrimitiveType.VARCHAR) {
            checkForTypeLengthChange(checkType, other);
            return true;
        }

        if (checkType.equals(other)) {
            return true;
        }

        // An internal table applies a complex-column type change as a light schema change, which only
        // updates the metadata: old segments keep their nested values in the original encoding, and BE
        // decodes them with the new type. Changing a nested value's type (for example ARRAY<INT> to
        // ARRAY<BIGINT>) would therefore misread the old data, so only the Iceberg check may promote.
        if (!allowNestedTypePromotion) {
            return false;
        }
        return isSupportedIcebergNestedDecimalPromotion(checkType, other)
                || isSupportedStrictNestedPrimitivePromotion(checkType, other);
    }

    // Strict nested promotion rule for Iceberg complex column schema evolution. Internal tables do not
    // use it, see checkSupportSchemaChangeForNestedPrimitive. Do not reuse schemaChangeMatrix here,
    // because it includes Doris internal cast/rewrite conversions that are not valid nested metadata
    // changes.
    static boolean isSupportedStrictNestedPrimitivePromotion(Type src, Type dst) {
        return isSupportedStrictNestedIntegerPromotion(src.getPrimitiveType(), dst.getPrimitiveType())
                || isSupportedStrictNestedFloatingPointPromotion(src.getPrimitiveType(), dst.getPrimitiveType());
    }

    private static boolean isSupportedStrictNestedIntegerPromotion(PrimitiveType srcType, PrimitiveType dstType) {
        // These are safe promotions that don't lose integer precision:
        // - TINYINT -> SMALLINT, INT, BIGINT, LARGEINT
        // - SMALLINT -> INT, BIGINT, LARGEINT
        // - INT -> BIGINT, LARGEINT
        // - BIGINT -> LARGEINT
        if (srcType == PrimitiveType.TINYINT) {
            return dstType == PrimitiveType.SMALLINT || dstType == PrimitiveType.INT
                    || dstType == PrimitiveType.BIGINT || dstType == PrimitiveType.LARGEINT;
        }
        if (srcType == PrimitiveType.SMALLINT) {
            return dstType == PrimitiveType.INT || dstType == PrimitiveType.BIGINT
                    || dstType == PrimitiveType.LARGEINT;
        }
        if (srcType == PrimitiveType.INT) {
            return dstType == PrimitiveType.BIGINT || dstType == PrimitiveType.LARGEINT;
        }
        return srcType == PrimitiveType.BIGINT && dstType == PrimitiveType.LARGEINT;
    }

    private static boolean isSupportedStrictNestedFloatingPointPromotion(
            PrimitiveType srcType, PrimitiveType dstType) {
        return srcType == PrimitiveType.FLOAT && dstType == PrimitiveType.DOUBLE;
    }

    // Iceberg decimal promotion is metadata-only and only allows precision widening with the
    // same scale: decimal(P, S) -> decimal(P', S), where P' >= P.
    // Scale is part of decimal value interpretation. For example, the same unscaled value 123
    // means 12.3 with scale 1, but 1.23 with scale 2. If scale changes without rewriting old
    // files, historical values would be decoded differently, so decimal(5, 1) -> decimal(10, 2)
    // must be rejected here.
    static boolean isSupportedIcebergNestedDecimalPromotion(Type src, Type dst) {
        if (!(src instanceof ScalarType) || !(dst instanceof ScalarType)) {
            return false;
        }
        PrimitiveType srcType = src.getPrimitiveType();
        PrimitiveType dstType = dst.getPrimitiveType();
        if (!isDecimalType(srcType) || !isDecimalType(dstType)) {
            return false;
        }

        ScalarType srcDecimal = (ScalarType) src;
        ScalarType dstDecimal = (ScalarType) dst;
        return srcDecimal.getScalarScale() == dstDecimal.getScalarScale()
                && srcDecimal.getScalarPrecision() <= dstDecimal.getScalarPrecision();
    }

    private static boolean isDecimalType(PrimitiveType type) {
        return type.isDecimalV3Type() || type == PrimitiveType.DECIMALV2;
    }

    private static void validateStructFieldCompatibility(StructField originalField, StructField newField,
            boolean allowNestedTypePromotion) throws DdlException {
        // check field name
        if (!originalField.getName().equals(newField.getName())) {
            throw new DdlException(
                    "Cannot rename struct field from '" + originalField.getName() + "' to '" + newField.getName()
                            + "'");
        }

        Type originalType = originalField.getType();
        Type newType = newField.getType();

        // deal with type change
        if (!originalType.equals(newType)) {
            checkSupportSchemaChangeForComplexType(originalType, newType, true, allowNestedTypePromotion);
        }
    }

    // This method defines the complex type which is struct, array, map if nested char-type
    // to support the schema-change behavior of length growth.
    public static void checkSupportSchemaChangeForComplexType(Type checkType, Type other, boolean nested)
            throws DdlException {
        checkSupportSchemaChangeForComplexType(checkType, other, nested, false);
    }

    public static void checkSupportIcebergSchemaChangeForComplexType(Type checkType, Type other, boolean nested)
            throws DdlException {
        checkSupportSchemaChangeForComplexType(checkType, other, nested, true);
    }

    private static void checkSupportSchemaChangeForComplexType(Type checkType, Type other, boolean nested,
            boolean allowNestedTypePromotion) throws DdlException {
        if (checkType.isStructType() && other.isStructType()) {
            StructType thisStructType = (StructType) checkType;
            StructType otherStructType = (StructType) other;

            // now we only support add new field for struct type
            if (thisStructType.getFields().size() > otherStructType.getFields().size()) {
                throw new DdlException("Cannot reduce struct fields from " + checkType.toSql() + " to "
                        + other.toSql());
            }

            Set<String> existingNames = new HashSet<>();
            List<StructField> originalFields = thisStructType.getFields();
            List<StructField> newFields = otherStructType.getFields();

            // check each original field compatibility
            for (int i = 0; i < originalFields.size(); i++) {
                StructField originalField = originalFields.get(i);
                StructField newField = newFields.get(i);

                validateStructFieldCompatibility(originalField, newField, allowNestedTypePromotion);
                existingNames.add(originalField.getName());
            }

            // check appended field names do not conflict with existing or earlier appended fields
            for (int i = originalFields.size(); i < otherStructType.getFields().size(); i++) {
                String newFieldName = otherStructType.getFields().get(i).getName();
                if (!existingNames.add(newFieldName)) {
                    throw new DdlException("Added struct field '" + newFieldName + "' conflicts with existing field");
                }
            }
        } else if (checkType.isArrayType()) {
            if (!other.isArrayType()) {
                throw new DdlException("Cannot change " + checkType.toSql() + " to " + other.toSql());
            }
            checkSupportSchemaChangeForComplexType(((ArrayType) checkType).getItemType(),
                    ((ArrayType) other).getItemType(), true, allowNestedTypePromotion);
        } else if (checkType.isMapType() && other.isMapType()) {
            checkSupportSchemaChangeForComplexType(((MapType) checkType).getKeyType(),
                    ((MapType) other).getKeyType(), true, allowNestedTypePromotion);
            checkSupportSchemaChangeForComplexType(((MapType) checkType).getValueType(),
                    ((MapType) other).getValueType(), true, allowNestedTypePromotion);
        } else {
            // Support safe type promotions for nested primitive types
            // if nested is false, we do not check return value.
            if (nested && !checkSupportSchemaChangeForNestedPrimitive(checkType, other,
                    allowNestedTypePromotion)) {
                throw new DdlException(
                        "Cannot change " + checkType.toSql() + " to " + other.toSql() + " in nested types");
            }
        }
    }

    public static void write(DataOutput out, Type type) throws IOException {
        Preconditions.checkArgument(type.isScalarType() || type.isAggStateType()
                        || type.isArrayType() || type.isMapType() || type.isStructType() || type.isFileType(),
                "not support serialize this type " + type.toSql());
        Text.writeString(out, GsonUtilsCatalog.GSON.toJson(type));
    }

    public static Type read(DataInput in) throws IOException {
        return GsonUtilsCatalog.GSON.fromJson(Text.readString(in), Type.class);
    }
}
