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

package org.apache.doris.nereids.trees.expressions;

import org.apache.doris.nereids.exceptions.UnboundException;
import org.apache.doris.nereids.trees.expressions.functions.Monotonic;
import org.apache.doris.nereids.trees.expressions.functions.MonotonicityUtils;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.shape.UnaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.TemporalConversionProperties;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;

/**
 * cast function.
 */
public class Cast extends Expression implements UnaryExpression, Monotonic {

    // CAST can be from SQL Query or Type Coercion. true for explicitly cast from SQL query.
    protected final boolean isExplicitType; //FIXME: now not useful

    // Some system-inserted casts are part of correctness-sensitive normalization and must fail
    // instead of producing NULL, independently of the session's enable_strict_cast setting.
    protected final boolean isStrict;

    protected final DataType targetType;

    // Capture-only conversion: part of the user-level expression semantics.
    private final boolean spmSemanticCast;

    // Capture-only implicit coercion: retain the pre-coercion operand for frozen SQL.
    private final boolean spmImplicitCoercion;
    // A literal can be replaced during type inference without creating a CAST.
    // Keep its original value only in that case; the child is the normal aligned expression.
    private final Literal spmCoercionSourceLiteral;

    public Cast(Expression child, DataType targetType) {
        this(child, targetType, false, false);
    }

    public Cast(Expression child, DataType targetType, boolean isExplicitType) {
        this(child, targetType, isExplicitType, false);
    }

    public Cast(Expression child, DataType targetType, boolean isExplicitType, boolean isStrict) {
        this(ImmutableList.of(child), targetType, isExplicitType, isStrict);
    }

    protected Cast(List<Expression> child, DataType targetType, boolean isExplicitType) {
        this(child, targetType, isExplicitType, false);
    }

    protected Cast(List<Expression> child, DataType targetType, boolean isExplicitType, boolean isStrict) {
        this(child, targetType, isExplicitType, isStrict, false, false, null);
    }

    private Cast(List<Expression> child, DataType targetType, boolean isExplicitType, boolean isStrict,
            boolean spmSemanticCast, boolean spmImplicitCoercion, Literal spmCoercionSourceLiteral) {
        super(child);
        this.spmSemanticCast = spmSemanticCast;
        this.spmImplicitCoercion = spmImplicitCoercion;
        this.spmCoercionSourceLiteral = spmCoercionSourceLiteral;
        this.targetType = Objects.requireNonNull(targetType, "targetType can not be null");
        this.isExplicitType = isExplicitType;
        this.isStrict = isStrict;
    }

    /** Preserve a function's result conversion without changing the execution attributes of the cast. */
    public Cast withSpmSemanticCast() {
        // A lowering may promote a signature coercion (e.g. VARIANT to JSON for EXPLODE).
        // Replay now needs the conversion itself, so it must no longer unwrap the original operand.
        return new Cast(children, targetType, isExplicitType, isStrict, true, false, null);
    }

    public boolean isSpmSemanticCast() {
        return spmSemanticCast;
    }

    /** Preserve an implicit conversion without changing its execution attributes. */
    public Cast withSpmImplicitCoercion() {
        return withSpmImplicitCoercion(spmCoercionSourceLiteral);
    }

    /** Also preserve a literal replaced by type inference. */
    public Cast withSpmImplicitCoercion(Literal sourceLiteral) {
        Preconditions.checkState(!isExplicitType, "cannot mark an explicit cast as implicit");
        return new Cast(children, targetType, isExplicitType, isStrict, spmSemanticCast, true, sourceLiteral);
    }

    /** The operand before type inference and alignment. */
    public Expression getSpmCoercionOperand() {
        Preconditions.checkState(spmImplicitCoercion, "not a protected implicit coercion");
        return spmCoercionSourceLiteral == null ? child() : spmCoercionSourceLiteral;
    }

    public boolean isSpmImplicitCoercion() {
        return spmImplicitCoercion;
    }

    /** Validation and statistics copies must evaluate the original conversion at the creation value. */
    public Cast withoutSpmProtection() {
        return isSpmProtectedCast() ? new Cast(child(), targetType, isExplicitType, isStrict) : this;
    }

    /** Explicit and semantic casts carry their target into replay even when the input type changes. */
    public boolean isExplicitOrSpmSemanticCast() {
        return isExplicitType || spmSemanticCast;
    }

    /** Capture must not evaluate or simplify away a protected cast. */
    public boolean isSpmProtectedCast() {
        return spmSemanticCast || spmImplicitCoercion;
    }

    @Override
    public boolean isDeterministic() {
        // TIME has no date. These casts supply the date from the current query's clock.
        return child().isNullLiteral() || !containsTimeToDateCast(child().getDataType(), targetType);
    }

    private static boolean containsTimeToDateCast(DataType sourceType, DataType targetType) {
        if (sourceType.equals(targetType)) {
            return false;
        }
        if (sourceType instanceof ArrayType && targetType instanceof ArrayType) {
            return containsTimeToDateCast(((ArrayType) sourceType).getItemType(),
                    ((ArrayType) targetType).getItemType());
        }
        if (sourceType instanceof MapType && targetType instanceof MapType) {
            MapType sourceMap = (MapType) sourceType;
            MapType targetMap = (MapType) targetType;
            return containsTimeToDateCast(sourceMap.getKeyType(), targetMap.getKeyType())
                    || containsTimeToDateCast(sourceMap.getValueType(), targetMap.getValueType());
        }
        if (sourceType instanceof StructType && targetType instanceof StructType) {
            List<StructField> sourceFields = ((StructType) sourceType).getFields();
            List<StructField> targetFields = ((StructType) targetType).getFields();
            // foldable() is called before CheckCast rejects incompatible struct shapes.
            if (sourceFields.size() != targetFields.size()) {
                return false;
            }
            for (int i = 0; i < sourceFields.size(); i++) {
                if (containsTimeToDateCast(sourceFields.get(i).getDataType(), targetFields.get(i).getDataType())) {
                    return true;
                }
            }
            return false;
        }
        return sourceType.isTimeType() && targetType.isDateLikeType();
    }

    @Override
    public boolean foldable() {
        return super.foldable() && !isSpmProtectedCast() && isDeterministic();
    }

    public boolean isExplicitType() {
        return isExplicitType;
    }

    public boolean isStrict() {
        return isStrict;
    }

    @Override
    public DataType getDataType() {
        return targetType;
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitCast(this, context);
    }

    @Override
    public boolean nullable() {
        return castNullable(child().nullable(), child().getDataType(), targetType);
    }

    /**
     * process cast nullable.
     * @param srcNullable src expr is nullable if true
     * @param srcType src expr's type
     * @param targetType target type
     * @return true if result should be nullable
     */
    public static boolean castNullable(boolean srcNullable, DataType srcType, DataType targetType) {
        if (srcNullable) {
            return true;
        }
        // Identity casts are inserted while merging unchanged complex-type siblings. They cannot create NULL,
        // so test exact type equality before the conservative datetime/timestamptz conversion rules below.
        if (srcType.equals(targetType)) {
            return false;
        }
        // Not allowed cast is forbidden in CheckCast, and all the Propagation Nullable cases are handled above
        // and the default return false below.
        // The if branches below only handle 2 cases: always nullable and nullable that may overflow.
        DataType childDataType = srcType;
        // StringLike to other type is always nullable.
        if (childDataType.isStringLikeType() && !targetType.isStringLikeType()) {
            return true;
        } else if (TemporalConversionProperties.hasNullableResult(childDataType, targetType)) {
            return true;
        } else if (childDataType.isTimeType()) {
            // time to tinyint, smallint, int and time is always nullable.
            return targetType.isTinyIntType() || targetType.isSmallIntType() || targetType.isIntegerType()
                    || targetType.isTimeType();
        } else if (childDataType.isIntegralType()) {
            // integral to integral
            if (targetType.isIntegralType()) {
                if (childDataType.isLargeIntType() && !targetType.isLargeIntType()) {
                    return true;
                }
                if (childDataType.isBigIntType() && !targetType.isLargeIntType() && !targetType.isBigIntType()) {
                    return true;
                }
                if (childDataType.isIntegerType() && (targetType.isSmallIntType() || targetType.isTinyIntType())) {
                    return true;
                }
                return childDataType.isSmallIntType() && targetType.isTinyIntType();
            } else if (targetType.isDecimalLikeType()) {
                // Integral to decimal
                int range = targetType.isDecimalV2Type() ? DecimalV2Type.EXECUTION_RANGE
                        : ((DecimalV3Type) targetType).getRange();
                if (childDataType.isTinyIntType() && range < TinyIntType.RANGE) {
                    return true;
                } else if (childDataType.isSmallIntType() && range < SmallIntType.RANGE) {
                    return true;
                } else if (childDataType.isIntegerType() && range < IntegerType.RANGE) {
                    return true;
                } else if (childDataType.isBigIntType() && range < BigIntType.RANGE) {
                    return true;
                } else {
                    return childDataType.isLargeIntType() && range < LargeIntType.RANGE;
                }
            } else if (targetType.isDateLikeType() || targetType.isTimeType()) {
                // integral to date like and time is always nullable.
                return true;
            }
        } else if (childDataType.isFloatType() || childDataType.isDoubleType()) {
            // Double/Float to integral, decimal, date like and time are always nullable.
            return targetType.isIntegralType() || targetType.isDecimalLikeType()
                    || targetType.isDateLikeType() || targetType.isTimeType();
        } else if (childDataType.isDecimalLikeType()) {
            // Decimal to integral
            if (targetType.isIntegralType()) {
                int range = 0;
                if (childDataType.isDecimalV2Type()) {
                    range = DecimalV2Type.EXECUTION_RANGE;
                } else {
                    range = ((DecimalV3Type) childDataType).getRange();
                }
                if (range >= LargeIntType.RANGE) {
                    return true;
                }
                if (targetType.isTinyIntType() && range >= TinyIntType.RANGE) {
                    return true;
                }
                if (targetType.isSmallIntType() && range >= SmallIntType.RANGE) {
                    return true;
                }
                if (targetType.isIntegerType() && range >= IntegerType.RANGE) {
                    return true;
                }
                return targetType.isBigIntType() && range >= BigIntType.RANGE;
            } else if (targetType.isDecimalLikeType()) {
                // Decimal to decimal
                if (childDataType.isDecimalV2Type() && targetType.isDecimalV3Type()) {
                    DecimalV2Type sourceDecimal = (DecimalV2Type) childDataType;
                    DecimalV3Type targetDecimal = (DecimalV3Type) targetType;
                    int sourceRange = sourceDecimal.getRange();
                    int targetRange = targetDecimal.getRange();
                    // DECIMALV2 values are evaluated as DECIMAL(27, 9), but BE's D2-to-D3
                    // specialization deliberately uses the source type's original precision and
                    // scale to decide whether its physical result is ColumnNullable. It applies
                    // this wrapper in both strict and non-strict modes. Mirror that decision here;
                    // otherwise VExpr rejects the nullable BE column against a non-nullable FE slot.
                    return sourceRange > targetRange
                            || (sourceRange == targetRange
                                && sourceDecimal.getScale() > targetDecimal.getScale());
                }
                int targetRange = targetType.isDecimalV2Type() ? DecimalV2Type.EXECUTION_RANGE
                        : ((DecimalV3Type) targetType).getRange();
                int sourceRange = childDataType.isDecimalV2Type() ? DecimalV2Type.EXECUTION_RANGE
                        : ((DecimalV3Type) childDataType).getRange();
                if (sourceRange > targetRange) {
                    return true;
                }
                if (sourceRange < targetRange) {
                    return false;
                }
                // When source range == target range, if source precision is larger than target precision,
                // it is possible to be null when fraction part overflow.
                // e.g. decimal(3, 2) to decimal(2, 1), 9.99 to decimal(2, 1) overflow, result is null.
                int targetPrecision = targetType.isDecimalV2Type() ? DecimalV2Type.EXECUTION_PRECISION
                        : ((DecimalV3Type) targetType).getPrecision();
                int sourcePrecision = childDataType.isDecimalV2Type() ? DecimalV2Type.EXECUTION_PRECISION
                        : ((DecimalV3Type) childDataType).getPrecision();
                return sourcePrecision > targetPrecision;
            } else if (targetType.isTimeType() || targetType.isDateLikeType()) {
                //Decimal to date like and time are always nullable.
                return true;
            }
        } else if (childDataType.isBooleanType() && targetType.isDecimalLikeType()) {
            // Boolean to decimal
            return (targetType.isDecimalV2Type() ? DecimalV2Type.EXECUTION_RANGE
                    : ((DecimalV3Type) targetType).getRange()) < 1;
        } else if (childDataType.isJsonType() && !targetType.isJsonType()) {
            // Json to other type is always nullable
            return true;
        } else if (childDataType.isVariantType() && !targetType.isVariantType()) {
            // Variant values can have a shape that is incompatible with the target type.
            return true;
        }
        return false;
    }

    /**
     * Whether converting a non-null value can fail. A strict CAST reports such a failure as an
     * error; a non-strict CAST may produce NULL, including inside an ARRAY, MAP, or STRUCT;
     * TRY_CAST can turn a reported error into NULL. This property is independent of the input's
     * nullability and of the cast mode. It is conservative for conversions without a proven
     * failure-free BE implementation. It does not cover unrelated execution errors.
     */
    public boolean mayFailOnNonNullInput() {
        return mayFailOnNonNullInput(child().getDataType(), targetType);
    }

    /** Whether the BE conversion from sourceType to targetType can fail on a non-null input. */
    public static boolean mayFailOnNonNullInput(DataType sourceType, DataType targetType) {
        if (sourceType.equals(targetType)) {
            return false;
        }
        if (sourceType instanceof ArrayType && targetType instanceof ArrayType) {
            return mayFailOnNonNullInput(((ArrayType) sourceType).getItemType(),
                    ((ArrayType) targetType).getItemType());
        }
        if (sourceType instanceof MapType && targetType instanceof MapType) {
            MapType sourceMap = (MapType) sourceType;
            MapType targetMap = (MapType) targetType;
            return mayFailOnNonNullInput(sourceMap.getKeyType(), targetMap.getKeyType())
                    || mayFailOnNonNullInput(sourceMap.getValueType(), targetMap.getValueType());
        }
        if (sourceType instanceof StructType && targetType instanceof StructType) {
            List<StructField> sourceFields = ((StructType) sourceType).getFields();
            List<StructField> targetFields = ((StructType) targetType).getFields();
            if (sourceFields.size() != targetFields.size()) {
                return true;
            }
            for (int i = 0; i < sourceFields.size(); i++) {
                StructField sourceField = sourceFields.get(i);
                StructField targetField = targetFields.get(i);
                if ((sourceField.isNullable() && !targetField.isNullable())
                        || mayFailOnNonNullInput(sourceField.getDataType(), targetField.getDataType())) {
                    return true;
                }
            }
            return false;
        }

        // BE casts to a character type through to_string_batch for these source types.
        // JSON and VARIANT take separate paths and are intentionally left conservative.
        boolean concreteNumber = (sourceType.isIntegralType() && sourceType.width() > 0)
                || sourceType.isFloatLikeType() || sourceType.isDecimalLikeType();
        if (targetType.isStringLikeType()) {
            return !(sourceType.isStringLikeType() || sourceType.isBooleanType() || concreteNumber
                    || sourceType.isDateLikeType() || sourceType.isTimeType()
                    || sourceType.isArrayType() || sourceType.isMapType() || sourceType.isStructType());
        }
        // The number-to-boolean and number-to-floating BE kernels cannot report a conversion
        // failure. Precision loss (including floating overflow to infinity) is not a failure.
        if (targetType.isBooleanType() || targetType.isFloatLikeType()) {
            return !(sourceType.isBooleanType() || concreteNumber);
        }
        // All Doris integral types are signed; a cast to an equal or wider integral type fits.
        if (sourceType.isIntegralType() && sourceType.width() > 0
                && targetType.isIntegralType() && targetType.width() > 0) {
            return sourceType.width() > targetType.width();
        }
        if (sourceType.isBooleanType() && targetType.isIntegralType() && targetType.width() > 0) {
            return false;
        }
        // CastToInt::from_datetime encodes DATE as YYYYMMDD (at most 99991231) and
        // local timestamps as YYYYMMDDhhmmss, dropping fractional seconds.
        if (sourceType.isDateType() || sourceType.isDateV2Type()) {
            return !targetType.isIntegerType() && !targetType.isBigIntType() && !targetType.isLargeIntType();
        }
        // TIME uses signed microseconds. Even 838:59:59.999999 fits BIGINT, but 01:00:00 overflows INT.
        if (sourceType.isDateTimeType() || sourceType.isDateTimeV2Type() || sourceType.isTimeStampNsType()
                || sourceType.isTimeType()) {
            return !targetType.isBigIntType() && !targetType.isLargeIntType();
        }
        return true;
    }

    @Override
    public Cast withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        return new Cast(children, targetType, isExplicitType, isStrict,
                spmSemanticCast, spmImplicitCoercion, spmCoercionSourceLiteral);
    }

    /** Return this cast with a different immutable target type. */
    public Cast withTargetType(DataType targetType) {
        return this.targetType.equals(targetType)
                ? this : new Cast(children, targetType, isExplicitType, isStrict,
                        spmSemanticCast, spmImplicitCoercion, spmCoercionSourceLiteral);
    }

    @Override
    public String computeToSql() throws UnboundException {
        return "cast(" + child().toSql() + " as " + targetType.toSql() + ")";
    }

    @Override
    public String shapeInfo() {
        return "cast(" + child().shapeInfo() + " as " + targetType.toSql() + ")";
    }

    @Override
    public String toString() {
        return "cast(" + child() + " as " + targetType + ")";
    }

    @Override
    public String toDigest() {
        StringBuilder sb = new StringBuilder();
        sb.append("cast(")
                .append(child().toDigest())
                .append(" as ")
                .append(targetType)
                .append(")");
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (!super.equals(o)) {
            return false;
        }
        Cast cast = (Cast) o;
        return isStrict == cast.isStrict && spmSemanticCast == cast.spmSemanticCast
                && spmImplicitCoercion == cast.spmImplicitCoercion
                && Objects.equals(targetType, cast.targetType)
                && Objects.equals(spmCoercionSourceLiteral, cast.spmCoercionSourceLiteral)
                && (spmCoercionSourceLiteral == null
                        || spmCoercionSourceLiteral.getDataType()
                                .equals(cast.spmCoercionSourceLiteral.getDataType()));
    }

    @Override
    public int computeHashCode() {
        int hash = Objects.hash(super.computeHashCode(), targetType, isStrict);
        if (spmSemanticCast) {
            hash = ~hash;
        }
        return spmImplicitCoercion
                ? Objects.hash(~hash, spmCoercionSourceLiteral,
                        spmCoercionSourceLiteral == null ? null : spmCoercionSourceLiteral.getDataType())
                : hash;
    }

    @Override
    public boolean isPositive() {
        return true;
    }

    @Override
    public int getMonotonicFunctionChildIndex() {
        return 0;
    }

    @Override
    public Expression withConstantArgs(Expression literal) {
        return new Cast(ImmutableList.of(literal), targetType, isExplicitType, isStrict,
                spmSemanticCast, false, null);
    }

    @Override
    public boolean isMonotonic(Literal lower, Literal upper) {
        return MonotonicityUtils.isDateLikeCastMonotonic(child().getDataType(), targetType, lower, upper);
    }
}
