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
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * cast function.
 */
public class Cast extends Expression implements UnaryExpression, Monotonic {

    // CAST can be from SQL Query or Type Coercion. true for explicitly cast from SQL query.
    protected final boolean isExplicitType; //FIXME: now not useful

    // Some system-inserted casts are part of correctness-sensitive normalization and must fail
    // instead of producing NULL, independently of the session's enable_strict_cast setting.
    protected final boolean isStrict;
    // Comparison-inserted casts retain the source range when folding an out-of-domain literal.
    protected final boolean isComparisonCoercion;
    // An unresolved bound needs the source range after folding; its cast stays distinct from an explicit cast.
    protected final boolean deferredComparisonRange;

    protected final DataType targetType;

    public Cast(Expression child, DataType targetType) {
        this(child, targetType, false, false);
    }

    public Cast(Expression child, DataType targetType, boolean isExplicitType) {
        this(child, targetType, isExplicitType, false);
    }

    public Cast(Expression child, DataType targetType, boolean isExplicitType, boolean isStrict) {
        this(ImmutableList.of(child), targetType, isExplicitType, isStrict, false, false);
    }

    protected Cast(List<Expression> child, DataType targetType, boolean isExplicitType) {
        this(child, targetType, isExplicitType, false);
    }

    protected Cast(List<Expression> child, DataType targetType, boolean isExplicitType, boolean isStrict) {
        this(child, targetType, isExplicitType, isStrict, false, false);
    }

    protected Cast(List<Expression> child, DataType targetType, boolean isExplicitType, boolean isStrict,
            boolean isComparisonCoercion, boolean deferredComparisonRange) {
        super(child);
        this.targetType = Objects.requireNonNull(targetType, "targetType can not be null");
        this.isExplicitType = isExplicitType;
        this.isStrict = isStrict;
        this.isComparisonCoercion = isComparisonCoercion;
        this.deferredComparisonRange = deferredComparisonRange;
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

    public boolean requiresBeDecimalCast() {
        return containsBeDecimalCast(child().getDataType(), targetType);
    }

    /** Whether FE folding this decimal literal to FLOAT or DOUBLE produces the BE cast's exact bits. */
    public boolean hasSameFeAndBeFloatingValue(DecimalV3Literal literal) {
        Optional<Double> beValue = getBeFloatingValue(literal);
        if (!beValue.isPresent()) {
            return false;
        }
        if (targetType.isFloatType()) {
            return Float.floatToRawIntBits(beValue.get().floatValue())
                    == Float.floatToRawIntBits(literal.getBigDecimalValue().floatValue());
        }
        return Double.doubleToRawLongBits(beValue.get())
                == Double.doubleToRawLongBits(literal.getBigDecimalValue().doubleValue());
    }

    /** Compute the BE floating value when the decimal storage conversion is known exactly. */
    public Optional<Double> getBeFloatingValue(DecimalV3Literal literal) {
        if (!(child().getDataType() instanceof DecimalV3Type) || !targetType.isFloatLikeType()) {
            return Optional.empty();
        }
        DecimalV3Type sourceType = (DecimalV3Type) child().getDataType();
        if (sourceType.getPrecision() <= 0 || sourceType.getScale() < 0) {
            return Optional.empty();
        }
        BigDecimal value = literal.getBigDecimalValue();
        if (value.stripTrailingZeros().scale() > sourceType.getScale()) {
            return Optional.empty();
        }
        BigInteger unscaled = value.setScale(sourceType.getScale(), RoundingMode.UNNECESSARY).unscaledValue();
        BigInteger scaleMultiplier = BigInteger.TEN.pow(sourceType.getScale());
        if (unscaled.abs().compareTo(BigInteger.TEN.pow(sourceType.getPrecision())) >= 0) {
            return Optional.empty();
        }
        if (sourceType.getPrecision() > 38) {
            // Wide integers pass through long double in BE; only stable final double bits prove this division.
            boolean stableOperands = hasStableWideToDouble(unscaled)
                    && hasStableWideToDouble(scaleMultiplier);
            if (!stableOperands && unscaled.signum() != 0 && !unscaled.abs().equals(scaleMultiplier)) {
                return Optional.empty();
            }
        }
        double beValue = unscaled.doubleValue() / scaleMultiplier.doubleValue();
        if (targetType.isFloatType()) {
            float floatValue = (float) beValue;
            return Float.isFinite(floatValue) ? Optional.of((double) floatValue) : Optional.empty();
        }
        return Double.isFinite(beValue) ? Optional.of(beValue) : Optional.empty();
    }

    private static boolean isExactSingleLimbDouble(BigInteger value) {
        BigInteger magnitude = value.abs();
        return magnitude.signum() == 0 || (magnitude.bitLength() <= 64
                && magnitude.bitLength() - magnitude.getLowestSetBit() <= 53);
    }

    private static boolean hasStableWideToDouble(BigInteger value) {
        BigInteger magnitude = value.abs();
        if (isExactSingleLimbDouble(magnitude)) {
            return true;
        }
        BigDecimal exact = new BigDecimal(magnitude);
        // Four limbs use at most twelve rounded operations; at precision >= 64 their relative error is < 2^-59.
        BigDecimal error = exact.divide(new BigDecimal(BigInteger.ONE.shiftLeft(59)));
        long roundedBits = Double.doubleToRawLongBits(magnitude.doubleValue());
        if (Double.doubleToRawLongBits(exact.subtract(error).doubleValue()) != roundedBits
                || Double.doubleToRawLongBits(exact.add(error).doubleValue()) != roundedBits) {
            return false;
        }
        // When long double has only binary64 precision, reproduce BE's limb recurrence directly.
        BigInteger limbMask = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
        double base = limbMask.doubleValue();
        double lowPrecision = 0;
        for (int i = 3; i >= 0; i--) {
            double previous = lowPrecision;
            lowPrecision *= base;
            lowPrecision += previous;
            lowPrecision += magnitude.shiftRight(64 * i).and(limbMask).doubleValue();
        }
        return Double.doubleToRawLongBits(lowPrecision) == roundedBits;
    }

    private static boolean containsBeDecimalCast(DataType source, DataType target) {
        if (source.isDecimalV2Type() && target.isFloatLikeType()) {
            // BE divides the unscaled V2 integer in binary64 before narrowing, which can differ from FE rounding.
            return true;
        }
        if (source.isDecimalV3Type()) {
            // FE and BE may round DecimalV3 to floating point differently; BE also owns V2 cast errors.
            return target.isFloatLikeType() || target.isDecimalV2Type();
        }
        if (source instanceof ArrayType && target instanceof ArrayType) {
            return containsBeDecimalCast(((ArrayType) source).getItemType(), ((ArrayType) target).getItemType());
        }
        if (source instanceof MapType && target instanceof MapType) {
            return containsBeDecimalCast(((MapType) source).getKeyType(), ((MapType) target).getKeyType())
                    || containsBeDecimalCast(((MapType) source).getValueType(), ((MapType) target).getValueType());
        }
        if (source instanceof StructType && target instanceof StructType) {
            List<StructField> sourceFields = ((StructType) source).getFields();
            List<StructField> targetFields = ((StructType) target).getFields();
            if (sourceFields.size() != targetFields.size()) {
                return true;
            }
            for (int i = 0; i < sourceFields.size(); i++) {
                if (containsBeDecimalCast(sourceFields.get(i).getDataType(), targetFields.get(i).getDataType())) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public boolean foldable() {
        return isDeterministic();
    }

    public boolean isExplicitType() {
        return isExplicitType;
    }

    public boolean isStrict() {
        return isStrict;
    }

    public boolean isComparisonCoercion() {
        return isComparisonCoercion;
    }

    public Cast asComparisonCoercion() {
        return new Cast(children, targetType, isExplicitType, isStrict, true, false);
    }

    public Cast asDeferredComparisonRange() {
        return new Cast(children, targetType, isExplicitType, isStrict, false, true);
    }

    public boolean preservesComparisonRange() {
        return isComparisonCoercion || deferredComparisonRange;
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
        if (isComparisonCoercion && child() instanceof IntegerLikeLiteral && targetType instanceof DecimalV3Type) {
            IntegerLikeLiteral literal = (IntegerLikeLiteral) child();
            int integerDigits = literal.getBigDecimalValue().precision();
            if (literal.getBigDecimalValue().signum() == 0
                    || integerDigits <= ((DecimalV3Type) targetType).getRange()) {
                // A representable comparison constant cannot become NULL just because its source type is wide.
                return false;
            }
        }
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
        return true;
    }

    @Override
    public Cast withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        return new Cast(children, targetType, isExplicitType, isStrict,
                isComparisonCoercion, deferredComparisonRange);
    }

    /** Return this cast with a different immutable target type. */
    public Cast withTargetType(DataType targetType) {
        return this.targetType.equals(targetType)
                ? this : new Cast(children, targetType, isExplicitType, isStrict,
                        isComparisonCoercion, deferredComparisonRange);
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
        return isStrict == cast.isStrict && isComparisonCoercion == cast.isComparisonCoercion
                && deferredComparisonRange == cast.deferredComparisonRange
                && Objects.equals(targetType, cast.targetType);
    }

    @Override
    public int computeHashCode() {
        return Objects.hash(super.computeHashCode(), targetType, isStrict,
                isComparisonCoercion, deferredComparisonRange);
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
        return withChildren(ImmutableList.of(literal));
    }

    @Override
    public boolean isMonotonic(Literal lower, Literal upper) {
        return MonotonicityUtils.isDateLikeCastMonotonic(child().getDataType(), targetType, lower, upper);
    }
}
