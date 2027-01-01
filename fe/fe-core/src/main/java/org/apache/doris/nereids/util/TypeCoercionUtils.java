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

package org.apache.doris.nereids.util;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.annotation.Developing;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.exceptions.UnboundException;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.BinaryArithmetic;
import org.apache.doris.nereids.trees.expressions.BinaryOperator;
import org.apache.doris.nereids.trees.expressions.BitAnd;
import org.apache.doris.nereids.trees.expressions.BitNot;
import org.apache.doris.nereids.trees.expressions.BitOr;
import org.apache.doris.nereids.trees.expressions.BitXor;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.FlightSqlPlaceholder;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IntegralDivide;
import org.apache.doris.nereids.trees.expressions.Mod;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Ceil;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Floor;
import org.apache.doris.nereids.trees.expressions.functions.scalar.GreatestLeast;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Round;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.MapLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NumericLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Result;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.expressions.literal.format.DateTimeChecker;
import org.apache.doris.nereids.trees.expressions.literal.format.FloatChecker;
import org.apache.doris.nereids.trees.expressions.literal.format.IntegerChecker;
import org.apache.doris.nereids.trees.expressions.literal.format.TimeChecker;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IPv4Type;
import org.apache.doris.nereids.types.IPv6Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.UuidType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.types.coercion.AdjustableScaleTimeType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.nereids.types.coercion.ComplexDataType;
import org.apache.doris.nereids.types.coercion.DateLikeType;
import org.apache.doris.nereids.types.coercion.FractionalType;
import org.apache.doris.nereids.types.coercion.IntegralType;
import org.apache.doris.nereids.types.coercion.NumericType;
import org.apache.doris.nereids.types.coercion.PrimitiveType;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Utils for type coercion.
 */
public class TypeCoercionUtils {
    /**
     * numeric type precedence for type promotion.
     * bigger numeric has smaller ordinal
     */
    public static final List<DataType> NUMERIC_PRECEDENCE = ImmutableList.of(
            DoubleType.INSTANCE,
            FloatType.INSTANCE,
            LargeIntType.INSTANCE,
            BigIntType.INSTANCE,
            IntegerType.INSTANCE,
            SmallIntType.INSTANCE,
            TinyIntType.INSTANCE
    );

    private static final int HAS_TIMESTAMP_NS = 1;
    private static final int HAS_OTHER_DATE_LIKE = 2;
    private static final int HAS_BOTH_TEMPORAL_FAMILIES = HAS_TIMESTAMP_NS | HAS_OTHER_DATE_LIKE;

    private static final Logger LOG = LogManager.getLogger(TypeCoercionUtils.class);
    private static final Set<String> UNSUPPORTED_VARBINARY_COLLECTIONS = ImmutableSet.of(
            "array_contains", "array_position", "countequal", "array_distinct", "array_remove",
            "array_enumerate_uniq", "array_contains_all", "arrays_overlap", "array_union",
            "array_except", "array_intersect", "collect_set");

    /**
     * ensure the result's data type equals to the originExpr's dataType,
     * ATTN: this method usually used in fold constant rule
     */
    public static Expression ensureSameResultType(
            Expression originExpr, Expression result, ExpressionRewriteContext context) {
        DataType originDataType = originExpr.getDataType();
        DataType newDataType = result.getDataType();
        if (originDataType.equals(newDataType)) {
            return result;
        }
        // backend can direct use all string like type without cast
        if (originDataType.isStringLikeType() && newDataType.isStringLikeType()) {
            return result;
        }
        return FoldConstantRuleOnFE.PATTERN_MATCH_INSTANCE.visitCast(
                new Cast(result, originDataType), context
        );
    }

    /** Whether a successful cast can add NULL to a common complex-type layout in the current mode. */
    public static boolean castMayProduceNull(DataType sourceType, DataType targetType) {
        // Strict casts fail the statement on invalid input instead of returning NULL, so widening a
        // required Struct child must not make it nullable merely because the loose cast can fail.
        return !SessionVariable.enableStrictCast()
                && Cast.castNullable(false, sourceType, targetType);
    }

    /**
     * Return Optional.empty() if we cannot do implicit cast.
     */
    public static Optional<DataType> implicitCast(DataType input, DataType expected) {
        if (input instanceof ArrayType && expected instanceof ArrayType) {
            Optional<DataType> itemType = implicitCast(
                    ((ArrayType) input).getItemType(), ((ArrayType) expected).getItemType());
            return itemType.map(ArrayType::of);
        } else if (input instanceof MapType && expected instanceof MapType) {
            Optional<DataType> keyType = implicitCast(
                    ((MapType) input).getKeyType(), ((MapType) expected).getKeyType());
            Optional<DataType> valueType = implicitCast(
                    ((MapType) input).getValueType(), ((MapType) expected).getValueType());
            if (keyType.isPresent() && valueType.isPresent()) {
                return Optional.of(MapType.of(keyType.get(), valueType.get()));
            }
            return Optional.empty();
        } else if (input instanceof StructType && expected instanceof StructType) {
            List<StructField> inputFields = ((StructType) input).getFields();
            List<StructField> expectedFields = ((StructType) expected).getFields();
            if (inputFields.size() != expectedFields.size()) {
                return Optional.empty();
            }
            List<StructField> newFields = Lists.newArrayList();
            for (int i = 0; i < inputFields.size(); i++) {
                Optional<DataType> newDataType = implicitCast(inputFields.get(i).getDataType(),
                        expectedFields.get(i).getDataType());
                if (newDataType.isPresent()) {
                    // The struct layout must also admit NULLs introduced by a fallible child cast.
                    boolean nullable = inputFields.get(i).isNullable() || expectedFields.get(i).isNullable()
                            || castMayProduceNull(inputFields.get(i).getDataType(), newDataType.get());
                    newFields.add(inputFields.get(i).withDataTypeAndNullable(newDataType.get(), nullable));
                } else {
                    return Optional.empty();
                }
            }
            return Optional.of(new StructType(newFields));
        } else if (input instanceof VariantType
                && (expected.isNumericType() || expected.isStringLikeType() || expected.isJsonType())) {
            // variant could implicit cast to numric types, string like types and json
            return Optional.of(expected);
        } else {
            return implicitCastPrimitive(input, expected);
        }
    }

    /**
     * Resolve a primitive argument conversion using Nereids type rules. Value-dependent
     * NS-literal admission is handled separately; CAST legality is checked by CheckCast.
     */
    private static Optional<DataType> implicitCastPrimitive(DataType input, DataType expected) {
        if (input.equals(expected)) {
            return Optional.of(input);
        }
        if (expected instanceof AnyDataType) {
            return expected.acceptsType(input) ? Optional.of(input) : Optional.empty();
        }
        if (input instanceof NullType) {
            return Optional.of(expected.defaultConcreteType());
        }
        if (input.getClass() == expected.getClass() && expected instanceof AdjustableScaleTimeType
                && ((AdjustableScaleTimeType) expected).getScale() < 0) {
            // A wildcard accepts the existing precision; it is not an executable CAST target.
            return Optional.of(input);
        }
        if (expected.isTimeStampNsType()) {
            return input instanceof NumericType || input.isDateLikeType()
                    || input instanceof TimeV2Type || input instanceof CharacterType
                    ? Optional.of(expected) : Optional.empty();
        }
        if (input.isTimeStampNsType()) {
            // General NS arguments must not silently lose fractional precision. A particular
            // literal can still be admitted after its value passes the exact-cast check.
            return expected instanceof FloatType || expected instanceof DoubleType || expected instanceof CharacterType
                    ? Optional.of(expected.defaultConcreteType()) : Optional.empty();
        }
        if (expected.acceptsType(input)) {
            // A parent type accepts the input without a cast.
            return Optional.of(input);
        }
        DataType returnType = null;
        if (input instanceof NumericType) {
            if (expected instanceof DecimalV2Type) {
                // If input is a numeric type but not decimal, and we expect a decimal type,
                // cast the input to decimal.
                returnType = DecimalV2Type.forType(input);
            } else if (expected instanceof DecimalV3Type) {
                returnType = expected;
            } else if (expected instanceof DateTimeType) {
                returnType = DateTimeType.INSTANCE;
            } else if (expected instanceof NumericType) {
                // For any other numeric types, implicitly cast to each other, e.g. bigint -> int, int -> bigint
                returnType = expected.defaultConcreteType();
            } else if (expected instanceof IPv4Type) {
                returnType = IPv4Type.INSTANCE;
            }
        } else if (input instanceof CharacterType) {
            if (expected instanceof DecimalV2Type) {
                returnType = DecimalV2Type.SYSTEM_DEFAULT;
            } else if (expected instanceof DecimalV3Type) {
                returnType = DecimalV3Type.SYSTEM_DEFAULT;
            } else if (expected instanceof NumericType) {
                returnType = expected.defaultConcreteType();
            } else if (expected instanceof DateTimeType) {
                returnType = DateTimeType.INSTANCE;
            } else if (expected instanceof JsonType) {
                returnType = JsonType.INSTANCE;
            } else if (expected instanceof IPv4Type) {
                returnType = IPv4Type.INSTANCE;
            } else if (expected instanceof IPv6Type) {
                returnType = IPv6Type.INSTANCE;
            } else if (expected instanceof UuidType) {
                returnType = UuidType.INSTANCE;
            }
        } else if (input.isDateType()) {
            if (expected instanceof DateTimeType) {
                returnType = expected.defaultConcreteType();
            }
            if (expected instanceof DateTimeV2Type) {
                returnType = expected;
            }
        } else if (input.isDateTimeV2Type()) {
            if (expected instanceof DateTimeV2Type) {
                returnType = expected;
            }
        }

        if (returnType == null && input instanceof PrimitiveType
                && expected instanceof CharacterType) {
            returnType = expected.defaultConcreteType();
        }

        if (returnType != null) {
            return Optional.of(returnType);
        }
        // Signature matching may select a conversion outside the normalization rules above.
        // A different physical layout is not evidence that such a CAST is supported.
        return canCastTo(input, expected) ? Optional.of(expected) : Optional.empty();
    }

    /**
     * return ture if datatype has character type in it, cannot use instance of CharacterType because of complex type.
     */
    public static boolean hasCharacterType(DataType dataType) {
        return hasSpecifiedType(dataType, CharacterType.class);
    }

    public static boolean hasDecimalV2Type(DataType dataType) {
        return hasSpecifiedType(dataType, DecimalV2Type.class);
    }

    public static boolean hasDecimalV3Type(DataType dataType) {
        return hasSpecifiedType(dataType, DecimalV3Type.class);
    }

    public static boolean hasDateTimeV2Type(DataType dataType) {
        return hasSpecifiedType(dataType, DateTimeV2Type.class);
    }

    public static boolean hasVarBinaryType(DataType dataType) {
        return hasSpecifiedType(dataType, VarBinaryType.class);
    }

    private static boolean hasSpecifiedType(DataType dataType, Class<? extends DataType> specifiedType) {
        return hasSpecifiedType(dataType, type -> specifiedType.isAssignableFrom(type.getClass()));
    }

    private static boolean hasSpecifiedType(DataType dataType, Predicate<DataType> predicate) {
        if (dataType instanceof ArrayType) {
            return hasSpecifiedType(((ArrayType) dataType).getItemType(), predicate);
        } else if (dataType instanceof MapType) {
            return hasSpecifiedType(((MapType) dataType).getKeyType(), predicate)
                    || hasSpecifiedType(((MapType) dataType).getValueType(), predicate);
        } else if (dataType instanceof StructType) {
            return ((StructType) dataType).getFields().stream()
                    .anyMatch(f -> hasSpecifiedType(f.getDataType(), predicate));
        }
        return predicate.test(dataType);
    }

    /**
     * replace all character types to string for correct type coercion
     */
    public static DataType replaceCharacterToString(DataType dataType) {
        return replaceSpecifiedType(dataType, CharacterType.class, StringType.INSTANCE);
    }

    /** Bind aggregate-state declarations before comparing a cast target with its source. */
    public static DataType resolveAggStateDeclarations(DataType dataType) {
        if (!hasSpecifiedType(dataType, DataType::isAggStateType)) {
            return dataType;
        }
        return replaceSpecifiedType(dataType, DataType::isAggStateType,
                type -> ((AggStateType) type).resolveDeclaration());
    }

    public static DataType replaceDecimalV2WithDefault(DataType dataType) {
        return replaceSpecifiedType(dataType, DecimalV2Type.class, DecimalV2Type.SYSTEM_DEFAULT);
    }

    public static DataType replaceDecimalV3WithTarget(DataType dataType, DecimalV3Type target) {
        return replaceSpecifiedType(dataType, DecimalV3Type.class, target);
    }

    public static DataType replaceDecimalV3WithWildcard(DataType dataType) {
        return replaceSpecifiedType(dataType, DecimalV3Type.class, DecimalV3Type.WILDCARD);
    }

    public static DataType replaceDateTimeV2WithMax(DataType dataType) {
        return replaceSpecifiedType(dataType, DateTimeV2Type.class, DateTimeV2Type.MAX);
    }

    private static DataType replaceDateLikeWithMaxPrecision(DataType dataType) {
        return replaceSpecifiedType(dataType,
                type -> type instanceof DateLikeType && !(type instanceof TimeStampNsType),
                DateTimeV2Type.MAX);
    }

    /**
     * replace times with target precision.
     */
    public static DataType replaceTimesWithTargetPrecision(DataType dataType, int targetScale) {
        return replaceSpecifiedType(dataType, type -> type instanceof AdjustableScaleTimeType,
                type -> ((AdjustableScaleTimeType) type).withScale(targetScale));
    }

    public static boolean hasAdjustableTimeScale(DataType dataType) {
        return hasSpecifiedType(dataType, type -> type instanceof AdjustableScaleTimeType);
    }

    /**
     * replace specifiedType in dataType to newType.
     */
    public static DataType replaceSpecifiedType(DataType dataType,
            Class<? extends DataType> specifiedType, DataType newType) {
        return replaceSpecifiedType(dataType,
                type -> specifiedType.isAssignableFrom(type.getClass()), newType);
    }

    private static DataType replaceSpecifiedType(DataType dataType,
            Predicate<DataType> shouldReplace, DataType newType) {
        return replaceSpecifiedType(dataType, shouldReplace, type -> newType);
    }

    private static DataType replaceSpecifiedType(DataType dataType,
            Predicate<DataType> shouldReplace, Function<DataType, DataType> replacement) {
        if (dataType instanceof ArrayType) {
            return ArrayType.of(replaceSpecifiedType(
                    ((ArrayType) dataType).getItemType(), shouldReplace, replacement));
        } else if (dataType instanceof MapType) {
            return MapType.of(replaceSpecifiedType(
                            ((MapType) dataType).getKeyType(), shouldReplace, replacement),
                    replaceSpecifiedType(
                            ((MapType) dataType).getValueType(), shouldReplace, replacement));
        } else if (dataType instanceof StructType) {
            List<StructField> newFields = ((StructType) dataType).getFields().stream()
                    .map(f -> f.withDataType(replaceSpecifiedType(
                            f.getDataType(), shouldReplace, replacement)))
                    .collect(ImmutableList.toImmutableList());
            return new StructType(newFields);
        } else if (shouldReplace.test(dataType)) {
            return replacement.apply(dataType);
        } else {
            return dataType;
        }
    }

    /**
     * The type used for arithmetic operations.
     */
    public static DataType getNumResultType(DataType type) {
        if (type.isNumericType()) {
            return type;
        }
        if (type.isNullType()) {
            return TinyIntType.INSTANCE;
        }
        if (type.isBooleanType()) {
            return TinyIntType.INSTANCE;
        }
        if (type.isDateLikeType()) {
            return BigIntType.INSTANCE;
        }
        if (type.isStringLikeType() || type.isHllType() || type.isTimeType() || type.isJsonType()) {
            return DoubleType.INSTANCE;
        }
        throw new AnalysisException("Cannot cast from " + type + " to numeric type.");
    }

    /**
     * cast input type if input's datatype is not match with dateType.
     */
    public static Expression castIfNotMatchType(Expression input, DataType dataType) {
        if (matchesType(input.getDataType(), dataType)) {
            return input;
        } else {
            return castIfNotSameType(input, dataType);
        }
    }

    private static boolean matchesType(DataType input, DataType target) {
        // TODO use nereids matches type to instead catalog datatype matches type
        if (input instanceof ArrayType && target instanceof ArrayType) {
            return matchesType(((ArrayType) input).getItemType(), ((ArrayType) target).getItemType());
        } else if (input instanceof MapType && target instanceof MapType) {
            return matchesType(((MapType) input).getKeyType(), ((MapType) target).getKeyType())
                    && matchesType(((MapType) input).getValueType(), ((MapType) target).getValueType());
        } else if (input instanceof StructType && target instanceof StructType) {
            List<StructField> inputFields = ((StructType) input).getFields();
            List<StructField> targetFields = ((StructType) target).getFields();
            if (inputFields.size() != targetFields.size()) {
                return false;
            }
            for (int i = 0; i < inputFields.size(); i++) {
                if (inputFields.get(i).isNullable() != targetFields.get(i).isNullable()
                        || !matchesType(inputFields.get(i).getDataType(), targetFields.get(i).getDataType())) {
                    return false;
                }
            }
            return true;
        } else {
            if (input instanceof NullType) {
                return false;
            }
            return input.toCatalogDataType().matchesType(target.toCatalogDataType());
        }
    }

    /**
     * cast input type if input's datatype is not same with dateType.
     */
    public static Expression castIfNotSameType(Expression input, DataType targetType) {
        if (input.isNullLiteral()) {
            return new NullLiteral(targetType);
        } else if (input.getDataType().equals(targetType)
                || (input.getDataType().isStringLikeType()) && targetType.isStringLikeType()) {
            return input;
        } else {
            checkCanCastTo(input.getDataType(), targetType);
            return unSafeCast(input, targetType);
        }
    }

    /**
     * Wrap {@code expression} in a cast to {@code targetType} when the source type can
     * already be resolved (Literal, or any expression whose {@code getDataType()} does
     * not throw {@link UnboundException}). For Literals, defers to
     * {@link #castIfNotSameType}; for other resolvable expressions, validates the cast
     * via {@link #checkCanCastTo} before constructing it. Used by INSERT VALUES so that
     * illegal casts (e.g. {@code variant<config_A>} → {@code variant<config_B>}) are
     * rejected at parse time instead of slipping past analysis and crashing BE.
     * Truly unbound expressions are wrapped without validation; the normal analysis
     * pipeline's CheckCast pass will validate them after binding.
     */
    public static Expression castUnbound(Expression expression, DataType targetType) {
        if (expression instanceof Literal) {
            return TypeCoercionUtils.castIfNotSameType(expression, targetType);
        } else {
            try {
                checkCanCastTo(expression.getDataType(), targetType);
            } catch (UnboundException e) {
                // Source type not yet known (UnboundFunction, UnboundSlot, ...);
                // CheckCast in the normal analysis pipeline validates after binding.
            }
            return TypeCoercionUtils.unSafeCast(expression, targetType);
        }
    }

    /**
     * like castIfNotSameType does, but varchar or char type would be cast to target length exactly
     */
    public static Expression castIfNotSameTypeStrict(Expression input, DataType targetType) {
        if (input.isNullLiteral()) {
            return new NullLiteral(targetType);
        } else if (input.getDataType().equals(targetType)) {
            return input;
        } else {
            checkCanCastTo(input.getDataType(), targetType);
            return unSafeCast(input, targetType);
        }
    }

    /**
     * Materialize a common-type decision. Range narrowing must fail rather than inject NULL
     * into comparisons or value-producing expressions; character lengths retain normal matching.
     */
    public static Expression castForCommonType(Expression input, DataType targetType) {
        return castWithCalendarRangeCheck(input, targetType, TypeCoercionUtils::castIfNotSameType);
    }

    private enum ComparisonRangeMode {
        NONE, DEFERRED, DISTINCT
    }

    private static Expression castForComparisonType(Expression input, DataType targetType,
            ComparisonRangeMode rangeMode) {
        Expression cast = castForCommonType(input, targetType);
        if (rangeMode != ComparisonRangeMode.NONE && !input.isConstant() && cast instanceof Cast
                && input.getDataType() instanceof DecimalV3Type
                && (targetType.isFloatLikeType() || targetType instanceof DecimalV3Type
                && ((DecimalV3Type) targetType).getScale() < ((DecimalV3Type) input.getDataType()).getScale())) {
            // Only column-bearing implicit casts need a source domain after later bound substitution.
            return rangeMode == ComparisonRangeMode.DISTINCT
                    ? ((Cast) cast).asComparisonCoercion() : ((Cast) cast).asDeferredComparisonRange();
        }
        return cast;
    }

    private static boolean isSafeFoldableBound(Expression expression) {
        // Binding must not execute arbitrary foldable functions before normal short-circuit rewrites.
        return expression.allMatch(node -> {
            Expression candidate = (Expression) node;
            if (!candidate.foldable()) {
                return false;
            }
            if (candidate instanceof StringLikeLiteral) {
                return ((StringLikeLiteral) candidate).getValue().length() <= 128;
            }
            return candidate instanceof Literal || candidate instanceof Cast
                    || candidate instanceof BinaryArithmetic || candidate instanceof Abs
                    || candidate instanceof CaseWhen || candidate instanceof WhenClause;
        });
    }

    private static Expression foldSafeBound(Expression expression) {
        if (!isSafeFoldableBound(expression)) {
            return expression;
        }
        try {
            return ExpressionUtils.foldConstantArgument(expression);
        } catch (RuntimeException ignored) {
            // An invalid constant cast must retain the conservative comparison range.
        }
        return expression;
    }

    private static Optional<BigDecimal> exactDecimalBound(Expression expression, Expression folded) {
        Optional<BigDecimal> exact = exactDecimalBoundFromLiterals(expression);
        if (exact.isPresent()) {
            return exact;
        }
        if (folded instanceof IntegerLikeLiteral || folded instanceof DecimalV3Literal) {
            return Optional.of(((NumericLiteral) folded).getBigDecimalValue());
        }
        return Optional.empty();
    }

    private static Optional<BigDecimal> exactDecimalBoundFromLiterals(Expression expression) {
        if (expression instanceof IntegerLikeLiteral || expression instanceof DecimalV3Literal) {
            return Optional.of(((NumericLiteral) expression).getBigDecimalValue());
        }
        if (expression.getClass() != Cast.class) {
            return Optional.empty();
        }
        Optional<BigDecimal> child = exactDecimalBoundFromLiterals(expression.child(0));
        if (!child.isPresent()) {
            return Optional.empty();
        }
        // Each explicit cast may round or overflow; skipping an inner cast would misclassify the bound.
        DataType target = expression.getDataType();
        if (target instanceof DecimalV3Type) {
            DecimalV3Type decimal = (DecimalV3Type) target;
            BigDecimal rounded = child.get().setScale(decimal.getScale(), RoundingMode.HALF_UP);
            return rounded.precision() <= decimal.getPrecision() ? Optional.of(rounded) : Optional.empty();
        }
        if (target.isIntegralType() && child.get().stripTrailingZeros().scale() <= 0) {
            Optional<Pair<BigDecimal, BigDecimal>> bounds = getDataTypeMinMaxValue(target);
            if (bounds.isPresent() && child.get().compareTo(bounds.get().first) >= 0
                    && child.get().compareTo(bounds.get().second) <= 0) {
                return child;
            }
        }
        return Optional.empty();
    }

    private static boolean isInteriorDecimalBound(
            Optional<BigDecimal> exact, DataType sourceType, DataType targetType) {
        if (!(sourceType instanceof DecimalV3Type) || (!targetType.isFloatLikeType()
                && (!(targetType instanceof DecimalV3Type)
                || ((DecimalV3Type) targetType).getScale() >= ((DecimalV3Type) sourceType).getScale()))) {
            return false;
        }
        if (!exact.isPresent()) {
            return false;
        }
        BigDecimal numeric = exact.get();
        if (targetType instanceof DecimalV3Type) {
            DecimalV3Type target = (DecimalV3Type) targetType;
            numeric = numeric.setScale(target.getScale(), RoundingMode.HALF_UP);
            if (numeric.precision() > target.getPrecision()) {
                return false;
            }
            // Coarser target scale cannot express the source's all-nines endpoint.
            return numeric.signum() == 0 || numeric.precision() - numeric.scale()
                    <= ((DecimalV3Type) sourceType).getRange();
        }
        if (targetType.isFloatType()) {
            float rounded = numeric.floatValue();
            if (!Float.isFinite(rounded)) {
                return false;
            }
            numeric = new BigDecimal(Float.toString(rounded));
        } else {
            double rounded = numeric.doubleValue();
            if (!Double.isFinite(rounded)) {
                return false;
            }
            numeric = BigDecimal.valueOf(rounded);
        }
        Optional<Pair<BigDecimal, BigDecimal>> bounds = getDataTypeMinMaxValue(sourceType);
        return bounds.isPresent() && numeric.compareTo(bounds.get().first) > 0
                && numeric.compareTo(bounds.get().second) < 0;
    }

    private static boolean needsDecimalSourceRange(Expression input, DataType targetType) {
        return input.getDataType() instanceof DecimalV3Type
                && (targetType.isFloatLikeType() || targetType instanceof DecimalV3Type
                && ((DecimalV3Type) targetType).getScale()
                        < ((DecimalV3Type) input.getDataType()).getScale());
    }

    private static ComparisonRangeMode comparisonRangeMode(Expression input, DataType targetType,
            boolean oppositeCandidate, Optional<BigDecimal> oppositeExact) {
        if (!needsDecimalSourceRange(input, targetType) || !oppositeCandidate
                || isInteriorDecimalBound(oppositeExact, input.getDataType(), targetType)) {
            return ComparisonRangeMode.NONE;
        }
        return oppositeExact.isPresent() ? ComparisonRangeMode.DISTINCT : ComparisonRangeMode.DEFERRED;
    }

    private static ComparisonRangeMode comparisonRangeMode(
            Expression input, Expression opposite, DataType targetType) {
        if (!needsDecimalSourceRange(input, targetType) || opposite.getDataType().isFloatLikeType()) {
            return ComparisonRangeMode.NONE;
        }
        if (!opposite.isConstant()) {
            // A later equality substitution can expose an out-of-range bound after GROUP BY binding.
            return ComparisonRangeMode.DEFERRED;
        }
        Expression folded = foldSafeBound(opposite);
        // A typed NULL cannot constrain the decimal range, even behind an explicit cast.
        return comparisonRangeMode(input, targetType, !folded.isNullLiteral(),
                exactDecimalBound(opposite, folded));
    }

    /** Materialize a common type with exact target matching, including character lengths. */
    public static Expression castForCommonTypeWithExactTarget(
            Expression input, DataType targetType) {
        return castWithCalendarRangeCheck(input, targetType, TypeCoercionUtils::castIfNotSameTypeStrict);
    }

    /**
     * Add the range-preservation requirement without changing the caller's normal type matching.
     * Check narrowing before normal conversion, which may replace literals or annotate subqueries
     * instead of creating the CAST needed to enforce the range check.
     */
    private static Expression castWithCalendarRangeCheck(Expression input, DataType targetType,
            BiFunction<Expression, DataType, Expression> regularCast) {
        if (TemporalConversionProperties.narrowsCalendarRangeToTimeStampNs(input.getDataType(), targetType)) {
            checkCanCastTo(input.getDataType(), targetType);
            return new Cast(input, targetType, false, true);
        }
        return regularCast.apply(input, targetType);
    }

    public static boolean canCastTo(DataType input, DataType target) {
        return CheckCast.checkWithLooseAggState(input, target, SessionVariable.enableStrictCast());
    }

    /** Check whether input can be cast to target and report an actionable analysis error. */
    public static void checkCanCastTo(DataType input, DataType target) {
        if (canCastTo(input, target)) {
            return;
        }
        throw new AnalysisException("can not cast from origin type " + input + " to target type=" + target);
    }

    private static Expression unSafeCast(Expression input, DataType dataType) {
        if (input instanceof Literal) {
            DataType type = input.getDataType();
            while (!type.equals(dataType)) {
                DataType promoted = type.promotion();
                if (type.equals(promoted)) {
                    break;
                }
                type = promoted;
            }
            if (type.equals(dataType)) {
                Literal promoted = DataType.promoteLiteral(((Literal) input).getValue(), dataType);
                if (promoted != null) {
                    return promoted;
                }
            }
        }
        return recordTypeCoercionForSubQuery(input, dataType);
    }

    private static Expression recordTypeCoercionForSubQuery(Expression input, DataType dataType) {
        if (input instanceof SubqueryExpr) {
            return ((SubqueryExpr) input).withTypeCoercion(dataType);
        }
        return new Cast(input, dataType);
    }

    /**
     * convert character literal to another side type.
     */
    @Developing
    public static <T extends BinaryOperator> T processCharacterLiteralInBinaryOperator(T op) {
        Expression left = op.left();
        Expression right = op.right();
        if (!(left instanceof Literal) && !(right instanceof Literal)) {
            return op;
        }
        if (left instanceof Literal && ((Literal) left).isStringLikeLiteral()
                && !right.getDataType().isStringLikeType()) {
            left = characterLiteralTypeCoercion(((Literal) left).getStringValue(),
                    right.getDataType()).orElse(left);
        }
        if (right instanceof Literal && ((Literal) right).isStringLikeLiteral()
                && !left.getDataType().isStringLikeType()) {
            right = characterLiteralTypeCoercion(((Literal) right).getStringValue(),
                    left.getDataType()).orElse(right);

        }
        if (left != op.left() || right != op.right()) {
            return (T) op.withChildren(left, right);
        }
        return op;
    }

    /**
     * Parse a character literal into a candidate value for type inference. The candidate may
     * widen the requested type (for example, '128' requested as TINYINT becomes SMALLINT).
     * A parse failure returns empty; this method does not evaluate an expression or a CAST.
     */
    public static Optional<Expression> characterLiteralTypeCoercion(String value, DataType dataType) {
        Expression ret = null;
        try {
            if (dataType instanceof BooleanType) {
                if ("true".equalsIgnoreCase(value)) {
                    ret = BooleanLiteral.TRUE;
                }
                if ("false".equalsIgnoreCase(value)) {
                    ret = BooleanLiteral.FALSE;
                }
            } else if (dataType instanceof TinyIntType && IntegerChecker.isValidInteger(value)) {
                BigInteger bigInt = new BigInteger(value);
                if (BigInteger.valueOf(bigInt.byteValue()).equals(bigInt)) {
                    ret = new TinyIntLiteral(bigInt.byteValue());
                } else if (BigInteger.valueOf(bigInt.shortValue()).equals(bigInt)) {
                    ret = new SmallIntLiteral(bigInt.shortValue());
                } else if (BigInteger.valueOf(bigInt.intValue()).equals(bigInt)) {
                    ret = new IntegerLiteral(bigInt.intValue());
                } else if (BigInteger.valueOf(bigInt.longValue()).equals(bigInt)) {
                    ret = new BigIntLiteral(bigInt.longValueExact());
                } else {
                    ret = new LargeIntLiteral(bigInt);
                }
            } else if (dataType instanceof SmallIntType && IntegerChecker.isValidInteger(value)) {
                BigInteger bigInt = new BigInteger(value);
                if (BigInteger.valueOf(bigInt.shortValue()).equals(bigInt)) {
                    ret = new SmallIntLiteral(bigInt.shortValue());
                } else if (BigInteger.valueOf(bigInt.intValue()).equals(bigInt)) {
                    ret = new IntegerLiteral(bigInt.intValue());
                } else if (BigInteger.valueOf(bigInt.longValue()).equals(bigInt)) {
                    ret = new BigIntLiteral(bigInt.longValueExact());
                } else {
                    ret = new LargeIntLiteral(bigInt);
                }
            } else if (dataType instanceof IntegerType && IntegerChecker.isValidInteger(value)) {
                BigInteger bigInt = new BigInteger(value);
                if (BigInteger.valueOf(bigInt.intValue()).equals(bigInt)) {
                    ret = new IntegerLiteral(bigInt.intValue());
                } else if (BigInteger.valueOf(bigInt.longValue()).equals(bigInt)) {
                    ret = new BigIntLiteral(bigInt.longValueExact());
                } else {
                    ret = new LargeIntLiteral(bigInt);
                }
            } else if (dataType instanceof BigIntType && IntegerChecker.isValidInteger(value)) {
                BigInteger bigInt = new BigInteger(value);
                if (BigInteger.valueOf(bigInt.longValue()).equals(bigInt)) {
                    ret = new BigIntLiteral(bigInt.longValueExact());
                } else {
                    ret = new LargeIntLiteral(bigInt);
                }
            } else if (dataType instanceof LargeIntType && IntegerChecker.isValidInteger(value)) {
                BigInteger bigInt = new BigInteger(value);
                ret = new LargeIntLiteral(bigInt);
            } else if (dataType instanceof FloatType && FloatChecker.isValidFloat(value)) {
                ret = new FloatLiteral(Float.parseFloat(value));
            } else if (dataType instanceof DoubleType && FloatChecker.isValidFloat(value)) {
                ret = new DoubleLiteral(Double.parseDouble(value));
            } else if (dataType instanceof DecimalV2Type && FloatChecker.isValidFloat(value)) {
                ret = new DecimalLiteral(new BigDecimal(value));
            } else if (dataType instanceof DecimalV3Type && FloatChecker.isValidFloat(value)) {
                ret = new DecimalV3Literal((DecimalV3Type) dataType, new BigDecimal(value));
            } else if (dataType instanceof CharType) {
                ret = new VarcharLiteral(value, ((CharType) dataType).getLen());
            } else if (dataType instanceof VarcharType) {
                ret = new VarcharLiteral(value, ((VarcharType) dataType).getLen());
            } else if (dataType instanceof StringType) {
                ret = new StringLiteral(value);
            } else if (dataType instanceof TimeStampNsType && DateTimeChecker.isValidDateTime(value)) {
                ret = new TimeStampNsLiteral(value);
            } else if ((dataType.isDateTimeV2Type() || dataType.isDateTimeType())
                    && DateTimeChecker.isValidDateTime(value)) {
                ret = DateTimeLiteral.parseDateTimeLiteral(value, true).orElse(null);
            } else if (dataType.isTimeStampTzType() && DateTimeChecker.isValidDateTime(value)) {
                // Signature search can pass TIMESTAMPTZ(*) here. TimestampTzLiteral rounds by scale,
                // so derive a concrete scale from the literal before parsing.
                TimeStampTzType timeStampTzType = (TimeStampTzType) dataType;
                if (timeStampTzType.getScale() < 0 || timeStampTzType.getScale() == TimeStampTzType.MAX_SCALE) {
                    timeStampTzType = TimeStampTzType.forTypeFromString(value);
                }
                ret = TimestampTzLiteral.fromSessionTimeZone(timeStampTzType, value);
            } else if ((dataType.isDateV2Type() || dataType.isDateType()) && DateTimeChecker.isValidDateTime(value)) {
                Result<DateLiteral, AnalysisException> parseResult = DateV2Literal.parseDateLiteral(value, true);
                if (parseResult.isOk()) {
                    ret = parseResult.get();
                } else {
                    Result<DateTimeLiteral, AnalysisException> parseResult2
                            = DateTimeV2Literal.parseDateTimeLiteral(value, true);
                    if (parseResult2.isOk()) {
                        ret = parseResult2.get();
                    }
                }
            } else if (dataType instanceof TimeV2Type && TimeChecker.isValidTime(value)) {
                Result<TimeV2Literal, AnalysisException> parseResult = TimeV2Literal.parseTimeLiteral(value);
                if (parseResult.isOk()) {
                    ret = new TimeV2Literal(value);
                }
            }
        } catch (Exception e) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("convert '{}' to type {} failed", value, dataType);
            }
        }
        return Optional.ofNullable(ret);

    }

    /**
     * Resolve a concrete target type for an exact NS-literal conversion. Evaluate a CAST argument
     * through normal FE semantics before checking the resulting value; strict failures propagate.
     * The target CAST must also fold to a non-NULL literal.
     *
     * <p>This returns a conversion type, not a replacement expression. Argument insertion must
     * retain the original expression, while signature search only checks admissibility and keeps
     * the actual NS type when ranking overloads.
     */
    public static Optional<DataType> getExactTimeStampNsLiteralCastType(Expression expression, DataType targetType) {
        if (!expression.getDataType().isTimeStampNsType()
                || !targetType.isDateLikeType() || targetType.isTimeStampNsType()) {
            return Optional.empty();
        }
        Expression evaluated = expression instanceof Cast
                ? ExpressionUtils.foldConstantArgument(expression) : expression;
        Optional<Literal> literal = ExpressionUtils.getLiteralAfterUnwrapNullable(evaluated);
        if (!literal.isPresent() || !(literal.get() instanceof TimeStampNsLiteral)) {
            return Optional.empty();
        }
        TimeStampNsLiteral nsLiteral = (TimeStampNsLiteral) literal.get();
        if (!TemporalConversionProperties.isTimeStampNsLiteralExactlyRepresentable(nsLiteral, targetType)) {
            return Optional.empty();
        }
        if (targetType instanceof AdjustableScaleTimeType
                && ((AdjustableScaleTimeType) targetType).getScale() < 0) {
            // Signature wildcards describe a family, whereas value conversion needs a concrete scale.
            AdjustableScaleTimeType temporalType = (AdjustableScaleTimeType) targetType;
            targetType = temporalType.withScale(temporalType.scaleTypeForType(nsLiteral.getDataType()).getScale());
        }
        Expression converted = ExpressionUtils.foldConstantArgument(new Cast(nsLiteral, targetType));
        return converted instanceof Literal && !converted.isNullLiteral()
                ? Optional.of(converted.getDataType()) : Optional.empty();
    }

    public static Expression implicitCastInputTypes(Expression expr, List<DataType> expectedInputTypes) {
        List<Optional<DataType>> inputImplicitCastTypes
                = getInputImplicitCastTypes(expr.children(), expectedInputTypes);
        boolean strictTimeStampNsCoercion = containsMixedTimeStampNsDateLikeTypes(
                expr.children().stream().map(Expression::getDataType).collect(Collectors.toList()));
        return castInputs(expr, inputImplicitCastTypes, strictTimeStampNsCoercion);
    }

    /** Detect TIMESTAMP_NS and other date-like types in one traversal, including nested types. */
    private static boolean containsMixedTimeStampNsDateLikeTypes(List<DataType> dataTypes) {
        int found = 0;
        for (DataType dataType : dataTypes) {
            found = collectTemporalFamilies(dataType, found);
            if (found == HAS_BOTH_TEMPORAL_FAMILIES) {
                return true;
            }
        }
        return false;
    }

    private static int collectTemporalFamilies(DataType dataType, int found) {
        if (found == HAS_BOTH_TEMPORAL_FAMILIES) {
            return found;
        }
        if (dataType instanceof ArrayType) {
            return collectTemporalFamilies(((ArrayType) dataType).getItemType(), found);
        } else if (dataType instanceof MapType) {
            MapType map = (MapType) dataType;
            return collectTemporalFamilies(map.getValueType(), collectTemporalFamilies(map.getKeyType(), found));
        } else if (dataType instanceof StructType) {
            for (StructField field : ((StructType) dataType).getFields()) {
                found = collectTemporalFamilies(field.getDataType(), found);
                if (found == HAS_BOTH_TEMPORAL_FAMILIES) {
                    break;
                }
            }
            return found;
        } else if (dataType.isTimeStampNsType()) {
            return found | HAS_TIMESTAMP_NS;
        } else if (dataType.isDateLikeType()) {
            return found | HAS_OTHER_DATE_LIKE;
        }
        return found;
    }

    private static List<Optional<DataType>> getInputImplicitCastTypes(
            List<Expression> inputs, List<DataType> expectedTypes) {
        Builder<Optional<DataType>> implicitCastTypes = ImmutableList.builderWithExpectedSize(inputs.size());
        for (int i = 0; i < inputs.size(); i++) {
            Expression input = inputs.get(i);
            DataType expectedType = expectedTypes.get(i);
            Optional<DataType> castType = implicitCast(input.getDataType(), expectedType);
            if (!castType.isPresent()) {
                // Exact NS literals can admit a conversion rejected by the type-only rules.
                castType = getExactTimeStampNsLiteralCastType(input, expectedType);
            }
            implicitCastTypes.add(castType);
        }
        return implicitCastTypes.build();
    }

    private static Expression castInputs(Expression expr, List<Optional<DataType>> castTypes,
            boolean strictTimeStampNsCoercion) {
        return expr.withChildren((child, childIndex) -> {
            DataType argType = child.getDataType();
            Optional<DataType> castType = castTypes.get(childIndex);
            if (castType.isPresent() && !castType.get().equals(argType)) {
                // Only mixed temporal arguments force strict range checks here. The range property
                // alone does not change the cast mode of explicit CAST or single-family arguments.
                return strictTimeStampNsCoercion
                        ? castWithCalendarRangeCheck(child, castType.get(), TypeCoercionUtils::castIfNotMatchType)
                        : castIfNotMatchType(child, castType.get());
            } else {
                return child;
            }
        });
    }

    /**
     * process BoundFunction type coercion
     */
    public static Expression processBoundFunction(BoundFunction boundFunction) {
        // prepare, before the legality check and the signature read the arguments
        boundFunction = (BoundFunction) boundFunction.prepareBeforeTypeCoercion();
        if (boundFunction instanceof GreatestLeast || boundFunction instanceof NullIf) {
            checkNoVarbinaryComparison(boundFunction.getName(), boundFunction.children());
        }
        if (UNSUPPORTED_VARBINARY_COLLECTIONS.contains(boundFunction.getName())) {
            for (Expression argument : boundFunction.children()) {
                DataType type = argument.getDataType();
                if (!boundFunction.getName().equals("collect_set")) {
                    while (type instanceof ArrayType) {
                        type = ((ArrayType) type).getItemType();
                    }
                }
                // These BE hash/comparison kernels lack byte-owning ColumnVarbinary dispatch.
                // Reject before coercion rather than reinterpret arbitrary bytes as text or fail in BE.
                if (type.isVarBinaryType()) {
                    throw new AnalysisException(boundFunction.getName() + " does not support VARBINARY arguments");
                }
            }
        }
        // Constant-value checks run when DoPut binds real literals. Function lookup still runs at Prepare.
        if (!FlightSqlPlaceholder.hasUnboundValue(boundFunction)) {
            boundFunction.checkLegalityBeforeTypeCoercion();
        }
        if (boundFunction instanceof CreateMap && boundFunction.arity() == 0) {
            return new MapLiteral();
        }

        Expression coerced = implicitCastInputTypes(boundFunction, boundFunction.expectedInputTypes());
        if ((coerced instanceof Round || coerced instanceof Ceil || coerced instanceof Floor)
                && coerced.arity() == 2 && coerced.child(0).getDataType().isDoubleType()) {
            Expression scale;
            try {
                scale = ExpressionUtils.foldConstantArgument(coerced.child(1));
            } catch (CastException | NotSupportedException e) {
                // Leave failures while computing the scale to the usual evaluation path.
                return coerced;
            }
            if (scale instanceof IntegerLiteral) {
                int value = ((IntegerLiteral) scale).getValue();
                if (value < Short.MIN_VALUE || value > Short.MAX_VALUE) {
                    throw new AnalysisException("Scale argument for function " + boundFunction.getName()
                            + " is out of bound: " + value);
                }
            }
        }
        return coerced;
    }

    /**
     * process divide
     */
    public static Expression processDivide(Divide divide) {
        // check
        divide.checkLegalityBeforeTypeCoercion();

        Expression left = divide.left();
        Expression right = divide.right();
        DataType t1 = TypeCoercionUtils.getNumResultType(left.getDataType());
        DataType t2 = TypeCoercionUtils.getNumResultType(right.getDataType());

        if (!(left.getDataType() instanceof NumericType || left.getDataType() instanceof BooleanType)) {
            left = castIfNotSameType(left, t1);
        }
        if (!(right.getDataType() instanceof NumericType || right.getDataType() instanceof BooleanType)) {
            right = castIfNotSameType(right, t2);
        }

        DataType commonType = DoubleType.INSTANCE;
        if (t1.isFloatLikeType() || t2.isFloatLikeType()) {
            // double type
        } else if (t1.isDecimalV3Type() || t2.isDecimalV3Type()
                // decimalv2 vs bigint, largeint treat as decimalv3
                || ((t1.isBigIntType() || t1.isLargeIntType()) && t2.isDecimalV2Type())
                || (t1.isDecimalV2Type() && (t2.isBigIntType() || t2.isLargeIntType()))) {
            // divide should cast to precision and target scale
            DecimalV3Type dt1 = DecimalV3Type.forType(t1);
            DecimalV3Type dt2 = DecimalV3Type.forType(t2);
            DecimalV3Type retType = divide.getDataTypeForDecimalV3(dt1, dt2);
            return divide.withChildren(castIfNotSameType(left, retType), castIfNotSameType(right, dt2));
        } else if (t1.isDecimalV2Type() || t2.isDecimalV2Type()) {
            commonType = DecimalV2Type.SYSTEM_DEFAULT;
        }

        Expression newLeft = TypeCoercionUtils.castIfNotSameType(left, commonType);
        Expression newRight = TypeCoercionUtils.castIfNotSameType(right, commonType);
        return divide.withChildren(newLeft, newRight);
    }

    /**
     * process divide
     */
    public static Expression processIntegralDivide(IntegralDivide divide) {
        // check
        divide.checkLegalityBeforeTypeCoercion();

        Expression left = divide.left();
        Expression right = divide.right();
        DataType t1 = TypeCoercionUtils.getNumResultType(left.getDataType());
        DataType t2 = TypeCoercionUtils.getNumResultType(right.getDataType());
        left = castIfNotSameType(left, t1);
        right = castIfNotSameType(right, t2);

        DataType commonType = BigIntType.INSTANCE;
        if (t1.isIntegralType() && t2.isIntegralType()) {
            for (DataType dataType : TypeCoercionUtils.NUMERIC_PRECEDENCE) {
                if (t1.equals(dataType) || t2.equals(dataType)) {
                    commonType = dataType;
                    break;
                }
            }
        }

        return castChildren(divide, left, right, commonType);
    }

    private static Expression castChildren(Expression parent, Expression left, Expression right, DataType commonType) {
        return parent.withChildren(castIfNotSameType(left, commonType), castIfNotSameType(right, commonType));
    }

    /**
     * process BitNot type coercion, cast child to bigint.
     */
    public static Expression processBitNot(BitNot bitNot) {
        Expression child = bitNot.child();
        if (!(child.getDataType().isIntegralType() || child.getDataType().isBooleanType())) {
            child = new Cast(child, BigIntType.INSTANCE);
        }
        if (child != bitNot.child()) {
            return bitNot.withChildren(child);
        } else {
            return bitNot;
        }
    }

    /**
     * binary arithmetic type coercion
     */
    public static Expression processBinaryArithmetic(BinaryArithmetic binaryArithmetic) {
        // check
        binaryArithmetic.checkLegalityBeforeTypeCoercion();

        // Coerce character literal values before arithmetic type selection.
        // we do this because string is cast to double by default
        // but if string literal could be cast to small type, we could use smaller type than double.
        binaryArithmetic = TypeCoercionUtils.processCharacterLiteralInBinaryOperator(binaryArithmetic);

        // Keep other strings for the CAST expressions below. CAST evaluation must use enable_strict_cast.
        // For example, 'abc' + 1 returns NULL in non-strict mode and reports an error in strict mode.
        Expression left = binaryArithmetic.left();
        Expression right = binaryArithmetic.right();
        // 1. choose default numeric type for left and right
        DataType t1 = TypeCoercionUtils.getNumResultType(left.getDataType());
        DataType t2 = TypeCoercionUtils.getNumResultType(right.getDataType());

        if (!(left.getDataType() instanceof NumericType || left.getDataType() instanceof BooleanType)) {
            left = castIfNotSameType(left, t1);
        }
        if (!(right.getDataType() instanceof NumericType || right.getDataType() instanceof BooleanType)) {
            right = castIfNotSameType(right, t2);
        }

        // 2. find common type for left and right
        DataType commonType = t1;
        for (DataType dataType : NUMERIC_PRECEDENCE) {
            if (t1.equals(dataType) || t2.equals(dataType)) {
                commonType = dataType;
                break;
            }
        }
        if (commonType.isFloatLikeType() && (t1.isDecimalV3Type() || t2.isDecimalV3Type())) {
            commonType = DoubleType.INSTANCE;
        }

        if (t1.isDecimalV2Type() || t2.isDecimalV2Type()) {
            // to be consistent with old planner
            // see findCommonType() method in ArithmeticExpr.java
            commonType = DecimalV2Type.SYSTEM_DEFAULT;
        }

        boolean isBitArithmetic = binaryArithmetic instanceof BitAnd
                || binaryArithmetic instanceof BitOr
                || binaryArithmetic instanceof BitXor;

        boolean isArithmetic = binaryArithmetic instanceof Add
                || binaryArithmetic instanceof Subtract
                || binaryArithmetic instanceof Multiply
                || binaryArithmetic instanceof Mod;

        if (isBitArithmetic || binaryArithmetic instanceof IntegralDivide) {
            // float, double and decimal should cast to bigint
            if (t1 instanceof FractionalType || t2 instanceof FractionalType) {
                commonType = BigIntType.INSTANCE;
            }
            return castChildren(binaryArithmetic, left, right, commonType);
        }

        // mod retain float % float
        if (binaryArithmetic instanceof Mod && t1.isFloatType() && t2.isFloatType()) {
            return binaryArithmetic;
        }

        // we treat decimalv2 vs dicimalv3, largeint or bigint as decimalv3 way.
        if ((t1.isDecimalV3Type() || t1.isBigIntType() || t1.isLargeIntType()) && t2.isDecimalV2Type()
                || t1.isDecimalV2Type() && (t2.isDecimalV3Type() || t2.isBigIntType() || t2.isLargeIntType())) {
            return processDecimalV3BinaryArithmetic(binaryArithmetic, left, right);
        }

        // if double as common type, all arithmetic should cast both side to double
        if (isArithmetic && commonType.isDoubleType()) {
            return castChildren(binaryArithmetic, left, right, commonType);
        }

        // double and float already process, we only process decimalv3 and fixed point number.
        if (t1 instanceof DecimalV3Type || t2 instanceof DecimalV3Type) {
            return processDecimalV3BinaryArithmetic(binaryArithmetic, left, right);
        }

        // double, float and decimalv3 already process, we only process fixed point number
        if (t1 instanceof DecimalV2Type || t2 instanceof DecimalV2Type) {
            return castChildren(binaryArithmetic, left, right, DecimalV2Type.SYSTEM_DEFAULT);
        }

        // both side are fixed point number
        if (binaryArithmetic instanceof Divide) {
            return castChildren(binaryArithmetic, left, right, DoubleType.INSTANCE);
        }

        // add, subtract and multiply do not need to cast children for fixed point type
        return castChildren(binaryArithmetic, left, right, commonType.promotion());
    }

    /**
     * left type must be DateType or DateV2Type.
     */
    private static Optional<DataType> getCommonDataTypeWithDateType(DataType leftType, DataType rightType) {
        if (rightType.isNumericType()) {
            if (rightType instanceof TinyIntType || rightType instanceof SmallIntType) {
                return Optional.of(DateV2Type.INSTANCE);
            } else if (rightType.isIntegralType()) {
                return Optional.of(DateTimeV2Type.SYSTEM_DEFAULT);
            } else if (rightType instanceof DecimalV2Type) {
                DecimalV2Type decimalV2Type = (DecimalV2Type) rightType;
                return Optional.of(DateTimeV2Type.of(Math.min(DateTimeV2Type.MAX_SCALE, decimalV2Type.getScale())));
            } else if (rightType instanceof DecimalV3Type) {
                DecimalV3Type decimalV3Type = (DecimalV3Type) rightType;
                return Optional.of(DateTimeV2Type.of(Math.min(DateTimeV2Type.MAX_SCALE, decimalV3Type.getScale())));
            } else {
                return Optional.of(DateTimeV2Type.MAX);
            }
        } else if (rightType.isDateLikeType()) {
            if (rightType instanceof DateTimeType) {
                return Optional.of(DateTimeV2Type.SYSTEM_DEFAULT);
            } else if (rightType instanceof DateType) {
                return Optional.of(DateV2Type.INSTANCE);
            } else if (rightType instanceof TimeStampTzType) {
                return Optional.of(DateTimeV2Type.of(((TimeStampTzType) rightType).getScale()));
            } else {
                return Optional.of(rightType);
            }
        } else if (rightType instanceof TimeV2Type) {
            TimeV2Type timeV2Type = (TimeV2Type) rightType;
            return Optional.of(DateTimeV2Type.of(Math.min(DateTimeV2Type.MAX_SCALE, timeV2Type.getScale())));
        } else if (rightType.isStringLikeType()) {
            return Optional.of(DateTimeV2Type.MAX);
        }
        return Optional.empty();
    }

    /**
     * left type must be DateTimeV2 Type
     */
    private static Optional<DataType> getCommonDataTypeWithDateTimeV2Type(
            DateTimeV2Type leftType, DataType rightType) {
        Preconditions.checkArgument(leftType.getClass() == DateTimeV2Type.class,
                "TIMESTAMP_NS does not belong to the DATETIMEV2 precision family");
        if (rightType.isNumericType()) {
            if (rightType instanceof IntegralType) {
                return Optional.of(leftType);
            } else if (rightType instanceof DecimalV2Type) {
                DecimalV2Type decimalV2Type = (DecimalV2Type) rightType;
                return Optional.of(DateTimeV2Type.of(Math.min(DateTimeV2Type.MAX_SCALE,
                        Math.max(leftType.getScale(), decimalV2Type.getScale()))));
            } else if (rightType instanceof DecimalV3Type) {
                DecimalV3Type decimalV3Type = (DecimalV3Type) rightType;
                return Optional.of(DateTimeV2Type.of(Math.min(DateTimeV2Type.MAX_SCALE,
                        Math.max(leftType.getScale(), decimalV3Type.getScale()))));
            } else {
                return Optional.of(DateTimeV2Type.MAX);
            }
        } else if (rightType.isDateLikeType()) {
            if (rightType instanceof DateTimeV2Type) {
                DateTimeV2Type dateTimeV2Type = (DateTimeV2Type) rightType;
                return Optional.of(DateTimeV2Type.of(Math.max(leftType.getScale(), dateTimeV2Type.getScale())));
            } else if (rightType instanceof TimeStampTzType) {
                TimeStampTzType timeStampTzType = (TimeStampTzType) rightType;
                return Optional.of(DateTimeV2Type.of(Math.max(leftType.getScale(), timeStampTzType.getScale())));
            } else {
                return Optional.of(leftType);
            }
        } else if (rightType instanceof TimeV2Type) {
            TimeV2Type timeV2Type = (TimeV2Type) rightType;
            return Optional.of(DateTimeV2Type.of(Math.max(leftType.getScale(), timeV2Type.getScale())));
        } else if (rightType.isStringLikeType()) {
            return Optional.of(DateTimeV2Type.MAX);
        }
        return Optional.empty();
    }

    /** Choose the common type when one operand is TIMESTAMP_NS. */
    private static Optional<DataType> getCommonDataTypeWithTimeStampNsType(DataType otherType) {
        if (otherType.isDateLikeType() || otherType.isNumericType()
                || otherType instanceof TimeV2Type || otherType.isStringLikeType()) {
            return Optional.of(TimeStampNsType.INSTANCE);
        }
        return Optional.empty();
    }

    /**
     * left type must be TimeV2Type Type
     */
    private static Optional<DataType> getCommonDataTypeWithTimeV2Type(
            TimeV2Type leftType, DataType rightType) {
        Preconditions.checkArgument(!rightType.isDateLikeType(), "rightType should not be DateLikeType");

        if (rightType.isNumericType()) {
            if (rightType instanceof IntegralType) {
                return Optional.of(leftType);
            } else if (rightType instanceof DecimalV2Type) {
                DecimalV2Type decimalV2Type = (DecimalV2Type) rightType;
                return Optional.of(TimeV2Type.of(Math.min(TimeV2Type.MAX_SCALE,
                        Math.max(leftType.getScale(), decimalV2Type.getScale()))));
            } else if (rightType instanceof DecimalV3Type) {
                DecimalV3Type decimalV3Type = (DecimalV3Type) rightType;
                return Optional.of(TimeV2Type.of(Math.min(TimeV2Type.MAX_SCALE,
                        Math.max(leftType.getScale(), decimalV3Type.getScale()))));
            } else {
                return Optional.of(TimeV2Type.MAX);
            }
        } else if (rightType instanceof TimeV2Type) {
            TimeV2Type timeV2Type = (TimeV2Type) rightType;
            return Optional.of(TimeV2Type.of(Math.max(leftType.getScale(), timeV2Type.getScale())));
        } else if (rightType.isStringLikeType()) {
            return Optional.of(DateTimeV2Type.MAX);
        }
        return Optional.empty();
    }

    private static Optional<DataType> getCommonDataTypeWithFloatNumericType(DataType leftType, DataType rightType) {
        Preconditions.checkArgument(leftType.isFloatLikeType(), "leftType should be FloatLikeType");
        Preconditions.checkArgument(!rightType.isDateLikeType(), "rightType should not be DateLikeType");
        Preconditions.checkArgument(!rightType.isTimeType(), "rightType should not be TimeType");

        if (!rightType.isNumericType() && !rightType.isStringLikeType()
                && !rightType.isJsonType() && !rightType.isBooleanType()) {
            return Optional.empty();
        }
        if (rightType instanceof BooleanType
                || rightType instanceof TinyIntType
                || rightType instanceof SmallIntType) {
            return Optional.of(leftType);
        }
        return Optional.of(DoubleType.INSTANCE);
    }

    /**
     * left type must be Numeric Type
     */
    private static Optional<DataType> getCommonDataTypeWithFixedNumericType(
            NumericType leftType, DataType rightType, boolean overflowToDouble) {
        Preconditions.checkArgument(!rightType.isDateLikeType(), "rightType should not be DateLikeType");
        Preconditions.checkArgument(!rightType.isTimeType(), "rightType should not be TimeType");
        Preconditions.checkArgument(!rightType.isFloatLikeType(), "rightType should not be FloatLikeType");

        if (!rightType.isNumericType() && !rightType.isStringLikeType()
                && !rightType.isJsonType() && !rightType.isBooleanType()) {
            return Optional.empty();
        }

        if (rightType instanceof BooleanType) {
            if (leftType.isIntegralType()) {
                return Optional.of(leftType);
            } else {
                return Optional.of(DecimalV3Type.widerDecimalV3Type(
                        DecimalV3Type.forType(leftType), DecimalV3Type.forType(rightType), overflowToDouble));
            }
        }
        if (rightType instanceof JsonType || rightType.isStringLikeType()) {
            if (SessionVariable.getEnableDecimal256()) {
                return Optional.of(DecimalV3Type.createDecimalV3Type(DecimalV3Type.MAX_DECIMAL256_PRECISION,
                        SessionVariable.getDecimalOverFlowScale()));
            }
            return Optional.of(DecimalV3Type.createDecimalV3Type(DecimalV3Type.MAX_DECIMAL128_PRECISION,
                    SessionVariable.getDecimalOverFlowScale()));
        } else if (leftType.isIntegralType() && rightType.isIntegralType()) {
            for (DataType dataType : NUMERIC_PRECEDENCE) {
                if (leftType.equals(dataType) || rightType.equals(dataType)) {
                    return Optional.of(dataType);
                }
            }
        } else if (leftType.isDecimalV2Type() && rightType.isDecimalV2Type()) {
            return Optional.of(DecimalV2Type.SYSTEM_DEFAULT);
        } else {
            return Optional.of(DecimalV3Type.widerDecimalV3Type(
                    DecimalV3Type.forType(leftType), DecimalV3Type.forType(rightType), overflowToDouble));
        }
        return Optional.empty();
    }

    /**
     * find wider type for input
     * @return if find return wider type, if not find return Optional.empty()
     */
    public static Optional<DataType> findWiderTypeForTwo(DataType left, DataType right,
            boolean overflowToDouble, boolean stringIsHighPriority) {
        if (left.equals(right)) {
            return Optional.of(left);
        } else if (left instanceof NullType) {
            return Optional.of(right);
        } else if (right instanceof NullType) {
            return Optional.of(left);
        } else if (left instanceof VariantType && right instanceof VariantType) {
            return findCommonVariantType();
        } else if (left instanceof VariantType) {
            return Optional.of(replaceSpecifiedType(replaceDecimalV3WithTarget(replaceSpecifiedType(
                            replaceDateLikeWithMaxPrecision(replaceSpecifiedType(
                                    replaceCharacterToString(right),
                                    IntegralType.class, DecimalV3Type.SYSTEM_DEFAULT)),
                            DecimalV2Type.class, DecimalV3Type.SYSTEM_DEFAULT), DecimalV3Type.SYSTEM_DEFAULT),
                    FloatType.class, DoubleType.INSTANCE));
        } else if (right instanceof VariantType) {
            return Optional.of(replaceSpecifiedType(replaceDecimalV3WithTarget(replaceSpecifiedType(
                            replaceDateLikeWithMaxPrecision(replaceSpecifiedType(
                                    replaceCharacterToString(left),
                                    IntegralType.class, DecimalV3Type.SYSTEM_DEFAULT)),
                            DecimalV2Type.class, DecimalV3Type.SYSTEM_DEFAULT), DecimalV3Type.SYSTEM_DEFAULT),
                    FloatType.class, DoubleType.INSTANCE));
        } else if (left instanceof ComplexDataType || right instanceof ComplexDataType) {
            return findWiderComplexTypeForTwo(left, right, overflowToDouble, stringIsHighPriority);
        } else {
            return findWiderPrimitiveTypeForTwo(left, right, overflowToDouble, stringIsHighPriority);
        }
    }

    private static Optional<DataType> findWiderComplexTypeForTwo(
            DataType left, DataType right, boolean overflowToDouble, boolean stringIsHighPriority) {
        if (right.isStringLikeType()) {
            return Optional.of(left);
        } else if (left.isStringLikeType()) {
            return Optional.of(right);
        } else if ((left instanceof ArrayType || left instanceof StructType) && right instanceof JsonType) {
            return Optional.of(left);
        } else if (left instanceof JsonType && (right instanceof ArrayType || right instanceof StructType)) {
            return Optional.of(right);
        } else if (left instanceof ArrayType && right instanceof ArrayType) {
            Optional<DataType> itemType = findWiderTypeForTwo(
                    ((ArrayType) left).getItemType(), ((ArrayType) right).getItemType(),
                    overflowToDouble, stringIsHighPriority);
            return itemType.map(ArrayType::of);
        } else if (left instanceof MapType && right instanceof MapType) {
            Optional<DataType> keyType = findWiderTypeForTwo(
                    ((MapType) left).getKeyType(), ((MapType) right).getKeyType(),
                    overflowToDouble, stringIsHighPriority);
            Optional<DataType> valueType = findWiderTypeForTwo(
                    ((MapType) left).getValueType(), ((MapType) right).getValueType(),
                    overflowToDouble, stringIsHighPriority);
            if (keyType.isPresent() && valueType.isPresent()) {
                return Optional.of(MapType.of(keyType.get(), valueType.get()));
            }
        } else if (left instanceof StructType && right instanceof StructType) {
            List<StructField> leftFields = ((StructType) left).getFields();
            List<StructField> rightFields = ((StructType) right).getFields();
            if (leftFields.size() != rightFields.size()) {
                return Optional.empty();
            }
            List<StructField> newFields = Lists.newArrayList();
            for (int i = 0; i < leftFields.size(); i++) {
                Optional<DataType> newDataType = findWiderTypeForTwo(
                        leftFields.get(i).getDataType(), rightFields.get(i).getDataType(),
                        overflowToDouble, stringIsHighPriority);
                if (newDataType.isPresent()) {
                    // The common layout must admit NULLs produced while either child is cast to it.
                    boolean nullable = leftFields.get(i).isNullable() || rightFields.get(i).isNullable()
                            || castMayProduceNull(leftFields.get(i).getDataType(), newDataType.get())
                            || castMayProduceNull(rightFields.get(i).getDataType(), newDataType.get());
                    newFields.add(leftFields.get(i).withDataTypeAndNullable(newDataType.get(), nullable));
                } else {
                    return Optional.empty();
                }
            }
            return Optional.of(new StructType(newFields));
        }
        return Optional.empty();
    }

    private static Optional<DataType> findCommonVariantType() {
        // Variant properties control the storage layout, but all Variant values use the same
        // runtime representation. Use the property-neutral compute type so that the common type
        // does not depend on which input happens to be visited first.
        return Optional.of(VariantType.INSTANCE);
    }

    private static Optional<DataType> findWiderPrimitiveTypeForTwo(
            DataType leftType, DataType rightType, boolean overflowToDouble, boolean stringIsHighPriority) {
        if (leftType.isVarBinaryType() || rightType.isVarBinaryType()) {
            return findCommonBinaryType(leftType, rightType);
        }
        if (stringIsHighPriority) {
            if (leftType.isStringLikeType() && canCastTo(rightType, StringType.INSTANCE)) {
                return Optional.of(StringType.INSTANCE);
            } else if (rightType.isStringLikeType() && canCastTo(leftType, StringType.INSTANCE)) {
                return Optional.of(StringType.INSTANCE);
            }
        }

        if (leftType instanceof TimeStampNsType) {
            return getCommonDataTypeWithTimeStampNsType(rightType);
        } else if (rightType instanceof TimeStampNsType) {
            return getCommonDataTypeWithTimeStampNsType(leftType);
        }

        // we process date like type first
        if (!leftType.isDateLikeType() && rightType.isDateLikeType()) {
            DataType temp = leftType;
            leftType = rightType;
            rightType = temp;
        }
        if (leftType instanceof DateType || leftType instanceof DateV2Type) {
            return getCommonDataTypeWithDateType(leftType, rightType);
        } else if (leftType instanceof DateTimeType) {
            return getCommonDataTypeWithDateTimeV2Type(DateTimeV2Type.SYSTEM_DEFAULT, rightType);
        } else if (leftType instanceof DateTimeV2Type) {
            return getCommonDataTypeWithDateTimeV2Type((DateTimeV2Type) leftType, rightType);
        } else if (leftType instanceof TimeStampTzType) {
            TimeStampTzType left = (TimeStampTzType) leftType;
            if (rightType instanceof TimeStampTzType) {
                TimeStampTzType right = (TimeStampTzType) rightType;
                return Optional.of(TimeStampTzType.of(Math.max(left.getScale(), right.getScale())));
            } else {
                return getCommonDataTypeWithDateTimeV2Type(DateTimeV2Type.of(left.getScale()), rightType);
            }
        }

        // then we process time type
        if (leftType instanceof TimeV2Type) {
            return getCommonDataTypeWithTimeV2Type((TimeV2Type) leftType, rightType);
        } else if (rightType instanceof TimeV2Type) {
            return getCommonDataTypeWithTimeV2Type((TimeV2Type) rightType, leftType);

        }

        // then, we process float type
        if (leftType.isFloatLikeType()) {
            return getCommonDataTypeWithFloatNumericType(leftType, rightType);
        } else if (rightType.isFloatLikeType()) {
            return getCommonDataTypeWithFloatNumericType(rightType, leftType);
        }

        // then, we process numeric type
        if (leftType instanceof NumericType) {
            return getCommonDataTypeWithFixedNumericType((NumericType) leftType, rightType, overflowToDouble);
        } else if (rightType instanceof NumericType) {
            return getCommonDataTypeWithFixedNumericType((NumericType) rightType, leftType, overflowToDouble);
        }

        // then we process boolean
        if (leftType instanceof BooleanType) {
            if (rightType.isJsonType() || rightType.isStringLikeType()) {
                return Optional.of(leftType);
            }
        } else if (rightType instanceof BooleanType) {
            if (leftType.isJsonType() || leftType.isStringLikeType()) {
                return Optional.of(rightType);
            }
        }

        // then we process json
        if (leftType instanceof JsonType) {
            if (rightType.isStringLikeType()) {
                return Optional.of(leftType);
            }
        } else if (rightType instanceof JsonType) {
            if (leftType.isStringLikeType()) {
                return Optional.of(rightType);
            }
        }

        // then we process ip
        if (leftType instanceof IPv6Type) {
            if (rightType instanceof IPv4Type || rightType.isStringLikeType()) {
                return Optional.of(leftType);
            }
        } else if (rightType instanceof IPv6Type) {
            if (leftType instanceof IPv4Type || leftType.isStringLikeType()) {
                return Optional.of(rightType);
            }
        } else if ((leftType instanceof IPv4Type && rightType.isStringLikeType())
                || (rightType instanceof IPv4Type && leftType.isStringLikeType())) {
            return Optional.of(IPv4Type.INSTANCE);
        }

        if ((leftType instanceof UuidType && rightType.isStringLikeType())
                || (rightType instanceof UuidType && leftType.isStringLikeType())) {
            return Optional.of(UuidType.INSTANCE);
        }

        // then we process string like
        if (leftType.isStringLikeType() && rightType.isStringLikeType()) {
            return Optional.of(StringType.INSTANCE);
        }

        // all other case is invalid, so return empty
        return Optional.empty();
    }

    private static Optional<Cast> exactIntegerForDecimalSlot(
            Expression decimalColumn, Expression integerConstant, DataType commonType) {
        if (!decimalColumn.isColumnFromTable() || !(decimalColumn.getDataType() instanceof DecimalV3Type)
                || !(integerConstant instanceof IntegerLikeLiteral)) {
            return Optional.empty();
        }
        DecimalV3Type type = (DecimalV3Type) decimalColumn.getDataType();
        if (!commonType.isDoubleType() && (!(commonType instanceof DecimalV3Type)
                || ((DecimalV3Type) commonType).getScale() >= type.getScale())) {
            return Optional.empty();
        }
        // A wide persisted decimal can outlive enable_decimal256; its literal must use the normal fallback.
        if (!DecimalV3Type.narrowToDecimal128IfDisabled(type).equals(type)) {
            return Optional.empty();
        }
        BigDecimal value = ((IntegerLikeLiteral) integerConstant).getBigDecimalValue().setScale(type.getScale());
        // Keep the implicit cast until folding so grouping expressions retain their original identity.
        return value.precision() <= type.getPrecision()
                ? Optional.of(new Cast(integerConstant, type).asComparisonCoercion()) : Optional.empty();
    }

    /**
     * process comparison predicate type coercion.
     */
    public static Expression processComparisonPredicate(ComparisonPredicate comparisonPredicate) {
        return processComparisonPredicateInternal(comparisonPredicate);
    }

    /** Normalize equality keys in join conditions to a hash-compatible common type. */
    public static Expression processJoinComparisonPredicate(ComparisonPredicate comparisonPredicate) {
        return processComparisonPredicateInternal(comparisonPredicate);
    }

    private static Expression processComparisonPredicateInternal(ComparisonPredicate comparisonPredicate) {
        comparisonPredicate.checkLegalityBeforeTypeCoercion();

        Expression left = comparisonPredicate.left();
        Expression right = comparisonPredicate.right();

        boolean leftIsVariant = left.getDataType().isVariantType();
        boolean rightIsVariant = right.getDataType().isVariantType();
        // V2 equality is shared by scalar predicates and canonical hash join keys.
        if (leftIsVariant && rightIsVariant && comparisonPredicate instanceof EqualPredicate) {
            return comparisonPredicate;
        }
        // A bare NULL has no type of its own, so it takes the Variant type of the other side and
        // `v = NULL`, `v != NULL` and `v <=> NULL` become the Variant equality above.
        if (comparisonPredicate instanceof EqualPredicate && leftIsVariant != rightIsVariant
                && (leftIsVariant ? right : left).getDataType().isNullType()) {
            DataType variantDataType = leftIsVariant ? left.getDataType() : right.getDataType();
            return comparisonPredicate.withChildren(castIfNotSameType(left, variantDataType),
                    castIfNotSameType(right, variantDataType));
        }
        boolean isMixedVariantComparison = leftIsVariant != rightIsVariant
                && !(leftIsVariant ? right : left).getDataType().isNullType();
        if ((leftIsVariant || rightIsVariant) && !isMixedVariantComparison) {
            DataType variantDataType = leftIsVariant
                    ? left.getDataType() : right.getDataType();
            throw new AnalysisException("data type " + variantDataType
                    + " could not used in ComparisonPredicate " + comparisonPredicate.toSql()
                    + ". " + VariantType.UNSUPPORTED_ORDERING_COMPARISON_MESSAGE);
        }
        // TODO: remove this restriction after supporting varbinary comparison in BE
        if (left.getDataType().isVarBinaryType() || right.getDataType().isVarBinaryType()) {
            throw new AnalysisException("data type varbinary "
                    + " could not used in ComparisonPredicate now " + comparisonPredicate.toSql());
        }

        // same type
        if (left.getDataType().equals(right.getDataType())) {
            if (!supportCompare(left.getDataType(), false)) {
                throw new AnalysisException("data type " + left.getDataType()
                        + " could not used in ComparisonPredicate " + comparisonPredicate.toSql());
            }
            return comparisonPredicate;
        }

        comparisonPredicate = TypeCoercionUtils.processCharacterLiteralInBinaryOperator(comparisonPredicate);
        left = comparisonPredicate.left();
        right = comparisonPredicate.right();

        boolean timeStampNsDateLikePair = isTimeStampNsAndDateLikePair(
                left.getDataType(), right.getDataType());
        Optional<DataType> commonType;
        if (timeStampNsDateLikePair) {
            // Storage predicates require the constant and column to share a representation.
            // Always promote the temporal peer, preserving nanoseconds and failing on overflow.
            commonType = Optional.of(TimeStampNsType.INSTANCE);
        } else if (GlobalVariable.enableNewTypeCoercionBehavior) {
            commonType = findWiderTypeForTwo(left.getDataType(), right.getDataType(), false, false);
        } else {
            commonType = findWiderTypeForTwoForComparison(left.getDataType(), right.getDataType(), false);
        }

        if (commonType.isPresent()) {
            commonType = Optional.of(downgradeDecimalAndDateLikeType(
                    commonType.get(),
                    left,
                    right));
            commonType = Optional.of(downgradeDecimalAndDateLikeType(
                    commonType.get(),
                    right,
                    left));
        }

        if (commonType.isPresent()) {
            Optional<Cast> rightDecimal = exactIntegerForDecimalSlot(left, right, commonType.get());
            if (rightDecimal.isPresent()) {
                return comparisonPredicate.withChildren(left, rightDecimal.get());
            }
            Optional<Cast> leftDecimal = exactIntegerForDecimalSlot(right, left, commonType.get());
            if (leftDecimal.isPresent()) {
                return comparisonPredicate.withChildren(leftDecimal.get(), right);
            }
            if (!supportCompare(commonType.get(), false)) {
                throw new AnalysisException("data type " + commonType.get()
                        + " could not used in ComparisonPredicate " + comparisonPredicate.toSql());
            }
            // An unresolved bound may later expose source values lost by an explicit narrowing cast.
            Expression originalLeft = left;
            left = castForComparisonType(left, commonType.get(),
                    comparisonRangeMode(left, right, commonType.get()));
            right = castForComparisonType(right, commonType.get(),
                    comparisonRangeMode(right, originalLeft, commonType.get()));
        } else {
            throw new AnalysisException("unsupported comparison predicate " + comparisonPredicate.toSql());
        }
        if (left != comparisonPredicate.left() || right != comparisonPredicate.right()) {
            return comparisonPredicate.withChildren(left, right);
        } else {
            return comparisonPredicate;
        }
    }

    /** Whether a comparison must preserve NS precision and check the temporal peer for overflow. */
    private static boolean isTimeStampNsAndDateLikePair(DataType left, DataType right) {
        if (left.isTimeStampNsType()) {
            return right.isDateLikeType() && !right.isTimeStampNsType();
        }
        return right.isTimeStampNsType() && left.isDateLikeType();
    }

    /**
     * process in predicate type coercion.
     */
    public static Expression processInPredicate(InPredicate inPredicate) {
        // check
        inPredicate.checkLegalityBeforeTypeCoercion();
        checkNoVarbinaryComparison("IN/NOT IN", inPredicate.children());

        if (inPredicate.getOptions().stream().map(Expression::getDataType)
                .allMatch(dt -> dt.equals(inPredicate.getCompareExpr().getDataType()))) {
            if (!supportCompare(inPredicate.getCompareExpr().getDataType(), true)
                    && !inPredicate.getCompareExpr().getDataType().isStructType()) {
                throw new AnalysisException("data type " + inPredicate.getCompareExpr().getDataType()
                        + " could not used in InPredicate " + inPredicate.toSql());
            }
            return inPredicate;
        }

        // process string literal with numeric
        boolean hitString = false;
        List<Expression> newOptions = new ArrayList<>(inPredicate.getOptions());
        if (!(inPredicate.getCompareExpr().getDataType().isStringLikeType())) {
            ListIterator<Expression> iterator = newOptions.listIterator();
            while (iterator.hasNext()) {
                Expression origOption = iterator.next();
                if (origOption instanceof Literal && ((Literal) origOption).isStringLikeLiteral()) {
                    Optional<Expression> option = characterLiteralTypeCoercion(
                            ((Literal) origOption).getStringValue(),
                            inPredicate.getCompareExpr().getDataType());
                    if (option.isPresent()) {
                        iterator.set(option.get());
                        hitString = true;
                    }
                }
            }
        }
        final InPredicate fmtInPredicate =
                hitString ? new InPredicate(inPredicate.getCompareExpr(), newOptions) : inPredicate;

        Optional<DataType> optionalCommonType = findWiderCommonTypeForExpressionsByVariable(
                fmtInPredicate.children(), false, false, true);

        if (optionalCommonType.isPresent() && !supportCompare(optionalCommonType.get(), true)) {
            throw new AnalysisException("data type " + optionalCommonType.get()
                    + " could not used in InPredicate " + inPredicate.toSql());
        }

        if (optionalCommonType.isPresent()) {
            optionalCommonType = Optional.of(downgradeDecimalAndDateLikeType(
                    optionalCommonType.get(),
                    fmtInPredicate.getCompareExpr(),
                    fmtInPredicate.getOptions().toArray(new Expression[0])));
        } else {
            throw new AnalysisException("unsupported in predicate " + inPredicate.toSql());
        }

        return optionalCommonType
                .map(commonType -> {
                    Expression compare = fmtInPredicate.getCompareExpr();
                    ComparisonRangeMode compareMode = ComparisonRangeMode.NONE;
                    for (Expression option : fmtInPredicate.getOptions()) {
                        ComparisonRangeMode mode = comparisonRangeMode(compare, option, commonType);
                        if (mode.ordinal() > compareMode.ordinal()) {
                            compareMode = mode;
                        }
                        if (compareMode == ComparisonRangeMode.DISTINCT) {
                            break;
                        }
                    }
                    boolean compareRelevant = fmtInPredicate.getOptions().stream()
                            .anyMatch(option -> needsDecimalSourceRange(option, commonType))
                            && !compare.getDataType().isFloatLikeType();
                    boolean compareConstant = compareRelevant && compare.isConstant();
                    Expression foldedCompare = compareConstant ? foldSafeBound(compare) : compare;
                    boolean compareCandidate = compareRelevant && !foldedCompare.isNullLiteral();
                    Optional<BigDecimal> compareExact = compareConstant && compareCandidate
                            ? exactDecimalBound(compare, foldedCompare) : Optional.empty();
                    ImmutableList.Builder<Expression> children = ImmutableList.builder();
                    children.add(castForComparisonType(compare, commonType, compareMode));
                    for (Expression option : fmtInPredicate.getOptions()) {
                        children.add(castForComparisonType(option, commonType,
                                comparisonRangeMode(option, commonType, compareCandidate, compareExact)));
                    }
                    return fmtInPredicate.withChildren(children.build());
                })
                .orElse(fmtInPredicate);
    }

    /**
     * if the expression like slot vs literal, then we prefer cast literal to slot type to ensure delete task could run.
     * currently process decimalv2 vs decimalv3, datev1 vs datev2, datetimev1 vs datetimev2.
     */
    private static DataType downgradeDecimalAndDateLikeType(
            DataType commonType,
            Expression target,
            Expression... compareExpressions) {
        if (shouldDowngrade(DecimalV3Type.class, DecimalV2Type.class,
                commonType, target,
                d -> ((DecimalV3Type) d).getRange() <= DecimalV2Type.MAX_PRECISION - DecimalV2Type.MAX_SCALE
                        && ((DecimalV3Type) d).getScale() <= DecimalV2Type.MAX_SCALE,
                o -> o.isLiteral()
                        && (o.getDataType().isDecimalV2Type() || o.getDataType().isDecimalV3Type()),
                compareExpressions)) {
            DecimalV3Type decimalV3Type = (DecimalV3Type) commonType;
            return DecimalV2Type.createDecimalV2Type(decimalV3Type.getPrecision(), decimalV3Type.getScale());
        }
        // cast to datev1 for datev1 slot in (datev1 or datev2 literal)
        if (shouldDowngrade(DateV2Type.class, DateType.class,
                commonType, target,
                d -> true,
                o -> o.isLiteral()
                        && (o.getDataType().isDateType() || o.getDataType().isDateV2Type()),
                compareExpressions)) {
            return DateType.INSTANCE;
        }
        // cast to datetimev1 for datetimev1 slot in (date like literal) if scale is 0
        if (shouldDowngrade(DateTimeV2Type.class, DateTimeType.class,
                commonType, target,
                d -> ((DateTimeV2Type) d).getScale() == 0,
                o -> o.isLiteral() && o.getDataType().isDateLikeType(),
                compareExpressions)) {
            return DateTimeType.INSTANCE;
        }
        return commonType;
    }

    /**
     * check should downgrade from commonTypeClazz to targetTypeClazz.
     *
     * @param commonTypeClazz before downgrade type
     * @param targetTypeClazz try to downgrade to type
     * @param commonType original common type
     * @param target target expression aka slot
     * @param commonTypePredicate constraint for original type
     * @param otherPredicate constraint for other expressions aka literals
     * @param others literals
     * @return true for should downgrade
     */
    private static boolean shouldDowngrade(
            Class<? extends DataType> commonTypeClazz,
            Class<? extends DataType> targetTypeClazz,
            DataType commonType,
            Expression target,
            Function<DataType, Boolean> commonTypePredicate,
            Function<Expression, Boolean> otherPredicate,
            Expression... others) {
        if (!commonTypeClazz.isInstance(commonType)) {
            return false;
        }
        if (!targetTypeClazz.isInstance(target.getDataType())) {
            return false;
        }
        if (!commonTypePredicate.apply(commonType)) {
            return false;
        }
        for (Expression other : others) {
            if (!otherPredicate.apply(other)) {
                return false;
            }
        }
        return true;
    }

    /**
     * process case when type coercion.
     */
    public static Expression processCaseWhen(CaseWhen caseWhen) {
        // check
        caseWhen.checkLegalityBeforeTypeCoercion();

        // type coercion
        List<Expression> expressionsForCoercion = caseWhen.getWhenClauses().stream()
                .map(wc -> wc.getResult())
                .collect(Collectors.toList());
        caseWhen.getDefaultValue().ifPresent(expressionsForCoercion::add);
        if (expressionsForCoercion.size() <= 1) {
            return caseWhen;
        }
        List<DataType> dataTypesForCoercion = expressionsForCoercion.stream()
                .map(Expression::getDataType)
                .collect(Collectors.toList());
        DataType first = dataTypesForCoercion.get(0);
        if (dataTypesForCoercion.stream().allMatch(dataType -> dataType.equals(first))) {
            return caseWhen;
        }

        Optional<DataType> optionalCommonType = findWiderCommonTypeForExpressionsByVariable(
                expressionsForCoercion, false, true, false);
        return optionalCommonType
                .map(commonType -> {
                    List<Expression> newChildren
                            = caseWhen.getWhenClauses().stream()
                            .map(wc -> {
                                Expression valueExpr = TypeCoercionUtils
                                        .castForCommonType(
                                                wc.getResult(), commonType);
                                // we must cast every child to the common type, and then
                                // FoldConstantRuleOnFe can eliminate some branches and direct
                                // return a branch value
                                if (!valueExpr.getDataType().equals(commonType)) {
                                    valueExpr = new Cast(valueExpr, commonType);
                                }
                                return wc.withChildren(wc.getOperand(), valueExpr);
                            })
                            .collect(Collectors.toList());
                    caseWhen.getDefaultValue()
                            .map(dv -> {
                                Expression defaultExpr = TypeCoercionUtils
                                        .castForCommonType(dv, commonType);
                                if (!defaultExpr.getDataType().equals(commonType)) {
                                    defaultExpr = new Cast(defaultExpr, commonType);
                                }
                                return defaultExpr;
                            })
                            .ifPresent(newChildren::add);
                    return caseWhen.withChildren(newChildren);
                })
                .orElseThrow(() -> new AnalysisException("Cannot find common type for case when " + caseWhen));
    }

    /**
     * find wider common type for input data types.
     * @return return a type if find one, return Optional.empty() if not find
     */
    public static Optional<DataType> findWiderCommonType(List<DataType> dataTypes,
            boolean overflowToDouble, boolean stringIsHighPriority) {
        if (containsTimeStampNsAndOnlyCompatibleTemporalTypes(dataTypes)) {
            return Optional.of(TimeStampNsType.INSTANCE);
        }
        return dataTypes.stream().map(Optional::of).reduce(Optional.of(NullType.INSTANCE),
                (r, c) -> {
                    if (r.isPresent() && c.isPresent()) {
                        return findWiderTypeForTwo(r.get(), c.get(), overflowToDouble, stringIsHighPriority);
                    } else {
                        return Optional.empty();
                    }
                });
    }

    /** Recognize an all-temporal NS group before order-sensitive legacy common-type reduction. */
    private static boolean containsTimeStampNsAndOnlyCompatibleTemporalTypes(List<DataType> dataTypes) {
        boolean containsTimeStampNs = false;
        for (DataType dataType : dataTypes) {
            if (dataType.isTimeStampNsType()) {
                containsTimeStampNs = true;
            } else if (!dataType.isDateLikeType() && !dataType.isNullType() && !(dataType instanceof TimeV2Type)) {
                return false;
            }
        }
        return containsTimeStampNs;
    }

    public static Optional<DataType> findWiderCommonTypeByVariable(List<DataType> dataTypes,
                   boolean overflowToDouble, boolean stringIsHighPriority) {
        if (GlobalVariable.enableNewTypeCoercionBehavior) {
            return findWiderCommonType(dataTypes, overflowToDouble, stringIsHighPriority);
        } else {
            return findWiderCommonTypeForCaseWhen(dataTypes);
        }
    }

    public static Optional<DataType> findWiderTypeForTwoByVariable(DataType left, DataType right,
                   boolean overflowToDouble, boolean stringIsHighPriority) {
        if (GlobalVariable.enableNewTypeCoercionBehavior) {
            return findWiderTypeForTwo(left, right, overflowToDouble, stringIsHighPriority);
        } else {
            return findWiderTypeForTwoForCaseWhen(left, right);
        }
    }

    /** Find a common type for two value-producing expressions. */
    public static Optional<DataType> findWiderTypeForTwoByVariable(Expression left, Expression right,
            boolean overflowToDouble, boolean stringIsHighPriority) {
        return findWiderCommonTypeForExpressionsByVariable(
                ImmutableList.of(left, right), overflowToDouble, stringIsHighPriority, false);
    }

    /** Find a common type for expressions, promoting mixed temporal types to TIMESTAMP_NS. */
    public static Optional<DataType> findWiderCommonTypeForExpressionsByVariable(
            List<? extends Expression> expressions, boolean overflowToDouble,
            boolean stringIsHighPriority, boolean comparison) {
        List<DataType> dataTypes = expressions.stream()
                .map(Expression::getDataType).collect(Collectors.toList());
        Optional<DataType> result = GlobalVariable.enableNewTypeCoercionBehavior
                ? findWiderCommonType(dataTypes, overflowToDouble, stringIsHighPriority)
                : (comparison
                        ? findWiderCommonTypeForComparison(dataTypes, true)
                        : findWiderCommonTypeForCaseWhen(dataTypes));
        if (!comparison && result.isPresent() && result.get() instanceof VariantType) {
            return findCommonVariantType();
        }
        return result;
    }

    @Deprecated
    private static boolean canCompareDate(DataType t1, DataType t2) {
        DataType dateType = t1;
        DataType anotherType = t2;
        if (t2.isDateLikeType()) {
            dateType = t2;
            anotherType = t1;
        }
        if (dateType.isDateLikeType() && (anotherType.isDateLikeType() || anotherType.isStringLikeType()
                || anotherType.isHllType() || anotherType.isIntegerLikeType())) {
            return true;
        }
        return false;
    }

    @Deprecated
    private static boolean maybeCastToVarchar(DataType t) {
        return t.isVarcharType() || t.isCharType() || t.isTimeType() || t.isJsonType() || t.isHllType()
                || t.isBitmapType() || t.isQuantileStateType() || t.isAggStateType();
    }

    @Deprecated
    public static Optional<DataType> findWiderCommonTypeForComparison(List<DataType> dataTypes) {
        return findWiderCommonTypeForComparison(dataTypes, false);
    }

    @Deprecated
    private static Optional<DataType> findWiderCommonTypeForComparison(
            List<DataType> dataTypes, boolean intStringToString) {
        if (containsTimeStampNsAndOnlyCompatibleTemporalTypes(dataTypes)) {
            return Optional.of(TimeStampNsType.INSTANCE);
        }
        Map<Boolean, List<DataType>> partitioned = dataTypes.stream()
                .collect(Collectors.partitioningBy(TypeCoercionUtils::hasCharacterType));
        List<DataType> needTypeCoercion = Lists.newArrayList(Sets.newHashSet(partitioned.get(true)));
        if (needTypeCoercion.size() > 1 || !partitioned.get(false).isEmpty()) {
            needTypeCoercion = needTypeCoercion.stream()
                    .map(TypeCoercionUtils::replaceCharacterToString)
                    .collect(Collectors.toList());
        }
        needTypeCoercion.addAll(partitioned.get(false));
        return needTypeCoercion.stream().map(Optional::of).reduce(Optional.of(NullType.INSTANCE),
                (r, c) -> {
                    if (r.isPresent() && c.isPresent()) {
                        return findWiderTypeForTwoForComparison(r.get(), c.get(), intStringToString);
                    } else {
                        return Optional.empty();
                    }
                });
    }

    /**
     * find wider common type for two data type.
     */
    @Deprecated
    private static Optional<DataType> findWiderTypeForTwoForComparison(
            DataType left, DataType right, boolean intStringToString) {
        // TODO: need to rethink how to handle char and varchar to return char or varchar as much as possible.
        if (left instanceof ComplexDataType) {
            Optional<DataType> commonType = findCommonComplexTypeForComparison(left, right, intStringToString);
            if (commonType.isPresent()) {
                return commonType;
            }
        }
        return findCommonPrimitiveTypeForComparison(left, right, intStringToString);
    }

    /**
     * find common type for complex type.
     */
    @Deprecated
    private static Optional<DataType> findCommonComplexTypeForComparison(
            DataType left, DataType right, boolean intStringToString) {
        if (left instanceof ArrayType && right instanceof ArrayType) {
            Optional<DataType> itemType = findWiderTypeForTwoForComparison(
                    ((ArrayType) left).getItemType(), ((ArrayType) right).getItemType(), intStringToString);
            return itemType.map(ArrayType::of);
        } else if (left instanceof MapType && right instanceof MapType) {
            Optional<DataType> keyType = findWiderTypeForTwoForComparison(
                    ((MapType) left).getKeyType(), ((MapType) right).getKeyType(), intStringToString);
            Optional<DataType> valueType = findWiderTypeForTwoForComparison(
                    ((MapType) left).getValueType(), ((MapType) right).getValueType(), intStringToString);
            if (keyType.isPresent() && valueType.isPresent()) {
                return Optional.of(MapType.of(keyType.get(), valueType.get()));
            }
        } else if (left instanceof StructType && right instanceof StructType) {
            List<StructField> leftFields = ((StructType) left).getFields();
            List<StructField> rightFields = ((StructType) right).getFields();
            if (leftFields.size() != rightFields.size()) {
                return Optional.empty();
            }
            List<StructField> newFields = Lists.newArrayList();
            for (int i = 0; i < leftFields.size(); i++) {
                Optional<DataType> newDataType = findWiderTypeForTwoForComparison(leftFields.get(i).getDataType(),
                        rightFields.get(i).getDataType(), intStringToString);
                if (newDataType.isPresent()) {
                    // The common layout must admit NULLs produced while either child is cast to it.
                    boolean nullable = leftFields.get(i).isNullable() || rightFields.get(i).isNullable()
                            || castMayProduceNull(leftFields.get(i).getDataType(), newDataType.get())
                            || castMayProduceNull(rightFields.get(i).getDataType(), newDataType.get());
                    newFields.add(leftFields.get(i).withDataTypeAndNullable(newDataType.get(), nullable));
                } else {
                    return Optional.empty();
                }
            }
            return Optional.of(new StructType(newFields));
        }
        return Optional.empty();
    }

    /**
     * get common type for comparison.
     * in legacy planner, comparison predicate convert int vs string to double.
     * however, in predicate and between predicate convert int vs string to string
     * but after between rewritten to comparison predicate,
     * int vs string been convert to double again
     * so, in Nereids, only in predicate set this flag to true.
     */
    @Deprecated
    private static Optional<DataType> findCommonPrimitiveTypeForComparison(
            DataType leftType, DataType rightType, boolean intStringToString) {
        if (leftType.isVarBinaryType() || rightType.isVarBinaryType()) {
            return findCommonBinaryType(leftType, rightType);
        }
        // same type
        if (leftType.equals(rightType)) {
            return Optional.of(leftType);
        }

        if (leftType.isNullType()) {
            return Optional.of(rightType);
        }
        if (rightType.isNullType()) {
            return Optional.of(leftType);
        }

        if (leftType instanceof TimeStampNsType) {
            return getCommonDataTypeWithTimeStampNsType(rightType);
        } else if (rightType instanceof TimeStampNsType) {
            return getCommonDataTypeWithTimeStampNsType(leftType);
        }

        // decimal v3
        if (leftType.isDecimalV3Type() && rightType.isDecimalV3Type()) {
            return Optional.of(DecimalV3Type.widerDecimalV3Type(
                    (DecimalV3Type) leftType, (DecimalV3Type) rightType, true));
        }

        // decimal v2
        if (leftType.isDecimalV2Type() && rightType.isDecimalV2Type()) {
            return Optional.of(DecimalV2Type.widerDecimalV2Type((DecimalV2Type) leftType, (DecimalV2Type) rightType));
        }

        // Keep TIMESTAMPTZ precision promotion consistent with the new coercion rules.
        if (leftType instanceof TimeStampTzType && rightType instanceof TimeStampTzType) {
            return findWiderTypeForTwo(leftType, rightType, false, false);
        }

        // date
        if (canCompareDate(leftType, rightType)) {
            if (leftType.isDateTimeV2Type() && rightType.isDateTimeV2Type()) {
                return Optional.of(DateTimeV2Type.getWiderDatetimeV2Type(
                        (DateTimeV2Type) leftType, (DateTimeV2Type) rightType));
            } else if (leftType.isDateTimeV2Type()) {
                if (rightType instanceof IntegralType || rightType.isDateType()
                        || rightType.isDateV2Type() || rightType.isDateTimeType()) {
                    return Optional.of(leftType);
                } else {
                    return Optional.of(DateTimeV2Type.MAX);
                }
            } else if (rightType.isDateTimeV2Type()) {
                if (leftType instanceof IntegralType || leftType.isDateType()
                        || leftType.isDateV2Type() || leftType.isDateTimeType()) {
                    return Optional.of(rightType);
                } else {
                    return Optional.of(DateTimeV2Type.MAX);
                }
            } else if (leftType.isDateV2Type()) {
                if (rightType instanceof IntegralType || rightType.isDateType() || rightType.isDateV2Type()) {
                    return Optional.of(leftType);
                } else if (rightType.isDateTimeType() || rightType.isStringLikeType() || rightType.isHllType()) {
                    return Optional.of(DateTimeV2Type.SYSTEM_DEFAULT);
                } else {
                    return Optional.of(DateTimeV2Type.MAX);
                }
            } else if (rightType.isDateV2Type()) {
                if (leftType instanceof IntegralType || leftType.isDateType() || leftType.isDateV2Type()) {
                    return Optional.of(rightType);
                } else if (leftType.isDateTimeType() || leftType.isStringLikeType() || leftType.isHllType()) {
                    return Optional.of(DateTimeV2Type.SYSTEM_DEFAULT);
                } else {
                    return Optional.of(DateTimeV2Type.MAX);
                }
            } else {
                return Optional.of(DateTimeType.INSTANCE);
            }
        }

        // varchar-like vs varchar-like
        if (maybeCastToVarchar(leftType) && maybeCastToVarchar(rightType)) {
            return Optional.of(VarcharType.SYSTEM_DEFAULT);
        }

        // varchar-like vs string
        if ((maybeCastToVarchar(leftType) && rightType instanceof StringType)
                || (maybeCastToVarchar(rightType) && leftType instanceof StringType)) {
            return Optional.of(StringType.INSTANCE);
        }

        // in legacy planner, comparison predicate convert int vs string to double.
        // however, in predicate and between predicate convert int vs string to string
        // but after between rewritten to comparison predicate,
        // int vs string been convert to double again
        // so, in Nereids, only in predicate set this flag to true.
        if (intStringToString) {
            if ((leftType instanceof IntegralType && rightType.isStringLikeType())
                    || (rightType instanceof IntegralType && leftType.isStringLikeType())) {
                return Optional.of(StringType.INSTANCE);
            }
        }

        // numeric
        if (leftType.isFloatType() || leftType.isDoubleType()
                || rightType.isFloatType() || rightType.isDoubleType()) {
            return Optional.of(DoubleType.INSTANCE);
        }
        if (leftType.isNumericType() && rightType.isNumericType()) {
            DataType commonType = leftType;
            for (DataType dataType : NUMERIC_PRECEDENCE) {
                if (leftType.equals(dataType) || rightType.equals(dataType)) {
                    commonType = dataType;
                    break;
                }
            }
            if (leftType instanceof DecimalV3Type || rightType instanceof DecimalV3Type) {
                return Optional.of(DecimalV3Type.widerDecimalV3Type(
                        DecimalV3Type.forType(leftType), DecimalV3Type.forType(rightType), true));
            }
            if (leftType instanceof DecimalV2Type || rightType instanceof DecimalV2Type) {
                if (leftType instanceof BigIntType || rightType instanceof BigIntType
                        || leftType instanceof LargeIntType || rightType instanceof LargeIntType) {
                    // only decimalv3 can hold big or large int
                    return Optional
                            .of(DecimalV3Type.widerDecimalV3Type(DecimalV3Type.forType(leftType),
                                    DecimalV3Type.forType(rightType), true));
                } else {
                    return Optional.of(DecimalV2Type.widerDecimalV2Type(
                            DecimalV2Type.forType(leftType), DecimalV2Type.forType(rightType)));
                }
            }
            return Optional.of(commonType);
        }

        // ip type
        if ((leftType.isIPv4Type() && rightType.isStringLikeType())
                || (rightType.isIPv4Type() && leftType.isStringLikeType())) {
            return Optional.of(IPv4Type.INSTANCE);
        }
        if ((leftType.isIPv6Type() && rightType.isStringLikeType())
                || (rightType.isIPv6Type() && leftType.isStringLikeType())
                || (leftType.isIPv4Type() && rightType.isIPv6Type())
                || (leftType.isIPv6Type() && rightType.isIPv4Type())) {
            return Optional.of(IPv6Type.INSTANCE);
        }
        if ((leftType.isUuidType() && rightType.isStringLikeType())
                || (rightType.isUuidType() && leftType.isStringLikeType())) {
            return Optional.of(UuidType.INSTANCE);
        }

        // variant type
        if ((leftType.isVariantType() && (rightType.isStringLikeType() || rightType.isNumericType()))) {
            if (rightType.isDecimalLikeType()) {
                // TODO support decimal
                return Optional.of(DoubleType.INSTANCE);
            }
            return Optional.of(rightType);
        }
        if ((rightType.isVariantType() && (leftType.isStringLikeType() || leftType.isNumericType()))) {
            if (leftType.isDecimalLikeType()) {
                // TODO support decimal
                return Optional.of(DoubleType.INSTANCE);
            }
            return Optional.of(leftType);
        }
        return Optional.of(DoubleType.INSTANCE);
    }

    /**
     * find wider common type for data type list.
     */
    @Deprecated
    public static Optional<DataType> findWiderCommonTypeForCaseWhen(List<DataType> dataTypes) {
        if (containsTimeStampNsAndOnlyCompatibleTemporalTypes(dataTypes)) {
            return Optional.of(TimeStampNsType.INSTANCE);
        }
        Map<Boolean, List<DataType>> partitioned = dataTypes.stream()
                .collect(Collectors.partitioningBy(TypeCoercionUtils::hasCharacterType));
        List<DataType> needTypeCoercion = Lists.newArrayList(Sets.newHashSet(partitioned.get(true)));
        List<DataType> nonCharTypes = partitioned.get(false);
        if (needTypeCoercion.size() > 1 || !nonCharTypes.isEmpty()) {
            needTypeCoercion = Utils.fastMapList(
                    needTypeCoercion, nonCharTypes.size(), TypeCoercionUtils::replaceCharacterToString);
        }
        needTypeCoercion.addAll(nonCharTypes);

        DataType commonType = NullType.INSTANCE;
        for (DataType dataType : needTypeCoercion) {
            Optional<DataType> newCommonType = findWiderTypeForTwoForCaseWhen(commonType, dataType);
            if (!newCommonType.isPresent()) {
                return Optional.empty();
            }
            commonType = newCommonType.get();
        }
        return Optional.of(commonType);
    }

    /**
     * find wider common type for two data type.
     */
    @Deprecated
    private static Optional<DataType> findWiderTypeForTwoForCaseWhen(DataType left, DataType right) {
        // TODO: need to rethink how to handle char and varchar to return char or varchar as much as possible.
        Optional<DataType> commonType = findCommonComplexTypeForCaseWhen(left, right);
        if (commonType.isPresent()) {
            return commonType;
        }
        return findCommonPrimitiveTypeForCaseWhen(left, right);
    }

    /**
     * find common type for complex type.
     */
    @Deprecated
    private static Optional<DataType> findCommonComplexTypeForCaseWhen(DataType left, DataType right) {
        if (left.isNullType()) {
            return Optional.of(right);
        }
        if (right.isNullType()) {
            return Optional.of(left);
        }
        if (left.equals(right)) {
            return Optional.of(left);
        }
        if (left instanceof ArrayType && right instanceof ArrayType) {
            Optional<DataType> itemType = findWiderTypeForTwoForCaseWhen(
                    ((ArrayType) left).getItemType(), ((ArrayType) right).getItemType());
            return itemType.map(ArrayType::of);
        } else if (left instanceof MapType && right instanceof MapType) {
            Optional<DataType> keyType = findWiderTypeForTwoForCaseWhen(
                    ((MapType) left).getKeyType(), ((MapType) right).getKeyType());
            Optional<DataType> valueType = findWiderTypeForTwoForCaseWhen(
                    ((MapType) left).getValueType(), ((MapType) right).getValueType());
            if (keyType.isPresent() && valueType.isPresent()) {
                return Optional.of(MapType.of(keyType.get(), valueType.get()));
            }
        } else if (left instanceof StructType && right instanceof StructType) {
            List<StructField> leftFields = ((StructType) left).getFields();
            List<StructField> rightFields = ((StructType) right).getFields();
            if (leftFields.size() != rightFields.size()) {
                return Optional.empty();
            }
            List<StructField> newFields = Lists.newArrayList();
            for (int i = 0; i < leftFields.size(); i++) {
                Optional<DataType> newDataType = findWiderTypeForTwoForCaseWhen(leftFields.get(i).getDataType(),
                        rightFields.get(i).getDataType());
                if (newDataType.isPresent()) {
                    // Legacy CASE must admit both declared NULLs and NULLs introduced by either
                    // arm's cast, independent of the order in which arms are reduced.
                    boolean nullable = leftFields.get(i).isNullable() || rightFields.get(i).isNullable()
                            || castMayProduceNull(leftFields.get(i).getDataType(), newDataType.get())
                            || castMayProduceNull(rightFields.get(i).getDataType(), newDataType.get());
                    newFields.add(leftFields.get(i).withDataTypeAndNullable(newDataType.get(), nullable));
                } else {
                    return Optional.empty();
                }
            }
            return Optional.of(new StructType(newFields));
        }
        return Optional.empty();
    }

    /**
     * two types' common type, see TypeCoercionUtilsTest#testFindCommonPrimitiveTypeForCaseWhen()
     */
    @VisibleForTesting
    @Deprecated
    public static Optional<DataType> findCommonPrimitiveTypeForCaseWhen(DataType t1, DataType t2) {
        if (t1.isVarBinaryType() || t2.isVarBinaryType()) {
            return findCommonBinaryType(t1, t2);
        }
        if (!(t1 instanceof PrimitiveType) || !(t2 instanceof PrimitiveType)) {
            return Optional.empty();
        }

        if (t1.equals(t2)) {
            return Optional.of(t1);
        }

        if (t1.isNullType()) {
            return Optional.of(t2);
        }
        if (t2.isNullType()) {
            return Optional.of(t1);
        }

        if (t1 instanceof VariantType && t2 instanceof VariantType) {
            return findCommonVariantType();
        }

        // objectType only support compare with itself, so return empty here.
        if (t1.isObjectType() || t2.isObjectType()) {
            return Optional.empty();
        }

        // TODO: support ALL type

        // string-like vs all other type
        if (t1.isStringLikeType() || t2.isStringLikeType()) {
            if ((t1.isCharType() || t1.isVarcharType()) && (t2.isCharType() || t2.isVarcharType())) {
                int len = Math.max(((CharacterType) t1).getLen(), ((CharacterType) t2).getLen());
                if (((CharacterType) t1).getLen() < 0 || ((CharacterType) t2).getLen() < 0) {
                    len = VarcharType.SYSTEM_DEFAULT.getLen();
                }
                return Optional.of(VarcharType.createVarcharType(len));
            }
            return Optional.of(StringType.INSTANCE);
        }

        if (t1 instanceof TimeStampNsType) {
            return getCommonDataTypeWithTimeStampNsType(t2);
        }
        if (t2 instanceof TimeStampNsType) {
            return getCommonDataTypeWithTimeStampNsType(t1);
        }

        // decimal with date should return double
        if ((t1.isDecimalV2Type() && t2.isDateType()) || (t2.isDecimalV2Type() && t1.isDateType())) {
            return Optional.of(DoubleType.INSTANCE);
        }
        if ((t1.isDecimalV2Type() && t2.isDateV2Type()) || (t2.isDecimalV2Type() && t1.isDateV2Type())) {
            return Optional.of(DoubleType.INSTANCE);
        }
        if ((t1.isDecimalV3Type() && t2.isDateType()) || (t2.isDecimalV3Type() && t1.isDateType())) {
            return Optional.of(DoubleType.INSTANCE);
        }
        if ((t1.isDecimalV3Type() && t2.isDateV2Type()) || (t2.isDecimalV3Type() && t1.isDateV2Type())) {
            return Optional.of(DoubleType.INSTANCE);
        }

        // decimalv3 and floating type
        if (t1.isDecimalV3Type() || t2.isDecimalV3Type()) {
            if (t1.isFloatType() || t2.isDoubleType() || t1.isDoubleType() || t2.isFloatType()) {
                return Optional.of(DoubleType.INSTANCE);
            }
        }

        // decimal precision derive
        if (t1.isDecimalV3Type() || t2.isDecimalV3Type()) {
            return Optional.of(DecimalV3Type.widerDecimalV3Type(
                    DecimalV3Type.forType(t1), DecimalV3Type.forType(t2), true));
        }

        // decimalv2 and floating type
        if (t1.isDecimalV2Type() || t2.isDecimalV2Type()) {
            if (t1.isFloatType() || t2.isDoubleType() || t1.isDoubleType() || t2.isFloatType()) {
                return Optional.of(DoubleType.INSTANCE);
            }
        }

        if (t1.isDecimalV2Type() || t2.isDecimalV2Type()) {
            return Optional.of(DecimalV2Type.widerDecimalV2Type(DecimalV2Type.forType(t1), DecimalV2Type.forType(t2)));
        }

        // date-like type
        if (t1.isDateTimeV2Type() && t2.isDateTimeV2Type()) {
            return Optional.of(DateTimeV2Type.getWiderDatetimeV2Type((DateTimeV2Type) t1, (DateTimeV2Type) t2));
        }
        if (t1.isDateLikeType() && t2.isDateLikeType()) {
            if (t1.isDateTimeV2Type()) {
                return Optional.of(t1);
            }
            if (t2.isDateTimeV2Type()) {
                return Optional.of(t2);
            }
            if (t1.isTimeStampTzType()) {
                TimeStampTzType timeStampTzType = (TimeStampTzType) t1;
                return Optional.of(DateTimeV2Type.of(timeStampTzType.getScale()));
            }
            if (t2.isTimeStampTzType()) {
                TimeStampTzType timeStampTzType = (TimeStampTzType) t2;
                return Optional.of(DateTimeV2Type.of(timeStampTzType.getScale()));
            }
            if (t1.isDateV2Type() || t2.isDateV2Type()) {
                // datev2 vs datetime
                if (t1.isDateTimeType() || t2.isDateTimeType()) {
                    return Optional.of(DateTimeV2Type.SYSTEM_DEFAULT);
                }
                // datev2 vs date
                return Optional.of(DateV2Type.INSTANCE);
            }
            // date vs datetime
            return Optional.of(DateTimeType.INSTANCE);
        }
        if (t1.isDateLikeType() || t2.isDateLikeType()) {
            DataType dateType = t1;
            DataType otherType = t2;
            if (t2.isDateLikeType()) {
                dateType = t2;
                otherType = t1;
            }
            if (dateType.isDateType() || dateType.isDateV2Type()) {
                if (otherType.isIntegerType() || otherType.isBigIntType() || otherType.isLargeIntType()) {
                    return Optional.of(otherType);
                }
            }
            if (dateType.isDateTimeType() || dateType.isDateTimeV2Type() || dateType.isTimeStampTzType()) {
                if (otherType.isLargeIntType() || otherType.isDoubleType()) {
                    return Optional.of(otherType);
                }
            }
            return Optional.empty();
        }

        // time-like vs all other type
        if (t1.isTimeType() && t2.isTimeType()) {
            TimeV2Type time1 = (TimeV2Type) t1;
            TimeV2Type time2 = (TimeV2Type) t2;
            return Optional.of(TimeV2Type.of(Math.max(time1.getScale(), time2.getScale())));
        }
        if (t1.isTimeType() || t2.isTimeType()) {
            if (t1.isNumericType() || t2.isNumericType() || t1.isBooleanType() || t2.isBooleanType()) {
                return Optional.of(DoubleType.INSTANCE);
            }
            return Optional.empty();
        }

        // string-like, null, objected, decimal, date-like and time already processed
        // so only need to process numeric type without decimal plus boolean.
        if ((t1.isFloatType() && t2.isLargeIntType()) || (t1.isLargeIntType() && t2.isFloatType())) {
            return Optional.of(DoubleType.INSTANCE);
        }
        for (DataType dataType : NUMERIC_PRECEDENCE) {
            if (t1.equals(dataType) || t2.equals(dataType)) {
                return Optional.of(dataType);
            }
        }

        return Optional.empty();
    }

    private static Expression processDecimalV3BinaryArithmetic(BinaryArithmetic binaryArithmetic,
            Expression left, Expression right) {
        DecimalV3Type dt1 =
                DecimalV3Type.forType(TypeCoercionUtils.getNumResultType(left.getDataType()));
        DecimalV3Type dt2 =
                DecimalV3Type.forType(TypeCoercionUtils.getNumResultType(right.getDataType()));

        // add, subtract and mod should cast children to exactly same type as return type.
        // That return type is capped by enable_decimal256 and keeps the widest integral part of
        // the operands, so an operand whose integral part alone exceeds the decimal128 cap
        // (a decimal256 column, or a view output analyzed with the variable on) is narrowed first.
        if (binaryArithmetic instanceof Add || binaryArithmetic instanceof Subtract
                || binaryArithmetic instanceof Mod) {
            dt1 = narrowIfIntegralPartExceedsDecimal128(dt1);
            dt2 = narrowIfIntegralPartExceedsDecimal128(dt2);
            DecimalV3Type retType = binaryArithmetic.getDataTypeForDecimalV3(dt1, dt2);
            return castChildren(binaryArithmetic, left, right, retType);
        }
        // multiply do not need to cast children to same type
        return binaryArithmetic.withChildren(castIfNotSameType(left, dt1),
                castIfNotSameType(right, dt2));
    }

    private static DecimalV3Type narrowIfIntegralPartExceedsDecimal128(DecimalV3Type type) {
        if (type.getRange() <= DecimalV3Type.MAX_DECIMAL128_PRECISION) {
            return type;
        }
        return DecimalV3Type.narrowToDecimal128IfDisabled(type);
    }

    /**
     * get min and max value of a data type
     *
     * @param dataType specific data type
     * @return min and max values pair
     */
    public static Optional<Pair<BigDecimal, BigDecimal>> getDataTypeMinMaxValue(DataType dataType) {
        if (dataType.isTinyIntType()) {
            return Optional.of(Pair.of(new BigDecimal(Byte.MIN_VALUE), new BigDecimal(Byte.MAX_VALUE)));
        } else if (dataType.isSmallIntType()) {
            return Optional.of(Pair.of(new BigDecimal(Short.MIN_VALUE), new BigDecimal(Short.MAX_VALUE)));
        } else if (dataType.isIntegerType()) {
            return Optional.of(Pair.of(new BigDecimal(Integer.MIN_VALUE), new BigDecimal(Integer.MAX_VALUE)));
        } else if (dataType.isBigIntType()) {
            return Optional.of(Pair.of(new BigDecimal(Long.MIN_VALUE), new BigDecimal(Long.MAX_VALUE)));
        } else if (dataType.isLargeIntType()) {
            return Optional.of(Pair.of(new BigDecimal(LargeIntType.MIN_VALUE), new BigDecimal(LargeIntType.MAX_VALUE)));
        } else if (dataType.isFloatType()) {
            return Optional.of(Pair.of(BigDecimal.valueOf(-Float.MAX_VALUE), new BigDecimal(Float.MAX_VALUE)));
        } else if (dataType.isDoubleType()) {
            return Optional.of(Pair.of(BigDecimal.valueOf(-Double.MAX_VALUE), new BigDecimal(Double.MAX_VALUE)));
        } else if (dataType.isDecimalV3Type()) {
            DecimalV3Type type = (DecimalV3Type) dataType;
            int precision = type.getPrecision();
            int scale = type.getScale();
            if (scale >= 0) {
                StringBuilder sb = new StringBuilder();
                sb.append(StringUtils.repeat('9', precision - scale));
                if (sb.length() == 0) {
                    sb.append('0');
                }
                if (scale > 0) {
                    sb.append('.');
                    sb.append(StringUtils.repeat('9', scale));
                }
                return Optional.of(Pair.of(new BigDecimal("-" + sb.toString()), new BigDecimal(sb.toString())));
            }
        }

        return Optional.empty();
    }

    private static void checkNoVarbinaryComparison(String operation, List<Expression> arguments) {
        // Common binary types support value selection, but BE comparison kernels do not.
        // Check before equal-type shortcuts or casts can hide an unsupported binary argument.
        for (Expression argument : arguments) {
            if (hasVarBinaryType(argument.getDataType())) {
                throw new AnalysisException(operation + " does not support VARBINARY arguments");
            }
        }
    }

    private static Optional<DataType> findCommonBinaryType(DataType left, DataType right) {
        if (left.isVarBinaryType() && right.isVarBinaryType()) {
            return Optional.of(VarBinaryType.createVarBinaryType(
                    Math.max(((VarBinaryType) left).len, ((VarBinaryType) right).len)));
        }
        DataType other = left.isVarBinaryType() ? right : left;
        // Cast character bytes to binary, never binary to text or the legacy DOUBLE fallback.
        if (other.isStringLikeType() || other.isNullType()) {
            return Optional.of(VarBinaryType.INSTANCE);
        }
        return Optional.empty();
    }

    // Supported comparison types must have a matching BE implementation.
    private static boolean supportCompare(DataType dataType, boolean allowStruct) {
        if (dataType.isArrayType()) {
            return supportCompare(((ArrayType) dataType).getItemType(), allowStruct);
        }
        if (allowStruct && dataType instanceof StructType) {
            for (StructField field : ((StructType) dataType).getFields()) {
                if (!supportCompare(field.getDataType(), allowStruct)) {
                    return false;
                }
            }
            return true;
        }
        if (!(dataType instanceof PrimitiveType)) {
            return false;
        }
        if (dataType.isJsonType() || dataType.isObjectOrVariantType()) {
            return false;
        }
        return true;
    }
}
