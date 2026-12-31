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

package org.apache.doris.nereids.rules.expression.check;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.jobs.rewrite.BottomUpVisitorRewriteJob;
import org.apache.doris.nereids.rules.FilteredRules;
import org.apache.doris.nereids.rules.expression.ExpressionPatternMatcher;
import org.apache.doris.nereids.rules.expression.ExpressionPatternRuleFactory;
import org.apache.doris.nereids.rules.expression.ExpressionRewrite;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.rules.expression.rules.ConvertAggStateCast;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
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
import org.apache.doris.nereids.types.HllType;
import org.apache.doris.nereids.types.IPv4Type;
import org.apache.doris.nereids.types.IPv6Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.QuantileStateType;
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
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.nereids.types.coercion.PrimitiveType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * check cast valid
 */
public class CheckCast implements ExpressionPatternRuleFactory {
    public static CheckCast INSTANCE = new CheckCast();
    public static final Map<Class<? extends DataType>, Set<Class<? extends DataType>>> strictCastWhiteList;
    public static final Map<Class<? extends DataType>, Set<Class<? extends DataType>>> unStrictCastWhiteList;
    private static final ExpressionRewrite AGG_STATE_CAST_REWRITE =
            new ExpressionRewrite((expr, ctx) -> rewriteCasts(expr, false));
    private static final BottomUpVisitorRewriteJob PLAN_AGG_STATE_CAST_REWRITE =
            new BottomUpVisitorRewriteJob(
                    new FilteredRules(AGG_STATE_CAST_REWRITE.buildRules()), Predicates.alwaysTrue());

    static {
        Set<Class<? extends DataType>> allowedTypes = Sets.newHashSet();
        strictCastWhiteList = Maps.newHashMap();
        unStrictCastWhiteList = Maps.newHashMap();

        /*------------------------------FOR STRICT CAST--------------------------------------*/
        // Boolean
        allowToBasicType(allowedTypes);
        allowedTypes.remove(DateType.class);
        allowedTypes.remove(DateV2Type.class);
        allowedTypes.remove(DateTimeType.class);
        allowedTypes.remove(DateTimeV2Type.class);
        allowedTypes.remove(TimeStampNsType.class);
        allowedTypes.remove(TimeV2Type.class);
        allowedTypes.add(JsonType.class);
        strictCastWhiteList.put(BooleanType.class, allowedTypes);

        // Numeric
        allowedTypes = Sets.newHashSet();
        allowToBasicType(allowedTypes);
        allowedTypes.add(JsonType.class);
        strictCastWhiteList.put(TinyIntType.class, allowedTypes);
        strictCastWhiteList.put(SmallIntType.class, allowedTypes);
        strictCastWhiteList.put(IntegerType.class, allowedTypes);
        strictCastWhiteList.put(BigIntType.class, allowedTypes);
        strictCastWhiteList.put(LargeIntType.class, allowedTypes);
        strictCastWhiteList.put(FloatType.class, allowedTypes);
        strictCastWhiteList.put(DoubleType.class, allowedTypes);
        strictCastWhiteList.put(DecimalV2Type.class, allowedTypes);
        strictCastWhiteList.put(DecimalV3Type.class, allowedTypes);

        // Date
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(IntegerType.class);
        allowedTypes.add(BigIntType.class);
        allowedTypes.add(LargeIntType.class);
        allowedTypes.add(DateType.class);
        allowedTypes.add(DateV2Type.class);
        allowedTypes.add(DateTimeType.class);
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(DateType.class, allowedTypes);
        strictCastWhiteList.put(DateV2Type.class, allowedTypes);

        // DateTimeV1
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(BigIntType.class);
        allowedTypes.add(LargeIntType.class);
        allowedTypes.add(DateType.class);
        allowedTypes.add(DateV2Type.class);
        allowedTypes.add(DateTimeType.class);
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowedTypes.add(TimeV2Type.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(DateTimeType.class, allowedTypes);

        // DateTimeV2
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(BigIntType.class);
        allowedTypes.add(LargeIntType.class);
        allowedTypes.add(DateType.class);
        allowedTypes.add(DateV2Type.class);
        allowedTypes.add(DateTimeType.class);
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowedTypes.add(TimeV2Type.class);
        allowToStringLikeType(allowedTypes);
        allowedTypes.add(TimeStampTzType.class);
        strictCastWhiteList.put(DateTimeV2Type.class, allowedTypes);

        // TimestampNs
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(BigIntType.class);
        allowedTypes.add(LargeIntType.class);
        allowedTypes.add(DateType.class);
        allowedTypes.add(DateV2Type.class);
        allowedTypes.add(DateTimeType.class);
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowedTypes.add(TimeV2Type.class);
        allowToStringLikeType(allowedTypes);
        allowedTypes.add(TimeStampTzType.class);
        strictCastWhiteList.put(TimeStampNsType.class, allowedTypes);

        // timestamp tz
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowedTypes.add(TimeStampTzType.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(TimeStampTzType.class, allowedTypes);

        // Time
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(TinyIntType.class);
        allowedTypes.add(SmallIntType.class);
        allowedTypes.add(IntegerType.class);
        allowedTypes.add(BigIntType.class);
        allowedTypes.add(LargeIntType.class);
        allowedTypes.add(DateType.class);
        allowedTypes.add(DateV2Type.class);
        allowedTypes.add(DateTimeType.class);
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowedTypes.add(TimeV2Type.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(TimeV2Type.class, allowedTypes);

        // Char, Varchar, String
        allowedTypes = Sets.newHashSet();
        allowToBasicType(allowedTypes);
        allowedTypes.add(IPv4Type.class);
        allowedTypes.add(IPv6Type.class);
        allowedTypes.add(UuidType.class);
        allowedTypes.add(VarBinaryType.class);
        allowedTypes.add(TimeStampTzType.class);
        allowedTypes.add(TimeStampNsType.class);
        allowToComplexType(allowedTypes);
        allowedTypes.remove(HllType.class);
        allowedTypes.remove(BitmapType.class);
        allowedTypes.remove(QuantileStateType.class);
        strictCastWhiteList.put(CharType.class, allowedTypes);
        strictCastWhiteList.put(VarcharType.class, allowedTypes);
        strictCastWhiteList.put(StringType.class, allowedTypes);

        // IPV4
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(IPv4Type.class);
        allowedTypes.add(IPv6Type.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(IPv4Type.class, allowedTypes);

        // IPV6
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(IPv6Type.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(IPv6Type.class, allowedTypes);

        // UUID
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(UuidType.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(UuidType.class, allowedTypes);

        // bitmap
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(BitmapType.class);
        strictCastWhiteList.put(BitmapType.class, allowedTypes);

        // hll
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(HllType.class);
        strictCastWhiteList.put(HllType.class, allowedTypes);

        // quantile
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(QuantileStateType.class);
        strictCastWhiteList.put(QuantileStateType.class, allowedTypes);

        //varbinary
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(VarBinaryType.class);
        allowToStringLikeType(allowedTypes);
        strictCastWhiteList.put(VarBinaryType.class, allowedTypes);

        // array
        allowedTypes = Sets.newHashSet();
        allowToStringLikeType(allowedTypes);
        allowedTypes.add(ArrayType.class);
        allowedTypes.add(JsonType.class);
        strictCastWhiteList.put(ArrayType.class, allowedTypes);

        // map
        allowedTypes = Sets.newHashSet();
        allowToStringLikeType(allowedTypes);
        allowedTypes.add(MapType.class);
        strictCastWhiteList.put(MapType.class, allowedTypes);

        // struct
        allowedTypes = Sets.newHashSet();
        allowToStringLikeType(allowedTypes);
        allowedTypes.add(StructType.class);
        allowedTypes.add(JsonType.class);
        strictCastWhiteList.put(StructType.class, allowedTypes);

        // json
        allowedTypes = Sets.newHashSet();
        allowToBasicType(allowedTypes);
        allowedTypes.remove(DateType.class);
        allowedTypes.remove(DateV2Type.class);
        allowedTypes.remove(DateTimeType.class);
        allowedTypes.remove(DateTimeV2Type.class);
        allowedTypes.remove(TimeStampNsType.class);
        allowedTypes.remove(TimeV2Type.class);
        allowedTypes.add(ArrayType.class);
        allowedTypes.add(StructType.class);
        allowedTypes.add(JsonType.class);
        strictCastWhiteList.put(JsonType.class, allowedTypes);

        // VariantType source and target casts are validated by
        // VariantType.isSupportedComputeV2CastSource/Target in check().

        /*------------------------------FOR UN-STRICT CAST--------------------------------------*/
        // Date
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(FloatType.class);
        allowedTypes.add(DoubleType.class);
        unStrictCastWhiteList.put(DateType.class, allowedTypes);
        unStrictCastWhiteList.put(DateV2Type.class, allowedTypes);

        // DateTime
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(FloatType.class);
        allowedTypes.add(DoubleType.class);
        unStrictCastWhiteList.put(DateTimeType.class, allowedTypes);
        unStrictCastWhiteList.put(DateTimeV2Type.class, allowedTypes);
        unStrictCastWhiteList.put(TimeStampNsType.class, allowedTypes);

        // Time
        allowedTypes = Sets.newHashSet();
        allowedTypes.add(FloatType.class);
        allowedTypes.add(DoubleType.class);
        unStrictCastWhiteList.put(TimeV2Type.class, allowedTypes);
    }

    private static void allowToBasicType(Set<Class<? extends DataType>> allowedTypes) {
        allowedTypes.add(BooleanType.class);
        allowedTypes.add(TinyIntType.class);
        allowedTypes.add(SmallIntType.class);
        allowedTypes.add(IntegerType.class);
        allowedTypes.add(BigIntType.class);
        allowedTypes.add(LargeIntType.class);
        allowedTypes.add(FloatType.class);
        allowedTypes.add(DoubleType.class);
        allowedTypes.add(DecimalV2Type.class);
        allowedTypes.add(DecimalV3Type.class);
        allowedTypes.add(DateType.class);
        allowedTypes.add(DateV2Type.class);
        allowedTypes.add(DateTimeType.class);
        allowedTypes.add(DateTimeV2Type.class);
        allowedTypes.add(TimeStampNsType.class);
        allowedTypes.add(TimeV2Type.class);
        allowToStringLikeType(allowedTypes);
    }

    private static void allowToStringLikeType(Set<Class<? extends DataType>> allowedTypes) {
        allowedTypes.add(CharType.class);
        allowedTypes.add(VarcharType.class);
        allowedTypes.add(StringType.class);
    }

    private static void allowToComplexType(Set<Class<? extends DataType>> allowedTypes) {
        allowedTypes.add(BitmapType.class);
        allowedTypes.add(HllType.class);
        allowedTypes.add(JsonType.class);
        allowedTypes.add(ArrayType.class);
        allowedTypes.add(MapType.class);
        allowedTypes.add(StructType.class);
        allowedTypes.add(AggStateType.class);
        allowedTypes.add(QuantileStateType.class);
    }

    @Override
    public List<ExpressionPatternMatcher<? extends Expression>> buildRules() {
        return ImmutableList.of(
                matchesType(Cast.class).then(CheckCast::validate).toRule(ExpressionRuleType.CHECK_CAST)
        );
    }

    /** Validate a bound cast after expression rewrites. */
    public static Cast validate(Cast cast) {
        DataType source = cast.child().getDataType();
        DataType target = cast.getDataType();
        if (!check(source, target, SessionVariable.enableStrictCast())) {
            throw new AnalysisException("cannot cast " + source.toSql() + " to " + target.toSql());
        }
        return cast;
    }

    private static Expression rewriteCasts(Expression expr, boolean validateCasts) {
        if (expr instanceof Cast) {
            expr = ConvertAggStateCast.convert((Cast) expr);
        }
        if (expr.arity() > 0) {
            ImmutableList.Builder<Expression> children = ImmutableList.builderWithExpectedSize(expr.arity());
            boolean changed = false;
            for (Expression child : expr.children()) {
                Expression newChild = rewriteCasts(child, validateCasts);
                changed |= newChild != child;
                children.add(newChild);
            }
            if (changed) {
                expr = expr.withChildren(children.build());
            }
        }
        if (validateCasts && expr instanceof Cast) {
            validate((Cast) expr);
        }
        return expr;
    }

    /**
     * Push down AGG_STATE casts across an analyzed plan without letting session
     * {@code disable_nereids_rules} skip expression rewrites, optionally validating all casts.
     */
    public static LogicalPlan rewriteCasts(
            LogicalPlan plan, CascadesContext cascadesContext, boolean validateCasts) {
        ConnectContext connectContext = cascadesContext.getConnectContext();
        Set<String> savedDisableRules = connectContext != null && connectContext.getSessionVariable() != null
                ? connectContext.getSessionVariable().getDisableNereidsRuleNames() : null;
        if (savedDisableRules != null && !savedDisableRules.isEmpty()) {
            connectContext.getSessionVariable().setDisableNereidsRules("");
            cascadesContext.getStatementContext().invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
        }
        LogicalPlan rewritten;
        try {
            cascadesContext.setRewritePlan(plan);
            PLAN_AGG_STATE_CAST_REWRITE.execute(cascadesContext.getCurrentJobContext());
            rewritten = (LogicalPlan) cascadesContext.getRewritePlan();
        } finally {
            if (savedDisableRules != null && !savedDisableRules.isEmpty()) {
                connectContext.getSessionVariable().setDisableNereidsRules(String.join(",", savedDisableRules));
                cascadesContext.getStatementContext().invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
            }
        }
        if (validateCasts) {
            rewritten.foreach(node -> {
                for (Expression expr : ((Plan) node).getExpressions()) {
                    rewriteCasts(expr, true);
                }
            });
        }
        return rewritten;
    }

    /** Push down AGG_STATE casts top-down and validate all resulting casts bottom-up. */
    public static Expression rewriteAndValidate(Expression expr) {
        return rewriteCasts(expr, true);
    }

    /** Push down AGG_STATE casts and validate all resulting casts across an analyzed plan. */
    public static LogicalPlan rewriteAndValidate(LogicalPlan plan, CascadesContext cascadesContext) {
        return rewriteCasts(plan, cascadesContext, true);
    }

    public static boolean checkWithLooseAggState(DataType originalType, DataType targetType, boolean isStrictMode) {
        return check(originalType, targetType, isStrictMode, true);
    }

    public static boolean check(DataType originalType, DataType targetType, boolean isStrictMode) {
        return check(originalType, targetType, isStrictMode, false);
    }

    /**
     * check cast valid or not.
     */
    public static boolean check(DataType originalType, DataType targetType,
            boolean isStrictMode, boolean looseAggState) {
        if (originalType.typeContainsFile() || targetType.typeContainsFile()) {
            return false;
        }
        if (originalType.isNullType()) {
            return true;
        }
        if (targetType.isVariantType()) {
            return VariantType.isSupportedComputeV2CastSource(originalType);
        }
        if (originalType.isVariantType()) {
            return VariantType.isSupportedComputeV2CastTarget(targetType);
        }
        if (originalType.equals(targetType)) {
            return true;
        }
        // for plan, we will first add a cast on AggStateType, and then apply a rule to remove cast if could be.
        // so here, we should only check function name and parameters list size.
        if (looseAggState && originalType instanceof AggStateType && targetType instanceof AggStateType) {
            AggStateType originalAggState = (AggStateType) originalType;
            AggStateType targetAggState = (AggStateType) targetType;
            if (originalAggState.getFunctionName().equalsIgnoreCase(targetAggState.getFunctionName())
                    && originalAggState.getSubTypes().size() == targetAggState.getSubTypes().size()) {
                return true;
            }
        }
        // New check strict and un-strict cast logic, the check logic is not completed yet.
        // So for now, if the new check logic return false,
        // we return false to disable this cast, otherwise, we still go through the old check logic.
        if (!strictCastWhiteList.containsKey(originalType.getClass())
                || !strictCastWhiteList.get(originalType.getClass()).contains(targetType.getClass())) {
            if (isStrictMode) {
                return false;
            } else if (!unStrictCastWhiteList.containsKey(originalType.getClass())
                    || !unStrictCastWhiteList.get(originalType.getClass()).contains(targetType.getClass())) {
                return false;
            }
        }
        // Parsing text or JSON into a container cannot construct typed spatial leaves.
        if ((originalType instanceof CharacterType || originalType.isJsonType())
                && targetType.isComplexType() && targetType.toCatalogDataType().typeContainsSpatialType()) {
            return false;
        }
        // The following code is old check logic.
        if (originalType instanceof CharacterType && !(targetType instanceof PrimitiveType)) {
            // CharacterType couldn't cast to Object type which contains HllType, BitmapType or QuantileStateType
            return !checkTypeContainsType(targetType, HllType.class)
                    && !checkTypeContainsType(targetType, BitmapType.class)
                    && !checkTypeContainsType(targetType, QuantileStateType.class);
        }
        if (originalType instanceof AggStateType && targetType instanceof CharacterType) {
            return true;
        }
        if (originalType instanceof ArrayType && targetType instanceof ArrayType) {
            return check(((ArrayType) originalType).getItemType(), ((ArrayType) targetType).getItemType(),
                    isStrictMode);
        } else if (originalType instanceof MapType && targetType instanceof MapType) {
            return check(((MapType) originalType).getKeyType(), ((MapType) targetType).getKeyType(), isStrictMode)
                    && check(((MapType) originalType).getValueType(), ((MapType) targetType).getValueType(),
                    isStrictMode);
        } else if (originalType instanceof StructType && targetType instanceof StructType) {
            List<StructField> targetFields = ((StructType) targetType).getFields();
            List<StructField> originalFields = ((StructType) originalType).getFields();
            if (targetFields.size() != originalFields.size()) {
                return false;
            }
            for (int i = 0; i < targetFields.size(); i++) {
                // A nullable target can safely accept a required source, but the inverse would
                // allow a possible NULL into a required nested field.
                if (originalFields.get(i).isNullable() && !targetFields.get(i).isNullable()) {
                    return false;
                }
                // Non-strict conversion failures become NULL, while strict conversion failures abort the cast;
                // only non-strict mode can therefore violate a required target through a failed conversion.
                if (!isStrictMode && !targetFields.get(i).isNullable()
                        && Cast.castNullable(false, originalFields.get(i).getDataType(),
                                targetFields.get(i).getDataType())) {
                    return false;
                }
                if (!check(originalFields.get(i).getDataType(), targetFields.get(i).getDataType(), isStrictMode)) {
                    return false;
                }
            }
            return true;
        } else if (originalType.isComplexType() && targetType.isJsonType()) {
            return !checkTypeContainsType(originalType, MapType.class);
        } else {
            return true;
        }
    }

    /**
     * check if sourceType contains the given targetType
     *
     * @param sourceType need to check
     * @param targetType targetType to find
     * @return true if complexType contains the targetType.
     */
    public static boolean checkTypeContainsType(DataType sourceType, Class<? extends DataType> targetType) {
        if (sourceType.getClass().equals(targetType)) {
            return true;
        }
        if (sourceType.isArrayType()) {
            return checkTypeContainsType(((ArrayType) sourceType).getItemType(), targetType);
        } else if (sourceType.isMapType()) {
            return checkTypeContainsType(((MapType) sourceType).getKeyType(), targetType)
                    || checkTypeContainsType(((MapType) sourceType).getValueType(), targetType);
        } else if (sourceType.isStructType()) {
            for (StructField f : ((StructType) sourceType).getFields()) {
                if (checkTypeContainsType(f.getDataType(), targetType)) {
                    return true;
                }
            }
        }
        return false;
    }
}
