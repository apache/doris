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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayAvg;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DayName;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.LastDay;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MonthName;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.TimeStampTzType;

/** Supported literal-bearing payloads of REPLACE and VALUES, with independent marker identities. */
public final class SPMPayloads {
    private SPMPayloads() {
    }

    /**
     * These payloads can use the ordinary literal parameterizer. Other carriers
     * (including unsupported context-sensitive call trees and implicit string/numeric conversions)
     * remain concrete and use the existing capture proof or raw replay.
     */
    public static boolean canParameterize(Expression expression) {
        Expression value = expression instanceof Alias || expression instanceof UnboundAlias
                ? expression.child(0) : expression;
        if (value instanceof Literal) {
            return isSupportedValueType(value.getDataType());
        }
        NestedContextPayload nested = nestedContextPayload(value);
        if (nested != null && nested.value() instanceof Literal) {
            return true;
        }
        if (isLiteralCast(value)) {
            return true;
        }
        if (isArithmetic(value) && isNumericExpression(value, true)) {
            return true;
        }
        if (value instanceof Like) {
            return value.children().stream().allMatch(e -> e instanceof UnboundSlot
                    || e instanceof SlotReference || e instanceof Literal && isSupportedValueType(e.getDataType()));
        }
        return isArrayAvg(value) && value.arity() == 1 && value.child(0) instanceof Literal
                && value.child(0).getDataType() instanceof ArrayType
                && isSupportedValueType(value.child(0).getDataType());
    }

    /** A certified outer/inner call pair and its sole substitutable value. */
    record NestedContextPayload(Class<? extends BoundFunction> innerClass, Expression inner, Expression value) {
        Long markerId() {
            if (value instanceof SpmConstVar) {
                return ((SpmConstVar) value).getId();
            }
            return isScalarMarker(value) ? SPMFrozenTreeReplacer.frozenPlaceholderId(value) : null;
        }
    }

    /**
     * Only DAYNAME/MONTHNAME(LAST_DAY(date literal)) and FROM_UNIXTIME(ABS(int literal)).
     * Check the actual bound operand types as well as the parsed arity and function names.
     * Implicit casts are binding details; explicit conversions are not in this whitelist.
     */
    static NestedContextPayload nestedContextPayload(Expression expression) {
        boolean integer = isBuiltin(expression, "from_unixtime", FromUnixtime.class);
        if (expression.arity() != 1 || !integer && !isBuiltin(expression, "dayname", DayName.class)
                && !isBuiltin(expression, "monthname", MonthName.class)) {
            return null;
        }
        if (expression instanceof BoundFunction) {
            DataType type = expression.child(0).getDataType();
            if (integer ? !type.isBigIntType() : !isDate(type)) {
                return null;
            }
        }
        Expression inner = withoutImplicitCasts(expression.child(0));
        Class<? extends BoundFunction> innerClass = integer ? Abs.class : LastDay.class;
        if (inner.arity() != 1 || !isBuiltin(inner, integer ? "abs" : "last_day", innerClass)) {
            return null;
        }
        if (inner instanceof BoundFunction && !isNestedInputType(inner.child(0).getDataType(), integer)) {
            return null;
        }
        Expression value = withoutImplicitCasts(inner.child(0));
        Expression literal = value instanceof SpmConstVar ? ((SpmConstVar) value).getValue() : value;
        if (literal instanceof Literal && isNestedInputType(literal.getDataType(), integer)
                || isScalarMarker(value)) {
            return new NestedContextPayload(innerClass, inner, value);
        }
        return null;
    }

    private static boolean isNestedInputType(DataType type, boolean integer) {
        // ABS over an INT-or-narrower argument has an integral result fitting BIGINT.
        // BIGINT/LARGEINT and decimal ABS require different conversion/overflow proofs.
        return integer ? type.isTinyIntType() || type.isSmallIntType() || type.isIntegerType() : isDate(type);
    }

    private static boolean isDate(DataType type) {
        return type.isDateType() || type.isDateV2Type();
    }

    private static Expression withoutImplicitCasts(Expression expression) {
        while (expression instanceof Cast && !((Cast) expression).isExplicitType()) {
            expression = expression.child(0);
        }
        return expression;
    }

    private static boolean isScalarMarker(Expression value) {
        return value instanceof UnboundFunction
                && SPMFrozenTreeReplacer.CONST_VAR_FUNC.equals(((UnboundFunction) value).getName())
                && SPMFrozenTreeReplacer.frozenPlaceholderId(value) != null;
    }

    private static boolean isBuiltin(Expression expression, String name, Class<? extends BoundFunction> type) {
        if (expression instanceof UnboundFunction) {
            UnboundFunction function = (UnboundFunction) expression;
            return (function.getDbName() == null || function.getDbName().isEmpty())
                    && name.equalsIgnoreCase(function.getName()) && !function.isDistinct();
        }
        return expression.getClass() == type;
    }

    static boolean isLiteralCast(Expression expression) {
        if (expression.getClass() != Cast.class || !((Cast) expression).isExplicitType()) {
            return false;
        }
        DataType target = expression.getDataType();
        if (!isSupportedScalarType(target) || target instanceof TimeStampTzType) {
            return false;
        }
        Expression child = expression.child(0);
        if (child instanceof Literal) {
            return isSupportedScalarType(child.getDataType()) && !(child.getDataType() instanceof TimeStampTzType);
        }
        return target.isDecimalLikeType() && isNumericExpression(child, false);
    }

    static boolean isSensitiveLiteralCast(Expression expression) {
        return isLiteralCast(expression) && SPMPlanTreeSupport.castMayDependOnSession((Cast) expression,
                expression.child(0) instanceof Literal ? expression.child(0).getDataType() : null);
    }

    private static boolean isArrayAvg(Expression expression) {
        if (expression instanceof ArrayAvg) {
            return true;
        }
        if (expression instanceof UnboundFunction) {
            UnboundFunction function = (UnboundFunction) expression;
            return (function.getDbName() == null || function.getDbName().isEmpty())
                    && "array_avg".equalsIgnoreCase(function.getName());
        }
        return false;
    }

    private static boolean isArithmetic(Expression expression) {
        return expression instanceof Add || expression instanceof Subtract
                || expression instanceof Multiply || expression instanceof Divide;
    }

    private static boolean isNumericExpression(Expression expression, boolean allowSlots) {
        if (expression instanceof Literal) {
            return expression.getDataType().isIntegerLikeType() || expression.getDataType().isDecimalLikeType()
                    || expression.getDataType().isFloatLikeType();
        }
        if (allowSlots && (expression instanceof UnboundSlot || expression instanceof SlotReference)) {
            return true;
        }
        return isArithmetic(expression)
                && expression.children().stream().allMatch(child -> isNumericExpression(child, allowSlots));
    }

    private static boolean isSupportedScalarType(DataType type) {
        return type.isNumericType() || type.isBooleanType() || type.isStringLikeType()
                || type.isDateLikeType() || type.isTimeType() || type.isNullType()
                || type.isUuidType() || type.isIPv4Type() || type.isIPv6Type();
    }

    private static boolean isSupportedValueType(DataType type) {
        return isSupportedScalarType(type)
                || type instanceof ArrayType && isSupportedValueType(((ArrayType) type).getItemType());
    }

    private static boolean sameValueCategory(DataType captured, DataType actual) {
        if (!isSupportedValueType(captured) || !isSupportedValueType(actual)) {
            return false;
        }
        if (captured.isNullType() || actual.isNullType()) {
            return true;
        }
        if (captured instanceof ArrayType && actual instanceof ArrayType) {
            return sameValueCategory(((ArrayType) captured).getItemType(), ((ArrayType) actual).getItemType());
        }
        // Width, string length, decimal precision/scale and datetime precision
        // are inferred from the caller's values, not the capture's type.
        return captured.equals(actual)
                || captured.isIntegerLikeType() && actual.isIntegerLikeType()
                || captured.isDecimalLikeType() && actual.isDecimalLikeType()
                || captured.isFloatLikeType() && actual.isFloatLikeType()
                || captured.isStringLikeType() && actual.isStringLikeType()
                || (captured.isDateType() || captured.isDateV2Type())
                    && (actual.isDateType() || actual.isDateV2Type())
                || (captured.isDateTimeType() || captured.isDateTimeV2Type())
                    && (actual.isDateTimeType() || actual.isDateTimeV2Type())
                || captured.isTimeStampTzType() && actual.isTimeStampTzType()
                || captured.isTimeStampNsType() && actual.isTimeStampNsType()
                || captured.isTimeType() && actual.isTimeType();
    }

    /** Marker values must stay in the same category inside these formerly concrete carriers. */
    static boolean matchesMarkerTypes(Expression bind, Expression user) {
        if (bind instanceof SpmConstVar) {
            if (!(user instanceof Literal)) {
                return false;
            }
            return sameValueCategory(((SpmConstVar) bind).getValue().getDataType(), user.getDataType());
        }
        NestedContextPayload nested = nestedContextPayload(bind);
        if (nested != null && nested.markerId() != null && nestedContextPayload(user) == null) {
            return false;
        }
        if (bind.arity() != user.arity()) {
            return false;
        }
        for (int i = 0; i < bind.arity(); i++) {
            if (!matchesMarkerTypes(bind.child(i), user.child(i))) {
                return false;
            }
        }
        return true;
    }
}
