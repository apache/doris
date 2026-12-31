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

import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DayName;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.LastDay;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MonthName;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Substring;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.coercion.CharacterType;

/** Shared context-call and CAST shape helpers used by capture, matching and parameterization. */
public final class SPMPayloads {
    private SPMPayloads() {
    }

    /** The parser implements a bounded character CAST as SUBSTR(CAST(value), 1, width). */
    public static boolean isCharacterCastTruncation(Expression expression) {
        if (expression.arity() != 3
                || !(isBuiltin(expression, "substr", Substring.class)
                    || isBuiltin(expression, "substring", Substring.class))
                || !(expression.child(1) instanceof IntegerLikeLiteral)
                || !(expression.child(2) instanceof IntegerLikeLiteral)) {
            return false;
        }
        Expression cast = expression.child(0);
        return cast instanceof Cast && ((Cast) cast).isExplicitType()
                && cast.getDataType() instanceof CharacterType
                && ((CharacterType) cast.getDataType()).getLen() >= 0
                && ((IntegerLikeLiteral) expression.child(1)).getLongValue() == 1
                && ((IntegerLikeLiteral) expression.child(2)).getLongValue()
                        == ((CharacterType) cast.getDataType()).getLen();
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
        return target.isDecimalLikeType() && isNumericExpression(child);
    }

    static boolean isSensitiveLiteralCast(Expression expression) {
        return isLiteralCast(expression) && SPMPlanTreeSupport.castMayDependOnSession((Cast) expression,
                expression.child(0) instanceof Literal ? expression.child(0).getDataType() : null);
    }

    private static boolean isArithmetic(Expression expression) {
        return expression instanceof Add || expression instanceof Subtract
                || expression instanceof Multiply || expression instanceof Divide;
    }

    private static boolean isNumericExpression(Expression expression) {
        if (expression instanceof Literal) {
            return expression.getDataType().isIntegerLikeType() || expression.getDataType().isDecimalLikeType()
                    || expression.getDataType().isFloatLikeType();
        }
        return isArithmetic(expression)
                && expression.children().stream().allMatch(child -> isNumericExpression(child));
    }

    private static boolean isSupportedScalarType(DataType type) {
        return type.isNumericType() || type.isBooleanType() || type.isStringLikeType()
                || type.isDateLikeType() || type.isTimeType() || type.isNullType()
                || type.isUuidType() || type.isIPv4Type() || type.isIPv6Type();
    }

}
