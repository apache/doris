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

package org.apache.doris.nereids.spm.matcher;

import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NumericLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.qe.SessionVariable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.regex.Pattern;

/** Read-only admission of a caller literal to a capture-time implicit type. */
public final class SPMTypeAdmission {
    private static final Pattern ISO_DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Pattern COMPACT_DATE = Pattern.compile("[0-9]{8}");
    private static final String LOCAL_TIMESTAMP = "[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}";
    private static final Pattern ISO_DATETIME = Pattern.compile(LOCAL_TIMESTAMP + "(\\.[0-9]{1,6})?");
    private static final Pattern ISO_TIMESTAMP_NS = Pattern.compile(LOCAL_TIMESTAMP + "\\.[0-9]{9}");

    private SPMTypeAdmission() {
    }

    /** Zone-free spellings of typed literals emitted by the SQL renderer. This does not validate the value. */
    public static boolean isLocalDateTimeText(String text) {
        return ISO_DATETIME.matcher(text).matches() || ISO_TIMESTAMP_NS.matcher(text).matches();
    }

    /** Compare supported source domains without replacing the caller's expression. */
    public static boolean sameDomain(Expression captured, Expression caller) {
        if (captured instanceof ArrayLiteral && caller instanceof ArrayLiteral) {
            return sameArrayDomain(((ArrayLiteral) captured).getValue(), ((ArrayLiteral) caller).getValue());
        }
        return sameScalarDomain(captured, caller);
    }

    private static boolean sameScalarDomain(Expression captured, Expression caller) {
        if (!supportedLiteral(captured) || !supportedLiteral(caller)) {
            return false;
        }
        DataType from = captured.getDataType();
        DataType to = caller.getDataType();
        return (isScalar(from) && isScalar(to))
                && (from.isNullType() || to.isNullType() || from.equals(to)
                    || (from.isNumericType() && to.isNumericType())
                    || (from.isStringLikeType() && to.isStringLikeType())
                    || (isDate(from) && isDate(to))
                    || (isDateTime(from) && isDateTime(to)));
    }

    /** A NULL can move between positions, but cannot bridge unrelated element domains. */
    static boolean sameArrayDomain(List<? extends Expression> captured, List<? extends Expression> caller) {
        if (captured.size() != caller.size()) {
            return false;
        }
        boolean changedNulls = false;
        Expression firstValue = null;
        boolean callerHasValue = false;
        for (int i = 0; i < captured.size(); i++) {
            Expression left = captured.get(i);
            Expression right = caller.get(i);
            if (!sameScalarDomain(left, right)) {
                return false;
            }
            if (firstValue == null && !left.isNullLiteral()) {
                firstValue = left;
            }
            callerHasValue |= !right.isNullLiteral();
            changedNulls |= left.isNullLiteral() != right.isNullLiteral();
        }
        // ARRAY(1, NULL) and ARRAY(NULL, 'x') pass every positional check. Require a
        // non-NULL witness on both sides and one common domain when the NULL mask changes.
        if (changedNulls) {
            // An unchanged ARRAY(NULL, ...) has only fixed NULL markers and needs no witness.
            if (firstValue == null || !callerHasValue) {
                return false;
            }
            for (int i = 0; i < captured.size(); i++) {
                if (!sameScalarDomain(firstValue, captured.get(i)) || !sameScalarDomain(firstValue, caller.get(i))) {
                    return false;
                }
            }
        }
        return true;
    }

    /** Stable identity of the admitted source domain, independent of numeric precision or literal value. */
    public static String domainKey(DataType type) {
        if (type instanceof ArrayType) {
            return "ARRAY<" + domainKey(((ArrayType) type).getItemType()) + ">";
        }
        if (type.isNumericType()) {
            return "NUMERIC";
        }
        if (type.isStringLikeType()) {
            return "STRING";
        }
        if (isDate(type)) {
            return "DATE";
        }
        if (isDateTime(type)) {
            return "DATETIME";
        }
        return type.toSql();
    }

    /** One value marker can hold a flat array. IN lists and direct scalar projections stay scalar-only. */
    public static boolean supportedValue(Expression expression) {
        if (!(expression instanceof ArrayLiteral)) {
            return supportedLiteral(expression);
        }
        List<Literal> items = ((ArrayLiteral) expression).getValue();
        return items.stream().anyMatch(item -> !item.isNullLiteral())
                && items.stream().allMatch(SPMTypeAdmission::supportedLiteral);
    }

    public static boolean supportedLiteral(Expression expression) {
        return expression instanceof Literal && isScalar(expression.getDataType()) && finite(expression);
    }

    public static boolean isScalar(DataType type) {
        return type.isNumericType() || type.isStringLikeType() || type.isBooleanType()
                || type.isDateLikeType() || type.isNullType();
    }

    /** Check exact representability. The temporary mathematical value is never returned to the caller. */
    public static boolean admits(Expression expression, DataType target) {
        if (expression instanceof ArrayLiteral) {
            return target instanceof ArrayType && supportedValue(expression)
                    && ((ArrayLiteral) expression).getValue().stream()
                            .allMatch(item -> admitsInternal(item, ((ArrayType) target).getItemType(), true));
        }
        return admitsInternal(expression, target, true);
    }

    /**
     * List markers do not record each original source role. Keep their existing conversion contract
     * instead of admitting new cross-domain list items solely because the scalar conversion is exact.
     */
    static boolean admitsListItem(Expression expression, DataType target) {
        return admitsInternal(expression, target, false);
    }

    private static boolean admitsInternal(Expression expression, DataType target, boolean scalarMarker) {
        if (!(expression instanceof Literal) || !isScalar(target)) {
            return false;
        }
        Literal literal = (Literal) expression;
        if (literal.isNullLiteral()) {
            return true;
        }
        DataType source = literal.getDataType();
        if (literal instanceof NumericLiteral && target.isNumericType()) {
            try {
                if (source.isFloatLikeType()
                        && Double.doubleToRawLongBits(((Number) literal.getValue()).doubleValue())
                                == Double.doubleToRawLongBits(-0.0d)) {
                    return target.isFloatLikeType();
                }
                BigDecimal value = exactNumericValue((NumericLiteral) literal);
                if (target.isIntegralType()) {
                    return fitsInteger(value.toBigIntegerExact(), target);
                }
                if (target instanceof DecimalV3Type) {
                    DecimalV3Type decimal = (DecimalV3Type) target;
                    return fitsDecimal(value, decimal.getPrecision(), decimal.getScale());
                }
                if (target instanceof DecimalV2Type) {
                    DecimalV2Type decimal = (DecimalV2Type) target;
                    return fitsDecimal(value, decimal.getPrecision(), decimal.getScale());
                }
                if (target.isFloatLikeType()) {
                    double result = target.isFloatType() ? value.floatValue() : value.doubleValue();
                    return Double.isFinite(result) && new BigDecimal(result).compareTo(value) == 0;
                }
                return false;
            } catch (ArithmeticException | NumberFormatException e) {
                return false;
            }
        }
        if (scalarMarker && literal instanceof NumericLiteral && (target.isStringType() || target.isVarcharType())
                && (source.isIntegerLikeType() || source.isDecimalLikeType())) {
            // The caller remains numeric. Certify only exact finite integral/decimal text,
            // including the sign and decimal point in the VARCHAR width check.
            try {
                Expression converted = literal.checkedCastTo(StringType.INSTANCE);
                return converted instanceof StringLikeLiteral && admitsInternal(converted, target, false)
                        && new BigDecimal(((StringLikeLiteral) converted).getStringValue())
                                .compareTo(((NumericLiteral) literal).getBigDecimalValue()) == 0;
            } catch (CastException | NumberFormatException e) {
                return false;
            }
        }
        if (literal instanceof StringLikeLiteral && target.isIntegralType()) {
            return admitsStringToInteger((StringLikeLiteral) literal, target);
        }
        if (scalarMarker && literal instanceof StringLikeLiteral && target.isDecimalLikeType()) {
            return admitsStringToDecimal((StringLikeLiteral) literal, target);
        }
        if (literal instanceof StringLikeLiteral && (isDate(target) || isDateTime(target))) {
            return admitsDateString((StringLikeLiteral) literal, target);
        }
        if (literal instanceof StringLikeLiteral && target.isStringLikeType()) {
            if (source.equals(target) || target.isStringType()) {
                return true;
            }
            if (target.isVarcharType()) {
                int len = ((CharacterType) target).getLen();
                String value = ((StringLikeLiteral) literal).getStringValue();
                return len < 0 || value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= len;
            }
            return false; // CHAR padding/canonicalization not certified
        }
        if (isDate(source) && isDate(target)) {
            return true;
        }
        if (scalarMarker && isDate(source) && isDateTime(target)) {
            try {
                Expression converted = literal.checkedCastTo(target);
                return converted instanceof DateTimeLiteral
                        && ((DateLiteral) literal).toJavaDateType()
                                .equals(((DateTimeLiteral) converted).toJavaDateType());
            } catch (CastException | DateTimeException e) {
                return false;
            }
        }
        if (isDateTime(source) && isDateTime(target)) {
            long factor = 1;
            int scale = target instanceof DateTimeV2Type ? ((DateTimeV2Type) target).getScale() : 0;
            for (int i = scale; i < 6; i++) {
                factor *= 10;
            }
            return ((DateTimeLiteral) literal).getMicroSecond() % factor == 0;
        }
        return source.equals(target);
    }

    /**
     * The string is never replaced by the checked integer. Match the engine's own lexical
     * grammar and conversion, and reject fractional truncation and overflow.
     */
    private static boolean admitsStringToInteger(StringLikeLiteral literal, DataType target) {
        String text = literal.getStringValue();
        boolean strict = SessionVariable.enableStrictCast();
        if (!(strict ? StringLikeLiteral.intStrictPattern : StringLikeLiteral.intUnStrictPattern)
                .matcher(text).matches()) {
            return false;
        }
        try {
            BigInteger exact = new BigDecimal(text.trim()).toBigIntegerExact();
            if (!fitsInteger(exact, target)) {
                return false;
            }
            Expression converted = literal.checkedCastTo(target, strict);
            return converted instanceof NumericLiteral
                    && ((NumericLiteral) converted).getBigDecimalValue().toBigIntegerExact().equals(exact);
        } catch (CastException | ArithmeticException | NumberFormatException e) {
            return false;
        }
    }

    /** Only finite, non-exponent decimal spellings that retain every digit and fit the target. */
    private static boolean admitsStringToDecimal(StringLikeLiteral literal, DataType target) {
        String text = literal.getStringValue();
        if (!StringLikeLiteral.intUnStrictPattern.matcher(text).matches()) {
            return false;
        }
        try {
            BigDecimal exact = new BigDecimal(text.trim());
            if (target instanceof DecimalV3Type) {
                // The non-exponent grammar above is a subset of StringLikeLiteral's decimal grammar.
                // Check the value directly: constructing a DecimalV3Literal enforces the session width.
                DecimalV3Type decimal = (DecimalV3Type) target;
                return fitsDecimal(exact, decimal.getPrecision(), decimal.getScale());
            }
            DecimalV2Type decimal = (DecimalV2Type) target;
            if (!fitsDecimal(exact, decimal.getPrecision(), decimal.getScale())) {
                return false;
            }
            Expression converted = literal.checkedCastTo(target);
            return converted instanceof NumericLiteral
                    && ((NumericLiteral) converted).getBigDecimalValue().compareTo(exact) == 0;
        } catch (CastException | ArithmeticException | NumberFormatException e) {
            return false;
        }
    }

    /** Accept only deterministic date/time spellings with exact native conversion, without zone or truncation. */
    private static boolean admitsDateString(StringLikeLiteral literal, DataType target) {
        String text = literal.getStringValue();
        try {
            LocalDateTime exact;
            if (ISO_DATE.matcher(text).matches()) {
                exact = LocalDate.parse(text).atStartOfDay();
            } else if (COMPACT_DATE.matcher(text).matches()) {
                exact = LocalDate.parse(text, DateTimeFormatter.BASIC_ISO_DATE).atStartOfDay();
            } else if (ISO_DATETIME.matcher(text).matches()) {
                exact = LocalDateTime.parse(text.replace(' ', 'T'));
            } else {
                return false;
            }
            Expression converted = literal.checkedCastTo(target);
            return converted instanceof DateLiteral
                    && ((DateLiteral) converted).toJavaDateType().equals(exact);
        } catch (CastException | DateTimeException e) {
            return false;
        }
    }

    private static boolean fitsInteger(BigInteger integer, DataType target) {
        int bits = target.isTinyIntType() ? 8 : target.isSmallIntType() ? 16
                : target.isIntegerType() ? 32 : target.isBigIntType() ? 64 : 128;
        return integer.bitLength() < bits;
    }

    private static boolean isDate(DataType type) {
        return type.isDateType() || type.isDateV2Type();
    }

    private static boolean isDateTime(DataType type) {
        return type.isDateTimeType() || type.isDateTimeV2Type();
    }

    private static boolean finite(Expression expression) {
        return expression.isNullLiteral() || !expression.getDataType().isFloatLikeType()
                || Double.isFinite(((Number) ((Literal) expression).getValue()).doubleValue());
    }

    private static BigDecimal exactNumericValue(NumericLiteral literal) {
        if (literal.getDataType().isFloatLikeType()) {
            return new BigDecimal(((Number) literal.getValue()).doubleValue());
        }
        return literal.getBigDecimalValue();
    }

    private static boolean fitsDecimal(BigDecimal value, int precision, int scale) {
        return value.setScale(scale, RoundingMode.UNNECESSARY).precision() <= precision;
    }
}
