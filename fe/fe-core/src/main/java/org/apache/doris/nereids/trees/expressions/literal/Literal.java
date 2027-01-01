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

package org.apache.doris.nereids.trees.expressions.literal;

import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.exceptions.UnboundException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.shape.LeafExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.Objects;
import java.util.Optional;

/**
 * All data type literal expression in Nereids.
 * TODO: Increase the implementation of sub expression. such as Integer.
 */
public abstract class Literal extends Expression implements LeafExpression {

    protected final DataType dataType;

    /**
     * Constructor for Literal.
     *
     * @param dataType logical data type in Nereids
     */
    public Literal(DataType dataType) {
        super(ImmutableList.of());
        this.dataType = Objects.requireNonNull(dataType);
    }

    /**
     * Get literal according to value type
     */
    public static Literal of(Object value) {
        if (value == null) {
            return new NullLiteral();
        } else if (value instanceof Byte) {
            return new TinyIntLiteral((Byte) value);
        } else if (value instanceof Short) {
            return new SmallIntLiteral((Short) value);
        } else if (value instanceof Integer) {
            return new IntegerLiteral((Integer) value);
        } else if (value instanceof Long) {
            return new BigIntLiteral((Long) value);
        } else if (value instanceof BigInteger) {
            return new LargeIntLiteral((BigInteger) value);
        } else if (value instanceof Float) {
            return new FloatLiteral((Float) value);
        } else if (value instanceof Double) {
            return new DoubleLiteral((Double) value);
        } else if (value instanceof BigDecimal) {
            if (Config.enable_decimal_conversion) {
                return new DecimalV3Literal((BigDecimal) value);
            } else {
                return new DecimalLiteral((BigDecimal) value);
            }
        } else if (value instanceof Boolean) {
            return BooleanLiteral.of((Boolean) value);
        } else if (value instanceof String) {
            return new StringLiteral((String) value);
        } else {
            throw new RuntimeException();
        }
    }

    public abstract Object getValue();

    protected String castValueToString() {
        return String.valueOf(getValue());
    }

    /**
     * Map literal to double, and keep "<=" order.
     * for numeric literal (int/long/double/float), directly convert to double
     * for char/varchar/string, we take first 8 chars as a int64, and convert it to double
     * for other literals, getDouble() is not used.
     * <p>
     * And hence, we could express the range of a datatype, and used in stats derive.
     * for example:
     * 'abcxxxxxxxxxxx' is between ('abb', 'zzz')
     *
     * @return double representation of literal.
     */
    public double getDouble() {
        try {
            return Double.parseDouble(getValue().toString());
        } catch (Exception e) {
            return 0.0;
        }
    }

    public String getStringValue() {
        return String.valueOf(getValue());
    }

    @Override
    public DataType getDataType() throws UnboundException {
        return dataType;
    }

    @Override
    public String computeToSql() {
        return toString();
    }

    @Override
    public String getExpressionName() {
        if (!this.exprName.isPresent()) {
            this.exprName = Optional.of("literal");
        }
        return this.exprName.get();
    }

    @Override
    public boolean nullable() throws UnboundException {
        return this instanceof NullLiteral;
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitLiteral(this, context);
    }

    /**
     * Cast with checking strict mode is enabled or not.
     */
    public Expression checkedCastWithStrictChecking(DataType targetType) {
        return checkedCastWithStrictChecking(targetType, SessionVariable.enableStrictCast());
    }

    /** Cast a nested element using the enclosing cast's effective strictness. */
    public Expression checkedCastWithStrictChecking(DataType targetType, boolean strictCast) {
        try {
            return checkedCastTo(targetType, strictCast);
        } catch (CastException c) {
            if (strictCast) {
                throw c;
            } else {
                return new NullLiteral(dataType);
            }
        }
    }

    /**
     * literal expr compare.
     */
    @Override
    public Expression checkedCastTo(DataType targetType) throws AnalysisException {
        return checkedCastTo(targetType, SessionVariable.enableStrictCast());
    }

    /** Preserve effective strictness through literal container conversions. */
    public Expression checkedCastTo(DataType targetType, boolean strictCast) throws AnalysisException {
        if (this instanceof NullLiteral) {
            return new NullLiteral(targetType);
        }
        if (getDataType().isNumericType()) {
            checkNumericOverflow(targetType);
        }
        return uncheckedCastTo(targetType, strictCast);
    }

    protected void checkNumericOverflow(DataType targetType) {
        String desc = getStringValue();
        if (numericOverflow(desc, targetType)) {
            throw new CastException(String.format("%s can't cast to %s, overflow.", desc, targetType));
        }
    }

    protected boolean numericOverflow(String desc, DataType targetType) {
        if (this instanceof FloatLiteral || this instanceof DoubleLiteral) {
            if (DoubleLiteral.POS_INF_NAME.contains(desc.toLowerCase())
                    || DoubleLiteral.NEG_INF_NAME.contains(desc.toLowerCase())
                    || DoubleLiteral.NAN_NAME.contains(desc.toLowerCase())) {
                return false;
            }
        }
        BigDecimal val = new BigDecimal(desc);
        return numericOverflow(val, targetType);
    }

    protected boolean numericOverflow(BigDecimal value, DataType targetType) {
        BigDecimal maxVal = value;
        BigDecimal minVal = value;
        if (targetType.isTinyIntType()) {
            maxVal = new BigDecimal(Byte.MAX_VALUE);
            minVal = new BigDecimal(Byte.MIN_VALUE);
        } else if (targetType.isSmallIntType()) {
            maxVal = new BigDecimal(Short.MAX_VALUE);
            minVal = new BigDecimal(Short.MIN_VALUE);
        } else if (targetType.isIntegerType()) {
            maxVal = new BigDecimal(Integer.MAX_VALUE);
            minVal = new BigDecimal(Integer.MIN_VALUE);
        } else if (targetType.isBigIntType()) {
            maxVal = new BigDecimal(Long.MAX_VALUE);
            minVal = new BigDecimal(Long.MIN_VALUE);
        } else if (targetType.isLargeIntType()) {
            maxVal = new BigDecimal(LargeIntType.MAX_VALUE);
            minVal = new BigDecimal(LargeIntType.MIN_VALUE);
        }
        BigInteger integerValue = value.toBigInteger();
        return integerValue.compareTo(maxVal.toBigInteger()) > 0
                || integerValue.compareTo(minVal.toBigInteger()) < 0;
    }

    protected Expression getDecimalLiteral(BigDecimal bigDecimal, DataType targetType) {
        int pReal = bigDecimal.precision();
        int sReal = bigDecimal.scale();
        int pTarget = targetType.isDecimalV2Type()
                ? ((DecimalV2Type) targetType).getPrecision() : ((DecimalV3Type) targetType).getPrecision();
        int sTarget = targetType.isDecimalV2Type()
                ? ((DecimalV2Type) targetType).getScale() : ((DecimalV3Type) targetType).getScale();
        if (bigDecimal.compareTo(BigDecimal.ZERO) != 0 && pTarget - sTarget < pReal - sReal) {
            throw new CastException(String.format("%s can't cast to %s in strict mode.", getValue(), targetType));
        }
        BigDecimal result = bigDecimal.setScale(sTarget, RoundingMode.HALF_UP)
                .round(new MathContext(pTarget, RoundingMode.HALF_UP));
        if (targetType.isDecimalV2Type()) {
            return new DecimalLiteral((DecimalV2Type) targetType, result);
        } else {
            return new DecimalV3Literal((DecimalV3Type) targetType, result);
        }
    }

    protected Expression uncheckedCastTo(DataType targetType, boolean strictCast) throws AnalysisException {
        return uncheckedCastTo(targetType);
    }

    @Override
    protected Expression uncheckedCastTo(DataType targetType) throws AnalysisException {
        if (this.dataType.equals(targetType)) {
            return this;
        }
        if (this instanceof NullLiteral) {
            return new NullLiteral(targetType);
        }
        if (targetType.isStringLikeType() && !this.dataType.isComplexType()) {
            return uncheckedCastToString((CharacterType) targetType);
        }
        throw new AnalysisException(String.format("Cast from %s to %s not supported", this, targetType));
    }

    protected Expression uncheckedCastToString(CharacterType targetType) {
        String value = castValueToString();
        if (targetType.isStringType()) {
            return new StringLiteral(value);
        } else if (targetType.isCharType()) {
            if (targetType.getLen() < 0 || targetType.getLen() >= value.length()) {
                return new CharLiteral(value, targetType.getLen());
            }
        } else {
            return new VarcharLiteral(value, targetType.getLen());
        }
        throw new AnalysisException(String.format("Cast from %s to %s not supported", value, targetType));
    }

    /** fromLegacyLiteral */
    public static Literal fromLegacyLiteral(LiteralExpr literalExpr, Type type) {
        DataType dataType = DataType.fromCatalogType(type);
        if (literalExpr instanceof org.apache.doris.analysis.MaxLiteral) {
            return new MaxLiteral(dataType);
        } else if (literalExpr instanceof org.apache.doris.analysis.NullLiteral) {
            return new NullLiteral(dataType);
        }
        switch (type.getPrimitiveType()) {
            case TINYINT: {
                IntLiteral intLiteral = (IntLiteral) literalExpr;
                return new TinyIntLiteral((byte) intLiteral.getValue());
            }
            case SMALLINT: {
                IntLiteral intLiteral = (IntLiteral) literalExpr;
                return new SmallIntLiteral((short) intLiteral.getValue());
            }
            case INT: {
                IntLiteral intLiteral = (IntLiteral) literalExpr;
                return new IntegerLiteral((int) intLiteral.getValue());
            }
            case BIGINT: {
                IntLiteral intLiteral = (IntLiteral) literalExpr;
                return new BigIntLiteral(intLiteral.getValue());
            }
            case LARGEINT: {
                org.apache.doris.analysis.LargeIntLiteral intLiteral
                        = (org.apache.doris.analysis.LargeIntLiteral) literalExpr;
                return new LargeIntLiteral(intLiteral.getRealValue());
            }
            case DATEV2: {
                org.apache.doris.analysis.DateLiteral dateLiteral = (org.apache.doris.analysis.DateLiteral) literalExpr;
                return new DateV2Literal(dateLiteral.getYear(), dateLiteral.getMonth(), dateLiteral.getDay());
            }
            case DATE: {
                org.apache.doris.analysis.DateLiteral dateLiteral = (org.apache.doris.analysis.DateLiteral) literalExpr;
                return new DateLiteral(dateLiteral.getYear(), dateLiteral.getMonth(), dateLiteral.getDay());
            }
            case DATETIME: {
                org.apache.doris.analysis.DateLiteral dateLiteral = (org.apache.doris.analysis.DateLiteral) literalExpr;
                return new DateTimeLiteral(
                        DateTimeType.INSTANCE, dateLiteral.getYear(), dateLiteral.getMonth(), dateLiteral.getDay(),
                        dateLiteral.getHour(), dateLiteral.getMinute(), dateLiteral.getSecond(),
                        dateLiteral.getMicrosecond()
                );
            }
            case DATETIMEV2: {
                org.apache.doris.analysis.DateLiteral dateLiteral = (org.apache.doris.analysis.DateLiteral) literalExpr;
                DateTimeV2Type dateTimeV2Type = (DateTimeV2Type) DateType.fromCatalogType(type);
                long fractionalSecond = dateLiteral.getMicrosecond();
                return new DateTimeV2Literal(
                        dateTimeV2Type,
                        dateLiteral.getYear(), dateLiteral.getMonth(), dateLiteral.getDay(),
                        dateLiteral.getHour(), dateLiteral.getMinute(), dateLiteral.getSecond(),
                        fractionalSecond
                );
            }
            case TIMESTAMP_NS: {
                org.apache.doris.analysis.TimeStampNsLiteral timestampNsLiteral
                        = (org.apache.doris.analysis.TimeStampNsLiteral) literalExpr;
                return new TimeStampNsLiteral(
                        timestampNsLiteral.getYear(), timestampNsLiteral.getMonth(), timestampNsLiteral.getDay(),
                        timestampNsLiteral.getHour(), timestampNsLiteral.getMinute(), timestampNsLiteral.getSecond(),
                        timestampNsLiteral.getNanosecond()
                );
            }
            case TIMESTAMPTZ: {
                org.apache.doris.analysis.DateLiteral dateLiteral = (org.apache.doris.analysis.DateLiteral) literalExpr;
                return new TimestampTzLiteral(
                        (TimeStampTzType) DateType.fromCatalogType(type),
                        dateLiteral.getYear(), dateLiteral.getMonth(), dateLiteral.getDay(),
                        dateLiteral.getHour(), dateLiteral.getMinute(), dateLiteral.getSecond(),
                        dateLiteral.getMicrosecond()
                );
            }
            case BOOLEAN: {
                return ((BoolLiteral) literalExpr).getValue() ? BooleanLiteral.TRUE : BooleanLiteral.FALSE;
            }
            case CHAR: {
                return new CharLiteral(literalExpr.getStringValue(), ((CharType) dataType).getLen());
            }
            case VARCHAR: {
                return new VarcharLiteral(literalExpr.getStringValue(), ((VarcharType) dataType).getLen());
            }
            case STRING: {
                return new StringLiteral(literalExpr.getStringValue());
            }
            case VARBINARY: {
                // Partition pruning must retain raw bytes instead of passing through a text encoding.
                return new VarBinaryLiteral((VarBinaryType) dataType,
                        ((org.apache.doris.analysis.VarBinaryLiteral) literalExpr).getValue());
            }
            case FLOAT: {
                org.apache.doris.analysis.FloatLiteral floatLiteral
                        = (org.apache.doris.analysis.FloatLiteral) literalExpr;
                return new FloatLiteral((float) floatLiteral.getValue());
            }
            case DOUBLE: {
                org.apache.doris.analysis.FloatLiteral floatLiteral
                        = (org.apache.doris.analysis.FloatLiteral) literalExpr;
                return new DoubleLiteral(floatLiteral.getValue());
            }
            case DECIMALV2: {
                org.apache.doris.analysis.DecimalLiteral decimalLiteral
                        = (org.apache.doris.analysis.DecimalLiteral) literalExpr;
                BigDecimal clonedValue = decimalLiteral.getValue().add(BigDecimal.ZERO);
                return new DecimalLiteral((DecimalV2Type) dataType, clonedValue);
            }
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256: {
                org.apache.doris.analysis.DecimalLiteral decimalLiteral
                        = (org.apache.doris.analysis.DecimalLiteral) literalExpr;
                BigDecimal clonedValue = decimalLiteral.getValue().add(BigDecimal.ZERO);
                return new DecimalV3Literal((DecimalV3Type) dataType, clonedValue);
            }
            case JSONB: return new JsonLiteral(literalExpr.getStringValue());
            case IPV4: return new IPv4Literal(literalExpr.getStringValue());
            case IPV6: return new IPv6Literal(literalExpr.getStringValue());
            case UUID: return new UuidLiteral(literalExpr.getStringValue());
            case TIMEV2: return new TimeV2Literal((TimeV2Type) dataType, literalExpr.getStringValue());
            default: {
                throw new AnalysisException("Unsupported convert the " + literalExpr.getType()
                        + " of legacy literal to nereids literal");
            }
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        Literal other = (Literal) o;
        return Objects.equals(getValue(), other.getValue());
    }

    @Override
    protected int computeHashCode() {
        return Objects.hashCode(getValue());
    }

    @Override
    public int fastChildrenHashCode() {
        return Objects.hashCode(getValue());
    }

    @Override
    public String toString() {
        return String.valueOf(getValue());
    }

    @Override
    public String getFingerprint() {
        return "?";
    }

    public abstract LiteralExpr toLegacyLiteral();

    public boolean isStringLikeLiteral() {
        return dataType.isStringLikeType();
    }

    /** whether is ZERO value **/
    public boolean isZero() {
        if (isNullLiteral()) {
            return false;
        }
        if (dataType.isTinyIntType()) {
            return getValue().equals((byte) 0);
        } else if (dataType.isSmallIntType()) {
            return getValue().equals((short) 0);
        } else if (dataType.isIntegerType()) {
            return getValue().equals(0);
        } else if (dataType.isBigIntType()) {
            return getValue().equals(0L);
        } else if (dataType.isLargeIntType()) {
            return getValue().equals(BigInteger.ZERO);
        } else if (dataType.isFloatType()) {
            return getValue().equals(0.0f);
        } else if (dataType.isDoubleType()) {
            return getValue().equals(0.0);
        } else if (dataType.isDecimalV2Type()) {
            return getValue().equals(BigDecimal.ZERO);
        } else if (dataType.isDecimalV3Type()) {
            return getValue().equals(BigDecimal.ZERO);
        }
        return false;
    }

    /**convertToTypedLiteral*/
    public static Literal convertToTypedLiteral(Object value, DataType dataType) {
        Number number = (Number) value;
        if (dataType.equals(TinyIntType.INSTANCE)) {
            return new TinyIntLiteral(number.byteValue());
        } else if (dataType.equals(SmallIntType.INSTANCE)) {
            return new SmallIntLiteral(number.shortValue());
        } else if (dataType.equals(IntegerType.INSTANCE)) {
            return new IntegerLiteral(number.intValue());
        } else if (dataType.equals(BigIntType.INSTANCE)) {
            return new BigIntLiteral(number.longValue());
        } else if (dataType.equals(DoubleType.INSTANCE)) {
            return new DoubleLiteral(number.doubleValue());
        }
        return null;
    }

    @Override
    public String toDigest() {
        return "?";
    }
}
