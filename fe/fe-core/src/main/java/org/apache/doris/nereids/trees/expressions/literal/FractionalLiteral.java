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

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.format.FractionalFormat;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * float/double/decimal
 */
public abstract class FractionalLiteral extends NumericLiteral {
    /**
     * Constructor for FractionalLiteral.
     *
     * @param dataType logical data type in Nereids
     */
    public FractionalLiteral(DataType dataType) {
        super(dataType);
    }

    @Override
    protected void checkNumericOverflow(DataType targetType) {
        if (!targetType.isIntegralType() || getValue() instanceof BigDecimal) {
            super.checkNumericOverflow(targetType);
            return;
        }
        double floating = ((Number) getValue()).doubleValue();
        if (!Double.isFinite(floating)) {
            throw integralCastException(targetType);
        }
        if (numericOverflow(new BigDecimal(floating), targetType)) {
            throw integralCastException(targetType);
        }
    }

    protected Expression castFloatingPointToDecimal(double floating, DataType targetType) {
        if (!Double.isFinite(floating)) {
            throw integralCastException(targetType);
        }
        BigDecimal stored = new BigDecimal(floating);
        int scale = targetType.isDecimalV2Type()
                ? ((DecimalV2Type) targetType).getScale() : ((DecimalV3Type) targetType).getScale();
        int precision = targetType.isDecimalV2Type()
                ? ((DecimalV2Type) targetType).getPrecision() : ((DecimalV3Type) targetType).getPrecision();
        if (stored.abs().compareTo(BigDecimal.ONE.scaleByPowerOfTen(precision - scale)) >= 0) {
            throw integralCastException(targetType);
        }
        // BE multiplies by the target scale in binary64, then rounds ties away from zero.
        double scaled = floating * BigDecimal.TEN.pow(scale).doubleValue();
        BigDecimal rounded = new BigDecimal(scaled).setScale(0, RoundingMode.HALF_UP).movePointLeft(scale);
        return getDecimalLiteral(rounded, targetType);
    }

    private CastException integralCastException(DataType targetType) {
        return new CastException(String.format("%s can't cast to %s in strict mode.", getValue(), targetType));
    }

    @Override
    protected Expression uncheckedCastTo(DataType targetType) throws AnalysisException {
        if (this.dataType.equals(targetType)) {
            return this;
        }
        if (targetType.isIntegralType()) {
            Object value = getValue();
            if (!(value instanceof BigDecimal)) {
                double floating = ((Number) value).doubleValue();
                if (!Double.isFinite(floating)) {
                    throw integralCastException(targetType);
                }
            }
            // Use the stored value rather than a nearby decimal that prints the same float.
            BigDecimal decimal = value instanceof BigDecimal
                    ? (BigDecimal) value : new BigDecimal(((Number) value).doubleValue());
            if (numericOverflow(decimal, targetType)) {
                throw integralCastException(targetType);
            }
            BigDecimal intValue = decimal.setScale(0, RoundingMode.DOWN);
            if (targetType.isTinyIntType()) {
                return new TinyIntLiteral((byte) intValue.intValue());
            } else if (targetType.isSmallIntType()) {
                return new SmallIntLiteral((short) intValue.intValue());
            } else if (targetType.isIntegerType()) {
                return new IntegerLiteral(intValue.intValue());
            } else if (targetType.isBigIntType()) {
                return new BigIntLiteral(intValue.longValue());
            } else if (targetType.isLargeIntType()) {
                return new LargeIntLiteral(intValue.toBigInteger());
            }
        } else if (targetType.isDateLikeType()) {
            Object value = getValue();
            boolean floatingToTimestampNs = targetType.isTimeStampNsType() && dataType.isFloatLikeType();
            boolean floatingToDatetimeV2 = targetType.isDateTimeV2Type() && dataType.isFloatLikeType();
            if ((floatingToTimestampNs || floatingToDatetimeV2) && !Double.isFinite(((Number) value).doubleValue())) {
                throw new CastException(String.format("%s can't cast to %s in strict mode.", value, targetType));
            }
            // TIMESTAMP_NS uses BE's shortest decimal representation, regardless of the FE JDK.
            BigDecimal decimal = floatingToDatetimeV2
                    ? new BigDecimal(((Number) value).doubleValue())
                    : new BigDecimal(floatingToTimestampNs ? castToString() : value.toString());
            long longValue = integralValueToLong(decimal.toBigInteger());
            if (!validCastToDate(longValue)) {
                throw new CastException(String.format("%s can't cast to %s in strict mode.", getValue(), targetType));
            }
            String s = getDateTimeString(longValue);
            if (floatingToDatetimeV2) {
                // BE truncates the binary fractional second to seven digits before datetime rounding.
                double fraction = ((Number) value).doubleValue() - longValue;
                decimal = BigDecimal.valueOf(longValue).add(BigDecimal.valueOf((int) (fraction * 10_000_000), 7));
            }
            if (decimal.stripTrailingZeros().scale() > 0) {
                s = String.format("%s.%s", s, decimal.toString().split("\\.")[1]);
            }
            return getDateLikeLiteral(s, targetType);
        } else if (targetType.isFloatType()) {
            return new FloatLiteral(((BigDecimal) getValue()).floatValue());
        } else if (targetType.isDoubleType()) {
            return new DoubleLiteral(((BigDecimal) getValue()).doubleValue());
        } else if (targetType.isDecimalV2Type() || targetType.isDecimalV3Type()) {
            return getDecimalLiteral((BigDecimal) getValue(), targetType);
        } else if (targetType.isBooleanType()) {
            Object value = getValue();
            if (value instanceof Float || value instanceof Double) {
                if (((Number) value).doubleValue() == 0) {
                    return BooleanLiteral.FALSE;
                } else {
                    return BooleanLiteral.TRUE;
                }
            }
            if (value instanceof BigDecimal) {
                if (((BigDecimal) value).compareTo(BigDecimal.ZERO) == 0) {
                    return BooleanLiteral.FALSE;
                } else {
                    return BooleanLiteral.TRUE;
                }
            }
        }
        return super.uncheckedCastTo(targetType);
    }

    protected String castToString() {
        Object object = getValue();
        if (object instanceof BigDecimal) {
            return getStringValue();
        }
        if (object instanceof Float) {
            return FractionalFormat.getFormatStringValue((Float) object);
        }
        return FractionalFormat.getFormatStringValue((Double) object);
    }
}
