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

import org.apache.doris.common.FractionalFormat;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.CastException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.types.DataType;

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
        boolean overflow = targetType.isBigIntType()
                ? !fitsBigInt(floating) : numericOverflow(new BigDecimal(floating), targetType);
        if (overflow) {
            throw integralCastException(targetType);
        }
    }

    private static boolean fitsBigInt(double floating) {
        // Java saturates out-of-range casts. The positive bound is exclusive.
        return floating >= -0x1p63 && floating < 0x1p63;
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
                if (targetType.isBigIntType() && fitsBigInt(floating)) {
                    return new BigIntLiteral((long) floating);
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
            if (floatingToTimestampNs && !Double.isFinite(((Number) value).doubleValue())) {
                throw new CastException(String.format("%s can't cast to %s in strict mode.", value, targetType));
            }
            // TIMESTAMP_NS uses BE's shortest decimal representation, regardless of the FE JDK.
            BigDecimal decimal = new BigDecimal(floatingToTimestampNs ? castValueToString() : value.toString());
            long longValue = integralValueToLong(decimal.toBigInteger());
            if (!validCastToDate(longValue)) {
                throw new CastException(String.format("%s can't cast to %s in strict mode.", getValue(), targetType));
            }
            String s = getDateTimeString(longValue);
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

    protected String castValueToString() {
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
