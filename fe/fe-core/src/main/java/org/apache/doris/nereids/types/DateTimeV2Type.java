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

package org.apache.doris.nereids.types;

import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.format.DateTimeChecker;
import org.apache.doris.nereids.types.coercion.AdjustableScaleTimeType;
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.nereids.types.coercion.DateLikeType;
import org.apache.doris.nereids.types.coercion.IntegralType;
import org.apache.doris.nereids.types.coercion.ScaleTimeType;

import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;

/**
 * Datetime type in Nereids.
 */
public class DateTimeV2Type extends DateLikeType implements AdjustableScaleTimeType {
    public static final int MAX_SCALE = 6;
    public static final DateTimeV2Type SYSTEM_DEFAULT = new DateTimeV2Type(0);
    public static final DateTimeV2Type MAX = new DateTimeV2Type(MAX_SCALE);
    public static final DateTimeV2Type WILDCARD = new DateTimeV2Type(-1);

    private static final int WIDTH = 8;

    private final int scale;

    private DateTimeV2Type(int scale) {
        this.scale = scale;
    }

    /**
     * create DateTimeV2Type from scale
     */
    public static DateTimeV2Type of(int scale) {
        if (scale == SYSTEM_DEFAULT.scale) {
            return SYSTEM_DEFAULT;
        } else if (scale > MAX_SCALE || scale < 0) {
            throw new AnalysisException("Scale of Datetime/Time must between 0 and 6. Scale was set to: " + scale);
        } else {
            return new DateTimeV2Type(scale);
        }
    }

    public static DateTimeV2Type getWiderDatetimeV2Type(DateTimeV2Type t1, DateTimeV2Type t2) {
        if (t1.scale > t2.scale) {
            return t1;
        }
        return t2;
    }

    /**
     * return proper type of datetimev2 for other type
     */
    public static DateTimeV2Type forType(DataType dataType) {
        if (dataType instanceof DateTimeV2Type) {
            return (DateTimeV2Type) dataType;
        }
        if (dataType instanceof TimeStampTzType) {
            return DateTimeV2Type.of(((TimeStampTzType) dataType).getScale());
        }
        if (dataType instanceof IntegralType || dataType instanceof BooleanType || dataType instanceof NullType
                || dataType instanceof DateTimeType || dataType instanceof DateType || dataType instanceof DateV2Type) {
            return SYSTEM_DEFAULT;
        }
        if (dataType instanceof DecimalV3Type) {
            return DateTimeV2Type.of(Math.min(((DecimalV3Type) dataType).getScale(), 6));
        }
        if (dataType instanceof DecimalV2Type) {
            return DateTimeV2Type.of(Math.min(((DecimalV2Type) dataType).getScale(), 6));
        }
        if (dataType instanceof TimeV2Type) {
            return DateTimeV2Type.of(((TimeV2Type) dataType).getScale());
        }
        return MAX;
    }

    public ScaleTimeType scaleTypeForType(DataType dataType) {
        return forType(dataType);
    }

    @Override
    public ScaleTimeType forTypeFromString(StringLikeLiteral str) {
        return forTypeFromString(str.getStringValue());
    }

    /**
     * return proper type of datetimev2 for String
     * maybe we need to check for validity?
     */
    public static DateTimeV2Type forTypeFromString(String s) {
        int scale = MAX_SCALE;
        if (DateTimeChecker.isValidDateTime(s)) {
            try {
                scale = DateTimeLiteral.determineScale(s);
            } catch (Exception e) {
                // let be to process it
            }
        }
        if (scale > MAX_SCALE) {
            scale = MAX_SCALE;
        }
        return DateTimeV2Type.of(scale);
    }

    @Override
    public String toSql() {
        return super.toSql() + "(" + scale + ")";
    }

    @Override
    public boolean isInjectiveCastTo(DataType target) {
        if (target instanceof DateTimeV2Type) {
            DateTimeV2Type t2 = (DateTimeV2Type) target;
            return this.scale <= t2.scale;
        }
        if (target instanceof DateTimeType) {
            return this.scale == 0;
        }
        // Numeric datetime casts omit the fractional part. They are injective only when the source
        // scale is zero; the resulting 14-digit integer fits in BIGINT and exactly in DOUBLE.
        if (scale == 0 && (target instanceof BigIntType || target instanceof LargeIntType
                || target instanceof DoubleType)) {
            return true;
        }
        return target instanceof CharacterType;
    }

    @Override
    public Type toCatalogDataType() {
        return ScalarType.createDatetimeV2Type(scale);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        DateTimeV2Type that = (DateTimeV2Type) o;
        return Objects.equals(scale, that.scale);
    }

    @Override
    public boolean acceptsType(DataType other) {
        return other.equals(this);
    }

    @Override
    public int width() {
        return WIDTH;
    }

    @Override
    public int getScale() {
        return scale;
    }

    @Override
    public double rangeLength(double high, double low) {
        if (high == low) {
            return 0;
        }
        if (Double.isInfinite(high) || Double.isInfinite(low)) {
            return Double.POSITIVE_INFINITY;
        }
        try {
            LocalDateTime to = toLocalDateTime(high);
            LocalDateTime from = toLocalDateTime(low);
            // The packed yyyyMMddHHmmss value stores fractional seconds after the decimal point.
            return ChronoUnit.SECONDS.between(from, to) + (high % 1 - low % 1);
        } catch (DateTimeException e) {
            return Double.POSITIVE_INFINITY;
        }
    }

    @Override
    public Optional<Expression> zeroValue() {
        return Optional.of(new DateTimeV2Literal(this, 0, 1, 1, 0, 0, 0, 0));
    }

    @Override
    public DateTimeV2Type withScale(int scale) {
        return of(scale);
    }
}
