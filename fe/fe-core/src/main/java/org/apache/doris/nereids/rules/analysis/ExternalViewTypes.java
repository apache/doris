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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.coercion.CharacterType;

import java.util.List;

/**
 * Decides whether the type a view body returns for a column may stand for the type the view declares. A view read
 * through its connector's view metadata declares the types of the catalog that stores it, such as Iceberg's STRING,
 * INT or DATETIMEV2(6), while Doris derives its own types for the same values: a string literal is a VARCHAR of its
 * length, an integer literal a TINYINT, an internal string column a VARCHAR or CHAR, {@code CAST(x AS DATETIME)} a
 * DATETIMEV2(0). Such a result is accepted when it widens to the declared type, that is when every value it can hold
 * keeps its value in the declared type, and it is then cast to it. Narrowing and a change of type family are not
 * widening; a body that may not fit its declaration fails instead of being cast into it.
 */
public final class ExternalViewTypes {
    // The integer types from narrowest to widest, and the decimal digits each one needs.
    private static final List<Class<? extends DataType>> INTEGRAL_RANKS = List.of(TinyIntType.class,
            SmallIntType.class, IntegerType.class, BigIntType.class, LargeIntType.class);
    private static final int[] INTEGRAL_DIGITS = {3, 5, 10, 19, 39};

    private ExternalViewTypes() {
    }

    /**
     * Whether {@code from} widens to {@code to}: equal types; NULL to any type; a character type to STRING, or to a
     * VARCHAR at least as long; an integer type to a wider one, or to a DECIMAL with enough integer digits; a DECIMAL
     * to one whose scale and integer digits are both at least as large; FLOAT to DOUBLE; DATEV2 to DATETIMEV2; a
     * DATETIMEV2 or TIMESTAMPTZ to one of a larger scale; and the same rules for the elements of ARRAY and MAP and the
     * fields of a STRUCT with the same field names, where a field may become nullable but not lose its nullability.
     */
    public static boolean widens(DataType from, DataType to) {
        if (from.equals(to) || from.isNullType()) {
            return true;
        }
        if (from instanceof CharacterType) {
            return to instanceof StringType || (to instanceof VarcharType && !(from instanceof StringType)
                    && fitsVarchar(((CharacterType) from).getLen(), (VarcharType) to));
        }
        int fromRank = integralRank(from);
        if (fromRank >= 0) {
            int toRank = integralRank(to);
            if (toRank >= 0) {
                return fromRank <= toRank;
            }
            return to instanceof DecimalV3Type && ((DecimalV3Type) to).getRange() >= INTEGRAL_DIGITS[fromRank];
        }
        if (from instanceof DecimalV3Type && to instanceof DecimalV3Type) {
            DecimalV3Type source = (DecimalV3Type) from;
            DecimalV3Type target = (DecimalV3Type) to;
            return target.getScale() >= source.getScale() && target.getRange() >= source.getRange();
        }
        if (from instanceof FloatType) {
            return to instanceof DoubleType;
        }
        if (from instanceof DateV2Type) {
            return to instanceof DateTimeV2Type;
        }
        if (from instanceof DateTimeV2Type && to instanceof DateTimeV2Type) {
            return ((DateTimeV2Type) to).getScale() >= ((DateTimeV2Type) from).getScale();
        }
        if (from instanceof TimeStampTzType && to instanceof TimeStampTzType) {
            return ((TimeStampTzType) to).getScale() >= ((TimeStampTzType) from).getScale();
        }
        if (from instanceof ArrayType && to instanceof ArrayType) {
            return widens(((ArrayType) from).getItemType(), ((ArrayType) to).getItemType());
        }
        if (from instanceof MapType && to instanceof MapType) {
            return widens(((MapType) from).getKeyType(), ((MapType) to).getKeyType())
                    && widens(((MapType) from).getValueType(), ((MapType) to).getValueType());
        }
        if (from instanceof StructType && to instanceof StructType) {
            return structWidens((StructType) from, (StructType) to);
        }
        return false;
    }

    private static boolean fitsVarchar(int length, VarcharType to) {
        return to.isWildcardVarchar() || (length >= 0 && length <= to.getLen());
    }

    private static int integralRank(DataType type) {
        for (int rank = 0; rank < INTEGRAL_RANKS.size(); rank++) {
            if (INTEGRAL_RANKS.get(rank).isInstance(type)) {
                return rank;
            }
        }
        return -1;
    }

    private static boolean structWidens(StructType from, StructType to) {
        List<StructField> sources = from.getFields();
        List<StructField> targets = to.getFields();
        if (sources.size() != targets.size()) {
            return false;
        }
        for (int i = 0; i < sources.size(); i++) {
            StructField source = sources.get(i);
            StructField target = targets.get(i);
            if (!source.getName().equalsIgnoreCase(target.getName())
                    || (source.isNullable() && !target.isNullable())
                    || !widens(source.getDataType(), target.getDataType())) {
                return false;
            }
        }
        return true;
    }
}
