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
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

class ExternalViewTypesTest {

    private record Case(DataType from, DataType to, boolean widens) {
    }

    @Test
    void widensOnlyWhereEveryValueKeepsItsValue() {
        // WHY (review F-01): a view declares Iceberg's types while Doris derives its own for the same values; the
        // check accepts exactly the results that fit the declaration without changing a value, so a widening result
        // is cast and anything else still fails. MUTATION: accept cross-family or narrowing pairs (implicit-cast
        // rules) -> a false row turns true -> red; drop a widening rule -> a true row turns false -> red.
        List<Case> cases = List.of(
                // Equal types and NULL.
                new Case(IntegerType.INSTANCE, IntegerType.INSTANCE, true),
                new Case(NullType.INSTANCE, IntegerType.INSTANCE, true),
                new Case(NullType.INSTANCE, StringType.INSTANCE, true),
                // Character family: a literal or an internal VARCHAR/CHAR column for a declared STRING.
                new Case(VarcharType.createVarcharType(3), StringType.INSTANCE, true),
                new Case(VarcharType.createVarcharType(65533), StringType.INSTANCE, true),
                new Case(CharType.createCharType(8), StringType.INSTANCE, true),
                new Case(VarcharType.createVarcharType(8), VarcharType.createVarcharType(16), true),
                new Case(VarcharType.createVarcharType(16), VarcharType.createVarcharType(8), false),
                new Case(StringType.INSTANCE, VarcharType.createVarcharType(16), false),
                new Case(VarcharType.createVarcharType(3), IntegerType.INSTANCE, false),
                new Case(IntegerType.INSTANCE, StringType.INSTANCE, false),
                // Integers: wider integers and decimals with enough integer digits.
                new Case(TinyIntType.INSTANCE, IntegerType.INSTANCE, true),
                new Case(SmallIntType.INSTANCE, BigIntType.INSTANCE, true),
                new Case(BigIntType.INSTANCE, LargeIntType.INSTANCE, true),
                new Case(BigIntType.INSTANCE, IntegerType.INSTANCE, false),
                new Case(IntegerType.INSTANCE, TinyIntType.INSTANCE, false),
                new Case(IntegerType.INSTANCE, DecimalV3Type.createDecimalV3Type(12, 2), true),
                new Case(IntegerType.INSTANCE, DecimalV3Type.createDecimalV3Type(11, 2), false),
                new Case(TinyIntType.INSTANCE, DecimalV3Type.createDecimalV3Type(3, 0), true),
                new Case(IntegerType.INSTANCE, DoubleType.INSTANCE, false),
                // Decimals: neither scale nor integer digits may shrink. A Doris SUM of DECIMAL(10,2) is
                // DECIMAL(38,2), which does not fit a declared DECIMAL(20,2).
                new Case(DecimalV3Type.createDecimalV3Type(10, 2), DecimalV3Type.createDecimalV3Type(20, 2), true),
                new Case(DecimalV3Type.createDecimalV3Type(10, 2), DecimalV3Type.createDecimalV3Type(12, 4), true),
                new Case(DecimalV3Type.createDecimalV3Type(38, 2), DecimalV3Type.createDecimalV3Type(20, 2), false),
                new Case(DecimalV3Type.createDecimalV3Type(10, 4), DecimalV3Type.createDecimalV3Type(10, 2), false),
                new Case(DecimalV3Type.createDecimalV3Type(10, 2), DoubleType.INSTANCE, false),
                // Floating point.
                new Case(FloatType.INSTANCE, DoubleType.INSTANCE, true),
                new Case(DoubleType.INSTANCE, FloatType.INSTANCE, false),
                // Dates and timestamps: CAST(x AS DATETIME) is DATETIMEV2(0), an Iceberg timestamp DATETIMEV2(6).
                new Case(DateV2Type.INSTANCE, DateTimeV2Type.of(6), true),
                new Case(DateTimeV2Type.of(0), DateTimeV2Type.of(6), true),
                new Case(DateTimeV2Type.of(6), DateTimeV2Type.of(3), false),
                new Case(DateTimeV2Type.of(6), DateV2Type.INSTANCE, false),
                new Case(TimeStampTzType.of(0), TimeStampTzType.of(6), true),
                new Case(TimeStampTzType.of(6), TimeStampTzType.of(0), false),
                new Case(DateTimeV2Type.of(6), TimeStampTzType.of(6), false),
                new Case(BooleanType.INSTANCE, IntegerType.INSTANCE, false),
                // Complex types follow their elements.
                new Case(ArrayType.of(VarcharType.createVarcharType(3)), ArrayType.of(StringType.INSTANCE), true),
                new Case(ArrayType.of(BigIntType.INSTANCE), ArrayType.of(IntegerType.INSTANCE), false),
                new Case(MapType.of(VarcharType.createVarcharType(3), TinyIntType.INSTANCE),
                        MapType.of(StringType.INSTANCE, IntegerType.INSTANCE), true),
                new Case(MapType.of(StringType.INSTANCE, BigIntType.INSTANCE),
                        MapType.of(StringType.INSTANCE, IntegerType.INSTANCE), false),
                new Case(struct(field("id", TinyIntType.INSTANCE, false)),
                        struct(field("ID", IntegerType.INSTANCE, true)), true),
                new Case(struct(field("id", IntegerType.INSTANCE, true)),
                        struct(field("id", IntegerType.INSTANCE, false)), false),
                new Case(struct(field("id", IntegerType.INSTANCE, true)),
                        struct(field("key", IntegerType.INSTANCE, true)), false),
                new Case(struct(field("id", IntegerType.INSTANCE, true)),
                        struct(field("id", IntegerType.INSTANCE, true), field("name", StringType.INSTANCE, true)),
                        false));

        List<String> wrong = new ArrayList<>();
        for (Case c : cases) {
            if (ExternalViewTypes.widens(c.from(), c.to()) != c.widens()) {
                wrong.add(c.from().toSql() + " -> " + c.to().toSql() + " should " + (c.widens() ? "" : "not ")
                        + "widen");
            }
        }
        Assertions.assertTrue(wrong.isEmpty(), String.join("\n", wrong));
    }

    private static StructField field(String name, DataType type, boolean nullable) {
        return new StructField(name, type, nullable, "");
    }

    private static StructType struct(StructField... fields) {
        return new StructType(List.of(fields));
    }
}
