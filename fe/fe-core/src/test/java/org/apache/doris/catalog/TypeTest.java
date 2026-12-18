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

package org.apache.doris.catalog;

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class TypeTest {

    @Test
    public void testAggStateExactMatch() {
        List<Type> inputs = List.of(ScalarType.createDecimalV3Type(18, 2));
        List<Boolean> nullables = List.of(false);
        Type result = ScalarType.createDecimalV3Type(38, 2);
        AggStateType sum = new AggStateType("sum", true, inputs, nullables, result);
        AggStateType same = new AggStateType("sum", true, inputs, nullables, result);
        Assertions.assertEquals(sum, same);
        Assertions.assertEquals(sum.hashCode(), same.hashCode());
        Assertions.assertTrue(Type.matchExactType(sum, same, true));
        for (AggStateType different : List.of(
                new AggStateType("avg", true, inputs, nullables, result),
                new AggStateType("sum", false, inputs, nullables, result),
                new AggStateType("sum", true, inputs, nullables),
                new AggStateType("sum", true, inputs, nullables, ScalarType.createDecimalV3Type(76, 2)))) {
            Assertions.assertNotEquals(sum, different);
            Assertions.assertFalse(Type.matchExactType(sum, different, true));
        }
    }

    @Test
    public void testVarbinaryColumnSizeIsItsLengthInBytes() {
        // information_schema.columns takes the length in COLUMN_TYPE and CHARACTER_MAXIMUM_LENGTH of a VARBINARY
        // column from here, as it does for a VARCHAR column; without it they were unknown and NULL.
        Assertions.assertEquals(16, ScalarType.createVarbinaryType(16).getColumnSize());
        Assertions.assertEquals(ScalarType.MAX_VARBINARY_LENGTH,
                ScalarType.createVarbinaryType(ScalarType.MAX_VARBINARY_LENGTH).getColumnSize());
    }

    @Test
    public void testTimestampNsJavaUdfType() {
        Assertions.assertEquals(1,
                Type.PrimitiveTypeToJavaClassType.get(PrimitiveType.TIMESTAMP_NS).size());
        Assertions.assertTrue(Type.PrimitiveTypeToJavaClassType.get(PrimitiveType.TIMESTAMP_NS)
                .contains(java.time.LocalDateTime.class));
        Assertions.assertFalse(Type.PrimitiveTypeToJavaClassType.get(PrimitiveType.TIMESTAMP_NS)
                .contains(org.joda.time.LocalDateTime.class));
        Assertions.assertFalse(Type.PrimitiveTypeToJavaClassType.get(PrimitiveType.TIMESTAMP_NS)
                .contains(org.joda.time.DateTime.class));
    }

    @Test
    public void testTimestampNsVariantSubtype() {
        Assertions.assertTrue(Type.getVariantSubTypes().contains(Type.TIMESTAMP_NS));
    }

    @Test
    public void testTimestampTzIsNotVariantSubtype() {
        Assertions.assertFalse(Type.VARIANT.supportSubType(ScalarType.createTimeStampTzType(6)));
        Assertions.assertFalse(Type.VARIANT.supportSubType(
                new ArrayType(ScalarType.createTimeStampTzType(3), true)));
        Assertions.assertTrue(Type.VARIANT.supportSubType(ScalarType.createDatetimeV2Type(6)));
    }

    @Test
    public void testTimestampTzThriftKeepsScale() {
        // A type descriptor must retain its scale without a literal value to infer it from.
        for (int scale : new int[] {0, 3, 6}) {
            ScalarType type = ScalarType.createTimeStampTzType(scale);
            Assertions.assertEquals(type, Type.fromThrift(type.toThrift()));
        }
    }

    // ===================== ArrayType =====================
    @Test
    public void testArrayOfArrayExactMatch() {
        ArrayType a1 = new ArrayType(new ArrayType(Type.INT, true), true);
        ArrayType a2 = new ArrayType(new ArrayType(Type.INT, true), true);
        Assertions.assertTrue(Type.matchExactType(a1, a2, false));

        // inner type mismatch
        ArrayType a3 = new ArrayType(new ArrayType(Type.BIGINT, true), true);
        Assertions.assertFalse(Type.matchExactType(a1, a3, false));

        // containsNull is always true now, so a4 is equivalent to a1
        ArrayType a4 = new ArrayType(new ArrayType(Type.INT, true), false);
        Assertions.assertTrue(Type.matchExactType(a1, a4, false));

        // array nested decimal test
        ArrayType a5 = new ArrayType(new ArrayType(ScalarType.createDecimalV3Type(8, 2), true), true);
        ArrayType a6 = new ArrayType(new ArrayType(ScalarType.createDecimalV3Type(9, 2), true), true);
        ArrayType a7 = new ArrayType(new ArrayType(ScalarType.createDecimalV3Type(-1, -1), true), true);
        Assertions.assertFalse(Type.matchExactType(a5, a6, false));
        Assertions.assertFalse(Type.matchExactType(a5, a6, true));
        Assertions.assertFalse(Type.matchExactType(a6, a7, false));
    }

    // ===================== MapType =====================
    @Test
    public void testMapWithNestedValueExactMatch() {
        ScalarType d10s2 = ScalarType.createDecimalV3Type(10, 2); // DECIMAL64 range
        ArrayType arrayOfD = new ArrayType(d10s2, true);
        MapType m1 = new MapType(Type.INT, arrayOfD, true, true);
        MapType m2 = new MapType(Type.INT, new ArrayType(ScalarType.createDecimalV3Type(10, 2), true), true, true);
        Assertions.assertTrue(Type.matchExactType(m1, m2, false));

        // value decimal precision differs, same scale
        MapType m3 = new MapType(Type.INT, new ArrayType(ScalarType.createDecimalV3Type(12, 2), true), true, true);
        // ignorePrecision = false -> not match
        Assertions.assertFalse(Type.matchExactType(m1, m3, false));
        Assertions.assertFalse(Type.matchExactType(m1, m3, true));

        // key/value containsNull differs, but MapType.equals() ignores it -> matches
        MapType m4 = new MapType(Type.INT, arrayOfD, false, true);
        Assertions.assertTrue(Type.matchExactType(m1, m4, false));
    }

    // ===================== StructType =====================
    @Test
    public void testStructWithNestedFieldsExactMatch() {
        // struct<f1:int, f2:array<int>>
        StructType s1 = new StructType(
                new StructField("f1", Type.INT, null, true),
                new StructField("f2", new ArrayType(Type.INT, true), null, true)
        );
        StructType s2 = new StructType(
                new StructField("x", Type.INT, null, true),
                new StructField("y", new ArrayType(Type.INT, true), null, true)
        );
        // field names take part in the match: a rename-only struct cast is not a no-op because
        // name based field access resolves against the cast result's field names at runtime
        Assertions.assertFalse(Type.matchExactType(s1, s2, false));

        // identical names and positional types match
        StructType s1SameNames = new StructType(
                new StructField("f1", Type.INT, null, true),
                new StructField("f2", new ArrayType(Type.INT, true), null, true)
        );
        Assertions.assertTrue(Type.matchExactType(s1, s1SameNames, false));

        // a renamed field nested inside an array is not a no-op either
        Assertions.assertFalse(Type.matchExactType(
                new ArrayType(s1, true), new ArrayType(s2, true), false));
        Assertions.assertTrue(Type.matchExactType(
                new ArrayType(s1, true), new ArrayType(s1SameNames, true), false));

        // inner element type differs
        StructType s3 = new StructType(
                new StructField("f1", Type.INT, null, true),
                new StructField("f2", new ArrayType(Type.BIGINT, true), null, true)
        );
        Assertions.assertFalse(Type.matchExactType(s1, s3, false));

        // field nullability differs -> matchesType fails upfront
        StructType s4 = new StructType(
                new StructField("f1", Type.INT, null, false),
                new StructField("f2", new ArrayType(Type.INT, true), null, true)
        );
        Assertions.assertFalse(Type.matchExactType(s1, s4, false));
    }

    // ===================== VariantType =====================
    @Test
    public void testVariantPredefinedFieldsExactMatch() {
        ArrayList<VariantField> fields1 = new ArrayList<>();
        fields1.add(new VariantField("a", Type.INT, ""));
        fields1.add(new VariantField("b", new ArrayType(ScalarType.createDecimalV3Type(10, 2), true), ""));
        VariantType v1 = new VariantType(fields1);

        ArrayList<VariantField> fields2 = new ArrayList<>();
        // different names but same types and order should still match
        fields2.add(new VariantField("x", Type.INT, ""));
        fields2.add(new VariantField("y", new ArrayType(ScalarType.createDecimalV3Type(10, 2), true), ""));
        VariantType v2 = new VariantType(fields2);
        Assertions.assertTrue(Type.matchExactType(v1, v2, false));

        // change type of second field
        ArrayList<VariantField> fields3 = new ArrayList<>();
        fields3.add(new VariantField("a", Type.INT, ""));
        fields3.add(new VariantField("b", new ArrayType(ScalarType.createDecimalV3Type(12, 2), true), ""));
        VariantType v3 = new VariantType(fields3);
        Assertions.assertFalse(Type.matchExactType(v1, v3, false));

        // same types but different order -> index-wise comparison fails
        ArrayList<VariantField> fields4 = new ArrayList<>();
        fields4.add(new VariantField("b", new ArrayType(ScalarType.createDecimalV3Type(10, 2), true), ""));
        fields4.add(new VariantField("a", Type.INT, ""));
        VariantType v4 = new VariantType(fields4);
        Assertions.assertFalse(Type.matchExactType(v1, v4, false));

        VariantType differentMaxSubcolumns = new VariantType(fields1, 2048, false, 10000, 1,
                false, 0L, 64, false, TVariantSerializeType.V1);
        Assertions.assertFalse(Type.matchExactType(v1, differentMaxSubcolumns, false));

        VariantType docMode = new VariantType(fields1, 0, false, 10000, 1,
                true, 0L, 64, false, TVariantSerializeType.V1);
        Assertions.assertFalse(Type.matchExactType(v1, docMode, false));

    }

    @Test
    public void testVariantToSqlSerializesNestedGroupProperty() {
        VariantType variantType = new VariantType(new ArrayList<>(), 0, false, 10000, 0,
                false, 0L, 64, true, TVariantSerializeType.V1);

        // Only the nested group property: the others are cleared for nested group and some, such as a statistics
        // size of 0, would not parse.
        Assertions.assertEquals("variant<PROPERTIES (\"variant_enable_nested_group\" = \"true\")>",
                variantType.toSql());
    }

    @Test
    public void testVariantFieldCommentToSqlRoundTrip() {
        String comment = "O'Reilly \"quoted\" a\\b";
        ArrayList<VariantField> fields = new ArrayList<>();
        fields.add(new VariantField("price", Type.INT, comment));
        String sql = new VariantType(fields, 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V1).toSql();

        org.apache.doris.nereids.types.VariantType parsed = (org.apache.doris.nereids.types.VariantType)
                new NereidsParser().parseDataType(sql);
        Assertions.assertEquals(comment, parsed.getPredefinedFields().get(0).getComment());
        org.apache.doris.nereids.types.VariantType reparsed = (org.apache.doris.nereids.types.VariantType)
                new NereidsParser().parseDataType("variant<" + parsed.getPredefinedFields().get(0).toSql() + ">");
        Assertions.assertEquals(comment, reparsed.getPredefinedFields().get(0).getComment());
    }

    @Test
    public void testVariantTakesBuiltInDefaults() {
        // Without debug points, and without a session, the properties a DDL leaves out take the built-in values
        // of the debug_variant_* session variables.
        org.apache.doris.nereids.types.VariantType parsed = (org.apache.doris.nereids.types.VariantType)
                new NereidsParser().parseDataType("variant");
        SessionVariable builtIn = new SessionVariable();
        Assertions.assertEquals(builtIn.defaultVariantMaxSubcolumnsCount, parsed.getVariantMaxSubcolumnsCount());
        Assertions.assertEquals(builtIn.defaultVariantMaxSparseColumnStatisticsSize,
                parsed.getVariantMaxSparseColumnStatisticsSize());
        Assertions.assertEquals(builtIn.defaultVariantEnableDocMode, parsed.getEnableVariantDocMode());
        Assertions.assertEquals(builtIn.defaultVariantEnableNestedGroup, parsed.getEnableNestedGroup());
    }

    @Test
    public void testVariantToThriftUsesV2() {
        Assertions.assertTrue(new VariantType().toThrift().types.get(0).scalar_type.variant_is_v2);
    }

    @Test
    public void testVariantSerializeTypeIsNotPrintedAndComparedForCountZero() {
        VariantType v1Zero = new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V1);
        VariantType v2Zero = new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V2);
        VariantType v1Counted = new VariantType(new ArrayList<>(), 2048, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V1);
        VariantType v2Counted = new VariantType(new ArrayList<>(), 2048, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V2);
        // it is internal: neither the catalog nor the nereids type prints it
        Assertions.assertEquals(v1Zero.toSql(), v2Zero.toSql());
        Assertions.assertFalse(v2Zero.toSql().contains("serialize_type"), v2Zero.toSql());
        Assertions.assertEquals(v2Zero.toSql(), new org.apache.doris.nereids.types.VariantType(new ArrayList<>(), 0,
                false, 10000, 1, false, 0L, 64, false, TVariantSerializeType.V2).toSql());
        // the serialize type is compared only when the count is 0
        Assertions.assertNotEquals(v1Zero, v2Zero);
        Assertions.assertEquals(v1Counted, v2Counted);

        // with doc mode a count of 0 also means every path under V1 and none under V2, so the types differ although
        // they print the same; the shard count comes from the field the mode reads
        VariantType v1Doc = new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 0L, 8, false,
                TVariantSerializeType.V1);
        VariantType v2Doc = new VariantType(new ArrayList<>(), 0, false, 0, 8, true, 0L, 8, false,
                TVariantSerializeType.V2);
        Assertions.assertTrue(v2Doc.toSql().contains("\"variant_max_subcolumns_count\" = \"0\""), v2Doc.toSql());
        Assertions.assertTrue(v1Doc.toSql().contains("\"variant_doc_hash_shard_count\" = \"8\""), v1Doc.toSql());
        Assertions.assertEquals(v1Doc.toSql(), v2Doc.toSql());
        Assertions.assertNotEquals(v1Doc, v2Doc);
        Assertions.assertEquals(v2Doc.toSql(), new org.apache.doris.nereids.types.VariantType(new ArrayList<>(), 0,
                false, 0, 8, true, 0L, 8, false, TVariantSerializeType.V2).toSql());
    }

    @Test
    public void testVariantGsonWithoutSerializeTypeReadsAsV1() {
        VariantType v2 = new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V2);
        JsonObject json = JsonParser.parseString(GsonUtils.GSON.toJson(new Column("v", v2, true)))
                .getAsJsonObject();
        // deserialize from text: the Type adapter strips the "clazz" discriminator from the tree it is handed
        Assertions.assertEquals(TVariantSerializeType.V2,
                GsonUtils.GSON.fromJson(json.toString(), Column.class).getVariantSerializeType());

        // an image written before the field existed carries no key
        json.getAsJsonObject("type").remove("variantSerializeType");
        Assertions.assertEquals(TVariantSerializeType.V1,
                GsonUtils.GSON.fromJson(json.toString(), Column.class).getVariantSerializeType());
    }

    // ===================== Mixed Nesting & Precision =====================
    @Test
    public void testArrayMapStructCombinationWithPrecision() {
        // array<map<int, struct<c1:int, c2:array<decimal(10,2)>>>>
        ScalarType dec10s2 = ScalarType.createDecimalV3Type(10, 2); // DECIMAL64 range
        ArrayType innerArray = new ArrayType(dec10s2, true);
        StructType innerStruct = new StructType(
                new StructField("c1", Type.INT, null, true),
                new StructField("c2", innerArray, null, true)
        );
        MapType innerMap1 = new MapType(Type.INT, innerStruct, true, true);
        ArrayType complex1 = new ArrayType(innerMap1, true);

        // Same shape but decimal precision 12 (same DECIMAL64 group), same scale
        ScalarType dec12s2 = ScalarType.createDecimalV3Type(12, 2);
        ArrayType innerArray2 = new ArrayType(dec12s2, true);
        StructType innerStruct2 = new StructType(
                new StructField("c1", Type.INT, null, true),
                new StructField("c2", innerArray2, null, true)
        );
        MapType innerMap2 = new MapType(Type.INT, innerStruct2, true, true);
        ArrayType complex2 = new ArrayType(innerMap2, true);

        Assertions.assertFalse(Type.matchExactType(complex1, complex2, false));
    }

    // ===================== Decimal/DATETIMEV2 Precision & Scale =====================
    @Test
    public void testDecimalPrecisionGroupsIgnorePrecision() {
        // DECIMAL32 group (<=9)
        ScalarType d8s2 = ScalarType.createDecimalV3Type(8, 2);
        ScalarType d9s2 = ScalarType.createDecimalV3Type(9, 2);
        Assertions.assertFalse(Type.matchExactType(d8s2, d9s2, false));

        // Cross group: DECIMAL32 vs DECIMAL64 -> should be false even when ignorePrecision
        ScalarType d10s2 = ScalarType.createDecimalV3Type(10, 2);
        Assertions.assertFalse(Type.matchExactType(d9s2, d10s2, true));

        // DECIMAL64 group (10..18)
        ScalarType d10s3 = ScalarType.createDecimalV3Type(10, 3);
        ScalarType d18s3 = ScalarType.createDecimalV3Type(18, 3);
        Assertions.assertFalse(Type.matchExactType(d10s3, d18s3, false));

        // DECIMAL128 group (19..38)
        ScalarType d20s1 = ScalarType.createDecimalV3Type(20, 1);
        ScalarType d38s1 = ScalarType.createDecimalV3Type(38, 1);
        Assertions.assertFalse(Type.matchExactType(d20s1, d38s1, false));
    }

    // ===================== exceedsMaxNestingDepth =====================

    /**
     * Builds a MAP<MAP<...<MAP<STRING, STRING>>...>, STRING> with the given number of outer MAP wrappers.
     * This tests the keyType recursion path of exceedsMaxNestingDepth().
     */
    private static Type buildMapKeyNestedType(int depth) {
        // innermost: MAP<STRING, STRING> counts as depth 1 (from the caller's perspective we start at d=0)
        Type current = new MapType(Type.STRING, Type.STRING, true, true);
        for (int i = 1; i < depth; i++) {
            current = new MapType(current, Type.STRING, true, true);
        }
        return current;
    }

    @Test
    public void testMapKeyPathNestingWithinLimit() {
        // MAP < MAP < ... STRING ...>, STRING > with total nesting == MAX_NESTING_DEPTH should be allowed
        Type t = buildMapKeyNestedType(Type.MAX_NESTING_DEPTH);
        Assertions.assertFalse(t.exceedsMaxNestingDepth());
    }

    @Test
    public void testMapKeyPathDeepNestingDetected() {
        // Nesting depth of MAX_NESTING_DEPTH + 1 via keyType path must be rejected
        Type t = buildMapKeyNestedType(Type.MAX_NESTING_DEPTH + 1);
        Assertions.assertTrue(t.exceedsMaxNestingDepth());
    }

    @Test
    public void testMapValuePathDeepNestingDetected() {
        // Existing valueType path should still be detected (regression guard).
        // Need MAX_NESTING_DEPTH + 1 wraps so the innermost reaches d = MAX_NESTING_DEPTH + 1.
        Type current = Type.STRING;
        for (int i = 0; i <= Type.MAX_NESTING_DEPTH; i++) {
            current = new MapType(Type.STRING, current, true, true);
        }
        Assertions.assertTrue(current.exceedsMaxNestingDepth());
    }

    @Test
    public void testDatetimeV2ScaleMatching() {
        ScalarType dtv2s3 = ScalarType.createDatetimeV2Type(3);
        ScalarType dtv2s6 = ScalarType.createDatetimeV2Type(6);
        // Different scales -> no match regardless of ignorePrecision
        Assertions.assertFalse(Type.matchExactType(dtv2s3, dtv2s6, false));
        Assertions.assertFalse(Type.matchExactType(dtv2s3, dtv2s6, true));
        // Same scale -> match
        Assertions.assertTrue(Type.matchExactType(dtv2s6, ScalarType.createDatetimeV2Type(6), false));

        ScalarType timestampNs = ScalarType.createTimeStampNsType();
        Assertions.assertNotEquals(timestampNs, dtv2s6);
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_PRECISION, timestampNs.getScalarPrecision());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_SCALE, timestampNs.getScalarScale());
        for (int invalidScale = 7; invalidScale <= 9; invalidScale++) {
            ScalarType invalidDatetimeV2 = ScalarType.createDatetimeV2Type(invalidScale);
            Assertions.assertTrue(invalidDatetimeV2.isDatetimeV2());
            Assertions.assertFalse(invalidDatetimeV2.isTimeStampNs());
            Assertions.assertNotEquals(timestampNs, invalidDatetimeV2);
        }
        ScalarType wildcardDatetimeV2 = ScalarType.createDatetimeV2Type(-1);
        Assertions.assertFalse(timestampNs.matchesType(wildcardDatetimeV2));
        Assertions.assertFalse(timestampNs.matchesType(dtv2s6));
        Assertions.assertFalse(dtv2s6.matchesType(timestampNs));
        Assertions.assertFalse(Type.matchExactType(timestampNs, wildcardDatetimeV2, false));
    }

    // ===================== STRUCT nested comment in DDL =====================

    /** SHOW CREATE TABLE has to print the comment of every nested field. */
    @Test
    public void testStructDdlKeepsNestedFieldComment() {
        StructType structType = new StructType(
                new StructField("a", Type.INT, null, true),
                new StructField("b", Type.STRING, "field doc", true));
        Column column = new Column("s", structType, false, null, true, null, "top-level");

        Assertions.assertEquals(
                "`s` struct<a:int,b:text comment \"field doc\"> NULL COMMENT \"top-level\"",
                column.toSql(false, true));
    }

    /** A nested comment has to stay a readable literal, quotes and back slashes included. */
    @Test
    public void testStructDdlEscapesNestedFieldComment() {
        StructType structType = new StructType(
                new StructField("b", Type.STRING, "owner''s \\path and \"quotes\"", true));
        Column column = new Column("s", structType, false, null, true, null, null);

        Assertions.assertEquals(
                "`s` struct<b:text comment \"owner''s \\\\path and \"\"quotes\"\"\"> NULL",
                column.toSql(false, true));
    }

    /** Nested comments belong to DDL, but DESCRIBE only prints them when asked for. */
    @Test
    public void testStructDescribeHidesNestedCommentUnlessRequested() {
        StructType structType = new StructType(
                new StructField("b", Type.STRING, "field doc", true));
        Assertions.assertEquals("struct<b:text>",
                structType.hideVersionForVersionColumn(true, false));
        Assertions.assertEquals("struct<b:text comment \"field doc\">",
                structType.hideVersionForVersionColumn(true, true));
    }
}
