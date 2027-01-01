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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.Column;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.BitmapEmpty;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MurmurHash3128;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IPv4Literal;
import org.apache.doris.nereids.trees.expressions.literal.IPv6Literal;
import org.apache.doris.nereids.trees.expressions.literal.JsonLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.GeographyType;
import org.apache.doris.nereids.types.GeometryType;
import org.apache.doris.nereids.types.IPv4Type;
import org.apache.doris.nereids.types.IPv6Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

class IvmUtilTest {

    @Test
    void testCommonHiddenSlots() {
        Assertions.assertTrue(IvmUtil.isCommonHiddenSlot(Column.DELETE_SIGN));
        Assertions.assertTrue(IvmUtil.isCommonHiddenSlot(Column.VERSION_COL));
        Assertions.assertTrue(IvmUtil.isCommonHiddenSlot(Column.SEQUENCE_COL));
        Assertions.assertTrue(IvmUtil.isCommonHiddenSlot(Column.COMMIT_TSO_COL));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(Column.IVM_ROW_ID_COL));
        Assertions.assertTrue(IvmUtil.isCommonHiddenSlot(Column.ROW_STORE_COL));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(Column.IVM_AGG_COUNT_COL));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot("not_hidden"));
        TinyIntLiteral deleteSign = (TinyIntLiteral) IvmUtil.getCommonHiddenSlotDefault(
                Column.DELETE_SIGN, TinyIntType.INSTANCE);
        BigIntLiteral version = (BigIntLiteral) IvmUtil.getCommonHiddenSlotDefault(
                Column.VERSION_COL, BigIntType.INSTANCE);
        BigIntLiteral sequence = (BigIntLiteral) IvmUtil.getCommonHiddenSlotDefault(
                Column.SEQUENCE_COL, BigIntType.INSTANCE);
        LargeIntLiteral largeIntSequence = (LargeIntLiteral) IvmUtil.getCommonHiddenSlotDefault(
                Column.SEQUENCE_COL, LargeIntType.INSTANCE);
        BigIntLiteral commitTso = (BigIntLiteral) IvmUtil.getCommonHiddenSlotDefault(
                Column.COMMIT_TSO_COL, BigIntType.INSTANCE);
        VarcharLiteral rowStore = (VarcharLiteral) IvmUtil.getCommonHiddenSlotDefault(
                Column.ROW_STORE_COL, VarcharType.SYSTEM_DEFAULT);
        Expression skipBitmap = IvmUtil.getCommonHiddenSlotDefault(Column.SKIP_BITMAP_COL, BitmapType.INSTANCE);
        // A base table's sequence column may be a date type. Its hidden slot must get a non-null
        // zero value like every other hidden slot type, not fail the refresh rewrite.
        DateTimeV2Literal dateTimeSequence = (DateTimeV2Literal) IvmUtil.getCommonHiddenSlotDefault(
                Column.SEQUENCE_COL, DateTimeV2Type.of(6));
        DateV2Literal dateSequence = (DateV2Literal) IvmUtil.getCommonHiddenSlotDefault(
                Column.SEQUENCE_COL, DateV2Type.INSTANCE);
        Assertions.assertEquals((byte) 0, deleteSign.getValue());
        Assertions.assertEquals(0L, version.getValue());
        Assertions.assertEquals(0L, sequence.getValue());
        Assertions.assertEquals(0L, largeIntSequence.getValue().longValue());
        Assertions.assertEquals(0L, commitTso.getValue());
        Assertions.assertEquals("", rowStore.getStringValue());
        Assertions.assertInstanceOf(BitmapEmpty.class, skipBitmap);
        Assertions.assertEquals(DateTimeV2Type.of(6), dateTimeSequence.getDataType());
        Assertions.assertEquals(0L, dateTimeSequence.getYear());
        Assertions.assertEquals(1L, dateTimeSequence.getMonth());
        Assertions.assertEquals(1L, dateTimeSequence.getDay());
        Assertions.assertEquals(0L, dateTimeSequence.getHour());
        Assertions.assertEquals(0L, dateTimeSequence.getMicroSecond());
        Assertions.assertEquals(DateV2Type.INSTANCE, dateSequence.getDataType());
        Assertions.assertEquals(0L, dateSequence.getYear());
        Assertions.assertEquals(1L, dateSequence.getMonth());
        Assertions.assertEquals(1L, dateSequence.getDay());
    }

    @Test
    void testSpatialTypesHaveNoHiddenSlotDefault() {
        for (DataType type : ImmutableList.of(new GeometryType("OGC:CRS84"),
                new GeometryType("EPSG:3857"), new GeometryType("projjson:custom"),
                new GeographyType("OGC:CRS84", "spherical"),
                new GeographyType("EPSG:3857", "spherical"),
                new GeographyType("projjson:custom", "spherical"),
                new GeographyType("OGC:CRS84", "vincenty"))) {
            Assertions.assertTrue(type.zeroValue().isEmpty());
            IvmException error = Assertions.assertThrows(IvmException.class,
                    () -> IvmUtil.getCommonHiddenSlotDefault(Column.SEQUENCE_COL, type));
            Assertions.assertEquals(IvmFailureReason.PLAN_REWRITE_FAILED, error.getFailureReason());
            Assertions.assertEquals("no default value for IVM hidden slot: " + Column.SEQUENCE_COL
                    + ", type=" + type, error.getMessage());
        }
    }

    @Test
    void testZeroValueForEveryType() {
        // Every data type a hidden slot can have owns a non-null zero value.
        Assertions.assertEquals(TinyIntType.INSTANCE, TinyIntType.INSTANCE.zeroValue().get().getDataType());
        Assertions.assertEquals(BigIntType.INSTANCE, BigIntType.INSTANCE.zeroValue().get().getDataType());
        Assertions.assertEquals(LargeIntType.INSTANCE, LargeIntType.INSTANCE.zeroValue().get().getDataType());
        Assertions.assertEquals(VarcharType.SYSTEM_DEFAULT,
                VarcharType.SYSTEM_DEFAULT.zeroValue().get().getDataType());
        Assertions.assertEquals(StringType.INSTANCE, StringType.INSTANCE.zeroValue().get().getDataType());
        Assertions.assertEquals(DateV2Type.INSTANCE, DateV2Type.INSTANCE.zeroValue().get().getDataType());
        Assertions.assertEquals(DateTimeV2Type.of(6), DateTimeV2Type.of(6).zeroValue().get().getDataType());
        Assertions.assertInstanceOf(BitmapEmpty.class, BitmapType.INSTANCE.zeroValue().get());
        Assertions.assertInstanceOf(IPv4Literal.class, IPv4Type.INSTANCE.zeroValue().get());
        Assertions.assertInstanceOf(IPv6Literal.class, IPv6Type.INSTANCE.zeroValue().get());
        JsonLiteral jsonZeroValue = (JsonLiteral) JsonType.INSTANCE.zeroValue().get();
        Assertions.assertEquals("null", jsonZeroValue.getValue());
        Assertions.assertFalse(jsonZeroValue.nullable());
        // Zero must be legal even when it occupies no integer digit, e.g. DECIMAL(p, p).
        DecimalV2Type decimalV2 = DecimalV2Type.createDecimalV2Type(9, 9);
        Assertions.assertEquals(decimalV2, decimalV2.zeroValue().get().getDataType());
        DecimalV3Type decimalV3 = DecimalV3Type.createDecimalV3Type(9, 9);
        Assertions.assertEquals(decimalV3, decimalV3.zeroValue().get().getDataType());
    }

    @Test
    void testChangelogColumnsAreNotCommonHiddenSlots() {
        // A before column ends with its user column's name, so a user column ending in "_COL" yields a
        // "__DORIS_..._COL__" name that the generic prefix/suffix rule alone would take for a hidden slot.
        String beforeColName = Column.generateBeforeColName("v_COL");
        Assertions.assertTrue(beforeColName.startsWith(Column.HIDDEN_COLUMN_PREFIX));
        Assertions.assertTrue(beforeColName.endsWith("_COL__"));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(beforeColName));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(Column.generateBeforeColName("v1")));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(Column.CHANGELOG_TSO_COL));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(Column.CHANGELOG_LSN_COL));
        Assertions.assertFalse(IvmUtil.isCommonHiddenSlot(Column.CHANGELOG_OP_COL));
    }

    @Test
    void testBaseScanStorageColumnToMask() {
        Assertions.assertTrue(IvmUtil.isBaseScanStorageColumnToMask(Column.SEQUENCE_COL));
        Assertions.assertTrue(IvmUtil.isBaseScanStorageColumnToMask(Column.SEQUENCE_COL.toLowerCase()));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(Column.DELETE_SIGN));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(Column.VERSION_COL));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(Column.COMMIT_TSO_COL));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(Column.ROW_LSN_COL));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(Column.ROW_STORE_COL));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(Column.IVM_ROW_ID_COL));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask("id"));
        Assertions.assertFalse(IvmUtil.isBaseScanStorageColumnToMask(null));
    }

    private SlotReference intSlot(String name, boolean nullable) {
        return new SlotReference(name, IntegerType.INSTANCE, nullable);
    }

    private SlotReference varcharSlot(String name, boolean nullable) {
        return new SlotReference(name, VarcharType.SYSTEM_DEFAULT, nullable);
    }

    private MurmurHash3128 rowIdHash(Expression result) {
        Assertions.assertInstanceOf(MurmurHash3128.class, result);
        return (MurmurHash3128) result;
    }

    @Test
    void testBuildRowIdEmptyReturnsZero() {
        Expression result = IvmUtil.buildRowIdHash(Collections.emptyList());
        Assertions.assertInstanceOf(TinyIntLiteral.class, result);
        Assertions.assertEquals((byte) 0, ((TinyIntLiteral) result).getValue());
    }

    @Test
    void testBuildRowIdSingleEligibleKeyPassesThrough() {
        SlotReference key = intSlot("k1", false);
        Expression result = IvmUtil.buildRowIdHash(ImmutableList.of(key));
        Assertions.assertSame(key, result, "an eligible key type is used directly as the row-id without hashing");
        Assertions.assertEquals(IntegerType.INSTANCE, result.getDataType());
    }

    @Test
    void testBuildRowIdSingleVarcharKeyPassesThrough() {
        SlotReference key = varcharSlot("k1", false);
        Expression result = IvmUtil.buildRowIdHash(ImmutableList.of(key));
        Assertions.assertSame(key, result, "VARCHAR is an eligible key type, so the row-id keeps the key type");
        Assertions.assertEquals(VarcharType.SYSTEM_DEFAULT, result.getDataType());
    }

    @Test
    void testBuildRowIdSingleNullableKeyIsNullable() {
        Expression result = IvmUtil.buildRowIdHash(ImmutableList.of(intSlot("k1", true)));
        Assertions.assertTrue(result.nullable(), "passthrough row-id is NULL exactly when the key is NULL");
    }

    @Test
    void testBuildRowIdSingleLargeIntKeyPassesThrough() {
        SlotReference key = new SlotReference("k1", LargeIntType.INSTANCE, true);
        Assertions.assertSame(key, IvmUtil.buildRowIdHash(ImmutableList.of(key)),
                "a largeint key (e.g. a chained MV's stored row-id) is used directly without a Cast");
    }

    @Test
    void testBuildRowIdSingleIneligibleKeyStillHashes() {
        // STRING is not a legal MOW key type, so a single string key is still hashed
        SlotReference key = new SlotReference("k1", StringType.INSTANCE, false);
        Expression result = IvmUtil.buildRowIdHash(ImmutableList.of(key));
        Assertions.assertInstanceOf(MurmurHash3128.class, result);
    }

    @Test
    void testBuildRowIdSingleTimeKeyStillHashes() {
        // TIMEV2 cannot be stored in an OLAP table, so a single TIMEV2 group key must be hashed to LARGEINT.
        SlotReference key = new SlotReference("k1", TimeV2Type.SYSTEM_DEFAULT, true);
        Expression result = IvmUtil.buildRowIdHash(ImmutableList.of(key));
        Assertions.assertInstanceOf(MurmurHash3128.class, result);
        Assertions.assertEquals(LargeIntType.INSTANCE, result.getDataType());
    }

    @Test
    void testContainsTimeTypeAndEncodePersistableHiddenKey() {
        Assertions.assertTrue(IvmUtil.containsTimeType(TimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertTrue(IvmUtil.containsTimeType(ArrayType.of(TimeV2Type.SYSTEM_DEFAULT)));
        Assertions.assertTrue(IvmUtil.containsTimeType(
                MapType.of(IntegerType.INSTANCE, TimeV2Type.SYSTEM_DEFAULT)));
        Assertions.assertTrue(IvmUtil.containsTimeType(new StructType(
                ImmutableList.of(new StructField("t", TimeV2Type.SYSTEM_DEFAULT, true, "")))));
        Assertions.assertFalse(IvmUtil.containsTimeType(IntegerType.INSTANCE));
        Assertions.assertFalse(IvmUtil.containsTimeType(ArrayType.of(IntegerType.INSTANCE)));

        SlotReference intKey = intSlot("id", false);
        Assertions.assertSame(intKey, IvmUtil.encodePersistableHiddenKey(intKey));

        SlotReference timeKey = new SlotReference("t", TimeV2Type.SYSTEM_DEFAULT, true);
        Expression encodedTime = IvmUtil.encodePersistableHiddenKey(timeKey);
        Assertions.assertInstanceOf(Cast.class, encodedTime);
        Assertions.assertEquals(VarcharType.createVarcharType(IvmUtil.IVM_HIDDEN_TIME_KEY_VARCHAR_LENGTH),
                encodedTime.getDataType());

        SlotReference arrTimeKey = new SlotReference("arr_t", ArrayType.of(TimeV2Type.SYSTEM_DEFAULT), true);
        IvmException arrEx = Assertions.assertThrows(IvmException.class,
                () -> IvmUtil.encodePersistableHiddenKey(arrTimeKey));
        Assertions.assertEquals(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED, arrEx.getFailureReason());

        SlotReference structTimeKey = new SlotReference("st", new StructType(ImmutableList.of(
                new StructField("t", TimeV2Type.SYSTEM_DEFAULT, true, ""),
                new StructField("a", StringType.INSTANCE, true, ""),
                new StructField("b", StringType.INSTANCE, true, ""))), true);
        IvmException structEx = Assertions.assertThrows(IvmException.class,
                () -> IvmUtil.encodePersistableHiddenKey(structTimeKey));
        Assertions.assertEquals(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED, structEx.getFailureReason());
    }

    @Test
    void testBuildRowIdMultipleKeysStructure() {
        List<Expression> keys = ImmutableList.of(intSlot("k1", false), intSlot("k2", true));
        Expression result = IvmUtil.buildRowIdHash(keys);
        MurmurHash3128 hash = rowIdHash(result);
        // 2 keys * 2 args each = 4 hash arguments
        Assertions.assertEquals(4, hash.arity());
    }

    @Test
    void testBuildRowIdContainsNvlAndIsNull() {
        List<Expression> keys = ImmutableList.of(intSlot("k1", true), intSlot("k2", true));
        Expression result = IvmUtil.buildRowIdHash(keys);
        MurmurHash3128 hash = rowIdHash(result);
        // Even-indexed args (0, 2) should be Nvl; odd-indexed (1, 3) should be Cast(IsNull)
        Assertions.assertInstanceOf(Nvl.class, hash.child(0));
        Assertions.assertInstanceOf(Cast.class, hash.child(1));
        Assertions.assertInstanceOf(IsNull.class, ((Cast) hash.child(1)).child());
        Assertions.assertInstanceOf(Nvl.class, hash.child(2));
        Assertions.assertInstanceOf(Cast.class, hash.child(3));
        Assertions.assertInstanceOf(IsNull.class, ((Cast) hash.child(3)).child());
    }

    @Test
    void testBuildRowIdVarcharKeySkipsInnerCast() {
        // Two varchar keys force the hash path; the VARCHAR key should not have an inner Cast —
        // Nvl wraps the slot directly.
        List<Expression> keys = ImmutableList.of(varcharSlot("k1", false), varcharSlot("k2", false));
        Expression result = IvmUtil.buildRowIdHash(keys);
        MurmurHash3128 hash = rowIdHash(result);
        Nvl nvl = (Nvl) hash.child(0);
        // VARCHAR key should not have inner Cast — Nvl wraps the slot directly
        Assertions.assertInstanceOf(SlotReference.class, nvl.child(0));
    }

    @Test
    void testBuildRowIdNonVarcharKeyHasInnerCast() {
        // A single INT key now passes through directly and skips the hash; use two keys
        // to force the hash path and verify INT is still cast to VARCHAR inside Nvl there.
        List<Expression> keys = ImmutableList.of(intSlot("k1", false), varcharSlot("k2", false));
        Expression result = IvmUtil.buildRowIdHash(keys);
        MurmurHash3128 hash = rowIdHash(result);
        Nvl nvl = (Nvl) hash.child(0);
        // INT key should have Cast(slot, VARCHAR) inside Nvl
        Assertions.assertInstanceOf(Cast.class, nvl.child(0));
    }

    // ==================== streamName tests ====================

    @Test
    void testStreamName() {
        List<String> qualifiers = ImmutableList.of("internal", "test", "t1");
        Assertions.assertEquals("__doris_ivm_stream_123_782al5xuzxh3qcgg9apwm95wt",
                IvmUtil.streamName(123L, qualifiers));
        Assertions.assertEquals(IvmUtil.streamName(123L, qualifiers), IvmUtil.streamName(123L, qualifiers));
    }

    @Test
    void testStreamNamePrefixConsistency() {
        String name = IvmUtil.streamName(1L, ImmutableList.of("internal", "db", "t"));
        Assertions.assertTrue(name.startsWith(IvmUtil.IVM_STREAM_PREFIX));
        Assertions.assertTrue(name.matches("__doris_ivm_stream_1_[0-9a-z]{25}"));
    }

    @Test
    void testStreamNameUsesFullQualifiers() {
        String left = IvmUtil.streamName(1L, ImmutableList.of("internal", "left_db", "same_name"));
        String right = IvmUtil.streamName(1L, ImmutableList.of("internal", "right_db", "same_name"));
        String external = IvmUtil.streamName(1L, ImmutableList.of("external", "left_db", "same_name"));
        Assertions.assertNotEquals(left, right);
        Assertions.assertNotEquals(left, external);
    }

    @Test
    void testStreamNameUsesUtf8ByteLength() {
        Assertions.assertEquals("__doris_ivm_stream_1_2eudmi94v9xn1pg8fjaozmag8",
                IvmUtil.streamName(1L, ImmutableList.of("internal", "数据库", "表")));
    }

    @Test
    void testStreamNameMaximumLength() {
        String name = IvmUtil.streamName(Long.MAX_VALUE,
                ImmutableList.of("internal", "database", "table"));
        Assertions.assertEquals(64, name.length());
    }

    @Test
    void testStreamNameRequiresFullQualifiers() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> IvmUtil.streamName(1L, ImmutableList.of("database", "table")));
    }

    // ==================== buildRowIdHash tests ====================

    @Test
    void testBuildRowIdMultiKeyHashNotNullable() {
        // Multi-key hash path stays non-nullable even with nullable keys (ifnull/isnull wrapping)
        Expression result = IvmUtil.buildRowIdHash(
                ImmutableList.of(intSlot("k1", true), intSlot("k2", true)));
        Assertions.assertFalse(result.nullable());
    }
}
