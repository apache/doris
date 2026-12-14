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


import org.apache.doris.analysis.ArithmeticExpr;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.proto.OlapFile;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public class ColumnTest {

    private Env env;

    private FakeEnv fakeEnv;

    @Before
    public void setUp() {
        fakeEnv = new FakeEnv();
        env = Deencapsulation.newInstance(Env.class);

        FakeEnv.setEnv(env);
        FakeEnv.setMetaVersion(FeConstants.meta_version);
    }

    @Test
    public void testSchemaChangeDefaultExpressionSerialization() throws Exception {
        Column column = new Column("ts", Type.TIMESTAMP_NS, false, null, true,
                "CURRENT_TIMESTAMP(9)", "", true, null, 1,
                "2000-01-01 00:00:00.000000000");

        TColumn thriftColumn = column.toThrift();

        Assertions.assertEquals("2000-01-01 00:00:00.000000000", thriftColumn.getDefaultValue());
        Assertions.assertEquals("CURRENT_TIMESTAMP(9)", thriftColumn.getDefaultValueExpr());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_PRECISION,
                thriftColumn.getColumnType().getPrecision());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_SCALE, thriftColumn.getColumnType().getScale());

        OlapFile.ColumnPB protobufColumn = column.toPb(null, null);
        Assertions.assertEquals("2000-01-01 00:00:00.000000000",
                protobufColumn.getDefaultValue().toStringUtf8());
        Assertions.assertEquals("CURRENT_TIMESTAMP(9)", protobufColumn.getDefaultValueExpr().toStringUtf8());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_PRECISION, protobufColumn.getPrecision());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_SCALE, protobufColumn.getFrac());

        Column datetimeColumn = new Column("dt", ScalarType.createDatetimeV2Type(6), false, null, true,
                "CURRENT_TIMESTAMP(6)", "", true, null, 2,
                "2000-01-01 00:00:00.000000");
        Assertions.assertFalse(datetimeColumn.toThrift().isSetDefaultValueExpr());
        OlapFile.ColumnPB datetimeProtobufColumn = datetimeColumn.toPb(null, null);
        Assertions.assertEquals("CURRENT_TIMESTAMP(6)", datetimeProtobufColumn.getDefaultValue().toStringUtf8());
        Assertions.assertFalse(datetimeProtobufColumn.hasDefaultValueExpr());
    }


    @Test
    public void testSerialization() throws Exception {
        // 1. Write objects to file
        Path path = Files.createTempFile("columnTest", "tmp");
        DataOutputStream dos = new DataOutputStream(Files.newOutputStream(path));

        Column column1 = new Column("user",
                                ScalarType.createChar(20), false, AggregateType.SUM, "", "");
        Text.writeString(dos, GsonUtils.GSON.toJson(column1));
        Column column2 = new Column("age",
                                ScalarType.createType(PrimitiveType.INT), false, AggregateType.REPLACE, "20", "");
        Text.writeString(dos, GsonUtils.GSON.toJson(column2));

        Column column3 = new Column("name", PrimitiveType.BIGINT);
        column3.setIsKey(true);
        Text.writeString(dos, GsonUtils.GSON.toJson(column3));

        Column column4 = new Column("age",
                                ScalarType.createType(PrimitiveType.INT), false, AggregateType.REPLACE, "20",
                                    "");
        Text.writeString(dos, GsonUtils.GSON.toJson(column4));

        dos.flush();
        dos.close();

        // 2. Read objects from file
        DataInputStream dis = new DataInputStream(Files.newInputStream(path));
        Column rColumn1 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assert.assertEquals("user", rColumn1.getName());
        Assert.assertEquals(PrimitiveType.CHAR, rColumn1.getDataType());
        Assert.assertEquals(AggregateType.SUM, rColumn1.getAggregationType());
        Assert.assertEquals("", rColumn1.getDefaultValue());
        Assert.assertEquals(0, rColumn1.getScale());
        Assert.assertEquals(0, rColumn1.getPrecision());
        Assert.assertEquals(20, rColumn1.getStrLen());
        Assert.assertFalse(rColumn1.isAllowNull());

        // 3. Test read()
        Column rColumn2 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assert.assertEquals("age", rColumn2.getName());
        Assert.assertEquals(PrimitiveType.INT, rColumn2.getDataType());
        Assert.assertEquals(AggregateType.REPLACE, rColumn2.getAggregationType());
        Assert.assertEquals("20", rColumn2.getDefaultValue());

        Column rColumn3 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assert.assertEquals(rColumn3, column3);

        Column rColumn4 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assert.assertEquals(rColumn4, column4);

        Assert.assertEquals(rColumn2.toString(), column2.toString());
        Assert.assertEquals(column1, column1);

        // 4. delete files
        dis.close();
        Files.delete(path);
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeAllowed() throws DdlException {
        Column oldColumn = new Column("user", ScalarType.createType(PrimitiveType.INT), true, null, true, "0", "");
        Column newColumn = new Column("user", ScalarType.createType(PrimitiveType.INT), true, null, false, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeIntToVarchar() throws DdlException {
        Column oldColumn = new Column("a", ScalarType.createType(PrimitiveType.INT), false, null, true, "0", "");
        Column newColumn = new Column("a", ScalarType.createType(PrimitiveType.VARCHAR, 1, 0, 0), false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeFloatToVarchar() throws DdlException {
        Column oldColumn = new Column("b", ScalarType.createType(PrimitiveType.FLOAT), false, null, true, "0", "");
        Column newColumn = new Column("b", ScalarType.createType(PrimitiveType.VARCHAR, 23, 0, 0), false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeDecimalToVarchar() throws DdlException {
        Column oldColumn = new Column("a", ScalarType.createType(PrimitiveType.DECIMALV2, 13, 13, 3), false, null, true, "0", "");
        Column newColumn = new Column("a", ScalarType.createType(PrimitiveType.VARCHAR, 14, 0, 0), false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeDoubleToVarchar() throws DdlException {
        Column oldColumn = new Column("c", ScalarType.createType(PrimitiveType.DOUBLE), false, null, true, "0", "");
        Column newColumn = new Column("c", ScalarType.createType(PrimitiveType.VARCHAR, 31,  0, 0), false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test
    public void testVariantSerializeTypeReachesThriftAndPb() throws DdlException {
        Column v1Zero = new Column("v", new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V1), false, null, true, null, "");
        Column v2Zero = new Column("v", new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V2), false, null, true, null, "");
        Assertions.assertEquals(TVariantSerializeType.V2,
                v2Zero.toThrift().getVariantSerializeType());
        Assertions.assertEquals(OlapFile.VariantSerializeTypePB.VARIANT_SERIALIZE_V2,
                v2Zero.toPb(Sets.newHashSet(), Lists.newArrayList()).getVariantSerializeType());
        Assertions.assertEquals(OlapFile.VariantSerializeTypePB.VARIANT_SERIALIZE_V1,
                v1Zero.toPb(Sets.newHashSet(), Lists.newArrayList()).getVariantSerializeType());
    }

    @Test
    public void testVariantSchemaChangeOfTheRowThreshold() throws DdlException {
        // a new column without doc mode can change its row threshold
        Column ordinary = new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2, false, 0L, 0,
                false, TVariantSerializeType.V2), false, null, true, null, "");
        ordinary.checkSchemaChangeAllowed(new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2,
                false, 100L, 0, false, TVariantSerializeType.V2), false, null, true, null, ""));
        // a V1 column keeps its serialize type, and without doc mode takes no threshold, whatever its count
        Column oldOrdinary = new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2, false, 0L, 0,
                false, TVariantSerializeType.V1), false, null, true, null, "");
        Assertions.assertThrows(DdlException.class, () -> oldOrdinary.checkSchemaChangeAllowed(new Column("v",
                new VariantType(new ArrayList<>(), 2048, false, 10000, 2, false, 0L, 0, false,
                        TVariantSerializeType.V2), false, null, true, null, "")));
        Assertions.assertThrows(DdlException.class, () -> oldOrdinary.checkSchemaChangeAllowed(new Column("v",
                new VariantType(new ArrayList<>(), 2048, false, 10000, 2, false, 100L, 0, false,
                        TVariantSerializeType.V1), false, null, true, null, "")));
        // without doc mode a count of 0 on a column of an older version extracts every path, so it takes none
        Column oldCountZero = new Column("v", new VariantType(new ArrayList<>(), 0, false, 10000, 2, false, 0L, 0,
                false, TVariantSerializeType.V1), false, null, true, null, "");
        Assertions.assertThrows(DdlException.class, () -> oldCountZero.checkSchemaChangeAllowed(new Column("v",
                new VariantType(new ArrayList<>(), 0, false, 10000, 2, false, 100L, 0, false,
                        TVariantSerializeType.V1), false, null, true, null, "")));

        // a doc column can change it, also one of an older version
        Column oldDoc = new Column("v", new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 10L, 8, false,
                TVariantSerializeType.V1), false, null, true, null, "");
        oldDoc.checkSchemaChangeAllowed(new Column("v", new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 2L,
                8, false, TVariantSerializeType.V1), false, null, true, null, ""));
        // the shard count is kept in the field of the mode and cannot change
        Assertions.assertThrows(DdlException.class, () -> oldDoc.checkSchemaChangeAllowed(new Column("v",
                new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 10L, 4, false, TVariantSerializeType.V1),
                false, null, true, null, "")));
    }

    @Test
    public void testSchemaChangeArrayToArray() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ArrayType.create(Type.TINYINT, true), false, null, true, "0", "");
            Column newColumn = new Column("a", ArrayType.create(Type.INT, true), false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    // A complex-column type change on an internal table rewrites no data, so the old segments would be
    // decoded with the new nested type. Every nested primitive promotion must be rejected.
    @Test
    public void testSchemaChangeNestedPrimitivePromotionRejectedForInternalTable() {
        List<Type[]> rejected = new ArrayList<>();
        rejected.add(new Type[] {ArrayType.create(Type.INT, true), ArrayType.create(Type.BIGINT, true)});
        rejected.add(new Type[] {ArrayType.create(Type.FLOAT, true), ArrayType.create(Type.DOUBLE, true)});
        rejected.add(new Type[] {ArrayType.create(ArrayType.create(Type.INT, true), true),
                ArrayType.create(ArrayType.create(Type.BIGINT, true), true)});
        rejected.add(new Type[] {new MapType(Type.INT, Type.INT), new MapType(Type.INT, Type.BIGINT)});
        rejected.add(new Type[] {new MapType(Type.INT, Type.INT), new MapType(Type.BIGINT, Type.INT)});
        rejected.add(new Type[] {new StructType(new StructField("f", Type.INT)),
                new StructType(new StructField("f", Type.BIGINT))});
        for (Type[] change : rejected) {
            Column oldColumn = new Column("a", change[0], false, null, true, "0", "");
            Column newColumn = new Column("a", change[1], false, null, true, "0", "");
            DdlException e = Assertions.assertThrows(DdlException.class,
                    () -> oldColumn.checkSchemaChangeAllowed(newColumn), change[1].toSql());
            Assertions.assertTrue(e.getMessage().contains("in nested types"), e.getMessage());
        }
    }

    @Test
    public void testSchemaChangeNestedVarcharGrowthAllowedForInternalTable() throws DdlException {
        Column oldColumn = new Column("a", ArrayType.create(ScalarType.createVarcharType(10), true),
                false, null, true, "0", "");
        Column newColumn = new Column("a", ArrayType.create(ScalarType.createVarcharType(20), true),
                false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
    }

    @Test
    public void testStrictNestedPrimitivePromotionRules() {
        Assert.assertTrue(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.TINYINT, Type.INT));
        Assert.assertTrue(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.FLOAT, Type.DOUBLE));

        Assert.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.INT, Type.FLOAT));
        Assert.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.VARCHAR, Type.INT));
        Assert.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 2)));
        Assert.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(
                ScalarType.createDecimalV3Type(10, 2), ScalarType.createDecimalV3Type(5, 2)));
        Assert.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 3)));
    }

    @Test
    public void testIcebergNestedDecimalPromotionRules() {
        Assert.assertTrue(ColumnType.isSupportedIcebergNestedDecimalPromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 2)));

        Assert.assertFalse(ColumnType.isSupportedIcebergNestedDecimalPromotion(Type.INT, Type.BIGINT));
        Assert.assertFalse(ColumnType.isSupportedIcebergNestedDecimalPromotion(
                ScalarType.createDecimalV3Type(10, 2), ScalarType.createDecimalV3Type(5, 2)));
        Assert.assertFalse(ColumnType.isSupportedIcebergNestedDecimalPromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 3)));
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeArrayDecimalPrecisionPromotionRejectedForInternalTable() throws DdlException {
        Column oldColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(5, 2), true),
                false, null, true, "0", "");
        Column newColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(10, 2), true),
                false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeMapDecimalValuePrecisionPromotionRejectedForInternalTable() throws DdlException {
        Column oldColumn = new Column("a", new MapType(Type.INT, ScalarType.createDecimalV3Type(5, 2)),
                false, null, true, "0", "");
        Column newColumn = new Column("a", new MapType(Type.INT, ScalarType.createDecimalV3Type(10, 2)),
                false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeStructDecimalFieldPrecisionPromotionRejectedForInternalTable() throws DdlException {
        Column oldColumn = new Column("a",
                new StructType(new StructField("d", ScalarType.createDecimalV3Type(5, 2))),
                false, null, true, "0", "");
        Column newColumn = new Column("a",
                new StructType(new StructField("d", ScalarType.createDecimalV3Type(10, 2))),
                false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeArrayDecimalPrecisionNarrowing() throws DdlException {
        Column oldColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(10, 2), true),
                false, null, true, "0", "");
        Column newColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(5, 2), true),
                false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeArrayDecimalScaleChange() throws DdlException {
        Column oldColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(5, 2), true),
                false, null, true, "0", "");
        Column newColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(10, 3), true),
                false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test(expected = DdlException.class)
    public void testSchemaChangeArrayToArrayDowngrade() throws DdlException {
        Column oldColumn = new Column("a", ArrayType.create(Type.INT, true), false, null, true, "0", "");
        Column newColumn = new Column("a", ArrayType.create(Type.TINYINT, true), false, null, true, "0", "");
        oldColumn.checkSchemaChangeAllowed(newColumn);
        Assert.fail("No exception throws.");
    }

    @Test
    public void testBaseColumn() {
        Column baseColumn = new Column("base_a", ArrayType.create(Type.TINYINT, true), false, null, true, "0", "");
        SlotDescriptor baseDescriptor = new SlotDescriptor(new SlotId(0), null);
        baseDescriptor.setColumn(baseColumn);
        SlotRef baseSlot = new SlotRef(baseDescriptor);
        Column mvColumnSimple = new Column("mv_a", ArrayType.create(Type.INT, true), false, null, true, "0", "");
        mvColumnSimple.setDefineExpr(baseSlot);
        Assert.assertTrue(mvColumnSimple.tryGetBaseColumnName().equalsIgnoreCase("base_a"));
        Expr add = new ArithmeticExpr(ArithmeticExpr.Operator.ADD, baseSlot, baseSlot);
        Column mvColumnComplex = new Column("mv_b", ArrayType.create(Type.INT, true), false, null, true, "0", "");
        mvColumnComplex.setDefineExpr(add);
        Assert.assertTrue(mvColumnComplex.tryGetBaseColumnName().equalsIgnoreCase("mv_b"));
    }
}
