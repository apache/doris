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
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeNameFormat;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.proto.OlapFile;
import org.apache.doris.proto.Types;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TVariantSerializeType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public class ColumnTest {

    private Env env;

    private FakeEnv fakeEnv;

    @BeforeEach
    public void setUp() {
        fakeEnv = new FakeEnv();
        env = Deencapsulation.newInstance(Env.class);

        FakeEnv.setEnv(env);
        FakeEnv.setMetaVersion(FeConstants.meta_version);
    }

    @AfterEach
    public void tearDown() {
        if (fakeEnv != null) {
            fakeEnv.close();
        }
    }

    @Test
    public void testAggStateColumnNullability() {
        AggStateType type = new AggStateType("sum", true, List.of(Type.INT), List.of(false), Type.BIGINT);
        for (boolean nullable : List.of(true, false)) {
            Column column = new Column("s", type, false, AggregateType.GENERIC, nullable, null, "");
            TColumn thrift = ColumnToThrift.toThrift(column);
            Assertions.assertEquals(nullable, thrift.isIsAllowNull());
            Assertions.assertFalse(thrift.getChildrenColumn().get(0).isIsAllowNull());
            Assertions.assertTrue(thrift.isResultIsNullable());
        }
    }

    @Test
    public void testSchemaChangeDefaultExpressionSerialization() throws Exception {
        Column column = new Column("ts", Type.TIMESTAMP_NS, false, null, true,
                "CURRENT_TIMESTAMP(9)", "", true, null, 1,
                "2000-01-01 00:00:00.000000000");

        TColumn thriftColumn = ColumnToThrift.toThrift(column);

        Assertions.assertEquals("2000-01-01 00:00:00.000000000", thriftColumn.getDefaultValue());
        Assertions.assertEquals("CURRENT_TIMESTAMP(9)", thriftColumn.getDefaultValueExpr());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_PRECISION,
                thriftColumn.getColumnType().getPrecision());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_SCALE, thriftColumn.getColumnType().getScale());

        OlapFile.ColumnPB protobufColumn = ColumnToProtobuf.toPb(column, null, null);
        Assertions.assertEquals("2000-01-01 00:00:00.000000000",
                protobufColumn.getDefaultValue().toStringUtf8());
        Assertions.assertEquals("CURRENT_TIMESTAMP(9)", protobufColumn.getDefaultValueExpr().toStringUtf8());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_PRECISION, protobufColumn.getPrecision());
        Assertions.assertEquals(ScalarType.TIMESTAMP_NS_SCALE, protobufColumn.getFrac());

        Column datetimeColumn = new Column("dt", ScalarType.createDatetimeV2Type(6), false, null, true,
                "CURRENT_TIMESTAMP(6)", "", true, null, 2,
                "2000-01-01 00:00:00.000000");
        Assertions.assertFalse(ColumnToThrift.toThrift(datetimeColumn).isSetDefaultValueExpr());
        OlapFile.ColumnPB datetimeProtobufColumn = ColumnToProtobuf.toPb(datetimeColumn, null, null);
        Assertions.assertEquals("CURRENT_TIMESTAMP(6)", datetimeProtobufColumn.getDefaultValue().toStringUtf8());
        Assertions.assertFalse(datetimeProtobufColumn.hasDefaultValueExpr());
    }


    @Test
    public void testNestedAggStateResult() throws Exception {
        AggStateType sum = new AggStateType("sum", true, List.of(Type.INT), List.of(false), Type.BIGINT);
        AggStateType outer = new AggStateType("any_value", true, List.of(sum), List.of(false), sum);
        AggStateType avg = new AggStateType("avg", true, List.of(Type.INT), List.of(false), Type.DOUBLE);
        StructType fields = new StructType(new StructField("s", sum), new StructField("a", avg));
        Assertions.assertEquals(fields, Type.fromThrift(fields.toThrift()));
        Assertions.assertEquals(sum.toThrift(), outer.toThrift().getTypes().get(0).getAggState().getResultType());

        Column column = new Column("s", outer, false, AggregateType.GENERIC, false, null, "");
        Types.PAggStateSignature result = ColumnToProtobuf.toPb(column, null, null)
                .getAggStateResultType().getTypes(0).getAggState();
        Assertions.assertEquals("sum", result.getFunctionName());
        Assertions.assertEquals(TPrimitiveType.INT.getValue(),
                result.getSubTypes(0).getTypes(0).getScalarType().getType());
        Assertions.assertFalse(result.getSubTypeNullables(0));
        Assertions.assertEquals(TPrimitiveType.BIGINT.getValue(),
                result.getResultType().getTypes(0).getScalarType().getType());
    }

    @Test
    public void testAggStateVariantResultMetadataRoundTrip() throws Exception {
        VariantType variant = new VariantType(
                new ArrayList<>(), 8, false, 10000, 0, true, 0L, 64, false, TVariantSerializeType.V2);
        AggStateType state = new AggStateType("collect_list", false, List.of(variant), List.of(true),
                new ArrayType(variant, true));
        Column column = new Column("s", state, false, AggregateType.GENERIC, false, null, "");

        OlapFile.ColumnPB metadata = ColumnToProtobuf.toPb(column, null, null);
        Types.PTypeDesc result = OlapFile.ColumnPB.parseFrom(metadata.toByteArray()).getAggStateResultType();
        Assertions.assertEquals(2, result.getTypesCount());
        Types.PTypeNode variantNode = result.getTypes(1);
        Assertions.assertEquals(TPrimitiveType.VARIANT.getValue(), variantNode.getScalarType().getType());
        Assertions.assertTrue(variantNode.hasVariantMaxSubcolumnsCount());
        Assertions.assertEquals(8, variantNode.getVariantMaxSubcolumnsCount());
        Assertions.assertTrue(variantNode.hasVariantEnableDocMode());
        Assertions.assertTrue(variantNode.getVariantEnableDocMode());
        Assertions.assertTrue(variantNode.hasVariantIsV2());
        Assertions.assertTrue(variantNode.getVariantIsV2());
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
        Assertions.assertEquals("user", rColumn1.getName());
        Assertions.assertEquals(PrimitiveType.CHAR, rColumn1.getDataType());
        Assertions.assertEquals(AggregateType.SUM, rColumn1.getAggregationType());
        Assertions.assertEquals("", rColumn1.getDefaultValue());
        Assertions.assertEquals(0, rColumn1.getScale());
        Assertions.assertEquals(0, rColumn1.getPrecision());
        Assertions.assertEquals(20, rColumn1.getStrLen());
        Assertions.assertFalse(rColumn1.isAllowNull());

        // 3. Test read()
        Column rColumn2 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assertions.assertEquals("age", rColumn2.getName());
        Assertions.assertEquals(PrimitiveType.INT, rColumn2.getDataType());
        Assertions.assertEquals(AggregateType.REPLACE, rColumn2.getAggregationType());
        Assertions.assertEquals("20", rColumn2.getDefaultValue());

        Column rColumn3 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assertions.assertEquals(rColumn3, column3);

        Column rColumn4 = GsonUtils.GSON.fromJson(Text.readString(dis), Column.class);
        Assertions.assertEquals(rColumn4, column4);

        Assertions.assertEquals(rColumn2.toString(), column2.toString());
        Assertions.assertEquals(column1, column1);

        // 4. delete files
        dis.close();
        Files.delete(path);
    }

    @Test
    public void testSchemaChangeAllowed() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("user", ScalarType.createType(PrimitiveType.INT), true, null, true, "0", "");
            Column newColumn = new Column("user", ScalarType.createType(PrimitiveType.INT), true, null, false, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeIntToVarchar() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ScalarType.createType(PrimitiveType.INT), false, null, true, "0", "");
            Column newColumn = new Column("a", ScalarType.createType(PrimitiveType.VARCHAR, 1, 0, 0), false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeFloatToVarchar() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("b", ScalarType.createType(PrimitiveType.FLOAT), false, null, true, "0", "");
            Column newColumn = new Column("b", ScalarType.createType(PrimitiveType.VARCHAR, 23, 0, 0), false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeDecimalToVarchar() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ScalarType.createType(PrimitiveType.DECIMALV2, 13, 13, 3), false, null, true, "0", "");
            Column newColumn = new Column("a", ScalarType.createType(PrimitiveType.VARCHAR, 14, 0, 0), false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeDoubleToVarchar() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("c", ScalarType.createType(PrimitiveType.DOUBLE), false, null, true, "0", "");
            Column newColumn = new Column("c", ScalarType.createType(PrimitiveType.VARCHAR, 31,  0, 0), false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testVariantSerializeTypeReachesThriftAndPb() throws DdlException {
        Column v1Zero = new Column("v", new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V1), false, null, true, null, "");
        Column v2Zero = new Column("v", new VariantType(new ArrayList<>(), 0, false, 10000, 1, false, 0L, 64, false,
                TVariantSerializeType.V2), false, null, true, null, "");
        Assertions.assertEquals(TVariantSerializeType.V2,
                ColumnToThrift.toThrift(v2Zero).getVariantSerializeType());
        Assertions.assertEquals(OlapFile.VariantSerializeTypePB.VARIANT_SERIALIZE_V2,
                ColumnToProtobuf.toPb(v2Zero, null, null).getVariantSerializeType());
        Assertions.assertEquals(OlapFile.VariantSerializeTypePB.VARIANT_SERIALIZE_V1,
                ColumnToProtobuf.toPb(v1Zero, null, null).getVariantSerializeType());
    }

    @Test
    public void testVariantSchemaChangeOfTheRowThreshold() throws DdlException {
        // a new column without doc mode can change its row threshold
        Column ordinary = new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2, false, 0L, 0,
                false, TVariantSerializeType.V2), false, null, true, null, "");
        ordinary.checkSchemaChangeAllowed(new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2,
                false, 100L, 0, false, TVariantSerializeType.V2), false, null, true, null, ""));
        // a column of an older version with a count above 0 behaves as a new one and takes a threshold too
        Column oldOrdinary = new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2, false, 0L, 0,
                false, TVariantSerializeType.V1), false, null, true, null, "");
        oldOrdinary.checkSchemaChangeAllowed(new Column("v", new VariantType(new ArrayList<>(), 2048, false, 10000, 2,
                false, 100L, 0, false, TVariantSerializeType.V2), false, null, true, null, ""));
        // without doc mode a count of 0 on a column of an older version extracts every path, so it takes none
        Column oldCountZero = new Column("v", new VariantType(new ArrayList<>(), 0, false, 10000, 2, false, 0L, 0,
                false, TVariantSerializeType.V1), false, null, true, null, "");
        Assertions.assertThrows(DdlException.class, () -> oldCountZero.checkSchemaChangeAllowed(new Column("v",
                new VariantType(new ArrayList<>(), 0, false, 10000, 2, false, 100L, 0, false,
                        TVariantSerializeType.V2), false, null, true, null, "")));

        // a doc column can change it, also one of an older version
        Column oldDoc = new Column("v", new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 10L, 8, false,
                TVariantSerializeType.V1), false, null, true, null, "");
        oldDoc.checkSchemaChangeAllowed(new Column("v", new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 2L,
                8, false, TVariantSerializeType.V1), false, null, true, null, ""));
        // the shard count is kept in the field of the mode and cannot change
        Assertions.assertThrows(DdlException.class, () -> oldDoc.checkSchemaChangeAllowed(new Column("v",
                new VariantType(new ArrayList<>(), 0, false, 0, 0, true, 10L, 4, false, TVariantSerializeType.V2),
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
        Assertions.assertTrue(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.TINYINT, Type.INT));
        Assertions.assertTrue(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.FLOAT, Type.DOUBLE));

        Assertions.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.INT, Type.FLOAT));
        Assertions.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(Type.VARCHAR, Type.INT));
        Assertions.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 2)));
        Assertions.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(
                ScalarType.createDecimalV3Type(10, 2), ScalarType.createDecimalV3Type(5, 2)));
        Assertions.assertFalse(ColumnType.isSupportedStrictNestedPrimitivePromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 3)));
    }

    @Test
    public void testIcebergNestedDecimalPromotionRules() {
        Assertions.assertTrue(ColumnType.isSupportedIcebergNestedDecimalPromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 2)));

        Assertions.assertFalse(ColumnType.isSupportedIcebergNestedDecimalPromotion(Type.INT, Type.BIGINT));
        Assertions.assertFalse(ColumnType.isSupportedIcebergNestedDecimalPromotion(
                ScalarType.createDecimalV3Type(10, 2), ScalarType.createDecimalV3Type(5, 2)));
        Assertions.assertFalse(ColumnType.isSupportedIcebergNestedDecimalPromotion(
                ScalarType.createDecimalV3Type(5, 2), ScalarType.createDecimalV3Type(10, 3)));
    }

    @Test
    public void testSchemaChangeArrayDecimalPrecisionPromotionRejectedForInternalTable() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(5, 2), true),
                    false, null, true, "0", "");
            Column newColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(10, 2), true),
                    false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeMapDecimalValuePrecisionPromotionRejectedForInternalTable() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", new MapType(Type.INT, ScalarType.createDecimalV3Type(5, 2)),
                    false, null, true, "0", "");
            Column newColumn = new Column("a", new MapType(Type.INT, ScalarType.createDecimalV3Type(10, 2)),
                    false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeStructDecimalFieldPrecisionPromotionRejectedForInternalTable() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a",
                    new StructType(new StructField("d", ScalarType.createDecimalV3Type(5, 2))),
                    false, null, true, "0", "");
            Column newColumn = new Column("a",
                    new StructType(new StructField("d", ScalarType.createDecimalV3Type(10, 2))),
                    false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeArrayDecimalPrecisionNarrowing() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(10, 2), true),
                    false, null, true, "0", "");
            Column newColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(5, 2), true),
                    false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeArrayDecimalScaleChange() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(5, 2), true),
                    false, null, true, "0", "");
            Column newColumn = new Column("a", ArrayType.create(ScalarType.createDecimalV3Type(10, 3), true),
                    false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testSchemaChangeArrayToArrayDowngrade() throws DdlException {
        Assertions.assertThrows(DdlException.class, () -> {
            Column oldColumn = new Column("a", ArrayType.create(Type.INT, true), false, null, true, "0", "");
            Column newColumn = new Column("a", ArrayType.create(Type.TINYINT, true), false, null, true, "0", "");
            oldColumn.checkSchemaChangeAllowed(newColumn);
            Assertions.fail("No exception throws.");
        });
    }

    @Test
    public void testBaseColumn() {
        Column baseColumn = new Column("base_a", ArrayType.create(Type.TINYINT, true), false, null, true, "0", "");
        SlotDescriptor baseDescriptor = new SlotDescriptor(new SlotId(0), null);
        baseDescriptor.setColumn(baseColumn);
        SlotRef baseSlot = new SlotRef(baseDescriptor);
        Column mvColumnSimple = new Column("mv_a", ArrayType.create(Type.INT, true), false, null, true, "0", "");
        mvColumnSimple.setDefineExpr(baseSlot);
        Assertions.assertTrue(mvColumnSimple.tryGetBaseColumnName().equalsIgnoreCase("base_a"));
        Expr add = new ArithmeticExpr(ArithmeticExpr.Operator.ADD, baseSlot, baseSlot, ScalarType.BOOLEAN, NullableMode.DEPEND_ON_ARGUMENT, true);
        Column mvColumnComplex = new Column("mv_b", ArrayType.create(Type.INT, true), false, null, true, "0", "");
        mvColumnComplex.setDefineExpr(add);
        Assertions.assertTrue(mvColumnComplex.tryGetBaseColumnName().equalsIgnoreCase("mv_b"));
    }

    @Test
    public void testChangelogBeforeColumnName() {
        String beforeColName = Column.generateBeforeColName("v1");
        Assertions.assertEquals("__DORIS_CHANGELOG_BEFORE_v1__", beforeColName);
        Assertions.assertTrue(Column.isChangelogBeforeColumn(beforeColName));
        Assertions.assertTrue(Column.isChangelogBeforeColumn(Column.generateBeforeColName("v_COL")));
        Assertions.assertEquals(beforeColName,
                Column.generateBeforeValueColumn(new Column("v1", Type.INT)).getName());

        // Only the prefix decides: a name that merely contains it, or a changelog hidden column, is not one.
        Assertions.assertFalse(Column.isChangelogBeforeColumn("x" + beforeColName));
        Assertions.assertFalse(Column.isChangelogBeforeColumn("v1"));
        Assertions.assertFalse(Column.isChangelogBeforeColumn(Column.CHANGELOG_TSO_COL));
        Assertions.assertFalse(Column.isChangelogBeforeColumn(Column.CHANGELOG_LSN_COL));
        Assertions.assertFalse(Column.isChangelogBeforeColumn(Column.CHANGELOG_OP_COL));

        // A user column can not take the reserved prefix, so it never collides with a before column.
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> FeNameFormat.checkColumnName(beforeColName));
        Assertions.assertTrue(exception.getMessage().contains(
                "can't start with '" + Column.HIDDEN_COLUMN_PREFIX + "'"), exception.getMessage());
    }
}
