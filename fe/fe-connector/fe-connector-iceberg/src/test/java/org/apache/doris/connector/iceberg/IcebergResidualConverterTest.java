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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.thrift.TIcebergResidualExpr;
import org.apache.doris.thrift.TIcebergResidualLiteral;
import org.apache.doris.thrift.TIcebergResidualLiteralType;
import org.apache.doris.thrift.TIcebergResidualNode;
import org.apache.doris.thrift.TIcebergResidualOp;

import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;

public class IcebergResidualConverterTest {

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "l", Types.LongType.get()),
            Types.NestedField.optional(3, "f", Types.FloatType.get()),
            Types.NestedField.optional(4, "d", Types.DoubleType.get()),
            Types.NestedField.optional(5, "b", Types.BooleanType.get()),
            Types.NestedField.optional(6, "s", Types.StringType.get()),
            Types.NestedField.optional(7, "bin", Types.BinaryType.get()),
            Types.NestedField.optional(8, "dt", Types.DateType.get()),
            Types.NestedField.optional(9, "tm", Types.TimeType.get()),
            Types.NestedField.optional(10, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(11, "tstz", Types.TimestampType.withZone()),
            Types.NestedField.optional(12, "dec", Types.DecimalType.of(10, 2)),
            Types.NestedField.optional(13, "u", Types.UUIDType.get()),
            Types.NestedField.optional(14, "nested", Types.StructType.of(
                    Types.NestedField.optional(15, "child", Types.IntegerType.get()))));

    @Test
    public void handlesAlwaysTrueAlwaysFalseAndNull() {
        Assertions.assertTrue(IcebergResidualConverter.convert(null, SCHEMA, "db.t").isAlwaysTrue());
        Assertions.assertTrue(IcebergResidualConverter.convert(Expressions.alwaysTrue(), SCHEMA, "db.t")
                .isAlwaysTrue());
        Assertions.assertTrue(IcebergResidualConverter.convert(Expressions.alwaysFalse(), SCHEMA, "db.t")
                .isAlwaysFalse());
    }

    @Test
    public void convertsComparisonInNullAndCompoundExpressions() {
        Expression expr = Expressions.and(
                Expressions.lessThanOrEqual("id", 2),
                Expressions.or(
                        Expressions.in("s", "a", "b"),
                        Expressions.isNull("l")));
        // Both unbound and bound expressions must produce the same Thrift tree.
        for (Expression candidate : List.of(expr, Binder.bind(SCHEMA.asStruct(), expr, true))) {
            IcebergResidualConverter.ConversionResult result =
                    IcebergResidualConverter.convert(candidate, SCHEMA, "db.t");
            Assertions.assertFalse(result.isAlwaysTrue());
            Assertions.assertFalse(result.isAlwaysFalse());
            TIcebergResidualExpr thrift = result.getExpr();
            Assertions.assertNotNull(thrift);
            List<TIcebergResidualNode> nodes = thrift.getNodes();
            // Pre-order: AND, LT_EQ(id, 2), OR, IN(s, [a,b]), IS_NULL(l)
            Assertions.assertEquals(5, nodes.size());
            Assertions.assertEquals(TIcebergResidualOp.AND, nodes.get(0).getOp());
            Assertions.assertEquals(2, nodes.get(0).getNumChildren());
            Assertions.assertEquals(TIcebergResidualOp.LT_EQ, nodes.get(1).getOp());
            Assertions.assertEquals(1, nodes.get(1).getFieldId());
            Assertions.assertEquals(2, nodes.get(1).getLiterals().get(0).getIntVal());
            Assertions.assertEquals(TIcebergResidualOp.OR, nodes.get(2).getOp());
            Assertions.assertEquals(TIcebergResidualOp.IN, nodes.get(3).getOp());
            Assertions.assertEquals(6, nodes.get(3).getFieldId());
            Assertions.assertEquals(2, nodes.get(3).getLiterals().size());
            Assertions.assertEquals(TIcebergResidualOp.IS_NULL, nodes.get(4).getOp());
            Assertions.assertEquals(2, nodes.get(4).getFieldId());
        }
    }

    @Test
    public void preservesDecimalComparisonBoundaries() {
        assertSingleLiteral(Expressions.lessThan("dec", "1.234"), TIcebergResidualLiteralType.DECIMAL, lit -> {
            Assertions.assertEquals("1.234", lit.getStringVal());
            Assertions.assertEquals(11, lit.getDecimalPrecision());
            Assertions.assertEquals(3, lit.getDecimalScale());
        });
        Assertions.assertThrows(DorisConnectorException.class, () -> IcebergResidualConverter.convert(
                Expressions.in("dec", "1.230", "2.00"), SCHEMA, "db.t"));
        Assertions.assertThrows(DorisConnectorException.class, () -> IcebergResidualConverter.convert(
                Expressions.lessThan("dec", "1E+80"), SCHEMA, "db.t"));
    }

    @Test
    public void convertsAllSupportedScalarLiteralTypes() {
        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        assertSingleLiteral(Expressions.equal("b", true), TIcebergResidualLiteralType.BOOLEAN,
                lit -> Assertions.assertTrue(lit.isBoolVal()));
        assertSingleLiteral(Expressions.equal("id", 42), TIcebergResidualLiteralType.INT,
                lit -> Assertions.assertEquals(42, lit.getIntVal()));
        assertSingleLiteral(Expressions.equal("l", 123456789012L), TIcebergResidualLiteralType.LONG,
                lit -> Assertions.assertEquals(123456789012L, lit.getLongVal()));
        assertSingleLiteral(Expressions.equal("f", 1.5f), TIcebergResidualLiteralType.FLOAT,
                lit -> Assertions.assertEquals(1.5d, lit.getDoubleVal()));
        assertSingleLiteral(Expressions.equal("d", 2.75d), TIcebergResidualLiteralType.DOUBLE,
                lit -> Assertions.assertEquals(2.75d, lit.getDoubleVal()));
        assertSingleLiteral(Expressions.equal("s", "hello"), TIcebergResidualLiteralType.STRING,
                lit -> Assertions.assertEquals("hello", lit.getStringVal()));
        assertSingleLiteral(Expressions.equal("bin", ByteBuffer.wrap(new byte[] {1, 2, 3})),
                TIcebergResidualLiteralType.BINARY,
                lit -> Assertions.assertArrayEquals(new byte[] {1, 2, 3}, lit.getBinaryVal()));
        assertSingleLiteral(Expressions.equal("dt", 19000), TIcebergResidualLiteralType.DATE,
                lit -> Assertions.assertEquals(19000, lit.getIntVal()));
        assertSingleLiteral(Expressions.equal("tm", 3600_000_000L), TIcebergResidualLiteralType.TIME,
                lit -> Assertions.assertEquals(3600_000_000L, lit.getLongVal()));
        assertSingleLiteral(Expressions.equal("ts", 1_700_000_000_000_000L), TIcebergResidualLiteralType.TIMESTAMP,
                lit -> Assertions.assertEquals(1_700_000_000_000_000L, lit.getLongVal()));
        assertSingleLiteral(Expressions.equal("tstz", 1_700_000_000_000_000L), TIcebergResidualLiteralType.TIMESTAMPTZ,
                lit -> Assertions.assertEquals(1_700_000_000_000_000L, lit.getLongVal()));
        assertSingleLiteral(Expressions.equal("dec", new BigDecimal("123.45")), TIcebergResidualLiteralType.DECIMAL,
                lit -> {
                    Assertions.assertEquals("123.45", lit.getStringVal());
                    Assertions.assertEquals(10, lit.getDecimalPrecision());
                    Assertions.assertEquals(2, lit.getDecimalScale());
                });
        assertSingleLiteral(Expressions.equal("u", uuid), TIcebergResidualLiteralType.UUID,
                lit -> Assertions.assertEquals(16, lit.getBinaryVal().length));
    }

    @Test
    public void rejectsUnsupportedOperationsTransformsNestedAndUnknownFields() {
        List<Expression> unsupported = List.of(
                Expressions.startsWith("s", "ab"),
                Expressions.notStartsWith("s", "ab"),
                Expressions.isNaN("d"),
                Expressions.notNaN("d"),
                Expressions.equal(Expressions.bucket("id", 4), 1),
                Expressions.equal("nested.child", 1),
                Expressions.equal("missing_col", 1));
        for (Expression expr : unsupported) {
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> IcebergResidualConverter.convert(expr, SCHEMA, "db.t"));
            Assertions.assertTrue(failure.getMessage().contains("db.t"), failure.getMessage());
        }
    }

    private static void assertSingleLiteral(Expression expr, TIcebergResidualLiteralType expectedType,
            java.util.function.Consumer<TIcebergResidualLiteral> verifier) {
        IcebergResidualConverter.ConversionResult result =
                IcebergResidualConverter.convert(expr, SCHEMA, "db.t");
        Assertions.assertNotNull(result.getExpr());
        TIcebergResidualLiteral lit = result.getExpr().getNodes().get(0).getLiterals().get(0);
        Assertions.assertEquals(expectedType, lit.getType());
        verifier.accept(lit);
    }
}
