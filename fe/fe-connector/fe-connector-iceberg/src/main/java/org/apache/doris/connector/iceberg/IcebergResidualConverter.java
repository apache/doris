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
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.BoundReference;
import org.apache.iceberg.expressions.BoundTerm;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Converts a server-planned Iceberg {@link Expression} residual into the per-file Thrift
 * {@link TIcebergResidualExpr} representation consumed by BE {@code IcebergTableReader}.
 *
 * <p>Unsupported operations, unresolved transforms, nested columns, and unknown fields fail loud
 * rather than dropping predicates so server-side row policies can never be silently bypassed.</p>
 */
final class IcebergResidualConverter {

    private IcebergResidualConverter() {}

    static final class ConversionResult {
        enum Kind {
            ALWAYS_TRUE,
            ALWAYS_FALSE,
            EXPR
        }

        private static final ConversionResult TRUE_RESULT = new ConversionResult(Kind.ALWAYS_TRUE, null);
        private static final ConversionResult FALSE_RESULT = new ConversionResult(Kind.ALWAYS_FALSE, null);

        private final Kind kind;
        private final TIcebergResidualExpr expr;

        private ConversionResult(Kind kind, TIcebergResidualExpr expr) {
            this.kind = kind;
            this.expr = expr;
        }

        static ConversionResult alwaysTrue() {
            return TRUE_RESULT;
        }

        static ConversionResult alwaysFalse() {
            return FALSE_RESULT;
        }

        static ConversionResult of(TIcebergResidualExpr expr) {
            return new ConversionResult(Kind.EXPR, expr);
        }

        boolean isAlwaysTrue() {
            return kind == Kind.ALWAYS_TRUE;
        }

        boolean isAlwaysFalse() {
            return kind == Kind.ALWAYS_FALSE;
        }

        TIcebergResidualExpr getExpr() {
            return expr;
        }
    }

    static ConversionResult convert(Expression residual, Schema scanSchema, String tableName) {
        if (residual == null || residual.op() == Expression.Operation.TRUE) {
            return ConversionResult.alwaysTrue();
        }
        if (residual.op() == Expression.Operation.FALSE) {
            return ConversionResult.alwaysFalse();
        }
        Expression rewritten = Expressions.rewriteNot(residual);
        if (rewritten.op() == Expression.Operation.TRUE) {
            return ConversionResult.alwaysTrue();
        }
        if (rewritten.op() == Expression.Operation.FALSE) {
            return ConversionResult.alwaysFalse();
        }
        List<TIcebergResidualNode> nodes = new ArrayList<>();
        encode(rewritten, scanSchema, tableName, residual, nodes);
        if (nodes.size() == 1) {
            TIcebergResidualOp rootOp = nodes.get(0).getOp();
            if (rootOp == TIcebergResidualOp.ALWAYS_TRUE) {
                return ConversionResult.alwaysTrue();
            }
            if (rootOp == TIcebergResidualOp.ALWAYS_FALSE) {
                return ConversionResult.alwaysFalse();
            }
        }
        TIcebergResidualExpr expr = new TIcebergResidualExpr();
        expr.setNodes(nodes);
        return ConversionResult.of(expr);
    }

    private static void encode(Expression expr, Schema scanSchema, String tableName,
            Expression originalResidual, List<TIcebergResidualNode> out) {
        switch (expr.op()) {
            case TRUE: {
                TIcebergResidualNode node = new TIcebergResidualNode();
                node.setOp(TIcebergResidualOp.ALWAYS_TRUE);
                node.setNumChildren(0);
                out.add(node);
                return;
            }
            case FALSE: {
                TIcebergResidualNode node = new TIcebergResidualNode();
                node.setOp(TIcebergResidualOp.ALWAYS_FALSE);
                node.setNumChildren(0);
                out.add(node);
                return;
            }
            case AND: {
                And and = (And) expr;
                TIcebergResidualNode node = new TIcebergResidualNode();
                node.setOp(TIcebergResidualOp.AND);
                node.setNumChildren(2);
                out.add(node);
                encode(and.left(), scanSchema, tableName, originalResidual, out);
                encode(and.right(), scanSchema, tableName, originalResidual, out);
                return;
            }
            case OR: {
                Or or = (Or) expr;
                TIcebergResidualNode node = new TIcebergResidualNode();
                node.setOp(TIcebergResidualOp.OR);
                node.setNumChildren(2);
                out.add(node);
                encode(or.left(), scanSchema, tableName, originalResidual, out);
                encode(or.right(), scanSchema, tableName, originalResidual, out);
                return;
            }
            case NOT: {
                Not not = (Not) expr;
                TIcebergResidualNode node = new TIcebergResidualNode();
                node.setOp(TIcebergResidualOp.NOT);
                node.setNumChildren(1);
                out.add(node);
                encode(not.child(), scanSchema, tableName, originalResidual, out);
                return;
            }
            default:
                break;
        }

        Expression boundExpr = expr;
        if (expr instanceof UnboundPredicate<?>) {
            try {
                boundExpr = ((UnboundPredicate<?>) expr).bind(scanSchema.asStruct(), true);
            } catch (RuntimeException e) {
                throw unsupported(tableName, originalResidual,
                        "failed to bind predicate against pinned schema: " + e.getMessage(), e);
            }
            if (boundExpr.op() == Expression.Operation.TRUE || boundExpr.op() == Expression.Operation.FALSE) {
                encode(boundExpr, scanSchema, tableName, originalResidual, out);
                return;
            }
        }
        if (!(boundExpr instanceof BoundPredicate<?>)) {
            throw unsupported(tableName, originalResidual,
                    "unsupported expression node " + expr.getClass().getSimpleName(), null);
        }

        BoundPredicate<?> predicate = (BoundPredicate<?>) boundExpr;
        BoundTerm<?> term = predicate.term();
        if (!(term instanceof BoundReference<?>)) {
            throw unsupported(tableName, originalResidual,
                    "unsupported non-column residual term " + term, null);
        }
        Types.NestedField field = ((BoundReference<?>) term).field();
        // First version restricts residuals to top-level scalar columns.
        if (scanSchema.asStruct().field(field.fieldId()) == null) {
            throw unsupported(tableName, originalResidual,
                    "nested or unknown residual field " + field.name() + " (id=" + field.fieldId() + ")", null);
        }

        TIcebergResidualOp op = mapLeafOp(predicate.op(), tableName, originalResidual);
        TIcebergResidualNode node = new TIcebergResidualNode();
        node.setOp(op);
        node.setFieldId(field.fieldId());
        node.setNumChildren(0);

        if (predicate.isUnaryPredicate()) {
            out.add(node);
            return;
        }
        if (predicate.isLiteralPredicate()) {
            Literal<?> literal = predicate.asLiteralPredicate().literal();
            List<TIcebergResidualLiteral> lits = new ArrayList<>(1);
            lits.add(convertLiteral(literal.value(), field.type(), tableName, originalResidual));
            node.setLiterals(lits);
            out.add(node);
            return;
        }
        if (predicate.isSetPredicate()) {
            Set<?> values = predicate.asSetPredicate().literalSet();
            List<TIcebergResidualLiteral> lits = new ArrayList<>(values.size());
            for (Object value : values) {
                // Iceberg uses BigDecimal.equals for a bound set, unlike scalar comparison.
                // The native reader compares numerically, so require the column's exact scale.
                if (value instanceof BigDecimal && ((BigDecimal) value).scale()
                        != ((Types.DecimalType) field.type()).scale()) {
                    throw unsupported(tableName, originalResidual,
                            "decimal set literal scale differs from the column", null);
                }
                lits.add(convertLiteral(value, field.type(), tableName, originalResidual));
            }
            node.setLiterals(lits);
            out.add(node);
            return;
        }
        throw unsupported(tableName, originalResidual,
                "unsupported predicate shape " + predicate.getClass().getSimpleName(), null);
    }

    private static TIcebergResidualOp mapLeafOp(Expression.Operation op, String tableName,
            Expression originalResidual) {
        switch (op) {
            case IS_NULL:
                return TIcebergResidualOp.IS_NULL;
            case NOT_NULL:
                return TIcebergResidualOp.NOT_NULL;
            case EQ:
                return TIcebergResidualOp.EQ;
            case NOT_EQ:
                return TIcebergResidualOp.NOT_EQ;
            case LT:
                return TIcebergResidualOp.LT;
            case LT_EQ:
                return TIcebergResidualOp.LT_EQ;
            case GT:
                return TIcebergResidualOp.GT;
            case GT_EQ:
                return TIcebergResidualOp.GT_EQ;
            case IN:
                return TIcebergResidualOp.IN;
            case NOT_IN:
                return TIcebergResidualOp.NOT_IN;
            default:
                throw unsupported(tableName, originalResidual,
                        "unsupported residual operation " + op, null);
        }
    }

    private static TIcebergResidualLiteral convertLiteral(Object value, Type type, String tableName,
            Expression originalResidual) {
        if (value == null) {
            throw unsupported(tableName, originalResidual, "null literal value in predicate", null);
        }
        TIcebergResidualLiteral lit = new TIcebergResidualLiteral();
        switch (type.typeId()) {
            case BOOLEAN:
                lit.setType(TIcebergResidualLiteralType.BOOLEAN);
                lit.setBoolVal((Boolean) value);
                return lit;
            case INTEGER:
                lit.setType(TIcebergResidualLiteralType.INT);
                lit.setIntVal(((Number) value).intValue());
                return lit;
            case LONG:
                lit.setType(TIcebergResidualLiteralType.LONG);
                lit.setLongVal(((Number) value).longValue());
                return lit;
            case FLOAT:
                lit.setType(TIcebergResidualLiteralType.FLOAT);
                lit.setDoubleVal(((Number) value).floatValue());
                return lit;
            case DOUBLE:
                lit.setType(TIcebergResidualLiteralType.DOUBLE);
                lit.setDoubleVal(((Number) value).doubleValue());
                return lit;
            case STRING:
                lit.setType(TIcebergResidualLiteralType.STRING);
                lit.setStringVal(value.toString());
                return lit;
            case BINARY:
            case FIXED:
                lit.setType(TIcebergResidualLiteralType.BINARY);
                lit.setBinaryVal(toBytes(value, tableName, originalResidual));
                return lit;
            case UUID:
                lit.setType(TIcebergResidualLiteralType.UUID);
                lit.setBinaryVal(toUuidBytes(value, tableName, originalResidual));
                return lit;
            case DATE:
                lit.setType(TIcebergResidualLiteralType.DATE);
                lit.setIntVal(((Number) value).intValue());
                return lit;
            case TIME:
                lit.setType(TIcebergResidualLiteralType.TIME);
                lit.setLongVal(((Number) value).longValue());
                return lit;
            case TIMESTAMP: {
                Types.TimestampType tsType = (Types.TimestampType) type;
                lit.setType(tsType.shouldAdjustToUTC()
                        ? TIcebergResidualLiteralType.TIMESTAMPTZ
                        : TIcebergResidualLiteralType.TIMESTAMP);
                lit.setLongVal(((Number) value).longValue());
                return lit;
            }
            case DECIMAL: {
                Types.DecimalType decType = (Types.DecimalType) type;
                BigDecimal decimal = (BigDecimal) value;
                // Rounding the boundary to the column's scale changes both strict inequalities
                // and equality. Check the expanded size before formatting exponent notation.
                int scale = Math.max(decType.scale(), decimal.scale());
                long integerDigits = Math.max(decType.precision() - decType.scale(),
                        (long) decimal.precision() - decimal.scale());
                if (integerDigits + scale > 76) {
                    throw unsupported(tableName, originalResidual, "decimal exceeds Decimal256 precision", null);
                }
                lit.setType(TIcebergResidualLiteralType.DECIMAL);
                lit.setStringVal(decimal.toPlainString());
                lit.setDecimalPrecision((int) integerDigits + scale);
                lit.setDecimalScale(scale);
                return lit;
            }
            default:
                throw unsupported(tableName, originalResidual,
                        "unsupported residual literal type " + type, null);
        }
    }

    private static byte[] toBytes(Object value, String tableName, Expression originalResidual) {
        if (value instanceof ByteBuffer) {
            ByteBuffer dup = ((ByteBuffer) value).duplicate();
            byte[] bytes = new byte[dup.remaining()];
            dup.get(bytes);
            return bytes;
        }
        if (value instanceof byte[]) {
            return (byte[]) value;
        }
        throw unsupported(tableName, originalResidual,
                "unexpected binary literal class " + value.getClass().getName(), null);
    }

    private static byte[] toUuidBytes(Object value, String tableName, Expression originalResidual) {
        if (value instanceof UUID) {
            UUID uuid = (UUID) value;
            ByteBuffer buf = ByteBuffer.allocate(16);
            buf.putLong(uuid.getMostSignificantBits());
            buf.putLong(uuid.getLeastSignificantBits());
            return buf.array();
        }
        byte[] bytes = toBytes(value, tableName, originalResidual);
        if (bytes.length != 16) {
            throw unsupported(tableName, originalResidual,
                    "UUID literal must be 16 bytes, got " + bytes.length, null);
        }
        return bytes;
    }

    private static DorisConnectorException unsupported(String tableName, Expression residual,
            String detail, Throwable cause) {
        String message = "Unsupported Iceberg server-side scan residual for table " + tableName
                + " (" + detail + "): " + residual;
        return cause == null ? new DorisConnectorException(message) : new DorisConnectorException(message, cause);
    }
}
