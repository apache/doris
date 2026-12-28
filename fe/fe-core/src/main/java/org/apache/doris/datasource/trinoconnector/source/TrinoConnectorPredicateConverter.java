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

package org.apache.doris.datasource.trinoconnector.source;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.CompoundPredicate;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.DecimalLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.InPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.IsNullPredicate;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.NullLiteral;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.thrift.TExprOpcode;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.airlift.slice.Slices;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Constraint;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Calendar;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;


public class TrinoConnectorPredicateConverter {
    private static final String GMT = "GMT";
    private final Map<String, ColumnHandle> trinoConnectorColumnHandleMap;

    private final Map<String, ColumnMetadata> trinoConnectorColumnMetadataMap;

    public TrinoConnectorPredicateConverter(Map<String, ColumnHandle> columnHandleMap,
            Map<String, ColumnMetadata> columnMetadataMap) {
        this.trinoConnectorColumnHandleMap = columnHandleMap;
        this.trinoConnectorColumnMetadataMap = columnMetadataMap;
    }

    public TupleDomain<ColumnHandle> convertExprToTrinoTupleDomain(Expr predicate) throws AnalysisException {
        if (predicate instanceof CompoundPredicate) {
            return compoundPredicateConverter((CompoundPredicate) predicate);
        }
        // A cast can change both comparison results and nullability, including TRY_CAST.
        if (predicate.contains(expr -> expr instanceof CastExpr)) {
            throw new AnalysisException("Do not push down Trino predicates containing CAST.");
        }
        if (predicate instanceof InPredicate) {
            return inPredicateConverter((InPredicate) predicate);
        } else if (predicate instanceof BinaryPredicate) {
            return binaryPredicateConverter((BinaryPredicate) predicate);
        } else if (predicate instanceof IsNullPredicate) {
            return isNullPredicateConverter((IsNullPredicate) predicate);
        } else {
            throw new AnalysisException("Do not support convert predicate: [" + predicate + "].");
        }
    }

    // Only independent equalities can be used to recover Hive partition pruning after fallback.
    // getConjuncts splits AND only. Never extract an arm of OR or remove a cast.
    Constraint hivePartitionConstraint(List<Expr> conjuncts, List<?> partitionColumns,
            Map<?, ?> projection, boolean glue, boolean assumeCanonicalKeys, Locale formatLocale)
            throws ReflectiveOperationException {
        Set<ColumnHandle> predicateOnly = new HashSet<>();
        TupleDomain<ColumnHandle> partitions = TupleDomain.all();
        for (Expr conjunct : conjuncts) {
            for (Expr term : conjunct.getConjuncts()) {
                if (!(term instanceof BinaryPredicate) || term.getOpcode() != TExprOpcode.EQ
                        || !(term.getChild(0) instanceof SlotRef) || !(term.getChild(1) instanceof LiteralExpr)) {
                    continue;
                }
                String name = ((SlotRef) term.getChild(0)).getColumnName();
                ColumnHandle column = trinoConnectorColumnHandleMap.get(name);
                if (!partitionColumns.contains(column)) {
                    continue;
                }
                Type type = trinoConnectorColumnMetadataMap.get(name).getType();
                LiteralExpr literal = (LiteralExpr) term.getChild(1);
                if (!isExactPartitionLiteral(type, literal)) {
                    continue;
                }
                try {
                    partitions = partitions.intersect(binaryPredicateConverter((BinaryPredicate) term));
                    if (requiresParsedDate(projection, column, literal, formatLocale)
                            || (glue && !canUseGlueExpression(name, literal, assumeCanonicalKeys))) {
                        predicateOnly.add(column);
                    }
                } catch (AnalysisException e) {
                    // An inexact decimal must stay local even if another partition key is usable.
                    continue;
                }
            }
        }
        if (predicateOnly.isEmpty() || partitions.isNone()) {
            return new Constraint(partitions);
        }
        // Hive can still prune materialized partitions after projection or Glue lookup.
        // The SPI requires the predicate to check at least the entire summary.
        TupleDomain<ColumnHandle> summary = partitions.filter((column, domain) -> !predicateOnly.contains(column));
        return new Constraint(summary, partitions.asPredicate(), partitions.getDomains().get().keySet());
    }

    private static boolean requiresParsedDate(Map<?, ?> projection, ColumnHandle column, LiteralExpr literal,
            Locale formatLocale) throws ReflectiveOperationException {
        if (projection.isEmpty() || !(literal instanceof DateLiteral)) {
            return false;
        }
        // The metastore property key uses the physical spelling, even when the SQL name is lower case.
        String prefix = "projection." + column.getClass().getMethod("getName").invoke(column) + ".";
        if (!"date".equalsIgnoreCase((String) projection.get(prefix + "type"))) {
            return false;
        }
        // DateProjection compares instants before it formats partition names. Keep ISO dates in
        // the summary to prune before the Cartesian product. Check reformatted dates, dates before
        // the Gregorian cutover and sub-day negative instants only after parsing the partition name.
        LocalDate date = ((DateLiteral) literal).getTimeFormatter().toLocalDate();
        String unit = (String) projection.get(prefix + "interval.unit");
        // Trino 435 uses the JVM FORMAT locale. In a Buddhist calendar 2024 formats as 2567.
        return !"yyyy-MM-dd".equals(projection.get(prefix + "format"))
                || !"gregory".equals(Calendar.getInstance(formatLocale).getCalendarType())
                || date.isBefore(LocalDate.of(1582, 10, 15))
                || (date.getYear() < 1970 && unit != null && !"days".equalsIgnoreCase(unit));
    }

    private static boolean canUseGlueExpression(String name, LiteralExpr literal, boolean assumeCanonicalKeys) {
        // GlueExpressionUtil in Trino 435 skips dates, and non-strings unless canonical keys are enabled.
        if (literal instanceof DateLiteral || (!assumeCanonicalKeys && !(literal instanceof StringLiteral))) {
            return true;
        }
        if (literal instanceof BoolLiteral || !name.matches("[a-zA-Z_][a-zA-Z_0-9]*")) {
            return false;
        }
        // Glue GetPartitions limits the character set. Trino wraps strings without escaping them.
        return !(literal instanceof StringLiteral) || literal.getStringValue().codePoints().allMatch(c ->
                c == '\r' || c == '\n' || c == '\t' || (c >= 0x20 && c != '\'' && c != '\\'
                        && (c < 0xD800 || c > 0xDFFF) && c != 0xFFFE && c != 0xFFFF));
    }

    private static boolean isExactPartitionLiteral(Type type, LiteralExpr literal) {
        // Do not coerce strings to numbers or recover floating-point, padded CHAR or timestamp bounds.
        if (type instanceof TinyintType || type instanceof SmallintType
                || type instanceof IntegerType || type instanceof BigintType) {
            return literal instanceof IntLiteral;
        }
        return (type instanceof VarcharType && literal instanceof StringLiteral)
                || (type instanceof BooleanType && literal instanceof BoolLiteral)
                || (type instanceof DecimalType && literal instanceof DecimalLiteral)
                || (type instanceof DateType && literal instanceof DateLiteral
                        && (literal.getType().isDate() || literal.getType().isDateV2()));
    }

    private TupleDomain<ColumnHandle> compoundPredicateConverter(CompoundPredicate compoundPredicate)
            throws AnalysisException {
        switch (compoundPredicate.getOp()) {
            case AND: {
                // Propagate a failed child so the scan can discard the whole constraint.
                return convertExprToTrinoTupleDomain(compoundPredicate.getChild(0))
                        .intersect(convertExprToTrinoTupleDomain(compoundPredicate.getChild(1)));
            }
            case OR: {
                TupleDomain<ColumnHandle> left = convertExprToTrinoTupleDomain(compoundPredicate.getChild(0));
                TupleDomain<ColumnHandle> right = convertExprToTrinoTupleDomain(compoundPredicate.getChild(1));
                return TupleDomain.columnWiseUnion(left, right);
            }
            case NOT:
            default:
                throw new AnalysisException("Do not support convert compound predicate [" + compoundPredicate.getOp()
                        + "] to TupleDomain.");
        }
    }

    private TupleDomain<ColumnHandle> inPredicateConverter(InPredicate predicate) throws AnalysisException {
        // Make sure the col slot is always first
        SlotRef slotRef = convertExprToSlotRef(predicate.getChild(0));
        if (slotRef == null) {
            throw new AnalysisException("slotRef is null in inPredicateConverter.");
        }
        String colName = slotRef.getColumnName();
        Type type = trinoConnectorColumnMetadataMap.get(colName).getType();
        List<Range> ranges = Lists.newArrayList();
        for (int i = 1; i < predicate.getChildren().size(); i++) {
            LiteralExpr literalExpr = convertExprToLiteral(predicate.getChild(i));
            if (literalExpr == null) {
                throw new AnalysisException("literalExpr of InPredicate's children is null in inPredicateConverter.");
            }
            ranges.add(Range.equal(type, convertLiteralToDomainValues(type, literalExpr)));
        }

        Domain domain = predicate.isNotIn()
                ? Domain.create(ValueSet.all(type).subtract(ValueSet.ofRanges(ranges)), false)
                : Domain.create(ValueSet.ofRanges(ranges), false);
        TupleDomain<ColumnHandle> tupleDomain = TupleDomain.withColumnDomains(
                ImmutableMap.of(trinoConnectorColumnHandleMap.get(colName), domain));
        return tupleDomain;
    }

    private TupleDomain<ColumnHandle> binaryPredicateConverter(BinaryPredicate predicate) throws AnalysisException {
        // Make sure the col slot is always first
        SlotRef slotRef = convertExprToSlotRef(predicate.getChild(0));
        if (slotRef == null) {
            throw new AnalysisException("slotRef is null in binaryPredicateConverter.");
        }
        LiteralExpr literalExpr = convertExprToLiteral(predicate.getChild(1));
        if (literalExpr == null) {
            throw new AnalysisException("literalExpr of BinaryPredicate's child is null in binaryPredicateConverter.");
        }

        String colName = slotRef.getColumnName();
        Type type = trinoConnectorColumnMetadataMap.get(colName).getType();
        Domain domain = null;
        TExprOpcode opcode = predicate.getOpcode();
        // Trino pads CHAR with spaces for ordering. Doris compares the materialized bytes.
        if (type instanceof CharType && (opcode == TExprOpcode.LT || opcode == TExprOpcode.LE
                || opcode == TExprOpcode.GT || opcode == TExprOpcode.GE)) {
            throw new AnalysisException("CHAR ordering differs from Doris");
        }
        switch (opcode) {
            case EQ:
                domain = Domain.create(ValueSet.ofRanges(Range.equal(type,
                        convertLiteralToDomainValues(type, literalExpr))), false);
                break;
            case EQ_FOR_NULL: {
                if (literalExpr instanceof NullLiteral) {
                    domain = Domain.onlyNull(type);
                } else {
                    domain = Domain.create(ValueSet.ofRanges(Range.equal(type,
                            convertLiteralToDomainValues(type, literalExpr))), false);
                }
                break;
            }
            case NE:
                domain = Domain.create(ValueSet.all(type).subtract(ValueSet.ofRanges(Range.equal(type,
                        convertLiteralToDomainValues(type, literalExpr)))), false);
                break;
            case LT:
                domain = Domain.create(ValueSet.ofRanges(Range.lessThan(type,
                        convertLiteralToDomainValues(type, literalExpr))), false);
                break;
            case LE:
                domain = Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(type,
                        convertLiteralToDomainValues(type, literalExpr))), false);
                break;
            case GT:
                domain = Domain.create(ValueSet.ofRanges(Range.greaterThan(type,
                        convertLiteralToDomainValues(type, literalExpr))), false);
                break;
            case GE:
                domain = Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type,
                        convertLiteralToDomainValues(type, literalExpr))), false);
                break;
            case INVALID_OPCODE:
            default:
                throw new AnalysisException("Do not support opcode [" + opcode + "] in binaryPredicateConverter.");
        }
        return TupleDomain.withColumnDomains(ImmutableMap.of(trinoConnectorColumnHandleMap.get(colName), domain));
    }

    private TupleDomain<ColumnHandle> isNullPredicateConverter(IsNullPredicate predicate) throws AnalysisException {
        Objects.requireNonNull(predicate.getChild(0), "The first child of IsNullPredicate is null.");
        SlotRef slotRef = convertExprToSlotRef(predicate.getChild(0));
        if (slotRef == null) {
            throw new AnalysisException("slotRef is null in IsNullPredicate.");
        }
        String colName = slotRef.getColumnName();
        Type type = trinoConnectorColumnMetadataMap.get(colName).getType();
        if (predicate.isNotNull()) {
            return TupleDomain.withColumnDomains(
                    ImmutableMap.of(trinoConnectorColumnHandleMap.get(colName), Domain.notNull(type)));
        }
        return TupleDomain.withColumnDomains(
                ImmutableMap.of(trinoConnectorColumnHandleMap.get(colName), Domain.onlyNull(type)));
    }

    /* Since different Trino types have different data formats stored in their Range,
       we need to convert the data format stored in Doris's LiteralExpr to the corresponding Java data type
       which can be recognized by the Trino Type Range.
       The correspondence between different Trino types and the Java data types stored in their Range is as follows:

        Trino Type                               Java Type

        BooleanType                              boolean
        TinyintType                              long
        SmallintType                             long
        IntegerType                              long
        BigintType                               long
        RealType                                 long
        ShortDecimalType                         long
        LongDecimalType                          io.trino.spi.type.Int128
        CharType                                 io.airlift.slice.Slice
        VarbinaryType                            io.airlift.slice.Slice
        VarcharType                              io.airlift.slice.Slice
        DateType                                 long
        DoubleType                               double
        TimeType                                 long
        ShortTimestampType                       long
        LongTimestampType                        io.trino.spi.type.LongTimestamp
        ShortTimestampWithTimeZoneType           long
        LongTimestampWithTimeZoneType            io.trino.spi.type.LongTimestampWithTimeZone
        ArrayType                                io.trino.spi.block.Block
        MapType                                  io.trino.spi.block.SqlMap
        RowType                                  io.trino.spi.block.SqlRow*/
    private Object convertLiteralToDomainValues(Type type, LiteralExpr literalExpr)
            throws AnalysisException {
        switch (type.getClass().getSimpleName()) {
            case "BooleanType":
                return literalExpr.getRealValue();
            case "TinyintType":
            case "SmallintType":
            case "IntegerType":
            case "BigintType":
                return literalExpr.getLongValue();
            case "RealType":
                return (long) Float.floatToIntBits((float) literalExpr.getDoubleValue());
            case "DoubleType":
                return literalExpr.getDoubleValue();
            case "ShortDecimalType":
            case "LongDecimalType": {
                DecimalType decimal = (DecimalType) type;
                BigDecimal value = (BigDecimal) literalExpr.getRealValue();
                // Trino stores an integer in units of the column scale. Never round the bound.
                BigDecimal scaled = value.movePointRight(decimal.getScale());
                try {
                    return decimal.isShort() ? scaled.longValueExact() : Int128.valueOf(scaled.toBigIntegerExact());
                } catch (ArithmeticException e) {
                    throw new AnalysisException("Inexact Trino decimal bound", e);
                }
            }
            case "CharType":
            case "VarbinaryType":
            case "VarcharType":
                if (!literalExpr.getType().isStringType()) {
                    throw new AnalysisException("Do not convert non-string literal to Trino string domain: ["
                            + literalExpr + "].");
                }
                return Slices.utf8Slice(literalExpr.getStringValue());
            case "DateType":
                // Match TrinoConnectorColumnValue.getDate(). Doris daynr differs in January and February of year 0.
                return ((DateLiteral) literalExpr).getTimeFormatter().toLocalDate().toEpochDay();
            case "ShortTimestampType": {
                DateLiteral dateLiteral = (DateLiteral) literalExpr;
                // unixTimestamp already includes milliseconds; only add the sub-millisecond remainder.
                return dateLiteral.getUnixTimestampWithMicroseconds(TimeZone.getTimeZone(GMT));
            }
            case "LongTimestampType":
                // All long timestamps without a time zone are finer than Doris microseconds.
                throw new AnalysisException("Timestamp precision exceeds Doris precision");
            case "LongTimestampWithTimeZoneType": {
                if (((TimestampWithTimeZoneType) type).getPrecision() > 6) {
                    throw new AnalysisException("Timestamp precision exceeds Doris precision");
                }
                DateLiteral dateLiteral = (DateLiteral) literalExpr;
                // TIMESTAMPTZ literals store UTC components, independent of the session timezone.
                TimeZone zone = dateLiteral.getType().isTimeStampTz()
                        ? TimeZone.getTimeZone(GMT) : TimeUtils.getTimeZone();
                long epochMillis = dateLiteral.unixTimestamp(zone);
                int picosOfMilli = (int) (dateLiteral.getMicrosecond() % 1000) * 1000000;
                TimeZoneKey timeZoneKey = TimeZoneKey.getTimeZoneKey(zone.toZoneId().toString());
                return LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, picosOfMilli, timeZoneKey);
            }
            case "ShortTimestampWithTimeZoneType": {
                DateLiteral dateLiteral = (DateLiteral) literalExpr;
                // Rounding a range endpoint down could discard matching source rows.
                if (dateLiteral.getMicrosecond() % 1000 != 0) {
                    throw new AnalysisException(
                            "Cannot push down sub-millisecond timestamp to a short timestamp domain");
                }
                TimeZone zone = dateLiteral.getType().isTimeStampTz()
                        ? TimeZone.getTimeZone(GMT) : TimeUtils.getTimeZone();
                return io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone(
                        dateLiteral.unixTimestamp(zone), TimeZoneKey.getTimeZoneKey(zone.toZoneId().toString()));
            }
            case "TimeType":
            case "ArrayType":
            case "MapType":
            case "RowType":
            default:
                throw new AnalysisException("Do not support convert trino type [" + type.getClass().getSimpleName()
                        + "] to domain values.");
        }
    }

    private SlotRef convertExprToSlotRef(Expr expr) {
        if (expr instanceof SlotRef) {
            return (SlotRef) expr;
        }
        return null;
    }

    private LiteralExpr convertExprToLiteral(Expr expr) {
        if (expr instanceof LiteralExpr) {
            return (LiteralExpr) expr;
        }
        return null;
    }
}
