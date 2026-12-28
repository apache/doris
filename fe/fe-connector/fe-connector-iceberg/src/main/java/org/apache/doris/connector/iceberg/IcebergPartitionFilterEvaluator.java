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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/** Owned by one scan's single-threaded file iterator. Only immutable indices leave the iterator. */
final class IcebergPartitionFilterEvaluator {
    private static final int MIN_DATE_DAYS = Math.toIntExact(LocalDate.of(1, 1, 1).toEpochDay());
    private static final int MAX_DATE_DAYS = Math.toIntExact(LocalDate.of(9999, 12, 31).toEpochDay());
    private static final long MIN_TIMESTAMP_MICROS =
            LocalDateTime.of(1, 1, 1, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000_000L;
    private static final long MAX_TIMESTAMP_MICROS =
            LocalDateTime.of(9999, 12, 31, 23, 59, 59).toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 999_999L;

    private final Schema schema;
    private final IcebergPredicateConverter converter;
    private final List<ConnectorExpression> conjuncts;
    private final Map<Integer, PartitionSpec> specs = new HashMap<>();
    private final Map<Integer, Map<Integer, Evaluator>> evaluators = new HashMap<>();
    private final Map<Integer, Map<Integer, Evaluator>> orcEvaluators = new HashMap<>();

    IcebergPartitionFilterEvaluator(Schema schema, ZoneId zone, ConnectorExpression filter) {
        this.schema = schema;
        this.converter = new IcebergPredicateConverter(schema, zone);
        this.conjuncts = filter instanceof ConnectorAnd
                ? ((ConnectorAnd) filter).getConjuncts() : Collections.singletonList(filter);
    }

    Set<Integer> enforced(DataFile file, Supplier<PartitionSpec> taskSpec) {
        // Iceberg hashes the full schema even on a task.spec() parser cache hit. Resolve the
        // historical binding once per spec ID within this scan, including specs with no proofs.
        PartitionSpec spec = specs.computeIfAbsent(file.specId(), id -> taskSpec.get());
        return enforced(spec, file.partition(), file.format());
    }

    Set<Integer> enforced(PartitionSpec spec, StructLike partition, FileFormat format) {
        if (spec.isUnpartitioned() || partition == null) {
            return Collections.emptySet();
        }
        boolean orc = format == FileFormat.ORC;
        Map<Integer, Evaluator> byIndex = (orc ? orcEvaluators : evaluators)
                .computeIfAbsent(spec.specId(), id -> prepare(spec, orc));
        Set<Integer> result = null;
        for (Map.Entry<Integer, Evaluator> entry : byIndex.entrySet()) {
            if (entry.getValue().eval(partition)) {
                if (result == null) {
                    result = new LinkedHashSet<>();
                }
                result.add(entry.getKey());
            }
        }
        return result == null ? Collections.emptySet() : Collections.unmodifiableSet(result);
    }

    private Map<Integer, Evaluator> prepare(PartitionSpec spec, boolean orc) {
        // Historical specs retain old names. Rebind by field ID only when source types agree.
        if (spec.fields().stream().anyMatch(field -> schema.findType(field.sourceId()) == null
                || !schema.findType(field.sourceId()).equals(spec.schema().findType(field.sourceId())))) {
            return Collections.emptyMap();
        }
        PartitionSpec bound = PartitionSpecParser.fromJson(schema, PartitionSpecParser.toJson(spec));
        Map<Integer, Evaluator> result = new LinkedHashMap<>();
        for (int index = 0; index < conjuncts.size(); index++) {
            Expression predicate = exactPredicate(spec, conjuncts.get(index), orc);
            if (predicate != null) {
                // Only a strict projection can prove every row matches. Bind it once per spec so
                // large IN lists are not transformed again for each file.
                Expression projected = Projections.strict(bound, true).project(predicate);
                if (projected.op() != Expression.Operation.FALSE) {
                    result.put(index, new Evaluator(bound.partitionType(), projected, true));
                }
            }
        }
        return result;
    }

    private Expression exactPredicate(PartitionSpec spec, ConnectorExpression expression, boolean orc) {
        ConnectorColumnRef column;
        if (expression instanceof ConnectorComparison) {
            ConnectorComparison comparison = (ConnectorComparison) expression;
            if (!(comparison.getLeft() instanceof ConnectorColumnRef)
                    || !(comparison.getRight() instanceof ConnectorLiteral)) {
                return null;
            }
            column = (ConnectorColumnRef) comparison.getLeft();
            ConnectorLiteral literal = (ConnectorLiteral) comparison.getRight();
            if (literal.isNull()) {
                return exactColumn(spec, column) && comparison.getOperator() == ConnectorComparison.Operator.EQ_FOR_NULL
                        ? Expressions.isNull(column.getColumnName()) : null;
            }
            if (!exactLiteral(column, literal)) {
                return null;
            }
        } else if (expression instanceof ConnectorIn) {
            ConnectorIn in = (ConnectorIn) expression;
            if (!(in.getValue() instanceof ConnectorColumnRef) || in.getInList().isEmpty()) {
                return null;
            }
            column = (ConnectorColumnRef) in.getValue();
            // NULL members and coercions need SQL three-valued semantics, not a pruning
            // approximation. For example, NOT IN (1, NULL) never evaluates to TRUE.
            if (in.getInList().stream().anyMatch(value -> !(value instanceof ConnectorLiteral)
                    || ((ConnectorLiteral) value).isNull()
                    || !exactLiteral(column, (ConnectorLiteral) value))) {
                return null;
            }
        } else if (expression instanceof ConnectorIsNull) {
            ConnectorIsNull isNull = (ConnectorIsNull) expression;
            if (!(isNull.getOperand() instanceof ConnectorColumnRef)) {
                return null;
            }
            column = (ConnectorColumnRef) isNull.getOperand();
            if (!exactColumn(spec, column)) {
                return null;
            }
            return isNull.isNegated() ? withNonNullDomain(spec, column, Expressions.notNull(column.getColumnName()))
                    : Expressions.isNull(column.getColumnName());
        } else {
            // SCAN conversion can widen AND, NOT and unsupported leaves. Such an expression
            // is useful for pruning but cannot prove the original row filter redundant.
            return null;
        }
        if (!exactColumn(spec, column)) {
            return null;
        }
        Types.NestedField source = schema.findField(column.getColumnName());
        // ORC decodes local timestamps through the session zone. A skipped DST hour can
        // satisfy Iceberg's civil-time bounds even though the decoded value cannot.
        if (orc && Types.TimestampType.withoutZone().equals(source.type())) {
            return null;
        }
        // Iceberg numeric truncate and its strict projection can overflow at signed minima,
        // for both partition values and predicate bounds. A TRUE residual alone cannot prove
        // these value filters redundant; keep them until wraparound can be excluded exactly.
        if ((source.type().typeId() == Type.TypeID.INTEGER || source.type().typeId() == Type.TypeID.LONG)
                && spec.fields().stream().anyMatch(field -> field.sourceId() == source.fieldId()
                        && field.transform().toString().startsWith("truncate["))) {
            return null;
        }
        List<Expression> converted = converter.convert(expression);
        if (converted.size() != 1) {
            return null;
        }
        // Iceberg's negated predicates may match NULL. SQL comparisons and IN/NOT IN with
        // non-NULL literals do not; retain that distinction in the proof, e.g. id != 1.
        return withNonNullDomain(spec, column, converted.get(0));
    }

    private Expression withNonNullDomain(PartitionSpec spec, ConnectorColumnRef column, Expression predicate) {
        String name = column.getColumnName();
        Expression domain = Expressions.notNull(name);
        Type type = schema.findType(name);
        // Iceberg permits years outside Doris's date/time range. A partition proof must also
        // guarantee representability, otherwise eliding a filter-only column hides a decode
        // error (or changes its NULL result), e.g. day(ts) in year 12000 and ts >= year 2000.
        if (type.typeId() == Type.TypeID.DATE) {
            domain = Expressions.and(domain, Expressions.and(
                    Expressions.greaterThanOrEqual(name, MIN_DATE_DAYS),
                    Expressions.lessThanOrEqual(name, MAX_DATE_DAYS)));
        } else if (type.typeId() == Type.TypeID.TIMESTAMP) {
            // Iceberg 1.12 may place a pre-epoch timestamp ending in .999999 in the
            // preceding time bucket. Only trust transformed buckets at or after the epoch.
            int id = schema.findField(name).fieldId();
            boolean transformed = spec.fields().stream().anyMatch(field -> field.sourceId() == id
                    && !field.transform().isIdentity());
            domain = Expressions.and(domain, Expressions.and(
                    Expressions.greaterThanOrEqual(name, transformed ? 0L : MIN_TIMESTAMP_MICROS),
                    Expressions.lessThanOrEqual(name, MAX_TIMESTAMP_MICROS)));
        }
        return Expressions.and(domain, predicate);
    }

    private boolean exactColumn(PartitionSpec spec, ConnectorColumnRef column) {
        Types.NestedField field = schema.findField(column.getColumnName());
        if (field == null || !schema.columns().contains(field)
                || spec.fields().stream().noneMatch(part -> part.sourceId() == field.fieldId())) {
            return false;
        }
        ConnectorType dorisType = column.getType();
        Type type = field.type();
        switch (type.typeId()) {
            case BOOLEAN:
                return "BOOLEAN".equals(dorisType.getTypeName());
            case INTEGER:
                return "INT".equals(dorisType.getTypeName());
            case LONG:
                return "BIGINT".equals(dorisType.getTypeName());
            case DATE:
                return "DATEV2".equals(dorisType.getTypeName());
            case TIMESTAMP:
                String expected = ((Types.TimestampType) type).shouldAdjustToUTC() ? "TIMESTAMPTZ" : "DATETIMEV2";
                return expected.equals(dorisType.getTypeName()) && dorisType.getScale() == 6;
            default:
                // Float/NaN ordering, decimals, string comparisons, precision loss and timezone
                // conversions need separate exactness proofs. Keep their row filters for now.
                return false;
        }
    }

    private boolean exactLiteral(ConnectorColumnRef column, ConnectorLiteral literal) {
        if ("DATETIMEV2".equals(column.getType().getTypeName())
                || "TIMESTAMPTZ".equals(column.getType().getTypeName())) {
            // A whole-second bound can have scale 0 while the source has scale 6. Both are
            // exact microsecond values; TIMESTAMPTZ literals carry UTC fields, not session time.
            return column.getType().getTypeName().equals(literal.getType().getTypeName())
                    && literal.getValue() instanceof LocalDateTime
                    && ((LocalDateTime) literal.getValue()).getNano() % 1000 == 0;
        }
        return column.getType().equals(literal.getType());
    }
}
