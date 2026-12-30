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

package org.apache.doris.datasource.connector.converter;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.util.ExpressionUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Engine-side (fe-core) production half of O5-2 (P6.3-T07b): extracts, from an analyzed DELETE/UPDATE/MERGE
 * plan, the conjuncts that reference <i>only the target table's own columns</i> and hands the connector a
 * neutral {@link ConnectorPredicate} for write-time optimistic conflict detection (via
 * {@code ConnectorTransaction.applyWriteConstraint}). It is the connector-agnostic generalization of legacy
 * {@code IcebergConflictDetectionFilterUtils}'s collection half: the {@code IcebergExternalTable} parameter
 * becomes a plain {@code long targetTableId}, the inline {@code $row_id}/metadata-column exclusion becomes an
 * injected {@link Predicate} (the row-level DML transform supplies the connector-specific predicate in T07c),
 * and the per-conjunct iceberg lowering moves to the connector — here each surviving conjunct is converted to
 * a neutral {@link ConnectorExpression} by {@link NereidsToConnectorExpressionConverter}.
 *
 * <p>Conjuncts the converter cannot represent are dropped: dropping a conjunct only ever <i>widens</i> the
 * resulting conflict-detection filter (more conservative, never missing a real concurrent-write conflict).
 * The wiring of the extracted predicate into {@code applyWriteConstraint} is done by the T07c command shell;
 * this class is independently unit-testable.</p>
 */
public final class WriteConstraintExtractor {

    private WriteConstraintExtractor() {
    }

    /**
     * Extracts physical target filters and target-only conjuncts of the MERGE match condition.
     * Complex plans retain the full-table conflict scope until target occurrence and join semantics can be proven.
     *
     * @param analyzedPlan the analyzed DELETE/UPDATE/MERGE plan (may be {@code null})
     * @param targetTableId the id of the target table whose own-column conjuncts are kept
     * @param exclusion a predicate marking slots to exclude (synthetic {@code $row_id} / metadata columns);
     *                  a conjunct referencing any excluded slot is dropped. May be {@code null} (no exclusion).
     * @return the neutral predicate over the target table's own columns, or empty when none survive
     */
    public static Optional<ConnectorPredicate> extract(Plan analyzedPlan, long targetTableId,
            Predicate<SlotReference> exclusion) {
        if (analyzedPlan == null) {
            return Optional.empty();
        }
        List<Expression> candidates = new ArrayList<>();
        Optional<LogicalCatalogRelation> scan = collectTargetConditions(analyzedPlan, targetTableId, candidates);
        if (!scan.isPresent()) {
            return Optional.empty();
        }
        Set<ExprId> targetSlots = scan.get().getOutputExprIdSet();
        List<ConnectorExpression> converted = new ArrayList<>();
        for (Expression conjunct : candidates) {
            if (!isExactPhysicalTargetPredicate(conjunct, targetTableId, exclusion)
                    || !conjunct.getInputSlots().stream().allMatch(slot -> targetSlots.contains(slot.getExprId()))) {
                continue;
            }
            ConnectorExpression neutral = NereidsToConnectorExpressionConverter.convertStrict(
                    conjunct.rewriteUp(WriteConstraintExtractor::normalizeTimestampLiteralCast));
            if (neutral != null) {
                converted.add(neutral);
            }
        }
        if (converted.isEmpty()) {
            return Optional.empty();
        }
        ConnectorExpression combined = converted.size() == 1 ? converted.get(0) : new ConnectorAnd(converted);
        return Optional.of(new ConnectorPredicate(combined));
    }

    private static Expression normalizeTimestampLiteralCast(Expression expression) {
        if (!(expression instanceof Cast)) {
            return expression;
        }
        Expression child = expression.child(0);
        boolean sameFamily = child instanceof DateTimeV2Literal && expression.getDataType() instanceof DateTimeV2Type
                || child instanceof TimestampTzLiteral && expression.getDataType() instanceof TimeStampTzType;
        if (sameFamily && child.getDataType().isInjectiveCastTo(expression.getDataType())) {
            // Capture precedes literal folding. Preserve the bound value and, for TIMESTAMPTZ, its UTC carrier.
            return ((Literal) child).checkedCastTo(expression.getDataType());
        }
        return expression;
    }

    /**
     * MergeUtils.buildMergeJoin places the target on the left. Only matched target rows can contribute
     * on that side of an inner or right outer join. A second target read can affect the source even
     * outside the match condition, so self-joins and unresolved CTE sources retain full validation.
     */
    private static Optional<LogicalCatalogRelation> collectTargetConditions(Plan plan, long targetTableId,
            List<Expression> candidates) {
        boolean seenJoin = false;
        while (!(plan instanceof LogicalCatalogRelation)) {
            if (plan instanceof LogicalJoin) {
                LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) plan;
                JoinType type = join.getJoinType();
                if (seenJoin || join.isMarkJoin() || (type != JoinType.INNER_JOIN && type != JoinType.RIGHT_OUTER_JOIN)
                        || join.right().anyMatch(node -> node instanceof LogicalCTEConsumer
                                || (node instanceof LogicalCatalogRelation
                                && ((LogicalCatalogRelation) node).getTable().getId() == targetTableId))) {
                    return Optional.empty();
                }
                seenJoin = true;
                // A filter above the join selects actions after matching. It cannot restrict the read.
                candidates.clear();
                join.getOnClauseCondition().ifPresent(on -> candidates.addAll(ExpressionUtils.extractConjunction(on)));
            } else if (plan instanceof LogicalFilter) {
                candidates.addAll(((LogicalFilter<?>) plan).getConjuncts());
            } else if (!(plan instanceof LogicalSink) && !(plan instanceof LogicalProject)
                    && !(plan instanceof LogicalCheckPolicy) && !(plan instanceof LogicalSubQueryAlias)) {
                return Optional.empty();
            }
            plan = plan.child(0);
        }
        LogicalCatalogRelation scan = (LogicalCatalogRelation) plan;
        return scan.getTable().getId() == targetTableId ? Optional.of(scan) : Optional.empty();
    }

    /**
     * Strict, whole-plan variant of {@link #extract} used by the connector's whole-file "metadata delete" fast
     * path (Spark/StarRocks-style {@code DELETE} that drops data files instead of writing delete files): it
     * returns the statement's complete predicate, or empty when completeness cannot be proven.
     *
     * <p>The two extractors deliberately differ. {@link #extract} drops anything it cannot represent, which only
     * ever <i>widens</i> a conflict-detection filter and is therefore safe there. Here a dropped conjunct would
     * widen the <i>delete</i> and drop whole data files that still hold live rows, so this variant bails out
     * instead of guessing whenever a conjunct is not provably part of the statement predicate — anything that
     * references another table (join / subquery), any conjunct whose Nereids form is outside the neutral matrix,
     * or any plan node that could restrict/reshape rows without appearing as a {@link LogicalFilter}.</p>
     *
     * <p>Every conjunct must be a physical target-table predicate. A conjunct is rejected — not silently
     * dropped — when it references a synthetic column: the exclusion list is name-based, and a name such as the
     * connector's {@code $partition_spec_id} can also be a legitimate user column, so provenance cannot be
     * proven here. A conjunct whose slot name differs from the physical column it came from is rejected too:
     * an alias/mask projection renames a slot while keeping its original column, and emitting the alias name
     * would target a different physical column.</p>
     *
     * @param analyzedPlan  the analyzed DELETE plan
     * @param targetTableId the id of the DELETE target table
     * @param exclusion     a predicate marking synthetic (non-statement) slots, may be {@code null}
     * @return the complete predicate — a {@code true} literal when the statement has no {@code WHERE} clause at
     *         all — or empty when it cannot be extracted exactly
     */
    public static Optional<ConnectorExpression> extractCompletePredicate(Plan analyzedPlan, long targetTableId,
            Predicate<SlotReference> exclusion) {
        if (analyzedPlan == null) {
            return Optional.empty();
        }
        List<Expression> targetConjuncts = new ArrayList<>();
        if (!collectCompletePredicate(analyzedPlan, targetTableId, exclusion, targetConjuncts)) {
            return Optional.empty();
        }
        if (targetConjuncts.isEmpty()) {
            // No WHERE clause at all: the statement deletes every row.
            return Optional.of(ConnectorLiteral.ofBoolean(true));
        }
        List<ConnectorExpression> converted = new ArrayList<>(targetConjuncts.size());
        for (Expression conjunct : targetConjuncts) {
            ConnectorExpression neutral = NereidsToConnectorExpressionConverter.convertStrict(conjunct);
            if (neutral == null) {
                return Optional.empty();
            }
            converted.add(neutral);
        }
        return Optional.of(converted.size() == 1 ? converted.get(0) : new ConnectorAnd(converted));
    }

    /**
     * Walks the analyzed plan along its single-input chain, collecting every statement conjunct, and returns
     * {@code false} as soon as the plan proves to be more than "target table → filter(s) → projection(s) → sink".
     * Only nodes that cannot change which rows of the target are produced are allowed; any branching node (a
     * join, set operation, ...) fails the walk, because its predicate would not be visible here.
     */
    private static boolean collectCompletePredicate(Plan plan, long targetTableId,
            Predicate<SlotReference> exclusion, List<Expression> output) {
        if (plan instanceof LogicalFilter) {
            for (Expression conjunct : ((LogicalFilter<?>) plan).getConjuncts()) {
                if (!isExactPhysicalTargetPredicate(conjunct, targetTableId, exclusion)) {
                    return false;
                }
                output.add(conjunct);
            }
        } else if (!(plan instanceof LogicalSink) && !(plan instanceof LogicalProject)
                && !(plan instanceof LogicalCheckPolicy) && !(plan instanceof LogicalSubQueryAlias)
                && !(plan instanceof LogicalCatalogRelation)) {
            return false;
        }

        List<Plan> children = plan.children();
        if (plan instanceof LogicalCatalogRelation) {
            return children.isEmpty() && ((LogicalCatalogRelation) plan).getTable().getId() == targetTableId;
        }
        if (children.size() != 1) {
            return false;
        }
        return collectCompletePredicate(children.get(0), targetTableId, exclusion, output);
    }

    /**
     * A conjunct that can be lowered to a physical predicate with no loss: target-only, and every slot still
     * carries the name of the column it was created from (no alias/mask rename).
     */
    private static boolean isExactPhysicalTargetPredicate(Expression predicate, long targetTableId,
            Predicate<SlotReference> exclusion) {
        if (!isTargetOnlyPredicate(predicate, targetTableId, exclusion)) {
            return false;
        }
        for (Slot slot : predicate.getInputSlots()) {
            SlotReference reference = (SlotReference) slot;
            Optional<Column> originalColumn = reference.getOriginalColumn();
            if (!originalColumn.isPresent() || !reference.getName().equals(originalColumn.get().getName())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isTargetOnlyPredicate(Expression predicate, long targetTableId,
            Predicate<SlotReference> exclusion) {
        if (predicate == null) {
            return false;
        }
        Set<Slot> slots = predicate.getInputSlots();
        if (slots.isEmpty()) {
            return false;
        }
        for (Slot slot : slots) {
            if (!(slot instanceof SlotReference)) {
                return false;
            }
            SlotReference slotReference = (SlotReference) slot;
            if (exclusion != null && exclusion.test(slotReference)) {
                return false;
            }
            Optional<TableIf> table = slotReference.getOriginalTable();
            if (!table.isPresent() || table.get().getId() != targetTableId) {
                return false;
            }
        }
        return true;
    }
}
