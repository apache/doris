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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.rules.ConvertAggStateCast;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalExcept;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalIntersect;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.AggStateType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Move codec-only state casts to STATE or COMBINE before its bytes are written. */
public class PushDownAggStateCast extends OneRewriteRuleFactory {
    @Override
    public Rule build() {
        // The rewriter owns the rules for each boundary. Do not repeat its supported
        // nodes in this pattern: a missing node here can hide a valid producer path.
        return logicalProject(any())
                .when(project -> project.getProjects().stream().anyMatch(
                        expr -> expr.anyMatch(e -> e instanceof Cast
                                && ((Cast) e).getDataType() instanceof AggStateType)))
                .then(PushDownAggStateCast::rewrite)
                .toRule(RuleType.PUSH_DOWN_AGG_STATE_CAST);
    }

    private static Plan rewrite(LogicalProject<Plan> project) {
        StateCastRewriter rewriter = new StateCastRewriter(project.child());
        List<NamedExpression> projects = project.getProjects().stream()
                .map(expr -> (NamedExpression) rewriter.rewriteExpression(expr))
                .collect(ImmutableList.toImmutableList());
        Plan child = rewriter.rewrittenPlan();
        return child == project.child() ? null : project.withProjects(projects).withChildren(child);
    }

    private static class StateCastRewriter {
        private final Plan plan;
        private final Map<Slot, Expression> inputs = new HashMap<>();
        private final Map<Expression, NamedExpression> addedOutputs = new LinkedHashMap<>();
        private final Map<Expression, Alias> postAggregateOutputs = new LinkedHashMap<>();
        private final Map<Integer, StateCastRewriter> children = new HashMap<>();
        private StateCastRewriter normalizedSetOperation;

        StateCastRewriter(Plan plan) {
            this.plan = plan;
            List<NamedExpression> outputs = ImmutableList.of();
            if (plan instanceof LogicalAggregate) {
                outputs = ((LogicalAggregate<?>) plan).getOutputExpressions();
            } else if (plan instanceof LogicalProject && !((LogicalProject<?>) plan).isDistinct()) {
                outputs = ((LogicalProject<?>) plan).getProjects();
            } else if (plan instanceof LogicalOneRowRelation) {
                outputs = ((LogicalOneRowRelation) plan).getProjects();
            }
            for (NamedExpression output : outputs) {
                inputs.put(output.toSlot(), output instanceof Alias ? output.child(0) : output);
            }
        }

        private StateCastRewriter child(int index) {
            return children.computeIfAbsent(index, i -> new StateCastRewriter(plan.child(i)));
        }

        private Plan rewrittenPlan() {
            if (normalizedSetOperation != null) {
                return normalizedSetOperation.rewrittenPlan();
            }
            boolean childrenChanged = false;
            List<Plan> newChildren = new ArrayList<>(plan.children());
            for (Map.Entry<Integer, StateCastRewriter> entry : children.entrySet()) {
                Plan newChild = entry.getValue().rewrittenPlan();
                newChildren.set(entry.getKey(), newChild);
                childrenChanged |= newChild != plan.child(entry.getKey());
            }
            Plan rewritten = childrenChanged ? plan.withChildren(newChildren) : plan;
            if (addedOutputs.isEmpty()) {
                return rewritten;
            }
            if (rewritten instanceof LogicalUnion) {
                LogicalUnion union = expandVolatileRows((LogicalUnion) rewritten);
                // Add one codec cast per branch before CheckCast runs. Reuse the
                // UNION mapping for regular children and constant rows. The current
                // top-down job then visits the new child projects and their producers.
                // Keep every original output for consumers that still need its codec.
                return PushProjectThroughUnion.doPushProject(ImmutableList.<NamedExpression>builder()
                        .addAll(union.getOutput()).addAll(addedOutputs.values()).build(), union);
            }
            if (rewritten instanceof LogicalAggregate) {
                LogicalAggregate<?> aggregate = (LogicalAggregate<?>) rewritten;
                aggregate = aggregate.withAggOutput(ImmutableList.<NamedExpression>builder()
                        .addAll(aggregate.getOutputExpressions()).addAll(addedOutputs.values()).build());
                if (postAggregateOutputs.isEmpty()) {
                    return aggregate;
                }
                // The aggregate can already be normalized. Keep scalar NULL masks
                // in a project above it. Putting IF around ANY_VALUE in its output
                // would give the aggregate result slot IF's nullable type instead
                // of ANY_VALUE's type, and could omit the mask during translation.
                return new LogicalProject<>(ImmutableList.<NamedExpression>builder()
                        .addAll(aggregate.getOutput()).addAll(postAggregateOutputs.values()).build(), aggregate);
            }
            if (rewritten instanceof LogicalRepeat) {
                LogicalRepeat<?> repeat = (LogicalRepeat<?>) rewritten;
                // These are payload slots, not grouping keys. Keep the grouping
                // sets and their IDs unchanged. The aggregate masks a grouped
                // result with the original key's SQL NULL after ANY_VALUE.
                return repeat.withAggOutput(ImmutableList.<NamedExpression>builder()
                        .addAll(repeat.getOutputExpressions()).addAll(addedOutputs.values()).build());
            }
            // The old and new codec consumers must read the same volatile input.
            // For example, materialize random() once before building both AVG states.
            // The normal volatile-expression job runs after codec validation, too late
            // for a sink cast. Reuse its extraction here before returning the plan.
            AddProjectForVolatileExpression volatileRewriter = new AddProjectForVolatileExpression();
            if (rewritten instanceof LogicalOneRowRelation) {
                LogicalOneRowRelation row = (LogicalOneRowRelation) rewritten;
                return volatileRewriter.rewriteOneRowRelation(row.withProjects(ImmutableList.<NamedExpression>builder()
                        .addAll(row.getProjects()).addAll(addedOutputs.values()).build()));
            }
            LogicalProject<?> projection = (LogicalProject<?>) rewritten;
            List<NamedExpression> outputs = ImmutableList.<NamedExpression>builder()
                    .addAll(projection.getProjects()).addAll(addedOutputs.values()).build();
            return volatileRewriter.rewriteExpressions(projection, outputs)
                    .map(pair -> projection.withProjectsAndChild(pair.first, pair.second))
                    .orElseGet(() -> projection.withProjects(outputs));
        }

        private LogicalUnion expandVolatileRows(LogicalUnion union) {
            if (union.getConstantExprsList().stream().flatMap(List::stream)
                    .noneMatch(Expression::containsVolatileExpression)) {
                return union;
            }
            List<Plan> regularChildren = new ArrayList<>(union.children());
            List<List<SlotReference>> regularOutputs = new ArrayList<>(union.getRegularChildrenOutputs());
            List<List<NamedExpression>> constantRows = new ArrayList<>();
            for (List<NamedExpression> row : union.getConstantExprsList()) {
                if (row.stream().anyMatch(Expression::containsVolatileExpression)) {
                    // A constant-row list cannot reference a separate input project.
                    // Turn this row into a regular child so the same OneRow rewrite
                    // can share its volatile inputs across all codec consumers.
                    LogicalOneRowRelation child = new LogicalOneRowRelation(
                            StatementScopeIdGenerator.newRelationId(), row);
                    regularChildren.add(child);
                    regularOutputs.add(child.getOutput().stream().map(slot -> (SlotReference) slot)
                            .collect(ImmutableList.toImmutableList()));
                } else {
                    constantRows.add(row);
                }
            }
            return union.withChildrenAndConstExprsList(regularChildren, regularOutputs, constantRows);
        }

        Expression rewriteExpression(Expression expression) {
            return expression.rewriteUp(e -> {
                if (!(e instanceof Cast) || !(e.getDataType() instanceof AggStateType)) {
                    return e;
                }
                // Conditional casts now contain casts of their value slots. Visit
                // those new casts too; the original rewriteUp has already passed them.
                return ConvertAggStateCast.convert((Cast) e).rewriteUp(this::retargetSlot);
            });
        }

        private Expression retargetSlot(Expression expression) {
            if (!(expression instanceof Cast) || !(expression.getDataType() instanceof AggStateType)
                    || !(expression.child(0) instanceof Slot)
                    || !(expression.child(0).getDataType() instanceof AggStateType)) {
                return expression;
            }
            AggStateType source = (AggStateType) expression.child(0).getDataType();
            AggStateType target = (AggStateType) expression.getDataType();
            // Only move a codec change. Leave other casts at their original location.
            if (source.equals(target) || !source.hasSameAggregateSignature(target)) {
                return expression;
            }
            if (plan instanceof LogicalFilter || plan instanceof LogicalSort || plan instanceof LogicalLimit
                    || plan instanceof LogicalSubQueryAlias) {
                // JOIN children can still have subquery aliases at this stage. An
                // alias changes slot names and qualifiers, but keeps their ExprIds.
                return child(0).retargetSlot(expression);
            }
            if (plan instanceof LogicalJoin) {
                return retargetJoinSlot((Cast) expression);
            }
            if (plan instanceof LogicalSetOperation) {
                return retargetSetOperationSlot((Cast) expression);
            }
            if (plan instanceof LogicalApply) {
                LogicalApply<?, ?> apply = (LogicalApply<?, ?>) plan;
                if (apply.isScalar() && apply.isNeedAddSubOutputToProjects()
                        && apply.right().getOutputSet().contains(expression.child(0))) {
                    Cast inputCast = new Cast(expression.child(0), target);
                    Expression converted = child(1).retargetSlot(inputCast);
                    if (converted.equals(inputCast)) {
                        return expression;
                    }
                    Preconditions.checkState(converted instanceof Slot);
                    // Keep both codecs in the same scalar subquery. A second
                    // subquery could read another row or repeat a volatile input.
                    // All derived outputs become SQL NULL when it returns no rows.
                    return ((Slot) converted).withNullable(true);
                }
            }
            if (plan instanceof LogicalRepeat && plan.getOutputSet().contains(expression.child(0))) {
                Cast inputCast = new Cast(expression.child(0), target);
                Expression converted = child(0).retargetSlot(inputCast);
                if (converted.equals(inputCast)) {
                    return expression;
                }
                Preconditions.checkState(converted instanceof Slot);
                // Two grouping aliases can share one converted payload slot.
                return addedOutputs.computeIfAbsent(converted, ignored -> (Slot) converted).toSlot();
            }
            if ((plan instanceof LogicalGenerate || plan instanceof LogicalApply)
                    && plan.child(0).getOutputSet().contains(expression.child(0))) {
                // Both plans forward child 0 slots unchanged. Add the target state
                // to that child and keep the original slots for other consumers.
                // Generate still emits the same rows. For example,
                // EXPLODE_SPLIT('a,b', ',') emits two copies of each state. Apply keeps its
                // subquery and correlation inputs. Generated slots are not child
                // slots; their casts keep the normal compatibility checks.
                return child(0).retargetSlot(expression);
            }
            Expression input = inputs.get(expression.child(0));
            if (plan instanceof LogicalAggregate) {
                LogicalAggregate<?> aggregate = (LogicalAggregate<?>) plan;
                if (input instanceof Slot && aggregate.getGroupByExpressions().contains(input)
                        && !target.canUpgradeStoredStateFrom(source)) {
                    Cast inputCast = new Cast(input, target);
                    Expression converted = child(0).retargetSlot(inputCast);
                    if (converted.equals(inputCast)) {
                        return expression;
                    }
                    Preconditions.checkState(converted instanceof Slot);
                    // DISTINCT becomes an aggregate over its original output slots.
                    // Keep those keys: an older codec can merge distinct empty states.
                    // Each original group has one target value, including SQL NULL.
                    // ANY_VALUE carries it without adding or changing a grouping key.
                    // A legal forward stored cast can stay above the group. Do not
                    // move it: a newer producer can distinguish values that the old
                    // grouping key treats as equal.
                    Slot result = addedOutputs.computeIfAbsent(new AnyValue(converted), Alias::new).toSlot();
                    if (aggregate.getSourceRepeat().isPresent()) {
                        // GROUPING SETS ((s), ()) sets s to SQL NULL for the total.
                        // The extra payload passes through Repeat unchanged, so
                        // mask its result with the original key. This also keeps
                        // a real SQL NULL key NULL. Do not add a new grouping key:
                        // that would change GROUPING_ID and duplicate-set IDs.
                        Expression mask = new If(new IsNull(expression.child(0)), new NullLiteral(target), result);
                        return postAggregateOutputs.computeIfAbsent(mask, Alias::new).toSlot();
                    }
                    return result;
                }
                if (input instanceof UnionCombinator || input instanceof AnyValue) {
                    Cast inputCast = new Cast(input.child(0), target);
                    Expression converted = child(0).rewriteExpression(inputCast);
                    if (converted.equals(inputCast)) {
                        return expression;
                    }
                    // Both aggregates return their input state's codec. Change the
                    // raw STATE lineage and retain the aggregate. UNION still merges
                    // the rows. ANY_VALUE still selects a row and preserves SQL NULL.
                    // SubqueryToApply uses ANY_VALUE with COUNT to check scalar rows;
                    // keep that COUNT and its assertion unchanged.
                    return addedOutputs.computeIfAbsent(input.withChildren(converted), Alias::new).toSlot();
                }
                if (!(input instanceof CombineCombinator)) {
                    return expression;
                }
                Cast converted = ConvertAggStateCast.convert(new Cast(input, target));
                if (converted.child() == input) {
                    return expression;
                }
                // Keep the original output for other consumers. Equal target-codec
                // casts share a new producer, even in different conditional branches.
                return addedOutputs.computeIfAbsent(converted.child(), Alias::new).toSlot();
            }
            if (input == null || input.containsType(NoneMovableFunction.class)) {
                // A scan or DISTINCT is a boundary. Non-movable expressions must
                // stay at their original location. Volatile inputs are shared below.
                return expression;
            }
            Cast inputCast = new Cast(input, target);
            Expression converted = plan instanceof LogicalOneRowRelation
                    ? ConvertAggStateCast.convert(inputCast) : child(0).rewriteExpression(inputCast);
            if (converted.equals(inputCast)) {
                // A stored slot has no raw-input producer to retarget. Keep its cast
                // at the original level, where normal compatibility validation applies.
                return expression;
            }
            return addedOutputs.computeIfAbsent(converted, Alias::new).toSlot();
        }

        private Expression retargetSetOperationSlot(Cast cast) {
            LogicalSetOperation setOperation = (LogicalSetOperation) plan;
            if (setOperation.getQualifier() == Qualifier.DISTINCT) {
                if (((AggStateType) cast.getDataType()).canUpgradeStoredStateFrom(
                        (AggStateType) cast.child().getDataType())) {
                    return cast;
                }
                if (normalizedSetOperation == null) {
                    // All DISTINCT set operations compare the original states. Lower
                    // this boundary to joins/aggregation that already carry a separate
                    // target payload. Adding that payload to set keys would change which
                    // rows match when two codecs encode an empty state differently.
                    normalizedSetOperation = new StateCastRewriter(normalizeDistinctSetOperation(setOperation));
                }
                return normalizedSetOperation.retargetSlot(cast);
            }
            // Analysis rejects INTERSECT ALL and EXCEPT ALL. UNION ALL has no keys.
            Preconditions.checkState(setOperation instanceof LogicalUnion);
            LogicalUnion union = (LogicalUnion) setOperation;
            int index = union.getOutput().indexOf(cast.child());
            if (index < 0) {
                // A nested cast can refer to an output that this rewrite just added.
                // It is not an original UNION column. Leave it for normal validation.
                return cast;
            }
            for (List<NamedExpression> row : union.getConstantExprsList()) {
                Expression input = row.get(index);
                if (input.containsType(NoneMovableFunction.class)) {
                    return cast;
                }
            }
            // A stored-state branch keeps its cast and must still pass CheckCast.
            // Only a raw-input STATE or COMBINE producer can select an older codec.
            return addedOutputs.computeIfAbsent(cast, Alias::new).toSlot();
        }

        private Plan normalizeDistinctSetOperation(LogicalSetOperation setOperation) {
            if (setOperation instanceof LogicalUnion) {
                // Match BuildAggForUnion. The grouped-slot path adds ANY_VALUE(payload)
                // without changing the original UNION keys or evaluating a branch twice.
                return new LogicalAggregate<>(ImmutableList.copyOf(setOperation.getOutputs()),
                        setOperation.getOutputs(), true, Optional.empty(),
                        ((LogicalUnion) setOperation).withAllQualifier());
            }
            Preconditions.checkState(setOperation instanceof LogicalIntersect || setOperation instanceof LogicalExcept);
            List<SlotReference> keys = setOperation.getRegularChildrenOutputs().get(0);
            Plan rows = setOperation.child(0);
            JoinType joinType = setOperation instanceof LogicalIntersect
                    ? JoinType.LEFT_SEMI_JOIN : JoinType.LEFT_ANTI_JOIN;
            for (int i = 1; i < setOperation.arity(); i++) {
                List<Expression> conditions = new ArrayList<>();
                List<SlotReference> rightKeys = setOperation.getRegularChildrenOutputs().get(i);
                for (int column = 0; column < keys.size(); column++) {
                    // Set operations treat two SQL NULLs as equal. Ordinary equality
                    // would lose the NULL row in INTERSECT and retain it in EXCEPT.
                    conditions.add(new NullSafeEqual(keys.get(column), rightKeys.get(column)));
                }
                rows = new LogicalJoin<>(joinType, conditions, ImmutableList.of(),
                        new DistributeHint(DistributeType.NONE), Optional.empty(), rows, setOperation.child(i), null);
            }
            List<NamedExpression> outputs = new ArrayList<>();
            for (int i = 0; i < keys.size(); i++) {
                NamedExpression output = setOperation.getOutputs().get(i);
                outputs.add(new Alias(output.getExprId(), ImmutableList.of(keys.get(i)),
                        output.getName(), output.getQualifier(), false));
            }
            // Semi/anti joins keep left duplicates. Group on the original left keys
            // once to restore DISTINCT. For {1,1,NULL} EXCEPT {}, emit {1,NULL}.
            // Retarget only the left payload: right children supply comparison keys,
            // and may contain stored states that cannot produce the target codec.
            return new LogicalAggregate<>(ImmutableList.copyOf(keys), outputs, rows);
        }

        private Expression retargetJoinSlot(Cast cast) {
            LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) plan;
            for (int i = 0; i < join.arity(); i++) {
                for (Slot slot : join.child(i).getOutput()) {
                    if (!slot.equals(cast.child())) {
                        continue;
                    }
                    // Follow the slot into its owning child. Add a separate producer
                    // there, without changing join conditions or existing output slots.
                    Cast inputCast = new Cast(slot, cast.getDataType());
                    Expression converted = child(i).retargetSlot(inputCast);
                    if (converted.equals(inputCast)) {
                        return cast;
                    }
                    Preconditions.checkState(converted instanceof Slot);
                    // A right-side state of LEFT JOIN is SQL NULL when no row matches.
                    // Its new codec slot must receive the same null extension. Rebuilding
                    // STATE above JOIN would instead create a non-NULL empty state.
                    boolean nullExtended = i == 0 ? join.getJoinType().isLeftSideNullable()
                            : join.getJoinType().isRightSideNullable();
                    return ((Slot) converted).withNullable(converted.nullable() || nullExtended);
                }
            }
            return cast;
        }
    }
}
