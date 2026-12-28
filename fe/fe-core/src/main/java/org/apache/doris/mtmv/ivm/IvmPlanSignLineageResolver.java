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

import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.mtmv.ivm.IvmPlanSignCanonicalExpr.Node;
import org.apache.doris.mtmv.ivm.IvmPlanSignCanonicalExpr.Value;
import org.apache.doris.mtmv.ivm.IvmPlanSignCanonicalExpr.ValueList;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MurmurHash3128;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.collect.ImmutableList;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Scope-aware unique-key lineage resolver that traces sink key slots down to base-table scan
 * columns and canonicalizes expressions into interned {@link IvmPlanSignCanonicalExpr.Node} DAGs.
 */
final class IvmPlanSignLineageResolver {

    private final Map<Node, Node> internPool = new HashMap<>();
    private final IdentityHashMap<Plan, Map<ExprId, Node>> slotCache = new IdentityHashMap<>();
    private final SlotLineageVisitor slotLineageVisitor = new SlotLineageVisitor();
    private boolean usedRowIdHash;

    boolean usedRowIdHash() {
        return usedRowIdHash;
    }

    Node resolveSlot(Plan plan, Slot slot) {
        return resolveSlot(plan, slot, Collections.emptyMap());
    }

    Node resolveExpr(Plan plan, Expression expression) {
        return resolveExpr(plan, expression, Collections.emptyMap(), true);
    }

    Node buildRowIdHashDef() {
        SlotReference nonChar = new SlotReference(StatementScopeIdGenerator.newExprId(),
                "x", DoubleType.INSTANCE, true, ImmutableList.of());
        SlotReference charSlot = new SlotReference(StatementScopeIdGenerator.newExprId(),
                "s", StringType.INSTANCE, true, ImmutableList.of());
        Expression defExpr = IvmUtil.buildRowIdHash(ImmutableList.of(nonChar, charSlot));
        return resolveExpr(null, defExpr, Collections.emptyMap(), false);
    }

    private Node intern(Node node) {
        Node existing = internPool.get(node);
        if (existing != null) {
            return existing;
        }
        internPool.put(node, node);
        return node;
    }

    private Node resolveExpr(Plan plan, Expression expression,
            Map<ExprId, Integer> lambdaBindings, boolean enableRowIdHashFolding) {
        if (enableRowIdHashFolding) {
            Optional<List<Expression>> rowIdHashKeys = extractRowIdHashKeys(expression);
            if (rowIdHashKeys.isPresent()) {
                usedRowIdHash = true;
                ValueList args = IvmPlanSignCanonicalExpr.list();
                for (Expression key : rowIdHashKeys.get()) {
                    args.add(resolveExpr(plan, key, lambdaBindings, true));
                }
                return intern(IvmPlanSignCanonicalExpr.node("ROW_ID_HASH").field("args", args));
            }
        }
        return expression.accept(
                new ScopedExpressionVisitor(plan, lambdaBindings, enableRowIdHashFolding), null);
    }

    private Node resolveSlot(Plan plan, Slot slot, Map<ExprId, Integer> lambdaBindings) {
        Integer lambdaIndex = lambdaBindings.get(slot.getExprId());
        if (lambdaIndex != null) {
            return intern(IvmPlanSignCanonicalExpr.leafNode("LAMBDA_PARAM").field("index", lambdaIndex));
        }
        if (plan == null) {
            return canonicalUnscopedSlot(slot);
        }
        Map<ExprId, Node> planCache = slotCache.computeIfAbsent(plan, k -> new HashMap<>());
        Node cached = planCache.get(slot.getExprId());
        if (cached != null && !(slot instanceof SlotReference && !((SlotReference) slot).getSubPath().isEmpty())) {
            return cached;
        }
        Node resolved = plan.accept(slotLineageVisitor, slot);
        if (!(slot instanceof SlotReference && !((SlotReference) slot).getSubPath().isEmpty())) {
            planCache.put(slot.getExprId(), resolved);
        }
        return resolved;
    }

    private Node resolveFromOutputExpressions(Plan child, List<NamedExpression> outputs,
            Slot slot, String nodeName) {
        NamedExpression matched = findByExprId(outputs, slot.getExprId());
        if (matched == null) {
            throw new IllegalStateException("Slot " + slot + " not found in " + nodeName + " outputs");
        }
        if (matched instanceof Alias) {
            return resolveExpr(child, ((Alias) matched).child(), Collections.emptyMap(), true);
        }
        return resolveSlot(child, slot, Collections.emptyMap());
    }

    private Node resolveSlotInUnion(LogicalUnion union, Slot slot) {
        List<Slot> unionOutputs = union.getOutput();
        int outputIndex = -1;
        for (int i = 0; i < unionOutputs.size(); i++) {
            if (unionOutputs.get(i).getExprId().equals(slot.getExprId())) {
                outputIndex = i;
                break;
            }
        }
        if (outputIndex < 0) {
            throw new IllegalStateException("Slot " + slot + " not found in LogicalUnion outputs");
        }
        ValueList flatArms = IvmPlanSignCanonicalExpr.list();
        for (int arm = 0; arm < union.children().size(); arm++) {
            List<SlotReference> armOutputs = union.getRegularChildOutput(arm);
            if (outputIndex >= armOutputs.size()) {
                throw new IllegalStateException("LogicalUnion arm " + arm + " output size " + armOutputs.size()
                        + " does not cover output index " + outputIndex);
            }
            Node armNode = resolveSlot(
                    union.child(arm), armOutputs.get(outputIndex), Collections.emptyMap());
            if (IvmPlanSignCanonicalExpr.NODE_UNION_ALL.equals(armNode.getName())) {
                ValueList nestedArms = (ValueList) armNode.findField("arms");
                for (Value nestedArm : nestedArms.getValues()) {
                    flatArms.add(nestedArm);
                }
            } else {
                flatArms.add(armNode);
            }
        }
        return intern(IvmPlanSignCanonicalExpr.node(IvmPlanSignCanonicalExpr.NODE_UNION_ALL).field("arms", flatArms));
    }

    private Node resolveSlotInScan(LogicalOlapScan scan, Slot slot) {
        Slot scanSlot = findSlotByExprId(scan.getOutput(), slot.getExprId());
        if (scanSlot == null) {
            throw new IllegalStateException("Slot " + slot + " not found in LogicalOlapScan outputs for table "
                    + scan.getTable().getName());
        }
        String colName = (scanSlot instanceof SlotReference
                && ((SlotReference) scanSlot).getOriginalColumn().isPresent())
                ? ((SlotReference) scanSlot).getOriginalColumn().get().getName()
                : scanSlot.getName();
        List<String> subPath = ImmutableList.of();
        if (slot instanceof SlotReference && !((SlotReference) slot).getSubPath().isEmpty()) {
            subPath = ((SlotReference) slot).getSubPath();
        } else if (scanSlot instanceof SlotReference) {
            subPath = ((SlotReference) scanSlot).getSubPath();
        }
        String identity = tableIdentity(scan.getTable(), scan.getQualifier()) + "." + colName;
        Node node = IvmPlanSignCanonicalExpr.leafNode("SLOT").field("identity", identity);
        if (!subPath.isEmpty()) {
            node.field("subPath", IvmPlanSignCanonicalExpr.stringList(subPath));
        }
        return intern(node);
    }

    private Node canonicalRepeatGroupingId(LogicalRepeat<? extends Plan> repeat) {
        ValueList sets = IvmPlanSignCanonicalExpr.list();
        for (List<Expression> groupingSet : repeat.getGroupingSets()) {
            ValueList setExprs = IvmPlanSignCanonicalExpr.list();
            for (Expression expr : groupingSet) {
                setExprs.add(resolveExpr(repeat.child(), expr, Collections.emptyMap(), true));
            }
            sets.add(setExprs);
        }
        Node node = IvmPlanSignCanonicalExpr.node("GROUPING_ID").field("sets", sets);
        if (repeat.getGroupingIdValues().isPresent()) {
            ValueList values = IvmPlanSignCanonicalExpr.list();
            for (Long value : repeat.getGroupingIdValues().get()) {
                values.add(value);
            }
            node.field("values", values);
        }
        return intern(node);
    }

    private Node canonicalUnscopedSlot(Slot slot) {
        if (slot instanceof SlotReference) {
            SlotReference slotReference = (SlotReference) slot;
            if (slotReference.getOriginalTable().isPresent() && slotReference.getOriginalColumn().isPresent()) {
                TableIf table = slotReference.getOriginalTable().get();
                String columnName = slotReference.getOriginalColumn().get().getName();
                Node node = IvmPlanSignCanonicalExpr.leafNode("SLOT")
                        .field("identity", tableIdentity(table, slotReference.getQualifier()) + "." + columnName);
                if (!slotReference.getSubPath().isEmpty()) {
                    node.field("subPath", IvmPlanSignCanonicalExpr.stringList(slotReference.getSubPath()));
                }
                return intern(node);
            }
            Node node = IvmPlanSignCanonicalExpr.leafNode("SLOT");
            if (!slotReference.getQualifier().isEmpty()) {
                node.field("qualifier", IvmPlanSignCanonicalExpr.stringList(slotReference.getQualifier()));
            }
            node.field("name", slot.getName());
            if (!slotReference.getSubPath().isEmpty()) {
                node.field("subPath", IvmPlanSignCanonicalExpr.stringList(slotReference.getSubPath()));
            }
            return intern(node);
        }
        return intern(IvmPlanSignCanonicalExpr.leafNode("SLOT").field("name", slot.getName()));
    }

    private final class SlotLineageVisitor extends PlanVisitor<Node, Slot> {

        @Override
        public Node visit(Plan plan, Slot slot) {
            throw new IllegalStateException("Unexpected plan node in IVM layout signature: "
                    + plan.getClass().getSimpleName());
        }

        @Override
        public Node visitLogicalOlapTableSink(LogicalOlapTableSink<? extends Plan> sink, Slot slot) {
            return resolveSlot(sink.child(), slot, Collections.emptyMap());
        }

        @Override
        public Node visitLogicalResultSink(LogicalResultSink<? extends Plan> sink, Slot slot) {
            return resolveSlot(sink.child(), slot, Collections.emptyMap());
        }

        @Override
        public Node visitLogicalFilter(LogicalFilter<? extends Plan> filter, Slot slot) {
            return resolveSlot(filter.child(), slot, Collections.emptyMap());
        }

        @Override
        public Node visitLogicalSubQueryAlias(LogicalSubQueryAlias<? extends Plan> alias, Slot slot) {
            return resolveSlot(alias.child(), slot, Collections.emptyMap());
        }

        @Override
        public Node visitLogicalProject(LogicalProject<? extends Plan> project, Slot slot) {
            return resolveFromOutputExpressions(project.child(), project.getProjects(), slot, "LogicalProject");
        }

        @Override
        public Node visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Slot slot) {
            boolean inLeft = containsExprId(join.left().getOutput(), slot.getExprId());
            boolean inRight = containsExprId(join.right().getOutput(), slot.getExprId());
            if (inLeft && inRight) {
                throw new IllegalStateException("Ambiguous slot " + slot + " found in both sides of LogicalJoin");
            }
            if (inLeft) {
                return resolveSlot(join.left(), slot, Collections.emptyMap());
            }
            if (inRight) {
                return resolveSlot(join.right(), slot, Collections.emptyMap());
            }
            throw new IllegalStateException("Slot " + slot + " not found in either side of LogicalJoin");
        }

        @Override
        public Node visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Slot slot) {
            return resolveFromOutputExpressions(
                    aggregate.child(), aggregate.getOutputExpressions(), slot, "LogicalAggregate");
        }

        @Override
        public Node visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, Slot slot) {
            if (repeat.getGroupingId().isPresent()
                    && repeat.getGroupingId().get().getExprId().equals(slot.getExprId())) {
                return canonicalRepeatGroupingId(repeat);
            }
            return resolveFromOutputExpressions(
                    repeat.child(), repeat.getOutputExpressions(), slot, "LogicalRepeat");
        }

        @Override
        public Node visitLogicalUnion(LogicalUnion union, Slot slot) {
            return resolveSlotInUnion(union, slot);
        }

        @Override
        public Node visitLogicalOlapScan(LogicalOlapScan olapScan, Slot slot) {
            return resolveSlotInScan(olapScan, slot);
        }

        @Override
        public Node visitLogicalOneRowRelation(LogicalOneRowRelation oneRow, Slot slot) {
            NamedExpression matched = findByExprId(oneRow.getProjects(), slot.getExprId());
            if (matched == null) {
                throw new IllegalStateException("Slot " + slot + " not found in LogicalOneRowRelation projects");
            }
            Expression expr = matched instanceof Alias ? ((Alias) matched).child() : matched;
            return resolveExpr(null, expr, Collections.emptyMap(), true);
        }
    }

    private final class ScopedExpressionVisitor extends ExpressionVisitor<Node, Void> {
        private final Plan plan;
        private final Map<ExprId, Integer> lambdaBindings;
        private final boolean enableRowIdHashFolding;

        private ScopedExpressionVisitor(Plan plan, Map<ExprId, Integer> lambdaBindings,
                boolean enableRowIdHashFolding) {
            this.plan = plan;
            this.lambdaBindings = lambdaBindings;
            this.enableRowIdHashFolding = enableRowIdHashFolding;
        }

        @Override
        public Node visit(Expression expression, Void context) {
            return intern(IvmPlanSignCanonicalExpr.node("EXPR")
                    .field("class", expression.getClass().getSimpleName())
                    .field("children", resolveChildren(expression.children())));
        }

        @Override
        public Node visitAlias(Alias alias, Void context) {
            return resolveExpr(plan, alias.child(), lambdaBindings, enableRowIdHashFolding);
        }

        @Override
        public Node visitSlot(Slot slot, Void context) {
            return resolveSlot(plan, slot, lambdaBindings);
        }

        @Override
        public Node visitCast(Cast cast, Void context) {
            return intern(IvmPlanSignCanonicalExpr.node("CAST")
                    .field("class", cast.getClass().getSimpleName())
                    .field("targetType", cast.getDataType().toSql())
                    .field("child", resolveExpr(plan, cast.child(), lambdaBindings, enableRowIdHashFolding)));
        }

        @Override
        public Node visitNullLiteral(NullLiteral nullLiteral, Void context) {
            return intern(IvmPlanSignCanonicalExpr.leafNode("NULL")
                    .field("type", nullLiteral.getDataType().toSql()));
        }

        @Override
        public Node visitLiteral(Literal literal, Void context) {
            return intern(IvmPlanSignCanonicalExpr.leafNode("LITERAL")
                    .field("class", literal.getClass().getSimpleName())
                    .field("sql", literal.toSql()));
        }

        @Override
        public Node visitAggregateFunction(AggregateFunction aggregateFunction, Void context) {
            return intern(IvmPlanSignCanonicalExpr.node("AGG_FUNC")
                    .field("class", aggregateFunction.getClass().getSimpleName())
                    .field("name", aggregateFunction.getName())
                    .field("distinct", aggregateFunction.isDistinct())
                    .field("children", resolveChildren(aggregateFunction.children())));
        }

        @Override
        public Node visitBoundFunction(BoundFunction boundFunction, Void context) {
            return intern(IvmPlanSignCanonicalExpr.node("FUNC")
                    .field("class", boundFunction.getClass().getSimpleName())
                    .field("name", boundFunction.getName())
                    .field("children", resolveChildren(boundFunction.children())));
        }

        @Override
        public Node visitLambda(Lambda lambda, Void context) {
            List<ArrayItemReference> args = lambda.getLambdaArguments();
            Map<ExprId, Integer> innerBindings = new HashMap<>(lambdaBindings);
            ValueList argExprs = IvmPlanSignCanonicalExpr.list();
            int baseIndex = lambdaBindings.size();
            for (int i = 0; i < args.size(); i++) {
                ArrayItemReference arg = args.get(i);
                argExprs.add(resolveExpr(plan, arg.getArrayExpression(), lambdaBindings, enableRowIdHashFolding));
                innerBindings.put(arg.getExprId(), baseIndex + i);
            }
            Node body = resolveExpr(
                    plan, lambda.getLambdaFunction(), innerBindings, enableRowIdHashFolding);
            return intern(IvmPlanSignCanonicalExpr.node("LAMBDA")
                    .field("args", argExprs)
                    .field("body", body));
        }

        @Override
        public Node visitSessionVarGuardExpr(SessionVarGuardExpr guardExpr, Void context) {
            TreeMap<String, String> sortedVars = new TreeMap<>(guardExpr.getSessionVars());
            ValueList vars = IvmPlanSignCanonicalExpr.list();
            for (Map.Entry<String, String> entry : sortedVars.entrySet()) {
                vars.add(intern(IvmPlanSignCanonicalExpr.node("VAR")
                        .field("k", entry.getKey())
                        .field("v", entry.getValue())));
            }
            return intern(IvmPlanSignCanonicalExpr.node("SESSION_VAR_GUARD")
                    .field("vars", vars)
                    .field("child", resolveExpr(plan, guardExpr.child(), lambdaBindings, enableRowIdHashFolding)));
        }

        @Override
        public Node visitMatch(Match match, Void context) {
            Node node = IvmPlanSignCanonicalExpr.node("MATCH")
                    .field("class", match.getClass().getSimpleName())
                    .field("analyzer", match.getAnalyzer().orElse(""))
                    .field("children", resolveChildren(match.children()));
            return intern(node);
        }

        @Override
        public Node visitOrderExpression(OrderExpression orderExpression, Void context) {
            return intern(IvmPlanSignCanonicalExpr.node("ORDER")
                    .field("asc", orderExpression.isAsc())
                    .field("nullsFirst", orderExpression.isNullFirst())
                    .field("child", resolveExpr(
                            plan, orderExpression.child(), lambdaBindings, enableRowIdHashFolding)));
        }

        private ValueList resolveChildren(List<Expression> children) {
            ValueList list = IvmPlanSignCanonicalExpr.list();
            for (Expression child : children) {
                list.add(resolveExpr(plan, child, lambdaBindings, enableRowIdHashFolding));
            }
            return list;
        }
    }

    private static Optional<List<Expression>> extractRowIdHashKeys(Expression expr) {
        if (!(expr instanceof MurmurHash3128)) {
            return Optional.empty();
        }
        int arity = expr.arity();
        if (arity == 0 || (arity & 1) != 0) {
            return Optional.empty();
        }
        List<Expression> keys = new ArrayList<>(arity / 2);
        for (int i = 0; i < arity; i += 2) {
            Expression nvlExpr = expr.child(i);
            Expression isNullCastExpr = expr.child(i + 1);
            if (!(nvlExpr instanceof Nvl) || nvlExpr.arity() != 2) {
                return Optional.empty();
            }
            Expression defaultExpr = nvlExpr.child(1);
            if (!(defaultExpr instanceof VarcharLiteral) || !((VarcharLiteral) defaultExpr).getValue().isEmpty()) {
                return Optional.empty();
            }
            if (isNullCastExpr.getClass() != Cast.class
                    || !VarcharType.SYSTEM_DEFAULT.equals(isNullCastExpr.getDataType())
                    || !(isNullCastExpr.child(0) instanceof IsNull)) {
                return Optional.empty();
            }
            Expression keyFromIsNull = isNullCastExpr.child(0).child(0);
            Expression valExpr = nvlExpr.child(0);
            boolean matchesDirect = valExpr.equals(keyFromIsNull);
            boolean matchesSystemDefaultVarcharCast = valExpr.getClass() == Cast.class
                    && VarcharType.SYSTEM_DEFAULT.equals(valExpr.getDataType())
                    && valExpr.child(0).equals(keyFromIsNull);
            if (!matchesDirect && !matchesSystemDefaultVarcharCast) {
                return Optional.empty();
            }
            keys.add(keyFromIsNull);
        }
        return Optional.of(keys);
    }

    private static NamedExpression findByExprId(List<? extends NamedExpression> expressions, ExprId exprId) {
        for (NamedExpression expr : expressions) {
            if (expr.getExprId().equals(exprId)) {
                return expr;
            }
        }
        return null;
    }

    private static Slot findSlotByExprId(List<Slot> slots, ExprId exprId) {
        for (Slot slot : slots) {
            if (slot.getExprId().equals(exprId)) {
                return slot;
            }
        }
        return null;
    }

    private static boolean containsExprId(List<Slot> slots, ExprId exprId) {
        return findSlotByExprId(slots, exprId) != null;
    }

    private static String tableIdentity(TableIf table, List<String> fallbackQualifier) {
        TableNameInfo tableNameInfo = TableNameInfoUtils.fromTableOrNull(table);
        if (tableNameInfo != null) {
            return tableNameInfo.toString();
        }
        if (!fallbackQualifier.isEmpty()) {
            return String.join(".", fallbackQualifier) + "." + table.getName();
        }
        if (table instanceof Table && StringUtils.isNotEmpty(((Table) table).getQualifiedDbName())) {
            return ((Table) table).getQualifiedDbName() + "." + table.getName();
        }
        return table.getName();
    }
}
