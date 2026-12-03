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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.info.TableNameInfoUtils;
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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Builds the stable IVM maintenance-layout signature from a normalized {@link LogicalOlapTableSink}.
 *
 * <p>Instead of serializing intermediate plan operators (such as {@code PROJECT}, {@code FILTER},
 * {@code JOIN}, {@code AGG}, {@code REPEAT}, or {@code SCAN}), the signature records only:
 * <ul>
 *   <li>{@code TABLE_SINK}: ordered target table column names and types (plus {@code EXTRA_OUTPUTS}
 *       if the normalized plan emits trailing columns beyond the target schema).</li>
 *   <li>{@code ROW_ID_HASH_DEF}: live definition derived from {@link IvmUtil#buildRowIdHash}
 *       whenever any traced key expression uses {@code RowIdHash}.</li>
 *   <li>{@code UNIQUE_KEYS}: every target-table {@code UNIQUE KEY} column (including
 *       {@code __DORIS_IVM_ROW_ID_COL__}, visible keys, and {@code ivm_use_full_keys} hidden keys)
 *       resolved through demand-driven scoped lineage down to base table columns and literals.</li>
 * </ul>
 *
 * <p>Intermediate plan-shape changes (extra/merged projects, alias renames, filter placement, or
 * join reordering under an aggregate) do not alter the signature as long as the target schema and
 * key derivation expressions remain equivalent.
 */
public class IvmPlanSignatureGenerator {
    @VisibleForTesting
    public static final String DEBUG_POINT_SIGNATURE_SALT =
            "IvmPlanSignatureGenerator.generate.signature_salt";
    private static final String NODE_UNION_ALL = "UNION_ALL";

    public IvmPlanSignatureGenerator() {
    }

    public IvmPlanSignature generate(Plan normalizedPlan) {
        if (!(normalizedPlan instanceof LogicalOlapTableSink)) {
            throw new IllegalStateException("IVM layout signature requires a LogicalOlapTableSink root, but found "
                    + (normalizedPlan == null ? "null" : normalizedPlan.getClass().getSimpleName()));
        }
        return generate((LogicalOlapTableSink<?>) normalizedPlan);
    }

    public IvmPlanSignature generate(LogicalOlapTableSink<?> sink) {
        SignatureContext sigCtx = new SignatureContext();
        OlapTable targetTable = sink.getTargetTable();
        Set<String> keyColumnNames = collectKeyColumnNames(targetTable);

        List<Slot> targetTableSlots = sink.getTargetTableSlots();
        List<Slot> sinkOutputs = sink.getOutput();
        if (sinkOutputs.size() < targetTableSlots.size()) {
            throw new IllegalStateException("IVM layout signature expects sink outputs (" + sinkOutputs.size()
                    + ") to cover target table slots (" + targetTableSlots.size() + ")");
        }

        List<SinkColumn> tableSinkColumns = new ArrayList<>(targetTableSlots.size());
        List<KeyBinding> keysToTrace = new ArrayList<>();
        boolean foundRowIdKey = false;
        for (int i = 0; i < targetTableSlots.size(); i++) {
            Slot targetSlot = targetTableSlots.get(i);
            tableSinkColumns.add(new SinkColumn(targetSlot.getName(), targetSlot.getDataType().toSql()));
            if (keyColumnNames.contains(targetSlot.getName())) {
                keysToTrace.add(new KeyBinding(targetSlot.getName(), sinkOutputs.get(i)));
                if (Column.IVM_ROW_ID_COL.equalsIgnoreCase(targetSlot.getName())) {
                    foundRowIdKey = true;
                }
            }
        }
        if (!foundRowIdKey) {
            throw new IllegalStateException("IVM layout signature requires " + Column.IVM_ROW_ID_COL
                    + " to be a target table key column, targetTable=" + targetTable.getName());
        }

        List<String> extraOutputs = null;
        if (sinkOutputs.size() > targetTableSlots.size()) {
            extraOutputs = new ArrayList<>(sinkOutputs.size() - targetTableSlots.size());
            for (int i = targetTableSlots.size(); i < sinkOutputs.size(); i++) {
                extraOutputs.add(sinkOutputs.get(i).getName());
            }
        }

        List<ResolvedKey> resolvedKeys = new ArrayList<>(keysToTrace.size());
        for (KeyBinding binding : keysToTrace) {
            CanonicalNode exprNode = sigCtx.resolveSlot(sink.child(), binding.sinkOutputSlot, Collections.emptyMap());
            resolvedKeys.add(new ResolvedKey(binding.columnName, exprNode));
        }

        StringBuilder canonicalBuilder = new StringBuilder();
        canonicalBuilder.append("TABLE_SINK:");
        for (SinkColumn column : tableSinkColumns) {
            canonicalBuilder.append('\n');
            appendIndent(canonicalBuilder, 1);
            appendEscaped(canonicalBuilder, column.name);
            canonicalBuilder.append(": ");
            appendEscaped(canonicalBuilder, column.type);
        }

        if (extraOutputs != null) {
            canonicalBuilder.append("\nEXTRA_OUTPUTS:");
            for (String extraOutput : extraOutputs) {
                canonicalBuilder.append('\n');
                appendIndent(canonicalBuilder, 1);
                appendEscaped(canonicalBuilder, extraOutput);
            }
        }

        if (sigCtx.usedRowIdHash) {
            canonicalBuilder.append("\nROW_ID_HASH_DEF:\n");
            appendIndent(canonicalBuilder, 1);
            CanonicalNode defNode = sigCtx.buildRowIdHashDef();
            defNode.encodeTo(canonicalBuilder, Collections.emptyMap(), false, 1);
        }

        Map<CanonicalNode, String> sharedIds = assignSharedSubExpressionIds(resolvedKeys);
        if (!sharedIds.isEmpty()) {
            canonicalBuilder.append("\nSHARED:");
            for (Map.Entry<CanonicalNode, String> entry : sharedIds.entrySet()) {
                canonicalBuilder.append('\n');
                appendIndent(canonicalBuilder, 1);
                canonicalBuilder.append(entry.getValue()).append(" = ");
                entry.getKey().encodeTo(canonicalBuilder, sharedIds, true, 1);
            }
        }

        canonicalBuilder.append("\nUNIQUE_KEYS:");
        for (ResolvedKey resolvedKey : resolvedKeys) {
            canonicalBuilder.append('\n');
            appendIndent(canonicalBuilder, 1);
            appendEscaped(canonicalBuilder, resolvedKey.columnName);
            canonicalBuilder.append(" = ");
            resolvedKey.exprNode.encodeTo(canonicalBuilder, sharedIds, false, 1);
        }

        String canonical = canonicalBuilder.toString();
        // Test hook for simulating analyzed-plan layout drift without rebuilding a separate plan.
        String debugSalt = DebugPointUtil.getDebugParamOrDefault(DEBUG_POINT_SIGNATURE_SALT, "");
        if (!debugSalt.isEmpty()) {
            canonical = canonical + "\nDEBUG_SIGNATURE_SALT=" + debugSalt;
        }
        return new IvmPlanSignature(canonical, sha256(canonical), sink.treeString());
    }

    @VisibleForTesting
    String canonicalExpression(Expression expression) {
        SignatureContext sigCtx = new SignatureContext();
        CanonicalNode node = sigCtx.resolveExpr(null, expression, Collections.emptyMap(), true);
        return node.encoded();
    }

    private static Set<String> collectKeyColumnNames(OlapTable targetTable) {
        Set<String> keyColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (Column column : targetTable.getBaseSchema(true)) {
            if (column.isKey()) {
                keyColumns.add(column.getName());
            }
        }
        return keyColumns;
    }

    /**
     * Assigns deterministic {@code $0, $1, ...} identifiers to non-leaf interned expression nodes
     * referenced more than once across the resolved key DAG, preventing exponential string blowup
     * on pathological shared-expression queries while keeping normal queries completely inlined.
     */
    private static Map<CanonicalNode, String> assignSharedSubExpressionIds(List<ResolvedKey> resolvedKeys) {
        IdentityHashMap<CanonicalNode, Integer> refCounts = new IdentityHashMap<>();
        for (ResolvedKey key : resolvedKeys) {
            countNodeRefs(key.exprNode, refCounts);
        }
        Map<CanonicalNode, String> sharedIds = new LinkedHashMap<>();
        IdentityHashMap<CanonicalNode, Boolean> visited = new IdentityHashMap<>();
        for (ResolvedKey key : resolvedKeys) {
            collectSharedNodesPostOrder(key.exprNode, refCounts, visited, sharedIds);
        }
        return sharedIds;
    }

    private static void countNodeRefs(CanonicalNode node, IdentityHashMap<CanonicalNode, Integer> refCounts) {
        Integer prev = refCounts.get(node);
        if (prev != null) {
            refCounts.put(node, prev + 1);
            return;
        }
        refCounts.put(node, 1);
        node.forEachChildNode(child -> countNodeRefs(child, refCounts));
    }

    private static void collectSharedNodesPostOrder(CanonicalNode node,
            IdentityHashMap<CanonicalNode, Integer> refCounts,
            IdentityHashMap<CanonicalNode, Boolean> visited,
            Map<CanonicalNode, String> sharedIds) {
        if (visited.putIfAbsent(node, Boolean.TRUE) != null) {
            return;
        }
        node.forEachChildNode(child -> collectSharedNodesPostOrder(child, refCounts, visited, sharedIds));
        if (!node.isLeafExpr && refCounts.getOrDefault(node, 0) >= 2) {
            sharedIds.put(node, "$" + sharedIds.size());
        }
    }

    private static final class SinkColumn {
        private final String name;
        private final String type;

        private SinkColumn(String name, String type) {
            this.name = name;
            this.type = type;
        }
    }

    private static final class KeyBinding {
        private final String columnName;
        private final Slot sinkOutputSlot;

        private KeyBinding(String columnName, Slot sinkOutputSlot) {
            this.columnName = columnName;
            this.sinkOutputSlot = sinkOutputSlot;
        }
    }

    private static final class ResolvedKey {
        private final String columnName;
        private final CanonicalNode exprNode;

        private ResolvedKey(String columnName, CanonicalNode exprNode) {
            this.columnName = columnName;
            this.exprNode = exprNode;
        }
    }

    private final class SignatureContext {
        private final Map<CanonicalNode, CanonicalNode> internPool = new HashMap<>();
        private final IdentityHashMap<Plan, Map<ExprId, CanonicalNode>> slotCache = new IdentityHashMap<>();
        private final SlotLineageVisitor slotLineageVisitor = new SlotLineageVisitor();
        private boolean usedRowIdHash;

        private CanonicalNode intern(CanonicalNode node) {
            CanonicalNode existing = internPool.get(node);
            if (existing != null) {
                return existing;
            }
            internPool.put(node, node);
            return node;
        }

        private CanonicalNode buildRowIdHashDef() {
            SlotReference nonChar = new SlotReference(StatementScopeIdGenerator.newExprId(),
                    "x", DoubleType.INSTANCE, true, ImmutableList.of());
            SlotReference charSlot = new SlotReference(StatementScopeIdGenerator.newExprId(),
                    "s", StringType.INSTANCE, true, ImmutableList.of());
            Expression defExpr = IvmUtil.buildRowIdHash(ImmutableList.of(nonChar, charSlot));
            return resolveExpr(null, defExpr, Collections.emptyMap(), false);
        }

        private CanonicalNode resolveExpr(Plan plan, Expression expression,
                Map<ExprId, Integer> lambdaBindings, boolean enableRowIdHashFolding) {
            if (enableRowIdHashFolding) {
                Optional<List<Expression>> rowIdHashKeys = extractRowIdHashKeys(expression);
                if (rowIdHashKeys.isPresent()) {
                    usedRowIdHash = true;
                    CanonicalList args = CanonicalList.list();
                    for (Expression key : rowIdHashKeys.get()) {
                        args.add(resolveExpr(plan, key, lambdaBindings, true));
                    }
                    return intern(CanonicalNode.node("ROW_ID_HASH").field("args", args));
                }
            }
            return expression.accept(
                    new ScopedExpressionVisitor(plan, lambdaBindings, enableRowIdHashFolding), null);
        }

        private CanonicalNode resolveSlot(Plan plan, Slot slot, Map<ExprId, Integer> lambdaBindings) {
            Integer lambdaIndex = lambdaBindings.get(slot.getExprId());
            if (lambdaIndex != null) {
                return intern(CanonicalNode.leafNode("LAMBDA_PARAM").field("index", lambdaIndex));
            }
            if (plan == null) {
                return canonicalUnscopedSlot(slot);
            }
            Map<ExprId, CanonicalNode> planCache = slotCache.computeIfAbsent(plan, k -> new HashMap<>());
            CanonicalNode cached = planCache.get(slot.getExprId());
            if (cached != null && !(slot instanceof SlotReference && !((SlotReference) slot).getSubPath().isEmpty())) {
                return cached;
            }
            CanonicalNode resolved = plan.accept(slotLineageVisitor, slot);
            if (!(slot instanceof SlotReference && !((SlotReference) slot).getSubPath().isEmpty())) {
                planCache.put(slot.getExprId(), resolved);
            }
            return resolved;
        }

        private CanonicalNode resolveFromOutputExpressions(Plan child, List<NamedExpression> outputs,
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

        private final class SlotLineageVisitor extends PlanVisitor<CanonicalNode, Slot> {

            @Override
            public CanonicalNode visit(Plan plan, Slot slot) {
                throw new IllegalStateException("Unexpected plan node in IVM layout signature: "
                        + plan.getClass().getSimpleName());
            }

            @Override
            public CanonicalNode visitLogicalOlapTableSink(LogicalOlapTableSink<? extends Plan> sink, Slot slot) {
                return resolveSlot(sink.child(), slot, Collections.emptyMap());
            }

            @Override
            public CanonicalNode visitLogicalResultSink(LogicalResultSink<? extends Plan> sink, Slot slot) {
                return resolveSlot(sink.child(), slot, Collections.emptyMap());
            }

            @Override
            public CanonicalNode visitLogicalFilter(LogicalFilter<? extends Plan> filter, Slot slot) {
                return resolveSlot(filter.child(), slot, Collections.emptyMap());
            }

            @Override
            public CanonicalNode visitLogicalSubQueryAlias(LogicalSubQueryAlias<? extends Plan> alias, Slot slot) {
                return resolveSlot(alias.child(), slot, Collections.emptyMap());
            }

            @Override
            public CanonicalNode visitLogicalProject(LogicalProject<? extends Plan> project, Slot slot) {
                return resolveFromOutputExpressions(project.child(), project.getProjects(), slot, "LogicalProject");
            }

            @Override
            public CanonicalNode visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Slot slot) {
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
            public CanonicalNode visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Slot slot) {
                return resolveFromOutputExpressions(
                        aggregate.child(), aggregate.getOutputExpressions(), slot, "LogicalAggregate");
            }

            @Override
            public CanonicalNode visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, Slot slot) {
                if (repeat.getGroupingId().isPresent()
                        && repeat.getGroupingId().get().getExprId().equals(slot.getExprId())) {
                    return canonicalRepeatGroupingId(repeat);
                }
                return resolveFromOutputExpressions(
                        repeat.child(), repeat.getOutputExpressions(), slot, "LogicalRepeat");
            }

            @Override
            public CanonicalNode visitLogicalUnion(LogicalUnion union, Slot slot) {
                return resolveSlotInUnion(union, slot);
            }

            @Override
            public CanonicalNode visitLogicalOlapScan(LogicalOlapScan olapScan, Slot slot) {
                return resolveSlotInScan(olapScan, slot);
            }

            @Override
            public CanonicalNode visitLogicalOneRowRelation(LogicalOneRowRelation oneRow, Slot slot) {
                NamedExpression matched = findByExprId(oneRow.getProjects(), slot.getExprId());
                if (matched == null) {
                    throw new IllegalStateException("Slot " + slot + " not found in LogicalOneRowRelation projects");
                }
                Expression expr = matched instanceof Alias ? ((Alias) matched).child() : matched;
                return resolveExpr(null, expr, Collections.emptyMap(), true);
            }
        }

        private CanonicalNode resolveSlotInUnion(LogicalUnion union, Slot slot) {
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
            CanonicalList flatArms = CanonicalList.list();
            for (int arm = 0; arm < union.children().size(); arm++) {
                List<SlotReference> armOutputs = union.getRegularChildOutput(arm);
                if (outputIndex >= armOutputs.size()) {
                    throw new IllegalStateException("LogicalUnion arm " + arm + " output size " + armOutputs.size()
                            + " does not cover output index " + outputIndex);
                }
                CanonicalNode armNode = resolveSlot(
                        union.child(arm), armOutputs.get(outputIndex), Collections.emptyMap());
                if (NODE_UNION_ALL.equals(armNode.name)) {
                    CanonicalList nestedArms = (CanonicalList) armNode.fields.get(0).value;
                    for (CanonicalValue nestedArm : nestedArms.values) {
                        flatArms.add(nestedArm);
                    }
                } else {
                    flatArms.add(armNode);
                }
            }
            return intern(CanonicalNode.node(NODE_UNION_ALL).field("arms", flatArms));
        }

        private CanonicalNode resolveSlotInScan(LogicalOlapScan scan, Slot slot) {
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
            CanonicalNode node = CanonicalNode.leafNode("SLOT").field("identity", identity);
            if (!subPath.isEmpty()) {
                node.field("subPath", canonicalStringList(subPath));
            }
            return intern(node);
        }

        private CanonicalNode canonicalRepeatGroupingId(LogicalRepeat<?> repeat) {
            CanonicalList sets = CanonicalList.list();
            for (List<Expression> groupingSet : repeat.getGroupingSets()) {
                CanonicalList setExprs = CanonicalList.list();
                for (Expression expr : groupingSet) {
                    setExprs.add(resolveExpr(repeat.child(), expr, Collections.emptyMap(), true));
                }
                sets.add(setExprs);
            }
            CanonicalNode node = CanonicalNode.node("GROUPING_ID").field("sets", sets);
            if (repeat.getGroupingIdValues().isPresent()) {
                CanonicalList values = CanonicalList.list();
                for (Long value : repeat.getGroupingIdValues().get()) {
                    values.add(value);
                }
                node.field("values", values);
            }
            return intern(node);
        }

        private CanonicalNode canonicalUnscopedSlot(Slot slot) {
            if (slot instanceof SlotReference) {
                SlotReference slotReference = (SlotReference) slot;
                if (slotReference.getOriginalTable().isPresent() && slotReference.getOriginalColumn().isPresent()) {
                    TableIf table = slotReference.getOriginalTable().get();
                    String columnName = slotReference.getOriginalColumn().get().getName();
                    CanonicalNode node = CanonicalNode.leafNode("SLOT")
                            .field("identity", tableIdentity(table, slotReference.getQualifier()) + "." + columnName);
                    if (!slotReference.getSubPath().isEmpty()) {
                        node.field("subPath", canonicalStringList(slotReference.getSubPath()));
                    }
                    return intern(node);
                }
                CanonicalNode node = CanonicalNode.leafNode("SLOT");
                if (!slotReference.getQualifier().isEmpty()) {
                    node.field("qualifier", canonicalStringList(slotReference.getQualifier()));
                }
                node.field("name", slot.getName());
                if (!slotReference.getSubPath().isEmpty()) {
                    node.field("subPath", canonicalStringList(slotReference.getSubPath()));
                }
                return intern(node);
            }
            return intern(CanonicalNode.leafNode("SLOT").field("name", slot.getName()));
        }

        private final class ScopedExpressionVisitor extends ExpressionVisitor<CanonicalNode, Void> {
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
            public CanonicalNode visit(Expression expression, Void context) {
                return intern(CanonicalNode.node("EXPR")
                        .field("class", expression.getClass().getSimpleName())
                        .field("children", resolveChildren(expression.children())));
            }

            @Override
            public CanonicalNode visitAlias(Alias alias, Void context) {
                return resolveExpr(plan, alias.child(), lambdaBindings, enableRowIdHashFolding);
            }

            @Override
            public CanonicalNode visitSlot(Slot slot, Void context) {
                return resolveSlot(plan, slot, lambdaBindings);
            }

            @Override
            public CanonicalNode visitCast(Cast cast, Void context) {
                return intern(CanonicalNode.node("CAST")
                        .field("class", cast.getClass().getSimpleName())
                        .field("targetType", cast.getDataType().toSql())
                        .field("child", resolveExpr(plan, cast.child(), lambdaBindings, enableRowIdHashFolding)));
            }

            @Override
            public CanonicalNode visitNullLiteral(NullLiteral nullLiteral, Void context) {
                return intern(CanonicalNode.leafNode("NULL")
                        .field("type", nullLiteral.getDataType().toSql()));
            }

            @Override
            public CanonicalNode visitLiteral(Literal literal, Void context) {
                return intern(CanonicalNode.leafNode("LITERAL")
                        .field("class", literal.getClass().getSimpleName())
                        .field("sql", literal.toSql()));
            }

            @Override
            public CanonicalNode visitAggregateFunction(AggregateFunction aggregateFunction, Void context) {
                return intern(CanonicalNode.node("AGG_FUNC")
                        .field("class", aggregateFunction.getClass().getSimpleName())
                        .field("name", aggregateFunction.getName())
                        .field("distinct", aggregateFunction.isDistinct())
                        .field("children", resolveChildren(aggregateFunction.children())));
            }

            @Override
            public CanonicalNode visitBoundFunction(BoundFunction boundFunction, Void context) {
                return intern(CanonicalNode.node("FUNC")
                        .field("class", boundFunction.getClass().getSimpleName())
                        .field("name", boundFunction.getName())
                        .field("children", resolveChildren(boundFunction.children())));
            }

            @Override
            public CanonicalNode visitLambda(Lambda lambda, Void context) {
                List<ArrayItemReference> args = lambda.getLambdaArguments();
                Map<ExprId, Integer> innerBindings = new HashMap<>(lambdaBindings);
                CanonicalList argExprs = CanonicalList.list();
                int baseIndex = lambdaBindings.size();
                for (int i = 0; i < args.size(); i++) {
                    ArrayItemReference arg = args.get(i);
                    argExprs.add(resolveExpr(plan, arg.getArrayExpression(), lambdaBindings, enableRowIdHashFolding));
                    innerBindings.put(arg.getExprId(), baseIndex + i);
                }
                CanonicalNode body = resolveExpr(
                        plan, lambda.getLambdaFunction(), innerBindings, enableRowIdHashFolding);
                return intern(CanonicalNode.node("LAMBDA")
                        .field("args", argExprs)
                        .field("body", body));
            }

            @Override
            public CanonicalNode visitSessionVarGuardExpr(SessionVarGuardExpr guardExpr, Void context) {
                TreeMap<String, String> sortedVars = new TreeMap<>(guardExpr.getSessionVars());
                CanonicalList vars = CanonicalList.list();
                for (Map.Entry<String, String> entry : sortedVars.entrySet()) {
                    vars.add(intern(CanonicalNode.node("VAR")
                            .field("k", entry.getKey())
                            .field("v", entry.getValue())));
                }
                return intern(CanonicalNode.node("SESSION_VAR_GUARD")
                        .field("vars", vars)
                        .field("child", resolveExpr(plan, guardExpr.child(), lambdaBindings, enableRowIdHashFolding)));
            }

            @Override
            public CanonicalNode visitMatch(Match match, Void context) {
                CanonicalNode node = CanonicalNode.node("MATCH")
                        .field("class", match.getClass().getSimpleName())
                        .field("analyzer", match.getAnalyzer().orElse(""))
                        .field("children", resolveChildren(match.children()));
                return intern(node);
            }

            @Override
            public CanonicalNode visitOrderExpression(OrderExpression orderExpression, Void context) {
                return intern(CanonicalNode.node("ORDER")
                        .field("asc", orderExpression.isAsc())
                        .field("nullsFirst", orderExpression.isNullFirst())
                        .field("child", resolveExpr(
                                plan, orderExpression.child(), lambdaBindings, enableRowIdHashFolding)));
            }

            private CanonicalList resolveChildren(List<Expression> children) {
                CanonicalList list = CanonicalList.list();
                for (Expression child : children) {
                    list.add(resolveExpr(plan, child, lambdaBindings, enableRowIdHashFolding));
                }
                return list;
            }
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

    private static CanonicalList canonicalStringList(List<String> items) {
        CanonicalList result = CanonicalList.list();
        for (String item : items) {
            result.add(item);
        }
        return result;
    }

    private static String sha256(String canonical) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonical.getBytes(StandardCharsets.UTF_8));
            StringBuilder builder = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                builder.append(String.format("%02x", b));
            }
            return builder.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 digest is unavailable", e);
        }
    }

    private static CanonicalValue canonicalValue(Object value) {
        if (value instanceof CanonicalValue) {
            return (CanonicalValue) value;
        }
        return new CanonicalScalar(String.valueOf(value));
    }

    private interface CanonicalValue {
        void encodeTo(StringBuilder builder, Map<CanonicalNode, String> sharedIds, boolean inlineRoot, int indent);

        void forEachChildNode(java.util.function.Consumer<CanonicalNode> consumer);

        default boolean isMultiLine(Map<CanonicalNode, String> sharedIds, boolean inlineRoot) {
            return false;
        }

        default String encoded() {
            StringBuilder builder = new StringBuilder();
            encodeTo(builder, Collections.emptyMap(), false, 0);
            return builder.toString();
        }
    }

    private static final class CanonicalScalar implements CanonicalValue {
        private final String value;

        private CanonicalScalar(String value) {
            this.value = value;
        }

        @Override
        public void encodeTo(StringBuilder builder, Map<CanonicalNode, String> sharedIds, boolean inlineRoot,
                int indent) {
            appendEscaped(builder, value);
        }

        @Override
        public void forEachChildNode(java.util.function.Consumer<CanonicalNode> consumer) {
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CanonicalScalar)) {
                return false;
            }
            return Objects.equals(value, ((CanonicalScalar) o).value);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(value);
        }
    }

    private static final class CanonicalList implements CanonicalValue {
        private final List<CanonicalValue> values = new ArrayList<>();

        private static CanonicalList list() {
            return new CanonicalList();
        }

        private CanonicalList add(Object value) {
            values.add(canonicalValue(value));
            return this;
        }

        @Override
        public void encodeTo(StringBuilder builder, Map<CanonicalNode, String> sharedIds, boolean inlineRoot,
                int indent) {
            builder.append('[');
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) {
                    builder.append(", ");
                }
                values.get(i).encodeTo(builder, sharedIds, false, indent);
            }
            builder.append(']');
        }

        private boolean hasMultiLineElement(Map<CanonicalNode, String> sharedIds) {
            for (CanonicalValue value : values) {
                if (value.isMultiLine(sharedIds, false)) {
                    return true;
                }
            }
            return false;
        }

        private void encodeArgsTo(StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                int indent, boolean multiLine) {
            builder.append('(');
            if (!values.isEmpty()) {
                if (multiLine) {
                    for (int i = 0; i < values.size(); i++) {
                        if (i > 0) {
                            builder.append(',');
                        }
                        builder.append('\n');
                        appendIndent(builder, indent + 1);
                        values.get(i).encodeTo(builder, sharedIds, false, indent + 1);
                    }
                    builder.append('\n');
                    appendIndent(builder, indent);
                } else {
                    for (int i = 0; i < values.size(); i++) {
                        if (i > 0) {
                            builder.append(", ");
                        }
                        values.get(i).encodeTo(builder, sharedIds, false, indent);
                    }
                }
            }
            builder.append(')');
        }

        @Override
        public void forEachChildNode(java.util.function.Consumer<CanonicalNode> consumer) {
            for (CanonicalValue value : values) {
                if (value instanceof CanonicalNode) {
                    consumer.accept((CanonicalNode) value);
                } else {
                    value.forEachChildNode(consumer);
                }
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CanonicalList)) {
                return false;
            }
            return Objects.equals(values, ((CanonicalList) o).values);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(values);
        }
    }

    private enum NodeKind {
        SLOT {
            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("SLOT(");
                CanonicalValue identity = node.findField("identity");
                if (identity != null) {
                    identity.encodeTo(builder, sharedIds, false, indent);
                } else {
                    CanonicalValue qualifier = node.findField("qualifier");
                    if (qualifier != null) {
                        qualifier.encodeTo(builder, sharedIds, false, indent);
                        builder.append('.');
                    }
                    node.findField("name").encodeTo(builder, sharedIds, false, indent);
                }
                CanonicalValue subPath = node.findField("subPath");
                if (subPath != null) {
                    builder.append(", subPath=");
                    subPath.encodeTo(builder, sharedIds, false, indent);
                }
                builder.append(')');
            }
        },
        LITERAL {
            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("LITERAL[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append("](");
                node.findField("sql").encodeTo(builder, sharedIds, false, indent);
                builder.append(')');
            }
        },
        NULL {
            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("NULL(");
                node.findField("type").encodeTo(builder, sharedIds, false, indent);
                builder.append(')');
            }
        },
        CAST {
            @Override
            boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
                CanonicalValue child = node.findField("child");
                return child != null && child.isMultiLine(sharedIds, false);
            }

            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("CAST[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append("->");
                node.findField("targetType").encodeTo(builder, sharedIds, false, indent);
                builder.append("](");
                node.findField("child").encodeTo(builder, sharedIds, false, indent);
                builder.append(')');
            }
        },
        ROW_ID_HASH {
            @Override
            boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
                CanonicalList args = (CanonicalList) node.findField("args");
                return args != null && (args.values.size() > 1 || args.hasMultiLineElement(sharedIds));
            }

            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                CanonicalList args = (CanonicalList) node.findField("args");
                builder.append("ROW_ID_HASH");
                args.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        UNION_ALL {
            @Override
            boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
                return true;
            }

            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                CanonicalList arms = (CanonicalList) node.findField("arms");
                builder.append(NODE_UNION_ALL);
                arms.encodeArgsTo(builder, sharedIds, indent, true);
            }
        },
        FUNC {
            @Override
            boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
                CanonicalScalar fnName = (CanonicalScalar) node.findField("name");
                CanonicalList children = (CanonicalList) node.findField("children");
                if (children == null) {
                    return false;
                }
                return (fnName != null && "murmur_hash3_128".equals(fnName.value) && children.values.size() > 1)
                        || children.hasMultiLineElement(sharedIds);
            }

            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                CanonicalList children = (CanonicalList) node.findField("children");
                builder.append("FUNC[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append(",name=");
                node.findField("name").encodeTo(builder, sharedIds, false, indent);
                builder.append(']');
                children.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        AGG_FUNC {
            @Override
            boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
                CanonicalList children = (CanonicalList) node.findField("children");
                return children != null && children.hasMultiLineElement(sharedIds);
            }

            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                CanonicalList children = (CanonicalList) node.findField("children");
                builder.append("AGG_FUNC[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append(",name=");
                node.findField("name").encodeTo(builder, sharedIds, false, indent);
                builder.append(",distinct=");
                node.findField("distinct").encodeTo(builder, sharedIds, false, indent);
                builder.append(']');
                children.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        EXPR {
            @Override
            boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
                CanonicalList children = (CanonicalList) node.findField("children");
                return children != null && children.hasMultiLineElement(sharedIds);
            }

            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                CanonicalList children = (CanonicalList) node.findField("children");
                builder.append("EXPR[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append(']');
                children.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        GENERIC {
            @Override
            void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                    boolean inlineRoot, int indent) {
                appendEscaped(builder, node.name);
                builder.append('[');
                for (int i = 0; i < node.fields.size(); i++) {
                    if (i > 0) {
                        builder.append(", ");
                    }
                    CanonicalField field = node.fields.get(i);
                    appendEscaped(builder, field.name);
                    builder.append('=');
                    field.value.encodeTo(builder, sharedIds, false, indent);
                }
                builder.append(']');
            }
        };

        private static final Map<String, NodeKind> BY_NAME = new HashMap<>();

        static {
            for (NodeKind kind : values()) {
                if (kind != GENERIC) {
                    BY_NAME.put(kind.name(), kind);
                }
            }
        }

        static NodeKind of(String name) {
            return BY_NAME.getOrDefault(name, GENERIC);
        }

        boolean isMultiLine(CanonicalNode node, Map<CanonicalNode, String> sharedIds) {
            return false;
        }

        abstract void encodeTo(CanonicalNode node, StringBuilder builder, Map<CanonicalNode, String> sharedIds,
                boolean inlineRoot, int indent);
    }

    private static final class CanonicalNode implements CanonicalValue {
        private final String name;
        private final NodeKind kind;
        private final boolean isLeafExpr;
        private final List<CanonicalField> fields = new ArrayList<>();
        private int cachedHashCode;

        private CanonicalNode(String name, boolean isLeafExpr) {
            this.name = name;
            this.kind = NodeKind.of(name);
            this.isLeafExpr = isLeafExpr;
        }

        private static CanonicalNode node(String name) {
            return new CanonicalNode(name, false);
        }

        private static CanonicalNode leafNode(String name) {
            return new CanonicalNode(name, true);
        }

        private CanonicalNode field(String fieldName, Object value) {
            fields.add(new CanonicalField(fieldName, canonicalValue(value)));
            cachedHashCode = 0;
            return this;
        }

        private CanonicalValue findField(String fieldName) {
            for (CanonicalField field : fields) {
                if (field.name.equals(fieldName)) {
                    return field.value;
                }
            }
            return null;
        }

        @Override
        public boolean isMultiLine(Map<CanonicalNode, String> sharedIds, boolean inlineRoot) {
            if (!inlineRoot && sharedIds.containsKey(this)) {
                return false;
            }
            return kind.isMultiLine(this, sharedIds);
        }

        @Override
        public void encodeTo(StringBuilder builder, Map<CanonicalNode, String> sharedIds, boolean inlineRoot,
                int indent) {
            if (!inlineRoot) {
                String sharedId = sharedIds.get(this);
                if (sharedId != null) {
                    builder.append("REF(").append(sharedId).append(')');
                    return;
                }
            }
            kind.encodeTo(this, builder, sharedIds, inlineRoot, indent);
        }

        @Override
        public void forEachChildNode(java.util.function.Consumer<CanonicalNode> consumer) {
            for (CanonicalField field : fields) {
                if (field.value instanceof CanonicalNode) {
                    consumer.accept((CanonicalNode) field.value);
                } else {
                    field.value.forEachChildNode(consumer);
                }
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CanonicalNode)) {
                return false;
            }
            CanonicalNode other = (CanonicalNode) o;
            return isLeafExpr == other.isLeafExpr
                    && Objects.equals(name, other.name)
                    && Objects.equals(fields, other.fields);
        }

        @Override
        public int hashCode() {
            int h = cachedHashCode;
            if (h == 0) {
                h = Objects.hash(name, isLeafExpr, fields);
                cachedHashCode = h;
            }
            return h;
        }
    }

    private static final class CanonicalField {
        private final String name;
        private final CanonicalValue value;

        private CanonicalField(String name, CanonicalValue value) {
            this.name = name;
            this.value = value;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CanonicalField)) {
                return false;
            }
            CanonicalField other = (CanonicalField) o;
            return Objects.equals(name, other.name) && Objects.equals(value, other.value);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, value);
        }
    }

    private static void appendIndent(StringBuilder builder, int indent) {
        for (int i = 0; i < indent; i++) {
            builder.append("  ");
        }
    }

    private static void appendEscaped(StringBuilder builder, String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\':
                case '[':
                case ']':
                case '{':
                case '}':
                case ',':
                case '=':
                case ':':
                    builder.append('\\').append(c);
                    break;
                case '\n':
                    builder.append("\\n");
                    break;
                case '\r':
                    builder.append("\\r");
                    break;
                case '\t':
                    builder.append("\\t");
                    break;
                default:
                    builder.append(c);
                    break;
            }
        }
    }
}
