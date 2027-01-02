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

import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.rewrite.AccessPathExpressionCollector.CollectAccessPathResult;
import org.apache.doris.nereids.rules.rewrite.AccessPathExpressionCollector.CollectorContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.generator.Explode;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeMap;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeMapOuter;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeOuter;
import org.apache.doris.nereids.trees.expressions.functions.generator.PosExplode;
import org.apache.doris.nereids.trees.expressions.functions.generator.PosExplodeOuter;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.StructLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.types.NestedColumnPrunable;
import org.apache.doris.nereids.types.VariantType;

import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeSet;

/** AccessPathPlanCollector */
public class AccessPathPlanCollector extends DefaultPlanVisitor<Void, StatementContext> {
    private Multimap<Integer, CollectAccessPathResult> allSlotToAccessPaths = LinkedHashMultimap.create();
    private Map<Slot, List<CollectAccessPathResult>> scanSlotToAccessPaths = new LinkedHashMap<>();
    private boolean skipMetaPath;

    public void setSkipMetaPath(boolean skipMetaPath) {
        this.skipMetaPath = skipMetaPath;
    }

    public Map<Slot, List<CollectAccessPathResult>> collect(Plan root, StatementContext context) {
        root.accept(this, context);
        return scanSlotToAccessPaths;
    }

    private boolean shouldCollectAccessPath(Slot slot) {
        return slot.getDataType() instanceof NestedColumnPrunable
                || slot.getDataType().isVariantType()
                || slot.getDataType().isStringLikeType()
                || slot.nullable();
    }

    @Override
    public Void visitLogicalGenerate(LogicalGenerate<? extends Plan> generate, StatementContext context) {
        List<Function> generators = generate.getGenerators();
        List<Slot> output = generate.getGeneratorOutput();

        AccessPathExpressionCollector exprCollector
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, false, skipMetaPath);
        for (int i = 0; i < output.size(); i++) {
            Slot generatorOutput = output.get(i);
            Function function = generators.get(i);
            Collection<CollectAccessPathResult> accessPaths = allSlotToAccessPaths.get(
                    generatorOutput.getExprId().asInt());
            if (function instanceof Explode || function instanceof ExplodeOuter) {
                if (accessPaths.isEmpty()) {
                    // use the whole column
                    for (Expression child : function.children()) {
                        exprCollector.collect(child);
                    }
                } else if (function.arity() == 1
                        && function.child(0).getDataType().isVariantType()
                        && !isNestedGroupVariant(function.child(0))) {
                    // A generator may change the Variant container kind, which the legacy path
                    // cannot encode. Preserve the whole input container so residual values stay visible.
                    exprCollector.collect(function.child(0));
                } else {
                    if (function.arity() > 1) {
                        // Every argument of a multi-argument explode determines how many rows it
                        // generates, including one whose generated field is never read: in
                        // explode(v1, v2) AS (x1, x2), a row with v1 = [{"k":1}] and v2 = [1, 2]
                        // yields two rows even if only x1 is used. Keep the whole container of each
                        // ordinary Variant argument, not only of those whose field is referenced.
                        for (Expression argument : function.children()) {
                            if (argument.getDataType().isVariantType() && !isNestedGroupVariant(argument)) {
                                exprCollector.collect(argument);
                            }
                        }
                    }
                    for (CollectAccessPathResult accessPath : accessPaths) {
                        List<String> path = accessPath.getPath();
                        if (function.arity() == 1) {
                            // $c$1.VALUES.b
                            CollectorContext argumentContext = new CollectorContext(context, false);
                            argumentContext.inheritAccess(accessPath);
                            if (!isNestedGroupVariant(function.child(0))) {
                                argumentContext.getAccessPathBuilder().addSuffix(AccessPathInfo.ACCESS_ALL);
                            }
                            argumentContext.getAccessPathBuilder().addSuffix(path.subList(1, path.size()));
                            function.child(0).accept(exprCollector, argumentContext);
                            continue;
                        } else if (path.size() >= 2) {
                            // $c$1.col1.VALUES.b will be extract 'col1'
                            String colName = path.get(1);
                            // extract '1' in 'col1'
                            int colIndex = Integer.parseInt(colName.substring(StructLiteral.COL_PREFIX.length())) - 1;
                            CollectorContext argumentContext = new CollectorContext(context, false);
                            argumentContext.inheritAccess(accessPath);
                            if (function.child(colIndex).getDataType().isVariantType()
                                    && !isNestedGroupVariant(function.child(colIndex))) {
                                // Its whole container is collected above, so an output-field path
                                // must not narrow it.
                                continue;
                            } else if (function.child(colIndex).getDataType().isVariantType()) {
                                argumentContext.getAccessPathBuilder().addSuffix(path.subList(2, path.size()));
                            } else {
                                argumentContext.getAccessPathBuilder()
                                        .addSuffix(AccessPathInfo.ACCESS_ALL)
                                        .addSuffix(path.subList(2, path.size()));
                            }
                            function.child(colIndex).accept(exprCollector, argumentContext);
                            continue;
                        }
                        // use the whole column
                        for (Expression child : function.children()) {
                            exprCollector.collect(child);
                        }
                    }
                }
            } else if (function instanceof ExplodeMap || function instanceof ExplodeMapOuter) {
                if (accessPaths.isEmpty()) {
                    // use the whole column
                    for (Expression child : function.children()) {
                        exprCollector.collect(child);
                    }
                } else {
                    for (CollectAccessPathResult accessPath : accessPaths) {
                        List<String> path = accessPath.getPath();
                        if (path.size() >= 2) {
                            if (path.get(1).equalsIgnoreCase(StructLiteral.COL_PREFIX + "1")) {
                                // key
                                for (Expression child : function.children()) {
                                    CollectorContext argumentContext = new CollectorContext(context, false);
                                    argumentContext.inheritAccess(accessPath);
                                    argumentContext.getAccessPathBuilder()
                                            .addSuffix(AccessPathInfo.ACCESS_MAP_KEYS)
                                            .addSuffix(path.subList(2, path.size()));
                                    child.accept(exprCollector, argumentContext);
                                }
                                continue;
                            } else if (path.get(1).equalsIgnoreCase(StructLiteral.COL_PREFIX + "2")) {
                                // value
                                for (Expression child : function.children()) {
                                    CollectorContext argumentContext = new CollectorContext(context, false);
                                    argumentContext.inheritAccess(accessPath);
                                    argumentContext.getAccessPathBuilder()
                                            .addSuffix(AccessPathInfo.ACCESS_MAP_VALUES)
                                            .addSuffix(path.subList(2, path.size()));
                                    child.accept(exprCollector, argumentContext);
                                }
                                continue;
                            }
                        }
                        // use the whole column
                        exprCollector.collect(function.child(0));
                    }
                }
            } else if (function instanceof PosExplode || function instanceof PosExplodeOuter) {
                if (accessPaths.isEmpty()) {
                    // use the whole column
                    for (Expression child : function.children()) {
                        exprCollector.collect(child);
                    }
                } else {
                    boolean useWholeItem = false;
                    Set<Integer> prunedChildIndex = new TreeSet<>();
                    for (CollectAccessPathResult accessPath : accessPaths) {
                        List<String> path = accessPath.getPath();
                        if (path.size() >= 2) {
                            // $c$1.col1.VALUES.b will be extract 'col1'
                            String colName = path.get(1);
                            if (colName.startsWith(StructLiteral.COL_PREFIX)) {
                                // $c$1.col1.VALUES.b will be extract 'col1'
                                // extract '1' in 'col1'
                                int colIndex
                                        = Integer.parseInt(colName.substring(StructLiteral.COL_PREFIX.length())) - 1;
                                CollectorContext argumentContext = new CollectorContext(context, false);
                                argumentContext.inheritAccess(accessPath);
                                argumentContext.getAccessPathBuilder()
                                        .addSuffix(AccessPathInfo.ACCESS_ALL)
                                        .addSuffix(path.subList(2, path.size()));
                                function.child(colIndex).accept(exprCollector, argumentContext);
                                prunedChildIndex.add(colIndex);
                            }
                        } else {
                            useWholeItem = true;
                            break;
                        }
                    }
                    if (useWholeItem) {
                        // use the whole column
                        for (Expression child : function.children()) {
                            exprCollector.collect(child);
                        }
                    } else {
                        for (int j = 0; j < function.arity(); j++) {
                            if (!prunedChildIndex.contains(j)) {
                                exprCollector.collect(function.child(j));
                            }
                        }
                    }
                }
            } else {
                exprCollector.collect(function);
            }
        }
        return generate.child().accept(this, context);
    }

    // element_at keeps only the max sub-column count of a Variant input, so a NestedGroup argument
    // such as v['arr'] is recognized by the column its element_at chain reads.
    private static boolean isNestedGroupVariant(Expression argument) {
        Expression root = argument;
        while (root instanceof ElementAt && root.child(0).getDataType().isVariantType()) {
            root = root.child(0);
        }
        return root.getDataType() instanceof VariantType
                && ((VariantType) root.getDataType()).getEnableNestedGroup();
    }

    @Override
    public Void visitLogicalProject(LogicalProject<? extends Plan> project, StatementContext context) {
        AccessPathExpressionCollector exprCollector
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, false, skipMetaPath);
        for (NamedExpression output : project.getProjects()) {
            // e.g. select element_at(s, 'city') from (select s from tbl)a;
            // we will not treat the inner `s` access all path
            if (output instanceof Slot && allSlotToAccessPaths.containsKey(output.getExprId().asInt())) {
                continue;
            } else if (output instanceof Alias && output.child(0) instanceof Slot
                    && allSlotToAccessPaths.containsKey(output.getExprId().asInt())) {
                Slot innerSlot = (Slot) output.child(0);
                Collection<CollectAccessPathResult> outerSlotAccessPaths = allSlotToAccessPaths.get(
                        output.getExprId().asInt());
                for (CollectAccessPathResult outerSlotAccessPath : outerSlotAccessPaths) {
                    List<String> outerPath = outerSlotAccessPath.getPath();
                    List<String> replaceSlotNamePath = new ArrayList<>();
                    replaceSlotNamePath.add(innerSlot.getName());
                    if (outerPath.size() == 1 && innerSlot instanceof SlotReference
                            && ((SlotReference) innerSlot).hasSubColPath()) {
                        // A whole access to a derived subcolumn slot is whole only relative to that
                        // slot; preserve its physical leaf path when propagating to the scan slot.
                        replaceSlotNamePath.addAll(((SlotReference) innerSlot).getSubPath());
                    }
                    replaceSlotNamePath.addAll(outerPath.subList(1, outerPath.size()));
                    allSlotToAccessPaths.put(
                            innerSlot.getExprId().asInt(),
                            outerSlotAccessPath.withPath(replaceSlotNamePath));
                }
            } else {
                exprCollector.collect(output);
            }
        }
        // Column pruning leaves Project(1) above Generate for COUNT(*). This direct parent
        // proves that no generated value is consumed. An empty access-path list alone does
        // not prove that: an ordinary scalar slot can be used without a nested access path.
        if (!skipMetaPath && project.child() instanceof LogicalGenerate && project.getInputSlots().isEmpty()) {
            LogicalGenerate<?> generate = (LogicalGenerate<?>) project.child();
            if (canReadArrayOffsets(generate)) {
                // Like CARDINALITY(a), EXPLODE([7, NULL]) needs the length (2) even when an
                // element is NULL. Use the normal collector below Generate so a predicate
                // such as array_contains(a, 7) can still request the actual elements.
                CollectorContext offsets = new CollectorContext(context, false);
                offsets.setType(ColumnAccessPathType.META);
                offsets.getAccessPathBuilder().addSuffix(AccessPathInfo.ACCESS_OFFSET);
                generate.getGenerators().get(0).child(0).accept(exprCollector, offsets);
                return generate.child().accept(this, context);
            }
        }
        return project.child().accept(this, context);
    }

    private static boolean canReadArrayOffsets(LogicalGenerate<?> generate) {
        // A local predicate can read the generated value even if the parent drops it.
        // Computing the array (e.g. array_distinct(a)) can also require element data.
        if (!generate.getConjuncts().isEmpty() || generate.getGenerators().size() != 1) {
            return false;
        }
        Function function = generate.getGenerators().get(0);
        return function instanceof Explode && function.arity() == 1
                && function.child(0) instanceof SlotReference && function.child(0).getDataType().isArrayType();
    }

    @Override
    public Void visitLogicalFilter(LogicalFilter<? extends Plan> filter, StatementContext context) {
        boolean bottomFilter = filter.child().arity() == 0;
        collectByExpressions(filter, context, bottomFilter);
        return filter.child().accept(this, context);
    }

    @Override
    public Void visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, StatementContext context) {
        // Collect access paths from aggregate expressions (e.g. sum(length(str_col))) before
        // visiting children so that when the bottom project is processed next, str_col's offset
        // path is already recorded and the direct-DATA suppression guard can fire correctly.
        collectByExpressions(aggregate, context);
        return aggregate.child().accept(this, context);
    }

    @Override
    public Void visitLogicalCTEAnchor(
            LogicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor, StatementContext context) {
        // first, collect access paths in the outer slots, and propagate outer slot's access path to inner slots
        cteAnchor.right().accept(this, context);

        // second, push down access path in the inner slots
        cteAnchor.left().accept(this, context);
        return null;
    }

    @Override
    public Void visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, StatementContext context) {
        // propagate outer slot's access path to inner slots
        for (Entry<Slot, Slot> slots : cteConsumer.getConsumerToProducerOutputMap().entrySet()) {
            Slot outerSlot = slots.getKey();

            if (shouldCollectAccessPath(outerSlot)) {
                int outerSlotId = outerSlot.getExprId().asInt();
                int innerSlotId = slots.getValue().getExprId().asInt();
                allSlotToAccessPaths.putAll(innerSlotId, allSlotToAccessPaths.get(outerSlotId));
            }
        }
        return null;
    }

    @Override
    public Void visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> cteProducer, StatementContext context) {
        return cteProducer.child().accept(this, context);
    }

    @Override
    public Void visitLogicalUnion(LogicalUnion union, StatementContext context) {
        AccessPathExpressionCollector exprCollector
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, false, skipMetaPath);
        for (int i = 0; i < union.getOutputs().size(); i++) {
            NamedExpression output = union.getOutputs().get(i);
            // A bare CTE consumer can return a struct or map containing the array
            // that another consumer expands. It needs the complete value.
            if (!(output.getDataType() instanceof NestedColumnPrunable)) {
                continue;
            }
            Collection<CollectAccessPathResult> paths = allSlotToAccessPaths.get(output.getExprId().asInt());
            // ARRAY and MAP cardinality use the same root offsets. DISTINCT compares values.
            boolean metadataOnly = union.getQualifier() == Qualifier.ALL && !paths.isEmpty()
                    && paths.stream().allMatch(path -> path.getType() == ColumnAccessPathType.META
                            && path.getPath().size() == 2
                            && (output.getDataType().isArrayType()
                                    || (output.getDataType().isMapType()
                                            && AccessPathInfo.ACCESS_OFFSET.equals(path.getPath().get(1)))));
            for (List<SlotReference> inputs : union.getRegularChildrenOutputs()) {
                SlotReference input = inputs.get(i);
                if (!metadataOnly || !input.getDataType().equals(output.getDataType())) {
                    exprCollector.collect(input);
                    continue;
                }
                for (CollectAccessPathResult path : paths) {
                    CollectorContext metadata = new CollectorContext(context, false);
                    metadata.setType(ColumnAccessPathType.META);
                    // Keep the branch type aligned with the other inputs, including literals.
                    metadata.preserveType();
                    metadata.getAccessPathBuilder().addSuffix(path.getPath().get(1));
                    input.accept(exprCollector, metadata);
                }
            }
        }
        for (Plan child : union.children()) {
            child.accept(this, context);
        }
        return null;
    }

    @Override
    public Void visitLogicalOlapScan(LogicalOlapScan olapScan, StatementContext context) {
        OlapTable table = olapScan.getTable();
        KeysType keysType = table.getIndexMetaByIndexId(olapScan.getSelectedIndexId()).getKeysType();
        if (table instanceof OlapTableWrapper) {
            table = ((OlapTableWrapper) table).getOriginTable();
        } else if (table instanceof OlapTableStreamWrapper) {
            table = ((OlapTableStreamWrapper) table).getBaseTable();
        }
        for (Slot slot : olapScan.getOutput()) {
            if (!shouldCollectAccessPath(slot)) {
                continue;
            }
            Collection<CollectAccessPathResult> accessPaths = allSlotToAccessPaths.get(slot.getExprId().asInt());
            if (!accessPaths.isEmpty()) {
                Column column = slot instanceof SlotReference
                        ? ((SlotReference) slot).getOriginalColumn().orElse(null) : null;
                scanSlotToAccessPaths.put(slot, column != null && requiresStorageData(table, keysType, column)
                        ? normalizeDataSkippingOnlyAccessPaths(accessPaths) : new ArrayList<>(accessPaths));
            }
        }
        return null;
    }

    // Storage compares keys and sequences and aggregates values before evaluating the SQL expressions.
    private static boolean requiresStorageData(OlapTable table, KeysType keysType, Column column) {
        if (!column.isVisible()) {
            return true;
        }
        if (keysType == KeysType.AGG_KEYS) {
            // REPLACE selects by row order; REPLACE_IF_NOT_NULL also needs the null map, not the payload.
            return column.isKey() || !column.getAggregationType().isReplaceFamily();
        }
        if (keysType != KeysType.UNIQUE_KEYS) {
            return false;
        }
        if (column.isKey() && !table.getEnableUniqueKeyMergeOnWrite()) {
            return true;
        }
        String name = column.getName();
        TableProperty properties = table.getTableProperty();
        return name.equalsIgnoreCase(table.getSequenceMapCol())
                || (properties != null && properties.hasColumnSeqMapping()
                        && properties.getColumnSeqMapping().keySet().stream().anyMatch(name::equalsIgnoreCase));
    }

    @Override
    public Void visitLogicalFileScan(LogicalFileScan fileScan, StatementContext context) {
        for (Slot slot : fileScan.getOutput()) {
            if (!shouldCollectAccessPath(slot)) {
                continue;
            }
            Collection<CollectAccessPathResult> accessPaths = allSlotToAccessPaths.get(slot.getExprId().asInt());
            if (!accessPaths.isEmpty()) {
                scanSlotToAccessPaths.put(
                        slot, normalizeDataSkippingOnlyAccessPaths(accessPaths));
            }
        }
        return null;
    }

    @Override
    public Void visitLogicalTVFRelation(LogicalTVFRelation tvfRelation, StatementContext context) {
        for (Slot slot : tvfRelation.getOutput()) {
            if (!shouldCollectAccessPath(slot)) {
                continue;
            }
            Collection<CollectAccessPathResult> accessPaths = allSlotToAccessPaths.get(slot.getExprId().asInt());
            if (!accessPaths.isEmpty()) {
                scanSlotToAccessPaths.put(
                        slot, normalizeDataSkippingOnlyAccessPaths(accessPaths));
            }
        }
        return null;
    }

    @Override
    public Void visit(Plan plan, StatementContext context) {
        collectByExpressions(plan, context);

        for (Plan child : plan.children()) {
            child.accept(this, context);
        }
        return null;
    }

    private void collectByExpressions(Plan plan, StatementContext context) {
        collectByExpressions(plan, context, false);
    }

    private void collectByExpressions(Plan plan, StatementContext context, boolean bottomPredicate) {
        AccessPathExpressionCollector exprCollector
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, bottomPredicate, skipMetaPath);
        for (Expression expression : plan.getExpressions()) {
            exprCollector.collect(expression);
        }
    }

    static List<CollectAccessPathResult> normalizeDataSkippingOnlyAccessPaths(
            Collection<CollectAccessPathResult> accessPaths) {
        List<CollectAccessPathResult> normalizedAccessPaths = new ArrayList<>();
        for (CollectAccessPathResult accessPath : accessPaths) {
            List<String> path = accessPath.getPath();
            if (path.size() > 1 && accessPath.getType() == ColumnAccessPathType.META) {
                // Drop just the synthetic NULL/OFFSET suffix so ordinary subfield pruning still applies.
                normalizedAccessPaths.add(new CollectAccessPathResult(
                        new ArrayList<>(path.subList(0, path.size() - 1)),
                        accessPath.isPredicate(),
                        ColumnAccessPathType.DATA));
            } else {
                normalizedAccessPaths.add(accessPath);
            }
        }
        return normalizedAccessPaths;
    }
}
