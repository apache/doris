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
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnionAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.logical.LogicalWorkTableReference;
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
    private boolean logicalOnly;
    private Plan logicalRoot;
    // Share the retry budget across nested recursive terms to bound planner work.
    private int remainingRecursiveRevisits = 8;

    // Validation must see metadata-only accesses before physical pruning normalizes them.
    Map<Slot, List<CollectAccessPathResult>> collectLogicalPaths(Plan root, StatementContext context) {
        logicalOnly = true;
        logicalRoot = root;
        return collect(root, context);
    }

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
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, false, skipMetaPath, logicalOnly);
        // UNNEST keeps its join predicates on the generator. A column used only
        // there still needs values before we can classify an output as unused.
        generate.getConjuncts().forEach(exprCollector::collect);
        for (int i = 0; i < output.size(); i++) {
            Slot generatorOutput = output.get(i);
            Function function = generators.get(i);
            Collection<CollectAccessPathResult> accessPaths = allSlotToAccessPaths.get(
                    generatorOutput.getExprId().asInt());
            if (logicalOnly) {
                // An unused generated value contributes only cardinality. Drop its
                // marker before interpreting paths as fields of a synthetic tuple.
                accessPaths = accessPaths.stream().filter(access -> !access.isUnused()).toList();
            }
            if (function instanceof Explode || function instanceof ExplodeOuter) {
                if (accessPaths.isEmpty()) {
                    function.children().forEach(exprCollector::collectGeneratorCardinality);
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
                            } else if (logicalOnly && argument.getDataType().isArrayType()) {
                                // Every array contributes offsets, even when only another
                                // argument supplies projected values.
                                exprCollector.collectGeneratorCardinality(argument);
                            }
                        }
                    }
                    for (CollectAccessPathResult accessPath : accessPaths) {
                        List<String> path = accessPath.getPath();
                        if (function.arity() == 1) {
                            // $c$1.VALUES.b
                            CollectorContext argumentContext = new CollectorContext(context, false);
                            argumentContext.setType(accessPath.getType());
                            if (!isNestedGroupVariant(function.child(0))) {
                                argumentContext.getAccessPathBuilder().addSuffix(AccessPathInfo.ACCESS_ALL);
                            }
                            argumentContext.getAccessPathBuilder().addSuffix(path.subList(1, path.size()));
                            function.child(0).accept(exprCollector, argumentContext);
                            continue;
                        } else if (isPairNullCheck(accessPath)) {
                            // The synthetic NULL marker is not a colN field. Only offsets are needed.
                            function.children().forEach(exprCollector::collectGeneratorCardinality);
                            continue;
                        } else if (path.size() >= 2) {
                            // $c$1.col1.VALUES.b will be extract 'col1'
                            String colName = path.get(1);
                            // extract '1' in 'col1'
                            int colIndex = Integer.parseInt(colName.substring(StructLiteral.COL_PREFIX.length())) - 1;
                            CollectorContext argumentContext = new CollectorContext(context, false);
                            argumentContext.setType(accessPath.getType());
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
                    function.children().forEach(exprCollector::collectGeneratorCardinality);
                } else {
                    for (CollectAccessPathResult accessPath : accessPaths) {
                        List<String> path = accessPath.getPath();
                        if (isPairNullCheck(accessPath)) {
                            // Testing the pair itself does not read the map's keys or values.
                            exprCollector.collectGeneratorCardinality(function.child(0));
                            continue;
                        }
                        if (path.size() >= 2) {
                            if (path.get(1).equalsIgnoreCase(StructLiteral.COL_PREFIX + "1")) {
                                // key
                                for (Expression child : function.children()) {
                                    CollectorContext argumentContext = new CollectorContext(context, false);
                                    argumentContext.setType(accessPath.getType());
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
                                    argumentContext.setType(accessPath.getType());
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
                    function.children().forEach(exprCollector::collectGeneratorCardinality);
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
                                argumentContext.setType(accessPath.getType());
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
                                exprCollector.collectGeneratorCardinality(function.child(j));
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

    private static boolean isPairNullCheck(CollectAccessPathResult access) {
        return access.getType() == ColumnAccessPathType.META && access.getPath().size() == 2
                && AccessPathInfo.ACCESS_NULL.equals(access.getPath().get(1));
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
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, false, skipMetaPath, logicalOnly);
        if (logicalOnly) {
            // A sibling expression may only discard this slot. Record direct
            // outputs first so their demand is independent of projection order.
            for (NamedExpression output : project.getProjects()) {
                if (output instanceof Slot && !allSlotToAccessPaths.containsKey(output.getExprId().asInt())) {
                    exprCollector.collect(output);
                }
            }
        }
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
                            new CollectAccessPathResult(
                                    replaceSlotNamePath,
                                    outerSlotAccessPath.isPredicate(),
                                    outerSlotAccessPath.getType()
                            )
                    );
                }
            } else {
                collectOutput(exprCollector, output);
            }
        }
        return project.child().accept(this, context);
    }

    private void collectOutput(AccessPathExpressionCollector collector, NamedExpression output) {
        // Normalization introduces aliases at projects, aggregates and windows. Crossing any of
        // these boundaries must preserve the consumer's field path, including metadata-only reads.
        if (logicalOnly && output instanceof Alias && allSlotToAccessPaths.containsKey(output.getExprId().asInt())) {
            for (CollectAccessPathResult access : allSlotToAccessPaths.get(output.getExprId().asInt())) {
                collector.collectProjected(output.child(0), output.getDataType(), access);
            }
        } else {
            collector.collect(output);
        }
    }

    @Override
    public Void visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, StatementContext context) {
        if (!logicalOnly) {
            return visit(repeat, context);
        }
        // GROUPING SETS compares grouping keys, but repeats other slots without reading their children.
        AccessPathExpressionCollector collector = new AccessPathExpressionCollector(
                context, allSlotToAccessPaths, false, skipMetaPath, true);
        repeat.getGroupByExpressions().forEach(collector::collect);
        repeat.getOutputExpressions().stream().filter(output -> !(output instanceof Slot))
                .forEach(output -> collectOutput(collector, output));
        return repeat.child().accept(this, context);
    }

    @Override
    public Void visitLogicalWindow(LogicalWindow<? extends Plan> window, StatementContext context) {
        AccessPathExpressionCollector collector = new AccessPathExpressionCollector(
                context, allSlotToAccessPaths, false, skipMetaPath, logicalOnly);
        window.getWindowExpressions().forEach(output -> collectOutput(collector, output));
        return window.child().accept(this, context);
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
        AccessPathExpressionCollector collector = new AccessPathExpressionCollector(
                context, allSlotToAccessPaths, false, skipMetaPath, logicalOnly);
        aggregate.getGroupByExpressions().forEach(collector::collect);
        aggregate.getOutputExpressions().forEach(output -> collectOutput(collector, output));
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

            if (logicalOnly || shouldCollectAccessPath(outerSlot)) {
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
        // UNION ALL forwards values positionally. DISTINCT consumes entire values for equality.
        // Keep these paths out of physical pruning, which must also handle complex literals.
        if (logicalOnly && union.getQualifier() == Qualifier.ALL) {
            AccessPathExpressionCollector expressions = new AccessPathExpressionCollector(
                    context, allSlotToAccessPaths, false, skipMetaPath, true);
            for (List<SlotReference> inputs : union.getRegularChildrenOutputs()) {
                forwardUnionPaths(expressions, union.getOutput(), inputs);
            }
        }
        for (Plan child : union.children()) {
            child.accept(this, context);
        }
        return null;
    }

    private void forwardUnionPaths(AccessPathExpressionCollector expressions, List<Slot> output,
            List<? extends Slot> inputs) {
        for (int i = 0; i < inputs.size(); i++) {
            // Scalar aliases can originate in nested fields. Propagate discarded copies as well as reads.
            Slot result = output.get(i);
            for (CollectAccessPathResult access : List.copyOf(allSlotToAccessPaths.get(result.getExprId().asInt()))) {
                expressions.collectProjected(inputs.get(i), result.getDataType(), access);
            }
        }
    }

    @Override
    public Void visitLogicalRecursiveUnion(LogicalRecursiveUnion<? extends Plan, ? extends Plan> union,
            StatementContext context) {
        if (!logicalOnly || union.getQualifier() != Qualifier.ALL
                || !(union.left() instanceof LogicalRecursiveUnionAnchor<?> anchor)) {
            return visit(union, context);
        }
        List<LogicalWorkTableReference> references = union.right().collectToList(
                plan -> plan instanceof LogicalWorkTableReference work && work.getCteId().equals(anchor.getCteId()));
        AccessPathExpressionCollector expressions = new AccessPathExpressionCollector(
                context, allSlotToAccessPaths, false, skipMetaPath, true);
        // A later iteration can swap a projected column with an initially unused one.
        // Start the latter as a discarded copy so its alias cannot force a whole-value read.
        for (Slot slot : union.getOutput()) {
            int id = slot.getExprId().asInt();
            // A constant outer projection can discard every output. A bare plan root,
            // on the other hand, returns its slots even without a consumer expression.
            if (logicalRoot.getOutputSet().contains(slot)) {
                expressions.collect(slot);
            } else if (!allSlotToAccessPaths.containsKey(id)) {
                allSlotToAccessPaths.put(id, new CollectAccessPathResult(
                        List.of(slot.getName()), false, ColumnAccessPathType.META));
            }
        }
        // A recursive filter or expression can read additional fields of the previous iteration.
        // Feed those demands back into both branches before collecting the anchor.
        while (true) {
            forwardUnionPaths(expressions, union.getOutput(), union.getRegularChildOutput(1));
            union.right().accept(this, context);
            int before = allSlotToAccessPaths.size();
            for (LogicalWorkTableReference work : references) {
                forwardUnionPaths(expressions, work.getOutput(), union.getOutput());
            }
            if (before == allSlotToAccessPaths.size()) {
                break;
            }
            if (remainingRecursiveRevisits-- <= 0) {
                // A growing recurrence must fall back to complete values, never a partial fixed point.
                return visit(union, context);
            }
        }
        forwardUnionPaths(expressions, union.getOutput(), union.getRegularChildOutput(0));
        return union.left().accept(this, context);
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
                        slot, logicalOnly ? List.copyOf(accessPaths)
                                : normalizeDataSkippingOnlyAccessPaths(accessPaths));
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
                = new AccessPathExpressionCollector(context, allSlotToAccessPaths, bottomPredicate,
                        skipMetaPath, logicalOnly);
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
