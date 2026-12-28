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

package org.apache.doris.nereids.processor.post.materialize;

import org.apache.doris.analysis.ColumnAccessPath;
import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.processor.post.PlanPostProcessor;
import org.apache.doris.nereids.processor.post.Validator;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterialize;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSetOperation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTopN;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.tablefunction.ExternalFileTableValuedFunction;
import org.apache.doris.tablefunction.TableValuedFunctionIf;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;
import com.google.common.collect.ImmutableList;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Post rule to insert MaterializeNode for TopN lazy materialization.
 * Expression pull-up is handled by PullUpProjectExprUnderTopN in the logical phase.
 */
public class LazyMaterializeTopN extends PlanPostProcessor {
    private static final Logger LOG = LogManager.getLogger(LazyMaterializeTopN.class);
    private final Map<PhysicalTopN<?>, Boolean> externalSearchByTopN = new IdentityHashMap<>();

    @Override
    public Plan visitPhysicalTopN(PhysicalTopN<? extends Plan> topN, CascadesContext ctx) {
        try {
            Plan result = computeTopN(topN, ctx);
            if (result != topN) {
                if (SessionVariable.isFeDebug()) {
                    new Validator().processRoot(result, ctx);
                }
                // Stop at the first successful TopN on this path. Sibling branches can fetch independently.
                return result;
            }
        } catch (Exception e) {
            LOG.warn("lazy materialize topn failed", e);
            return topN;
        }
        // An inner TopN can still defer columns needed by this TopN, including its order keys.
        return super.visitPhysicalTopN(topN, ctx);
    }

    // Only TopNs can be queried again when the rewrite falls back to an inner sort.
    @VisibleForTesting
    boolean hasExternalSearch(Plan plan) {
        if (plan instanceof PhysicalTopN) {
            PhysicalTopN<?> topN = (PhysicalTopN<?>) plan;
            Boolean cached = externalSearchByTopN.get(topN);
            if (cached != null) {
                return cached;
            }
            boolean result = hasExternalSearch(topN.child());
            externalSearchByTopN.put(topN, result);
            return result;
        }
        if (MaterializeProbeVisitor.isExternalSearch(plan)) {
            return true;
        }
        for (Plan child : plan.children()) {
            if (hasExternalSearch(child)) {
                return true;
            }
        }
        return false;
    }

    private Plan computeTopN(PhysicalTopN<? extends Plan> topN, CascadesContext ctx) {
        // Keep the local sort directly below its merge or exchange. Only the final stage can fetch rows.
        if (topN.getSortPhase().isLocal()) {
            return topN;
        }
        // The threshold decides for the columns of tables, and a threshold of 0 or less turns it off. The columns of
        // a search table function below this TopN are fetched late when the search's connector allowed it.
        int threshold = SessionVariable.getTopNLazyMaterializationThreshold();
        boolean thresholdAdmitsTopN = threshold > 0 && threshold >= topN.getLimit();
        if (!thresholdAdmitsTopN && !hasExternalSearch(topN)) {
            return topN;
        }
        try {
            List<Slot> userVisibleOutput = ImmutableList.copyOf(topN.getOutput());
            List<Slot> effectiveOutput = ImmutableList.copyOf(topN.getOutput());
            Plan result = doComputeTopN(topN, ctx, effectiveOutput, thresholdAdmitsTopN);
            if (result == topN) {
                return topN;
            }
            result = new PhysicalProject(ImmutableList.copyOf(userVisibleOutput), null, result);
            return result;
        } catch (RuntimeException e) {
            LOG.warn("lazy materialize topn failed for plan: {}", topN.shapeInfo(), e);
            return topN;
        }
    }

    private Plan doComputeTopN(PhysicalTopN<? extends Plan> topN, CascadesContext ctx, List<Slot> effectiveOutput,
            boolean thresholdAdmitsTopN) {
        // The probe would reject every output at this sort, so skip the subtree walks.
        if (topN.getInputSlots().containsAll(effectiveOutput)) {
            return topN;
        }
        Map<Slot, MaterializeSource> materializeMap = new HashMap<>();
        List<Slot> materializedSlots = new ArrayList<>();
        Set<Slot> requiredMaterializedSlots = new HashSet<>();
        collectProjectAndScanInputs(topN.child(), requiredMaterializedSlots);
        collectRequiredAliasSources(topN, requiredMaterializedSlots);

        /*
         * Only dependencies of this TopN and its subtree require early materialization. The global
         * operative slots also include inputs of expressions already pulled above the TopN.
         * MaterializeProbeVisitor traces each output slot down to the source relation:
         *
         *   Project(b) -> TopN(order by id) -> Filter(a > 0) -> Scan(id, a, b, c)
         *
         * For id, the probe stops at TopN because id is in TopN.getInputSlots(); for a, it stops at Filter because
         * a is in Filter.getInputSlots(). Both return Optional.empty() and are appended to materializedSlots below.
         *
         * The probe only protects the slots the operators reference directly, so the columns those slots read
         * through identity aliases are protected by collectRequiredAliasSources above.
         */
        for (Slot slot : effectiveOutput) {
            Optional<MaterializeSource> source = computeMaterializeSource(topN, (SlotReference) slot,
                    requiredMaterializedSlots)
                    .filter(candidate -> thresholdAdmitsTopN
                            || MaterializeProbeVisitor.isExternalSearch(candidate.relation));
            if (source.isPresent()) {
                SlotReference baseSlot = source.get().baseSlot;
                if (baseSlot.hasSubColPath() || baseSlot.getAllAccessPaths().isPresent()) {
                    // An outer join can make a NOT NULL scan column nullable before the fetch.
                    slot = baseSlot.withExprId(slot.getExprId()).withNullable(slot.nullable());
                }
                materializeMap.put(slot, source.get());
            } else {
                materializedSlots.add(slot);
            }
        }
        // A lazy alias can share its base slot with another output that must be materialized for TopN.
        // Keep the alias materialized too, otherwise LazySlotPruning removes the base slot needed by that output.
        List<Slot> requiredOutputSlots = collectRequiredOutputSlots(
                materializeMap, requiredMaterializedSlots, new HashSet<>(materializedSlots));
        for (Slot slot : requiredOutputSlots) {
            if (materializeMap.remove(slot) != null) {
                materializedSlots.add(slot);
            }
        }

        List<Slot> lazyMaterializeSlots = filterSlotsForLazyMaterialization(materializeMap);
        if (lazyMaterializeSlots.isEmpty()) {
            return topN;
        }

        Map<Relation, List<Slot>> relationToLazySlotMap = new HashMap<>();
        for (Slot slot : lazyMaterializeSlots) {
            MaterializeSource source = materializeMap.get(slot);
            relationToLazySlotMap.computeIfAbsent(source.relation, relation -> new ArrayList<>()).add(slot);
        }

        Plan result = topN;
        BiMap<Relation, SlotReference> relationToRowId = HashBiMap.create(relationToLazySlotMap.size());
        HashSet<SlotReference> rowIdSet = new HashSet<>();
        StatementContext threadStatementContext = StatementScopeIdGenerator.getStatementContext();
        for (Relation relation : relationToLazySlotMap.keySet()) {
            // TopN lazy materialization relies on BE adding a GLOBAL_ROWID_COL to the
            // tablet schema. When light_schema_change=false, the table columns have
            // col_unique_id=-1, which causes BE to skip the schema rebuild from
            // columns_desc, so the GLOBAL_ROWID_COL is never added and the scan fails.
            if (relation instanceof CatalogRelation
                    && ((CatalogRelation) relation).getTable() instanceof OlapTable
                    && !((OlapTable) ((CatalogRelation) relation).getTable()).getEnableLightSchemaChange()) {
                LOG.debug("Skip TopN lazy materialization for table {} with light_schema_change=false",
                        ((CatalogRelation) relation).getTable().getName());
                return topN;
            }
            if (relation instanceof CatalogRelation) {
                CatalogRelation catalogRelation = (CatalogRelation) relation;
                Column rowIdCol = new Column(Column.GLOBAL_ROWID_COL + catalogRelation.getTable().getName(),
                        Type.STRING, false, AggregateType.REPLACE, false,
                        catalogRelation.getTable().getName() + ".global_row_id", false, Integer.MAX_VALUE);
                SlotReference rowIdSlot = SlotReference.fromColumn(threadStatementContext.getNextExprId(),
                        catalogRelation.getTable(), rowIdCol, catalogRelation.getQualifier());
                result = result.accept(new LazySlotPruning(), new LazySlotPruning.Context(
                        (PhysicalCatalogRelation) relation,
                        rowIdSlot, relationToLazySlotMap.get(relation)));
                relationToRowId.put(catalogRelation, rowIdSlot);
                rowIdSet.add(rowIdSlot);
            } else if (relation instanceof PhysicalTVFRelation) {
                PhysicalTVFRelation tvfRelation = (PhysicalTVFRelation) relation;
                Column rowIdCol = new Column(Column.GLOBAL_ROWID_COL + tvfRelation.getFunction().getName(),
                        Type.STRING, false, AggregateType.REPLACE, false,
                        tvfRelation.getFunction().getName() + ".global_row_id", false, Integer.MAX_VALUE);
                SlotReference rowIdSlot = SlotReference.fromColumn(threadStatementContext.getNextExprId(),
                        tvfRelation.getFunction().getTable(), rowIdCol, ImmutableList.of());
                result = result.accept(new LazySlotPruning(), new LazySlotPruning.Context(
                        (PhysicalTVFRelation) relation,
                        rowIdSlot, relationToLazySlotMap.get(relation)));
                relationToRowId.put(tvfRelation, rowIdSlot);
                rowIdSet.add(rowIdSlot);
            } else {
                throw new RuntimeException("LazyMaterializeTopN not support this relation." + relation);
            }
        }

        List<SlotReference> materializeInput = moveRowIdsToTail(result.getOutput(), rowIdSet);

        if (materializeInput == null) {
            // Row IDs are already at the tail in the correct order.
            // Keep materialized slots in the same order as the child tuple layout.
            List<Slot> reOrderedMaterializedSlots = new ArrayList<>();
            for (Slot slot : result.getOutput()) {
                if (rowIdSet.contains(slot)) {
                    break;
                }
                reOrderedMaterializedSlots.add(slot);
            }
            result = new PhysicalLazyMaterialize(result, result.getOutput(),
                    reOrderedMaterializedSlots, relationToLazySlotMap, relationToRowId, materializeMap,
                    null, ((AbstractPlan) result).getStats());
        } else {
            List<Slot> reOrderedMaterializedSlots = new ArrayList<>();
            for (Slot slot : materializeInput) {
                if (rowIdSet.contains(slot)) {
                    break;
                }
                reOrderedMaterializedSlots.add(slot);
            }
            result = new PhysicalProject(materializeInput, null, result);
            result = new PhysicalLazyMaterialize(result, materializeInput,
                    reOrderedMaterializedSlots, relationToLazySlotMap, relationToRowId, materializeMap,
                    null, ((AbstractPlan) result).getStats());
        }
        return result;
    }

    @VisibleForTesting
    static List<Slot> collectRequiredOutputSlots(Map<Slot, MaterializeSource> materializeMap,
            Set<Slot> requiredMaterializedSlots, Set<Slot> materializedSlots) {
        List<Slot> requiredOutputSlots = new ArrayList<>();
        for (Map.Entry<Slot, MaterializeSource> entry : materializeMap.entrySet()) {
            if (requiredMaterializedSlots.contains(entry.getKey())
                    || requiredMaterializedSlots.contains(entry.getValue().baseSlot)
                    || materializedSlots.contains(entry.getValue().baseSlot)) {
                requiredOutputSlots.add(entry.getKey());
            }
        }
        return requiredOutputSlots;
    }

    @VisibleForTesting
    static void collectProjectAndScanInputs(Plan plan, Set<Slot> requiredMaterializedSlots) {
        if (plan instanceof PhysicalProject) {
            PhysicalProject<?> project = (PhysicalProject<?>) plan;
            for (NamedExpression projectExpr : project.getProjects()) {
                if (projectExpr instanceof SlotReference
                        || projectExpr instanceof Alias && projectExpr.child(0) instanceof SlotReference) {
                    continue;
                }
                requiredMaterializedSlots.addAll(projectExpr.getInputSlots());
            }
        } else if (plan instanceof PhysicalFileScan
                && ((PhysicalFileScan) plan).getTable() instanceof PluginDrivenExternalTable) {
            PhysicalFileScan scan = (PhysicalFileScan) plan;
            PluginDrivenExternalTable table = (PluginDrivenExternalTable) scan.getTable();
            if (table.supportsTopNLazyMaterialize()) {
                Optional<Set<String>> earlyColumns = table.getTopnEarlyReadColumns(
                        MvccUtil.getSnapshotFromContext(table, scan.getTableSnapshot(), scan.getScanParams()));
                if (earlyColumns.isPresent()) {
                    // Iceberg uses the selected child IDs for its backend compatibility checks. The
                    // deferred slot copy loses those paths, so keep the original scan slot for nested reads.
                    collectEarlySlots(scan, earlyColumns.get(), table.usesFieldIdAccessPath(),
                            requiredMaterializedSlots);
                } else {
                    // A provider that only names keys during scan translation cannot yet prove a safe fetch.
                    requiredMaterializedSlots.addAll(scan.getOutput());
                }
            }
        } else if (plan instanceof PhysicalTVFRelation) {
            TableValuedFunctionIf function = ((PhysicalTVFRelation) plan).getFunction().getCatalogFunction();
            if (function instanceof ExternalFileTableValuedFunction) {
                List<String> keys = ((ExternalFileTableValuedFunction) function).getPathPartitionKeys();
                collectEarlySlots(plan, new HashSet<>(keys), false, requiredMaterializedSlots);
            }
        } else if (plan instanceof PhysicalCatalogRelation) {
            PhysicalCatalogRelation relation = (PhysicalCatalogRelation) plan;
            if (relation.getTable() instanceof OlapTable) {
                OlapTable table = (OlapTable) relation.getTable();
                if (KeysType.UNIQUE_KEYS.equals(table.getKeysType())
                        && !table.getTableProperty().getEnableUniqueKeyMergeOnWrite()
                        || KeysType.AGG_KEYS.equals(table.getKeysType())
                        || KeysType.PRIMARY_KEYS.equals(table.getKeysType())) {
                    for (Slot slot : relation.getOutput()) {
                        SlotReference slotReference = (SlotReference) slot;
                        if (slotReference.getOriginalColumn().isPresent()
                                && slotReference.getOriginalColumn().get().isKey()) {
                            requiredMaterializedSlots.add(slotReference);
                        }
                    }
                }
            }
            if (plan instanceof PhysicalOlapScan) {
                // A virtual expression is evaluated inside the scan and is absent from its getExpressions().
                // Keep both its result and its inputs, including references to other virtual columns.
                for (NamedExpression column : ((PhysicalOlapScan) plan).getVirtualColumns()) {
                    requiredMaterializedSlots.add(column.toSlot());
                    requiredMaterializedSlots.addAll(column.getInputSlots());
                }
            }
        }
        for (Plan child : plan.children()) {
            collectProjectAndScanInputs(child, requiredMaterializedSlots);
        }
    }

    private static void collectEarlySlots(Plan scan, Set<String> earlyColumns, boolean keepNestedFields,
            Set<Slot> requiredMaterializedSlots) {
        // Different splits can share a file and row ID but supply different partition values.
        for (Slot slot : scan.getOutput()) {
            SlotReference reference = (SlotReference) slot;
            Optional<Column> column = reference.getOriginalColumn();
            if (column.isPresent() && earlyColumns.contains(column.get().getName())
                    || keepNestedFields && hasNestedProjection(reference)) {
                requiredMaterializedSlots.add(slot);
            }
        }
    }

    private static boolean hasNestedProjection(SlotReference slot) {
        // A metadata path also ends in NULL or OFFSET. Neither suffix selects a child field.
        for (ColumnAccessPath path : slot.getAllAccessPaths().orElse(ImmutableList.of())) {
            int rootPathSize = path.getType() == ColumnAccessPathType.META ? 2 : 1;
            if (path.getPath().size() > rootPathSize) {
                return true;
            }
        }
        return slot.hasSubColPath();
    }

    /**
     * Keep the columns consumed below the TopN materialized during the scan, resolved through identity
     * aliases.
     *
     * <p>{@link MaterializeProbeVisitor} only protects the slot it is tracing: a slot consumed by an
     * operator on the way from the TopN down to the relation stops the probe, but the columns an
     * identity alias reads are never resolved. For
     *
     * <pre>
     *   OuterTopN(order by z)
     *     InnerTopN(order by x)
     *       Project(lazy_col AS x, lazy_col AS y, other_col AS z)
     *         OlapScan
     * </pre>
     *
     * probing the outer output {@code y} resolves to the base column {@code lazy_col}, so {@code lazy_col}
     * is classified lazy and {@link LazySlotPruning} removes it from the scan, while {@code lazy_col AS x}
     * below the outer TopN is still read by the inner TopN. The plan then references a slot its child no
     * longer produces and the final {@link Validator} rejects it. The same happens when an identity alias
     * is consumed by a filter, a join condition or any other operator that stays below the TopN.
     *
     * <p>Therefore every slot consumed by this TopN and by the operators below it (its own order keys, the
     * expressions of every descendant operator and the slots that are required materialized already) is
     * resolved through its identity alias chain. The one read that does not count is a filter reading its own
     * {@link MaterializeProbeVisitor#indexLazySlots}: {@link LazySlotPruning#visitPhysicalFilter} keeps those
     * slots in the scan for the predicate. Another operator that reads such a slot still needs it, as the join
     * does in
     *
     * <pre>
     *   TopN(order by k)
     *     HashJoin(body = s)
     *       Project(body, body AS y, k)
     *         TopN(order by k)
     *           Filter(body MATCH_ANY 'error')
     *             OlapScan
     * </pre>
     *
     * where probing the outer output {@code y} resolves to {@code body}. Project expressions are handled by
     * {@link #collectProjectAndScanInputs}, which knows that a transparent {@code Alias(Slot)} output may
     * still be fetched lazily.
     *
     * <p>A set operation is a boundary: {@link MaterializeProbeVisitor} never reports a lazy source for a
     * slot produced by a set operation, and {@link #collectIdentityAliasMap} stops at it, so the aliases
     * below a set operation are neither resolved nor reachable. If lazy materialization is ever extended
     * through set operations, the consumed slots have to be resolved per set operation branch instead.
     */
    private void collectRequiredAliasSources(PhysicalTopN<? extends Plan> topN,
            Set<Slot> requiredMaterializedSlots) {
        Map<Slot, Slot> aliasToChild = new HashMap<>();
        collectIdentityAliasMap(topN.child(), aliasToChild);

        Set<Slot> consumedSlots = new HashSet<>();
        collectConsumedSlots(topN, consumedSlots);
        consumedSlots.addAll(requiredMaterializedSlots);
        for (Slot slot : consumedSlots) {
            collectAliasChain(slot, aliasToChild, requiredMaterializedSlots);
        }
    }

    /** Collect the slots consumed by {@code plan} itself and by every operator below it. */
    private void collectConsumedSlots(Plan plan, Set<Slot> consumedSlots) {
        if (plan instanceof PhysicalSetOperation) {
            // Set operations are not materialized lazily, so nothing below them can be lazy either.
            return;
        }
        if (plan instanceof PhysicalFilter) {
            // The scan keeps producing the index lazy slots for the filter, so only the filter's other slots count.
            Set<Slot> indexLazySlots = MaterializeProbeVisitor.indexLazySlots((PhysicalFilter<?>) plan);
            for (Slot slot : plan.getInputSlots()) {
                if (!indexLazySlots.contains(slot)) {
                    consumedSlots.add(slot);
                }
            }
        } else if (!(plan instanceof PhysicalProject)) {
            // Project expressions are covered by collectProjectAndScanInputs, which keeps the input of a
            // transparent Alias(Slot) lazy because that alias output may still be fetched later.
            consumedSlots.addAll(plan.getInputSlots());
        }
        for (Plan child : plan.children()) {
            collectConsumedSlots(child, consumedSlots);
        }
    }

    /** Collect {@code alias slot -> child slot} for every identity Alias of the Projects under the TopN. */
    private void collectIdentityAliasMap(Plan plan, Map<Slot, Slot> aliasToChild) {
        if (plan instanceof PhysicalSetOperation) {
            // Set operations are not materialized lazily, so aliases below them are never reached.
            return;
        }
        if (plan instanceof PhysicalProject) {
            for (NamedExpression project : ((PhysicalProject<?>) plan).getProjects()) {
                if (project instanceof Alias && project.child(0) instanceof Slot) {
                    aliasToChild.putIfAbsent(project.toSlot(), (Slot) project.child(0));
                }
            }
        }
        for (Plan child : plan.children()) {
            collectIdentityAliasMap(child, aliasToChild);
        }
    }

    /** Add a slot together with every slot of its alias chain, so the column the chain ends at is protected. */
    @VisibleForTesting
    static void collectAliasChain(Slot slot, Map<Slot, Slot> aliasToChild, Set<Slot> requiredMaterializedSlots) {
        Set<Slot> visited = new HashSet<>();
        Slot current = slot;
        while (current != null && visited.add(current)) {
            requiredMaterializedSlots.add(current);
            current = aliasToChild.get(current);
        }
    }

    private List<SlotReference> moveRowIdsToTail(List<Slot> slots, Set<SlotReference> rowIds) {
        List<SlotReference> reArrangedSlots = new ArrayList<>();
        List<SlotReference> reArrangedRowIds = new ArrayList<>();
        boolean moved = false;
        boolean meetRowId = false;
        for (Slot slot : slots) {
            if (rowIds.contains(slot)) {
                if (!reArrangedRowIds.contains(slot)) {
                    reArrangedRowIds.add((SlotReference) slot);
                }
                meetRowId = true;
            } else {
                if (meetRowId) {
                    moved = true;
                }
                reArrangedSlots.add((SlotReference) slot);
            }
        }
        if (!moved) {
            return null;
        }
        reArrangedSlots.addAll(reArrangedRowIds);
        return reArrangedSlots;
    }

    private List<Slot> filterSlotsForLazyMaterialization(Map<Slot, MaterializeSource> materializeMap) {
        return new ArrayList<>(materializeMap.keySet());
    }

    private Optional<MaterializeSource> computeMaterializeSource(PhysicalTopN<? extends Plan> topN, SlotReference slot,
            Set<Slot> requiredMaterializedSlots) {
        MaterializeProbeVisitor probe = new MaterializeProbeVisitor();
        MaterializeProbeVisitor.ProbeContext context = new MaterializeProbeVisitor.ProbeContext(slot,
                requiredMaterializedSlots);
        return probe.visit(topN, context);
    }
}
