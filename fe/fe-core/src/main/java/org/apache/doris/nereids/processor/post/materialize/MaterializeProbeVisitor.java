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

import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.connector.spi.search.ConnectorSearchLazyMaterialization;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.processor.post.materialize.MaterializeProbeVisitor.ProbeContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CompoundPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.SearchExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.table.ExternalSearch;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterialize;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSetOperation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableSet;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * visitor to probe the slots which can perform lazy materialization
 */
public class MaterializeProbeVisitor extends DefaultPlanVisitor<Optional<MaterializeSource>, ProbeContext> {
    protected static final Logger LOG = LogManager.getLogger(MaterializeProbeVisitor.class);

    private static Set<Class> SUPPORT_RELATION_TYPES = ImmutableSet.of(
            OlapTable.class
    );

    /**
     * context
     */
    public static class ProbeContext {
        public SlotReference slot;
        public Set<Slot> requiredMaterializedSlots;

        /**
         * constructor
         */
        public ProbeContext(SlotReference slot) {
            this(slot, new HashSet<>());
        }

        public ProbeContext(SlotReference slot, Set<Slot> requiredMaterializedSlots) {
            this.slot = slot;
            this.requiredMaterializedSlots = requiredMaterializedSlots;
        }

    }

    /**
     * The predicate slots of {@code filter} that stay lazy above the TopN.
     *
     * <p>The scan evaluates the predicate of a filter directly above it, so a predicate slot only has to be
     * produced by the scan for the predicate and can be fetched again above the TopN instead of being
     * carried through it. By default that is done for the slots read only by conjuncts made of search() and
     * MATCH: the inverted index answers those, so where the segments have the index the scan does not read the
     * column, and only the rows that survive the TopN fetch it. With
     * {@code topn_lazy_materialization_using_index} it is done for every predicate slot. For
     *
     * <pre>
     *   filter(search('body:error') AND ts > '2026-01-01') -> scan(ts, body)
     * </pre>
     *
     * body stays lazy by default, ts only with the session variable.
     *
     * <p>This is the single definition of these slots: {@link MaterializeProbeVisitor#visitPhysicalFilter}
     * reports them as lazy sources, {@link LazySlotPruning#visitPhysicalFilter} keeps them out of the scan's
     * lazy slots (the scan still produces them for the predicate) and {@link LazyMaterializeTopN} does not count
     * the filter's read of them when it decides which slots stay materialized.
     */
    static Set<Slot> indexLazySlots(PhysicalFilter<? extends Plan> filter) {
        if (!(filter.child() instanceof PhysicalOlapScan)) {
            return ImmutableSet.of();
        }
        PhysicalOlapScan scan = (PhysicalOlapScan) filter.child();
        // As in visitPhysicalOlapScan: the row-id locates a row of the base index, and the table's storage
        // semantics must let one row-id reconstruct the row.
        if (scan.getSelectedIndexId() != scan.getTable().getBaseIndexId()
                || !supportOlapTopnLazyMaterialize(scan.getTable())) {
            return ImmutableSet.of();
        }
        if (SessionVariable.getTopNLazyMaterializationUsingIndex()) {
            return filter.getInputSlots();
        }
        Set<Slot> indexOnlySlots = new HashSet<>();
        Set<Slot> otherSlots = new HashSet<>();
        for (Expression conjunct : filter.getConjuncts()) {
            if (isIndexPredicate(conjunct)) {
                indexOnlySlots.addAll(conjunct.getInputSlots());
            } else {
                otherSlots.addAll(conjunct.getInputSlots());
            }
        }
        indexOnlySlots.removeAll(otherSlots);
        return indexOnlySlots;
    }

    // search() and MATCH, alone or combined by AND, OR and NOT: (body MATCH_ALL 'a b' OR body MATCH_ANY 'c').
    private static boolean isIndexPredicate(Expression expression) {
        if (expression instanceof SearchExpression || expression instanceof Match) {
            return true;
        }
        return (expression instanceof CompoundPredicate || expression instanceof Not)
                && expression.children().stream().allMatch(MaterializeProbeVisitor::isIndexPredicate);
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalFilter(PhysicalFilter<? extends Plan> filter,
                                                           ProbeContext context) {
        if (indexLazySlots(filter).contains(context.slot)) {
            Relation relation = (Relation) filter.child();
            return Optional.of(new MaterializeSource(
                    relation, findRelationOutputSlot(relation, context.slot).orElse(context.slot)));
        }
        return this.visit(filter, context);
    }

    @Override
    public Optional<MaterializeSource> visit(Plan plan, ProbeContext context) {
        if (plan.getInputSlots().contains(context.slot)) {
            return Optional.empty();
        }

        Plan next = null;
        for (Plan child : plan.children()) {
            if (child.getOutput().contains(context.slot)) {
                next = child;
                break;
            }
        }
        if (next == null) {
            return Optional.empty();
        } else {
            return next.accept(this, context);
        }
    }

    boolean checkRelationTableSupportedType(PhysicalCatalogRelation relation) {
        boolean supported = SUPPORT_RELATION_TYPES.contains(relation.getTable().getClass());
        if (!supported && relation.getTable() instanceof PluginDrivenExternalTable) {
            // Post-flip iceberg becomes PluginDrivenMvccExternalTable (not in the legacy exact-class set);
            // admit it via the connector capability instead of the legacy IcebergExternalTable.class member.
            // Row/passthrough plugin connectors (jdbc/es) do not declare the capability, so they stay excluded.
            supported = ((PluginDrivenExternalTable) relation.getTable()).supportsTopNLazyMaterialize();
        }
        if (!supported) {
            return false;
        }

        if (relation.getTable() instanceof OlapTable) {
            return supportOlapTopnLazyMaterialize((OlapTable) relation.getTable());
        }
        return true;
    }

    /**
     * Whether an OLAP table can perform topn lazy materialization.
     *
     * <p>Three hard requirements:
     * <ul>
     *   <li>Not an AGG_KEYS table: aggregate tables cannot locate a single source row for a value.</li>
     *   <li>light_schema_change is enabled: lazy materialization appends a synthetic global row-id
     *       column to the scan and relies on the BE rebuilding the tablet schema from FE's
     *       columns_desc (keyed by column uniqueId). For non-light-schema-change tables every
     *       column's uniqueId is -1, so the BE keeps its own on-disk schema and never installs the
     *       synthetic row-id column. That path either fails with "field name is invalid" during the
     *       scan or silently returns NULL for the lazily-fetched columns. Disable the optimization
     *       for such tables and fall back to normal topn.</li>
     *   <li>No sequence-map: different value groups can come from different physical rows, while
     *       topn lazy materialization keeps only one row-id for each relation.</li>
     * </ul>
     */
    private static boolean supportOlapTopnLazyMaterialize(OlapTable table) {
        if (KeysType.AGG_KEYS.equals(table.getKeysType())) {
            return false;
        }
        if (!table.getEnableLightSchemaChange()) {
            return false;
        }
        if (table.hasColumnSeqMapping()) {
            return false;
        }
        return true;
    }

    boolean checkTVFRelationTableSupportedType(PhysicalTVFRelation tvfRelation) {
        if (isExternalSearch(tvfRelation)) {
            return lazyMaterializationOf(tvfRelation) != ConnectorSearchLazyMaterialization.NONE;
        }
        Map<String, String> properties = tvfRelation.getFunction().getTVFProperties().getMap();
        String functionName = tvfRelation.getFunction().getName();

        if (functionName.equals("local") || functionName.equals("s3") || functionName.equals("hdfs")) {
            if (properties.containsKey("format")
                    && (properties.get("format").equalsIgnoreCase("parquet")
                    || properties.get("format").equalsIgnoreCase("orc"))) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code plan} is the relation of a search table function, whose connector decides its lazy fetch. */
    static boolean isExternalSearch(Object plan) {
        return plan instanceof PhysicalTVFRelation
                && ((PhysicalTVFRelation) plan).getFunction() instanceof ExternalSearch;
    }

    private static ConnectorSearchLazyMaterialization lazyMaterializationOf(PhysicalTVFRelation search) {
        return ((ExternalSearch) search.getFunction()).getSearchFunction().getLazyMaterialization();
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalOlapScan(PhysicalOlapScan scan, ProbeContext context) {
        if (scan.getSelectedIndexId() != scan.getTable().getBaseIndexId()) {
            return Optional.empty();
        }
        // Reject OLAP tables whose storage semantics cannot be reconstructed from one row-id.
        OlapTable table = scan.getTable();
        if (!supportOlapTopnLazyMaterialize(table)) {
            return Optional.empty();
        }
        if (context.requiredMaterializedSlots.contains(context.slot)) {
            return Optional.empty();
        }
        return Optional.of(
                new MaterializeSource(scan, findRelationOutputSlot(scan, context.slot).orElse(context.slot)));
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalCatalogRelation(
            PhysicalCatalogRelation relation, ProbeContext context) {
        if (relation instanceof PhysicalFileScan && ((PhysicalFileScan) relation).getVectorSearch().isPresent()) {
            return Optional.empty();
        }
        if (checkRelationTableSupportedType(relation)
                    && relation.getOutput().contains(context.slot)
                    && !relation.getOperativeSlots().contains(context.slot)
                    && !context.requiredMaterializedSlots.contains(context.slot)) {
            // lazy materialize slot must be backed by a base column.
            if (context.slot.getOriginalColumn().isPresent()) {
                return Optional.of(new MaterializeSource(
                        relation, findRelationOutputSlot(relation, context.slot).orElse(context.slot)));
            } else {
                context.requiredMaterializedSlots.addAll(relation.getOutputSet());
                LOG.info("lazy materialize {} failed, because its column is empty", context.slot);
            }
        }
        return Optional.empty();
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalTVFRelation(
            PhysicalTVFRelation tvfRelation, ProbeContext context) {
        // A search that fetches whole top-level columns keeps a projection of a nested field in its scan.
        if (isExternalSearch(tvfRelation)
                && lazyMaterializationOf(tvfRelation) == ConnectorSearchLazyMaterialization.TOP_LEVEL_COLUMNS
                && context.slot.hasSubColPath()) {
            return Optional.empty();
        }
        if (checkTVFRelationTableSupportedType(tvfRelation) && tvfRelation.getOutput().contains(context.slot)
                && !tvfRelation.getOperativeSlots().contains(context.slot)
                && !context.requiredMaterializedSlots.contains(context.slot)) {
            // lazy materialize slot must be backed by a base column.
            if (context.slot.getOriginalColumn().isPresent()) {
                return Optional.of(new MaterializeSource(
                        tvfRelation, findRelationOutputSlot(tvfRelation, context.slot).orElse(context.slot)));
            } else {
                LOG.info("lazy materialize {} failed, because its column is empty", context.slot);
            }
        }

        return Optional.empty();
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalLazyMaterialize(
            PhysicalLazyMaterialize<? extends Plan> materialize, ProbeContext context) {
        return materialize.child().accept(this, context);
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalSetOperation(
            PhysicalSetOperation setOperation, ProbeContext context) {
        /*
          union_all could support lazy materialization, but there are efficiency issues in BE.
          And hence, all set operation are not support lazy materialization.
         */
        return Optional.empty();
    }

    @Override
    public Optional<MaterializeSource> visitPhysicalProject(
            PhysicalProject<? extends Plan> project, ProbeContext context) {
        int idx = project.getOutput().indexOf(context.slot);
        if (idx < 0) {
            return Optional.empty();
        }
        NamedExpression projectExpr = project.getProjects().get(idx);
        if (projectExpr instanceof SlotReference) {
            return project.child().accept(this, context);
        } else {
            // projectExpr is alias
            Alias alias = (Alias) projectExpr;
            if (alias.child() instanceof SlotReference && !SessionVariable.getTopNLazyMaterializationUsingIndex()) {
                SlotReference childSlot = (SlotReference) alias.child();
                ProbeContext childContext = new ProbeContext(childSlot, context.requiredMaterializedSlots);
                Optional<MaterializeSource> source = project.child().accept(this, childContext);
                if (!source.isPresent() && !childSlot.getOriginalColumn().isPresent()) {
                    context.requiredMaterializedSlots.addAll(project.getInputSlots());
                }
                return source;
            } else {
                for (Slot inputSlot : projectExpr.getInputSlots()) {
                    context.requiredMaterializedSlots.add(inputSlot);
                    if (inputSlot instanceof SlotReference) {
                        ProbeContext childContext = new ProbeContext((SlotReference) inputSlot,
                                context.requiredMaterializedSlots);
                        project.child().accept(this, childContext);
                    }
                }
                return Optional.empty();
            }
        }
    }

    private Optional<SlotReference> findRelationOutputSlot(Relation relation, SlotReference contextSlot) {
        return relation.getOutput().stream()
                .filter(slot -> slot instanceof SlotReference && slot.equals(contextSlot))
                .map(slot -> (SlotReference) slot)
                .findFirst();
    }

}
