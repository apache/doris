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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearchLazyMaterialization;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.MatchAll;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.table.ExternalSearch;
import org.apache.doris.nereids.trees.expressions.functions.table.VectorSearch;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.SortPhase;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTopN;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.tablefunction.VectorSearchTableValuedFunction;
import org.apache.doris.thrift.TExternalSearchRequest;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.BitSet;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

public class MaterializeProbeVisitorTest {

    @Test
    public void testNestedTopNSkipsCollectorsWhenSortNeedsEveryOutput() {
        LazyMaterializeTopN rule = new LazyMaterializeTopN();
        SlotReference id = new SlotReference("id", IntegerType.INSTANCE);
        PhysicalOlapScan scan = mockBaseOlapScan(id);
        Mockito.when(scan.getAllChildrenTypes()).thenReturn(new BitSet());
        Mockito.when(scan.accept(rule, null)).thenReturn(scan);
        PhysicalTopN<?> inner = new PhysicalTopN<>(ImmutableList.of(new OrderKey(id, true, true)),
                1024, 1, SortPhase.GATHER_SORT, null, scan);
        PhysicalTopN<?> outer = new PhysicalTopN<>(ImmutableList.of(new OrderKey(id, false, false)),
                1024, 1, SortPhase.GATHER_SORT, null, inner);

        Assertions.assertSame(outer, rule.processRoot(outer, null));
        // The rewriter still visits the scan once. Only the subtree collectors would inspect its children.
        Mockito.verify(scan).accept(rule, null);
        Mockito.verify(scan, Mockito.never()).children();
    }

    @Test
    public void testNestedTopNReusesExternalSearchCheck() {
        LazyMaterializeTopN rule = new LazyMaterializeTopN();
        PhysicalTopN<Plan> inner = Mockito.mock(PhysicalTopN.class);
        PhysicalTopN<Plan> outer = Mockito.mock(PhysicalTopN.class);
        Plan scan = Mockito.mock(PhysicalOlapScan.class);
        Mockito.when(inner.child()).thenReturn(scan);
        Mockito.when(outer.child()).thenReturn(inner);
        Assertions.assertFalse(rule.hasExternalSearch(outer));
        Assertions.assertFalse(rule.hasExternalSearch(inner));
        Mockito.verify(inner).child();

        PhysicalTVFRelation search = Mockito.mock(PhysicalTVFRelation.class);
        Mockito.when(search.getFunction()).thenReturn(Mockito.mock(ExternalSearch.class));
        Plan join = Mockito.mock(Plan.class);
        Mockito.when(join.children()).thenReturn(ImmutableList.of(inner, search));
        Assertions.assertTrue(rule.hasExternalSearch(join));
        Mockito.verify(inner).child();
    }

    @Test
    public void testFileScanDefersInputUsedOnlyAboveTopN() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.supportsTopNLazyMaterialize()).thenReturn(true);
        PhysicalFileScan scan = Mockito.mock(PhysicalFileScan.class);
        Mockito.when(scan.getTable()).thenReturn(table);
        SlotReference slot = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("payload", Type.STRING), ImmutableList.of());
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(slot));
        Mockito.when(scan.getOperativeSlots()).thenReturn(ImmutableList.of(slot));

        MaterializeProbeVisitor probe = new MaterializeProbeVisitor();
        Assertions.assertTrue(probe.visitPhysicalCatalogRelation(scan,
                new MaterializeProbeVisitor.ProbeContext(slot)).isPresent());
        Assertions.assertFalse(probe.visitPhysicalCatalogRelation(scan,
                new MaterializeProbeVisitor.ProbeContext(slot, ImmutableSet.of(slot))).isPresent());
    }

    @Test
    public void testTvfDefersInputUsedOnlyAboveTopN() {
        PhysicalTVFRelation relation = mockSearchRelation(ConnectorSearchLazyMaterialization.TOP_LEVEL_COLUMNS);
        SlotReference slot = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), null,
                new Column("payload", Type.STRING), ImmutableList.of());
        Mockito.when(relation.getOutput()).thenReturn(ImmutableList.of(slot));
        Mockito.when(relation.getOperativeSlots()).thenReturn(ImmutableList.of(slot));

        MaterializeProbeVisitor probe = new MaterializeProbeVisitor();
        Assertions.assertTrue(probe.visitPhysicalTVFRelation(relation,
                new MaterializeProbeVisitor.ProbeContext(slot)).isPresent());
        Assertions.assertFalse(probe.visitPhysicalTVFRelation(relation,
                new MaterializeProbeVisitor.ProbeContext(slot, ImmutableSet.of(slot))).isPresent());
    }

    @Test
    public void testVectorFileScanCannotLoseItsRequestInALazyWrapper() {
        SlotReference slot = new SlotReference("value", IntegerType.INSTANCE);
        PhysicalFileScan scan = Mockito.mock(PhysicalFileScan.class);
        Mockito.when(scan.getVectorSearch()).thenReturn(Optional.of(new ConnectorVectorSearch(
                new TExternalSearchRequest(), "_distance", false, Optional.empty())));
        Assertions.assertFalse(new MaterializeProbeVisitor().visitPhysicalCatalogRelation(scan,
                new MaterializeProbeVisitor.ProbeContext(slot)).isPresent());
    }

    @Test
    public void testOlapScanRejectsRequiredMaterializedSlots() {
        SlotReference baseSlot = new SlotReference("a", IntegerType.INSTANCE).withColumn(new Column("a", Type.INT));
        PhysicalOlapScan scan = mockBaseOlapScan(baseSlot);

        Set<Slot> requiredMaterializedSlots = new HashSet<>();
        requiredMaterializedSlots.add(baseSlot);
        MaterializeProbeVisitor.ProbeContext context = new MaterializeProbeVisitor.ProbeContext(
                baseSlot, requiredMaterializedSlots);
        Optional<MaterializeSource> source = new MaterializeProbeVisitor().visitPhysicalOlapScan(scan, context);

        Assertions.assertFalse(source.isPresent());
    }

    @Test
    public void testOlapScanRejectsSequenceMapTable() {
        SlotReference baseSlot = new SlotReference("a", IntegerType.INSTANCE).withColumn(new Column("a", Type.INT));
        PhysicalOlapScan scan = mockBaseOlapScan(baseSlot);
        Mockito.when(scan.getTable().hasColumnSeqMapping()).thenReturn(true);

        MaterializeProbeVisitor.ProbeContext context = new MaterializeProbeVisitor.ProbeContext(baseSlot);
        Optional<MaterializeSource> source =
                new MaterializeProbeVisitor().visitPhysicalOlapScan(scan, context);

        Assertions.assertFalse(source.isPresent());
    }

    @Test
    public void testOlapScanCannotFetchComputedSlotByRowId() {
        SlotReference computed = new SlotReference("computed", IntegerType.INSTANCE);
        PhysicalOlapScan scan = mockBaseOlapScan(computed);
        Assertions.assertFalse(new MaterializeProbeVisitor().visitPhysicalOlapScan(scan,
                new MaterializeProbeVisitor.ProbeContext(computed)).isPresent());
    }

    @Test
    public void testOlapScanUsesRelationSlotWithAccessPaths() {
        SlotReference contextSlot = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference relationSlot = contextSlot.withColumn(new Column("a", Type.INT)).withAccessPaths(
                ImmutableList.of(ColumnAccessPath.data(ImmutableList.of("nested"))), ImmutableList.of());
        contextSlot = (SlotReference) contextSlot.withNullable(false);
        PhysicalOlapScan scan = mockBaseOlapScan(relationSlot);

        MaterializeProbeVisitor.ProbeContext context = new MaterializeProbeVisitor.ProbeContext(contextSlot);
        Optional<MaterializeSource> source = new MaterializeProbeVisitor().visitPhysicalOlapScan(scan, context);

        Assertions.assertTrue(source.isPresent());
        Assertions.assertSame(relationSlot, source.get().baseSlot);
        Assertions.assertEquals(relationSlot.getAllAccessPaths(), source.get().baseSlot.getAllAccessPaths());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFilterUsingIndexUsesRelationSlotWithAccessPaths() {
        ConnectContext oldContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().topNLazyMaterializationUsingIndex = true;
        context.setThreadLocalInfo();
        try {
            SlotReference contextSlot = new SlotReference("a", IntegerType.INSTANCE);
            SlotReference relationSlot = contextSlot.withAccessPaths(
                    ImmutableList.of(ColumnAccessPath.data(ImmutableList.of("nested"))), ImmutableList.of());
            contextSlot = (SlotReference) contextSlot.withNullable(false);
            PhysicalOlapScan scan = mockBaseOlapScan(relationSlot);

            PhysicalFilter<PhysicalOlapScan> filter = Mockito.mock(PhysicalFilter.class);
            Mockito.when(filter.child()).thenReturn(scan);
            Mockito.when(filter.getInputSlots()).thenReturn(ImmutableSet.of(contextSlot));

            MaterializeProbeVisitor.ProbeContext probeContext = new MaterializeProbeVisitor.ProbeContext(contextSlot);
            Optional<MaterializeSource> source =
                    new MaterializeProbeVisitor().visitPhysicalFilter(filter, probeContext);

            Assertions.assertTrue(source.isPresent());
            Assertions.assertSame(relationSlot, source.get().baseSlot);
            Assertions.assertEquals(relationSlot.getAllAccessPaths(), source.get().baseSlot.getAllAccessPaths());
        } finally {
            if (oldContext == null) {
                ConnectContext.remove();
            } else {
                oldContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testComplexProjectInputSlotsAreRequiredMaterialized() {
        SlotReference baseSlot = new SlotReference("a", IntegerType.INSTANCE);
        Alias complexAlias = new Alias(new Add(baseSlot, new IntegerLiteral(1)), "x");
        SlotReference aliasSlot = (SlotReference) complexAlias.toSlot();
        PhysicalProject<?> project = Mockito.mock(PhysicalProject.class);
        Mockito.when(project.getOutput()).thenReturn(ImmutableList.of(baseSlot, aliasSlot));
        Mockito.when(project.getProjects()).thenReturn(ImmutableList.of(baseSlot, complexAlias));
        Plan child = Mockito.mock(Plan.class);
        Mockito.when(project.child()).thenReturn(child);
        Mockito.when(child.accept(Mockito.any(MaterializeProbeVisitor.class),
                Mockito.any(MaterializeProbeVisitor.ProbeContext.class))).thenReturn(Optional.empty());

        Set<Slot> requiredMaterializedSlots = new HashSet<>();
        MaterializeProbeVisitor.ProbeContext context = new MaterializeProbeVisitor.ProbeContext(
                aliasSlot, requiredMaterializedSlots);
        Optional<MaterializeSource> source = new MaterializeProbeVisitor().visitPhysicalProject(project, context);

        Assertions.assertFalse(source.isPresent());
        Assertions.assertEquals(ImmutableList.of(baseSlot), ImmutableList.copyOf(requiredMaterializedSlots));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPushedDownAliasDoesNotRequireUnrelatedProjectInputs() {
        SlotReference baseSlot = new SlotReference("a", IntegerType.INSTANCE);
        SlotReference pushedDownSlot = new SlotReference("pushed", IntegerType.INSTANCE);
        Alias pushedDownAlias = new Alias(pushedDownSlot, "x");
        SlotReference aliasSlot = (SlotReference) pushedDownAlias.toSlot();
        PhysicalProject<?> project = Mockito.mock(PhysicalProject.class);
        Mockito.when(project.getOutput()).thenReturn(ImmutableList.of(baseSlot, aliasSlot));
        Mockito.when(project.getProjects()).thenReturn(ImmutableList.of(baseSlot, pushedDownAlias));
        Mockito.when(project.getInputSlots()).thenReturn(ImmutableSet.of(baseSlot, pushedDownSlot));
        Plan child = Mockito.mock(Plan.class);
        Mockito.when(project.child()).thenReturn(child);
        Mockito.when(child.accept(Mockito.any(MaterializeProbeVisitor.class),
                Mockito.any(MaterializeProbeVisitor.ProbeContext.class))).thenReturn(Optional.empty());

        Set<Slot> requiredMaterializedSlots = new HashSet<>();
        MaterializeProbeVisitor.ProbeContext context = new MaterializeProbeVisitor.ProbeContext(
                aliasSlot, requiredMaterializedSlots);
        Optional<MaterializeSource> source = new MaterializeProbeVisitor().visitPhysicalProject(project, context);

        Assertions.assertFalse(source.isPresent());
        Assertions.assertEquals(ImmutableSet.of(pushedDownSlot), requiredMaterializedSlots);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testIndexLazySlotsAreTheSlotsOnlyIndexPredicatesRead() {
        SlotReference body = new SlotReference("body", StringType.INSTANCE);
        SlotReference ts = new SlotReference("ts", IntegerType.INSTANCE);
        PhysicalOlapScan scan = mockBaseOlapScan(body);
        PhysicalFilter<PhysicalOlapScan> filter = Mockito.mock(PhysicalFilter.class);
        Mockito.when(filter.child()).thenReturn(scan);
        Mockito.when(filter.getConjuncts()).thenReturn(ImmutableSet.of(
                new MatchAny(body, new StringLiteral("error")), new GreaterThan(ts, new IntegerLiteral(1))));
        Assertions.assertEquals(ImmutableSet.of(body), MaterializeProbeVisitor.indexLazySlots(filter));

        // MATCH combined by OR and NOT is answered by the index as well.
        Mockito.when(filter.getConjuncts()).thenReturn(ImmutableSet.of(new Or(
                new MatchAll(body, new StringLiteral("disk node")),
                new Not(new MatchAny(body, new StringLiteral("error"))))));
        Assertions.assertEquals(ImmutableSet.of(body), MaterializeProbeVisitor.indexLazySlots(filter));

        // A conjunct evaluated row by row reads body as well, also inside an OR.
        Mockito.when(filter.getConjuncts()).thenReturn(ImmutableSet.of(
                new MatchAny(body, new StringLiteral("error")), new Like(body, new StringLiteral("%x%"))));
        Assertions.assertEquals(ImmutableSet.of(), MaterializeProbeVisitor.indexLazySlots(filter));
        Mockito.when(filter.getConjuncts()).thenReturn(ImmutableSet.of(new Or(
                new MatchAny(body, new StringLiteral("error")), new GreaterThan(ts, new IntegerLiteral(1)))));
        Assertions.assertEquals(ImmutableSet.of(), MaterializeProbeVisitor.indexLazySlots(filter));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFilterOverRollupKeepsPredicateSlotsMaterialized() {
        ConnectContext oldContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().topNLazyMaterializationUsingIndex = true;
        context.setThreadLocalInfo();
        try {
            SlotReference slot = new SlotReference("a", IntegerType.INSTANCE);
            PhysicalOlapScan scan = mockBaseOlapScan(slot);
            // A rollup is selected: its rows are not the base index rows the row-id points to.
            Mockito.when(scan.getSelectedIndexId()).thenReturn(2L);
            PhysicalFilter<PhysicalOlapScan> filter = Mockito.mock(PhysicalFilter.class);
            Mockito.when(filter.child()).thenReturn(scan);
            Mockito.when(filter.getInputSlots()).thenReturn(ImmutableSet.of(slot));

            Assertions.assertEquals(ImmutableSet.of(), MaterializeProbeVisitor.indexLazySlots(filter));
            Assertions.assertFalse(new MaterializeProbeVisitor().visitPhysicalFilter(
                    filter, new MaterializeProbeVisitor.ProbeContext(slot)).isPresent());
        } finally {
            if (oldContext == null) {
                ConnectContext.remove();
            } else {
                oldContext.setThreadLocalInfo();
            }
        }
    }

    private PhysicalOlapScan mockBaseOlapScan(SlotReference outputSlot) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getBaseIndexId()).thenReturn(1L);
        Mockito.when(table.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        // lazy materialization requires light_schema_change to be enabled
        Mockito.when(table.getEnableLightSchemaChange()).thenReturn(true);
        PhysicalOlapScan scan = Mockito.mock(PhysicalOlapScan.class);
        Mockito.when(scan.getSelectedIndexId()).thenReturn(1L);
        Mockito.when(scan.getTable()).thenReturn(table);
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(outputSlot));
        return scan;
    }

    @Test
    public void testPluginDrivenTableSupportedWhenConnectorDeclaresLazyTopN() {
        // Post-flip iceberg becomes a PluginDrivenExternalTable subclass (not in the legacy exact-class
        // SUPPORT_RELATION_TYPES set); it is admitted for Top-N lazy materialization only via the connector
        // capability.
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.supportsTopNLazyMaterialize()).thenReturn(true);
        PhysicalCatalogRelation relation = Mockito.mock(PhysicalCatalogRelation.class);
        Mockito.when(relation.getTable()).thenReturn(table);

        Assertions.assertTrue(new MaterializeProbeVisitor().checkRelationTableSupportedType(relation));
    }

    @Test
    public void testPluginDrivenTableUnsupportedWhenConnectorLacksLazyTopN() {
        // A plugin-driven table whose connector does NOT declare the capability (e.g. jdbc/es, which also
        // become PluginDrivenExternalTable) stays excluded — guards against a blanket isAssignableFrom that
        // would wrongly enable lazy materialization for row/passthrough connectors.
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.supportsTopNLazyMaterialize()).thenReturn(false);
        PhysicalCatalogRelation relation = Mockito.mock(PhysicalCatalogRelation.class);
        Mockito.when(relation.getTable()).thenReturn(table);

        Assertions.assertFalse(new MaterializeProbeVisitor().checkRelationTableSupportedType(relation));
    }

    @Test
    public void testSearchTableFunctionFollowsItsConnectorsLazyMaterialization() {
        // A search table function is admitted by what its connector decided, whatever the TVF's name or format.
        Assertions.assertTrue(new MaterializeProbeVisitor().checkTVFRelationTableSupportedType(
                mockSearchRelation(ConnectorSearchLazyMaterialization.TOP_LEVEL_COLUMNS)));
        Assertions.assertFalse(new MaterializeProbeVisitor().checkTVFRelationTableSupportedType(
                mockSearchRelation(ConnectorSearchLazyMaterialization.NONE)));
    }

    @Test
    public void testSearchTableFunctionKeepsNestedSubColumnInSearchPhase() {
        // TOP_LEVEL_COLUMNS fetches whole columns by row id: a projection of a nested field stays in the scan.
        PhysicalTVFRelation relation = mockSearchRelation(ConnectorSearchLazyMaterialization.TOP_LEVEL_COLUMNS);
        SlotReference nestedSlot = Mockito.mock(SlotReference.class);
        Mockito.when(nestedSlot.hasSubColPath()).thenReturn(true);
        // Backed by a base column, so only the nested access path keeps it in the scan.
        Mockito.when(nestedSlot.getOriginalColumn()).thenReturn(Optional.of(new Column("embedding", Type.INT)));
        Mockito.when(relation.getOutput()).thenReturn(ImmutableList.of(nestedSlot));

        Assertions.assertFalse(new MaterializeProbeVisitor().visitPhysicalTVFRelation(
                relation, new MaterializeProbeVisitor.ProbeContext(nestedSlot)).isPresent());
    }

    private PhysicalTVFRelation mockSearchRelation(ConnectorSearchLazyMaterialization lazyMaterialization) {
        VectorSearchTableValuedFunction searchFunction = Mockito.mock(VectorSearchTableValuedFunction.class);
        Mockito.when(searchFunction.getLazyMaterialization()).thenReturn(lazyMaterialization);
        VectorSearch function = Mockito.mock(VectorSearch.class);
        Mockito.when(function.getSearchFunction()).thenReturn(searchFunction);
        PhysicalTVFRelation relation = Mockito.mock(PhysicalTVFRelation.class);
        Mockito.when(relation.getFunction()).thenReturn(function);
        return relation;
    }
}
