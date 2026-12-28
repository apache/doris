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
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.table.Hdfs;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.tablefunction.ExternalFileTableValuedFunction;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class LazyMaterializeTopNTest {

    @Test
    public void testFileScanKeepsOnlySplitSuppliedPartitionKeys() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.supportsTopNLazyMaterialize()).thenReturn(true);
        Mockito.when(table.getTopnEarlyReadColumns(Optional.empty()))
                .thenReturn(Optional.of(ImmutableSet.of("file_id")));
        PhysicalFileScan scan = Mockito.mock(PhysicalFileScan.class);
        Mockito.when(scan.getTable()).thenReturn(table);
        Slot fileId = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("file_id", Type.INT), "alias", ImmutableList.of());
        Slot payload = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("payload", Type.STRING), "file_id", ImmutableList.of());
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(fileId, payload));
        Set<Slot> required = new HashSet<>();

        LazyMaterializeTopN.collectProjectAndScanInputs(scan, required);

        Assertions.assertEquals(ImmutableSet.of(fileId), required);

        Mockito.when(table.getTopnEarlyReadColumns(Optional.empty())).thenReturn(Optional.empty());
        required.clear();
        LazyMaterializeTopN.collectProjectAndScanInputs(scan, required);
        Assertions.assertEquals(ImmutableSet.of(fileId, payload), required);
    }

    @Test
    public void testIcebergKeepsNestedProjectionsInScan() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.supportsTopNLazyMaterialize()).thenReturn(true);
        Mockito.when(table.getTopnEarlyReadColumns(Optional.empty())).thenReturn(Optional.of(ImmutableSet.of()));
        PhysicalFileScan scan = Mockito.mock(PhysicalFileScan.class);
        Mockito.when(scan.getTable()).thenReturn(table);
        StructType type = new StructType(new StructField("existing", Type.STRING));
        SlotReference child = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("payload", type), ImmutableList.of()).withAccessPaths(
                        ImmutableList.of(ColumnAccessPath.data(ImmutableList.of("2", "3"))), ImmutableList.of());
        SlotReference childMeta = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("other", type), ImmutableList.of()).withAccessPaths(
                        ImmutableList.of(ColumnAccessPath.meta(ImmutableList.of("4", "5", "NULL"))),
                        ImmutableList.of());
        SlotReference whole = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("whole", type), ImmutableList.of()).withAccessPaths(
                        ImmutableList.of(ColumnAccessPath.data(ImmutableList.of("6"))), ImmutableList.of());
        SlotReference scalar = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("label", Type.STRING), ImmutableList.of()).withAccessPaths(
                        ImmutableList.of(ColumnAccessPath.meta(ImmutableList.of("8", "OFFSET"))), ImmutableList.of());
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(child, childMeta, whole, scalar));
        Set<Slot> required = new HashSet<>();

        LazyMaterializeTopN.collectProjectAndScanInputs(scan, required);
        Assertions.assertTrue(required.isEmpty());

        Mockito.when(table.usesFieldIdAccessPath()).thenReturn(true);
        LazyMaterializeTopN.collectProjectAndScanInputs(scan, required);
        Assertions.assertEquals(ImmutableSet.of(child, childMeta), required);
    }

    @Test
    public void testFileTvfKeepsOnlyDeclaredPathKeys() {
        ExternalFileTableValuedFunction function = Mockito.mock(ExternalFileTableValuedFunction.class);
        Mockito.when(function.getPathPartitionKeys()).thenReturn(ImmutableList.of("file_id"));
        Hdfs hdfs = Mockito.mock(Hdfs.class);
        Mockito.when(hdfs.getCatalogFunction()).thenReturn(function);
        PhysicalTVFRelation scan = Mockito.mock(PhysicalTVFRelation.class);
        Mockito.when(scan.getFunction()).thenReturn(hdfs);
        Slot fileId = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), null,
                new Column("file_id", Type.STRING), ImmutableList.of());
        Slot payload = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), null,
                new Column("payload", Type.STRING), ImmutableList.of());
        Mockito.when(scan.getOutput()).thenReturn(ImmutableList.of(fileId, payload));
        Set<Slot> required = new HashSet<>();

        LazyMaterializeTopN.collectProjectAndScanInputs(scan, required);

        Assertions.assertEquals(ImmutableSet.of(fileId), required);
    }

    @Test
    public void testAliasIsRequiredWhenItsBaseSlotIsMaterialized() {
        SlotReference baseSlot = new SlotReference("base", IntegerType.INSTANCE);
        Slot aliasSlot = new Alias(baseSlot, "alias").toSlot();
        SlotReference independentBaseSlot = new SlotReference("independent", IntegerType.INSTANCE);
        Slot independentAliasSlot = new Alias(independentBaseSlot, "independent_alias").toSlot();
        Relation relation = Mockito.mock(Relation.class);
        Map<Slot, MaterializeSource> materializeMap = ImmutableMap.of(
                aliasSlot, new MaterializeSource(relation, baseSlot),
                independentAliasSlot, new MaterializeSource(relation, independentBaseSlot));

        List<Slot> requiredOutputSlots = LazyMaterializeTopN.collectRequiredOutputSlots(
                materializeMap, ImmutableSet.of(), ImmutableSet.of(baseSlot));

        Assertions.assertEquals(ImmutableList.of(aliasSlot), requiredOutputSlots);
    }

    @Test
    public void testCollectAliasChainKeepsTheColumnsOrderKeysRead() {
        SlotReference baseSlot = new SlotReference("base", IntegerType.INSTANCE);
        Slot aliasSlot = new Alias(baseSlot, "alias").toSlot();
        Slot aliasOfAliasSlot = new Alias(aliasSlot, "alias_of_alias").toSlot();
        Map<Slot, Slot> aliasToChild = ImmutableMap.of(aliasOfAliasSlot, aliasSlot, aliasSlot, baseSlot);
        Set<Slot> requiredMaterializedSlots = new HashSet<>();

        LazyMaterializeTopN.collectAliasChain(aliasOfAliasSlot, aliasToChild, requiredMaterializedSlots);

        Assertions.assertEquals(
                ImmutableSet.of(aliasOfAliasSlot, aliasSlot, baseSlot), requiredMaterializedSlots);
    }

    @Test
    public void testCollectAliasChainStopsOnCycle() {
        // An alias chain must never keep the planner spinning, even if two slots share one ExprId.
        SlotReference baseSlot = new SlotReference("base", IntegerType.INSTANCE);
        Slot firstSlot = new Alias(baseSlot, "first").toSlot();
        Slot secondSlot = new Alias(baseSlot, "second").toSlot();
        Map<Slot, Slot> aliasToChild = ImmutableMap.of(firstSlot, secondSlot, secondSlot, firstSlot);
        Set<Slot> requiredMaterializedSlots = new HashSet<>();

        LazyMaterializeTopN.collectAliasChain(firstSlot, aliasToChild, requiredMaterializedSlots);

        Assertions.assertEquals(ImmutableSet.of(firstSlot, secondSlot), requiredMaterializedSlots);
    }
}
