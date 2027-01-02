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

package org.apache.doris.planner;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.InPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.catalog.CloudReplica;
import org.apache.doris.cloud.catalog.CloudTablet;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TOlapScanNode;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPartitionBoundary;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import org.apache.commons.collections4.map.CaseInsensitiveMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class OlapScanNodeTest {
    @Test
    public void testParseChangeTimestampRange() {
        DateTimeFormatter format = TimeUtils.getDatetimeFormatWithTimeZone();
        Assertions.assertEquals(0L, OlapScanNode.parseChangeTimestamp("0"));
        Assertions.assertEquals(1700000000000L,
                OlapScanNode.parseChangeTimestamp(format.format(Instant.ofEpochMilli(1700000000000L))));
        // The parser accepts whole seconds; these straddle the physical limit 35184372088831 ms.
        Assertions.assertEquals(35184372088000L,
                OlapScanNode.parseChangeTimestamp(format.format(Instant.ofEpochMilli(35184372088000L))));
        ParseException error = Assertions.assertThrows(ParseException.class,
                () -> OlapScanNode.parseChangeTimestamp(format.format(Instant.ofEpochMilli(35184372089000L))));
        Assertions.assertTrue(error.getMessage().contains("Timestamp exceeds supported TSO range"));
        Assertions.assertThrows(ParseException.class,
                () -> OlapScanNode.parseChangeTimestamp("4000-01-01 00:00:00"));
        Assertions.assertThrows(ParseException.class,
                () -> OlapScanNode.parseChangeTimestamp("9999-01-01 00:00:00"));
        Assertions.assertThrows(ParseException.class,
                () -> OlapScanNode.parseChangeTimestamp(format.format(Instant.ofEpochMilli(-1000L))));
        Assertions.assertThrows(ParseException.class, () -> OlapScanNode.parseChangeTimestamp("invalid"));
        Assertions.assertThrows(ParseException.class, () -> OlapScanNode.parseChangeTimestamp(null));
    }

    private MaterializedIndex createMaterializedIndex(List<Long> tabletIds) {
        MaterializedIndex index = new MaterializedIndex();
        List<Tablet> tablets = Lists.newArrayListWithExpectedSize(tabletIds.size());
        for (Long tabletId : tabletIds) {
            tablets.add(new LocalTablet(tabletId));
        }
        index.appendTablets(tablets);
        return index;
    }

    @Test
    public void testSelectedTabletRowsAcrossPartitions() throws Exception {
        MaterializedIndex index = createMaterializedIndex(List.of(1L, 2L, 3L));
        Tablet first = index.getTablet(1L);
        Tablet second = index.getTablet(2L);
        addReportedReplica(first, 11, 6, 2);
        addReportedReplica(first, 12, 5, 2);
        addReportedReplica(second, 13, 4, 2);
        OlapScanNode partial = initScan(2, Set.of(1L, 2L), index);
        Assertions.assertEquals(9, partial.getEstimatedScanRows());
        Assertions.assertEquals(2, partial.getSelectedSplitNum());

        MaterializedIndex full = createMaterializedIndex(List.of(4L, 5L));
        addReportedReplica(full.getTablet(4L), 14, 5, 2);
        addReportedReplica(full.getTablet(5L), 15, 7, 2);
        full.setRowCount(1);
        full.setRowCountReported(true);
        OlapScanNode scan = initScan(2, Set.of(1L, 2L, 4L, 5L), index, full);
        scan.setCardinalityAfterFilter(1);
        Assertions.assertEquals(21, scan.getEstimatedScanRows());
        Assertions.assertEquals(4, scan.getSelectedSplitNum());
        Assertions.assertEquals(100, scan.getCardinality());
        Assertions.assertEquals(1, scan.getCardinalityAfterFilter());
        scan.setLimit(3);
        Assertions.assertEquals(21, scan.getEstimatedScanRows());
    }

    @Test
    public void testMixedScanUsesCurrentTabletReportBeforeIndexRefresh() throws Exception {
        MaterializedIndex full = createMaterializedIndex(List.of(1L));
        full.setRowCount(1);
        full.setRowCountReported(true);
        LocalReplica replica = new LocalReplica(11L, 11L, ReplicaState.NORMAL, 3, 0);
        full.getTablet(1L).addReplica(replica, true);
        MaterializedIndex partial = createMaterializedIndex(List.of(2L, 3L, 4L, 5L));
        addReportedReplica(partial.getTablet(2L), 12, 1, 3);

        replica.updateRowCountReport(1, 2);
        OlapScanNode scan = initScan(3, Set.of(1L, 2L), full, partial);
        scan.setCardinality(1002);
        Assertions.assertEquals(1002, scan.getEstimatedScanRows());
        // The tablet has caught up, but the stats daemon is still waiting on other backends.
        replica.updateRowCountReport(101, 3);
        Assertions.assertEquals(102, scan.getEstimatedScanRows());
    }

    @Test
    public void testUnreportedOrStaleTabletFallsBackToScanEstimate() throws Exception {
        MaterializedIndex index = createMaterializedIndex(List.of(1L, 2L, 3L));
        Tablet first = index.getTablet(1L);
        Tablet second = index.getTablet(2L);
        addReportedReplica(first, 11, 5, 2);
        LocalReplica replica = new LocalReplica(12, 12L, ReplicaState.NORMAL, 2, 0);
        second.addReplica(replica, true);
        OlapScanNode scan = initScan(2, Set.of(1L, 2L), index);
        Assertions.assertEquals(100, scan.getEstimatedScanRows());
        // A previous version's empty report must not make this scan appear smaller.
        replica.updateRowCountReport(0, 1);
        Assertions.assertEquals(100, scan.getEstimatedScanRows());
        replica.updateRowCountReport(0, 2);
        Assertions.assertEquals(5, scan.getEstimatedScanRows());
        // A report published ahead of the read snapshot must not inflate this scan.
        replica.updateRowCountReport(120, 3);
        Assertions.assertEquals(100, scan.getEstimatedScanRows());
    }

    @Test
    public void testLaggingReplicaWithCurrentReportIsIgnoredInEitherOrder() {
        MaterializedIndex index = createMaterializedIndex(List.of(1L, 2L));
        for (Tablet tablet : index.getTablets()) {
            LocalReplica lagging = new LocalReplica(11L, 11L, ReplicaState.NORMAL, 1, 0);
            lagging.updateRowCountReport(1, 2);
            if (tablet.getId() == 1L) {
                tablet.addReplica(lagging, true);
                addReportedReplica(tablet, 12, 5, 2);
            } else {
                addReportedReplica(tablet, 12, 5, 2);
                tablet.addReplica(lagging, true);
            }
            Assertions.assertEquals(5,
                    new OlapScanNode.TabletSelection(index, 2, tablet.getReplicas()).reportedRows());
        }
    }

    @Test
    public void testBadReplicaIsIgnoredInEitherOrderAndCannotSupplyAZero() {
        MaterializedIndex index = createMaterializedIndex(List.of(1L, 2L));
        for (Tablet tablet : index.getTablets()) {
            LocalReplica bad = new LocalReplica(11L, 11L, ReplicaState.NORMAL, 2, 0);
            bad.updateRowCountReport(0, 2);
            bad.setBad(true);
            LocalReplica healthy = new LocalReplica(12L, 12L, ReplicaState.NORMAL, 2, 0);
            healthy.updateRowCountReport(101, 2);
            boolean badFirst = tablet.getId() == 1L;
            tablet.addReplica(badFirst ? bad : healthy, true);
            tablet.addReplica(badFirst ? healthy : bad, true);
            Assertions.assertEquals(101,
                    new OlapScanNode.TabletSelection(index, 2, tablet.getReplicas()).reportedRows());
            healthy.setBad(true);
            Assertions.assertEquals(OlapTable.UNKNOWN_ROW_COUNT,
                    new OlapScanNode.TabletSelection(index, 2, tablet.getReplicas()).reportedRows());
        }
    }

    @Test
    public void testOnlyPrunedEstimatesReadReportsAfterInit() throws Exception {
        MaterializedIndex index = createMaterializedIndex(List.of(1L, 2L));
        LocalReplica replica = Mockito.spy(new LocalReplica(11, 11, ReplicaState.NORMAL, 2, 0));
        replica.updateRowCountReport(7, 2);
        index.getTablet(1L).addReplica(replica, true);
        addReportedReplica(index.getTablet(2L), 12, 8, 2);
        OlapScanNode full = initScan(2, Set.of(), index);
        Assertions.assertEquals(100, full.getEstimatedScanRows());
        OlapScanNode pruned = initScan(2, Set.of(1L), index);
        Assertions.assertEquals(1, pruned.getSelectedSplitNum());
        Assertions.assertEquals(2, pruned.getTotalTabletsNum());
        Mockito.verify(replica, Mockito.never()).getRowCountReport();
        Assertions.assertEquals(7, pruned.getEstimatedScanRows());
        Mockito.verify(replica).getRowCountReport();
    }

    @Test
    public void testCloudTabletReadsRefreshedReportAndIndexFlag() {
        CloudTablet tablet = new CloudTablet(1L);
        CloudReplica replica = new CloudReplica(11L, -1L, ReplicaState.NORMAL, 2L, 0,
                10L, 20L, 30L, 50L, -1L);
        tablet.addReplica(replica, true);
        replica.updateRowCountReport(0, -1);
        MaterializedIndex index = new MaterializedIndex();
        OlapScanNode.TabletSelection selection = new OlapScanNode.TabletSelection(index, 2, tablet.getReplicas());
        Assertions.assertEquals(OlapTable.UNKNOWN_ROW_COUNT, selection.reportedRows());
        index.setRowCountReported(true);
        Assertions.assertEquals(0, selection.reportedRows());
        replica.updateRowCountReport(80, -1);
        Assertions.assertEquals(80, selection.reportedRows());
        index.setRowCountReported(false);
        Assertions.assertEquals(OlapTable.UNKNOWN_ROW_COUNT, selection.reportedRows());
    }

    private OlapScanNode initScan(long version, Set<Long> tabletIds, MaterializedIndex... indexes) throws Exception {
        try (MockedStatic<ConnectContext> context = scanContext(false)) {
            OlapScanNode scan = scanWithPartitions(version, indexes);
            scan.setNereidsPrunedTabletIds(tabletIds);
            scan.init();
            return scan;
        }
    }

    private MockedStatic<ConnectContext> scanContext(boolean pointQuery) {
        StatementContext statement = new StatementContext();
        statement.setShortCircuitQuery(pointQuery);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        Mockito.when(context.getStatementContext()).thenReturn(statement);
        Mockito.when(context.getState()).thenReturn(new QueryState());
        MockedStatic<ConnectContext> mocked = Mockito.mockStatic(ConnectContext.class);
        mocked.when(ConnectContext::get).thenReturn(context);
        return mocked;
    }

    private OlapScanNode scanWithPartitions(long version, MaterializedIndex... indexes) throws Exception {
        OlapScanNode scan = newBucketPruneScanNode();
        scan.setCardinality(100);
        OlapTable table = scan.getOlapTable();
        Column key = new Column("k", PrimitiveType.INT);
        Mockito.when(table.getBaseIndexId()).thenReturn(100L);
        Mockito.when(table.getPartitionInfo()).thenReturn(new SinglePartitionInfo());
        Mockito.when(table.getBaseSchemaKeyColumns()).thenReturn(List.of(key));
        List<Long> partitionIds = new ArrayList<>();
        Map<Long, Backend> backends = new HashMap<>();
        for (MaterializedIndex index : indexes) {
            long id = partitionIds.size() + 1L;
            partitionIds.add(id);
            Partition partition = mockPartition("p" + id);
            Mockito.when(partition.getId()).thenReturn(id);
            Mockito.when(partition.getVisibleVersion()).thenReturn(version);
            Mockito.when(partition.getDistributionInfo())
                    .thenReturn(new HashDistributionInfo(index.getTablets().size(), List.of(key)));
            Mockito.when(table.getPartition(id)).thenReturn(partition);
            Mockito.when(table.getPartitionIndex(partition, 100L)).thenReturn(index);
            for (Tablet tablet : index.getTablets()) {
                for (long backendId : tablet.getBackendIds()) {
                    Backend backend = new Backend(backendId, "127.0.0." + backendId, 9050);
                    backend.setAlive(true);
                    backend.setBePort(9060);
                    backends.put(backendId, backend);
                }
            }
        }
        Mockito.when(table.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.copyOf(backends));
        Mockito.when(table.getPartitionIds()).thenReturn(partitionIds);
        Mockito.when(table.selectNonEmptyPartitionIds(Mockito.eq(partitionIds), Mockito.any()))
                .thenReturn(partitionIds);
        scan.setSelectedPartitionIds(partitionIds);
        scan.setSelectedIndexInfo(100L, true, "");
        return scan;
    }

    @Test
    public void testCachedPointScanRebuildsOneOfFourBuckets() throws Exception {
        MaterializedIndex index = createMaterializedIndex(List.of(1L, 2L, 3L, 4L));
        for (Tablet tablet : index.getTablets()) {
            addReportedReplica(tablet, tablet.getId(), 1, 2);
        }
        try (MockedStatic<ConnectContext> context = scanContext(true)) {
            OlapScanNode scan = scanWithPartitions(2, index);
            scan.init();
            Assertions.assertEquals(4, scan.getSelectedSplitNum());
            long previous = -1;
            for (int key : List.of(0, 1)) {
                PartitionColumnFilter filter = new PartitionColumnFilter();
                filter.setLowerBound(new IntLiteral(key), true);
                filter.setUpperBound(new IntLiteral(key), true);
                scan.columnFilters.put("k", filter);
                List<TScanRangeLocations> ranges = scan.lazyEvaluateRangeLocations();
                Assertions.assertEquals(1, ranges.size());
                long current = ranges.get(0).getScanRange().getPaloScanRange().getTabletId();
                Assertions.assertNotEquals(previous, current);
                Assertions.assertEquals(List.of(current), scan.getScanTabletIds());
                Assertions.assertEquals(1, scan.getSelectedSplitNum());
                Assertions.assertEquals(4, scan.getTotalTabletsNum());
                Assertions.assertEquals(100, scan.getEstimatedScanRows());
                previous = current;
            }
        }
    }

    private void addReportedReplica(Tablet tablet, long id, long rows, long version) {
        LocalReplica replica = new LocalReplica(id, id, ReplicaState.NORMAL, version, 0);
        replica.updateRowCountReport(rows, version);
        tablet.addReplica(replica, true);
    }

    // columnA in (1) hashmode=3
    @Test
    public void testHashDistributionOneUser() throws AnalysisException {

        List<Long> tabletIds = Lists.newArrayList(0L, 1L, 2L);


        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("columnA", PrimitiveType.BIGINT));

        List<Expr> inList = Lists.newArrayList();
        inList.add(new IntLiteral(1));

        Expr compareExpr = new SlotRef(new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, "db", "tableName"),
                "columnA");
        InPredicate inPredicate = new InPredicate(compareExpr, inList, false);

        PartitionColumnFilter  columnFilter = new PartitionColumnFilter();
        columnFilter.setInPredicate(inPredicate);
        Map<String, PartitionColumnFilter> filterMap = new CaseInsensitiveMap();
        filterMap.put("COLUMNA", columnFilter);

        DistributionPruner partitionPruner  = new HashDistributionPruner(
                null,
                createMaterializedIndex(tabletIds),
                columns,
                filterMap,
                3,
                true);

        Collection<Long> ids = partitionPruner.prune();
        Assertions.assertEquals(ids.size(), 1);

        for (Long id : ids) {
            Assertions.assertEquals((1 & 0xffffffff) % 3, id.intValue());
        }
    }

    // columnA in (1, 2 ,3, 4, 5, 6) hashmode=3
    @Test
    public void testHashPartitionManyUser() throws AnalysisException {

        List<Long> tabletIds = Lists.newArrayList(0L, 1L, 2L);

        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("columnA", PrimitiveType.BIGINT));

        List<Expr> inList = Lists.newArrayList();
        inList.add(new IntLiteral(1));
        inList.add(new IntLiteral(2));
        inList.add(new IntLiteral(3));
        inList.add(new IntLiteral(4));
        inList.add(new IntLiteral(5));
        inList.add(new IntLiteral(6));

        Expr compareExpr = new SlotRef(new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, "db", "tableName"),
                "columnA");
        InPredicate inPredicate = new InPredicate(compareExpr, inList, false);

        PartitionColumnFilter  columnFilter = new PartitionColumnFilter();
        columnFilter.setInPredicate(inPredicate);
        Map<String, PartitionColumnFilter> filterMap = Maps.newHashMap();
        filterMap.put("columnA", columnFilter);

        DistributionPruner partitionPruner  = new HashDistributionPruner(
                null,
                createMaterializedIndex(tabletIds),
                columns,
                filterMap,
                3,
                true);

        Collection<Long> ids = partitionPruner.prune();
        Assertions.assertEquals(ids.size(), 3);
    }

    @Test
    public void testHashForIntLiteral() {
        { // CHECKSTYLE IGNORE THIS LINE
            PartitionKey hashKey = new PartitionKey();
            hashKey.pushColumn(new IntLiteral(1), PrimitiveType.BIGINT);
            long hashValue = hashKey.getHashValue();
            long mod = (int) ((hashValue & 0xffffffff) % 3);
            Assertions.assertEquals(mod, 1);
        } // CHECKSTYLE IGNORE THIS LINE
        { // CHECKSTYLE IGNORE THIS LINE
            PartitionKey hashKey = new PartitionKey();
            hashKey.pushColumn(new IntLiteral(2), PrimitiveType.BIGINT);
            long hashValue = hashKey.getHashValue();
            long mod = (int) ((hashValue & 0xffffffff) % 3);
            Assertions.assertEquals(mod, 0);
        } // CHECKSTYLE IGNORE THIS LINE
        { // CHECKSTYLE IGNORE THIS LINE
            PartitionKey hashKey = new PartitionKey();
            hashKey.pushColumn(new IntLiteral(3), PrimitiveType.BIGINT);
            long hashValue = hashKey.getHashValue();
            long mod = (int) ((hashValue & 0xffffffff) % 3);
            Assertions.assertEquals(mod, 0);
        } // CHECKSTYLE IGNORE THIS LINE
        { // CHECKSTYLE IGNORE THIS LINE
            PartitionKey hashKey = new PartitionKey();
            hashKey.pushColumn(new IntLiteral(4), PrimitiveType.BIGINT);
            long hashValue = hashKey.getHashValue();
            long mod = (int) ((hashValue & 0xffffffff) % 3);
            Assertions.assertEquals(mod, 1);
        } // CHECKSTYLE IGNORE THIS LINE
        { // CHECKSTYLE IGNORE THIS LINE
            PartitionKey hashKey = new PartitionKey();
            hashKey.pushColumn(new IntLiteral(5), PrimitiveType.BIGINT);
            long hashValue = hashKey.getHashValue();
            long mod = (int) ((hashValue & 0xffffffff) % 3);
            Assertions.assertEquals(mod, 2);
        } // CHECKSTYLE IGNORE THIS LINE
        { // CHECKSTYLE IGNORE THIS LINE
            PartitionKey hashKey = new PartitionKey();
            hashKey.pushColumn(new IntLiteral(6), PrimitiveType.BIGINT);
            long hashValue = hashKey.getHashValue();
            long mod = (int) ((hashValue & 0xffffffff) % 3);
            Assertions.assertEquals(mod, 2);
        } // CHECKSTYLE IGNORE THIS LINE
    }

    @Test
    public void testHasPartitionPredicateWithEquality() {
        TupleDescriptor tupleDescriptor = new TupleDescriptor(new TupleId(1));
        SlotDescriptor partitionSlot = addSlot(tupleDescriptor, 1, "p1");
        addSlot(tupleDescriptor, 2, "c1");

        List<Expr> conjuncts = Lists.newArrayList(new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(partitionSlot), new IntLiteral(1)));

        Assertions.assertTrue(ScanNode.containsPartitionPredicate(
                Lists.newArrayList(partitionSlot.getColumn()), tupleDescriptor, conjuncts, null));
    }

    @Test
    public void testHasPartitionPredicateWithInPredicate() {
        TupleDescriptor tupleDescriptor = new TupleDescriptor(new TupleId(1));
        SlotDescriptor partitionSlot = addSlot(tupleDescriptor, 1, "p1");
        addSlot(tupleDescriptor, 2, "c1");

        List<Expr> inList = Lists.newArrayList(new IntLiteral(1), new IntLiteral(2));
        List<Expr> conjuncts = Lists.newArrayList(new InPredicate(new SlotRef(partitionSlot), inList, false));

        Assertions.assertTrue(ScanNode.containsPartitionPredicate(
                Lists.newArrayList(partitionSlot.getColumn()), tupleDescriptor, conjuncts, null));
    }

    @Test
    public void testHasPartitionPredicateIgnoresNonPartitionColumn() {
        TupleDescriptor tupleDescriptor = new TupleDescriptor(new TupleId(1));
        SlotDescriptor partitionSlot = addSlot(tupleDescriptor, 1, "p1");
        SlotDescriptor nonPartitionSlot = addSlot(tupleDescriptor, 2, "c1");

        List<Expr> conjuncts = Lists.newArrayList(new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(nonPartitionSlot), new IntLiteral(1)));

        Assertions.assertFalse(ScanNode.containsPartitionPredicate(
                Lists.newArrayList(partitionSlot.getColumn()), tupleDescriptor, conjuncts, null));
    }

    @Test
    public void testRuntimeFilterPartitionBoundariesUsePlanningSnapshot() throws AnalysisException {
        long oldTargetPartitionId = 1L;
        long afterPartitionId = 2L;
        long replacementPartitionId = 3L;
        Column partitionColumn = new Column("event_date", PrimitiveType.INT);
        RangePartitionInfo partitionInfo = new RangePartitionInfo(Lists.newArrayList(partitionColumn));
        setRangePartitionItem(partitionInfo, oldTargetPartitionId, "20260721", "20260722");
        setRangePartitionItem(partitionInfo, afterPartitionId, "20260722", "20260723");

        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getName()).thenReturn("rfpp_queue_range_fact");
        Mockito.when(table.getDistributionColumnNames()).thenReturn(Collections.emptySet());
        Mockito.when(table.getPartitionInfo()).thenReturn(partitionInfo);

        Map<Long, Partition> livePartitions = new HashMap<>();
        livePartitions.put(oldTargetPartitionId, mockPartition("p_target"));
        livePartitions.put(afterPartitionId, mockPartition("p_after"));
        Mockito.when(table.getPartition(Mockito.anyLong()))
                .thenAnswer(invocation -> livePartitions.get(invocation.getArgument(0)));
        Mockito.when(table.getPartitions()).thenAnswer(invocation -> livePartitions.values());

        TupleDescriptor tupleDescriptor = new TupleDescriptor(new TupleId(1));
        tupleDescriptor.setTable(table);
        SlotDescriptor partitionSlot = new SlotDescriptor(new SlotId(1), tupleDescriptor.getId());
        partitionSlot.setColumn(partitionColumn);
        partitionSlot.setType(partitionColumn.getType());
        tupleDescriptor.addSlot(partitionSlot);

        OlapScanNode scanNode = new OlapScanNode(
                new PlanNodeId(1), tupleDescriptor, "rfppScanNode", ScanContext.EMPTY);
        scanNode.setSelectedPartitionIds(Lists.newArrayList(oldTargetPartitionId, afterPartitionId));
        scanNode.snapshotSelectedPartitionNames();
        scanNode.snapshotPartitionBoundariesForRuntimeFilter();

        // Simulate REPLACE PARTITION after planning but before Thrift serialization.
        partitionInfo.dropPartition(oldTargetPartitionId);
        setRangePartitionItem(partitionInfo, replacementPartitionId, "20260721", "20260722");
        livePartitions.remove(oldTargetPartitionId);
        livePartitions.put(replacementPartitionId, mockPartition("p_target"));

        scanNode.snapshotPartitionBoundariesForRuntimeFilter();
        TOlapScanNode thriftScanNode = new TOlapScanNode();
        scanNode.setPartitionBoundariesForRuntimeFilter(thriftScanNode);
        List<Long> serializedPartitionIds = thriftScanNode.getPartitionBoundaries().stream()
                .map(TPartitionBoundary::getPartitionId)
                .collect(Collectors.toList());

        Assertions.assertEquals(Lists.newArrayList(oldTargetPartitionId, afterPartitionId), serializedPartitionIds);

        Assertions.assertEquals("p_target,p_after", scanNode.getSelectedPartitionNamesForExplain());
    }

    @Test
    public void testIncrementalReadGetsVisibleVersionFromMetaService() throws Exception {
        long partitionId = 300L;
        long visibleVersion = 10L;
        CloudPartition partition = Mockito.mock(CloudPartition.class);
        Mockito.when(partition.getId()).thenReturn(partitionId);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getPartition(partitionId)).thenReturn(partition);

        OlapScanNode scanNode = Mockito.mock(OlapScanNode.class);
        Mockito.when(scanNode.getOlapTable()).thenReturn(table);
        Mockito.when(scanNode.getSelectedPartitionIds()).thenReturn(Lists.newArrayList(partitionId));
        Mockito.when(scanNode.getScanParams()).thenReturn(new TableScanParams(
                TableScanParams.INCREMENTAL_READ, Collections.emptyMap(), Collections.emptyList()));

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> mockedPartition = Mockito.mockStatic(CloudPartition.class)) {
            mockedConfig.when(Config::isNotCloudMode).thenReturn(false);
            mockedPartition.when(() -> CloudPartition.getSnapshotVisibleVersionFromMs(
                    Mockito.anyList(), Mockito.eq(true))).thenReturn(Lists.newArrayList(visibleVersion));

            ScanNode.setVisibleVersionForOlapScanNodes(Lists.newArrayList(scanNode));

            mockedPartition.verify(() -> CloudPartition.getSnapshotVisibleVersionFromMs(
                    Mockito.anyList(), Mockito.eq(true)));
            mockedPartition.verify(() -> CloudPartition.getSnapshotVisibleVersion(Mockito.anyList()),
                    Mockito.never());
        }

        Mockito.verify(scanNode).updateScanRangeVersions(Collections.singletonMap(partitionId, visibleVersion));
    }

    @Test
    public void testRuntimeFilterBucketMetadataAttachedOnceAcrossWorkers() throws Exception {
        OlapScanNode scanNode = newBucketPruneScanNode(10L);
        TPaloScanRange paloScanRange = scanNode.scanRangeLocations.get(0)
                .getScanRange().getPaloScanRange();
        Map<Long, Long> bucketInfo = getBucketInfo(scanNode);
        bucketInfo.put(10L, ((long) 4 << Integer.SIZE) | 2L);

        scanNode.setRuntimeFilterBucketPruneParameters();
        bucketInfo.clear();
        scanNode.setRuntimeFilterBucketPruneParameters();

        Assertions.assertEquals(2, paloScanRange.getBucketSeq());
        Assertions.assertEquals(4, paloScanRange.getBucketNum());
    }

    @Test
    public void testMissingRuntimeFilterBucketMetadataDisablesScanPruning() throws Exception {
        OlapScanNode scanNode = newBucketPruneScanNode(10L, 11L);
        TPaloScanRange firstScanRange = scanNode.scanRangeLocations.get(0)
                .getScanRange().getPaloScanRange();
        TPaloScanRange secondScanRange = scanNode.scanRangeLocations.get(1)
                .getScanRange().getPaloScanRange();
        Map<Long, Long> bucketInfo = getBucketInfo(scanNode);
        bucketInfo.put(10L, ((long) 4 << Integer.SIZE) | 2L);
        bucketInfo.put(11L, ((long) 4 << Integer.SIZE) | 3L);

        boolean previousEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            DebugPointUtil.addDebugPointWithValue(
                    OlapScanNode.MISSING_RF_BUCKET_METADATA_DEBUG_POINT, 11L);

            scanNode.setRuntimeFilterBucketPruneParameters();

            Assertions.assertFalse(firstScanRange.isSetBucketSeq());
            Assertions.assertFalse(firstScanRange.isSetBucketNum());
            Assertions.assertFalse(secondScanRange.isSetBucketSeq());
            Assertions.assertFalse(secondScanRange.isSetBucketNum());
        } finally {
            DebugPointUtil.removeDebugPoint(OlapScanNode.MISSING_RF_BUCKET_METADATA_DEBUG_POINT);
            Config.enable_debug_points = previousEnableDebugPoints;
        }
    }

    @Test
    public void testScanKeyBucketPruneEligibilityAndFullBucketOrdinals() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class, Mockito.RETURNS_DEEP_STUBS);
        SessionVariable session = new SessionVariable();
        Mockito.when(context.getSessionVariable()).thenReturn(session);
        try (MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            contexts.when(ConnectContext::get).thenReturn(context);
            OlapScanNode scanNode = newBucketPruneScanNode(10L, 11L);
            OlapTable table = scanNode.getOlapTable();
            Column key = new Column("address", Type.VARCHAR, true, null, false, null, "");
            Mockito.when(table.getBaseIndexId()).thenReturn(1L);
            Mockito.when(table.getPartitionInfo()).thenReturn(new SinglePartitionInfo());
            Mockito.when(table.getBaseSchema()).thenReturn(Lists.newArrayList(key));
            Mockito.when(table.getKeyColumnsByIndexId(1L)).thenReturn(Lists.newArrayList(key));
            Mockito.when(table.getDefaultDistributionInfo())
                    .thenReturn(new HashDistributionInfo(128, Lists.newArrayList(key)));
            scanNode.setSelectedIndexInfo(1L, true, "");
            getBucketInfo(scanNode).put(10L, ((long) 128 << Integer.SIZE) | 113L);
            getBucketInfo(scanNode).put(11L, ((long) 128 << Integer.SIZE) | 67L);

            TOlapScanNode node = new TOlapScanNode();
            scanNode.setScanKeyBucketPruneParameters(node);
            Assertions.assertTrue(node.isEnableScanKeyBucketPrune());
            Assertions.assertEquals(128, scanNode.scanRangeLocations.get(0)
                    .getScanRange().getPaloScanRange().getBucketNum());
            Assertions.assertEquals(113, scanNode.scanRangeLocations.get(0)
                    .getScanRange().getPaloScanRange().getBucketSeq());

            session.enableScanKeyBucketPrune = false;
            assertScanKeyBucketPruneDisabled(scanNode);
            session.enableScanKeyBucketPrune = true;
            key.setIsAllowNull(true);
            assertScanKeyBucketPruneDisabled(scanNode);
            key.setIsAllowNull(false);
            scanNode.setSelectedIndexInfo(2L, true, "");
            assertScanKeyBucketPruneDisabled(scanNode);
            scanNode.setSelectedIndexInfo(1L, true, "");
            Mockito.when(table.getKeyColumnsByIndexId(1L)).thenReturn(Lists.newArrayList(key, key));
            assertScanKeyBucketPruneDisabled(scanNode);
            Mockito.when(table.getKeyColumnsByIndexId(1L)).thenReturn(Lists.newArrayList(key));
            Column other = new Column("chain", Type.INT);
            Mockito.when(table.getDefaultDistributionInfo())
                    .thenReturn(new HashDistributionInfo(128, Lists.newArrayList(other)));
            assertScanKeyBucketPruneDisabled(scanNode);
            Mockito.when(table.getDefaultDistributionInfo())
                    .thenReturn(new HashDistributionInfo(128, Lists.newArrayList(key, other)));
            assertScanKeyBucketPruneDisabled(scanNode);
            Mockito.when(table.getDefaultDistributionInfo())
                    .thenReturn(new HashDistributionInfo(128, Lists.newArrayList(key)));
            Mockito.when(table.getPartitionInfo()).thenReturn(new RangePartitionInfo(Lists.newArrayList(key)));
            assertScanKeyBucketPruneDisabled(scanNode);
        }
    }

    @Test
    public void testScanKeyBucketPruneRequiresAllTabletMetadata() throws Exception {
        ConnectContext context = Mockito.mock(ConnectContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        try (MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            contexts.when(ConnectContext::get).thenReturn(context);
            OlapScanNode scanNode = newBucketPruneScanNode(10L, 11L);
            OlapTable table = scanNode.getOlapTable();
            Column key = new Column("address", Type.VARCHAR, true, null, false, null, "");
            Mockito.when(table.getBaseIndexId()).thenReturn(1L);
            Mockito.when(table.getPartitionInfo()).thenReturn(new SinglePartitionInfo());
            Mockito.when(table.getBaseSchema()).thenReturn(Lists.newArrayList(key));
            Mockito.when(table.getKeyColumnsByIndexId(1L)).thenReturn(Lists.newArrayList(key));
            Mockito.when(table.getDefaultDistributionInfo())
                    .thenReturn(new HashDistributionInfo(128, Lists.newArrayList(key)));
            scanNode.setSelectedIndexInfo(1L, true, "");
            getBucketInfo(scanNode).put(10L, ((long) 128 << Integer.SIZE) | 113L);
            assertScanKeyBucketPruneDisabled(scanNode);
            Assertions.assertFalse(scanNode.scanRangeLocations.get(0)
                    .getScanRange().getPaloScanRange().isSetBucketNum());
        }
    }

    private void assertScanKeyBucketPruneDisabled(OlapScanNode scanNode) {
        TOlapScanNode node = new TOlapScanNode();
        scanNode.setScanKeyBucketPruneParameters(node);
        Assertions.assertFalse(node.isSetEnableScanKeyBucketPrune());
    }

    private OlapScanNode newBucketPruneScanNode(long... tabletIds) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getName()).thenReturn("rf_bucket_fact");
        Mockito.when(table.getDistributionColumnNames()).thenReturn(Collections.emptySet());

        TupleDescriptor tupleDescriptor = new TupleDescriptor(new TupleId(1));
        tupleDescriptor.setTable(table);
        OlapScanNode scanNode = new OlapScanNode(
                new PlanNodeId(1), tupleDescriptor, "rfBucketScanNode", ScanContext.EMPTY);
        for (long tabletId : tabletIds) {
            TPaloScanRange paloScanRange = new TPaloScanRange();
            paloScanRange.setTabletId(tabletId);
            TScanRange scanRange = new TScanRange();
            scanRange.setPaloScanRange(paloScanRange);
            TScanRangeLocations locations = new TScanRangeLocations();
            locations.setScanRange(scanRange);
            scanNode.scanRangeLocations.add(locations);
        }
        return scanNode;
    }

    @SuppressWarnings("unchecked")
    private Map<Long, Long> getBucketInfo(OlapScanNode scanNode) throws Exception {
        java.lang.reflect.Field bucketInfoField =
                OlapScanNode.class.getDeclaredField("tabletId2BucketInfo");
        bucketInfoField.setAccessible(true);
        return (Map<Long, Long>) bucketInfoField.get(scanNode);
    }

    @Test
    public void testPointQueryBackendAlivePathsOnlyUseSelectedTabletBackends() {
        Backend firstBackend = backendWithDisks(1L, 11L, 12L);
        Backend secondBackend = backendWithDisks(2L, 21L, 22L);
        Backend unrelatedBackend = backendWithDisks(3L, 31L, 32L);
        Map<Long, Backend> backends = ImmutableMap.of(
                firstBackend.getId(), firstBackend,
                secondBackend.getId(), secondBackend,
                unrelatedBackend.getId(), unrelatedBackend);

        LocalTablet selectedTablet = new LocalTablet(10L);
        selectedTablet.addReplica(new LocalReplica(101L, firstBackend.getId(), 0, ReplicaState.NORMAL), true);
        selectedTablet.addReplica(new LocalReplica(102L, secondBackend.getId(), 0, ReplicaState.NORMAL), true);
        selectedTablet.addReplica(new LocalReplica(103L, 4L, 0, ReplicaState.NORMAL), true);

        Map<Long, Set<Long>> alivePathHashes = OlapScanNode.getBackendAlivePathHashes(
                backends, Lists.<Tablet>newArrayList(selectedTablet));

        Assertions.assertEquals(2, alivePathHashes.size());
        Assertions.assertEquals(Collections.singleton(11L), alivePathHashes.get(firstBackend.getId()));
        Assertions.assertEquals(Collections.singleton(21L), alivePathHashes.get(secondBackend.getId()));
        Assertions.assertFalse(alivePathHashes.containsKey(unrelatedBackend.getId()));
        Assertions.assertFalse(alivePathHashes.containsKey(4L));
    }

    private Backend backendWithDisks(long backendId, long alivePathHash, long offlinePathHash) {
        DiskInfo aliveDisk = new DiskInfo("/alive-" + backendId);
        aliveDisk.setPathHash(alivePathHash);
        DiskInfo offlineDisk = new DiskInfo("/offline-" + backendId);
        offlineDisk.setPathHash(offlinePathHash);
        offlineDisk.setState(DiskInfo.DiskState.OFFLINE);

        Backend backend = new Backend(backendId, "127.0.0." + backendId, 9050);
        backend.setDisks(ImmutableMap.of(
                aliveDisk.getRootPath(), aliveDisk,
                offlineDisk.getRootPath(), offlineDisk));
        return backend;
    }

    private Partition mockPartition(String name) {
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getName()).thenReturn(name);
        return partition;
    }

    private void setRangePartitionItem(RangePartitionInfo partitionInfo, long partitionId,
            String lowerValue, String upperValue) throws AnalysisException {
        List<Column> partitionColumns = partitionInfo.getPartitionColumns();
        PartitionKey lower = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue(lowerValue)), partitionColumns);
        PartitionKey upper = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue(upperValue)), partitionColumns);
        partitionInfo.setItem(partitionId, false, new RangePartitionItem(Range.closedOpen(lower, upper)));
    }

    private SlotDescriptor addSlot(TupleDescriptor tupleDescriptor, int slotId, String columnName) {
        SlotDescriptor slotDescriptor = new SlotDescriptor(new SlotId(slotId), tupleDescriptor.getId());
        slotDescriptor.setColumn(new Column(columnName, PrimitiveType.BIGINT));
        tupleDescriptor.addSlot(slotDescriptor);
        return slotDescriptor;
    }
}
