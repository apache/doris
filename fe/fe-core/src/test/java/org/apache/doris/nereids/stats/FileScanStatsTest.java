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

package org.apache.doris.nereids.stats;

import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.Pair;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics.ColumnNdv;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccReadSelector;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.properties.RequestPropertyDeriver;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.algebra.Limit;
import org.apache.doris.nereids.trees.plans.algebra.TopN;
import org.apache.doris.nereids.trees.plans.algebra.Union;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.analysis.AnalysisInfo;
import org.apache.doris.statistics.analysis.AnalysisInfoBuilder;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.statistics.cache.StatisticsCache;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Exercises the same pin and statistics cache through logical and physical file scans. */
class FileScanStatsTest {
    private static final String COLLECTED = "2025-01-01 00:00:00";
    private static final long PUBLISHED = Instant.parse("2025-01-01T00:00:01.500Z").toEpochMilli();

    private final ConnectContext previous = ConnectContext.get();
    private final ConnectContext ctx = new ConnectContext();
    private final PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
    private final LogicalFileScan scan = Mockito.mock(LogicalFileScan.class);
    private final TableStatsMeta meta = new TableStatsMeta();
    private final StatisticsCache cache = Mockito.mock(StatisticsCache.class);
    private final ColumnStatistic analyzed = new ColumnStatisticBuilder(100).setNdv(8).setNumNulls(3)
            .setUpdatedTime(COLLECTED).setMinValue(1).setMaxValue(90).setAvgSizeByte(4).build();
    private final FilterEstimation filter = new FilterEstimation();
    private MockedStatic<Env> mockedEnv;
    private StatsCalculator calculator;
    private SlotReference key;

    @BeforeEach
    void setUp() {
        ctx.setThreadLocalInfo();
        ctx.setStatementContext(new StatementContext());
        ctx.getSessionVariable().setTimeZone("+03:00");
        mockedEnv = Mockito.mockStatic(Env.class);
        Env env = Mockito.mock(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        AnalysisManager manager = Mockito.mock(AnalysisManager.class);
        Mockito.when(env.getStatisticsCache()).thenReturn(cache);
        Mockito.when(env.getAnalysisManager()).thenReturn(manager);
        Mockito.when(manager.findTableStatsStatus(0)).thenReturn(meta);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        Mockito.when(db.getCatalog()).thenReturn(Mockito.mock(CatalogIf.class));
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(table.getName()).thenReturn("t");
        Mockito.when(table.getRowCount()).thenReturn(100L);
        Mockito.when(scan.getTable()).thenReturn(table);
        key = column("k", 7);
        Mockito.when(scan.getOutput()).thenReturn(List.of(key));
        calculator = new StatsCalculator(null);
        cache("k", analyzed);
    }

    @AfterEach
    void tearDown() {
        if (mockedEnv != null) {
            mockedEnv.close();
        }
        ConnectContext.remove();
        if (previous != null) {
            previous.setThreadLocalInfo();
        }
    }

    private SlotReference column(String name, int id) {
        Column column = new Column(name, PrimitiveType.INT);
        column.setUniqueId(id);
        column.setIsAllowNull(true);
        return SlotReference.fromColumn(new ExprId(id), table, column, List.of("t"));
    }

    private void cache(String name, ColumnStatistic stats) {
        Mockito.when(cache.getColumnStatistics(0, 0, 0, -1, name, ctx)).thenReturn(stats);
    }

    private void analyze(String name, String time) {
        AnalysisInfo job = new AnalysisInfoBuilder().setJobType(AnalysisInfo.JobType.MANUAL)
                .setJobColumns(Set.of(Pair.of("t", name))).build();
        job.recordCollectionTime(name, time, ZoneOffset.UTC, 7);
        meta.update(job, table);
        // A queued job can be created before the snapshot even when the result is newer.
        meta.findColumnStatsMeta("t", name).updatedTime = PUBLISHED - 2000;
    }

    private void pinLatest() {
        pin(100, 40);
    }

    private void pin(long rows, long ndv) {
        ConnectorSnapshotStatistics stats = new ConnectorSnapshotStatistics(rows,
                Map.of(7, new ColumnNdv(ndv, PUBLISHED), 8, new ColumnNdv(90, PUBLISHED)));
        ctx.getStatementContext().setSnapshot(new MvccTableInfo(table), PluginDrivenMvccSnapshot.deferred(
                ConnectorMvccSnapshot.builder().snapshotId(1).statistics(stats).build()));
    }

    private Optional<TableSnapshot> pinHistorical(long rows) {
        Optional<TableSnapshot> version = Optional.of(TableSnapshot.versionOf("2"));
        String selector = MvccReadSelector.of(version, Optional.empty()).getKey();
        ConnectorSnapshotStatistics older = new ConnectorSnapshotStatistics(rows, Map.of(7, new ColumnNdv(25, 500)));
        ctx.getStatementContext().setSnapshot(new MvccTableInfo(table, selector), PluginDrivenMvccSnapshot.deferred(
                ConnectorMvccSnapshot.builder().snapshotId(2).statistics(older).build()));
        return version;
    }

    private PhysicalFileScan historicalScan(long rows) {
        Optional<TableSnapshot> version = pinHistorical(rows);
        PhysicalFileScan historical = Mockito.mock(PhysicalFileScan.class);
        Mockito.when(historical.getTable()).thenReturn(table);
        Mockito.when(historical.getTableSnapshot()).thenReturn(version);
        Mockito.when(historical.getOutput()).thenReturn(List.of(key));
        return historical;
    }

    private ColumnStatistic currentKey() {
        return calculator.computeCatalogRelation(scan).findColumnStatistics(key);
    }

    @Test
    void fileScanUsesSnapshotNdvsByColumnId() {
        analyze("k", COLLECTED);
        Assertions.assertEquals(8, currentKey().ndv);
        pinLatest();
        ColumnStatistic merged = currentKey();
        Assertions.assertEquals(40, merged.ndv);
        Assertions.assertEquals(40, merged.original.ndv);
        Assertions.assertEquals(8, analyzed.ndv);
        Assertions.assertEquals(3, merged.numNulls);
        Assertions.assertEquals(90, merged.maxValue);
        Assertions.assertEquals(4, merged.avgSizeByte);
        for (String time : List.of("2025-01-01 00:00:01", "2025-01-01 00:00:02", "", "invalid")) {
            analyze("k", time);
            cache("k", new ColumnStatisticBuilder(analyzed).setUpdatedTime(time).build());
            Assertions.assertEquals(8, currentKey().ndv);
        }
    }

    @Test
    void protectsUnattributedAndManuallyOverriddenValuesUntilReanalysis() {
        pinLatest();
        meta.update(new AnalysisInfoBuilder().setJobType(AnalysisInfo.JobType.MANUAL)
                .setJobColumns(Set.of(Pair.of("t", "k"))).build(), table);
        Assertions.assertEquals(8, currentKey().ndv);
        analyze("k", COLLECTED);
        Assertions.assertEquals(40, currentKey().ndv);
        meta.update(new AnalysisInfoBuilder().setUserInject(true).setColName("k")
                .setJobType(AnalysisInfo.JobType.MANUAL).setJobColumns(Set.of()).build(), table);
        Assertions.assertEquals(8, currentKey().ndv);
        analyze("other", COLLECTED);
        Assertions.assertFalse(meta.userInjected);
        Assertions.assertEquals(8, currentKey().ndv);
        analyze("k", COLLECTED);
        Assertions.assertEquals(40, currentKey().ndv);
    }

    private CascadesContext joinReorderContext() {
        CascadesContext context = Mockito.mock(CascadesContext.class);
        Mockito.when(context.getConnectContext()).thenReturn(ctx);
        Mockito.when(context.getStatementContext()).thenReturn(ctx.getStatementContext());
        return context;
    }

    @ParameterizedTest
    @CsvSource({"-100, true", "-2, true", "-1, true", "0, false", "100, false"})
    void joinReorderUsesTheSelectedSnapshotRowCount(long rows, boolean disabled) {
        pinLatest();
        Mockito.when(table.getRowCount()).thenReturn(1000L);
        Optional<TableSnapshot> version = pinHistorical(rows);
        Mockito.when(scan.getTableSnapshot()).thenReturn(version);

        Optional<String> reason = StatsCalculator.disableJoinReorderIfStatsInvalid(
                List.of(scan), joinReorderContext());
        Assertions.assertEquals(disabled, reason.isPresent());
        Assertions.assertEquals(disabled, ctx.getSessionVariable().isDisableJoinReorder());
        Assertions.assertEquals(disabled, ctx.getStatementContext().isJoinReorderDisabledByStats());
        Mockito.verify(table, Mockito.never()).getRowCount();
    }

    @Test
    void coldTableCacheDoesNotDisableJoinReorderWhenThePinHasRows() {
        pinLatest();
        cache("k", ColumnStatistic.UNKNOWN);
        Mockito.when(table.getRowCount()).thenReturn(-1L);
        CascadesContext context = joinReorderContext();
        Assertions.assertTrue(StatsCalculator.disableJoinReorderIfStatsInvalid(List.of(scan), context).isEmpty());
        Assertions.assertFalse(ctx.getSessionVariable().isDisableJoinReorder());
        Assertions.assertEquals(100, StatsCalculator.getMaxTableRowCount(List.of(scan), context));
        Assertions.assertEquals(100, currentKey().count);
        Assertions.assertEquals(40, currentKey().ndv);
        Mockito.verify(table, Mockito.never()).getRowCount();
    }

    @Test
    void estimatesUnknownNullsAfterLimitAndRespectsStatisticsControls() {
        pinLatest();
        cache("k", ColumnStatistic.UNKNOWN);
        IsNull isNull = new IsNull(key);
        Statistics source = calculator.computeCatalogRelation(scan);
        Assertions.assertFalse(source.findColumnStatistics(key).isUnKnown);
        Statistics nulls = filter.estimate(isNull, source);
        Assertions.assertEquals(0.5, nulls.getRowCount());
        Assertions.assertEquals(0, nulls.findColumnStatistics(key).ndv);
        Assertions.assertEquals(99.5, filter.estimate(new Not(isNull), source).getRowCount());
        Statistics limited = source.withRowCountAndEnforceValid(10);
        ColumnStatistic limitedKey = limited.findColumnStatistics(key);
        Assertions.assertTrue(limitedKey.nullCountUnknown);
        Assertions.assertTrue(limitedKey.updateBySelectivity(0.5, 10).nullCountUnknown);
        Assertions.assertTrue(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(limitedKey),
                ColumnStatistic.class).nullCountUnknown);
        Assertions.assertEquals(0.05, filter.estimate(isNull, limited).getRowCount());

        ctx.getSessionVariable().enableStats = false;
        Assertions.assertTrue(currentKey().isUnKnown);
        ctx.getSessionVariable().enableStats = true;
        ctx.getState().setPlanWithUnKnownColumnStats(true);
        Assertions.assertTrue(currentKey().isUnKnown);
    }

    @Test
    void partialCoverageKeepsUnrelatedNullsOnLatestOnly() {
        pinLatest();
        analyze("k", COLLECTED);
        SlotReference other = column("v", 9);
        Mockito.when(scan.getOutput()).thenReturn(List.of(key, other));
        cache("v", new ColumnStatisticBuilder(99).setNdv(5).setNumNulls(90).build());
        PhysicalFileScan historical = historicalScan(20);
        Mockito.when(historical.getOutput()).thenReturn(List.of(key, other));
        Statistics historic = calculator.computeCatalogRelation(historical);
        Assertions.assertEquals(20, historic.findColumnStatistics(key).ndv);
        Assertions.assertTrue(historic.findColumnStatistics(other).isUnKnown);
        Assertions.assertEquals(20, filter.estimate(new Not(new IsNull(other)), historic).getRowCount());

        Statistics latest = calculator.computeCatalogRelation(scan);
        Assertions.assertEquals(40, latest.findColumnStatistics(key).ndv);
        Assertions.assertEquals(90, filter.estimate(new IsNull(other), latest).getRowCount());
    }

    @Test
    void missingHistoricalCountCannotBorrowTheLatestPopulation() {
        pinLatest();
        Mockito.when(table.getRowCount()).thenReturn(1000L);
        PhysicalFileScan historical = historicalScan(-1);
        Assertions.assertEquals(-1, FileScanStats.resolve(historical).rowCount());
        Statistics unknown = calculator.computeCatalogRelation(historical);
        Assertions.assertTrue(unknown.findColumnStatistics(key).isUnKnown);
        Assertions.assertEquals(1, unknown.getRowCount());
        Mockito.verify(table, Mockito.never()).getRowCount();
    }

    @Test
    void disabledStatisticsStillRecoverMissingRowCount() {
        ctx.getSessionVariable().enableStats = false;
        Mockito.when(table.getRowCount()).thenReturn(-1L);
        Statistics stats = calculator.computeCatalogRelation(scan);
        Assertions.assertEquals(100, stats.getRowCount());
        Assertions.assertTrue(stats.findColumnStatistics(key).isUnKnown);
    }

    @Test
    void replacementDropsHotKeysOnlyOnTheScan() {
        analyze("k", COLLECTED);
        Map<Literal, Float> hot = new HashMap<>();
        hot.put(new IntegerLiteral(1), 0.1f);
        hot.put(new IntegerLiteral(2), 0.1f);
        ColumnStatistic cached = new ColumnStatisticBuilder(analyzed).setHotValues(hot).build();
        cache("k", cached);
        pin(100, 1);
        Statistics stats = calculator.computeCatalogRelation(scan);
        Assertions.assertNull(stats.findColumnStatistics(key).getHotValues());
        Assertions.assertTrue(filter.estimate(new InPredicate(key, List.of(new IntegerLiteral(1),
                new IntegerLiteral(3))), stats).getRowCount() > 0);
        Assertions.assertEquals(2, cached.getHotValues().size());
    }

    @Test
    void pinnedScanRejectsLargerPopulationEvenForUncoveredColumns() {
        pinLatest();
        SlotReference other = column("v", 9);
        Mockito.when(scan.getOutput()).thenReturn(List.of(key, other));
        cache("v", new ColumnStatisticBuilder(1000).setNumNulls(900).setNdv(5).build());
        Statistics stats = calculator.computeCatalogRelation(scan);
        Assertions.assertTrue(stats.findColumnStatistics(other).isUnKnown);
        Assertions.assertEquals(100, filter.estimate(new Not(new IsNull(other)), stats).getRowCount());
    }

    @Test
    void reusedNameCannotSupplyAnotherFieldsBounds() {
        analyze("k", COLLECTED);
        SlotReference renamed = column("k", 8);
        Mockito.when(scan.getOutput()).thenReturn(List.of(renamed));
        pinLatest();
        ColumnStatistic result = calculator.computeCatalogRelation(scan).findColumnStatistics(renamed);
        Assertions.assertEquals(90, result.ndv);
        Assertions.assertTrue(Double.isInfinite(result.maxValue));
        Assertions.assertTrue(result.nullCountUnknown);
    }

    @Test
    void mixedNullEstimatesKeepMeasuredContributions() {
        pinLatest();
        cache("k", ColumnStatistic.UNKNOWN);
        SlotReference other = column("v", 9);
        Mockito.when(scan.getOutput()).thenReturn(List.of(key, other));
        cache("v", new ColumnStatisticBuilder(100).setNumNulls(90).setNdv(2).build());
        Statistics scanStats = calculator.computeCatalogRelation(scan);
        Union union = Mockito.mock(Union.class);
        Mockito.when(union.getOutputs()).thenReturn(List.of(other));
        for (List<SlotReference> order : List.of(List.of(other, key), List.of(key, other))) {
            Mockito.when(union.getRegularChildrenOutputs()).thenReturn(
                    List.of(List.of(order.get(0)), List.of(order.get(1))));
            Statistics result = calculator.computeUnion(union, List.of(scanStats, scanStats));
            Assertions.assertEquals(90.5, filter.estimate(new IsNull(other), result).getRowCount());
        }
        for (Add sum : List.of(new Add(key, other), new Add(other, key))) {
            Assertions.assertEquals(90, ExpressionEstimation.estimate(sum, scanStats).numNulls, 0.001);
        }
    }

    @Test
    void negatedComparisonsRespectMissingBoundsAndNulls() {
        cache("k", ColumnStatistic.UNKNOWN);
        pin(100, 1);
        Statistics singleton = calculator.computeCatalogRelation(scan).withRowCountAndEnforceValid(99);
        IntegerLiteral value = new IntegerLiteral(42);
        Assertions.assertTrue(filter.estimate(new Not(new EqualTo(key, value)), singleton).getRowCount() > 1);
        pin(100, 2);
        Statistics two = calculator.computeCatalogRelation(scan).withRowCountAndEnforceValid(99);
        Statistics filtered = filter.estimate(new Not(new NullSafeEqual(key, value)), two);
        Assertions.assertTrue(filtered.findColumnStatistics(key).nullCountUnknown);
        Assertions.assertTrue(filter.estimate(new IsNull(key), filtered.withRowCountAndEnforceValid(49))
                .getRowCount() > 0);
        Assertions.assertFalse(filter.estimate(new Not(new EqualTo(key, value)), two)
                .findColumnStatistics(key).nullCountUnknown);
    }

    @Test
    void missingHistoricalPopulationCannotAuthorizeAutomaticBroadcast() {
        SlotReference left = column("l", 10);
        SlotReference projected = column("v", 9);
        PhysicalFileScan probe = Mockito.mock(PhysicalFileScan.class);
        Mockito.when(probe.getAllChildrenTypes()).thenReturn(new BitSet());
        Mockito.when(probe.getOutputExprIdSet()).thenReturn(Set.of(left.getExprId()));
        PhysicalFileScan build = historicalScan(-1);
        Mockito.when(build.getAllChildrenTypes()).thenReturn(new BitSet());
        // Only the unprojected field has a sketch.
        Mockito.when(build.getOutput()).thenReturn(List.of(projected));
        Mockito.when(build.getOutputExprIdSet()).thenReturn(Set.of(projected.getExprId()));
        PhysicalHashJoin<PhysicalFileScan, PhysicalFileScan> join = new PhysicalHashJoin<>(JoinType.LEFT_OUTER_JOIN,
                List.of(new EqualTo(left, projected)), List.of(), new DistributeHint(DistributeType.NONE),
                Optional.empty(), Mockito.mock(LogicalProperties.class), probe, build);
        Group right = Mockito.mock(Group.class);
        GroupExpression expression = new GroupExpression(join, List.of(Mockito.mock(Group.class), right));
        new Group(null, expression, null);
        RequestPropertyDeriver deriver = new RequestPropertyDeriver(ctx, PhysicalProperties.ANY);
        Statistics unknown = calculator.computeCatalogRelation(build);
        ctx.getSessionVariable().setBroadcastRowCountLimit(1_000_000);
        Limit limit = Mockito.mock(Limit.class);
        TopN topN = Mockito.mock(TopN.class);
        Mockito.when(limit.getLimit()).thenReturn(50_000_000L);
        Mockito.when(topN.getLimit()).thenReturn(50_000_000L);
        for (Statistics stats : List.of(unknown, calculator.computeLimit(limit, unknown),
                calculator.computeTopN(topN, unknown))) {
            Mockito.when(right.getStatistics()).thenReturn(stats);
            List<List<PhysicalProperties>> choices = deriver.getRequestChildrenPropertyList(expression);
            Assertions.assertEquals(1, choices.size());
            Assertions.assertNotEquals(PhysicalProperties.REPLICATED, choices.get(0).get(1));
        }
        PhysicalFileScan known = historicalScan(1);
        Mockito.when(known.getOutput()).thenReturn(List.of(projected));
        Statistics small = calculator.computeCatalogRelation(known);
        Statistics limited = calculator.computeLimit(limit, small);
        Mockito.when(right.getStatistics()).thenReturn(limited);
        Assertions.assertTrue(deriver.getRequestChildrenPropertyList(expression).stream()
                .anyMatch(pair -> pair.get(1).equals(PhysicalProperties.REPLICATED)));
    }
}
