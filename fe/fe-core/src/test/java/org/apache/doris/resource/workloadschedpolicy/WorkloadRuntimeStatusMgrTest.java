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

package org.apache.doris.resource.workloadschedpolicy;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.qe.AuditEventProcessor;
import org.apache.doris.thrift.TQueryStatistics;
import org.apache.doris.thrift.TQueryStatisticsResult;
import org.apache.doris.thrift.TReportWorkloadRuntimeStatusParams;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

/**
 * Unit test for WorkloadRuntimeStatusMgr.
 * Verifies that query progress statistics from multiple BEs are correctly
 * merged via the Thrift setter-based merge logic.
 */
public class WorkloadRuntimeStatusMgrTest {

    private WorkloadRuntimeStatusMgr mgr;

    @BeforeEach
    public void setUp() {
        mgr = new WorkloadRuntimeStatusMgr();
    }

    // ---- Merge: single BE ----

    @Test
    public void testSingleBeProgressMerge() {
        // Simulate one BE reporting progress for one query.
        long beId = 10001L;
        TQueryStatistics stats = new TQueryStatistics();
        stats.setTotalTasksNum(10);
        stats.setFinishedTasksNum(3);

        TReportWorkloadRuntimeStatusParams params = buildParams(beId, "q1", stats);
        mgr.updateBeQueryStats(params);

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        Assertions.assertEquals(1, merged.size());

        TQueryStatistics result = merged.get("q1");
        Assertions.assertNotNull(result);
        Assertions.assertEquals(10, result.getTotalTasksNum());
        Assertions.assertEquals(3, result.getFinishedTasksNum());
    }

    // ---- Merge: multiple BEs, same query (summing across BEs) ----

    @Test
    public void testMultiBeSummingAcrossQuery() {
        // BE1: total=10, finished=3
        // BE2: total=8,  finished=5
        // Merged: total=18, finished=8
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(10, 3)));
        mgr.updateBeQueryStats(buildParams(10002L, "q1", buildStats(8, 5)));

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        Assertions.assertEquals(1, merged.size());

        TQueryStatistics result = merged.get("q1");
        Assertions.assertEquals(18, result.getTotalTasksNum());
        Assertions.assertEquals(8, result.getFinishedTasksNum());
    }

    // ---- Merge: spill bytes are summed across BEs, local and remote separately ----

    @Test
    public void testSpillBytesSummedAcrossBes() {
        TQueryStatistics be1 = buildStats(1, 1);
        be1.setSpillWriteBytesToLocalStorage(100);
        be1.setSpillReadBytesFromLocalStorage(90);
        be1.setSpillWriteBytesToRemoteStorage(1000);
        be1.setSpillReadBytesFromRemoteStorage(900);
        TQueryStatistics be2 = buildStats(1, 1);
        be2.setSpillWriteBytesToRemoteStorage(2000);
        be2.setSpillReadBytesFromRemoteStorage(1800);
        mgr.updateBeQueryStats(buildParams(10001L, "q1", be1));
        mgr.updateBeQueryStats(buildParams(10002L, "q1", be2));

        TQueryStatistics result = getMergedSnapshot().get("q1");
        Assertions.assertEquals(100, result.getSpillWriteBytesToLocalStorage());
        Assertions.assertEquals(90, result.getSpillReadBytesFromLocalStorage());
        Assertions.assertEquals(3000, result.getSpillWriteBytesToRemoteStorage());
        Assertions.assertEquals(2700, result.getSpillReadBytesFromRemoteStorage());
    }

    // ---- Merge: multiple BEs, multiple queries remain independent ----

    @Test
    public void testMultiQueryIndependence() {
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(10, 2)));
        mgr.updateBeQueryStats(buildParams(10001L, "q2", buildStats(20, 15)));

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        Assertions.assertEquals(2, merged.size());

        Assertions.assertEquals(10, merged.get("q1").getTotalTasksNum());
        Assertions.assertEquals(2, merged.get("q1").getFinishedTasksNum());
        Assertions.assertEquals(20, merged.get("q2").getTotalTasksNum());
        Assertions.assertEquals(15, merged.get("q2").getFinishedTasksNum());
    }

    // ---- isSet flag: unset fields should not override previous values ----

    @Test
    public void testIsSetPreservesPreviousValues() {
        // BE1 reports total=10, finished=3 with isSet properly set
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(10, 3)));

        // BE2 reports same query but does NOT set total_tasks_num
        // This simulates an older BE version without progress support.
        TQueryStatistics stats2 = new TQueryStatistics();
        // Intentionally NOT calling setTotalTasksNum/setFinishedTasksNum
        // (isSet* returns false)
        stats2.setScanRows(100);  // set some other field to make it non-empty
        mgr.updateBeQueryStats(buildParams(10002L, "q1", stats2));

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        TQueryStatistics result = merged.get("q1");

        // BE2 didn't set total/finished, so original values from BE1 should be preserved
        Assertions.assertEquals(10, result.getTotalTasksNum());
        Assertions.assertEquals(3, result.getFinishedTasksNum());
    }

    // ---- Zero-reporting BE should not interfere ----

    @Test
    public void testBeWithZeroProgress() {
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(10, 4)));

        // BE2 reports zero progress correctly
        mgr.updateBeQueryStats(buildParams(10002L, "q1", buildStats(0, 0)));

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        TQueryStatistics result = merged.get("q1");

        // total=10, finished=4 (from BE1); BE2's (0,0) is additive → still (10,4)
        Assertions.assertEquals(10, result.getTotalTasksNum());
        Assertions.assertEquals(4, result.getFinishedTasksNum());
    }

    // ---- getQueryStatistics returns per-BE map ----

    @Test
    public void testGetQueryStatisticsPerBe() {
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(5, 2)));
        mgr.updateBeQueryStats(buildParams(10002L, "q1", buildStats(3, 1)));

        Map<Long, TQueryStatisticsResult> perBe = mgr.getQueryStatistics("q1");
        Assertions.assertEquals(2, perBe.size());
        Assertions.assertTrue(perBe.containsKey(10001L));
        Assertions.assertTrue(perBe.containsKey(10002L));
        Assertions.assertEquals(5, perBe.get(10001L).getStatistics().getTotalTasksNum());
        Assertions.assertEquals(3, perBe.get(10002L).getStatistics().getTotalTasksNum());
    }

    // ---- Non-existent query returns empty map ----

    @Test
    public void testGetQueryStatisticsNonExistent() {
        Map<Long, TQueryStatisticsResult> perBe = mgr.getQueryStatistics("non-existent-query");
        Assertions.assertTrue(perBe.isEmpty());
    }

    // ---- updateBeQueryStats with missing fields ----

    @Test
    public void testUpdateBeQueryStatsMissingBackendId() {
        TReportWorkloadRuntimeStatusParams params = new TReportWorkloadRuntimeStatusParams();
        // backend_id not set, updateBeQueryStats should log a warning and return early
        mgr.updateBeQueryStats(params);
        Assertions.assertTrue(getMergedSnapshot().isEmpty());
    }

    // ---- updateBeQueryStats with missing query stats map ----

    @Test
    public void testUpdateBeQueryStatsMissingQueryStatsMap() {
        TReportWorkloadRuntimeStatusParams params = new TReportWorkloadRuntimeStatusParams();
        params.setBackendId(10001L);
        // query_statistics_result_map not set → should return early
        mgr.updateBeQueryStats(params);
        Assertions.assertTrue(getMergedSnapshot().isEmpty());
    }

    // ---- isSet flag: verifying Thrift setter behavior inline ----

    @Test
    public void testThriftIsSetFlagRequired() {
        // Confirm that using setter (via __set*) sets the __isset flag,
        // whereas direct field assignment does not.
        // This documents the historical bug that was fixed in this feature.

        TQueryStatistics viaSetter = new TQueryStatistics();
        viaSetter.setTotalTasksNum(5);
        Assertions.assertTrue(viaSetter.isSetTotalTasksNum(), "setTotalTasksNum via setter must set __isset flag");

        TQueryStatistics viaField = new TQueryStatistics();
        viaField.total_tasks_num = 5;  // direct field assignment
        Assertions.assertFalse(viaField.isSetTotalTasksNum(), "direct field assignment must NOT set __isset flag");

        // Same for finished_tasks_num
        viaSetter.setFinishedTasksNum(3);
        Assertions.assertTrue(viaSetter.isSetFinishedTasksNum());

        viaField.finished_tasks_num = 3;
        Assertions.assertFalse(viaField.isSetFinishedTasksNum());
    }

    // ---- Merge without any progress fields ----

    @Test
    public void testMergeWithoutProgressFields() {
        // Regression test: when isSet is false for progress fields,
        // merge should not touch them, leaving them at default (0).
        TQueryStatistics stats = new TQueryStatistics();
        // Intentionally leave total/finished unset
        mgr.updateBeQueryStats(buildParams(10001L, "q1", stats));

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        TQueryStatistics result = merged.get("q1");

        // Fields should still be 0 and isSet should be false
        Assertions.assertEquals(0, result.getTotalTasksNum());
        Assertions.assertEquals(0, result.getFinishedTasksNum());
    }

    // ---- Merge: three BEs combined ----

    @Test
    public void testThreeBeMergeProgress() {
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(4, 1)));
        mgr.updateBeQueryStats(buildParams(10002L, "q1", buildStats(3, 3)));
        mgr.updateBeQueryStats(buildParams(10003L, "q1", buildStats(5, 0)));

        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        Assertions.assertEquals(1, merged.size());

        TQueryStatistics result = merged.get("q1");
        // total = 4 + 3 + 5 = 12, finished = 1 + 3 + 0 = 4
        Assertions.assertEquals(12, result.getTotalTasksNum());
        Assertions.assertEquals(4, result.getFinishedTasksNum());
    }

    @Test
    public void testSnapshotReadRequiresRebuild() {
        mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(6, 2)));
        // Newly reported data is not visible to sync readers before snapshot rebuild.
        Assertions.assertTrue(mgr.getQueryStatisticsMap().isEmpty());

        // Rebuild snapshot and verify the new data becomes visible.
        Map<String, TQueryStatistics> merged = getMergedSnapshot();
        Assertions.assertEquals(1, merged.size());
        Assertions.assertEquals(6, merged.get("q1").getTotalTasksNum());
        Assertions.assertEquals(2, merged.get("q1").getFinishedTasksNum());
    }

    @Test
    public void testExternalDmlAuditWaitsForEveryBackendFinalSnapshot() {
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 10;
            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            Deencapsulation.invoke(mgr, "submitFinishQueryToAudit", event,
                    ImmutableSet.of(10001L, 10002L));
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 20;

            mgr.updateBeQueryStats(buildParams(10001L, "q1", buildStats(10, 3), true));
            mgr.updateBeQueryStats(buildParams(10002L, "q1", buildStats(20, 4), false));

            List<AuditEvent> events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertTrue(events.isEmpty(), "external DML audit must wait for every participating BE");

            mgr.updateBeQueryStats(buildParams(10002L, "q1", buildStats(20, 4), true));
            events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertEquals(1, events.size());
            Assertions.assertSame(event, events.get(0));
        } finally {
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
        }
    }

    @Test
    public void testOrdinaryQueryAuditWaitsForFinalRemoteSpillTotals() {
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 10;
            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(event, ImmutableSet.of(10001L, 10002L));
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 20;

            TQueryStatistics first = buildStats(2, 2);
            first.setSpillWriteBytesToRemoteStorage(100);
            first.setSpillReadBytesFromRemoteStorage(10);
            mgr.updateBeQueryStats(buildParams(10001L, "q1", first, true));
            List<AuditEvent> events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertTrue(events.isEmpty());

            TQueryStatistics second = buildStats(2, 1);
            second.setSpillWriteBytesToRemoteStorage(200);
            second.setSpillReadBytesFromRemoteStorage(20);
            mgr.updateBeQueryStats(buildParams(10002L, "q1", second, false));
            events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertTrue(events.isEmpty());

            second.setFinishedTasksNum(2);
            mgr.updateBeQueryStats(buildParams(10002L, "q1", second, true));
            Env env = Mockito.mock(Env.class);
            AuditEventProcessor processor = Mockito.mock(AuditEventProcessor.class);
            Mockito.when(env.getAuditEventProcessor()).thenReturn(processor);
            Mockito.when(processor.handleAuditEvent(event)).thenReturn(true);
            try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
                mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
                mockedEnv.when(Env::getCurrentAuditEventProcessor).thenReturn(processor);
                Deencapsulation.invoke(mgr, "runAfterCatalogReady");
            }
            Mockito.verify(processor).handleAuditEvent(event);
            Assertions.assertEquals(300, event.spillWriteBytesToRemoteStorage);
            Assertions.assertEquals(30, event.spillReadBytesFromRemoteStorage);
        } finally {
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
        }
    }

    @Test
    public void testAlwaysOnAuditDispatchesWithoutMissingBackend() {
        boolean originalAlwaysOn = Config.query_audit_always_on;
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        int originalReportTimeout = Config.be_report_query_statistics_timeout_ms;
        try {
            Config.query_audit_always_on = true;
            Config.query_audit_log_timeout_ms = 5000;
            Config.be_report_query_statistics_timeout_ms = 60000;
            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(event, ImmutableSet.of(10001L));
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 5500;

            List<AuditEvent> events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertEquals(1, events.size());
            Assertions.assertSame(event, events.get(0));
        } finally {
            Config.query_audit_always_on = originalAlwaysOn;
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
            Config.be_report_query_statistics_timeout_ms = originalReportTimeout;
        }
    }

    @Test
    public void testExternalDmlAuditUsesBoundedFallback() {
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        int originalReportTimeout = Config.be_report_query_statistics_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 10;
            Config.be_report_query_statistics_timeout_ms = 30;
            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(event, ImmutableSet.of(10001L));
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 40;

            List<AuditEvent> events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertEquals(1, events.size());
            Assertions.assertSame(event, events.get(0));
        } finally {
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
            Config.be_report_query_statistics_timeout_ms = originalReportTimeout;
        }
    }

    @Test
    public void testExternalDmlAuditUsesFinalCumulativeStatistics() {
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 10;
            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(event, ImmutableSet.of(10001L));
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 20;

            TQueryStatistics finalStatistics = buildStats(10, 10);
            finalStatistics.setScanRows(100);
            finalStatistics.setScanBytes(110);
            finalStatistics.setScanBytesFromLocalStorage(120);
            finalStatistics.setScanBytesFromRemoteStorage(130);
            finalStatistics.setCpuMs(20);
            finalStatistics.setMaxPeakMemoryBytes(30);
            mgr.updateBeQueryStats(buildParams(10001L, "q1", finalStatistics, true));

            Env env = Mockito.mock(Env.class);
            AuditEventProcessor processor = Mockito.mock(AuditEventProcessor.class);
            Mockito.when(env.getAuditEventProcessor()).thenReturn(processor);
            Mockito.when(processor.handleAuditEvent(event)).thenReturn(true);
            try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
                mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
                mockedEnv.when(Env::getCurrentAuditEventProcessor).thenReturn(processor);
                Deencapsulation.invoke(mgr, "runAfterCatalogReady");
            }

            Mockito.verify(processor).handleAuditEvent(event);
            Assertions.assertEquals(100, event.scanRows);
            Assertions.assertEquals(110, event.scanBytes);
            Assertions.assertEquals(120, event.scanBytesFromLocalStorage);
            Assertions.assertEquals(130, event.scanBytesFromRemoteStorage);
            Assertions.assertEquals(20, event.cpuTimeMs);
            Assertions.assertEquals(30, event.peakMemoryBytes);
        } finally {
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
        }
    }

    @Test
    public void testRegularAuditKeepsExistingTimeoutBehavior() {
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 10;
            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(event);
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 20;

            List<AuditEvent> events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertEquals(1, events.size());
            Assertions.assertSame(event, events.get(0));
        } finally {
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
        }
    }

    @Test
    public void testAuditScanDoesNotAssumeWallClockInsertionOrder() {
        int originalAuditTimeout = Config.query_audit_log_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 10;
            AuditEvent futureHead = new AuditEvent.AuditEventBuilder().setQueryId("future").build();
            AuditEvent dueEvent = new AuditEvent.AuditEventBuilder().setQueryId("due").build();
            mgr.submitFinishQueryToAudit(futureHead);
            mgr.submitFinishQueryToAudit(dueEvent);
            futureHead.pushToAuditLogQueueTime = System.currentTimeMillis() + 1000;
            dueEvent.pushToAuditLogQueueTime = System.currentTimeMillis() - 20;

            List<AuditEvent> events = Deencapsulation.invoke(mgr, "getQueryNeedAudit");

            Assertions.assertEquals(1, events.size());
            Assertions.assertSame(dueEvent, events.get(0));
        } finally {
            Config.query_audit_log_timeout_ms = originalAuditTimeout;
        }
    }

    @Test
    public void testPendingAuditRetainsExpiredBackendReports() {
        assertPendingAuditRetainsReports(true);
    }

    @Test
    public void testPendingAuditRetainsExpiredQueryReports() {
        assertPendingAuditRetainsReports(false);
    }

    private void assertPendingAuditRetainsReports(boolean expireBackend) {
        int auditTimeout = Config.query_audit_log_timeout_ms;
        int reportTimeout = Config.be_report_query_statistics_timeout_ms;
        try {
            Config.query_audit_log_timeout_ms = 1000;
            Config.be_report_query_statistics_timeout_ms = 60000;
            TQueryStatistics first = buildStats(1, 1);
            first.setScanRows(42);
            first.setSpillWriteBytesToRemoteStorage(100);
            first.setSpillReadBytesFromRemoteStorage(10);
            mgr.updateBeQueryStats(buildParams(10001L, "q1", first, true));
            mgr.updateBeQueryStats(buildParams(10001L, "unrelated", buildStats(1, 1), true));
            Map<Long, ?> reports = Deencapsulation.getField(mgr, "beToQueryStatsMap");
            Object report = reports.get(10001L);
            Map<String, Pair<Long, TQueryStatisticsResult>> queries =
                    Deencapsulation.getField(report, "queryStatsMap");
            long old = System.currentTimeMillis() - 120000;
            queries.replaceAll((queryId, pair) -> Pair.of(old, pair.second));
            if (expireBackend) {
                Deencapsulation.setField(report, "beLastReportTime", old);
            }

            AuditEvent event = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(event, ImmutableSet.of(10001L, 10002L));
            // A duplicate event must not release the first event's retention ownership.
            AuditEvent duplicate = new AuditEvent.AuditEventBuilder().setQueryId("q1").build();
            mgr.submitFinishQueryToAudit(duplicate);
            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 2000;
            duplicate.pushToAuditLogQueueTime = System.currentTimeMillis() - 2000;
            List<AuditEvent> ready = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertEquals(1, ready.size());
            Assertions.assertSame(duplicate, ready.get(0));
            Deencapsulation.invoke(mgr, "clearReportTimeoutBeStatistics");
            Assertions.assertEquals(1, mgr.getQueryStatistics("q1").size());
            Assertions.assertTrue(mgr.getQueryStatistics("unrelated").isEmpty());
            ready = Deencapsulation.invoke(mgr, "getQueryNeedAudit");
            Assertions.assertTrue(ready.isEmpty(), "missing backend must still hold the barrier");

            event.pushToAuditLogQueueTime = System.currentTimeMillis() - 70000;
            Env env = Mockito.mock(Env.class);
            AuditEventProcessor processor = Mockito.mock(AuditEventProcessor.class);
            Mockito.when(env.getAuditEventProcessor()).thenReturn(processor);
            Mockito.when(processor.handleAuditEvent(event)).thenReturn(true);
            try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
                mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
                mockedEnv.when(Env::getCurrentAuditEventProcessor).thenReturn(processor);
                Deencapsulation.invoke(mgr, "runAfterCatalogReady");
            }
            Mockito.verify(processor).handleAuditEvent(event);
            Assertions.assertEquals(42, event.scanRows);
            Assertions.assertEquals(100, event.spillWriteBytesToRemoteStorage);
            Assertions.assertEquals(10, event.spillReadBytesFromRemoteStorage);
            Assertions.assertTrue(mgr.getQueryStatistics("q1").isEmpty(), "consumption must release retention");
            Map<String, Integer> pending = Deencapsulation.getField(mgr, "pendingAuditQueries");
            Assertions.assertTrue(pending.isEmpty());
            if (expireBackend) {
                Assertions.assertTrue(reports.isEmpty(), "empty expired backend must be evicted");
            }
        } finally {
            Config.query_audit_log_timeout_ms = auditTimeout;
            Config.be_report_query_statistics_timeout_ms = reportTimeout;
        }
    }

    // ---- helper methods ----

    private TQueryStatistics buildStats(int totalTasks, int finishedTasks) {
        TQueryStatistics stats = new TQueryStatistics();
        stats.setTotalTasksNum(totalTasks);
        stats.setFinishedTasksNum(finishedTasks);
        return stats;
    }

    private TReportWorkloadRuntimeStatusParams buildParams(long beId, String queryId, TQueryStatistics stats) {
        return buildParams(beId, queryId, stats, false);
    }

    private TReportWorkloadRuntimeStatusParams buildParams(long beId, String queryId,
            TQueryStatistics stats, boolean queryFinished) {
        TQueryStatisticsResult result = new TQueryStatisticsResult();
        result.setStatistics(stats);
        result.setQueryFinished(queryFinished);

        TReportWorkloadRuntimeStatusParams params = new TReportWorkloadRuntimeStatusParams();
        params.setBackendId(beId);
        Map<String, TQueryStatisticsResult> map = Maps.newHashMap();
        map.put(queryId, result);
        params.setQueryStatisticsResultMap(map);
        return params;
    }

    // Refresh and read snapshot to match daemon-driven visibility semantics.
    private Map<String, TQueryStatistics> getMergedSnapshot() {
        mgr.rebuildQueryStatisticsSnapshot();
        return mgr.getQueryStatisticsMap();
    }
}
