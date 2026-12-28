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

package org.apache.doris.mtmv;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.event.DataChangeEvent;
import org.apache.doris.event.DropPartitionEvent;
import org.apache.doris.event.ReplacePartitionEvent;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshTrigger;
import org.apache.doris.persist.EditLog.EditLogItem;

import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public class MTMVServiceTest {

    private MTMV mockMv(long ctlId, long dbId, long mvId, String dbName, String mvName, RefreshTrigger trigger) {
        MTMV mv = Mockito.mock(MTMV.class);
        Database db = Mockito.mock(Database.class);
        InternalCatalog ctl = Mockito.mock(InternalCatalog.class);
        MTMVRefreshInfo refreshInfo = Mockito.mock(MTMVRefreshInfo.class);
        MTMVRefreshTriggerInfo triggerInfo = Mockito.mock(MTMVRefreshTriggerInfo.class);

        Mockito.when(mv.getId()).thenReturn(mvId);
        Mockito.when(mv.getName()).thenReturn(mvName);
        Mockito.when(mv.getDatabase()).thenReturn(db);
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.when(db.getFullName()).thenReturn(dbName);
        Mockito.when(db.getCatalog()).thenReturn(ctl);
        Mockito.when(ctl.getId()).thenReturn(ctlId);
        Mockito.when(ctl.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(mv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        Mockito.when(mv.getRefreshInfo()).thenReturn(refreshInfo);
        Mockito.when(refreshInfo.getRefreshTriggerInfo()).thenReturn(triggerInfo);
        Mockito.when(triggerInfo.getRefreshTrigger()).thenReturn(trigger);
        return mv;
    }

    @Test
    public void testCoalesceEventsDuringRefresh() throws Exception {
        long ctlId = InternalCatalog.INTERNAL_CATALOG_ID;
        long dbId = 10L;
        long upstreamId = 100L;
        long downstreamId = 200L;

        MTMVRelationManager relationManager = Mockito.mock(MTMVRelationManager.class);
        MTMVJobManager jobManager = Mockito.mock(MTMVJobManager.class);
        MTMVService service = new MTMVService(relationManager, jobManager);

        MTMV upstream = mockMv(ctlId, dbId, upstreamId, "db1", "mv_up", RefreshTrigger.MANUAL);
        MTMV downstream = mockMv(ctlId, dbId, downstreamId, "db1", "mv_down", RefreshTrigger.COMMIT);
        BaseTableInfo downstreamInfo = new BaseTableInfo(downstream);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<MTMVUtil> mockedMtmvUtil = Mockito.mockStatic(MTMVUtil.class);
                MockedStatic<TableNameInfoUtils> mockedTableNameUtils = Mockito.mockStatic(TableNameInfoUtils.class)) {
            Env env = Mockito.mock(Env.class);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);

            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(internalCatalog);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalogOrAnalysisException(ctlId)).thenReturn(internalCatalog);
            Mockito.when(catalogMgr.getCatalogOrAnalysisException(InternalCatalog.INTERNAL_CATALOG_NAME))
                    .thenReturn(internalCatalog);
            Mockito.when(internalCatalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
            Mockito.when(internalCatalog.getDbOrAnalysisException(dbId)).thenReturn(db);
            Mockito.when(internalCatalog.getDbOrAnalysisException("db1")).thenReturn(db);
            Mockito.when(db.getFullName()).thenReturn("db1");
            Mockito.when(db.getTableOrAnalysisException(upstreamId)).thenReturn(upstream);
            Mockito.when(db.getTableOrAnalysisException("mv_up")).thenReturn(upstream);

            Mockito.when(relationManager.getMtmvsByBaseTableOneLevelAndFromView(Mockito.any()))
                    .thenReturn(Sets.newHashSet(downstreamInfo));
            mockedMtmvUtil.when(() -> MTMVUtil.getTable(downstreamInfo)).thenReturn(downstream);
            mockedTableNameUtils.when(() -> TableNameInfoUtils.fromTableOrNull(upstream))
                    .thenReturn(new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, "db1", "mv_up"));

            // Outside refresh: triggers immediately
            service.processEvent(new DataChangeEvent(ctlId, dbId, upstreamId));
            Mockito.verify(jobManager, Mockito.times(1)).onCommit(downstream);

            // During refresh: multiple batch commits / partition swaps / drops are suppressed
            service.beginRefresh(upstreamId);
            service.processEvent(new DropPartitionEvent(ctlId, dbId, upstreamId, false));
            service.processEvent(new DataChangeEvent(ctlId, dbId, upstreamId));
            service.processEvent(new ReplacePartitionEvent(ctlId, dbId, upstreamId));
            service.processEvent(new DataChangeEvent(ctlId, dbId, upstreamId));
            service.processEvent(new ReplacePartitionEvent(ctlId, dbId, upstreamId));
            Mockito.verify(jobManager, Mockito.times(1)).onCommit(downstream);

            // Finish refresh: reports changed=true and triggers downstream once
            Assertions.assertTrue(service.finishRefresh(upstreamId));
            service.triggerOnCommitAfterRefresh(dbId, upstreamId);
            Mockito.verify(jobManager, Mockito.times(2)).onCommit(downstream);

            // Next refresh with no events: reports changed=false
            service.beginRefresh(upstreamId);
            Assertions.assertFalse(service.finishRefresh(upstreamId));

            // Subsequent event outside refresh triggers immediately again
            service.processEvent(new DataChangeEvent(ctlId, dbId, upstreamId));
            Mockito.verify(jobManager, Mockito.times(3)).onCommit(downstream);
        }
    }

    @Test
    public void testOverlappingRefreshesDoNotLoseChange() throws Exception {
        long ctlId = InternalCatalog.INTERNAL_CATALOG_ID;
        long dbId = 10L;
        long upstreamId = 100L;

        MTMVRelationManager relationManager = Mockito.mock(MTMVRelationManager.class);
        MTMVJobManager jobManager = Mockito.mock(MTMVJobManager.class);
        MTMVService service = new MTMVService(relationManager, jobManager);

        MTMV upstream = mockMv(ctlId, dbId, upstreamId, "db1", "mv_up", RefreshTrigger.MANUAL);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);

            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalogOrAnalysisException(ctlId)).thenReturn(internalCatalog);
            Mockito.when(catalogMgr.getCatalogOrAnalysisException(InternalCatalog.INTERNAL_CATALOG_NAME))
                    .thenReturn(internalCatalog);
            Mockito.when(internalCatalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
            Mockito.when(internalCatalog.getDbOrAnalysisException(dbId)).thenReturn(db);
            Mockito.when(internalCatalog.getDbOrAnalysisException("db1")).thenReturn(db);
            Mockito.when(db.getFullName()).thenReturn("db1");
            Mockito.when(db.getTableOrAnalysisException(upstreamId)).thenReturn(upstream);
            Mockito.when(db.getTableOrAnalysisException("mv_up")).thenReturn(upstream);

            // Task 1 starts and commits a batch
            service.beginRefresh(upstreamId);
            service.processEvent(new DataChangeEvent(ctlId, dbId, upstreamId));

            // Task 2 overlaps (e.g. after ALTER MV recreated job)
            service.beginRefresh(upstreamId);

            // Task 1 finishes while Task 2 is still running: defer trigger until the last refresh exits
            Assertions.assertFalse(service.finishRefresh(upstreamId));

            // Task 2 finishes without additional events: still drains the deferred change once
            Assertions.assertTrue(service.finishRefresh(upstreamId));

            // State is cleaned up; no stray suppression
            Mockito.when(relationManager.getMtmvsByBaseTableOneLevelAndFromView(Mockito.any()))
                    .thenReturn(Collections.emptySet());
            service.processEvent(new DataChangeEvent(ctlId, dbId, upstreamId));
            Mockito.verify(relationManager, Mockito.times(1))
                    .getMtmvsByBaseTableOneLevelAndFromView(Mockito.any());
        }
    }

    @Test
    public void testOneDownstreamFailureDoesNotBlockOthers() throws Exception {
        long ctlId = InternalCatalog.INTERNAL_CATALOG_ID;
        long dbId = 10L;
        long upstreamId = 100L;
        long downstream1Id = 201L;
        long downstream2Id = 202L;

        MTMVRelationManager relationManager = Mockito.mock(MTMVRelationManager.class);
        MTMVJobManager jobManager = Mockito.mock(MTMVJobManager.class);
        MTMVService service = new MTMVService(relationManager, jobManager);

        MTMV upstream = mockMv(ctlId, dbId, upstreamId, "db1", "mv_up", RefreshTrigger.MANUAL);
        MTMV downstream1 = mockMv(ctlId, dbId, downstream1Id, "db1", "mv_down1", RefreshTrigger.COMMIT);
        MTMV downstream2 = mockMv(ctlId, dbId, downstream2Id, "db1", "mv_down2", RefreshTrigger.COMMIT);
        BaseTableInfo info1 = new BaseTableInfo(downstream1);
        BaseTableInfo info2 = new BaseTableInfo(downstream2);
        Set<BaseTableInfo> downstreamSet = new LinkedHashSet<>();
        downstreamSet.add(info1);
        downstreamSet.add(info2);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<MTMVUtil> mockedMtmvUtil = Mockito.mockStatic(MTMVUtil.class);
                MockedStatic<TableNameInfoUtils> mockedTableNameUtils = Mockito.mockStatic(TableNameInfoUtils.class)) {
            InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);

            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(internalCatalog);
            Mockito.when(internalCatalog.getDbOrAnalysisException(dbId)).thenReturn(db);
            Mockito.when(db.getTableOrAnalysisException(upstreamId)).thenReturn(upstream);

            Mockito.when(relationManager.getMtmvsByBaseTableOneLevelAndFromView(Mockito.any()))
                    .thenReturn(downstreamSet);
            mockedMtmvUtil.when(() -> MTMVUtil.getTable(info1)).thenReturn(downstream1);
            mockedMtmvUtil.when(() -> MTMVUtil.getTable(info2)).thenReturn(downstream2);
            mockedTableNameUtils.when(() -> TableNameInfoUtils.fromTableOrNull(upstream))
                    .thenReturn(new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, "db1", "mv_up"));

            Mockito.doThrow(new JobException("boom")).when(jobManager).onCommit(downstream1);

            service.triggerOnCommitAfterRefresh(dbId, upstreamId);
            Mockito.verify(jobManager, Mockito.times(1)).onCommit(downstream1);
            Mockito.verify(jobManager, Mockito.times(1)).onCommit(downstream2);
        }
    }

    @Test
    public void testDropTableDispatchesToHooks() {
        MTMVRelationManager relationManager = Mockito.mock(MTMVRelationManager.class);
        MTMVJobManager jobManager = Mockito.mock(MTMVJobManager.class);
        MTMVService service = new MTMVService(relationManager, jobManager);

        MTMV baseTable = mockMv(InternalCatalog.INTERNAL_CATALOG_ID, 10L, 100L, "db_src", "t_base",
                RefreshTrigger.MANUAL);
        BaseTableInfo tableInfo = new BaseTableInfo(baseTable);

        service.dropTable(tableInfo);
        Mockito.verify(relationManager, Mockito.times(1)).dropTable(tableInfo);
        Mockito.verify(jobManager, Mockito.times(1)).dropTable(tableInfo);
    }

    @Test
    public void testDropTablesAsyncDispatchesToHooks() {
        MTMVRelationManager relationManager = Mockito.mock(MTMVRelationManager.class);
        MTMVJobManager jobManager = Mockito.mock(MTMVJobManager.class);
        MTMVService service = new MTMVService(relationManager, jobManager);

        MTMV baseTable1 = mockMv(InternalCatalog.INTERNAL_CATALOG_ID, 10L, 100L, "db_src", "t_base1",
                RefreshTrigger.MANUAL);
        MTMV baseTable2 = mockMv(InternalCatalog.INTERNAL_CATALOG_ID, 10L, 101L, "db_src", "t_base2",
                RefreshTrigger.MANUAL);
        BaseTableInfo info1 = new BaseTableInfo(baseTable1);
        BaseTableInfo info2 = new BaseTableInfo(baseTable2);
        List<BaseTableInfo> infos = Arrays.asList(info1, info2);
        EditLogItem edit = Mockito.mock(EditLogItem.class);
        Mockito.when(relationManager.dropTablesAsync(infos)).thenReturn(Collections.singletonList(edit));
        Mockito.when(jobManager.dropTablesAsync(infos)).thenReturn(Collections.emptyList());

        List<EditLogItem> result = service.dropTablesAsync(infos);
        Assertions.assertEquals(Collections.singletonList(edit), result);
        Mockito.verify(relationManager, Mockito.times(1)).dropTablesAsync(infos);
        Mockito.verify(jobManager, Mockito.times(1)).dropTablesAsync(infos);
    }
}
