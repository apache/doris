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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.event.DropPartitionEvent;
import org.apache.doris.event.Event;
import org.apache.doris.event.EventException;
import org.apache.doris.event.EventListener;
import org.apache.doris.event.TableEvent;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshTrigger;
import org.apache.doris.nereids.trees.plans.commands.info.CancelMTMVTaskInfo;
import org.apache.doris.nereids.trees.plans.commands.info.PauseMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.ResumeMTMVInfo;
import org.apache.doris.persist.EditLog.EditLogItem;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class MTMVService implements EventListener {
    private static final Logger LOG = LogManager.getLogger(MTMVService.class);

    private static final class RefreshState {
        private int running;
        private boolean changed;
    }

    private Map<String, MTMVHookService> hooks = Maps.newConcurrentMap();
    private MTMVRelationManager relationManager = new MTMVRelationManager();
    private MTMVJobManager jobManager = new MTMVJobManager();
    private final ConcurrentHashMap<Long, RefreshState> refreshingMvs = new ConcurrentHashMap<>();

    public MTMVService() {
        this(new MTMVRelationManager(), new MTMVJobManager());
    }

    @VisibleForTesting
    MTMVService(MTMVRelationManager relationManager, MTMVJobManager jobManager) {
        this.relationManager = Objects.requireNonNull(relationManager, "relationManager can not be null");
        this.jobManager = Objects.requireNonNull(jobManager, "jobManager can not be null");
        registerHook("MTMVJobManager", jobManager);
        registerHook("MTMVRelationManager", relationManager);
    }

    public MTMVRelationManager getRelationManager() {
        return relationManager;
    }

    public void registerHook(String name, MTMVHookService mtmvHookService) {
        Objects.requireNonNull(name);
        Objects.requireNonNull(mtmvHookService);
        hooks.put(name, mtmvHookService);
        LOG.info("registerHook: " + name);
    }

    public void deregisterHook(String name) {
        hooks.remove(name);
        LOG.info("deregisterHook: " + name);
    }

    public void registerMTMV(MTMV mtmv, Long dbId) {
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        LOG.info("registerMTMV: " + mtmv.getName());
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.registerMTMV(mtmv, dbId);
        }
    }

    public void unregisterMTMV(MTMV mtmv) {
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        LOG.info("deregisterMTMV: " + mtmv.getName());
        mtmv.writeMvLock();
        try {
            for (MTMVHookService mtmvHookService : hooks.values()) {
                mtmvHookService.unregisterMTMV(mtmv);
            }
        } finally {
            mtmv.writeMvUnlock();
        }
    }

    public void refreshMTMV(RefreshMTMVInfo info) throws DdlException, MetaNotFoundException, JobException {
        Objects.requireNonNull(info, "info can not be null");
        LOG.info("refreshMTMV, RefreshMTMVInfo: {}", info);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.refreshMTMV(info);
        }
    }

    public void dropTable(BaseTableInfo baseTableInfo) {
        Objects.requireNonNull(baseTableInfo, "baseTableInfo can not be null");
        LOG.info("dropTable, table: {}", baseTableInfo);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.dropTable(baseTableInfo);
        }
    }

    public List<EditLogItem> dropTablesAsync(Collection<BaseTableInfo> baseTableInfos) {
        Objects.requireNonNull(baseTableInfos, "baseTableInfos can not be null");
        if (baseTableInfos.isEmpty()) {
            return Collections.emptyList();
        }
        LOG.info("dropTablesAsync, tableCount: {}", baseTableInfos.size());
        if (LOG.isDebugEnabled()) {
            LOG.debug("dropTablesAsync, tables: {}", baseTableInfos);
        }
        List<EditLogItem> edits = Collections.emptyList();
        for (MTMVHookService mtmvHookService : hooks.values()) {
            if (mtmvHookService == relationManager) {
                edits = relationManager.dropTablesAsync(baseTableInfos);
            } else {
                for (BaseTableInfo baseTableInfo : baseTableInfos) {
                    mtmvHookService.dropTable(baseTableInfo);
                }
            }
        }
        return edits;
    }

    public void alterTable(BaseTableInfo oldTableInfo, Optional<BaseTableInfo> newTableInfo, boolean isReplace,
            MTMVHookService.QueryJudgedChange queryJudgedChange) {
        Objects.requireNonNull(oldTableInfo, "oldTableInfo can not be null");
        Objects.requireNonNull(newTableInfo, "newTableInfo can not be null");
        LOG.info("alterTable, oldTableInfo: {}, newTableInfo: {}, isReplace: {}, queryJudgedColumns: {}",
                oldTableInfo, newTableInfo, isReplace,
                queryJudgedChange == null ? null : queryJudgedChange.columns());
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.alterTable(oldTableInfo, newTableInfo, isReplace, queryJudgedChange);
        }
    }

    public void dropView(BaseTableInfo baseViewInfo) {
        Objects.requireNonNull(baseViewInfo, "baseViewInfo can not be null");
        LOG.info("dropView, view: {}", baseViewInfo);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.dropView(baseViewInfo);
        }
    }

    public void alterView(BaseTableInfo baseViewInfo) {
        Objects.requireNonNull(baseViewInfo, "baseViewInfo can not be null");
        LOG.info("alterView, view: {}", baseViewInfo);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.alterView(baseViewInfo);
        }
    }

    public void refreshComplete(MTMV mtmv, MTMVRelation cache, MTMVTask task) {
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        Objects.requireNonNull(task, "task can not be null");
        LOG.info("refreshComplete: " + mtmv.getName());
        mtmv.writeMvLock();
        try {
            for (MTMVHookService mtmvHookService : hooks.values()) {
                mtmvHookService.refreshComplete(mtmv, cache, task);
            }
        } finally {
            mtmv.writeMvUnlock();
        }
    }

    public void pauseMTMV(PauseMTMVInfo info) throws DdlException, MetaNotFoundException, JobException {
        Objects.requireNonNull(info, "info can not be null");
        LOG.info("pauseMTMV, PauseMTMVInfo: {}", info);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.pauseMTMV(info);
        }
    }

    public void resumeMTMV(ResumeMTMVInfo info) throws MetaNotFoundException, DdlException, JobException {
        Objects.requireNonNull(info, "info can not be null");
        LOG.info("resumeMTMV, ResumeMTMVInfo: {}", info);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.resumeMTMV(info);
        }
    }

    public void cancelMTMVTask(CancelMTMVTaskInfo info) throws MetaNotFoundException, DdlException, JobException {
        Objects.requireNonNull(info, "info can not be null");
        LOG.info("cancelMTMVTask, CancelMTMVTaskInfo: {}", info);
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.cancelMTMVTask(info);
        }
    }

    public void beginRefresh(long mvId) {
        refreshingMvs.compute(mvId, (k, state) -> {
            if (state == null) {
                state = new RefreshState();
            }
            state.running++;
            return state;
        });
    }

    public boolean finishRefresh(long mvId) {
        boolean[] changed = {false};
        refreshingMvs.computeIfPresent(mvId, (k, state) -> {
            state.running--;
            if (state.running <= 0) {
                changed[0] = state.changed;
                return null;
            }
            return state;
        });
        return changed[0];
    }

    public void triggerOnCommitAfterRefresh(long dbId, long mvId) {
        TableIf table;
        try {
            table = Env.getCurrentInternalCatalog()
                    .getDbOrAnalysisException(dbId)
                    .getTableOrAnalysisException(mvId);
        } catch (AnalysisException e) {
            LOG.warn("skip triggerOnCommitAfterRefresh, table not found, dbId: {}, mvId: {}", dbId, mvId, e);
            return;
        }
        triggerDownstreamOnCommit(table);
    }

    @Override
    public void processEvent(Event event) throws EventException {
        Objects.requireNonNull(event, "event can not be null");
        if (!(event instanceof TableEvent)) {
            return;
        }
        if (event instanceof DropPartitionEvent && ((DropPartitionEvent) event).isTempPartition()) {
            return;
        }
        TableEvent tableEvent = (TableEvent) event;
        LOG.info("processEvent, Event: {}", event);
        TableIf table;
        try {
            table = Env.getCurrentEnv().getCatalogMgr()
                    .getCatalogOrAnalysisException(tableEvent.getCtlName())
                    .getDbOrAnalysisException(tableEvent.getDbName())
                    .getTableOrAnalysisException(tableEvent.getTableName());
        } catch (AnalysisException e) {
            throw new EventException(e);
        }
        boolean suppressed = refreshingMvs.computeIfPresent(table.getId(), (k, state) -> {
            state.changed = true;
            return state;
        }) != null;
        if (suppressed) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("suppress event during mv refresh, table: {}, event: {}", table.getName(), event);
            }
            return;
        }
        triggerDownstreamOnCommit(table);
    }

    private void triggerDownstreamOnCommit(TableIf table) {
        Set<BaseTableInfo> mtmvs = relationManager.getMtmvsByBaseTableOneLevelAndFromView(
                new BaseTableInfo(table));
        for (BaseTableInfo baseTableInfo : mtmvs) {
            try {
                // check if mtmv should trigger by event
                MTMV mtmv = (MTMV) MTMVUtil.getTable(baseTableInfo);
                if (shouldRefreshOnBaseTableDataChange(mtmv, table)) {
                    jobManager.onCommit(mtmv);
                }
            } catch (Exception e) {
                LOG.warn("trigger downstream mtmv failed, baseTable: {}, mtmv: {}",
                        table.getName(), baseTableInfo, e);
            }
        }
    }

    private boolean shouldRefreshOnBaseTableDataChange(MTMV mtmv, TableIf table) {
        TableNameInfo tableName = null;
        try {
            tableName = TableNameInfoUtils.fromTableOrNull(table);
        } catch (Exception e) {
            LOG.warn("skip refresh mtmv: {}, because get TableName failed: {}",
                    mtmv.getName(), table == null ? "null" : table.getName());
            return false;
        }
        if (tableName == null) {
            LOG.warn("skip refresh mtmv: {}, because get TableName failed: {}",
                    mtmv.getName(), table == null ? "null" : table.getName());
            return false;
        }
        if (MTMVPartitionUtil.isTableExcluded(mtmv.getExcludedTriggerTables(), tableName)) {
            LOG.info("skip refresh mtmv: {}, because exclude trigger table: {}",
                    mtmv.getName(), table.getName());
            return false;
        }
        return mtmv.getRefreshInfo().getRefreshTriggerInfo().getRefreshTrigger().equals(RefreshTrigger.COMMIT);
    }

    public void createJob(MTMV mtmv, boolean isReplay) {
        jobManager.createJob(mtmv, isReplay);
    }

    public void dropJob(MTMV mtmv, boolean isReplay) {
        jobManager.dropJob(mtmv, isReplay);
    }

    public void alterJob(MTMV mtmv, boolean isReplay) {
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        LOG.info("alterMTMV, mtmvName: {}", mtmv.getName());
        jobManager.alterJob(mtmv, isReplay);
    }

    public void postCreateMTMV(MTMV mtmv) {
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        LOG.info("postCreateMTMV, mtmvName: {}", mtmv.getName());
        for (MTMVHookService mtmvHookService : hooks.values()) {
            mtmvHookService.postCreateMTMV(mtmv);
        }
    }
}
