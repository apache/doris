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

import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.nereids.trees.plans.commands.info.CancelMTMVTaskInfo;
import org.apache.doris.nereids.trees.plans.commands.info.PauseMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.ResumeMTMVInfo;
import org.apache.doris.persist.EditLog.EditLogItem;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * Contains all operations that affect the mtmv
 */
public interface MTMVHookService {
    /**
     * triggered after create mtmv, only once
     *
     * @param mtmv
     */
    void postCreateMTMV(MTMV mtmv);

    /**
     * triggered when playing `create mtmv` logs
     * When triggered, db has not completed playback yet, so use dbId as param
     *
     * @param mtmv
     * @param dbId when load from image, table.getDatabase() will be null, so need dbId as param
     */
    void registerMTMV(MTMV mtmv, Long dbId);

    /**
     * triggered when playing `drop mtmv` logs
     *
     * @param mtmv
     */
    void unregisterMTMV(MTMV mtmv);

    /**
     * triggered when refresh mtmv
     *
     * @param info
     * @throws DdlException
     * @throws MetaNotFoundException
     */
    void refreshMTMV(RefreshMTMVInfo info) throws DdlException, MetaNotFoundException, JobException;

    /**
     * triggered when mtmv task finish
     *
     * @param mtmv
     * @param relation
     * @param task
     */
    void refreshComplete(MTMV mtmv, MTMVRelation relation, MTMVTask task);

    /**
     * Triggered when baseTable is dropped
     *
     * @param baseTableInfo info of the dropped base table
     */
    void dropTable(BaseTableInfo baseTableInfo);

    /**
     * Triggered when multiple base tables are dropped (for example during DROP DATABASE),
     * returning any edit log items to be flushed asynchronously after locks are released.
     *
     * @param baseTableInfos infos of the dropped base tables
     * @return edit log items produced by this hook
     */
    List<EditLogItem> dropTablesAsync(Collection<BaseTableInfo> baseTableInfos);

    /**
     * Triggered when baseTable is altered
     *
     * @param oldTableInfo info before alter
     * @param newTableInfo info after alter
     * @param isReplace
     * @param queryJudgedChange the change, left to the judgement of the query of each MV that reads the
     *                          table, or null when the alter is not one a query decides
     */
    void alterTable(BaseTableInfo oldTableInfo, Optional<BaseTableInfo> newTableInfo, boolean isReplace,
            QueryJudgedChange queryJudgedChange);

    /**
     * A change to a base table that is left to the query of each view that reads it.
     *
     * <p>It carries the two things such an answer is held against. The columns are what the query is asked
     * about: they are the names the change gives the table or takes away from it, and a name is what the
     * change moves -- a column added where the query reaches a name answers for it from then on, and one
     * taken away leaves the name to whatever else answers to it. Whether the change has reached the table is
     * asked again after the query has been analysed, because a table moves on between the two, and the
     * answer has to be about the table the change left rather than about a later one.
     */
    class QueryJudgedChange {
        private final Set<String> columns;
        private final BooleanSupplier hasReachedTheTable;

        public QueryJudgedChange(Set<String> columns, BooleanSupplier hasReachedTheTable) {
            this.columns = columns;
            this.hasReachedTheTable = hasReachedTheTable;
        }

        public Set<String> columns() {
            return columns;
        }

        public boolean hasReachedTheTable() {
            return hasReachedTheTable.getAsBoolean();
        }
    }

    /**
     * Triggered when pause mtmv
     *
     * @param info
     */
    void pauseMTMV(PauseMTMVInfo info) throws MetaNotFoundException, DdlException, JobException;

    /**
     * Triggered when resume mtmv
     *
     * @param info
     */
    void resumeMTMV(ResumeMTMVInfo info) throws MetaNotFoundException, DdlException, JobException;

    /**
     * cancel mtmv task
     *
     * @param info
     */
    void cancelMTMVTask(CancelMTMVTaskInfo info) throws DdlException, MetaNotFoundException, JobException;

    /**
     * Triggered when baseView is altered
     *
     * @param baseViewInfo
     */
    void alterView(BaseTableInfo baseViewInfo);

    /**
     * Triggered when baseView is dropped
     *
     * @param baseViewInfo
     */
    void dropView(BaseTableInfo baseViewInfo);
}
