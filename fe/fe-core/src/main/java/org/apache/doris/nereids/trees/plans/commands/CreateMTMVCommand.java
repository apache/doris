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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.StmtType;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateStreamInfo;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * create multi table materialized view
 */
public class CreateMTMVCommand extends Command implements ForwardWithSync {

    public static final Logger LOG = LogManager.getLogger(CreateMTMVCommand.class);
    private final CreateMTMVInfo createMTMVInfo;

    /**
     * constructor
     */
    public CreateMTMVCommand(CreateMTMVInfo createMTMVInfo) {
        super(PlanType.CREATE_MTMV_COMMAND);
        this.createMTMVInfo = Objects.requireNonNull(createMTMVInfo, "require CreateMTMVInfo object");
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        createMTMVInfo.analyze(ctx);
        // createTable returns true only when IF NOT EXISTS found an object that is
        // already registered under the MTMV name and skipped the create. Return
        // immediately: the rollback below must never drop that pre-existing object
        // (dropMtmvForce would delete an ordinary table sharing the name).
        if (Env.getCurrentEnv().createTable(this.createMTMVInfo)) {
            return;
        }
        List<String> createdStreamNames = new ArrayList<>();
        try {
            createIvmStreams(ctx, createdStreamNames);
        } catch (Exception e) {
            // Rollback: drop any streams we already created, then force-drop the MTMV
            dropStreamsForce(createdStreamNames);
            dropMtmvForce();
            throw e;
        }
    }

    /**
     * If the MTMV enables IVM, automatically
     * creates a stream for each base table so the delta rewrite path can
     * read changelog data through the existing stream scan infrastructure.
     */
    private void createIvmStreams(ConnectContext ctx,
            List<String> createdStreamNames) throws Exception {
        if (!createMTMVInfo.isEnableIvm()) {
            return;
        }
        MTMVRelation relation = createMTMVInfo.getRelation();
        if (relation == null) {
            LOG.warn("IVM: no relation found for MTMV {}, skip stream creation",
                    createMTMVInfo.getTableName());
            return;
        }
        Set<BaseTableInfo> baseTables = relation.getBaseTables();
        if (baseTables == null || baseTables.isEmpty()) {
            return;
        }
        String mvDbName = createMTMVInfo.getDbName();
        String mvName = createMTMVInfo.getTableName();
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(mvDbName);
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException(mvName);
        Set<TableNameInfo> excluded = mtmv.getExcludedTriggerTables();
        for (BaseTableInfo baseTableInfo : baseTables) {
            // Skip excluded trigger tables — they don't participate in incremental refresh
            if (excluded != null && MTMVPartitionUtil.isTableExcluded(excluded,
                    new TableNameInfo(baseTableInfo.getCtlName(),
                            baseTableInfo.getDbName(), baseTableInfo.getTableName()))) {
                LOG.info("IVM: skipping stream creation for excluded trigger table {}",
                        baseTableInfo.getTableName());
                continue;
            }
            TableIf table = MTMVUtil.getTable(baseTableInfo);
            createTableStream(ctx, db, mtmv, table, createdStreamNames);
        }
    }

    /**
     * Creates a stream for a single base table of an IVM MTMV if one is not already usable.
     * Drops any stale/unusable stream first, then creates a fresh one.
     *
     * @param ctx connection context
     * @param mvDb database containing the MTMV
     * @param mtmv the MTMV
     * @param baseTable the base table to create stream for
     * @return {@code true} if a new stream was created under the DB write lock,
     *         {@code false} if an existing usable stream was kept
     */
    public static boolean createTableStream(ConnectContext ctx, Database mvDb, MTMV mtmv, TableIf baseTable)
            throws UserException {
        return createTableStream(ctx, mvDb, mtmv, baseTable, null);
    }

    /**
     * Creates a stream and records its name for CREATE MTMV rollback.
     *
     * @param createdStreamNames output list to collect created stream names (for rollback)
     * @return {@code true} if a new stream was created, {@code false} if an existing usable stream was kept
     */
    private static boolean createTableStream(ConnectContext ctx, Database mvDb, MTMV mtmv, TableIf baseTable,
            List<String> createdStreamNames) throws UserException {
        String mvDbName = mvDb.getFullName();
        long mvId = mtmv.getId();
        List<String> baseTableFullQualifiers = baseTable.getFullQualifiers();
        String streamName = IvmUtil.streamName(mvId, baseTableFullQualifiers);
        TableNameInfo streamTableName = new TableNameInfo(
                InternalCatalog.INTERNAL_CATALOG_NAME, mvDbName, streamName);
        TableNameInfo baseTableName = new TableNameInfo(baseTableFullQualifiers);
        // Stream provisioning runs on two threads: the CREATE MTMV command loop and the
        // async IMMEDIATE refresh task's reconcile (see MTMVTask.reconcileIvmStreams).
        // Serialize the check-drop-create under the db write lock so neither side can drop
        // the other's freshly created stream or fail on a table-exists race. Callers do not
        // hold the db lock when they reach this helper, so the write lock is safe to take.
        mvDb.writeLockOrDdlException();
        try {
            // Drop old stream if exists, so validation always runs on the fresh stream
            TableIf oldStream = mvDb.getTableNullable(streamName);
            if (oldStream != null) {
                if (!(oldStream instanceof BaseTableStream)) {
                    throw new DdlException("IVM stream name conflicts with a non-stream table: " + streamName);
                }
                if (!IvmUtil.isStreamOwnedBy((BaseTableStream) oldStream, baseTableFullQualifiers)) {
                    throw new DdlException("IVM stream name conflicts with a stream for another base table: "
                            + streamName);
                }
                if (baseTable instanceof OlapTable
                        && IvmUtil.isIvmStreamUsable((BaseTableStream) oldStream, (OlapTable) baseTable)) {
                    // A concurrent provisioning path (the CREATE loop or the IMMEDIATE task's
                    // reconcile) already created a fresh stream: keep it instead of recreating
                    // it, so both paths succeed and neither rolls back the other's work. An old
                    // but stale/disabled stream still falls through to the drop-recreate below.
                    LOG.info("IVM: stream {} for MTMV {} base table {} already usable, skip recreation",
                            streamName, mvId, baseTable.getName());
                    return false;
                }
                Env.getCurrentInternalCatalog().dropTableWithoutCheck(
                        mvDb, (Table) oldStream, false, true /* forceDrop */);
            }
            Map<String, String> streamProps = new HashMap<>();
            streamProps.put(PropertyAnalyzer.PROPERTIES_STREAM_SHOW_INITIAL_ROWS, "true");
            streamProps.put(PropertyAnalyzer.PROPERTIES_STREAM_TYPE,
                    IvmUtil.IVM_STREAM_SCAN_TYPE.name().toLowerCase(Locale.ROOT));
            CreateStreamInfo streamInfo = new CreateStreamInfo(
                    false /* ifNotExists */, false /* orReplace */,
                    streamTableName, baseTableName,
                    streamProps, "" /* comment */);
            // Hidden internal IVM stream names (__doris_ivm_stream_...) are not directly granted
            // to MV owners; validate under an internal ADMIN context once the caller's MV and
            // base-table privileges have been verified, and restore the caller thread-local.
            ConnectContext prevCtx = ConnectContext.get();
            try {
                ConnectContext internalStreamCtx = MTMVPlanUtil.createMTMVContext(
                        mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, UserIdentity.ADMIN);
                streamInfo.validate(internalStreamCtx);
            } finally {
                if (prevCtx != null) {
                    prevCtx.setThreadLocalInfo();
                } else {
                    ConnectContext.remove();
                }
            }
            Env.getCurrentEnv().getInternalCatalog().createTableStream(
                    new CreateStreamCommand(streamInfo));
            if (createdStreamNames != null) {
                createdStreamNames.add(streamName);
            }
            LOG.info("IVM: auto-created stream {} for MTMV {} base table {}",
                    streamName, mvId, baseTable.getName());
            return true;
        } finally {
            mvDb.writeUnlock();
        }
    }

    private void dropStreamsForce(List<String> streamNames) {
        String mvDbName = createMTMVInfo.getDbName();
        Database db = null;
        try {
            db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(mvDbName);
        } catch (Exception ignored) {
            return;
        }
        for (String streamName : streamNames) {
            try {
                TableIf t = db.getTableOrAnalysisException(streamName);
                Env.getCurrentInternalCatalog().dropTableWithoutCheck(
                        db, (Table) t, false, true /* forceDrop */);
            } catch (Exception ignored) {
                LOG.warn("IVM: failed to force-drop stream {} during rollback, ignored", streamName);
            }
        }
    }

    private void dropMtmvForce() {
        try {
            Database db = Env.getCurrentInternalCatalog()
                    .getDbOrAnalysisException(createMTMVInfo.getDbName());
            TableIf t = db.getTableOrAnalysisException(
                    createMTMVInfo.getTableName());
            Env.getCurrentInternalCatalog().dropTableWithoutCheck(
                    db, (Table) t, false, true /* forceDrop */);
        } catch (Exception ignored) {
            LOG.warn("IVM: failed to force-drop MTMV {} during rollback, ignored",
                    createMTMVInfo.getTableName());
        }
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitCreateMTMVCommand(this, context);
    }

    @Override
    public StmtType stmtType() {
        return StmtType.CREATE;
    }

    public CreateMTMVInfo getCreateMTMVInfo() {
        return createMTMVInfo;
    }

}
