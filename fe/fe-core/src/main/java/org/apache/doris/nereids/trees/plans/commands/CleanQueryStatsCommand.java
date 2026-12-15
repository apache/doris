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
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.persist.CleanQueryStatsInfo;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import org.apache.commons.lang3.StringUtils;

/**
 * CLEAN ALL QUERY STATS;
 * CLEAN DATABASE QUERY STATS FROM db;
 * CLEAN TABLE QUERY STATS FROM db.table;
 */
public class CleanQueryStatsCommand extends Command implements ForwardWithSync {
    private final String dbName;
    private final TableNameInfo tableNameInfo;
    private final Scope scope;

    /**
     * CLEAN ALL QUERY STATS
     */
    public CleanQueryStatsCommand() {
        super(PlanType.CLEAN_QUERY_STATS_COMMAND);
        this.scope = Scope.ALL;
        this.tableNameInfo = null;
        this.dbName = null;
    }

    /**
     * CLEAN DATABASE QUERY STATS FROM db;
     */
    public CleanQueryStatsCommand(String dbName) {
        super(PlanType.CLEAN_QUERY_STATS_COMMAND);
        this.dbName = dbName;
        this.tableNameInfo = null;
        this.scope = Scope.DB;
    }

    /**
     * CLEAN TABLE QUERY STATS FROM db.table;
     */
    public CleanQueryStatsCommand(TableNameInfo tableNameInfo) {
        super(PlanType.CLEAN_QUERY_STATS_COMMAND);
        this.dbName = null;
        this.tableNameInfo = tableNameInfo;
        this.scope = Scope.TABLE;
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        // Both lookup and local application of the journal entry resolve names in the bound session.
        ctx.withThreadLocal(() -> {
            ctx.getEnv().cleanQueryStats(validateAndResolve(ctx));
            return null;
        });
    }

    private CleanQueryStatsInfo validateAndResolve(ConnectContext ctx) throws AnalysisException {
        Env env = ctx.getEnv();
        switch (scope) {
            case ALL:
                if (!env.getAccessManager().checkGlobalPriv(ctx, PrivPredicate.ADMIN)) {
                    ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR,
                            "CLEAN ALL QUERY STATS");
                }
                return new CleanQueryStatsInfo(scope, ctx.getCurrentCatalog().getName(), null, null);
            case DB:
                String database = StringUtils.isEmpty(dbName) ? ctx.getDatabase() : dbName;
                if (StringUtils.isEmpty(database)) {
                    ErrorReport.reportAnalysisException(ErrorCode.ERR_NO_DB_ERROR);
                }
                CatalogIf<?> catalog = ctx.getCurrentCatalog();
                catalog.getDbOrAnalysisException(database);
                if (!env.getAccessManager().checkDbPriv(ctx, catalog.getName(), database, PrivPredicate.ALTER)) {
                    ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR,
                            "CLEAN DATABASE QUERY STATS FOR " + database);
                }
                return new CleanQueryStatsInfo(scope, catalog.getName(), database, null);
            case TABLE:
                tableNameInfo.analyze(ctx.getNameSpaceContext());
                String ctl = tableNameInfo.getCtl();
                String db = tableNameInfo.getDb();
                DatabaseIf<?> target = env.getCatalogMgr().getCatalogOrAnalysisException(ctl)
                        .getDbOrAnalysisException(db);
                // Journal the internal name so replay cannot target a permanent table shadowed by a temporary one.
                String table = target.getTableOrAnalysisException(tableNameInfo.getTbl()).getName();
                if (!env.getAccessManager().checkTblPriv(ctx, tableNameInfo, PrivPredicate.ALTER)) {
                    ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR,
                            "CLEAN TABLE QUERY STATS FROM " + tableNameInfo);
                }
                return new CleanQueryStatsInfo(scope, ctl, db, table);
            default:
                throw new IllegalStateException("Unexpected value: " + scope);
        }
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitCleanQueryStatsCommand(this, context);
    }

    /**
     * Scope of clean query stats
     */
    public enum Scope {
        ALL, DB, TABLE
    }

    @Override
    public StmtType stmtType() {
        return StmtType.CLEAN;
    }
}
