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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.ConnectorViewMetadata.Representation;
import org.apache.doris.datasource.plugin.ExternalViewDialect;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.qe.StmtExecutor;

import com.google.common.collect.Lists;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Represents the command for SHOW CREATE VIEW.
 */
public class ShowCreateViewCommand extends ShowCommand {
    private static final ShowResultSetMetaData VIEW_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("View", ScalarType.createVarchar(20)))
                    .addColumn(new Column("Create View", ScalarType.createVarchar(30)))
                    .addColumn(new Column("character_set_client", ScalarType.createVarchar(30)))
                    .addColumn(new Column("collation_connection", ScalarType.createVarchar(30)))
                    .build();

    private static final ShowResultSetMetaData DIALECT_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("View", ScalarType.createVarchar(256)))
                    .addColumn(new Column("Kind", ScalarType.createVarchar(32)))
                    .addColumn(new Column("Version", ScalarType.createVarchar(16)))
                    .addColumn(new Column("Dialect", ScalarType.createVarchar(64)))
                    .addColumn(new Column("Selected", ScalarType.createVarchar(8)))
                    .addColumn(new Column("Sql", ScalarType.createStringType()))
                    .addColumn(new Column("Diagnostic", ScalarType.createVarchar(1024)))
                    .build();

    private final TableNameInfo tblNameInfo;
    private final boolean showDialects;

    public ShowCreateViewCommand(TableNameInfo tableNameInfo) {
        this(tableNameInfo, false);
    }

    public ShowCreateViewCommand(TableNameInfo tableNameInfo, boolean showDialects) {
        super(PlanType.SHOW_CREATE_VIEW_COMMAND);
        this.tblNameInfo = tableNameInfo;
        this.showDialects = showDialects;
    }

    private void validate(ConnectContext ctx) throws AnalysisException {
        tblNameInfo.analyze(ctx.getNameSpaceContext());

        TableIf tableIf = Env.getCurrentEnv().getCatalogMgr()
                .getCatalogOrAnalysisException(tblNameInfo.getCtl())
                .getDbOrAnalysisException(tblNameInfo.getDb()).getTableOrAnalysisException(tblNameInfo.getTbl());

        if (tableIf instanceof MTMV) {
            ErrorReport.reportAnalysisException("not support async materialized view, "
                    + "please use `show create materialized view`");
        }

        PrivPredicate wanted;
        if (tableIf instanceof View) {
            wanted = PrivPredicate.SHOW_VIEW;
        } else {
            wanted = PrivPredicate.SHOW;
        }

        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ConnectContext.get(),
                tblNameInfo.getCtl(), tblNameInfo.getDb(), tblNameInfo.getTbl(), wanted)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "SHOW CREATE TABLE",
                                                ConnectContext.get().getQualifiedUser(),
                                                ConnectContext.get().getRemoteIP(),
                                                tblNameInfo.getDb() + ": " + tblNameInfo.getTbl());
        }
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitShowCreateViewCommand(this, context);
    }

    /**
     * One row per stored representation with its SQL, so that a view whose SQL Doris does not run can still be read;
     * {@code Selected} marks the representation Doris runs, and the view's diagnostic, if any, is on every row.
     */
    static List<List<String>> dialectRows(String viewName, ConnectorViewMetadata metadata) {
        ExternalViewDialect.Selection selection = ExternalViewDialect.select(metadata, Set.of());
        String version = metadata.version() == null ? "" : Integer.toString(metadata.version().versionId());
        String diagnostic = selection.diagnostic() == null ? "" : selection.diagnostic();
        List<List<String>> rows = new ArrayList<>();
        for (Representation representation : metadata.representations()) {
            boolean selected = selection.diagnostic() == null && "sql".equalsIgnoreCase(representation.type())
                    && Objects.equals(representation.dialect(), selection.label())
                    && Objects.equals(representation.sql(), selection.sql());
            rows.add(List.of(viewName, metadata.kind().name(), version,
                    representation.dialect() == null ? "<" + representation.type() + ">" : representation.dialect(),
                    Boolean.toString(selected), representation.sql() == null ? "" : representation.sql(), diagnostic));
        }
        if (rows.isEmpty()) {
            rows.add(List.of(viewName, metadata.kind().name(), version, "", "false", "", diagnostic));
        }
        return rows;
    }

    @Override
    public ShowResultSetMetaData getMetaData() {
        return showDialects ? DIALECT_META_DATA : VIEW_META_DATA;
    }

    @Override
    public ShowResultSet doRun(ConnectContext ctx, StmtExecutor executor) throws Exception {
        validate(ctx);
        // Fetch the catalog, database, and view metadata
        DatabaseIf db = ctx.getEnv().getCatalogMgr().getCatalogOrAnalysisException(tblNameInfo.getCtl())
                        .getDbOrMetaException(tblNameInfo.getDb());
        TableIf view = db.getTableOrMetaException(tblNameInfo.getTbl());

        // SHOW CREATE VIEW covers external views only when they are read through SUPPORTS_VIEW_METADATA; other
        // external views keep the error below that points to SHOW CREATE TABLE. SHOW VIEW DIALECTS reads both.
        if (view instanceof PluginDrivenExternalTable external && (showDialects || external.usesViewMetadata())
                && external.isView()) {
            if (!showDialects) {
                return new ShowResultSet(getMetaData(), List.of(List.of(view.getName(),
                        external.getCreateViewStatement(), "utf8mb4", "utf8mb4_0900_bin")));
            }
            return new ShowResultSet(getMetaData(), dialectRows(view.getName(), external.getViewMetadata()));
        }
        if (showDialects) {
            throw new AnalysisException("SHOW VIEW DIALECTS requires an external view");
        }
        if (!(view instanceof View)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_WRONG_OBJECT, tblNameInfo.getDb(), tblNameInfo.getTbl(),
                        "VIEW", "Use 'SHOW CREATE TABLE '" + tblNameInfo.getTbl());
        }

        List<List<String>> rows = Lists.newArrayList();
        // Lock the view to ensure consistent metadata access
        view.readLock();
        try {
            List<String> createViewStmt = Lists.newArrayList();
            ctx.getEnv().getDdlStmt(null, null, view, createViewStmt, null, null, false, true,
                        false, -1L, false, false);

            if (!createViewStmt.isEmpty()) {
                rows.add(Lists.newArrayList(view.getName(), createViewStmt.get(0), "utf8mb4", "utf8mb4_0900_bin"));
            }
        } finally {
            view.readUnlock();
        }

        // Set the result set and send it using the executor
        return new ShowResultSet(getMetaData(), rows);
    }
}
