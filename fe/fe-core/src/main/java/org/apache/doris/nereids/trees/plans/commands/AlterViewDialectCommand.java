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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.Version;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorViewDialectChange;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.plugin.ExternalViewDialect;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.analysis.ExternalViewDialectValidator;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import java.util.Objects;

/**
 * {@code ALTER VIEW view ADD DIALECT AS query} and {@code ALTER VIEW view MODIFY DIALECT AS query}: stores the query as
 * the Doris SQL of an Iceberg view in a new version of the view, for a catalog whose connector declares
 * {@link ConnectorCapability#SUPPORTS_VIEW_DIALECT_WRITE}. ADD requires that the view stores no Doris SQL and appends
 * it; MODIFY requires that it stores some and replaces it in place. The query is stored as it was written, and is
 * validated against the view's current version first ({@link ExternalViewDialectValidator}); the connector writes the
 * new version only if the view is still at that version. Doris views keep {@code ALTER VIEW ... AS}.
 */
public class AlterViewDialectCommand extends Command implements ForwardWithSync {
    /** The engine-name a version written by this command records. */
    static final String ENGINE_NAME = "doris";

    private final TableNameInfo viewName;
    private final ConnectorViewDialectChange.Operation operation;
    private final String querySql;

    /** Creates the command; {@code querySql} is the text of the query as the statement spells it. */
    public AlterViewDialectCommand(TableNameInfo viewName, ConnectorViewDialectChange.Operation operation,
            String querySql) {
        super(PlanType.ALTER_VIEW_DIALECT_COMMAND);
        this.viewName = Objects.requireNonNull(viewName, "viewName");
        this.operation = Objects.requireNonNull(operation, "operation");
        this.querySql = Objects.requireNonNull(querySql, "querySql");
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        executor.checkBlockRules();
        viewName.analyze(ctx.getNameSpaceContext());
        CatalogIf<?> catalog = Env.getCurrentEnv().getCatalogMgr().getCatalogOrAnalysisException(viewName.getCtl());
        TableIf table = catalog.getDbOrAnalysisException(viewName.getDb())
                .getTableOrAnalysisException(viewName.getTbl());
        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ctx, viewName, PrivPredicate.ALTER)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLE_ACCESS_DENIED_ERROR,
                    PrivPredicate.ALTER.getPrivs().toString(), viewName.getTbl());
        }
        PluginDrivenExternalTable view = checkTarget(catalog, table);
        ConnectorViewMetadata metadata = view.getViewMetadata();
        checkStoredDialects(metadata);
        ExternalViewDialectValidator.validate(ctx, view, metadata, querySql);
        ((PluginDrivenExternalCatalog) catalog).alterViewDialect(view, new ConnectorViewDialectChange(operation,
                ExternalViewDialect.DORIS, querySql, metadata.version(), ENGINE_NAME,
                Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH));
    }

    /** The view to change: an external view of a catalog that writes view dialects. */
    PluginDrivenExternalTable checkTarget(CatalogIf<?> catalog, TableIf table) {
        if (table instanceof View) {
            throw new AnalysisException(displayName() + " is a Doris view; use ALTER VIEW ... AS to change its query");
        }
        if (!(table instanceof PluginDrivenExternalTable) || !((PluginDrivenExternalTable) table).isView()) {
            throw new AnalysisException(displayName() + " is not an Iceberg view");
        }
        PluginDrivenExternalTable view = (PluginDrivenExternalTable) table;
        if (!view.usesViewMetadata() || !((PluginDrivenExternalCatalog) catalog)
                .hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_DIALECT_WRITE)) {
            throw new AnalysisException("ALTER VIEW ... " + operation + " DIALECT requires an Iceberg catalog with "
                    + "'iceberg.catalog.type' = 'hms' and 'iceberg.view.dialect-mode' = 'true'; catalog "
                    + viewName.getCtl() + " is not one"
                    + ("hms".equalsIgnoreCase(catalog.getType())
                            ? ". To change an Iceberg view of a Hive catalog, use an Iceberg catalog on the same Hive "
                                    + "Metastore" : ""));
        }
        return view;
    }

    /** Checks that the view stores Doris SQL for a MODIFY and none for an ADD, and that its SQL can be read. */
    void checkStoredDialects(ConnectorViewMetadata metadata) {
        if (metadata.kind() != ConnectorViewMetadata.Kind.ICEBERG_VIEW) {
            throw new AnalysisException(displayName() + " is a Hive view; only Iceberg views store dialects");
        }
        ExternalViewDialect.Selection stored = ExternalViewDialect.storedDoris(metadata);
        if (stored.diagnostic() != null) {
            throw new AnalysisException(stored.diagnostic());
        }
        if (operation == ConnectorViewDialectChange.Operation.ADD && stored.sql() != null) {
            throw new AnalysisException("View " + displayName() + " already has Doris SQL (dialect '" + stored.label()
                    + "'); use MODIFY DIALECT");
        }
        if (operation == ConnectorViewDialectChange.Operation.MODIFY && stored.sql() == null) {
            throw new AnalysisException("View " + displayName() + " has no Doris SQL; use ADD DIALECT");
        }
    }

    private String displayName() {
        return viewName.getCtl() + "." + viewName.getDb() + "." + viewName.getTbl();
    }

    public TableNameInfo getViewName() {
        return viewName;
    }

    public ConnectorViewDialectChange.Operation getOperation() {
        return operation;
    }

    public String getQuerySql() {
        return querySql;
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitAlterViewDialectCommand(this, context);
    }

    @Override
    public StmtType stmtType() {
        return StmtType.ALTER;
    }
}
