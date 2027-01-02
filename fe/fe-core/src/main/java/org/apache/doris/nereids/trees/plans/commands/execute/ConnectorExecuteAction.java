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

package org.apache.doris.nereids.trees.plans.commands.execute;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.UserException;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureOps;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.procedure.ProcedureExecutionMode;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.connector.converter.UnboundExpressionToConnectorPredicateConverter;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.qe.CommonResultSet;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.ResultSetMetaData;

import com.google.common.base.Preconditions;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Engine-side {@link ExecuteAction} adapter that routes {@code ALTER TABLE t EXECUTE proc(...)} on a
 * {@link PluginDrivenExternalTable} to the connector's {@link ConnectorProcedureOps} (P6.4-T07).
 *
 * <p>The procedure-side analogue of the connector scan/write dispatch: it threads the catalog's
 * {@link ConnectorSession} and the resolved {@link ConnectorTableHandle} into
 * {@code getProcedureOps().execute(...)} (mirroring {@code PhysicalPlanTranslator.visitPhysicalConnectorTableSink}),
 * then wraps the engine-neutral {@link ConnectorProcedureResult} back into a {@code ResultSet}.</p>
 *
 * <p><b>Engine/connector split (D-062 §2).</b> The engine keeps the command shell — this adapter performs
 * the {@code ALTER} privilege check ({@link #validate}), the committed-mutation fence, and the single-row
 * {@code CommonResultSet} wrapping ({@link #execute}). The connector owns the procedure body — per-argument
 * validation (the {@code NamedArguments} framework is not reachable across the import gate), the underlying SDK
 * call and the result schema/rows. The fence persists follower replay identity and refreshes leader caches before
 * result conversion. The connector signals failures with an
 * unchecked {@link DorisConnectorException}; this adapter converts it to a {@code UserException} so
 * {@code ExecuteActionCommand.run()} re-wraps it with the legacy {@code "Failed to execute action:"} prefix.</p>
 *
 * <p><b>Live for the flipped SPI catalogs; per-handle for a gateway.</b> Iceberg and paimon are served by
 * their connector plugins, so their tables are {@code PluginDrivenExternalTable}s and {@code ALTER TABLE EXECUTE}
 * on them routes through this adapter today. Procedure ops are selected {@link Connector#getProcedureOps(
 * org.apache.doris.connector.spi.handle.ConnectorTableHandle) per-handle}: a single-format connector just returns
 * its connector-level ops, but a flipped {@code hms} gateway
 * exposes none at the connector level and diverts a foreign iceberg-on-HMS handle to its iceberg sibling.</p>
 */
public class ConnectorExecuteAction implements ExecuteAction {

    private final String actionType;
    private final Map<String, String> properties;
    private final Optional<PartitionNamesInfo> partitionNamesInfo;
    private final Optional<Expression> whereCondition;
    private final PluginDrivenExternalTable table;

    public ConnectorExecuteAction(String actionType, Map<String, String> properties,
            Optional<PartitionNamesInfo> partitionNamesInfo, Optional<Expression> whereCondition,
            PluginDrivenExternalTable table) {
        this.actionType = actionType;
        this.properties = properties != null ? properties : Collections.emptyMap();
        this.partitionNamesInfo = partitionNamesInfo;
        this.whereCondition = whereCondition;
        this.table = table;
    }

    @Override
    public void validate(TableNameInfo tableNameInfo, UserIdentity currentUser) throws UserException {
        // Engine keeps the ALTER privilege check (D-062 §2); per-argument validation is connector-owned and
        // runs inside execute() (the NamedArguments framework is not reachable across the connector import gate).
        if (!Env.getCurrentEnv().getAccessManager()
                .checkTblPriv(ConnectContext.get(), tableNameInfo.getCtl(), tableNameInfo.getDb(),
                        tableNameInfo.getTbl(), PrivPredicate.ALTER)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "ALTER",
                    currentUser.getQualifiedUser(), ConnectContext.get().getRemoteIP(),
                    tableNameInfo.getTbl());
        }
    }

    @Override
    public ResultSet execute(TableIf ignored) throws UserException {
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) table.getCatalog();
        Connector connector = catalog.getConnector();

        // Resolve the connector session + the target table handle FIRST, so procedure-ops selection is
        // PER-HANDLE. A single-format connector's per-handle getProcedureOps(handle) just returns its
        // connector-level ops, but a flipped hms GATEWAY exposes no connector-level procedures
        // (getProcedureOps() == null) while its iceberg-on-HMS tables do — getProcedureOps(handle) diverts a
        // foreign handle to the iceberg sibling, and a plain-hive handle keeps the null. Both dispatch arms
        // (single-call and distributed) also need the session/handle. Resolving the handle first means a bad
        // table name now surfaces "Table not found" before "does not support EXECUTE".
        ConnectorSession session = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        ConnectorTableHandle tableHandle = metadata
                .getTableHandleForDdl(session, table.getRemoteDbName(), table.getRemoteName())
                .orElseThrow(() -> new AnalysisException("Table not found: " + table.getRemoteDbName()
                        + "." + table.getRemoteName() + " in catalog " + catalog.getName()));

        ConnectorProcedureOps procedureOps = connector.getProcedureOps(tableHandle);
        if (procedureOps == null) {
            throw new DdlException("Connector '" + catalog.getName() + "' (type: " + catalog.getType()
                    + ") does not support EXECUTE actions");
        }
        // The execution mode (the connector decides; no instanceof Iceberg, no procedure name hard-coded in the
        // engine) gates BOTH the WHERE handling and the dispatch arm.
        ProcedureExecutionMode mode = procedureOps.getExecutionMode(actionType);
        if (mode == ProcedureExecutionMode.SNAPSHOT_EXPORT) {
            checkSnapshotRead(catalog.getName(), metadata, session, tableHandle);
        }

        // WHERE handling is mode-split. Only a DISTRIBUTED rewrite (rewrite_data_files) scopes its work by a
        // WHERE; the eight pure-SDK SINGLE_CALL procedures reject any WHERE (fail-loud over silently dropping a
        // user predicate). The DISTRIBUTED arm lowers the WHERE to a neutral ConnectorPredicate below.
        if (whereCondition.isPresent() && mode != ProcedureExecutionMode.DISTRIBUTED) {
            throw new DdlException("WHERE condition is not supported for this EXECUTE action");
        }

        List<String> partitionNames = partitionNamesInfo
                .map(PartitionNamesInfo::getPartitionNames).orElse(Collections.emptyList());

        // A DISTRIBUTED procedure (rewrite_data_files) cannot be expressed by the single-row execute() contract,
        // so it goes to the distributed rewrite driver. Lower a present WHERE to a neutral ConnectorPredicate
        // here (engine half, no iceberg types); the converter is fail-loud, so an unrepresentable WHERE throws
        // rather than silently widening the rewrite scope.
        if (mode == ProcedureExecutionMode.DISTRIBUTED) {
            // Distributed rewriting plans file scans; acquire the scan-capable read handle only for this mode.
            tableHandle = metadata.getTableHandle(session, table.getRemoteDbName(), table.getRemoteName())
                    .orElseThrow(() -> new AnalysisException("Table not found: " + table.getRemoteDbName()
                            + "." + table.getRemoteName() + " in catalog " + catalog.getName()));
            ConnectorPredicate loweredWhere = whereCondition.isPresent()
                    ? UnboundExpressionToConnectorPredicateConverter.convert(whereCondition.get(), table)
                    : null;
            ConnectorRewriteDriver driver = new ConnectorRewriteDriver(ConnectContext.get(), table, catalog,
                    metadata, procedureOps, session, tableHandle, actionType, properties, partitionNames,
                    loweredWhere, ConnectContext.get() == null ? null : ConnectContext.get().getExecutor());
            try {
                ConnectorProcedureResult result = driver.run();
                return wrapResult(result);
            } catch (DorisConnectorException e) {
                throw new UserException(e.getMessage(), e);
            }
        }

        // SINGLE_CALL: the connector call is the mutation boundary. Fence the completed mutation before
        // converting its result, which can still fail on an invalid connector result.
        ConnectorProcedureResult result;
        try {
            result = procedureOps.execute(
                    session, tableHandle, actionType, properties, null, partitionNames);
            if (mode != ProcedureExecutionMode.SNAPSHOT_EXPORT) {
                Env.getCurrentEnv().getRefreshManager().refreshTableAfterExternalMutation(table);
            }
        } catch (DorisConnectorException e) {
            // Surface connector failures from either the procedure or post-commit connector cache invalidation as
            // a checked UserException so ExecuteActionCommand.run() re-wraps them with the legacy
            // "Failed to execute action:" prefix. Use the plain UserException type the legacy action bodies threw
            // (e.g. IcebergRollbackToSnapshotAction.executeAction), so getMessage() formats identically; the message
            // is kept verbatim (the connector preserves the legacy text byte-for-byte — T08 byte-parity).
            throw new UserException(e.getMessage(), e);
        }
        return wrapResult(result);
    }

    private void checkSnapshotRead(String catalog, ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle handle) throws UserException {
        ConnectContext ctx = ConnectContext.get();
        var access = Env.getCurrentEnv().getAccessManager();
        String database = table.getDatabase().getFullName();
        String name = table.getName();
        if (!access.checkTblPriv(ctx, catalog, database, name, PrivPredicate.SELECT)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "SELECT",
                    ctx.getQualifiedUser(), ctx.getRemoteIP(), name);
        }
        UserIdentity user = ctx.getCurrentUserIdentity();
        if (!user.isSystemUser()) {
            Set<String> columns = metadata.getTableSchema(session, handle).getColumns().stream()
                    .map(ConnectorColumn::getName).collect(Collectors.toSet());
            table.getFullSchema().stream().map(Column::getName).forEach(columns::add);
            if (!access.evalRowFilterPolicies(user, catalog, database, name).isEmpty()
                    || !access.evalDataMaskPolicies(user, catalog, database, name, columns).isEmpty()) {
                throw new DdlException("Cannot export a snapshot with row filters or column masks");
            }
        }
    }

    /**
     * Wraps the engine-neutral {@link ConnectorProcedureResult} into a {@link CommonResultSet}, enforcing the
     * legacy single-row contract (each row's width must equal the declared column count,
     * {@code BaseExecuteAction:106-108}). Mirrors {@code BaseExecuteAction.execute}, which returns {@code null}
     * when the metadata is absent OR the body row is {@code null}: the connector encodes a {@code null} body row
     * as {@code (schema, emptyRows)} ({@code BaseIcebergAction.execute}), so an empty schema OR zero rows maps to
     * a {@code null} ResultSet (the command sends nothing).
     */
    private ResultSet wrapResult(ConnectorProcedureResult result) {
        List<ConnectorColumn> resultSchema = result.getResultSchema();
        if (resultSchema == null || resultSchema.isEmpty()
                || (result.getRows().isEmpty() && !result.isPreserveEmptyResultSet())) {
            return null;
        }
        List<Column> columns = ConnectorColumnConverter.convertColumns(resultSchema);
        ResultSetMetaData metaData = new CommonResultSet.CommonResultSetMetaData(columns);
        for (List<String> row : result.getRows()) {
            Preconditions.checkState(columns.size() == row.size(),
                    "Result row size does not match metadata column count");
        }
        return new CommonResultSet(metaData, result.getRows());
    }

    @Override
    public boolean isSupported(TableIf table) {
        // The connector rejects unknown procedure names inside execute() with its own faithful message
        // ("Unsupported <engine> procedure: ..."), so there is no engine-side support pre-filter here.
        return true;
    }

    @Override
    public String getDescription() {
        return "Connector procedure: " + actionType;
    }

    @Override
    public String getActionType() {
        return actionType;
    }

    @Override
    public Map<String, String> getProperties() {
        return properties;
    }

    @Override
    public Optional<PartitionNamesInfo> getPartitionNamesInfo() {
        return partitionNamesInfo;
    }

    @Override
    public Optional<Expression> getWhereCondition() {
        return whereCondition;
    }
}
