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

package org.apache.doris.arrowflight;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.arrowflight.results.FlightSqlEndpointsLocation;
import org.apache.doris.common.ConnectionException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.AddConstraintCommand;
import org.apache.doris.nereids.trees.plans.commands.AlterStorageVaultCommand;
import org.apache.doris.nereids.trees.plans.commands.AlterSystemRenameComputeGroupCommand;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateIndexAnalyzerCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateIndexCharFilterCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateIndexNormalizerCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateIndexTokenFilterCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateIndexTokenizerCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateStorageVaultCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateStreamCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateWorkloadPolicyCommand;
import org.apache.doris.nereids.trees.plans.commands.DropCatalogRecycleBinCommand;
import org.apache.doris.nereids.trees.plans.commands.DropConstraintCommand;
import org.apache.doris.nereids.trees.plans.commands.SetOptionsCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTVFCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.WarmupSelectCommand;
import org.apache.doris.nereids.trees.plans.commands.load.CreateRoutineLoadCommand;
import org.apache.doris.nereids.trees.plans.commands.use.SwitchCommand;
import org.apache.doris.nereids.trees.plans.commands.use.UseCommand;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.Types;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectProcessor;
import org.apache.doris.qe.ResultSetMetaData;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Process one flgiht sql connection.
 * <p>
 * Must use try-with-resources.
 */
public class FlightSqlConnectProcessor extends ConnectProcessor implements AutoCloseable {
    private static final Logger LOG = LogManager.getLogger(FlightSqlConnectProcessor.class);

    // These no-result commands inherit StmtType.OTHER. Keep their classification local to DoPut:
    // OTHER also includes commands that produce results only at execution time.
    private static final Set<Class<? extends Command>> UNTYPED_UPDATES = Set.of(
            AddConstraintCommand.class, AlterStorageVaultCommand.class, AlterSystemRenameComputeGroupCommand.class,
            CreateCatalogCommand.class, CreateIndexAnalyzerCommand.class, CreateIndexCharFilterCommand.class,
            CreateIndexNormalizerCommand.class, CreateIndexTokenFilterCommand.class, CreateIndexTokenizerCommand.class,
            CreateRoutineLoadCommand.class, CreateStorageVaultCommand.class, CreateStreamCommand.class,
            CreateWorkloadPolicyCommand.class, DropCatalogRecycleBinCommand.class, DropConstraintCommand.class,
            InsertIntoTVFCommand.class);

    private Schema arrowSchema;
    private FlightSqlQuerySchema.ExecutionBinding binding;
    private boolean directUpdate;
    private boolean rejectedUpdate;

    public FlightSqlConnectProcessor(ConnectContext context) {
        super(context);
        context.setThreadLocalInfo();
    }

    public Schema getArrowSchema() {
        return arrowSchema;
    }

    public void prepare(MysqlCommand command) {
        // set status of query to OK.
        ctx.getState().reset();
        executor = null;

        if (command == null) {
            ErrorReport.report(ErrorCode.ERR_UNKNOWN_COM_ERROR);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_COM_ERROR, "Unknown command(" + command.toString() + ")");
            LOG.warn("Unknown command(" + command + ")");
            return;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("arrow flight sql handle command {}", command);
        }
        ctx.setCommand(command);
        ctx.setStartTime();
    }

    public void handleQuery(String query) throws ConnectionException {
        MysqlCommand command = MysqlCommand.COM_QUERY;
        prepare(command);
        resolveWorkloadGroupName();

        ctx.setRunningQuery(query);
        super.handleQuery(query);
    }

    void handleQuery(String query, FlightSqlQuerySchema.ExecutionBinding binding) throws ConnectionException {
        this.binding = binding;
        try {
            handleQuery(query);
        } finally {
            this.binding = null;
        }
    }

    void handleUpdate(String sql) throws ConnectionException {
        SessionVariable session = ctx.getSessionVariable();
        int queryTimeout = session.getQueryTimeoutS();
        directUpdate = true;
        try {
            handleQuery(sql);
            if (rejectedUpdate) {
                throw CallStatus.INVALID_ARGUMENT.withDescription(ctx.getState().getErrorMessage())
                        .toRuntimeException();
            }
        } finally {
            directUpdate = false;
            rejectedUpdate = false;
            // SET_VAR can apply before a later hint fails or validation rejects the request.
            // Without a StmtExecutor no one has restored those temporary values.
            if (session.getIsSingleSetVar()) {
                VariableMgr.restoreTemporaryAuditHintValues(session);
                // Restoring max_execution_time also overwrites an independently set query_timeout.
                session.setQueryTimeoutS(queryTimeout);
            }
        }
    }

    // Validate the whole parsed request before executing even the first SET. Schema discovery cannot
    // account for a preceding SET, and a query can name its own result column StatusResult.
    private static boolean isDirectUpdate(List<StatementBase> statements) {
        for (int i = 0; i < statements.size(); i++) {
            if (!(statements.get(i) instanceof LogicalPlanAdapter statement)
                    || !statement.getStatementContext().getPlaceholders().isEmpty()) {
                return false;
            }
            Plan plan = statement.getLogicalPlan();
            if (i == statements.size() - 1) {
                return plan instanceof Command command && isUpdateCommand(command);
            }
            if (!(plan instanceof UseCommand || plan instanceof SwitchCommand
                    || (plan instanceof SetOptionsCommand set && !set.toRedirectStatus().isForwardToMaster()))) {
                return false;
            }
        }
        return false;
    }

    static boolean isUpdateCommand(Command command) {
        // WARM UP SELECT inherits INSERT's type but can return statistics.
        if (command instanceof WarmupSelectCommand) {
            return false;
        }
        boolean update = switch (command.stmtType()) {
            case INSERT, UPDATE, DELETE, MERGE_INTO, CREATE, ALTER, DROP, TRUNCATE, RECOVER, DDL -> true;
            case OTHER -> UNTYPED_UPDATES.contains(command.getClass());
            default -> false;
        };
        if (!update) {
            return false;
        }
        ResultSetMetaData metadata = command.getResultSetMetaData();
        return metadata != null && metadata.getColumnCount() == 0;
    }

    @Override
    protected List<StatementBase> parseWithFallback(String originStmt, String convertedStmt,
            SessionVariable sessionVariable) throws ConnectionException {
        List<StatementBase> statements = super.parseWithFallback(originStmt, convertedStmt, sessionVariable);
        if (statements == null || (binding == null && !directUpdate)) {
            return statements;
        }
        try {
            if (directUpdate) {
                if (!isDirectUpdate(statements)) {
                    rejectedUpdate = true;
                    throw new IllegalArgumentException("Expected a DML or DDL statement for DoPut");
                }
                return statements;
            }
            if (statements.size() != 1 || !(statements.get(0) instanceof LogicalPlanAdapter)
                    || ((LogicalPlanAdapter) statements.get(0)).getLogicalPlan() instanceof Command) {
                throw new IllegalArgumentException("Parameters require a single query statement");
            }
            // The parser allocates new placeholder identifiers for each execution.
            binding.bind((LogicalPlanAdapter) statements.get(0));
            return statements;
        } catch (RuntimeException e) {
            for (StatementBase statement : statements) {
                if (statement instanceof LogicalPlanAdapter) {
                    StatementContext statementContext = ((LogicalPlanAdapter) statement).getStatementContext();
                    statementContext.close();
                    statementContext.closeConnectorStatementScope();
                }
            }
            handleQueryException(e, originStmt, null, null);
            return null;
        }
    }

    // TODO
    // private void handleInitDb() {
    //     handleInitDb(fullDbName);
    // }

    // TODO
    // private void handleFieldList() {
    //     handleFieldList(tableName);
    // }

    public void fetchArrowFlightSchema(int timeoutMs) {
        if (ctx.getFlightSqlEndpointsLocations().isEmpty()) {
            throw new RuntimeException("fetch arrow flight schema failed, no FlightSqlEndpointsLocations.");
        }
        for (FlightSqlEndpointsLocation endpointLoc : ctx.getFlightSqlEndpointsLocations()) {
            TNetworkAddress address = endpointLoc.getResultInternalServiceAddr();
            TUniqueId tid = endpointLoc.getFinstId();
            ArrayList<Expr> resultOutputExprs = endpointLoc.getResultOutputExprs();
            Types.PUniqueId queryId = Types.PUniqueId.newBuilder().setHi(tid.hi).setLo(tid.lo).build();
            try {
                InternalService.PFetchArrowFlightSchemaRequest request
                        = InternalService.PFetchArrowFlightSchemaRequest.newBuilder().setFinstId(queryId).build();

                Future<InternalService.PFetchArrowFlightSchemaResult> future = BackendServiceProxy.getInstance()
                        .fetchArrowFlightSchema(address, request);
                InternalService.PFetchArrowFlightSchemaResult pResult;
                pResult = future.get(timeoutMs, TimeUnit.MILLISECONDS);
                if (pResult == null) {
                    throw new RuntimeException(
                            String.format("fetch arrow flight schema timeout, queryId: %s", DebugUtil.printId(tid)));
                }
                Status resultStatus = new Status(pResult.getStatus());
                if (resultStatus.getErrorCode() != TStatusCode.OK) {
                    throw new RuntimeException(
                            String.format("fetch arrow flight schema failed, queryId: %s, errmsg: %s",
                                    DebugUtil.printId(tid), resultStatus));
                }

                TNetworkAddress resultPublicAccessAddr = new TNetworkAddress();
                if (pResult.hasBeArrowFlightIp()) {
                    resultPublicAccessAddr.setHostname(pResult.getBeArrowFlightIp().toStringUtf8());
                }
                if (pResult.hasBeArrowFlightPort()) {
                    resultPublicAccessAddr.setPort(pResult.getBeArrowFlightPort());
                }
                endpointLoc.setResultPublicAccessAddr(resultPublicAccessAddr);
                if (pResult.hasSchema() && pResult.getSchema().size() > 0) {
                    try (RootAllocator rootAllocator = new RootAllocator(Integer.MAX_VALUE);
                            ArrowStreamReader arrowStreamReader = new ArrowStreamReader(
                                    new ByteArrayInputStream(pResult.getSchema().toByteArray()), rootAllocator)) {
                        Schema schema;
                        // SchemaRoot belongs to ArrowStreamReader, it will be released when ArrowStreamReader is closed
                        VectorSchemaRoot root = arrowStreamReader.getVectorSchemaRoot();
                        List<FieldVector> fieldVectors = root.getFieldVectors();
                        if (fieldVectors.size() != resultOutputExprs.size()) {
                            throw new RuntimeException(
                                    String.format("Schema size %s' is not equal to arrow field size %s, queryId: %s.",
                                            fieldVectors.size(), resultOutputExprs.size(), DebugUtil.printId(tid)));
                        }
                        List<Field> fields = new ArrayList<>();
                        for (int i = 0; i < resultOutputExprs.size(); i++) {
                            fields.add(FlightSqlSchemaHelper.withDorisTypeMetadata(
                                    root.getSchema().getFields().get(i), resultOutputExprs.get(i).getType()));
                        }
                        // Compare and advertise the same complete metadata regardless of BE upgrade order.
                        schema = new Schema(fields, root.getSchema().getCustomMetadata());
                        if (arrowSchema == null) {
                            arrowSchema = schema;
                        } else if (!arrowSchema.equals(schema)) {
                            throw new RuntimeException(String.format(
                                    "The schema returned by results BE is different, first schema: %s, "
                                            + "new schema: %s, queryId: %s，backend: %s", arrowSchema, schema,
                                    DebugUtil.printId(tid), address));
                        }
                    } catch (Exception e) {
                        throw new RuntimeException("Read Arrow Flight Schema failed.", e);
                    }
                } else {
                    throw new RuntimeException(
                            String.format("get empty arrow flight schema, queryId: %s", DebugUtil.printId(tid)));
                }
            } catch (RpcException e) {
                throw new RuntimeException(
                        String.format("arrow flight schema fetch catch rpc exception, queryId: %s，backend: %s",
                                DebugUtil.printId(tid), address), e);
            } catch (InterruptedException e) {
                throw new RuntimeException(
                        String.format("arrow flight schema future get interrupted exception, queryId: %s，backend: %s",
                                DebugUtil.printId(tid), address), e);
            } catch (ExecutionException e) {
                throw new RuntimeException(
                        String.format("arrow flight schema future get execution exception, queryId: %s，backend: %s",
                                DebugUtil.printId(tid), address), e);
            } catch (TimeoutException e) {
                throw new RuntimeException(String.format("arrow flight schema fetch timeout, queryId: %s，backend: %s",
                        DebugUtil.printId(tid), address), e);
            }
        }
    }

    @Override
    public void close() throws Exception {
        ctx.setCommand(MysqlCommand.COM_SLEEP);
        // An external-table scan in batch mode keeps its coordinator alive past GetFlightInfo
        // (registered as a deferred executor on the ConnectContext) so the BE can still fetch its
        // splits during DoGet. Do NOT finalize those here; they are finalized when the next query
        // starts, when the connection is torn down, or by the idle reaper in
        // ConnectContext.checkTimeout. Every other executor (local results, results the BE buffers
        // on its own, or a query that already failed) is finalized now. See #62259 and #67503.
        for (StmtExecutor asynExecutor : returnResultFromRemoteExecutor) {
            if (!asynExecutor.isDeferredForArrowFlight()) {
                asynExecutor.finalizeQuery();
            }
        }
        returnResultFromRemoteExecutor.clear();
        if (executor != null && !executor.isDeferredForArrowFlight()) {
            executor.finalizeQuery();
        }
        ctx.clear();
        ConnectContext.remove();
    }
}
