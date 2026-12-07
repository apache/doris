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
import org.apache.doris.arrowflight.results.FlightSqlEndpointsLocation;
import org.apache.doris.common.ConnectionException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.Types;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectProcessor;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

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
    private Schema arrowSchema;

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

    // TODO
    // private void handleInitDb() {
    //     handleInitDb(fullDbName);
    // }

    // TODO
    // private void handleFieldList() {
    //     handleFieldList(tableName);
    // }

    private static class FetchedSchemas {
        private Schema first;
        private Schema mismatch;
        private FlightSqlEndpointsLocation mismatchEndpoint;
        private boolean marked;
        private boolean unmarked;
        private boolean unknown;

        private void add(Schema schema, FlightSqlEndpointsLocation endpoint) {
            String encoding = schema.getCustomMetadata().get(FlightSqlSchemaHelper.DORIS_DATE_ENCODING_KEY);
            marked |= FlightSqlSchemaHelper.DORIS_DATE_ENCODING.equals(encoding);
            unmarked |= encoding == null;
            unknown |= encoding != null && !FlightSqlSchemaHelper.DORIS_DATE_ENCODING.equals(encoding);
            // Keep at most two schemas even for wide queries with many parallel result endpoints.
            if (first == null) {
                first = schema;
            } else if (mismatch == null && !first.equals(schema)) {
                mismatch = schema;
                mismatchEndpoint = endpoint;
            }
        }
    }

    public void fetchArrowFlightSchema(int timeoutMs) {
        if (ctx.getFlightSqlEndpointsLocations().isEmpty()) {
            throw new RuntimeException("fetch arrow flight schema failed, no FlightSqlEndpointsLocations.");
        }
        FetchedSchemas schemas = fetchArrowFlightSchemas(timeoutMs, true);
        if (schemas.marked && schemas.unmarked && !schemas.unknown) {
            // Old BEs ignore the capability field. Select a real common stream schema on every
            // endpoint before tickets escape; ignoring metadata only here would misdescribe DoGet.
            schemas = fetchArrowFlightSchemas(timeoutMs, false);
        }
        if (schemas.mismatch != null) {
            throw new RuntimeException("Read Arrow Flight Schema failed.", new RuntimeException(String.format(
                    "The schema returned by results BE is different, first schema: %s, "
                            + "new schema: %s, queryId: %s, backend: %s", schemas.first, schemas.mismatch,
                    DebugUtil.printId(schemas.mismatchEndpoint.getFinstId()),
                    schemas.mismatchEndpoint.getResultInternalServiceAddr())));
        }
        arrowSchema = schemas.first;
    }

    private FetchedSchemas fetchArrowFlightSchemas(int timeoutMs, boolean includeDateEncoding) {
        FetchedSchemas schemas = new FetchedSchemas();
        for (FlightSqlEndpointsLocation endpointLoc : ctx.getFlightSqlEndpointsLocations()) {
            TNetworkAddress address = endpointLoc.getResultInternalServiceAddr();
            TUniqueId tid = endpointLoc.getFinstId();
            ArrayList<Expr> resultOutputExprs = endpointLoc.getResultOutputExprs();
            Types.PUniqueId queryId = Types.PUniqueId.newBuilder().setHi(tid.hi).setLo(tid.lo).build();
            try {
                InternalService.PFetchArrowFlightSchemaRequest request
                        = InternalService.PFetchArrowFlightSchemaRequest.newBuilder().setFinstId(queryId)
                                .setIncludeDorisDateEncoding(includeDateEncoding).build();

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
                        schemas.add(new Schema(fields, root.getSchema().getCustomMetadata()), endpointLoc);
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
        return schemas;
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
