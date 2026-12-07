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

package org.apache.doris.httpv2.rest;

import org.apache.doris.analysis.DescriptorToThriftConverter;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DorisHttpException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.httpv2.entity.ResponseEntityBuilder;
import org.apache.doris.httpv2.rest.manager.HttpUtils;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.ExternalScanPlanCodec;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TMemoryScratchSink;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPlanFragment;
import org.apache.doris.thrift.TQueryPlanInfo;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTabletVersionInfo;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.base.Strings;
import io.netty.handler.codec.http.HttpResponseStatus;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * This class responsible for parse the sql and generate the query plan fragment for a (only one) table{@see OlapTable}
 * the related tablet maybe pruned by query planer according the `where` predicate.
 */
@RestController
public class TableQueryPlanAction extends RestBaseController {
    public static final Logger LOG = LogManager.getLogger(TableQueryPlanAction.class);

    @RequestMapping(path = "/api/{" + DB_KEY + "}/{" + TABLE_KEY + "}/_query_plan",
            method = {RequestMethod.GET, RequestMethod.POST})
    public Object query_plan(
            @PathVariable(value = DB_KEY) final String dbName,
            @PathVariable(value = TABLE_KEY) final String tblName,
            HttpServletRequest request, HttpServletResponse response) {
        if (needRedirect(request.getScheme())) {
            return redirectToHttps(request);
        }

        executeCheckPassword(request, response);
        // just allocate 2 slot for top holder map
        Map<String, Object> resultMap = new HashMap<>(4);

        try {
            String postContent = HttpUtils.getBody(request);
            if ("true".equals(request.getParameter("forward")) && checkForwardToMaster(request)) {
                // Use POST internally so forwarding a GET request preserves the SQL body.
                return forwardToMaster(request, postContent, "POST");
            }
            // may be these common validate logic should be moved to one base class
            if (Strings.isNullOrEmpty(postContent)) {
                return ResponseEntityBuilder.badRequest("POST body must contains [sql] root object");
            }
            JSONObject jsonObject = (JSONObject) JSONValue.parse(postContent);
            if (jsonObject == null) {
                return ResponseEntityBuilder.badRequest("malformed json: " + postContent);
            }

            String sql = (String) jsonObject.get("sql");
            if (Strings.isNullOrEmpty(sql)) {
                return ResponseEntityBuilder.badRequest("POST body must contains [sql] root object");
            }
            LOG.info("receive SQL statement [{}] from external service [ user [{}]] for database [{}] table [{}]",
                    sql, ConnectContext.get().getCurrentUserIdentity(), dbName, tblName);

            // check privilege for select, otherwise return HTTP 401
            checkTblAuth(ConnectContext.get().getCurrentUserIdentity(), dbName, tblName, PrivPredicate.SELECT);
            Table table;
            try {
                Database db = Env.getCurrentInternalCatalog().getDbOrMetaException(dbName);
                table = db.getTableOrMetaException(tblName, TableIf.TableType.OLAP);
            } catch (MetaNotFoundException e) {
                return ResponseEntityBuilder.okWithCommonError(e.getMessage());
            }
            List<TScanRangeLocations> executionTargets = new ArrayList<>();
            Map<String, Node> tabletRoutings = new HashMap<>();
            table.readLock();
            try {
                if (ConnectContext.get() != null
                        && ConnectContext.get().getSessionVariable() != null) {
                    // Disable some optimizations, since it's not fully supported
                    // TODO support it
                    ConnectContext.get().getSessionVariable().setEnableTwoPhaseReadOpt(false);
                }
                if (Config.isCloudMode()) { // Choose a cluster to for this query
                    ConnectContext.get().getCloudCluster();
                }
                // parse/analysis/plan the sql and acquire tablet distributions
                handleQuery(ConnectContext.get(), dbName, tblName, sql, resultMap, executionTargets, tabletRoutings);
            } finally {
                table.readUnlock();
            }
            // Registration performs network I/O after releasing metadata locks. A healthy
            // heartbeat alone does not make a BRPC endpoint usable; keep each tablet's alternatives.
            admitScannerReplicas(executionTargets, tabletRoutings);
            resultMap.put("partitions", tabletRoutings);
        } catch (DorisHttpException e) {
            resultMap.remove("opaqued_query_plan");
            resultMap.remove("partitions");
            // status code  should conforms to HTTP semantic
            resultMap.put("status", e.getCode().code());
            resultMap.put("exception", e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            resultMap.remove("opaqued_query_plan");
            resultMap.remove("partitions");
            resultMap.put("status", "1");
            resultMap.put("exception", "External scan admission interrupted");
        } catch (Exception e) {
            resultMap.remove("opaqued_query_plan");
            resultMap.remove("partitions");
            resultMap.put("status", "1");
            resultMap.put("exception", e.getMessage());
        }
        return ResponseEntityBuilder.ok(resultMap);
    }


    /**
     * process the sql syntax and return the resolved pruned tablet
     *
     * @param context context for analyzer
     * @param sql the single table select statement
     * @param result the acquired results
     * @return
     * @throws DorisHttpException
     */
    private void handleQuery(ConnectContext context, String requestDb, String requestTable, String sql,
            Map<String, Object> result, List<TScanRangeLocations> executionTargets, Map<String, Node> tabletRoutings)
            throws DorisHttpException {
        List<StatementBase> stmts = null;
        SessionVariable sessionVariable = context.getSessionVariable();
        boolean needSetParallelResultSinkToFalse = false;
        try {
            try {
                if (!sessionVariable.enableParallelResultSink()) {
                    sessionVariable.setParallelResultSink(true);
                    needSetParallelResultSinkToFalse = true;
                }
                stmts = new NereidsParser().parseSQL(sql, context.getSessionVariable());
            } catch (Exception e) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST, e.getMessage());
            }
            // the parsed logical statement
            StatementBase query = stmts.get(0);
            if (!(query instanceof LogicalPlanAdapter)) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "Select statement needed, but found [" + sql + " ]");
            }
            LogicalPlan parsedPlan = ((LogicalPlanAdapter) query).getLogicalPlan();
            // only process select semantic
            if (parsedPlan instanceof Command) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "Select statement needed, but found [" + sql + " ]");
            }

            if (!parsedPlan.collectToList(LogicalSubQueryAlias.class::isInstance).isEmpty()) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "Select statement must not embed another statement");
            }

            List<UnboundRelation> unboundRelations = parsedPlan.collectToList(UnboundRelation.class::isInstance);
            if (unboundRelations.size() != 1) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "Select statement must have only one table");
            }

            // check consistent http requested resource with sql referenced
            // if consistent in this way, can avoid check privilege
            List<String> tableQualifier = RelationUtil.getQualifierName(context,
                    unboundRelations.get(0).getNameParts());
            if (tableQualifier.size() != 3) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "can't find table " + String.join(",", tableQualifier));
            }
            String dbName = tableQualifier.get(1);
            String tableName = tableQualifier.get(2);

            if (Env.getLowerCaseTableNames(InternalCatalog.INTERNAL_CATALOG_NAME) == 0) {
                if (!(dbName.equals(requestDb) && tableName.equals(requestTable))) {
                    throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                            "requested database and table must consistent with sql: request [ "
                                    + requestDb + "." + requestTable + "]" + "and sql [" + dbName
                                    + "." + tableName + "]");
                }
            } else {
                if (!(dbName.equalsIgnoreCase(requestDb)
                        && tableName.equalsIgnoreCase(requestTable))) {
                    throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                            "requested database and table must consistent with sql: request [ "
                                    + requestDb + "." + requestTable + "]" + "and sql [" + dbName
                                    + "." + tableName + "]");
                }
            }
            UUID uuid = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits());
            context.setQueryId(queryId);
            context.setStartTime();
            context.setSqlHash(DigestUtils.md5Hex(sql));

            NereidsPlanner nereidsPlanner = new NereidsPlanner(context.getStatementContext());
            LogicalPlan rewrittenPlan = (LogicalPlan) nereidsPlanner.planWithLock(parsedPlan,
                    PhysicalProperties.GATHER, ExplainCommand.ExplainLevel.REWRITTEN_PLAN);
            if (!rewrittenPlan.allMatch(planTreeNode -> planTreeNode instanceof LogicalOlapScan
                    || planTreeNode instanceof LogicalFilter || planTreeNode instanceof LogicalProject
                    || planTreeNode instanceof LogicalResultSink || planTreeNode instanceof LogicalEmptyRelation)) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "only support single table filter-prune-scan, but found [ " + sql + "]");
            }
            NereidsPlanner planner = new NereidsPlanner(context.getStatementContext());
            try {
                planner.plan(query, context.getSessionVariable().toThrift());
            } catch (Exception ex) {
                throw new DorisHttpException(HttpResponseStatus.BAD_REQUEST,
                        "only support single table filter-prune-scan, but found [ " + sql + "]");
            }

            // acquire ScanNode to obtain pruned tablet
            // in this way, just retrieve only one scannode
            List<ScanNode> scanNodes = planner.getScanNodes();
            if (scanNodes.size() > 1) {
                throw new DorisHttpException(HttpResponseStatus.INTERNAL_SERVER_ERROR,
                        "Planner should plan just only one ScanNode but found [ " + scanNodes.size() + "]");
            }
            List<TScanRangeLocations> scanRangeLocations = scanNodes.size() == 1
                    ? scanNodes.get(0).getScanRangeLocations(0) : new ArrayList<>();
            // acquire the PlanFragment which the executable template
            List<PlanFragment> fragments = planner.getFragments();
            if (fragments.size() != 1) {
                throw new DorisHttpException(HttpResponseStatus.INTERNAL_SERVER_ERROR,
                        "Planner should plan just only one PlanFragment but found [ " + fragments.size() + "]");
            }

            TQueryPlanInfo tQueryPlanInfo = new TQueryPlanInfo();


            // acquire TPlanFragment
            TPlanFragment tPlanFragment = fragments.get(0).toThrift();
            // set up TMemoryScratchSink
            TDataSink tDataSink = new TDataSink();
            tDataSink.type = TDataSinkType.MEMORY_SCRATCH_SINK;
            tDataSink.memory_scratch_sink = new TMemoryScratchSink();
            tPlanFragment.output_sink = tDataSink;

            tQueryPlanInfo.plan_fragment = tPlanFragment;
            tQueryPlanInfo.desc_tbl = DescriptorToThriftConverter.toThrift(planner.getDescTable());
            // set query_id
            tQueryPlanInfo.query_id = queryId;


            Map<Long, TTabletVersionInfo> tabletInfo = new HashMap<>();
            // acquire resolved tablet distribution
            tabletRoutings.putAll(assemblePrunedPartitions(scanRangeLocations));
            tabletRoutings.forEach((tabletId, node) -> {
                long tablet = Long.parseLong(tabletId);
                tabletInfo.put(tablet, new TTabletVersionInfo(tablet, node.version,
                        0L /*version hash*/, node.schemaHash));
            });
            tQueryPlanInfo.tablet_info = tabletInfo;
            executionTargets.addAll(scanRangeLocations);

            // serialize TQueryPlanInfo and encode plan with Base64 to string in order to translate by json format
            String opaquedQueryPlan;
            try {
                opaquedQueryPlan = ExternalScanPlanCodec.encode(tQueryPlanInfo, Env.getCurrentEnv().getClusterId());
            } catch (TException e) {
                throw new DorisHttpException(HttpResponseStatus.INTERNAL_SERVER_ERROR,
                        "Cannot serialize external scan plan");
            }
            result.put("opaqued_query_plan", opaquedQueryPlan);
            result.put("status", 200);
            addToAuditLog(context, sql, query);
        } finally {
            if (needSetParallelResultSinkToFalse) {
                sessionVariable.setParallelResultSink(false);
            }
        }

    }

    private void admitScannerReplicas(List<TScanRangeLocations> ranges, Map<String, Node> routings)
            throws InterruptedException {
        Map<Long, Backend> backends = Env.getCurrentSystemInfo().getAllClusterBackendsNoException();
        Map<TNetworkAddress, Future<Void>> admissions = new HashMap<>();
        Set<TNetworkAddress> attempted = new HashSet<>();
        Set<String> admitted = new HashSet<>();
        try {
            for (TScanRangeLocations range : ranges) {
                for (TScanRangeLocation location : range.locations) {
                    // Synchronous failures must also be remembered across repeated tablet ranges.
                    if (!attempted.add(location.server)) {
                        continue;
                    }
                    Backend backend = backends.get(location.backend_id);
                    if (backend == null) {
                        // A concurrently dropped replica must not discard another tablet route.
                        continue;
                    }
                    try {
                        admissions.put(location.server, BackendServiceProxy.getInstance().awaitExecutionAuthority(
                                new TNetworkAddress(backend.getHost(), backend.getBrpcPort()), backend.getId()));
                    } catch (UnknownHostException | IllegalStateException | IllegalArgumentException e) {
                        // The backend may be dropped or replaced after the planning snapshot.
                        LOG.debug("Cannot admit external scan replica {}", location.backend_id, e);
                    }
                }
            }
            for (Map.Entry<TNetworkAddress, Future<Void>> entry : admissions.entrySet()) {
                try {
                    entry.getValue().get();
                    admitted.add(NetUtils.getHostPortInAccessibleFormat(entry.getKey().hostname, entry.getKey().port));
                } catch (ExecutionException | CancellationException e) {
                    LOG.debug("External scan replica admission failed: {}", entry.getKey(), e);
                }
            }
            for (Node routing : routings.values()) {
                routing.routings.removeIf(address -> !admitted.contains(address));
                if (routing.routings.isEmpty()) {
                    throw new IllegalStateException("External scan tablet has no admitted replica");
                }
            }
        } finally {
            admissions.values().forEach(admission -> admission.cancel(true));
        }
    }

    private static void addToAuditLog(ConnectContext ctx, String origStmt, StatementBase parsedStmt) {
        // slow query
        long elapseMs = System.currentTimeMillis() - ctx.getStartTime();
        CatalogIf catalog = ctx.getCurrentCatalog();
        String cluster = "";
        try {
            if (Config.isCloudMode()) {
                cluster = ctx.getCloudCluster(false);
            }
        } catch (ComputeGroupException e) {
            LOG.warn("Failed to get cloud cluster", e);
        }

        AuditEvent.AuditEventBuilder auditEventBuilder = ctx.getAuditEventBuilder();
        // ATTN: MUST reset, otherwise, the same AuditEventBuilder instance will be used in the next query.
        auditEventBuilder.reset();
        auditEventBuilder
                .setEventType(AuditEvent.EventType.AFTER_QUERY)
                .setQueryId(DebugUtil.printId(ctx.queryId()))
                .setTimestamp(ctx.getStartTime())
                .setClientIp(ctx.getClientIP())
                .setUser(ctx.getQualifiedUser())
                .setFeIp(FrontendOptions.getLocalHostAddress())
                .setCtl(catalog == null ? InternalCatalog.INTERNAL_CATALOG_NAME : catalog.getName())
                .setDb(ctx.getDatabase())
                .setState(ctx.getState().toString())
                .setErrorCode(ctx.getState().getErrorCode() == null ? 0 : ctx.getState().getErrorCode().getCode())
                .setErrorMessage((ctx.getState().getErrorMessage() == null ? "" :
                        ctx.getState().getErrorMessage().replace("\n", " ").replace("\t", " ")))
                .setQueryTime(elapseMs)
                .setCpuTimeMs(0)
                .setPeakMemoryBytes(0)
                .setScanBytes(0)
                .setScanRows(0)
                .setReturnRows(ctx.getReturnRows())
                .setSpillWriteBytesToLocalStorage(0)
                .setSpillReadBytesFromLocalStorage(0)
                .setSpillWriteBytesToRemoteStorage(0)
                .setSpillReadBytesFromRemoteStorage(0)
                .setScanBytesFromLocalStorage(0)
                .setScanBytesFromRemoteStorage(0)
                .setFuzzyVariables("")
                .setCommandType("HttpPlan")
                .setStmtType("SELECT")
                .setStmtId(ctx.getStmtId())
                .setSqlHash(ctx.getSqlHash())
                .setIsQuery(true)
                .setIsNereids(true)
                .setisInternal(false)
                .setCloudCluster(Strings.isNullOrEmpty(cluster) ? "UNKNOWN" : cluster)
                .setWorkloadGroup(ctx.getWorkloadGroupName());

        // sql mode
        SessionVariable sessionVariable = ctx.getSessionVariable();
        if (sessionVariable != null) {
            try {
                auditEventBuilder.setSqlMode(SqlModeHelper.decode(sessionVariable.getSqlMode()));
            } catch (Exception e) {
                LOG.warn("decode sql mode {} failed.", sessionVariable.getSqlMode(), e);
            }
        }

        boolean isSyntaxErr = ctx.getState().getStateType() == QueryState.MysqlStateType.ERR
                && ctx.getState().getErrType() == QueryState.ErrType.SYNTAX_PARSE_ERR;
        String encryptSql = isSyntaxErr ? "Syntax Error" : origStmt;
        if (isSyntaxErr) {
            auditEventBuilder.setErrorMessage("Syntax Error");
        }
        // We put origin query stmt at the end of audit log, for parsing the log more convenient.
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        if ((logicalPlan instanceof NeedAuditEncryption)) {
            encryptSql = ((NeedAuditEncryption) logicalPlan).geneEncryptionSQL(origStmt);
        }

        int maxLen = GlobalVariable.auditPluginMaxSqlLength;
        encryptSql = AuditLogHelper.truncateByBytes(encryptSql, maxLen,
                " ... /* truncated. audit_plugin_max_sql_length=" + maxLen + " */");
        auditEventBuilder.setStmt(encryptSql);

        if (!Env.getCurrentEnv().isMaster()) {
            StmtExecutor executor = ctx.getExecutor();
            if (executor != null && executor.isForwardToMaster()) {
                auditEventBuilder.setState(executor.getProxyStatus());
                int proxyStatusCode = executor.getProxyStatusCode();
                if (proxyStatusCode != 0) {
                    auditEventBuilder.setErrorCode(proxyStatusCode);
                    auditEventBuilder.setErrorMessage(executor.getProxyErrMsg());
                }
            }
        }
        AuditEvent event = auditEventBuilder.build();
        Env.getCurrentEnv().getWorkloadRuntimeStatusMgr().submitFinishQueryToAudit(event);
        if (LOG.isDebugEnabled()) {
            LOG.debug("submit audit event: {}", event.queryId);
        }
    }

    /**
     * acquire all involved (already pruned) tablet routing
     *
     * @param scanRangeLocationsList
     * @return
     */
    private Map<String, Node> assemblePrunedPartitions(List<TScanRangeLocations> scanRangeLocationsList) {
        Map<String, Node> result = new HashMap<>();
        for (TScanRangeLocations scanRangeLocations : scanRangeLocationsList) {
            // only process palo(doris) scan range
            TPaloScanRange scanRange = scanRangeLocations.scan_range.palo_scan_range;
            Node tabletRouting = new Node(Long.parseLong(scanRange.version), 0 /* schema hash is not used */);
            for (TNetworkAddress address : scanRange.hosts) {
                tabletRouting.addRouting(NetUtils
                        .getHostPortInAccessibleFormat(address.hostname, address.port));
            }
            result.put(String.valueOf(scanRange.tablet_id), tabletRouting);
        }
        return result;
    }

    // helper class for json transformation
    final class Node {
        // ["host1:port1", "host2:port2", "host3:port3"]
        public List<String> routings = new ArrayList<>();
        public long version;
        public int schemaHash;

        public Node(long version, int schemaHash) {
            this.version = version;
            this.schemaHash = schemaHash;
        }

        private void addRouting(String routing) {
            routings.add(routing);
        }
    }
}
