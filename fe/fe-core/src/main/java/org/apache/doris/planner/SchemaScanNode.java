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

package org.apache.doris.planner;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.SchemaTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.scan.FederationBackendPolicy;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.Frontend;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPlanNodeType;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TSchemaScanNode;
import org.apache.doris.thrift.TUserIdentity;

import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/**
 * Full scan of an SCHEMA table.
 */
public class SchemaScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(SchemaTable.class);

    private final String tableName;
    private String schemaDb;
    private String schemaTable;
    private String schemaWild;
    private String frontendIP;
    private int frontendPort;
    private String schemaCatalog;
    private List<Expr> frontendConjuncts;

    /**
     * Constructs node to scan given data files of table 'tbl'.
     */
    public SchemaScanNode(PlanNodeId id, TupleDescriptor desc,
            String schemaCatalog, String schemaDb, String schemaTable, List<Expr> frontendConjuncts,
            ScanContext scanContext) {
        super(id, desc, "SCAN SCHEMA", scanContext);
        this.tableName = desc.getTable().getName();
        this.schemaCatalog = schemaCatalog;
        this.schemaDb = schemaDb;
        this.schemaTable = schemaTable;
        this.frontendConjuncts = frontendConjuncts;
    }

    public String getTableName() {
        return tableName;
    }

    public String getSchemaDb() {
        return desc.getTable().getDatabase().getFullName();
    }

    public String getSchemaCatalog() {
        return desc.getTable().getDatabase().getCatalog().getName();
    }

    public List<Expr> getFrontendConjuncts() {
        return frontendConjuncts;
    }

    @Override
    public void finalizeForNereids() throws UserException {
        // "routine_load_jobs" carries transient in-memory state (ERROR_LOG_URLS / FIRST_ERROR_MSG
        // and other runtime fields) that is only maintained on the master FE, so a scan served by
        // a follower returns empty error info. Route it to the master FE, same as "tables", so the
        // result is consistent with SHOW ROUTINE LOAD (which forwards to the master).
        if (ConnectContext.get().getSessionVariable().enableSchemaScanFromMasterFe
                && (tableName.equalsIgnoreCase("tables")
                        || tableName.equalsIgnoreCase("routine_load_jobs"))) {
            if (ConnectContext.get().isSessionRoleNarrowed() && !Env.getCurrentEnv().masterRunsSameBuild()) {
                throw new UserException(mixedBuildMessage("the master FE"));
            }
            frontendIP = Env.getCurrentEnv().getMasterHost();
            frontendPort = Env.getCurrentEnv().getMasterRpcPort();
        } else {
            frontendIP = FrontendOptions.getLocalHostAddress();
            frontendPort = Config.rpc_port;
        }
        TableIf tableIf = desc.getTable();
        if (ConnectContext.get().isSessionRoleNarrowed() && tableIf instanceof SchemaTable
                && ((SchemaTable) tableIf).shouldFetchAllFe() && !Env.getCurrentEnv().aliveFrontendsRunSameBuild()) {
            throw new UserException(mixedBuildMessage("every alive FE"));
        }
    }

    /**
     * A session-narrowed (SU) session's role subset rides in the BE's metadata RPCs to the FE
     * (TGetTablesParams.current_roles and friends). An FE of an older build silently ignores the
     * field and authorizes against the target's FULL role union, so a scan whose RPCs leave this
     * FE (the master, or every alive FE) fails closed while the FE set runs mixed builds, exactly
     * as a forwarded statement does (Env.masterRunsSameBuild).
     */
    private static String mixedBuildMessage(String target) {
        return "This information_schema scan of a session-narrowed (SU) session is answered by " + target
                + ", which runs a different FE build than this FE and could not apply the narrowing. "
                + "Retry once the rolling upgrade completes.";
    }

    private void setFeAddrList(TPlanNode msg) {
        List<TNetworkAddress> feAddrList = new ArrayList();
        TableIf tableIf = desc.getTable();
        // may be ExternalInfoSchemaTable
        if (!(tableIf instanceof SchemaTable)) {
            feAddrList.add(new TNetworkAddress(frontendIP, frontendPort));
        } else {
            SchemaTable table = (SchemaTable) tableIf;
            if (table.shouldFetchAllFe()) {
                List<Frontend> feList = Env.getCurrentEnv().getFrontends(null);
                for (Frontend fe : feList) {
                    if (fe.isAlive()) {
                        feAddrList.add(new TNetworkAddress(fe.getHost(), fe.getRpcPort()));
                    }
                }
            } else {
                feAddrList.add(new TNetworkAddress(frontendIP, frontendPort));
            }
        }
        msg.schema_scan_node.setFeAddrList(feAddrList);
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.SCHEMA_SCAN_NODE;
        msg.schema_scan_node = new TSchemaScanNode(desc.getId().asInt(), tableName);
        if (schemaDb != null) {
            msg.schema_scan_node.setDb(schemaDb);
        } else {
            if (tableName.equalsIgnoreCase("GLOBAL_VARIABLES")) {
                msg.schema_scan_node.setDb("GLOBAL");
            } else if (tableName.equalsIgnoreCase("SESSION_VARIABLES")) {
                msg.schema_scan_node.setDb("SESSION");
            }
        }
        msg.schema_scan_node.setCatalog(desc.getTable().getDatabase().getCatalog().getName());
        msg.schema_scan_node.show_hidden_cloumns = Util.showHiddenColumns();

        if (schemaTable != null) {
            msg.schema_scan_node.setTable(schemaTable);
        }
        if (schemaWild != null) {
            msg.schema_scan_node.setWild(schemaWild);
        }

        ConnectContext ctx = ConnectContext.get();
        if (ctx != null) {
            msg.schema_scan_node.setThreadId(ConnectContext.get().getConnectionId());
            // Read the session here and carry it in the plan: the BE calls back into the FE
            // for column metadata on its own connection, where this session is not reachable.
            msg.schema_scan_node.setMysqlCompatibleIndexMetadata(
                    ctx.getSessionVariable().enableMysqlCompatibleIndexMetadata());
        }
        msg.schema_scan_node.setIp(frontendIP);
        msg.schema_scan_node.setPort(frontendPort);

        TUserIdentity tCurrentUser = ConnectContext.get().getCurrentUserIdentityForRpc();
        msg.schema_scan_node.setCurrentUserIdent(tCurrentUser);
        // SU narrowing: carry the session's active role subset (current_roles) in the plan so the
        // BE->FE metadata RPCs (getDbNames/getTableNames/listTableStatus/describeTables) narrow
        // name visibility to the same set the session sees; null = normal session (no narrowing).
        // A BE of an older build drops the field and its RPCs reach the FE without roles, where the
        // handler runs un-narrowed: BEs are upgraded before FEs, the documented rolling-upgrade order.
        if (ConnectContext.get().isSessionRoleNarrowed()) {
            msg.schema_scan_node.setCurrentRoles(new HashSet<>(ConnectContext.get().getSessionRoleOverride()));
        }
        msg.schema_scan_node.setFrontendConjuncts(GsonUtils.GSON.toJson(frontendConjuncts));
        setFeAddrList(msg);
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        return scanRangeLocations;
    }

    @Override
    protected void createScanRangeLocations() throws UserException {
        FederationBackendPolicy backendPolicy = new FederationBackendPolicy();
        backendPolicy.init();
        scanRangeLocations = Lists.newArrayList(createSingleScanRangeLocations(backendPolicy));
    }

    @Override
    public int getNumInstances() {
        return 1;
    }

    @Override
    public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        output.append(prefix).append("TABLE: ").append(getSchemaDb()).append(".").append(getTableName());
        output.append("\n");
        if (!conjuncts.isEmpty()) {
            Expr expr = convertConjunctsToAndCompoundPredicate(conjuncts);
            output.append(prefix).append("PREDICATES: ")
                    .append(expr.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE)).append("\n");
        }
        if (!frontendConjuncts.isEmpty()) {
            Expr expr = convertConjunctsToAndCompoundPredicate(frontendConjuncts);
            output.append(prefix).append("FRONTEND PREDICATES: ")
                    .append(expr.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE)).append("\n");
        }
        if (!runtimeFilters.isEmpty()) {
            output.append(prefix).append("runtime filters: ");
            output.append(getRuntimeFilterExplainString());
        }
        output.append(prefix).append(String.format("cardinality=%s", cardinality))
                .append(String.format(", avgRowSize=%s", avgRowSize)).append(String.format(", numNodes=%s", numNodes));
        output.append("\n");
        return output.toString();
    }
}
