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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.Util;
import org.apache.doris.info.TableRefInfo;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import java.util.List;
import java.util.Map;

/**
 * AdminCompactTableCommand
 */
public class AdminCompactTableCommand extends Command implements ForwardWithSync {
    private final TableRefInfo tableRefInfo;
    private final Map<String, String> properties;

    public AdminCompactTableCommand(TableRefInfo tableRefInfo, Map<String, String> properties) {
        super(PlanType.ADD_CONSTRAINT_COMMAND);
        this.tableRefInfo = tableRefInfo;
        this.properties = properties;
    }

    @Override
    public void run(ConnectContext ctx, StmtExecutor executor) throws Exception {
        validate(ctx);
        String dbName = tableRefInfo.getTableNameInfo().getDb();
        String tableName = tableRefInfo.getTableNameInfo().getTbl();
        String type = CompactionType.normalize(properties.get("type"));
        List<String> partitionNames = tableRefInfo.getPartitionNamesInfo().getPartitionNames();
        ctx.getEnv().compactTable(dbName, tableName, type, partitionNames,
                CompactionType.maxSegmentsPerRowset(type, properties));
    }

    private void validate(ConnectContext ctx) throws UserException {
        // check auth
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ConnectContext.get(), PrivPredicate.ADMIN)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR, "ADMIN");
        }
        tableRefInfo.analyze(ctx.getNameSpaceContext());
        Util.prohibitExternalCatalog(tableRefInfo.getTableNameInfo().getCtl(), this.getClass().getSimpleName());

        PartitionNamesInfo partitionNamesInfo = tableRefInfo.getPartitionNamesInfo();
        if (partitionNamesInfo != null) {
            if (partitionNamesInfo.getPartitionNames().size() != 1) {
                throw new AnalysisException("Only support single partition for compaction");
            }
        } else {
            throw new AnalysisException("No partition selected for compaction");
        }
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitAdminCompactTableCommand(this, context);
    }
}
