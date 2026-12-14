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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;

import java.util.Objects;

/**
 * cancel mtmv task info
 */
public class CancelMTMVTaskInfo {
    private final TableNameInfo mvName;
    private final long taskId;

    public CancelMTMVTaskInfo(TableNameInfo mvName, long taskId) {
        this.mvName = Objects.requireNonNull(mvName, "require mvName object");
        this.taskId = taskId;
    }

    /**
     * analyze pause info
     *
     * @param ctx ConnectContext
     */
    public void analyze(ConnectContext ctx) {
        mvName.analyze(ctx.getNameSpaceContext());
        if (!InternalCatalog.INTERNAL_CATALOG_NAME.equals(mvName.getCtl())) {
            throw new AnalysisException("CANCEL MATERIALIZED VIEW TASK only supports MV in internal catalog, got: "
                    + mvName.getCtl());
        }
        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ConnectContext.get(),
                InternalCatalog.INTERNAL_CATALOG_NAME, mvName.getDb(),
                mvName.getTbl(), PrivPredicate.ALTER_CREATE)) {
            String message = ErrorCode.ERR_TABLEACCESS_DENIED_ERROR.formatErrorMsg("ALTER",
                    ConnectContext.get().getQualifiedUser(), ConnectContext.get().getRemoteIP(),
                    mvName.getDb() + ": " + mvName.getTbl());
            throw new AnalysisException(message);
        }
        try {
            Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(mvName.getDb());
            db.getTableOrMetaException(mvName.getTbl(), TableType.MATERIALIZED_VIEW);
        } catch (MetaNotFoundException | DdlException e) {
            throw new AnalysisException(e.getMessage());
        }
    }

    /**
     * getMvName
     *
     * @return TableNameInfo
     */
    public TableNameInfo getMvName() {
        return mvName;
    }

    /**
     * get taskId
     *
     * @return taskId
     */
    public long getTaskId() {
        return taskId;
    }

    @Override
    public String toString() {
        return "CancelMTMVTaskInfo{"
                + "mvName=" + mvName
                + ", taskId=" + taskId
                + '}';
    }
}
