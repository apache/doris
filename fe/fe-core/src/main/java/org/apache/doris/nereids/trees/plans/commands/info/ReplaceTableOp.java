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

import org.apache.doris.alter.AlterOpType;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Strings;

import java.util.Map;

/**
 * ReplaceTableOp
 */
public class ReplaceTableOp extends AlterTableOp {
    private final String tblName;
    private Map<String, String> properties;

    private final boolean isForce;

    // parsed from properties.
    // if false, after replace, there will be only one table exist with.
    // if true, the new table and the old table will be exchanged.
    // default is true.
    private boolean swapTable;

    public ReplaceTableOp(String tblName, Map<String, String> properties, boolean isForce) {
        super(AlterOpType.REPLACE_TABLE);
        this.tblName = tblName;
        this.properties = properties;
        this.isForce = isForce;
    }

    public String getTblName() {
        return tblName;
    }

    public boolean isSwapTable() {
        return swapTable;
    }

    @Override
    public void validate(ConnectContext ctx) throws UserException {
        if (Strings.isNullOrEmpty(tblName)) {
            throw new AnalysisException("No table specified");
        }

        String swap = "true";
        if (properties != null) {
            if (properties.containsKey(PropertyAnalyzer.PROPERTIES_SWAP_TABLE)) {
                swap = properties.remove(PropertyAnalyzer.PROPERTIES_SWAP_TABLE);
            }
            if (!properties.isEmpty()) {
                throw new AnalysisException("Unknown properties: " + properties.keySet());
            }
        }
        if (!"true".equalsIgnoreCase(swap) && !"false".equalsIgnoreCase(swap)) {
            throw new AnalysisException("Invalid value for 'swap': " + swap + ". Expected 'true' or 'false'");
        }
        this.swapTable = Boolean.parseBoolean(swap);
    }

    /** Requires ALTER privilege on the replacement in the original table's database. */
    public void checkReplacementTablePrivilege(ConnectContext ctx) throws AnalysisException {
        TableNameInfo replacementTable = new TableNameInfo(tableName.getCtl(), tableName.getDb(), tblName);
        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ctx, replacementTable, PrivPredicate.ALTER)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "ALTER TABLE",
                    ctx.getQualifiedUser(), ctx.getRemoteIP(),
                    replacementTable.getDb() + ": " + replacementTable.getTbl());
        }
    }

    @Override
    public Map<String, String> getProperties() {
        return this.properties;
    }

    @Override
    public boolean allowOpMTMV() {
        return false;
    }

    @Override
    public boolean needChangeMTMVState() {
        return true;
    }

    @Override
    public boolean allowOnChangelogTable() {
        return true;
    }

    public boolean isForce() {
        return isForce;
    }

    @Override
    public String toSql() {
        StringBuilder sb = new StringBuilder();
        sb.append("REPLACE WITH TABLE ").append(tblName);
        return sb.toString();
    }

    @Override
    public String toString() {
        return toSql();
    }
}
