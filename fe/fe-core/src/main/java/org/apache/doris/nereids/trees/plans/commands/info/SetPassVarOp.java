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

import org.apache.doris.analysis.PassVar;
import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.UserException;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

/**
 * SetPassVarOp
 */
public class SetPassVarOp extends SetVarOp {
    private UserIdentity userIdent;
    private PassVar passVar;
    // MySQL-compatible "RETAIN CURRENT PASSWORD": keep the previous password
    // valid as the secondary password (dual password). Unlike a plain
    // self-service password change, the clause is privileged even on one's
    // OWN account (see validate) — otherwise anyone who briefly holds a
    // password could park their own in the secondary slot as a persistent,
    // invisible credential. MySQL gates the same clause behind
    // APPLICATION_PASSWORD_ADMIN for exactly this reason.
    private final boolean retainCurrentPassword;

    // The password in parameter is a hashed password.
    public SetPassVarOp(UserIdentity userIdent, PassVar passVar) {
        this(userIdent, passVar, false);
    }

    public SetPassVarOp(UserIdentity userIdent, PassVar passVar, boolean retainCurrentPassword) {
        super(SetType.DEFAULT);
        this.userIdent = userIdent;
        this.passVar = passVar;
        this.retainCurrentPassword = retainCurrentPassword;
    }

    @Override
    public void validate(ConnectContext ctx) throws UserException {
        boolean isSelf = false;
        if (userIdent == null) {
            // set userIdent as what current_user() returns
            userIdent = ctx.getCurrentUserIdentity();
            isSelf = true;
        } else {
            userIdent.analyze();
            if (userIdent.equals(ctx.getCurrentUserIdentity())) {
                isSelf = true;
            }
        }

        // Check password
        if (passVar != null) {
            passVar.analyze();
        }

        // check privs.
        // 1. this is user itself. A plain password change on one's own
        // account requires no privilege, but RETAIN CURRENT PASSWORD does
        // (falls through to check 3): MySQL requires
        // APPLICATION_PASSWORD_ADMIN for the clause even on one's own
        // account, because otherwise anyone who briefly holds a password
        // could park their own in the secondary slot as a persistent,
        // invisible credential.
        if (isSelf && !retainCurrentPassword) {
            return;
        }

        // 2. No user can set password for root expect for root user itself
        if (!isSelf && userIdent.isRootUser()) {
            throw new AnalysisException("Can not set password for root user, except root itself");
        }

        // 3. RETAIN CURRENT PASSWORD on one's own account stays under grant_priv (see check 1).
        if (isSelf) {
            if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ctx, PrivPredicate.GRANT)) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR, "GRANT");
            }
            return;
        }

        // 4. Setting another account's password is taking that account over, so it needs admin_priv:
        //    grant_priv alone lets an account manage privileges, not become other accounts.
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ctx, PrivPredicate.ADMIN)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR, "ADMIN");
        }
    }

    @Override
    public void run(ConnectContext ctx) throws Exception {
        ctx.getEnv().getAuth().setPassword(userIdent, passVar.getScrambled(), retainCurrentPassword);
        ctx.getEnv().getAuth().afterPasswordChange(ctx, userIdent, passVar.getScrambled());
    }

    @Override
    public void afterForwardToMaster(ConnectContext ctx) {
        if (ctx.getExecutor().getProxyStatusCode() != 0) {
            return;
        }
        if (userIdent.equals(ctx.getCurrentUserIdentity()) && passVar.getScrambled().length != 0) {
            ctx.setPasswordResetRequired(false);
        }
    }

    public byte[] getPassword() {
        return passVar.getScrambled();
    }

    @Override
    public String toSql() {
        StringBuilder sb = new StringBuilder("SET PASSWORD");
        if (userIdent != null) {
            sb.append(" FOR ").append(userIdent);
        }
        sb.append(" = '*XXX'");
        if (retainCurrentPassword) {
            sb.append(" RETAIN CURRENT PASSWORD");
        }
        return sb.toString();
    }

    @Override
    public boolean needAuditEncryption() {
        return true;
    }

    public UserIdentity getUserIdent() {
        return userIdent;
    }
}
