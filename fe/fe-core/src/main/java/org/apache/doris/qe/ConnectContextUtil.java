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

package org.apache.doris.qe;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.ExceptionDiagnosticUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.StatementContext;

import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

public class ConnectContextUtil {

    /** Bind a private session for replaying one statement. Closing the scope restores the caller's session. */
    public static AutoCloseConnectContext openReplayContext(String dbName) {
        AutoCloseConnectContext scope = new AutoCloseConnectContext();
        try {
            ConnectContext ctx = scope.connectContext;
            ctx.setEnv(Env.getCurrentEnv());
            ctx.setCurrentUserIdentity(UserIdentity.ADMIN);
            ctx.setDatabase(dbName);
            ctx.setStatementContext(new StatementContext(ctx, null));
            ctx.getState().reset();
            return scope;
        } catch (Throwable failure) {
            scope.close();
            throw failure;
        }
    }

    public static Optional<Pair<ErrorCode, String>> initDefaultCatalog(ConnectContext ctx) {
        // Match login semantics: a missing configured catalog leaves the initial internal catalog.
        try {
            String userInitCatalog = ctx.getEnv().getAuth().getInitCatalog(ctx.getQualifiedUser());
            if (userInitCatalog != null && !userInitCatalog.equals(InternalCatalog.INTERNAL_CATALOG_NAME)) {
                CatalogIf catalog = ctx.getEnv().getCatalogMgr().getCatalog(userInitCatalog);
                if (catalog != null) {
                    ctx.getEnv().changeCatalog(ctx, userInitCatalog);
                }
            }
        } catch (DdlException e) {
            return Optional.of(Pair.of(e.getMysqlErrorCode(), e.getMessage()));
        }
        return Optional.empty();
    }

    public static Optional<Pair<ErrorCode, String>> initCatalogAndDb(ConnectContext ctx, String fullDbName) {
        String catalogName = null;
        String dbName = null;
        String[] dbNames = fullDbName.split("\\.");
        if (dbNames.length == 1) {
            dbName = fullDbName;
        } else if (dbNames.length == 2) {
            catalogName = dbNames[0];
            dbName = dbNames[1];
        } else if (dbNames.length > 2) {
            if (GlobalVariable.enableNestedNamespace) {
                // use the first part as catalog name, the rest part as db name
                catalogName = dbNames[0];
                dbName = Stream.of(dbNames).skip(1).reduce((a, b) -> a + "." + b).get();
            } else {
                return Optional.of(
                        Pair.of(ErrorCode.ERR_BAD_DB_ERROR, "Only one dot can be in the name: " + fullDbName));
            }
        }

        //  mysql client
        if (Config.isCloudMode()) {
            try {
                dbName = ((CloudEnv) ctx.getEnv()).analyzeCloudCluster(dbName, ctx);
            } catch (DdlException e) {
                return Optional.of(Pair.of(e.getMysqlErrorCode(), e.getMessage()));
            }
            if (dbName == null || dbName.isEmpty()) {
                return Optional.empty();
            }
        }

        try {
            if (catalogName != null) {
                ctx.getEnv().changeCatalog(ctx, catalogName);
            }
            ctx.getEnv().changeDb(ctx, dbName);
        } catch (DdlException e) {
            return Optional.of(Pair.of(e.getMysqlErrorCode(), e.getMessage()));
        } catch (Throwable t) {
            return Optional.of(Pair.of(ErrorCode.ERR_INTERNAL_ERROR, ExceptionDiagnosticUtils.message(t)));
        }
        ctx.getState().setOk();
        return Optional.empty();
    }

    public static Map<String, String> getAffectQueryResultInPlanVariables(ConnectContext ctx) {
        if (ctx == null || ctx.getSessionVariable() == null) {
            return null;
        }
        return ctx.getSessionVariable().getAffectQueryResultInPlanVariables();
    }
}
