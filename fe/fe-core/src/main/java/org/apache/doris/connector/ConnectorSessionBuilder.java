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

package org.apache.doris.connector;

import org.apache.doris.common.Config;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.connector.spi.ConnectorDelegatedCredential;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.datasource.DelegatedCredential;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;

import java.util.Collections;
import java.util.Map;

/**
 * Builder for {@link ConnectorSession} instances.
 *
 * <p>Use {@link #from(ConnectContext)} to bridge from Doris' internal session context,
 * or {@link #create()} for test scenarios without a live {@link ConnectContext}.
 */
public final class ConnectorSessionBuilder {

    private String queryId;
    private String user;
    private String timeZone;
    private String locale;
    private long catalogId;
    private String catalogName;
    private Map<String, String> catalogProperties = Collections.emptyMap();
    private Map<String, String> sessionProperties = Collections.emptyMap();
    // The originating ConnectContext (from #from), read at build() time to pull the retained per-connection
    // delegated credential + session id off SessionContext — but ONLY when the target connector declares
    // SUPPORTS_USER_SESSION (userSessionCapable). Kept as a reference (not eagerly extracted) so a non-opt-in
    // connector never even touches the credential (least-privilege).
    private ConnectContext connectContext;
    private boolean userSessionCapable;
    // Explicit overrides for tests / callers without a live ConnectContext; when set (and capable) they win
    // over the ConnectContext extraction.
    private String sessionId;
    private ConnectorDelegatedCredential delegatedCredential;
    // Explicit per-statement scope override for tests without a live ConnectContext; when set it wins over
    // the ConnectContext capture in build().
    private ConnectorStatementScope statementScope;

    private ConnectorSessionBuilder() {}

    /**
     * Creates a builder pre-populated from the given {@link ConnectContext}.
     *
     * @param ctx the active connection context
     * @return a builder with queryId, user, timeZone, and session properties set
     */
    public static ConnectorSessionBuilder from(ConnectContext ctx) {
        ConnectorSessionBuilder b = new ConnectorSessionBuilder();
        b.queryId = ctx.queryId() != null ? DebugUtil.printId(ctx.queryId()) : "";
        b.user = ctx.getQualifiedUser();
        b.timeZone = TimeUtils.getCanonicalTimeZone(ctx.getSessionVariable().getTimeZone());
        b.locale = "en_US";  // Doris doesn't have per-session locale yet
        b.sessionProperties = extractSessionProperties(ctx);
        b.connectContext = ctx;  // read for the delegated credential at build() time, gated by capability
        return b;
    }

    /** Creates a builder without ConnectContext (for testing). */
    public static ConnectorSessionBuilder create() {
        return new ConnectorSessionBuilder();
    }

    public ConnectorSessionBuilder withCatalogId(long catalogId) {
        this.catalogId = catalogId;
        return this;
    }

    public ConnectorSessionBuilder withCatalogName(String catalogName) {
        this.catalogName = catalogName;
        return this;
    }

    public ConnectorSessionBuilder withCatalogProperties(Map<String, String> props) {
        this.catalogProperties = props != null ? props : Collections.emptyMap();
        return this;
    }

    public ConnectorSessionBuilder withSessionProperties(Map<String, String> props) {
        this.sessionProperties = props != null ? props : Collections.emptyMap();
        return this;
    }

    public ConnectorSessionBuilder withQueryId(String queryId) {
        this.queryId = queryId;
        return this;
    }

    public ConnectorSessionBuilder withUser(String user) {
        this.user = user;
        return this;
    }

    public ConnectorSessionBuilder withTimeZone(String timeZone) {
        this.timeZone = timeZone;
        return this;
    }

    /**
     * Declares whether the target connector consumes the user's delegated credential
     * ({@link org.apache.doris.connector.spi.ConnectorCapability#SUPPORTS_USER_SESSION}). When {@code false}
     * (the default), {@link #build()} carries neither the session id nor the credential onto the session, so a
     * connector that would never use the OIDC token never receives it (least-privilege).
     */
    public ConnectorSessionBuilder withUserSessionCapability(boolean capable) {
        this.userSessionCapable = capable;
        return this;
    }

    /** Sets the session id explicitly (for callers without a live {@link ConnectContext}, e.g. tests). */
    public ConnectorSessionBuilder withSessionId(String sessionId) {
        this.sessionId = sessionId;
        return this;
    }

    /** Sets the delegated credential explicitly (for callers without a live {@link ConnectContext}, e.g. tests). */
    public ConnectorSessionBuilder withDelegatedCredential(ConnectorDelegatedCredential credential) {
        this.delegatedCredential = credential;
        return this;
    }

    /**
     * Sets the per-statement scope explicitly (for callers without a live {@link ConnectContext}, e.g. tests
     * that want to inject a memoizing scope). When unset, {@link #build()} captures it from the originating
     * {@link ConnectContext}'s statement context, or falls back to {@link ConnectorStatementScope#NONE}.
     */
    public ConnectorSessionBuilder withStatementScope(ConnectorStatementScope statementScope) {
        this.statementScope = statementScope;
        return this;
    }

    /** Builds an immutable {@link ConnectorSession} instance. */
    public ConnectorSession build() {
        String sid = null;
        ConnectorDelegatedCredential cred = null;
        // Only a SUPPORTS_USER_SESSION connector receives the credential. An explicit override (tests) wins;
        // otherwise pull the retained per-connection SessionContext off the originating ConnectContext (the
        // #63068 generic base re-materializes it on the executing FE, incl. after observer->master forwarding).
        if (userSessionCapable) {
            if (delegatedCredential != null) {
                sid = sessionId;
                cred = delegatedCredential;
            } else if (connectContext != null) {
                SessionContext sc = connectContext.getSessionContext();
                if (sc != null && sc.hasDelegatedCredential()) {
                    sid = sc.getSessionId();
                    cred = toConnectorCredential(sc.getDelegatedCredential().get());
                }
            }
        }
        ConnectorStatementScope scope = captureStatementScope();
        if (scope != ConnectorStatementScope.NONE && connectContext != null) {
            StmtExecutor owner = connectContext.getExecutor();
            if (owner != null) {
                scope.computeIfAbsent(QueryTaskGroups.SCOPE_KEY, () -> {
                    QueryTaskGroups groups = new QueryTaskGroups();
                    owner.registerQueryCancellationCallback(groups::close);
                    return groups;
                });
            }
        }
        ConnectorSessionImpl session = new ConnectorSessionImpl(queryId, user, timeZone, locale,
                catalogId, catalogName, catalogProperties, sessionProperties, sid, cred,
                scope, captureBeExecVersion());
        ConnectContext ctx = connectContext != null ? connectContext : ConnectContext.get();
        if (ctx != null && ctx.getStatementContext() != null
                && ctx.getStatementContext().getRewriteSharedTransaction() != null) {
            session.setCurrentTransaction(ctx.getStatementContext().getRewriteSharedTransaction());
            String groupId = ctx.getStatementContext().getRewriteGroupId();
            if (groupId != null && scope != ConnectorStatementScope.NONE) {
                scope.computeIfAbsent(ConnectorRewriteGroup.REWRITE_GROUP_ID_SCOPE_KEY, () -> groupId);
            }
        }
        return session;
    }

    /**
     * Captures the backend execution version that NereidsPlanner pinned for the current statement, which the
     * query options sent to the backends and the write handle carry too. It is read off the same statement
     * context as {@link #captureStatementScope()}. Without a statement context, or before the planner pins the
     * version (offline planning, commands that plan no query, tests), it is {@code Config.be_exec_version}.
     */
    private int captureBeExecVersion() {
        ConnectContext ctx = connectContext != null ? connectContext : ConnectContext.get();
        if (ctx == null) {
            return Config.be_exec_version;
        }
        StatementContext sc = ctx.getStatementContext();
        if (sc == null || !sc.hasBeExecVersion()) {
            return Config.be_exec_version;
        }
        return sc.getBeExecVersion();
    }

    /**
     * Captures the per-statement scope at build time (the request thread). An explicit test override wins;
     * otherwise read it off the originating {@link ConnectContext}'s statement context (preferring the
     * retained context from {@link #from} over the thread-local, so a session built off the request thread
     * still captures correctly). Two-level null (no context / no statement context) yields
     * {@link ConnectorStatementScope#NONE} -- mirrors {@code MvccUtil.getSnapshotFromContext}, and so does a
     * statement whose scope is already closed (see {@link StatementContext#getConnectorStatementScopeForNewSession}).
     * Capturing the reference here (not reading it live) lets off-thread scan pumps that reuse this one session
     * reach the same scope even though they have no ConnectContext thread-local.
     */
    private ConnectorStatementScope captureStatementScope() {
        if (statementScope != null) {
            return statementScope;
        }
        ConnectContext ctx = connectContext != null ? connectContext : ConnectContext.get();
        if (ctx == null) {
            return ConnectorStatementScope.NONE;
        }
        StatementContext sc = ctx.getStatementContext();
        if (sc == null) {
            return ConnectorStatementScope.NONE;
        }
        return sc.getConnectorStatementScopeForNewSession();
    }

    /**
     * Maps the fe-core {@link DelegatedCredential} to the neutral SPI {@link ConnectorDelegatedCredential} so
     * the connector never imports a fe-core type. The {@code Type} is bridged by enum name — the two enums are
     * kept constant-for-constant identical ({@code ACCESS_TOKEN/ID_TOKEN/JWT/SAML}), so an added-but-unmapped
     * type fails loud here rather than being silently dropped.
     */
    private static ConnectorDelegatedCredential toConnectorCredential(DelegatedCredential credential) {
        return new ConnectorDelegatedCredential(
                ConnectorDelegatedCredential.Type.valueOf(credential.getType().name()),
                credential.getToken(), credential.getExpiresAtMillis());
    }

    /**
     * Extracts all visible session variables from the connect context.
     * Uses {@link VariableMgr#toMap} to avoid maintaining a hard-coded whitelist.
     * Server-level globals (e.g., lower_case_table_names) are also included.
     */
    private static Map<String, String> extractSessionProperties(ConnectContext ctx) {
        // Reuse immutable exports between variable invalidations: external-view hints can be parsed
        // after a metadata lookup has already built the first connector session.
        StatementContext statementContext = ctx.getStatementContext();
        SessionVariable sessionVariable = ctx.getSessionVariable();
        if (statementContext == null) {
            return readSessionProperties(sessionVariable);
        }
        return statementContext.getOrComputeConnectorSessionProperties(sessionVariable,
                () -> readSessionProperties(sessionVariable));
    }

    private static Map<String, String> readSessionProperties(SessionVariable sessionVariable) {
        Map<String, String> props = VariableMgr.toMap(sessionVariable);
        // Server-level lower_case_table_names for identifier mapping
        props.put("lower_case_table_names",
                String.valueOf(GlobalVariable.lowerCaseTableNames));
        // MaxCompute write block-id cap: the connector cannot import fe-core Config, so the tunable
        // Config.max_compute_write_max_block_count is surfaced through this channel (same as
        // lower_case_table_names above) and read back via ConnectorSession.getSessionProperties().
        // Key must stay byte-identical to MaxComputeConnectorMetadata.MAX_COMPUTE_WRITE_MAX_BLOCK_COUNT.
        props.put("max_compute_write_max_block_count",
                String.valueOf(Config.max_compute_write_max_block_count));
        return props;
    }
}
