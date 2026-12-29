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
import org.apache.doris.connector.spi.ConnectorDelegatedCredential;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.qe.AutoCloseSessionVariable;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Tests for {@link ConnectorSessionImpl} and {@link ConnectorSessionBuilder}.
 */
public class ConnectorSessionImplTest {

    @Test
    public void testGetPropertyFromCatalogProperties() {
        Map<String, String> catalogProps = new HashMap<>();
        catalogProps.put("jdbc_url", "jdbc:mysql://host:3306/db");

        ConnectorSession session = ConnectorSessionBuilder.create()
                .withCatalogProperties(catalogProps)
                .build();

        Assertions.assertEquals("jdbc:mysql://host:3306/db",
                session.getProperty("jdbc_url", String.class));
    }

    @Test
    public void testGetPropertyFromSessionProperties() {
        Map<String, String> sessionProps = new HashMap<>();
        sessionProps.put("file_split_size", "134217728");

        ConnectorSession session = ConnectorSessionBuilder.create()
                .withSessionProperties(sessionProps)
                .build();

        Assertions.assertEquals("134217728",
                session.getProperty("file_split_size", String.class));
    }

    @Test
    public void testExternalScanTaskReuseRequiresExplicitSessionProperty() {
        ConnectorSession missing = ConnectorSessionBuilder.create().build();
        ConnectorSession disabled = ConnectorSessionBuilder.create()
                .withSessionProperties(Map.of("enable_external_scan_task_reuse", "false"))
                .build();
        ConnectorSession enabled = ConnectorSessionBuilder.create()
                .withSessionProperties(Map.of("enable_external_scan_task_reuse", "TRUE"))
                .build();
        ConnectorSession catalogOnly = ConnectorSessionBuilder.create()
                .withCatalogProperties(Map.of("enable_external_scan_task_reuse", "true"))
                .build();

        Assertions.assertFalse(missing.isExternalScanTaskReuseEnabled());
        Assertions.assertFalse(disabled.isExternalScanTaskReuseEnabled());
        Assertions.assertTrue(enabled.isExternalScanTaskReuseEnabled());
        Assertions.assertFalse(catalogOnly.isExternalScanTaskReuseEnabled());
    }

    @Test
    public void testExternalScanTaskReuseFollowsTheSessionVariable() {
        // Connectors see the switch only through the session properties copied out of the SessionVariable, and a
        // missing property means off. Renaming enable_external_scan_task_reuse or making it invisible would turn
        // reuse off for every connector, which the connector tests (they set the property by hand) cannot notice.
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        try {
            Assertions.assertTrue(ConnectorSessionBuilder.from(ctx).build().isExternalScanTaskReuseEnabled(),
                    "scan reuse is on by default");
            ctx.getSessionVariable().enableExternalScanTaskReuse = false;
            Assertions.assertFalse(ConnectorSessionBuilder.from(ctx).build().isExternalScanTaskReuseEnabled(),
                    "turning the session variable off must reach the connector");
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testBeExecVersionIsTheVersionPinnedForTheStatement() {
        // Connectors gate optimizer-time choices on it (an Iceberg partition-hash write needs exec version 18). The
        // planner pins one version per statement, and the query options the backends receive and the write handle
        // carry it, so the session must report it too: an ADMIN change of be_exec_version while the statement is
        // planned must not put a version-18 partition function into a plan sent at version 17. MUTATION: reading
        // Config.be_exec_version in getBeExecVersion() -> red.
        int original = Config.be_exec_version;
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        try {
            StatementContext stmtCtx = new StatementContext();
            ctx.setStatementContext(stmtCtx);
            stmtCtx.initializeBeExecVersion(17);
            Config.be_exec_version = 18;
            Assertions.assertEquals(17, ConnectorSessionBuilder.from(ctx).build().getBeExecVersion());
            Assertions.assertEquals(17, ConnectorSessionBuilder.create().build().getBeExecVersion(),
                    "a session built on the statement's thread reads the thread-local statement context");
        } finally {
            Config.be_exec_version = original;
            ConnectContext.remove();
        }
    }

    @Test
    public void testBeExecVersionFallsBackToTheEngineConfigOutsideAPlannedStatement() {
        // Sessions built where no statement version is pinned (background loaders, commands that plan no query,
        // tests) report the configured version.
        int original = Config.be_exec_version;
        try {
            Config.be_exec_version = 16;
            Assertions.assertEquals(16, ConnectorSessionBuilder.create().build().getBeExecVersion());
            ConnectContext ctx = new ConnectContext();
            ctx.setStatementContext(new StatementContext());
            Assertions.assertEquals(16, ConnectorSessionBuilder.from(ctx).build().getBeExecVersion(),
                    "a statement whose version is not pinned yet");
        } finally {
            Config.be_exec_version = original;
        }
    }

    @Test
    public void testIcebergInternalPartitionPruningFollowsTheSessionVariable() {
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        try {
            ConnectorSession original = ConnectorSessionBuilder.from(ctx).build();
            String key = SessionVariable.ENABLE_ICEBERG_INTERNAL_PARTITION_PRUNING;
            Assertions.assertEquals("false", original.getSessionProperties().get(key));
            ctx.getSessionVariable().enableIcebergInternalPartitionPruning = true;
            Assertions.assertEquals("true", ConnectorSessionBuilder.from(ctx).build()
                    .getSessionProperties().get(key));
            Assertions.assertEquals("false", original.getSessionProperties().get(key),
                    "changing the session must not change a captured connector session");
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testSessionPropertyOverridesCatalogProperty() {
        Map<String, String> catalogProps = new HashMap<>();
        catalogProps.put("timeout", "3000");

        Map<String, String> sessionProps = new HashMap<>();
        sessionProps.put("timeout", "5000");

        ConnectorSession session = ConnectorSessionBuilder.create()
                .withCatalogProperties(catalogProps)
                .withSessionProperties(sessionProps)
                .build();

        // Session properties should take precedence
        Assertions.assertEquals("5000",
                session.getProperty("timeout", String.class));
        Assertions.assertEquals(5000,
                session.getProperty("timeout", Integer.class));
    }

    @Test
    public void testGetPropertyReturnsNullForMissingKey() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();

        Assertions.assertNull(session.getProperty("nonexistent", String.class));
    }

    @Test
    public void testGetPropertyTypeConversions() {
        Map<String, String> props = new HashMap<>();
        props.put("int_val", "42");
        props.put("long_val", "9999999999");
        props.put("bool_val", "true");
        props.put("str_val", "hello");

        ConnectorSession session = ConnectorSessionBuilder.create()
                .withCatalogProperties(props)
                .build();

        Assertions.assertEquals(42, session.getProperty("int_val", Integer.class));
        Assertions.assertEquals(42, session.getProperty("int_val", int.class));
        Assertions.assertEquals(9999999999L, session.getProperty("long_val", Long.class));
        Assertions.assertEquals(9999999999L, session.getProperty("long_val", long.class));
        Assertions.assertEquals(true, session.getProperty("bool_val", Boolean.class));
        Assertions.assertEquals(true, session.getProperty("bool_val", boolean.class));
        Assertions.assertEquals("hello", session.getProperty("str_val", String.class));
    }

    @Test
    public void testGetPropertyRejectsUnsupportedType() {
        Map<String, String> props = new HashMap<>();
        props.put("val", "1.5");

        ConnectorSession session = ConnectorSessionBuilder.create()
                .withCatalogProperties(props)
                .build();

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> session.getProperty("val", Double.class));
    }

    @Test
    public void testGetPropertyNullNameThrows() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();

        Assertions.assertThrows(NullPointerException.class,
                () -> session.getProperty(null, String.class));
    }

    @Test
    public void testGetPropertyNullTypeThrows() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();

        Assertions.assertThrows(NullPointerException.class,
                () -> session.getProperty("key", null));
    }

    @Test
    public void testCatalogAndSessionPropertiesAreImmutable() {
        Map<String, String> catalogProps = new HashMap<>();
        catalogProps.put("k1", "v1");
        Map<String, String> sessionProps = new HashMap<>();
        sessionProps.put("k2", "v2");

        ConnectorSession session = ConnectorSessionBuilder.create()
                .withCatalogProperties(catalogProps)
                .withSessionProperties(sessionProps)
                .build();

        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> session.getCatalogProperties().put("k3", "v3"));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> session.getSessionProperties().put("k4", "v4"));
    }

    @Test
    public void testSessionMetadata() {
        ConnectorSession session = ConnectorSessionBuilder.create()
                .withQueryId("query-123")
                .withUser("admin")
                .withTimeZone("Asia/Shanghai")
                .withCatalogId(42)
                .withCatalogName("my_catalog")
                .build();

        Assertions.assertEquals("query-123", session.getQueryId());
        Assertions.assertEquals("admin", session.getUser());
        Assertions.assertEquals("Asia/Shanghai", session.getTimeZone());
        Assertions.assertEquals(42, session.getCatalogId());
        Assertions.assertEquals("my_catalog", session.getCatalogName());
    }

    @Test
    public void testDefaultValues() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();

        Assertions.assertEquals("", session.getQueryId());
        Assertions.assertEquals("", session.getUser());
        Assertions.assertEquals("UTC", session.getTimeZone());
        Assertions.assertEquals("en_US", session.getLocale());
        Assertions.assertEquals("", session.getCatalogName());
    }

    // ──────────────── transaction binding (P4-T06a W-a / gap G1) ────────────────

    // The session is otherwise immutable, but the insert executor binds a connector
    // transaction onto it at write time (setCurrentTransaction) so the connector's
    // planWrite can read it back (getCurrentTransaction). If this round-trip regresses,
    // the maxcompute write plan fails loud ("no transaction on session") at bind time.

    @Test
    public void testCurrentTransactionIsEmptyBeforeBinding() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();
        Assertions.assertEquals(Optional.empty(), session.getCurrentTransaction(),
                "a freshly built session must carry no transaction");
    }

    @Test
    public void testSetCurrentTransactionBindsThenReadsBackSameInstance() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();
        ConnectorTransaction txn = new StubConnectorTransaction(1234L);

        session.setCurrentTransaction(txn);

        Optional<ConnectorTransaction> bound = session.getCurrentTransaction();
        Assertions.assertTrue(bound.isPresent(), "transaction must be present after binding");
        Assertions.assertSame(txn, bound.get(),
                "getCurrentTransaction must return the exact instance the executor bound, "
                        + "because planWrite stamps that transaction's id into the sink");
    }

    @Test
    public void testSetCurrentTransactionNullUnbindsToEmpty() {
        ConnectorSession session = ConnectorSessionBuilder.create().build();
        session.setCurrentTransaction(new StubConnectorTransaction(1L));

        session.setCurrentTransaction(null);

        Assertions.assertEquals(Optional.empty(), session.getCurrentTransaction(),
                "binding null must clear the transaction back to empty (Optional.ofNullable semantics)");
    }

    // ──────────── delegated-credential injection (SUPPORTS_USER_SESSION gate, #63068) ────────────

    @Test
    public void capableConnectorReceivesDelegatedCredentialAndSessionId() {
        // A SUPPORTS_USER_SESSION connector: the offered credential + stable session id are carried onto the
        // session so the connector can project the user's identity onto the remote metadata source.
        ConnectorDelegatedCredential cred =
                new ConnectorDelegatedCredential(ConnectorDelegatedCredential.Type.ACCESS_TOKEN, "user-token");
        ConnectorSession session = ConnectorSessionBuilder.create()
                .withQueryId("q1")
                .withUserSessionCapability(true)
                .withSessionId("stable-session-1")
                .withDelegatedCredential(cred)
                .build();

        Assertions.assertTrue(session.getDelegatedCredential().isPresent(),
                "a capable connector receives the delegated credential");
        Assertions.assertSame(cred, session.getDelegatedCredential().get());
        Assertions.assertEquals("stable-session-1", session.getSessionId(),
                "the stable session id (AuthSession key) is carried, not the queryId");
    }

    @Test
    public void nonCapableConnectorSkipsDelegatedCredential() {
        // Least-privilege: without withUserSessionCapability(true) (the default), the offered credential is NOT
        // carried — a connector that would never consume the OIDC token never receives it. The session id then
        // falls back to the queryId.
        ConnectorSession session = ConnectorSessionBuilder.create()
                .withQueryId("q1")
                .withSessionId("stable-session-1")
                .withDelegatedCredential(
                        new ConnectorDelegatedCredential(ConnectorDelegatedCredential.Type.ACCESS_TOKEN, "tok"))
                .build();

        Assertions.assertFalse(session.getDelegatedCredential().isPresent(),
                "a non-capable connector must never receive the delegated credential (least-privilege)");
        Assertions.assertEquals("q1", session.getSessionId(),
                "with no credential carried, the session id falls back to the queryId");
    }

    @Test
    public void capableConnectorWithNoOfferedCredentialCarriesNone() {
        // The capability gate alone does not manufacture a credential: a capable session with none offered still
        // exposes an empty credential (the connector then fails closed on the actual metadata read).
        ConnectorSession session = ConnectorSessionBuilder.create()
                .withQueryId("q1")
                .withUserSessionCapability(true)
                .build();

        Assertions.assertFalse(session.getDelegatedCredential().isPresent());
    }

    @Test
    public void sessionTimeZoneReachesConnectorsAsCanonicalId() {
        // Connectors resolve the session time zone with ZoneId.of, which rejects Doris aliases such as CST or JST
        // (MaxCompute then stops pushing down datetime predicates). MUTATION: copying the session value as is ->
        // red.
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setTimeZone("JST");
        Assertions.assertEquals("Asia/Tokyo", ConnectorSessionBuilder.from(ctx).build().getTimeZone());
        ctx.getSessionVariable().setTimeZone("CST");
        Assertions.assertEquals("Asia/Shanghai", ConnectorSessionBuilder.from(ctx).build().getTimeZone());
    }

    @Test
    public void crossStatementScopeDoesNotInheritRewriteTransaction() {
        ConnectContext ctx = new ConnectContext();
        StatementContext statement = new StatementContext();
        ctx.setStatementContext(statement);
        ConnectorTransaction rewrite = new StubConnectorTransaction(1L);
        statement.setRewriteSharedTransaction(rewrite);

        ConnectorSession worker = ConnectorSessionBuilder.from(ctx).build();
        ConnectorSession loader = ConnectorSessionBuilder.from(ctx)
                .withStatementScope(new ConnectorStatementScopeImpl()).build();
        Assertions.assertSame(rewrite, worker.getCurrentTransaction().orElseThrow());
        Assertions.assertTrue(loader.getCurrentTransaction().isEmpty());
    }

    @Test
    public void explicitNoneStatementScopeWinsOverLiveContext() {
        // Callers that deliberately request NONE must not accidentally inherit a live statement scope. Current
        // cross-statement metadata loaders use their own operation-local scope, but NONE remains part of the SPI
        // contract for paths that explicitly need no memoization or lifecycle ownership.
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        try {
            StatementContext stmtCtx = new StatementContext();
            ctx.setStatementContext(stmtCtx);
            ConnectorStatementScope live = stmtCtx.getOrCreateConnectorStatementScope();

            // A default session capture binds to the live statement scope (the path a loader must avoid).
            ConnectorSession bound = ConnectorSessionBuilder.from(ctx).withCatalogId(1L).build();
            Assertions.assertSame(live, bound.getStatementScope(),
                    "a default session capture binds to the live statement scope");

            // An explicitly forced NONE scope wins over the live scope.
            ConnectorSession crossStatement = ConnectorSessionBuilder.from(ctx).withCatalogId(1L)
                    .withStatementScope(ConnectorStatementScope.NONE).build();
            Assertions.assertSame(ConnectorStatementScope.NONE, crossStatement.getStatementScope(),
                    "an explicit NONE scope wins over the live statement context (forced read-through)");
        } finally {
            ConnectContext.remove();
        }
    }

    /** Minimal hand-written {@link ConnectorTransaction}; only identity matters for this test. */
    private static final class StubConnectorTransaction implements ConnectorTransaction {
        private final long txnId;

        private StubConnectorTransaction(long txnId) {
            this.txnId = txnId;
        }

        @Override
        public long getTransactionId() {
            return txnId;
        }

        @Override
        public void commit() {
        }

        @Override
        public void rollback() {
        }

        @Override
        public void close() {
        }
    }

    @Test
    public void testMongoDBPushdownSwitchesReachConnectorsAndForwardedStatements() {
        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();
        try {
            var initial = ConnectorSessionBuilder.from(ctx).build().getSessionProperties();
            for (String key : java.util.List.of("enable_mongodb_predicate_pushdown",
                    "enable_mongodb_like_pushdown", "enable_mongodb_projection_pushdown")) {
                Assertions.assertEquals("true", initial.get(key));
            }
            ctx.getSessionVariable().enableMongoDBPredicatePushdown = false;
            ctx.getSessionVariable().enableMongoDBLikePushdown = false;
            ctx.getSessionVariable().enableMongoDBProjectionPushdown = false;
            SessionVariable forwarded = new SessionVariable();
            forwarded.setForwardedSessionVariables(ctx.getSessionVariable().getForwardVariables());
            ctx.setSessionVariable(forwarded);
            var actual = ConnectorSessionBuilder.from(ctx).build().getSessionProperties();
            for (String key : java.util.List.of("enable_mongodb_predicate_pushdown",
                    "enable_mongodb_like_pushdown", "enable_mongodb_projection_pushdown")) {
                Assertions.assertEquals("false", actual.get(key));
            }
            Assertions.assertEquals("true", initial.get("enable_mongodb_predicate_pushdown"));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void connectorPropertiesAreFrozenForOneExecutionAndResetForTheNext() {
        ConnectContext ctx = new ConnectContext();
        StatementContext statement = new StatementContext();
        ctx.setStatementContext(statement);
        ctx.getSessionVariable().enableExternalScanTaskReuse = false;
        ConnectorSession first = ConnectorSessionBuilder.from(ctx).build();
        ctx.getSessionVariable().enableExternalScanTaskReuse = true;
        ConnectorSession sameExecution = ConnectorSessionBuilder.from(ctx).build();
        Assertions.assertFalse(first.isExternalScanTaskReuseEnabled());
        Assertions.assertSame(first.getSessionProperties(), sameExecution.getSessionProperties());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> first.getSessionProperties().put("enable_external_scan_task_reuse", "true"));
        statement.resetConnectorStatementScope();
        ConnectorSession nextExecution = ConnectorSessionBuilder.from(ctx).build();
        Assertions.assertTrue(nextExecution.isExternalScanTaskReuseEnabled());
        Assertions.assertFalse(first.isExternalScanTaskReuseEnabled());
    }

    @Test
    public void connectorPropertiesFollowHintsParsedAfterViewMetadataSession() {
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext(ctx, null));
        ctx.getSessionVariable().setReadHiveJsonInOneColumn(false);
        ctx.setThreadLocalInfo();
        try {
            // External view SQL is parsed only after its metadata lookup has captured a session.
            ConnectorSession viewMetadata = ConnectorSessionBuilder.from(ctx).build();
            String property = SessionVariable.READ_HIVE_JSON_IN_ONE_COLUMN;
            Assertions.assertEquals("false", viewMetadata.getSessionProperties().get(property));

            NereidsParser parser = new NereidsParser();
            parser.parseSingle("SELECT /*+ SET_VAR(read_hive_json_in_one_column=true) */ payload FROM source_table");
            Assertions.assertTrue(ctx.getSessionVariable().isReadHiveJsonInOneColumn());
            ConnectorSession scan = ConnectorSessionBuilder.from(ctx).build();
            Assertions.assertEquals("true", scan.getSessionProperties().get(property));
            Assertions.assertEquals("false", viewMetadata.getSessionProperties().get(property));
            Assertions.assertSame(viewMetadata.getStatementScope(), scan.getStatementScope());
            Assertions.assertSame(scan.getSessionProperties(),
                    ConnectorSessionBuilder.from(ctx).build().getSessionProperties());
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> scan.getSessionProperties().put(property, "false"));

            parser.parseSingle("SELECT /*+ SET_VAR(read_hive_json_in_one_column=false) */ payload FROM source_table");
            ConnectorSession restored = ConnectorSessionBuilder.from(ctx).build();
            Assertions.assertEquals("false", restored.getSessionProperties().get(property));
            Assertions.assertEquals("true", scan.getSessionProperties().get(property));
            Assertions.assertSame(scan.getStatementScope(), restored.getStatementScope());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void connectorPropertiesFollowScopedVariableReplacementAndRestoration() {
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext(ctx, null));
        ctx.getSessionVariable().setSqlMode(0L);
        ctx.setThreadLocalInfo();
        try {
            ConnectorSession before = ConnectorSessionBuilder.from(ctx).build();
            ConnectorSession scoped;
            try (AutoCloseSessionVariable ignored = new AutoCloseSessionVariable(
                    ctx, Map.of(SessionVariable.SQL_MODE, "2"))) {
                Assertions.assertEquals(2L, ctx.getSessionVariable().getSqlMode());
                scoped = ConnectorSessionBuilder.from(ctx).build();
                Assertions.assertEquals("2", scoped.getSessionProperties().get(SessionVariable.SQL_MODE));
                Assertions.assertEquals("0", before.getSessionProperties().get(SessionVariable.SQL_MODE));
            }

            ConnectorSession restored = ConnectorSessionBuilder.from(ctx).build();
            Assertions.assertEquals("0", restored.getSessionProperties().get(SessionVariable.SQL_MODE));
            Assertions.assertEquals("2", scoped.getSessionProperties().get(SessionVariable.SQL_MODE));
            Assertions.assertSame(before.getStatementScope(), restored.getStatementScope());
        } finally {
            ConnectContext.remove();
        }
    }

}
