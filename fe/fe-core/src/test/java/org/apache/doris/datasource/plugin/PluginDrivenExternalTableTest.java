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

package org.apache.doris.datasource.plugin;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.write.ConnectorChangelogMode;
import org.apache.doris.connector.spi.write.ConnectorRowChangeStyle;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Pins {@link PluginDrivenExternalTable#getFullSchema()} request-scoped synthetic-write-column injection
 * (③ C3b-core). Post-flip, the iceberg DML row-id hidden column that legacy
 * {@code IcebergExternalTable.getFullSchema} appended is gone (a {@link PluginDrivenExternalTable} carries
 * no iceberg knowledge); the generic table must instead append whatever the connector declares through
 * {@link ConnectorWritePlanProvider#getSyntheticWriteColumns}, gated request-side by show-hidden / the
 * synthetic-write-column ctx flag. The injection is connector-agnostic (iron-law: no iceberg branch here),
 * so these tests use a generic invisible synthetic column.
 *
 * <p>Mockito {@code CALLS_REAL_METHODS} runs the real getFullSchema/needInternalHiddenColumns/fetch+append
 * over stubbed seams (schema cache, the connector chain), mirroring {@code PhysicalExternalRowLevelMergeSinkTest}.</p>
 */
public class PluginDrivenExternalTableTest {

    private static final List<Column> BASE_SCHEMA = ImmutableList.of(
            new Column("id", ScalarType.INT, true, null, true, null, ""),
            new Column("name", ScalarType.createStringType(), false, null, true, null, ""));

    /** A generic, connector-declared invisible synthetic write column (stands in for iceberg's row-id STRUCT). */
    private static final ConnectorColumn SYNTHETIC =
            new ConnectorColumn("__syn_write_col__", ConnectorType.of("BIGINT"), "", false, null, false).invisible();

    @AfterEach
    public void clearCtx() {
        ConnectContext.remove();
    }

    /**
     * A ConnectorSession mock that reports the off-context {@link ConnectorStatementScope#NONE} scope, so the
     * {@code PluginDrivenMetadata.get(session, connector)} funnel runs {@code connector.getMetadata(session)} on
     * every call instead of NPE-ing on a null scope (a plain mock's getStatementScope() would return null).
     */
    private static ConnectorSession noneScopedSession() {
        ConnectorSession s = Mockito.mock(ConnectorSession.class);
        Mockito.when(s.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        return s;
    }

    private static PluginDrivenExternalTable tableWithCachelessDatabase() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        ExternalDatabase database = Mockito.mock(ExternalDatabase.class);
        Mockito.when(database.getRemoteName()).thenReturn("");
        Mockito.when(database.observeTableLookup(Mockito.eq(table), Mockito.any()))
                .thenReturn(Optional.empty());
        Deencapsulation.setField(table, "db", database);
        return table;
    }

    // ==================== §4.4 W3: per-handle write-admission capability probes ====================

    /**
     * A CALLS_REAL_METHODS table whose connector answers the write capabilities PER-HANDLE (the overloads a
     * heterogeneous gateway diverts). {@code handlePresent=false} models an unresolvable handle.
     */
    private static PluginDrivenExternalTable capabilityTable(boolean handlePresent,
            Set<WriteOperation> ops, boolean branch) {
        return capabilityTable(handlePresent, ops, branch, ConnectorRowChangeStyle.POSITION_DELETE);
    }

    private static PluginDrivenExternalTable capabilityTable(boolean handlePresent,
            Set<WriteOperation> ops, boolean branch, ConnectorRowChangeStyle style) {
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(handlePresent ? Optional.of(handle) : Optional.empty());
        // The write traits live on the provider; the table resolves its handle and asks the PER-HANDLE
        // provider, so stub them where they are actually declared.
        ConnectorWritePlanProvider provider = Mockito.mock(ConnectorWritePlanProvider.class);
        Mockito.when(provider.supportedOperations()).thenReturn(ops);
        Mockito.when(provider.getRowChangeStyle()).thenReturn(style);
        Mockito.when(provider.getRowLevelWriteConstraintExcludedColumns()).thenReturn(Set.of("_row_id"));
        if (style == ConnectorRowChangeStyle.CHANGELOG) {
            Mockito.when(provider.getChangelogMode()).thenReturn(Optional.of(
                    new ConnectorChangelogMode("_op", (byte) 1, (byte) 2, (byte) 3)));
        }
        Mockito.when(provider.supportsWriteBranch()).thenReturn(branch);
        Mockito.when(provider.requiresParallelWrite()).thenReturn(true);
        Mockito.when(provider.requiresPartitionHashWrite()).thenReturn(true);
        Mockito.when(provider.requiresFullSchemaWriteOrder()).thenReturn(true);
        Mockito.when(provider.requiresMaterializeStaticPartitionValues()).thenReturn(true);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        Mockito.when(connector.getWritePlanProvider(handle)).thenReturn(provider);
        return tableForWriteConnector(connector);
    }

    private static PluginDrivenExternalTable tableForWriteConnector(Connector connector) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        ConnectorSession session = noneScopedSession();
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table = tableWithCachelessDatabase();
        Deencapsulation.setField(table, "catalog", catalog);
        return table;
    }

    @Test
    public void connectorWriteCapabilitiesResolvePerHandle() {
        Set<WriteOperation> ops = EnumSet.of(WriteOperation.INSERT, WriteOperation.DELETE, WriteOperation.MERGE);
        PluginDrivenExternalTable table = capabilityTable(true, ops, true);
        Assertions.assertEquals(ops, table.connectorSupportedWriteOperations(),
                "the write ops must come from the connector's per-handle overload (resolved via the handle)");
        Assertions.assertEquals(ConnectorRowChangeStyle.POSITION_DELETE, table.getConnectorRowChangeStyle());
        Assertions.assertEquals(Set.of("_row_id"), table.getConnectorRowLevelWriteConstraintExcludedColumns());
        Assertions.assertFalse(table.requiresFullSchemaWriteOrder(),
                "the connector-wide probe must not use the per-handle provider");
        Assertions.assertTrue(table.connectorSupportsWriteBranch(),
                "the branch capability must come from the connector's per-handle overload");
        Assertions.assertTrue(table.materializeStaticPartitionValues(),
                "materialize-static-partition must come from the connector's per-handle overload");
    }

    @Test
    public void writePlanUsesDistributionTraitsFromTheResolvedHandle() {
        ConnectContext context = new ConnectContext();
        StatementContext statement = new StatementContext(context, null);
        statement.initializeBeExecVersion(17);
        context.setStatementContext(statement);
        context.setThreadLocalInfo();

        PluginDrivenExternalTable table = capabilityTable(true, EnumSet.of(WriteOperation.INSERT), false);
        ConnectorWritePlanContext plan = table.resolveWritePlanContext();
        Assertions.assertTrue(plan.requiresParallelWrite());
        Assertions.assertTrue(plan.requiresPartitionHashWrite());
        Assertions.assertFalse(plan.requiresPartitionLocalSort());
        Assertions.assertTrue(plan.requiresFullSchemaWriteOrder());

        PluginDrivenExternalTable missing = capabilityTable(false, EnumSet.of(WriteOperation.INSERT), false);
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                missing::resolveWritePlanContext);
        Assertions.assertTrue(error.getMessage().contains("Cannot resolve connector table handle"));
    }

    @Test
    public void connectorWriteCapabilitiesDegradeWhenHandleUnresolvable() {
        // An unresolvable handle (dropped table / catalog) must degrade to "no writes" — empty op set + false —
        // rather than misrouting or NPE-ing, even though the connector WOULD report the capabilities for a handle.
        PluginDrivenExternalTable table = capabilityTable(false, EnumSet.of(WriteOperation.DELETE), true);
        assertNoWriteCapabilities(table);
    }

    @Test
    public void connectorWriteCapabilitiesDegradeWhenConnectorNull() {
        assertNoWriteCapabilities(new PluginDrivenExternalTable());
        assertNoWriteCapabilities(tableForWriteConnector(null));
    }

    @Test
    public void missingProviderDisablesProbesButCannotSupplyDmlLabel() {
        PluginDrivenExternalTable table = writeTargetTable(Mockito.mock(ConnectorTableHandle.class));
        assertNoWriteCapabilities(table);
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> table.getConnectorRowLevelDmlLabelPrefix(WriteOperation.DELETE));
        Assertions.assertTrue(error.getMessage().contains("Cannot resolve the connector write provider"));
    }

    private static void assertNoWriteCapabilities(PluginDrivenExternalTable table) {
        Assertions.assertTrue(table.connectorSupportedWriteOperations().isEmpty());
        Assertions.assertEquals(ConnectorRowChangeStyle.NONE, table.getConnectorRowChangeStyle());
        Assertions.assertTrue(table.getConnectorChangelogMode().isEmpty());
        Assertions.assertTrue(table.getConnectorRowLevelWriteConstraintExcludedColumns().isEmpty());
        Assertions.assertFalse(table.connectorSupportsWriteBranch());
        Assertions.assertFalse(table.materializeStaticPartitionValues());
    }

    @Test
    public void capabilityProbesFollowHandleChangesAndRestoreClassLoaderOnFailure() {
        ConnectorTableHandle first = Mockito.mock(ConnectorTableHandle.class);
        ConnectorTableHandle second = Mockito.mock(ConnectorTableHandle.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(first)).thenReturn(Optional.of(second));
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ConnectorWritePlanProvider initial = Mockito.mock(ConnectorWritePlanProvider.class);
        ConnectorWritePlanProvider replacement = Mockito.mock(ConnectorWritePlanProvider.class);
        Mockito.when(connector.getWritePlanProvider(first)).thenReturn(initial);
        Mockito.when(connector.getWritePlanProvider(second)).thenAnswer(invocation -> {
            Assertions.assertSame(connector.getClass().getClassLoader(),
                    Thread.currentThread().getContextClassLoader());
            return replacement;
        });
        Mockito.when(initial.supportsWriteBranch()).thenReturn(true);
        DorisConnectorException failure = new DorisConnectorException("probe failed");
        Mockito.when(replacement.supportsWriteBranch()).thenAnswer(invocation -> {
            Assertions.assertSame(replacement.getClass().getClassLoader(),
                    Thread.currentThread().getContextClassLoader());
            throw failure;
        });
        PluginDrivenExternalTable table = tableForWriteConnector(connector);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        ClassLoader caller = new ClassLoader(null) { };
        Thread.currentThread().setContextClassLoader(caller);
        try {
            Assertions.assertTrue(table.connectorSupportsWriteBranch());
            Assertions.assertSame(caller, Thread.currentThread().getContextClassLoader());
            Assertions.assertSame(failure, Assertions.assertThrows(DorisConnectorException.class,
                    table::connectorSupportsWriteBranch));
            Assertions.assertSame(caller, Thread.currentThread().getContextClassLoader());
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Test
    public void rowChangeStyleComesFromThePerHandleWriteProvider() {
        PluginDrivenExternalTable table = capabilityTable(true,
                EnumSet.of(WriteOperation.INSERT, WriteOperation.DELETE), false,
                ConnectorRowChangeStyle.CHANGELOG);

        Assertions.assertEquals(ConnectorRowChangeStyle.CHANGELOG, table.getConnectorRowChangeStyle());
        Assertions.assertEquals("_op", table.getConnectorChangelogMode().orElseThrow().getOperationColumnName());
    }

    // ==================== §4.4 W4: per-handle transaction write-target handle resolution ====================

    // A CALLS_REAL_METHODS table whose connector resolves the write-target handle to `resolved` (null => empty).
    private static PluginDrivenExternalTable writeTargetTable(ConnectorTableHandle resolved) {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.ofNullable(resolved));
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        return tableForWriteConnector(connector);
    }

    @Test
    public void resolveWriteTargetHandleReturnsTheConnectorResolvedHandle() {
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Assertions.assertSame(handle, writeTargetTable(handle).resolveWriteTargetHandle(),
                "the insert executor threads THIS handle into beginTransaction(session, handle) so a heterogeneous "
                        + "gateway opens the sibling's transaction for a foreign table");
    }

    @Test
    public void resolveWriteTargetHandleFailsLoudWhenUnresolvable() {
        // FAILS LOUD rather than returning null: a null handle is not an instanceof the gateway's own handle type
        // and would misroute a plain write to the sibling. A downgrade to orElse(null) must break this test.
        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> writeTargetTable(null).resolveWriteTargetHandle(),
                "an unresolvable write-target handle must fail loud, not return null");
        Assertions.assertTrue(e.getMessage().startsWith("Cannot resolve the connector table handle for write target"),
                "the fail-loud message must name the unresolved write target");
    }

    // ============= HD-C3 INC-4: synthetic scan predicate (connector residual predicate) plumbing =============

    // A CALLS_REAL_METHODS table whose connector resolves the handle to `resolved` (null => empty) and returns
    // `predicates` from getSyntheticScanPredicates.
    private static PluginDrivenExternalTable syntheticPredicateTable(ConnectorTableHandle resolved,
            List<ConnectorExpression> predicates) {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.ofNullable(resolved));
        Mockito.when(metadata.getSyntheticScanPredicates(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(predicates);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        ConnectorSession session = noneScopedSession();
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table = tableWithCachelessDatabase();
        Deencapsulation.setField(table, "catalog", catalog);
        return table;
    }

    private static PluginDrivenMvccSnapshot pluginSnapshot() {
        return new PluginDrivenMvccSnapshot(ConnectorMvccSnapshot.builder().build(),
                Collections.emptyMap(), Collections.emptyMap());
    }

    @Test
    public void getSyntheticScanPredicatesDelegatesToTheConnectorForAPluginSnapshot() {
        // The analysis rule retrieves the resolved snapshot and asks the connector for its residual predicate
        // (the hudi @incr _hoodie_commit_time window); the table threads it verbatim from the SPI.
        List<ConnectorExpression> sentinel = Collections.singletonList(
                new ConnectorColumnRef("_hoodie_commit_time", ConnectorType.of("STRING")));
        PluginDrivenExternalTable table =
                syntheticPredicateTable(Mockito.mock(ConnectorTableHandle.class), sentinel);
        Assertions.assertSame(sentinel, table.getSyntheticScanPredicates(pluginSnapshot()),
                "the residual predicate must be threaded verbatim from the connector SPI");
    }

    @Test
    public void getSyntheticScanPredicatesEmptyForNonPluginSnapshot() {
        // A non-plugin MvccSnapshot carries no ConnectorMvccSnapshot to hand the SPI -> empty (and the guard
        // avoids a ClassCastException). The rule then adds no filter.
        MvccSnapshot foreign = Mockito.mock(MvccSnapshot.class);
        Assertions.assertTrue(syntheticPredicateTable(Mockito.mock(ConnectorTableHandle.class),
                        Collections.emptyList()).getSyntheticScanPredicates(foreign).isEmpty(),
                "a non-plugin snapshot must yield no synthetic predicates");
    }

    @Test
    public void getSyntheticScanPredicatesEmptyWhenHandleUnresolvable() {
        // An unresolvable handle (concurrent DROP / transient metadata error) degrades to empty rather than
        // handing the gateway a null handle -> the rule simply adds no filter.
        Assertions.assertTrue(syntheticPredicateTable(null, Collections.emptyList())
                        .getSyntheticScanPredicates(pluginSnapshot()).isEmpty(),
                "an unresolvable handle must degrade to no synthetic predicates");
    }

    /**
     * Builds a CALLS_REAL_METHODS PluginDrivenExternalTable wired to a stubbed connector chain whose
     * write-plan provider returns {@code synthetic}. {@code writeProviderPresent=false} models a read-only
     * connector; {@code handlePresent=false} models an unresolvable handle.
     */
    private static PluginDrivenExternalTable pluginTable(List<ConnectorColumn> synthetic,
            boolean writeProviderPresent, boolean handlePresent) {
        ConnectorWritePlanProvider provider = Mockito.mock(ConnectorWritePlanProvider.class);
        Mockito.when(provider.getSyntheticWriteColumns(Mockito.any(), Mockito.any())).thenReturn(synthetic);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(handlePresent ? Optional.of(handle) : Optional.empty());
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getWritePlanProvider()).thenReturn(writeProviderPresent ? provider : null);
        // Production now selects the write provider per-handle; a plain Mockito mock does not run the interface
        // default, so stub the per-handle overload to the same provider (mirrors the scan seam).
        Mockito.when(connector.getWritePlanProvider(Mockito.any()))
                .thenReturn(writeProviderPresent ? provider : null);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        PluginDrivenExternalTable table = tableForWriteConnector(connector);
        SchemaCacheValue scv = Mockito.mock(SchemaCacheValue.class);
        Mockito.when(scv.getSchema()).thenReturn(BASE_SCHEMA);
        Mockito.doReturn(Optional.of(scv)).when(table).getSchemaCacheValue();
        return table;
    }

    @Test
    public void getFullSchemaAppendsConvertedSyntheticColumnsWhenGated() {
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), true, true);
        // Gate open: a DML over this table is in flight (the ctx flag drives needInternalHiddenColumns()).
        Mockito.doReturn(true).when(table).needInternalHiddenColumns();

        List<Column> schema = table.getFullSchema();

        Assertions.assertEquals(BASE_SCHEMA.size() + 1, schema.size(),
                "the connector's synthetic write column is appended after the base schema");
        Assertions.assertEquals("id", schema.get(0).getName());
        Assertions.assertEquals("name", schema.get(1).getName());
        Column appended = schema.get(2);
        Assertions.assertEquals("__syn_write_col__", appended.getName(),
                "the appended column is the converted connector-declared synthetic write column");
        Assertions.assertFalse(appended.isVisible(),
                "the synthetic write column's invisible marker survives the SPI conversion");
    }

    @Test
    public void getFullSchemaWithSnapshotAppendsSyntheticColumnsWhenGated() {
        // The PLAN path (LogicalFileScan.computePluginDrivenOutput) calls the 1-arg overload, NOT the 0-arg
        // one. It must append the synthetic write columns exactly like the 0-arg form -- when it did not,
        // iceberg's row-id STRUCT vanished from the scan output: every row-level DML died with "Unknown
        // column '__DORIS_ICEBERG_ROWID_COL__'" and SELECT * under show-hidden came back one column short
        // (CI 997422, 9 suites).
        // MUTATION: deleting the 1-arg override in PluginDrivenExternalTable -> red (ExternalTable's
        // non-appending overload takes over and this returns BASE_SCHEMA.size()).
        // NOTE: this MUST run on a CALLS_REAL_METHODS instance. Stubbing getFullSchema(Optional) on a mock
        // intercepts before the real body, so it can never detect a missing override -- that blind spot is
        // exactly why the regression shipped green.
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), true, true);
        Mockito.doReturn(true).when(table).needInternalHiddenColumns();

        List<Column> schema = table.getFullSchema(Optional.empty());

        Assertions.assertEquals(BASE_SCHEMA.size() + 1, schema.size(),
                "the 1-arg (plan-path) form appends the connector's synthetic write column");
        Assertions.assertEquals("__syn_write_col__", schema.get(2).getName());
        Assertions.assertEquals(table.getFullSchema(), schema,
                "0-arg and 1-arg must agree: the synthetic write columns are request-scoped, not "
                        + "version-scoped, so only the BASE schema read differs between the two forms");
    }

    @Test
    public void getFullSchemaWithSnapshotReturnsBaseWhenNotGated() {
        // The 1-arg form honours the same gate: an ordinary query (no DML, no show-hidden) planned through
        // LogicalFileScan must see exactly the base schema. MUTATION: routing the 1-arg override around the
        // gate (always append) -> red.
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), true, true);
        Mockito.doReturn(false).when(table).needInternalHiddenColumns();

        List<Column> schema = table.getFullSchema(Optional.empty());

        Assertions.assertEquals(BASE_SCHEMA.size(), schema.size(),
                "ungated 1-arg getFullSchema returns the base schema with no synthetic write column");
        Assertions.assertTrue(schema.stream().noneMatch(c -> "__syn_write_col__".equals(c.getName())));
    }

    @Test
    public void getFullSchemaReturnsBaseScheamWhenNotGated() {
        // MUTATION: dropping the show-hidden/ctx gate (always append) makes this red — an ordinary query
        // (no DML, no show-hidden) must see exactly the base schema, never the synthetic write column.
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), true, true);
        Mockito.doReturn(false).when(table).needInternalHiddenColumns();

        List<Column> schema = table.getFullSchema();

        Assertions.assertEquals(BASE_SCHEMA.size(), schema.size(),
                "ungated getFullSchema returns the base schema with no synthetic write column");
        Assertions.assertTrue(schema.stream().noneMatch(c -> "__syn_write_col__".equals(c.getName())));
    }

    @Test
    public void getFullSchemaReturnsBaseWhenConnectorDeclaresNoSyntheticColumns() {
        // A connector with no synthetic write columns (jdbc/es/paimon/maxcompute) keeps its byte-identical
        // full schema even while gated.
        PluginDrivenExternalTable table = pluginTable(Collections.emptyList(), true, true);
        Mockito.doReturn(true).when(table).needInternalHiddenColumns();

        Assertions.assertEquals(BASE_SCHEMA.size(), table.getFullSchema().size());
    }

    @Test
    public void getSyntheticWriteColumnsReturnsConvertedColumnsUngated() {
        // The accessor is NOT gated on show-hidden / in-flight DML (unlike getFullSchema): it always asks the
        // connector and converts the declared ConnectorColumn to an engine Column. Row-level DML uses it to
        // source the row-id column identity from the connector when the gated getFullSchema append is off, so it
        // must resolve regardless of needInternalHiddenColumns() (deliberately left unstubbed here).
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), true, true);

        List<Column> cols = table.getSyntheticWriteColumns();

        Assertions.assertEquals(1, cols.size());
        Assertions.assertEquals("__syn_write_col__", cols.get(0).getName());
        Assertions.assertFalse(cols.get(0).isVisible(), "the invisible marker survives the SPI conversion");
    }

    @Test
    public void resolveWriteColumnsRunsAndRestoresPluginContextClassLoader() {
        ConnectorWritePlanProvider provider = Mockito.mock(ConnectorWritePlanProvider.class);
        AtomicReference<ClassLoader> observed = new AtomicReference<>();
        Mockito.when(provider.getWriteColumns(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenAnswer(invocation -> {
                    observed.set(Thread.currentThread().getContextClassLoader());
                    return Optional.of(Collections.emptyList());
                });
        Mockito.when(provider.getWriteMetadataIdentity(Mockito.any(), Mockito.any()))
                .thenReturn("pinned-generation");
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(handle));
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        AtomicReference<ClassLoader> providerResolutionLoader = new AtomicReference<>();
        Mockito.when(connector.getWritePlanProvider(handle)).thenAnswer(invocation -> {
            providerResolutionLoader.set(Thread.currentThread().getContextClassLoader());
            return provider;
        });
        PluginDrivenExternalTable table = tableForWriteConnector(connector);
        Mockito.doReturn(99L).when(table).getId();
        ConnectContext ctx = new ConnectContext();
        ctx.setStatementContext(new StatementContext());
        ctx.setThreadLocalInfo();

        ClassLoader original = Thread.currentThread().getContextClassLoader();
        ClassLoader previous = new ClassLoader(null) { };
        Thread.currentThread().setContextClassLoader(previous);
        try {
            Assertions.assertTrue(table.resolveWriteColumns(Optional.empty()).isPresent());
            Assertions.assertSame(connector.getClass().getClassLoader(), providerResolutionLoader.get());
            Assertions.assertSame(provider.getClass().getClassLoader(), observed.get());
            Assertions.assertEquals("pinned-generation", ctx.getStatementContext()
                    .getConnectorWriteMetadataIdentity(99L).orElse(null));
            Assertions.assertSame(previous, Thread.currentThread().getContextClassLoader());
        } finally {
            Thread.currentThread().setContextClassLoader(original);
            ConnectContext.remove();
        }
    }

    @Test
    public void writeSchemaSnapshotUsesStatementPinnedMetadataIdentity() {
        PluginDrivenSchemaCacheValue cached = Mockito.mock(PluginDrivenSchemaCacheValue.class);
        Mockito.when(cached.getSchema()).thenReturn(BASE_SCHEMA);
        Mockito.when(cached.getPartitionColumns()).thenReturn(Collections.emptyList());
        Mockito.when(cached.getWriteMetadataIdentity()).thenReturn("cached-generation");
        PluginDrivenExternalTable table = Mockito.mock(
                PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doNothing().when(table).makeSureInitialized();
        Mockito.doReturn(Optional.of(cached)).when(table).getSchemaCacheValue(Optional.empty());
        Mockito.doReturn(99L).when(table).getId();
        ConnectContext ctx = new ConnectContext();
        StatementContext statementContext = new StatementContext();
        statementContext.setConnectorWriteMetadataIdentity(99L, "pinned-generation");
        ctx.setStatementContext(statementContext);
        ctx.setThreadLocalInfo();

        try {
            Assertions.assertEquals("pinned-generation",
                    table.getWriteSchemaSnapshot().getWriteMetadataIdentity(),
                    "the sink fence must use the identity captured with its statement-pinned columns");
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void getSyntheticWriteColumnsEmptyWhenWriteProviderAbsent() {
        // Degrades to empty (never throws) on a read-only connector — mirrors fetchSyntheticWriteColumns.
        Assertions.assertTrue(pluginTable(Collections.singletonList(SYNTHETIC), false, true)
                .getSyntheticWriteColumns().isEmpty());
    }

    @Test
    public void getFullSchemaDegradesWhenWriteProviderAbsent() {
        // MUTATION: dropping the null-write-provider guard throws NPE here — a read-only connector
        // (getWritePlanProvider()==null) must degrade to the base schema, never fail schema resolution.
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), false, true);
        Mockito.doReturn(true).when(table).needInternalHiddenColumns();

        Assertions.assertEquals(BASE_SCHEMA.size(), table.getFullSchema().size());
    }

    @Test
    public void getFullSchemaDegradesWhenTableHandleAbsent() {
        // MUTATION: dropping the absent-handle guard NPEs on handleOpt.get() — an unresolvable table handle
        // must degrade to the base schema.
        PluginDrivenExternalTable table = pluginTable(Collections.singletonList(SYNTHETIC), true, false);
        Mockito.doReturn(true).when(table).needInternalHiddenColumns();

        Assertions.assertEquals(BASE_SCHEMA.size(), table.getFullSchema().size());
    }

    /**
     * Builds a CALLS_REAL_METHODS PluginDrivenExternalTable whose connector declares exactly
     * {@code capabilities} connector-wide and whose cached schema emits no per-table capability marker, to
     * exercise the capability-helper methods over the real connector chain.
     */
    private static PluginDrivenExternalTable pluginTableWithCapabilities(Set<ConnectorCapability> capabilities) {
        return pluginTableWithCapabilities(capabilities, Collections.emptySet());
    }

    /**
     * Builds a CALLS_REAL_METHODS PluginDrivenExternalTable whose connector declares {@code capabilities}
     * connector-wide AND whose cached schema carries {@code perTableCapabilities} (what a heterogeneous
     * connector like hive declares for one specific table). Exercises the additive
     * connector-wide-OR-per-table resolution in {@code hasCapability}. makeSureInitialized is stubbed to a
     * no-op (no Env-backed init in a unit test).
     */
    private static PluginDrivenExternalTable pluginTableWithCapabilities(
            Set<ConnectorCapability> capabilities, Set<ConnectorCapability> perTableCapabilities) {
        return pluginTable(capabilities, perTableCapabilities, Collections.emptyMap());
    }

    /**
     * Same, for the assertions that read a reserved control key out of the cached raw property map (e.g. the
     * distribution-columns marker) rather than the per-table capability set.
     */
    private static PluginDrivenExternalTable pluginTableWithProperties(Map<String, String> tableProperties) {
        return pluginTable(EnumSet.noneOf(ConnectorCapability.class), Collections.emptySet(), tableProperties);
    }

    private static PluginDrivenExternalTable pluginTable(Set<ConnectorCapability> capabilities,
            Set<ConnectorCapability> perTableCapabilities, Map<String, String> tableProperties) {
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getCapabilities()).thenReturn(capabilities);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        PluginDrivenSchemaCacheValue scv = Mockito.mock(PluginDrivenSchemaCacheValue.class);
        Mockito.when(scv.getTableCapabilities()).thenReturn(perTableCapabilities);
        Mockito.when(scv.getTableProperties()).thenReturn(tableProperties);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Mockito.doNothing().when(table).makeSureInitialized();
        Mockito.doReturn(Optional.of(scv)).when(table).getSchemaCacheValue();
        return table;
    }

    @Test
    public void supportsColumnAutoAnalyzeReflectsConnectorCapability() {
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE)).supportsColumnAutoAnalyze());
        // The two capabilities are independent: declaring auto-analyze must NOT enable lazy top-N.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE)).supportsTopNLazyMaterialize());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsColumnAutoAnalyze());
        // Auto-analyze is now resolved per-table (like Top-N / nested-prune): a heterogeneous hive catalog
        // declares it per-table for its plain-hive tables (and reflects the iceberg sibling's set onto an
        // iceberg-on-HMS table) even when the CATALOG connector-wide set lacks it. MUTATION: reverting
        // supportsColumnAutoAnalyze() to a connector-wide-only read ignores the per-table set, so a flipped
        // plain-hive / iceberg-on-HMS table silently drops out of auto-analyze -> red here.
        Set<ConnectorCapability> autoAnalyzeOnly = EnumSet.of(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE);
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), autoAnalyzeOnly).supportsColumnAutoAnalyze());
        // The per-table set is capability-specific: auto-analyze must NOT enable Top-N.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), autoAnalyzeOnly).supportsTopNLazyMaterialize());
    }

    @Test
    public void capabilityResolutionUnionsConnectorWideAndPerTableSets() {
        // WHY: the two sources are ADDITIVE, and no other case in this class ever sets BOTH non-empty — so a
        // mutation replacing the union with "per-table wins" (or "connector-wide wins") would pass every other
        // assertion here while silently disabling a capability on exactly the tables a heterogeneous catalog
        // cares about. Pin both directions of the union explicitly.
        // MUTATION: turning `connectorWide.contains(c) || perTable.contains(c)` into either arm alone -> red.
        PluginDrivenExternalTable table = pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE),
                EnumSet.of(ConnectorCapability.SUPPORTS_SAMPLE_ANALYZE));
        Assertions.assertTrue(table.supportsNestedColumnPrune(),
                "a connector-wide capability must survive a non-empty per-table set");
        Assertions.assertTrue(table.supportsSampleAnalyze(),
                "a per-table capability must survive a non-empty connector-wide set");
        // ...and neither arm may leak into a capability declared by nobody.
        Assertions.assertFalse(table.supportsTopNLazyMaterialize(),
                "a capability in neither set must stay off");
    }

    @Test
    public void supportsSampleAnalyzeReflectsConnectorCapability() {
        // AnalysisManager.canSample / AnalyzeTableCommand.isSamplingPartition / createAnalysisTask gate on this.
        // Hive emits it per-table for plain-hive only (legacy dlaType==HIVE); iceberg/hudi-on-HMS and native
        // iceberg/paimon do NOT declare it, keeping their build-time reject. MUTATION: hard-coding it / reading a
        // different capability -> sampled ANALYZE wrongly admitted or wrongly rejected.
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_SAMPLE_ANALYZE)).supportsSampleAnalyze());
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class),
                EnumSet.of(ConnectorCapability.SUPPORTS_SAMPLE_ANALYZE)).supportsSampleAnalyze());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsSampleAnalyze());
        // Independent: sample must NOT enable auto-analyze (iceberg-on-HMS gets auto-analyze but not sample).
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_SAMPLE_ANALYZE)).supportsColumnAutoAnalyze());
    }

    @Test
    public void getDistributionColumnNamesReadsLowercasedMarker() {
        // Bucketing columns come from the connector's per-table marker (emitted RAW), lowercased HERE to mirror
        // legacy HMSExternalTable.getDistributionColumnNames. Consumed by sampled analyze's linear-vs-DUJ1 NDV
        // estimator choice. MUTATION: not lowercasing / not reading the marker -> the estimator choice regresses
        // for a flipped bucketed hive table.
        PluginDrivenExternalTable table = pluginTableWithProperties(
                Collections.singletonMap(ConnectorTableSchema.DISTRIBUTION_COLUMNS_KEY, "Id,Region"));
        Assertions.assertEquals(new HashSet<>(Arrays.asList("id", "region")), table.getDistributionColumnNames());
        // No marker -> empty (paimon/iceberg unchanged, TableIf default).
        Assertions.assertTrue(pluginTableWithCapabilities(EnumSet.noneOf(ConnectorCapability.class))
                .getDistributionColumnNames().isEmpty());
    }

    @Test
    public void supportsTopNLazyMaterializeReflectsConnectorCapability() {
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE)).supportsTopNLazyMaterialize());
        // Independent the other way too: declaring lazy top-N must NOT enable auto-analyze.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE)).supportsColumnAutoAnalyze());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsTopNLazyMaterialize());
    }

    @Test
    public void supportsNestedColumnPruneReflectsConnectorCapability() {
        // WHY (H-10 L1): LogicalFileScan.supportPruneNestedColumn and the SlotTypeReplacer name->field-id
        // rewrite both gate on this for a flipped plugin table (replacing the legacy exact-class
        // IcebergExternalTable arm). MUTATION: hard-coding true/false -> the capability no longer drives it.
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE)).supportsNestedColumnPrune());
        // Independent of the other optimizer capabilities.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE)).supportsTopNLazyMaterialize());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE)).supportsNestedColumnPrune());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsNestedColumnPrune());
    }

    @Test
    public void supportsStoragePredicatePruningReflectsConnectorCapability() {
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING))
                .supportsStoragePredicatePruning());
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class),
                EnumSet.of(ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING))
                .supportsStoragePredicatePruning());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsStoragePredicatePruning());
    }

    @Test
    public void fieldIdAccessPathIsIndependentOfNestedColumnPrune() {
        // A connector that prunes by NAME (paimon, fluss) declares the prune capability alone. Rewriting
        // its access paths to field ids would produce "-1" segments that match nothing in BE.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE)).usesFieldIdAccessPath());
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE,
                        ConnectorCapability.SUPPORTS_FIELD_ID_ACCESS_PATH)).usesFieldIdAccessPath());
    }

    @Test
    public void scanCapabilityHonorsPerTableSetWhenConnectorWideAbsent() {
        // WHY: a heterogeneous connector (hive) cannot declare Top-N lazy / nested-column-prune connector-wide
        // because eligibility is per-table file-format gated (orc/parquet only) — blanket-declaring would
        // over-admit a text/json table (a correctness bug for nested prune). It declares the capability only
        // for eligible tables, in the table's own capability set; the resolver must honor that additively even
        // when the connector-wide set is EMPTY. MUTATION: dropping the per-table read -> a flipped orc/parquet
        // hive table silently loses the optimization -> red here.
        Set<ConnectorCapability> topnOnly = EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE);
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), topnOnly).supportsTopNLazyMaterialize());
        // The per-table set is capability-specific: Top-N must NOT enable nested-column pruning.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), topnOnly).supportsNestedColumnPrune());
        // A multi-value set enables exactly the listed capabilities.
        Set<ConnectorCapability> both = EnumSet.of(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE,
                ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE);
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), both).supportsTopNLazyMaterialize());
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), both).supportsNestedColumnPrune());
        // An empty per-table set leaves both off (the plain-hive text-table case).
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class), Collections.emptySet()).supportsTopNLazyMaterialize());
    }

    @Test
    public void supportsExternalMetadataPreloadReflectsConnectorCapability() {
        // F11: async metadata pre-load is gated on the connector-declared SUPPORTS_METADATA_PRELOAD capability
        // (replacing the legacy engine-name "jdbc" string). MUTATION: hard-coding true/false, or restoring the
        // engine-name gate, -> the capability no longer drives it.
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_METADATA_PRELOAD)).supportsExternalMetadataPreload());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsExternalMetadataPreload());
        // Independent of the other capabilities.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE)).supportsExternalMetadataPreload());
    }

    @Test
    public void capabilityHelpersReturnFalseWhenConnectorAbsent() {
        // MUTATION: dropping the null-connector guard NPEs here — a catalog with no connector (read-only /
        // not-yet-initialized) must degrade to "capability absent", never crash planning.
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(null);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Assertions.assertFalse(table.supportsColumnAutoAnalyze());
        Assertions.assertFalse(table.supportsTopNLazyMaterialize());
        Assertions.assertFalse(table.supportsShowCreateDdl());
        Assertions.assertFalse(table.supportsView());
        Assertions.assertFalse(table.supportsNestedColumnPrune());
        Assertions.assertFalse(table.supportsExternalMetadataPreload());
    }

    @Test
    public void supportsShowCreateDdlReflectsConnectorCapability() {
        // The SHOW CREATE TABLE plugin arm renders LOCATION/PROPERTIES/clauses only when this is true.
        // MUTATION: dropping the capability check (or always-true) -> a credential-bearing connector (jdbc/es)
        // would render its connection props -> red here for the no-capability case.
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL)).supportsShowCreateDdl());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsShowCreateDdl());
        // Independent of the other capabilities: declaring auto-analyze must NOT enable SHOW CREATE rendering.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE)).supportsShowCreateDdl());
    }

    @Test
    public void supportsViewReflectsConnectorCapability() {
        // isView() resolution and the SHOW TABLES view-merge engage only when the connector declares
        // SUPPORTS_VIEW. MUTATION: dropping the capability check (or always-true) -> view-less connectors
        // (jdbc/es) would issue view round-trips / look like potential views -> red for the no-capability case.
        Assertions.assertTrue(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_VIEW)).supportsView());
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.noneOf(ConnectorCapability.class)).supportsView());
        // Independent of the other capabilities.
        Assertions.assertFalse(pluginTableWithCapabilities(
                EnumSet.of(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL)).supportsView());
    }

    /**
     * Builds a CALLS_REAL_METHODS PluginDrivenExternalTable wired so the REAL makeSureInitialized /
     * resolveIsView / isView path runs end-to-end: the connector declares {@code caps}, its metadata reports
     * {@code viewExists} for the (db, remote-name) pair, and the table resolves to remote {@code db1.v1}. The
     * db is wired both as the {@code db} field (used by resolveIsView) and via getDbOrAnalysisException (used
     * by the base makeSureInitialized).
     */
    private static PluginDrivenExternalTable pluginViewTable(Set<ConnectorCapability> caps, boolean viewExists) {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.viewExists(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenReturn(viewExists);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getCapabilities()).thenReturn(caps);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        Mockito.when(db.getId()).thenReturn(100L);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        try {
            Mockito.when(catalog.getDbOrAnalysisException(Mockito.anyString())).thenReturn(db);
        } catch (Exception ignore) {
            // getDbOrAnalysisException declares a checked exception; the stub never throws.
        }
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Deencapsulation.setField(table, "db", db);
        Deencapsulation.setField(table, "dbName", "db1");
        Deencapsulation.setField(table, "remoteName", "v1");
        return table;
    }

    @Test
    public void resolveIsViewConsultsConnectorWhenViewCapable() {
        // WHY: a flipped table reports view-ness by asking the connector (mirrors legacy
        // IcebergExternalTable.makeSureInitialized -> catalog.viewExists). MUTATION: returning a constant
        // instead of metadata.viewExists -> red for one of the two cases.
        Assertions.assertTrue(
                pluginViewTable(EnumSet.of(ConnectorCapability.SUPPORTS_VIEW), true).resolveIsView());
        Assertions.assertFalse(
                pluginViewTable(EnumSet.of(ConnectorCapability.SUPPORTS_VIEW), false).resolveIsView());
    }

    @Test
    public void resolveIsViewIsFalseWithoutCapabilityAndIssuesNoViewRoundTrip() {
        // WHY: view-less connectors (jdbc/es) must issue NO viewExists round-trip and stay isView()==false.
        // MUTATION: dropping the supportsView() gate -> resolveIsView reaches viewExists(session,"db1","v1")
        // (both args non-null so the stub returns true AND the verify(never) matches the call) -> the
        // assertion flips to true and verify(never) trips -> red.
        // NOTE: the table MUST carry a non-null remoteName + db (so the would-be viewExists call has non-null
        // string args) — otherwise getRemoteName()==null dodges anyString() in both the stub and the verify,
        // and the gate-drop mutation survives silently.
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.viewExists(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenReturn(true);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getCapabilities()).thenReturn(EnumSet.noneOf(ConnectorCapability.class));
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Deencapsulation.setField(table, "db", db);
        Deencapsulation.setField(table, "remoteName", "v1");

        Assertions.assertFalse(table.resolveIsView());
        Mockito.verify(metadata, Mockito.never())
                .viewExists(Mockito.any(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void resolveIsViewIsFalseWhenConnectorAbsent() {
        // MUTATION: dropping the null-connector guard NPEs — a not-yet-initialized catalog must degrade to
        // "not a view", never crash planning.
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(null);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Assertions.assertFalse(table.resolveIsView());
    }

    @Test
    public void externalViewSnapshotIsScopedToCallerAndExecution() {
        StatementContext statement = new StatementContext(new ConnectContext(), null);
        ConnectorSession reader = noneScopedSession();
        Mockito.when(reader.getUser()).thenReturn("reader");
        ConnectorSession otherReader = noneScopedSession();
        Mockito.when(otherReader.getUser()).thenReturn("other_reader");
        ConnectorViewMetadata first = ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.LEGACY,
                "db", "v", new ConnectorViewDefinition("SELECT 1", "doris", List.of()));
        ConnectorViewMetadata second = ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.LEGACY,
                "db", "v", new ConnectorViewDefinition("SELECT 2", "doris", List.of()));

        Assertions.assertSame(first, statement.getOrLoadExternalView(reader, "db", "v", () -> first));
        Assertions.assertSame(first, statement.getOrLoadExternalView(reader, "db", "v", () -> second));
        Assertions.assertSame(second, statement.getOrLoadExternalView(otherReader, "db", "v", () -> second));
        // Review F-19: the same reader in another catalog, or in another query of a reused statement, reads anew.
        ConnectorSession otherCatalog = noneScopedSession();
        Mockito.when(otherCatalog.getUser()).thenReturn("reader");
        Mockito.when(otherCatalog.getCatalogId()).thenReturn(2L);
        Assertions.assertSame(second, statement.getOrLoadExternalView(otherCatalog, "db", "v", () -> second));
        ConnectorSession otherQuery = noneScopedSession();
        Mockito.when(otherQuery.getUser()).thenReturn("reader");
        Mockito.when(otherQuery.getQueryId()).thenReturn("q2");
        Assertions.assertSame(second, statement.getOrLoadExternalView(otherQuery, "db", "v", () -> second));
        statement.resetConnectorStatementScope();
        Assertions.assertSame(second, statement.getOrLoadExternalView(reader, "db", "v", () -> second));
    }

    @Test
    public void viewMetadataCapabilityMovesViewTextAndSchemaToTheSnapshot() {
        // WHY: only a connector declaring SUPPORTS_VIEW_METADATA is read through getViewMetadata; every other
        // view keeps the single getViewDefinition read. MUTATION: ignoring the capability in getViewText or in
        // initSchema -> the snapshot's Doris SQL or its declared columns are not what the table returns -> red.
        ConnectorViewMetadata snapshot = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v1",
                List.of("db1"), ImmutableList.of(new ConnectorColumn("declared", ConnectorType.of("INT"), "", true,
                        null, true)),
                List.of(new ConnectorViewMetadata.Representation("sql", "spark", "SELECT 7"),
                        new ConnectorViewMetadata.Representation("sql", "DoRiS", "SELECT 42")),
                null, null, List.of("db1"), null, Map.of(), List.of("spark"), null, false);
        ConnectorViewDefinition unused = new ConnectorViewDefinition("SELECT 7", "spark", ImmutableList.of());
        PluginDrivenExternalTable table = initSchemaViewTable(unused, true);
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) table.getCatalog();
        Mockito.when(catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_METADATA)).thenReturn(true);
        ConnectorMetadata metadata = catalog.getConnector().getMetadata(null);
        Mockito.when(metadata.getViewMetadata(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1")))
                .thenReturn(snapshot);

        Assertions.assertEquals("SELECT 42", table.getViewText());
        Optional<SchemaCacheValue> result = table.initSchema();
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals("declared", result.get().getSchema().get(0).getName());
        Mockito.verify(metadata, Mockito.never())
                .getViewDefinition(Mockito.any(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void createViewStatementNamesTheDeclaredColumnsOnlyInDialectMode() {
        // WHY (review F-03, F-04): SHOW CREATE TABLE and SHOW CREATE VIEW print this one statement. In dialect mode
        // the declared columns name the output, not the SQL's aliases, and a view without Doris SQL fails with the
        // reason; without the capability the statement is byte-identical to before. MUTATION: render only the SQL
        // in dialect mode -> no column list -> red.
        ConnectorViewDefinition stored = new ConnectorViewDefinition("SELECT 7 AS spark_value", "spark",
                ImmutableList.of());
        PluginDrivenExternalTable off = initSchemaViewTable(stored, true);
        Deencapsulation.setField(off, "name", "v1");
        Assertions.assertEquals("CREATE VIEW `v1` AS SELECT 7 AS spark_value", off.getCreateViewStatement());

        PluginDrivenExternalTable on = initSchemaViewTable(stored, true);
        Deencapsulation.setField(on, "name", "v1");
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) on.getCatalog();
        Mockito.when(catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_METADATA)).thenReturn(true);
        ConnectorMetadata metadata = catalog.getConnector().getMetadata(null);
        List<ConnectorColumn> declared = ImmutableList.of(
                new ConnectorColumn("declared_col", ConnectorType.of("INT"), "", true, null, true),
                new ConnectorColumn("a`b", ConnectorType.of("INT"), "", true, null, true));
        Mockito.when(metadata.getViewMetadata(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1"))).thenReturn(
                new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v1", List.of("db1"), declared,
                        List.of(new ConnectorViewMetadata.Representation("sql", "spark", "SELECT 7, 8"),
                                new ConnectorViewMetadata.Representation("sql", "doris", "SELECT 42 AS x, 43")),
                        null, null, List.of("db1"), null, Map.of(), List.of("spark"), null, false));
        Assertions.assertEquals("CREATE VIEW `v1` (`declared_col`, `a``b`) AS SELECT 42 AS x, 43",
                on.getCreateViewStatement());

        Mockito.when(metadata.getViewMetadata(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1"))).thenReturn(
                new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v1", List.of("db1"), declared,
                        List.of(new ConnectorViewMetadata.Representation("sql", "spark", "SELECT 7, 8")),
                        null, null, List.of("db1"), null, Map.of(), List.of("spark"), null, false));
        DorisConnectorException noDorisSql = Assertions.assertThrows(DorisConnectorException.class,
                on::getCreateViewStatement);
        Assertions.assertTrue(noDorisSql.getMessage().contains("no executable SQL representation"),
                noDorisSql.getMessage());
    }

    @Test
    public void viewMetadataModeHoldsForTheWholeStatement() {
        // WHY (review F-02, shape b): an ALTER CATALOG between the table collection and binding must not make one
        // phase read a view through view metadata and the other through its stored definition, so within a
        // statement the first answer holds; outside one the catalog answers each time. MUTATION: ask the catalog
        // each time -> the second answer is false -> red.
        PluginDrivenExternalTable table = initSchemaViewTable(
                new ConnectorViewDefinition("SELECT 7", "spark", ImmutableList.of()), true);
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) table.getCatalog();
        Mockito.when(catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_METADATA))
                .thenReturn(true, false, false);
        ConnectContext context = new ConnectContext();
        context.setStatementContext(new StatementContext(context, null));
        context.setThreadLocalInfo();
        try {
            Assertions.assertTrue(table.usesViewMetadata());
            Assertions.assertTrue(table.usesViewMetadata(), "ALTER CATALOG turned the switch off in between");
        } finally {
            ConnectContext.remove();
        }
        Assertions.assertFalse(table.usesViewMetadata());
    }

    @Test
    public void viewMetadataWithoutTheCapabilityWrapsTheStoredDefinition() {
        // WHY: SHOW VIEW DIALECTS reads getViewMetadata() on any catalog; without the capability it must show the
        // definition Doris actually runs instead of asking the connector for a snapshot it was never asked for.
        ConnectorViewDefinition viewDef = new ConnectorViewDefinition("SELECT 7", "spark", ImmutableList.of());
        PluginDrivenExternalTable table = initSchemaViewTable(viewDef, true);
        ConnectorMetadata metadata = ((PluginDrivenExternalCatalog) table.getCatalog()).getConnector()
                .getMetadata(null);

        ConnectorViewMetadata snapshot = table.getViewMetadata();
        Assertions.assertEquals(ConnectorViewMetadata.Kind.LEGACY, snapshot.kind());
        Assertions.assertSame(viewDef, snapshot.legacyDefinition());
        Mockito.verify(metadata, Mockito.never())
                .getViewMetadata(Mockito.any(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void storedDefinitionReadInsideAnExternalViewIsReadOncePerStatement() {
        // WHY (review r4816841225): a view of a catalog without SUPPORTS_VIEW_METADATA met inside an external view
        // is read by the table collection before the read locks and expanded again by binding. Both phases must use
        // the same definition, including direct references in the same statement. A fresh read during binding
        // sees the replacement. Sharing the snapshot with getViewText outside expansion gives stale SHOW output.
        ConnectorViewDefinition first = new ConnectorViewDefinition("SELECT 1", "spark", ImmutableList.of());
        ConnectorViewDefinition replaced = new ConnectorViewDefinition("SELECT 2", "spark", ImmutableList.of());
        PluginDrivenExternalTable table = initSchemaViewTable(first, true);
        ConnectorMetadata metadata = ((PluginDrivenExternalCatalog) table.getCatalog()).getConnector()
                .getMetadata(null);
        Mockito.when(metadata.getViewDefinition(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1")))
                .thenReturn(first, replaced);
        ConnectContext context = new ConnectContext();
        StatementContext statement = new StatementContext(context, null);
        context.setStatementContext(statement);
        context.setThreadLocalInfo();
        try {
            Assertions.assertTrue(statement.enterExternalView("enclosing-view"));
            Assertions.assertEquals("SELECT 1", table.getViewText(), "the table collection");
            Assertions.assertEquals("SELECT 1", table.getViewText(), "binding, after the view was replaced");
            statement.leaveExternalView("enclosing-view");
            Assertions.assertSame(first, table.getViewMetadata(true).legacyDefinition(), "direct binding");
            Assertions.assertEquals("SELECT 2", table.getViewText(), "outside an external view");

            // A standalone binding also seeds the next statement's snapshot before any nested expansion.
            context.setStatementContext(new StatementContext(context, null));
            ConnectorViewMetadata direct = table.getViewMetadata(true);
            Assertions.assertSame(replaced, direct.legacyDefinition());
            Assertions.assertSame(direct, table.getViewMetadata(true));
        } finally {
            ConnectContext.remove();
        }
        Mockito.verify(metadata, Mockito.times(3))
                .getViewDefinition(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1"));
    }

    @Test
    public void sharedViewSchemaIsReadAnewNotFromTheStatementSnapshot() {
        // WHY (review r4816841378): initSchema fills the schema cache that every statement shares. A statement that
        // pinned version 1 of a view before a REFRESH made version 2 current must not publish version 1 there, so the
        // load reads the view with its own session; the statement keeps its version. MUTATION: take the columns from
        // getViewMetadata() -> the statement's version 1 -> one column -> red.
        PluginDrivenExternalTable table = initSchemaViewTable(
                new ConnectorViewDefinition("SELECT 7", "spark", ImmutableList.of()), true);
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) table.getCatalog();
        Mockito.when(catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_VIEW_METADATA)).thenReturn(true);
        ConnectorMetadata metadata = catalog.getConnector().getMetadata(null);
        ConnectorColumn a = new ConnectorColumn("a", ConnectorType.of("INT"), "", true, null, true);
        ConnectorColumn b = new ConnectorColumn("b", ConnectorType.of("INT"), "", true, null, true);
        Mockito.when(metadata.getViewMetadata(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1")))
                .thenReturn(viewSnapshot(ImmutableList.of(a)), viewSnapshot(ImmutableList.of(a, b)));
        ConnectContext context = new ConnectContext();
        context.setStatementContext(new StatementContext(context, null));
        context.setThreadLocalInfo();
        try {
            Assertions.assertEquals(1, table.getViewMetadata().columns().size(), "the statement pins version 1");
            Optional<SchemaCacheValue> schema = table.initSchema();
            Assertions.assertTrue(schema.isPresent());
            Assertions.assertEquals(ImmutableList.of("a", "b"),
                    schema.get().getSchema().stream().map(Column::getName).collect(Collectors.toList()));
            Assertions.assertEquals(1, table.getViewMetadata().columns().size(), "the statement keeps its version");
        } finally {
            ConnectContext.remove();
        }
    }

    private static ConnectorViewMetadata viewSnapshot(List<ConnectorColumn> columns) {
        return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v1", List.of("db1"), columns,
                List.of(new ConnectorViewMetadata.Representation("sql", "doris", "SELECT 42")), null, null,
                List.of("db1"), null, Map.of(), List.of("spark"), null, false);
    }

    @Test
    public void isViewSurfacesResolvedFlagThroughRealInit() {
        // WHY: isView() must run makeSureInitialized (which resolves+caches the flag) and surface it.
        // MUTATION: hard-coding isView() to the base false, or not triggering makeSureInitialized -> the
        // resolved view flag is lost -> red.
        Assertions.assertTrue(
                pluginViewTable(EnumSet.of(ConnectorCapability.SUPPORTS_VIEW), true).isView());
        Assertions.assertFalse(
                pluginViewTable(EnumSet.of(ConnectorCapability.SUPPORTS_VIEW), false).isView());
    }

    @Test
    public void getViewTextReturnsConnectorViewSqlForVerbatimNames() {
        // SHOW CREATE reads SQL through getViewText(). BindRelation uses the full stored definition.
        // The SQL wrapper must use the table's remote database and view names. MUTATION:
        // returning getDialect() instead of getSql() -> body becomes "spark" -> red; passing wrong db/view
        // names -> the eq-stub misses -> null -> NPE -> red.
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getViewDefinition(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1")))
                .thenReturn(new ConnectorViewDefinition("SELECT 1", "spark",
                        ImmutableList.of(
                                new ConnectorColumn("vid", ConnectorType.of("INT"), "", true, null, true),
                                new ConnectorColumn("vname", ConnectorType.of("STRING"), "", true, null, true))));
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Deencapsulation.setField(table, "db", db);
        Deencapsulation.setField(table, "remoteName", "v1");

        Assertions.assertEquals("SELECT 1", table.getViewText());
        // Make the verbatim-names contract explicit (not just implicit via the eq-stub -> null -> NPE):
        // getViewText must ask the connector for THIS table's remote (db, view) pair, exactly once.
        Mockito.verify(metadata).getViewDefinition(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1"));
    }

    /**
     * Builds a CALLS_REAL_METHODS PluginDrivenExternalTable wired so the REAL initSchema runs against a stubbed
     * connector chain: metadata returns {@code viewDef} from getViewDefinition (identity column mapping) and NO
     * table handle (so a deleted isView() branch would fall through to an empty schema). isView() is stubbed
     * directly to {@code isView} (the branch under test) — mirroring how the getFullSchema tests stub
     * needInternalHiddenColumns. Remote (db, view) = (db1, v1).
     */
    private static PluginDrivenExternalTable initSchemaViewTable(ConnectorViewDefinition viewDef, boolean isView) {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.getViewDefinition(Mockito.any(), Mockito.eq("db1"), Mockito.eq("v1")))
                .thenReturn(viewDef);
        // Identity column-name mapping (the 4th arg is the column name); the Mockito default would return null
        // and NPE in toSchemaCacheValue.
        Mockito.when(metadata.fromRemoteColumnName(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyString())).thenAnswer(inv -> inv.getArgument(3));
        // No table handle: proves the view schema does NOT come from the table-handle path.
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.empty());
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Deencapsulation.setField(table, "db", db);
        Deencapsulation.setField(table, "remoteName", "v1");
        Mockito.doReturn(isView).when(table).isView();
        return table;
    }

    @Test
    public void initSchemaBuildsViewSchemaFromViewDefinitionColumns() {
        // WHY (H8): a flipped connector VIEW has no table handle (the SDK tableExists()==false for views), so
        // initSchema must build the schema from getViewDefinition().getColumns() instead of the table-handle
        // path — otherwise DESC / SHOW COLUMNS / information_schema.columns of the view are empty. MUTATION:
        // deleting the isView() branch -> initSchema falls through to the (absent) table handle -> Optional.empty
        // -> the present-with-columns assertions go red.
        ConnectorViewDefinition viewDef = new ConnectorViewDefinition("SELECT 1", "spark",
                ImmutableList.of(
                        new ConnectorColumn("vid", ConnectorType.of("INT"), "", true, null, true),
                        new ConnectorColumn("vname", ConnectorType.of("STRING"), "", true, null, true)));
        PluginDrivenExternalTable table = initSchemaViewTable(viewDef, true);

        Optional<SchemaCacheValue> result = table.initSchema();

        Assertions.assertTrue(result.isPresent(), "a view must resolve a (non-empty) schema cache value");
        List<Column> columns = result.get().getSchema();
        Assertions.assertEquals(2, columns.size(), "the view schema columns come from the view definition");
        Assertions.assertEquals("vid", columns.get(0).getName());
        Assertions.assertEquals("vname", columns.get(1).getName());
        // A view has no partition columns (legacy IcebergUtils.loadViewSchemaCacheValue: empty partition list).
        Assertions.assertTrue(
                ((PluginDrivenSchemaCacheValue) result.get()).getPartitionColumns().isEmpty(),
                "a view has no partition columns");
    }

    @Test
    public void initSchemaUsesTableHandlePathForNonView() {
        // WHY: the isView() branch must NOT hijack ordinary tables — a non-view must still resolve its schema
        // via the table handle (getTableHandle -> getTableSchema) and must never call getViewDefinition.
        // MUTATION: gating the new branch on something always-true (or inverting isView()) -> a table is routed
        // through getViewDefinition / the handle path is skipped -> red.
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.eq("db1"), Mockito.eq("t1")))
                .thenReturn(Optional.of(handle));
        Mockito.when(metadata.getTableSchema(Mockito.any(), Mockito.eq(handle)))
                .thenReturn(new ConnectorTableSchema("t1",
                        ImmutableList.of(new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null, true)),
                        "ICEBERG", Collections.emptyMap()));
        Mockito.when(metadata.fromRemoteColumnName(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyString())).thenAnswer(inv -> inv.getArgument(3));
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Deencapsulation.setField(table, "db", db);
        Deencapsulation.setField(table, "remoteName", "t1");
        Mockito.doReturn(false).when(table).isView();

        Optional<SchemaCacheValue> result = table.initSchema();

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(1, result.get().getSchema().size());
        Assertions.assertEquals("id", result.get().getSchema().get(0).getName());
        Mockito.verify(metadata, Mockito.never())
                .getViewDefinition(Mockito.any(), Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void displaySchemaUsesSourceNullability() {
        PluginDrivenExternalTable table = tableWithCachedSchema(ImmutableList.of(
                new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null, true)
                        .withSourceNullable(false),
                new ConnectorColumn("name", ConnectorType.of("STRING"), "", true, null, true),
                // Required + WITH_TIMEZONE: the display copy must keep the marker Column's copy
                // constructor drops, otherwise DESC loses "Extra: WITH_TIMEZONE" for exactly the
                // required TZ columns this projection touches.
                new ConnectorColumn("ts", ConnectorType.of("TIMESTAMPTZ"), "", true, null, true)
                        .withTimeZone().withSourceNullable(false)));

        List<Column> display = table.getBaseSchemaForDisplay(false);

        // Index-aligned with the read schema: same size, same names, same order.
        List<Column> read = table.getBaseSchema(false);
        Assertions.assertEquals(read.size(), display.size());
        for (int i = 0; i < read.size(); i++) {
            Assertions.assertEquals(read.get(i).getName(), display.get(i).getName());
        }
        // The source-required column is shown NOT NULL; the optional one keeps its nullable view.
        Assertions.assertFalse(display.get(0).isAllowNull());
        Assertions.assertTrue(display.get(1).isAllowNull());
        Assertions.assertFalse(display.get(2).isAllowNull());
        Assertions.assertTrue(read.get(2).getExtraInfo().contains("WITH_TIMEZONE"));
        Assertions.assertTrue(display.get(2).getExtraInfo().contains("WITH_TIMEZONE"));
        // The cached columns keep the nullable read semantics used by scans.
        Assertions.assertTrue(read.stream().allMatch(Column::isAllowNull));
        // A column the source does not diverge on is shared, not copied: no per-call projection is left.
        Assertions.assertSame(read.get(1), display.get(1));
        // One schema-cache read per display call (it must not re-read for the declared nullability, which
        // would hit the connector twice under a bypassed cache such as a delegated credential).
        Mockito.verify(table, Mockito.times(1)).getSchemaCacheValue();
    }

    @Test
    public void displaySchemaKeepsHiddenColumnsOnlyInTheFullView() {
        // The display view mirrors getBaseSchema(full): a hidden column is listed, with the nullability its
        // source declares, only when hidden columns are requested, so DESC and SHOW COLUMNS under
        // show_hidden_columns stay index-aligned with the read schema. MUTATION: ignoring full, or dropping
        // the visibility of a column the projection copies -> red.
        PluginDrivenExternalTable table = tableWithCachedSchema(ImmutableList.of(
                new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null, true)
                        .withSourceNullable(false),
                new ConnectorColumn("row_lineage", ConnectorType.of("BIGINT"), "", true, null, false)
                        .invisible().withSourceNullable(false),
                new ConnectorColumn("name", ConnectorType.of("STRING"), "", true, null, true)));

        for (boolean full : new boolean[] {false, true}) {
            Assertions.assertEquals(
                    table.getBaseSchema(full).stream().map(Column::getName).collect(Collectors.toList()),
                    table.getBaseSchemaForDisplay(full).stream().map(Column::getName).collect(Collectors.toList()));
        }
        Assertions.assertEquals(ImmutableList.of("id", "name"), table.getBaseSchemaForDisplay(false).stream()
                .map(Column::getName).collect(Collectors.toList()));
        Column hidden = table.getBaseSchemaForDisplay(true).get(1);
        Assertions.assertEquals("row_lineage", hidden.getName());
        Assertions.assertFalse(hidden.isVisible());
        Assertions.assertFalse(hidden.isAllowNull());
        Assertions.assertTrue(table.getBaseSchema(true).get(1).isAllowNull());
    }

    /** A table whose schema cache holds {@code columns}, with the schema-cache reads of this setup cleared. */
    private static PluginDrivenExternalTable tableWithCachedSchema(List<ConnectorColumn> columns) {
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.eq("db1"), Mockito.eq("t1")))
                .thenReturn(Optional.of(handle));
        Mockito.when(metadata.getTableSchema(Mockito.any(), Mockito.eq(handle)))
                .thenReturn(new ConnectorTableSchema("t1", columns, "ICEBERG", Collections.emptyMap()));
        Mockito.when(metadata.fromRemoteColumnName(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyString())).thenAnswer(inv -> inv.getArgument(3));
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);
        Deencapsulation.setField(table, "db", db);
        Deencapsulation.setField(table, "remoteName", "t1");
        Mockito.doReturn(false).when(table).isView();
        SchemaCacheValue cached = table.initSchema().get();
        Mockito.doReturn(Optional.of(cached)).when(table).getSchemaCacheValue();
        Mockito.doReturn(cached.getSchema()).when(table).getFullSchema();
        // Count the schema-cache reads of the calls under test alone, not of the setup above.
        Mockito.clearInvocations(table);
        return table;
    }

    @Test
    public void systemTableOverridesResolveIsViewToFalse() {
        // A system/metadata table ($snapshots etc.) overrides resolveIsView to a constant false so the base
        // never issues a viewExists round-trip on its synthetic "$"-suffixed name. Here the catalog declares
        // SUPPORTS_VIEW and viewExists==true, so the BASE resolveIsView WOULD return true; the override must
        // still yield false. MUTATION: dropping the sys override -> base consults the connector -> true -> red.
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(metadata.viewExists(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenReturn(true);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getCapabilities()).thenReturn(EnumSet.of(ConnectorCapability.SUPPORTS_VIEW));
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ExternalDatabase db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn("db1");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        Mockito.when(catalog.buildCrossStatementSession()).thenReturn(session);

        PluginDrivenSysExternalTable sys =
                Mockito.mock(PluginDrivenSysExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(sys, "catalog", catalog);
        Deencapsulation.setField(sys, "db", db);
        Deencapsulation.setField(sys, "remoteName", "v1$snapshots");

        Assertions.assertFalse(sys.resolveIsView(), "a system table must never report itself as a view");
    }

    /**
     * Builds a CALLS_REAL_METHODS PluginDrivenExternalTable whose schema cache returns {@code rawProps} as the
     * connector-emitted raw table-property map, to exercise getTableProperties()/getShow* over the real strip
     * + render-hint logic. makeSureInitialized is stubbed to a no-op (no Env-backed init in a unit test).
     */
    private static PluginDrivenExternalTable pluginTableWithRawProperties(Map<String, String> rawProps) {
        PluginDrivenSchemaCacheValue scv = Mockito.mock(PluginDrivenSchemaCacheValue.class);
        Mockito.when(scv.getTableProperties()).thenReturn(rawProps);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doNothing().when(table).makeSureInitialized();
        Mockito.doReturn(Optional.of(scv)).when(table).getSchemaCacheValue();
        return table;
    }

    @Test
    public void getTablePropertiesStripsReservedKeysAndPassesThroughColludingUserKeys() {
        // WHY: the rendered PROPERTIES(...) block must contain only user-facing properties — every FE-internal
        // reserved control key (ConnectorTableSchema.RESERVED_CONTROL_KEYS, all namespaced under __internal.:
        // the partition-columns / primary-keys markers + the SHOW CREATE render hints) must be stripped.
        // Because the reserved keys are namespaced, a source table's own BARE property (e.g. literally named
        // "partition_columns") can NEVER collide with one, so it flows through unchanged.
        // MUTATION: reverting a reserved key to a bare name -> the bare user key would be stripped (data loss)
        // or the reserved key would leak into PROPERTIES -> red.
        Map<String, String> raw = new LinkedHashMap<>();
        raw.put("write.format.default", "parquet");
        raw.put(ConnectorTableSchema.PARTITION_COLUMNS_KEY, "id");
        raw.put(ConnectorTableSchema.DISTRIBUTION_COLUMNS_KEY, "id");
        raw.put(ConnectorTableSchema.SHOW_LOCATION_KEY, "s3://bucket/db/t");
        raw.put(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY, "PARTITION BY LIST (`id`) ()");
        raw.put(ConnectorTableSchema.SHOW_SORT_CLAUSE_KEY, "ORDER BY (`id` ASC NULLS FIRST)");
        raw.put("path", "s3://bucket/db/t");
        // A user's own BARE property whose name equals the OLD un-namespaced reserved name: it must survive.
        raw.put("partition_columns", "a_user_value");

        Map<String, String> props = pluginTableWithRawProperties(raw).getTableProperties();

        Assertions.assertEquals("parquet", props.get("write.format.default"),
                "user-facing properties are preserved");
        Assertions.assertTrue(props.containsKey("path"),
                "a connector's user-facing path property (paimon) is preserved");
        Assertions.assertEquals("a_user_value", props.get("partition_columns"),
                "a user's bare partition_columns property flows through (no collision with the reserved key)");
        Assertions.assertFalse(props.containsKey(ConnectorTableSchema.PARTITION_COLUMNS_KEY));
        Assertions.assertFalse(props.containsKey(ConnectorTableSchema.DISTRIBUTION_COLUMNS_KEY));
        Assertions.assertFalse(props.containsKey(ConnectorTableSchema.SHOW_LOCATION_KEY));
        Assertions.assertFalse(props.containsKey(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY));
        Assertions.assertFalse(props.containsKey(ConnectorTableSchema.SHOW_SORT_CLAUSE_KEY));
    }

    @Test
    public void getShowLocationReadsHintKeyWithPathFallback() {
        // Reserved show-location hint -> rendered LOCATION.
        Map<String, String> iceberg = new HashMap<>();
        iceberg.put(ConnectorTableSchema.SHOW_LOCATION_KEY, "s3://bucket/db/t");
        Assertions.assertEquals("s3://bucket/db/t",
                pluginTableWithRawProperties(iceberg).getShowLocation());

        // Paimon carries its location in the user-facing "path" property (no show.location) -> path fallback.
        // MUTATION: dropping the path fallback -> paimon LOCATION renders empty -> red.
        Map<String, String> paimon = new HashMap<>();
        paimon.put("path", "s3://bucket/db/p");
        Assertions.assertEquals("s3://bucket/db/p",
                pluginTableWithRawProperties(paimon).getShowLocation());

        // the show-location hint wins over path when both present (a connector that emits both).
        Map<String, String> both = new HashMap<>();
        both.put(ConnectorTableSchema.SHOW_LOCATION_KEY, "s3://hint");
        both.put("path", "s3://path");
        Assertions.assertEquals("s3://hint", pluginTableWithRawProperties(both).getShowLocation());

        // Neither present -> empty (no LOCATION clause rendered).
        Assertions.assertEquals("", pluginTableWithRawProperties(new HashMap<>()).getShowLocation());
    }

    @Test
    public void getShowPartitionAndSortClauseReadHintKeys() {
        Map<String, String> raw = new HashMap<>();
        raw.put(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY, "PARTITION BY LIST (BUCKET(8, `id`)) ()");
        raw.put(ConnectorTableSchema.SHOW_SORT_CLAUSE_KEY, "ORDER BY (`name` DESC NULLS LAST)");
        PluginDrivenExternalTable table = pluginTableWithRawProperties(raw);
        Assertions.assertEquals("PARTITION BY LIST (BUCKET(8, `id`)) ()", table.getShowPartitionClause());
        Assertions.assertEquals("ORDER BY (`name` DESC NULLS LAST)", table.getShowSortClause());

        // Absent -> empty (no clause rendered). MUTATION: returning null/non-empty -> red.
        PluginDrivenExternalTable none = pluginTableWithRawProperties(new HashMap<>());
        Assertions.assertEquals("", none.getShowPartitionClause());
        Assertions.assertEquals("", none.getShowSortClause());
    }

    @Test
    public void needInternalHiddenColumnsTracksSyntheticWriteCtxFlag() {
        // MUTATION: a needInternalHiddenColumns() that ignores the ctx flag (always false) makes post-flip
        // DML skip the row-id injection. This pins the neutral ctx signal (set per-table during row-level DML).
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(99L).when(table).getId();

        ConnectContext ctx = new ConnectContext();
        ctx.setThreadLocalInfo();

        ctx.setSyntheticWriteColTargetTableId(99L);
        Assertions.assertTrue(table.needInternalHiddenColumns(),
                "the ctx synthetic-write flag for this table id opens the hidden-column gate");

        ctx.setSyntheticWriteColTargetTableId(101L);
        Assertions.assertFalse(table.needInternalHiddenColumns(),
                "the flag set for a different table id does not open the gate for this table");

        ctx.setSyntheticWriteColTargetTableId(-1L);
        Assertions.assertFalse(table.needInternalHiddenColumns(),
                "the cleared (-1) flag closes the gate");
    }
}
