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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.AccessDeniedException;
import org.apache.doris.authorization.AuthorizedResource;
import org.apache.doris.authorization.spi.AuthorizationPlugin;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand.ReplaceTableBindings;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterTableOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.EnableFeatureOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionFieldOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplaceTableOp;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AlterTableCommandTest {
    private final NereidsParser parser = new NereidsParser();

    @Test
    void testReplaceTableRejectsExternalTableBeforeCheckingReplacementPrivilege() throws Exception {
        TableIf original = Mockito.mock(TableIf.class);
        Mockito.when(original.getType()).thenReturn(TableIf.TableType.PLUGIN_EXTERNAL_TABLE);
        Mockito.when(original.getName()).thenReturn("original");

        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> runReplaceTable("external_catalog", original, null, "original"));
        Assertions.assertTrue(error.getMessage().contains("do not support REPLACE_TABLE clause"), error.getMessage());
    }

    @Test
    void testReplaceTableAuthorizesCaseVariantExternalCatalogBeforeLookup() {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(ctx.getState()).thenReturn(new QueryState());
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);

        String catalogName = "Internal";
        AlterTableCommand command = new AlterTableCommand(new TableNameInfo(catalogName, "replace_db", "original"),
                List.of(new ReplaceTableOp("replacement", Map.of(), false)));
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> mockedContext = Mockito.mockStatic(ConnectContext.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedContext.when(ConnectContext::get).thenReturn(ctx);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> command.run(ctx, null));
            Assertions.assertEquals(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, error.getMysqlErrorCode());
        }
        Mockito.verify(accessManager).checkTblPriv(ctx, catalogName, "replace_db", "original", PrivPredicate.ALTER);
        Mockito.verifyNoInteractions(catalogMgr);
    }

    @Test
    void testReplaceTableChecksReplacementPrivilegeWithMaterializedViewSnapshot() throws Exception {
        MTMV original = Mockito.mock(MTMV.class);
        Mockito.when(original.getType()).thenReturn(TableIf.TableType.MATERIALIZED_VIEW);
        Mockito.when(original.getName()).thenReturn("original");
        TableIf replacement = Mockito.mock(TableIf.class);
        Mockito.when(replacement.getName()).thenReturn("replacement");

        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> runReplaceTable("internal", original, replacement, "original"));
        Assertions.assertEquals(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, error.getMysqlErrorCode());
        Assertions.assertTrue(error.getMessage().contains("'replace_db: replacement'"), error.getMessage());
    }

    @Test
    void testReplaceTableAuthorizesResolvedCatalogNames() throws Exception {
        OlapTable original = Mockito.mock(OlapTable.class);
        TableIf replacement = Mockito.mock(TableIf.class);
        Mockito.when(original.getName()).thenReturn("Original");
        Mockito.when(replacement.getName()).thenReturn("Replacement");

        ReplaceTableBindings bindings = runReplaceTable("internal", original, replacement, "Original", "Replacement");
        Assertions.assertSame(original, bindings.original().table());
        Assertions.assertEquals("original", bindings.original().lookupName());
        Assertions.assertEquals("Original", bindings.original().name());
        Assertions.assertSame(replacement, bindings.replacement().table());
        Assertions.assertEquals("replacement", bindings.replacement().lookupName());
        Assertions.assertEquals("Replacement", bindings.replacement().name());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReplaceTablePluginDenialMatchesMissingOperand(boolean denyOriginal) throws Exception {
        OlapTable original = Mockito.mock(OlapTable.class);
        TableIf replacement = Mockito.mock(TableIf.class);
        Mockito.when(original.getName()).thenReturn("Original");
        Mockito.when(replacement.getName()).thenReturn("Replacement");
        String requestedName = denyOriginal ? "original" : "replacement";
        for (boolean requestGranted : List.of(false, true)) {
            AuthorizationPlugin plugin = Mockito.mock(AuthorizationPlugin.class);
            Mockito.doAnswer(invocation -> {
                AuthorizedResource.Table resource = invocation.getArgument(1);
                String table = resource.getTable();
                if ((!denyOriginal && table.equals("Original")) || (requestGranted && table.equals(requestedName))) {
                    return null;
                }
                throw AccessDeniedException.withMessage("Refused by test policy", resource, "test-policy");
            }).when(plugin).checkPrivilege(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
            AccessControllerManager accessManager = Mockito.spy(new AccessControllerManager(Mockito.mock(Auth.class),
                    true));
            Mockito.doReturn(plugin).when(accessManager).getAccessControllerOrDefault("internal");

            UserException denied = Assertions.assertThrows(UserException.class,
                    () -> runReplaceTable("internal", original, replacement, accessManager));
            UserException missing = Assertions.assertThrows(UserException.class,
                    () -> runReplaceTable("internal", denyOriginal ? null : original,
                            denyOriginal ? replacement : null, accessManager));
            ErrorCode expected = requestGranted ? ErrorCode.ERR_BAD_TABLE_ERROR
                    : ErrorCode.ERR_TABLEACCESS_DENIED_ERROR;
            Assertions.assertEquals(expected, denied.getMysqlErrorCode());
            Assertions.assertEquals(denied.getMysqlErrorCode(), missing.getMysqlErrorCode());
            Assertions.assertEquals(denied.getMessage(), missing.getMessage());
            Assertions.assertTrue(denied.getMessage().contains(requestedName), denied.getMessage());
        }
    }

    @Test
    void testReplaceTableChecksPrivilegeBeforeReportingUnresolvedReplacement() {
        OlapTable original = Mockito.mock(OlapTable.class);
        Mockito.when(original.getName()).thenReturn("original");

        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> runReplaceTable("internal", original, null, "original"));
        Assertions.assertEquals(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, error.getMysqlErrorCode());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReplaceTableChecksPrivilegeBeforeReportingUnknownDatabase(boolean requestGranted) {
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(accessManager.checkReplaceTableAlterPriv(Mockito.any(), Mockito.eq("replace_db"),
                Mockito.eq("original"))).thenReturn(requestGranted);
        CatalogIf<?> missingDatabaseCatalog = Mockito.mock(CatalogIf.class);

        UserException error = Assertions.assertThrows(UserException.class,
                () -> runReplaceTable("internal", missingDatabaseCatalog, accessManager));
        if (requestGranted) {
            Assertions.assertEquals(ErrorCode.ERR_BAD_DB_ERROR, error.getMysqlErrorCode());
            Assertions.assertEquals("Unknown database 'replace_db'", error.getDetailMessage());
        } else {
            Assertions.assertEquals(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, error.getMysqlErrorCode());
            Assertions.assertTrue(error.getMessage().contains("'replace_db: original'"), error.getMessage());
        }
    }

    private ReplaceTableBindings runReplaceTable(String catalogName, TableIf original, TableIf replacement,
            String... authorizedNames) throws Exception {
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        for (String name : authorizedNames) {
            if (catalogName.equals("internal")) {
                Mockito.when(accessManager.checkReplaceTableAlterPriv(Mockito.any(), Mockito.eq("replace_db"),
                        Mockito.eq(name))).thenReturn(true);
            } else {
                Mockito.when(accessManager.checkTblPriv(Mockito.any(ConnectContext.class), Mockito.eq(catalogName),
                        Mockito.eq("replace_db"), Mockito.eq(name), Mockito.eq(PrivPredicate.ALTER))).thenReturn(true);
            }
        }
        return runReplaceTable(catalogName, original, replacement, accessManager);
    }

    private ReplaceTableBindings runReplaceTable(String catalogName, TableIf original, TableIf replacement,
            AccessControllerManager accessManager) throws Exception {
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        Mockito.when(catalog.getDbOrDdlException("replace_db")).thenReturn(database);
        Mockito.when(catalog.getDbNullable("replace_db")).thenReturn(database);
        Mockito.when(database.getFullName()).thenReturn("replace_db");
        Mockito.when(database.getTableOrDdlException("original")).thenReturn(original);
        Mockito.when(database.getTableNullable("original")).thenReturn(original);
        Mockito.when(database.getTableNullable("replacement")).thenReturn(replacement);
        return runReplaceTable(catalogName, catalog, accessManager);
    }

    private ReplaceTableBindings runReplaceTable(String catalogName, CatalogIf<?> catalog,
            AccessControllerManager accessManager) throws Exception {
        String sql = "ALTER TABLE " + catalogName + ".replace_db.original REPLACE WITH TABLE replacement";
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(ctx.getEnv()).thenReturn(env);
        Mockito.when(ctx.getSessionVariable()).thenReturn(new SessionVariable());
        Mockito.when(ctx.getState()).thenReturn(new QueryState());
        Mockito.when(ctx.getCurrentUserIdentity()).thenReturn(UserIdentity.createAnalyzedUserIdentWithIp("test", "%"));
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalogOrException(Mockito.eq(catalogName), Mockito.any())).thenReturn(catalog);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> mockedContext = Mockito.mockStatic(ConnectContext.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedContext.when(ConnectContext::get).thenReturn(ctx);

            AlterTableCommand command = parseAlter(sql);
            command.run(ctx, null);
            ArgumentCaptor<ReplaceTableBindings> bindings = ArgumentCaptor.forClass(ReplaceTableBindings.class);
            Mockito.verify(env).alterTable(Mockito.eq(command), bindings.capture());
            return bindings.getValue();
        }
    }

    @Test
    void testEnableFeatureOp() {
        List<AlterTableOp> ops = new ArrayList<>();
        ops.add(new EnableFeatureOp("BATCH_DELETE"));
        AlterTableCommand alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` ENABLE FEATURE \"BATCH_DELETE\"", alterTableCommand.toSql());

        ops.clear();
        ops.add(new EnableFeatureOp("UPDATE_FLEXIBLE_COLUMNS"));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` ENABLE FEATURE \"UPDATE_FLEXIBLE_COLUMNS\"",
                alterTableCommand.toSql());

        ops.clear();
        Map<String, String> properties = new HashMap<>();
        properties.put("function_column.sequence_type", "int");
        ops.add(new EnableFeatureOp("SEQUENCE_LOAD", properties));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals(
                "ALTER TABLE `internal`.`db`.`test` ENABLE FEATURE \"SEQUENCE_LOAD\" WITH PROPERTIES (\"function_column.sequence_type\" = \"int\")",
                alterTableCommand.toSql());

        ops.clear();
        properties.clear();
        properties.put("function_column.ttl_col", "event_time");
        properties.put("function_column.ttl", "1 day");
        EnableFeatureOp rowTtl = new EnableFeatureOp("ROW_TTL", properties);
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> rowTtl.validate(null));
        Assertions.assertEquals("unknown feature name: ROW_TTL", exception.getDetailMessage());
    }

    @Test
    void testRejectAlterRowTtlProperties() {
        for (String property : new String[] {
                "function_column.enable_row_ttl", "function_column.ttl_col",
                "function_column.ttl_time_zone"}) {
            Map<String, String> properties = new HashMap<>();
            properties.put(property, property.equals("function_column.enable_row_ttl") ? "true" : "event_time");
            ModifyTablePropertiesOp modifyRowTtl = new ModifyTablePropertiesOp(properties);
            AnalysisException propertyException = Assertions.assertThrows(AnalysisException.class,
                    () -> modifyRowTtl.validate(null));
            Assertions.assertEquals("TTL properties can only be specified when creating a table",
                    propertyException.getDetailMessage());
        }
    }

    @Test
    void testAlterRowTtlDuration() {
        Map<String, String> properties = new HashMap<>();
        properties.put("function_column.ttl", "2 day");
        Assertions.assertDoesNotThrow(() -> new ModifyTablePropertiesOp(properties).validate(null));
        properties.put("function_column.ttl", "-1");
        Assertions.assertThrows(AnalysisException.class,
                () -> new ModifyTablePropertiesOp(properties).validate(null));
    }

    @Test
    void testAddPartitionFieldOp() {
        List<AlterTableOp> ops = new ArrayList<>();
        ops.add(new AddPartitionFieldOp("bucket", 16, "id", null));
        AlterTableCommand alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` ADD PARTITION KEY bucket(16, id)", alterTableCommand.toSql());

        ops.clear();
        ops.add(new AddPartitionFieldOp("year", null, "ts", null));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` ADD PARTITION KEY year(ts)",
                alterTableCommand.toSql());

        ops.clear();
        ops.add(new AddPartitionFieldOp(null, null, "category", null));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` ADD PARTITION KEY category", alterTableCommand.toSql());

        // Test with custom partition field name
        ops.clear();
        ops.add(new AddPartitionFieldOp("day", null, "ts", "ts_day"));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` ADD PARTITION KEY day(ts) AS ts_day",
                alterTableCommand.toSql());
    }

    @Test
    void testDropPartitionFieldOp() {
        List<AlterTableOp> ops = new ArrayList<>();
        ops.add(new DropPartitionFieldOp("id_bucket_16"));
        AlterTableCommand alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` DROP PARTITION KEY id_bucket_16",
                alterTableCommand.toSql());

        ops.clear();
        ops.add(new DropPartitionFieldOp("ts_year"));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` DROP PARTITION KEY ts_year",
                alterTableCommand.toSql());

        ops.clear();
        ops.add(new DropPartitionFieldOp("category"));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` DROP PARTITION KEY category", alterTableCommand.toSql());
    }

    @Test
    void testMultiplePartitionFieldOps() {
        List<AlterTableOp> ops = new ArrayList<>();
        ops.add(new AddPartitionFieldOp("day", null, "ts", null));
        ops.add(new AddPartitionFieldOp("bucket", 8, "id", null));
        AlterTableCommand alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        String sql = alterTableCommand.toSql();
        Assertions.assertTrue(sql.contains("ADD PARTITION KEY day(ts)"));
        Assertions.assertTrue(sql.contains("ADD PARTITION KEY bucket(8, id)"));
    }

    @Test
    void testReplacePartitionFieldOp() {
        List<AlterTableOp> ops = new ArrayList<>();
        ops.add(new ReplacePartitionFieldOp("ts_year", null, null, null,
                "month", null, "ts", null));
        AlterTableCommand alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` REPLACE PARTITION KEY ts_year WITH month(ts)",
                alterTableCommand.toSql());

        ops.clear();
        ops.add(new ReplacePartitionFieldOp("id_bucket_10", null, null, null,
                "bucket", 16, "id", null));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals(
                "ALTER TABLE `internal`.`db`.`test` REPLACE PARTITION KEY id_bucket_10 WITH bucket(16, id)",
                alterTableCommand.toSql());

        ops.clear();
        ops.add(new ReplacePartitionFieldOp("category", null, null, null,
                "bucket", 8, "id", null));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals("ALTER TABLE `internal`.`db`.`test` REPLACE PARTITION KEY category WITH bucket(8, id)",
                alterTableCommand.toSql());

        // Test with custom partition field name
        ops.clear();
        ops.add(new ReplacePartitionFieldOp("ts_year", null, null, null,
                "day", null, "ts", "day_of_ts"));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals(
                "ALTER TABLE `internal`.`db`.`test` REPLACE PARTITION KEY ts_year WITH day(ts) AS day_of_ts",
                alterTableCommand.toSql());

        // Test with old partition expression
        ops.clear();
        ops.add(new ReplacePartitionFieldOp(null, "bucket", 16, "id",
                "truncate", 5, "code", "code_trunc"));
        alterTableCommand = new AlterTableCommand(new TableNameInfo("db", "test"), ops);
        Assertions.assertEquals(
                "ALTER TABLE `internal`.`db`.`test` REPLACE PARTITION KEY bucket(16, id) WITH truncate(5, code) AS code_trunc",
                alterTableCommand.toSql());
    }

    @Test
    void testExternalColumnCommentRequiresNestedSchemaChangeSupport() throws AnalysisException {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.getType()).thenReturn(TableIf.TableType.PLUGIN_EXTERNAL_TABLE);
        Mockito.when(table.getName()).thenReturn("t");
        List<AlterTableOp> comment = parseAlter("ALTER TABLE t MODIFY COLUMN c COMMENT 'new comment'").getOps();

        AlterTableCommand.checkExternalTableOperations(table, parseAlter("ALTER TABLE t DROP COLUMN c").getOps());
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> AlterTableCommand.checkExternalTableOperations(table, comment));
        Assertions.assertTrue(error.getMessage().contains("do not support MODIFY_COLUMN_COMMENT clause now"));

        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        AlterTableCommand.checkExternalTableOperations(table, comment);
    }

    @Test
    void testExternalColumnValidationErrorOrder() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        List<AlterTableOp> ops = parseAlter(
                "ALTER TABLE t DROP COLUMN s.c, ADD COLUMN (c1 INT NULL, c2 INT AS (id + 1) NULL)").getOps();

        AnalysisException generated = Assertions.assertThrows(AnalysisException.class,
                () -> AlterTableCommand.checkColumnOperationsSupported(table, ops));
        Assertions.assertTrue(generated.getMessage().contains("Generated columns are not supported for external"));

        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        AnalysisException compound = Assertions.assertThrows(AnalysisException.class,
                () -> AlterTableCommand.checkColumnOperationsSupported(table, ops));
        Assertions.assertTrue(compound.getMessage().contains("Multiple Iceberg ALTER clauses are not supported"));
    }

    @Test
    void testRejectNestedColumnPathForNonIcebergTable() {
        TableIf table = Mockito.mock(TableIf.class);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN s.c STRING NULL",
                "ALTER TABLE t MODIFY COLUMN s.a BIGINT",
                "ALTER TABLE t MODIFY COLUMN s.a COMMENT 'nested comment'",
                "ALTER TABLE t DROP COLUMN s.c",
                "ALTER TABLE t RENAME COLUMN s.c TO c2")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("Nested column path is only supported for Iceberg tables"));
        }
    }

    @Test
    void testAllowNestedColumnPathForIcebergTable() throws AnalysisException {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        AlterTableCommand.checkColumnOperationsSupported(table,
                parseAlter("ALTER TABLE t ADD COLUMN s.c STRING NULL").getOps());
    }

    @Test
    void testRejectRequiredNestedColumnForIcebergTable() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> AlterTableCommand.checkColumnOperationsSupported(table,
                        parseAlter("ALTER TABLE t ADD COLUMN s.required_field INT NOT NULL").getOps()));
        Assertions.assertTrue(exception.getMessage()
                .contains("New nested field 's.required_field' must be nullable"));
    }

    @Test
    void testRejectRollupForIcebergColumnOperations() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN c STRING NULL TO r1",
                "ALTER TABLE t ADD COLUMN s.c STRING NULL TO r1",
                "ALTER TABLE t ADD COLUMN (c1 STRING NULL, c2 INT NULL) IN r1",
                "ALTER TABLE t DROP COLUMN c FROM r1",
                "ALTER TABLE t DROP COLUMN s.c FROM r1",
                "ALTER TABLE t MODIFY COLUMN c STRING FROM r1",
                "ALTER TABLE t MODIFY COLUMN s.c STRING FROM r1",
                "ALTER TABLE t ORDER BY (c1, c2) FROM r1")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("Rollup is not supported for Iceberg column operations"));
        }
    }

    @Test
    void testRejectPropertiesForIcebergColumnOperations() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN c STRING NULL PROPERTIES ('k' = 'v')",
                "ALTER TABLE t ADD COLUMN s.c STRING NULL PROPERTIES ('k' = 'v')",
                "ALTER TABLE t ADD COLUMN (c1 STRING NULL, c2 INT NULL) PROPERTIES ('k' = 'v')",
                "ALTER TABLE t DROP COLUMN c PROPERTIES ('k' = 'v')",
                "ALTER TABLE t DROP COLUMN s.c PROPERTIES ('k' = 'v')",
                "ALTER TABLE t MODIFY COLUMN c STRING PROPERTIES ('k' = 'v')",
                "ALTER TABLE t MODIFY COLUMN s.c STRING PROPERTIES ('k' = 'v')",
                "ALTER TABLE t ORDER BY (c1, c2) PROPERTIES ('k' = 'v')")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("PROPERTIES are not supported for Iceberg column operations"));
        }
    }

    @Test
    void testRejectKeyForIcebergAddAndModify() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN c INT KEY NULL",
                "ALTER TABLE t ADD COLUMN s.c INT KEY NULL",
                "ALTER TABLE t ADD COLUMN (c1 INT KEY NULL, c2 INT NULL)",
                "ALTER TABLE t MODIFY COLUMN c BIGINT KEY",
                "ALTER TABLE t MODIFY COLUMN s.c BIGINT KEY")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("KEY is not supported for Iceberg ADD/MODIFY COLUMN"));
        }
    }

    @Test
    void testRejectGeneratedColumnForIcebergAddAndModify() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN c INT AS (id + 1) NULL",
                "ALTER TABLE t ADD COLUMN s.c INT AS (id + 1) NULL",
                "ALTER TABLE t ADD COLUMN (c1 INT AS (id + 1) NULL, c2 INT NULL)",
                "ALTER TABLE t MODIFY COLUMN c BIGINT AS (id + 1)",
                "ALTER TABLE t MODIFY COLUMN s.c BIGINT AS (id + 1)")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("Generated columns are not supported for Iceberg ADD/MODIFY COLUMN"));
        }
    }

    @Test
    void testRejectGeneratedColumnForPluginDrivenExternalTable() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(false);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN c INT AS (id + 1) NULL",
                "ALTER TABLE t ADD COLUMN (c1 INT AS (id + 1) NULL, c2 INT NULL)",
                "ALTER TABLE t MODIFY COLUMN c BIGINT AS (id + 1)")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("Generated columns are not supported for external ADD/MODIFY COLUMN"));
        }
    }

    @Test
    void testRejectUnsupportedDefaultChangesForIcebergTable() throws AnalysisException {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        for (String sql : Arrays.asList(
                "ALTER TABLE t MODIFY COLUMN c BIGINT DEFAULT 7",
                "ALTER TABLE t MODIFY COLUMN c BIGINT DEFAULT NULL",
                "ALTER TABLE t MODIFY COLUMN ts DATETIME DEFAULT CURRENT_TIMESTAMP "
                        + "ON UPDATE CURRENT_TIMESTAMP")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("Modifying default values is not supported for Iceberg columns"));
        }

        org.apache.doris.nereids.exceptions.AnalysisException complexDefaultException = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(
                        "ALTER TABLE t MODIFY COLUMN st STRUCT<v: INT> DEFAULT 'x'").getOps()));
        Assertions.assertTrue(complexDefaultException.getMessage()
                .contains("Struct type column default value just support null"));

        AnalysisException onUpdateException = Assertions.assertThrows(AnalysisException.class,
                () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(
                        "ALTER TABLE t ADD COLUMN ts DATETIME NULL DEFAULT CURRENT_TIMESTAMP "
                                + "ON UPDATE CURRENT_TIMESTAMP").getOps()));
        Assertions.assertTrue(onUpdateException.getMessage()
                .contains("ON UPDATE is not supported for Iceberg ADD COLUMN"));

        AlterTableCommand.checkColumnOperationsSupported(table,
                parseAlter("ALTER TABLE t ADD COLUMN c BIGINT NULL DEFAULT 7").getOps());
    }

    @Test
    void testRejectCompoundIcebergColumnOperations() throws AnalysisException {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        for (String sql : Arrays.asList(
                "ALTER TABLE t ADD COLUMN s.good INT NULL, DROP COLUMN m.value.x",
                "ALTER TABLE t MODIFY COLUMN c COMMENT 'new comment', ADD COLUMN d INT NULL",
                "ALTER TABLE t ADD COLUMN c INT NULL, DROP COLUMN d",
                "ALTER TABLE t RENAME COLUMN c TO c2, RENAME COLUMN d TO d2",
                "ALTER TABLE t MODIFY COLUMN c COMMENT 'c', MODIFY COLUMN d COMMENT 'd'",
                "ALTER TABLE t ORDER BY (c, d), ORDER BY (d, c)")) {
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> AlterTableCommand.checkColumnOperationsSupported(table, parseAlter(sql).getOps()));
            Assertions.assertTrue(exception.getMessage()
                    .contains("Multiple Iceberg ALTER clauses are not supported"));
        }

        AlterTableCommand.checkColumnOperationsSupported(table,
                parseAlter("ALTER TABLE t ADD COLUMN (c1 INT NULL, c2 BIGINT NULL)").getOps());
    }

    @Test
    void testPreserveEmptyAddColumnsValidationForIcebergTable() throws AnalysisException {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        AddColumnsOp addColumnsOp = new AddColumnsOp(null, null, new HashMap<>());

        AlterTableCommand.checkColumnOperationsSupported(table, Arrays.asList(addColumnsOp));
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> addColumnsOp.validate(null));
        Assertions.assertTrue(exception.getMessage().contains("Columns is empty in add columns clause"));
    }

    @Test
    void testModifyColumnTracksExplicitNullability() {
        ModifyColumnOp omitted = (ModifyColumnOp) parseAlter(
                "ALTER TABLE t MODIFY COLUMN s.a BIGINT").getOps().get(0);
        ModifyColumnOp nullable = (ModifyColumnOp) parseAlter(
                "ALTER TABLE t MODIFY COLUMN s.a BIGINT NULL").getOps().get(0);
        ModifyColumnOp notNullable = (ModifyColumnOp) parseAlter(
                "ALTER TABLE t MODIFY COLUMN s.a BIGINT NOT NULL").getOps().get(0);

        Assertions.assertFalse(omitted.getColumnDef()
                .translateToCatalogStyleForSchemaChange().isNullableSpecified());
        Assertions.assertTrue(nullable.getColumnDef()
                .translateToCatalogStyleForSchemaChange().isNullableSpecified());
        Assertions.assertTrue(notNullable.getColumnDef()
                .translateToCatalogStyleForSchemaChange().isNullableSpecified());
    }

    @Test
    void testNestedIcebergColumnNamesBypassTopLevelSystemPrefixes() throws Exception {
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        Mockito.when(table.supportsNestedColumnSchemaChange()).thenReturn(true);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalogMgr.getCatalogOrDdlException("iceberg")).thenReturn(catalog);
        Mockito.when(catalog.getDbOrDdlException("db")).thenReturn(database);
        Mockito.when(database.getTableOrDdlException("t")).thenReturn(table);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            for (String sql : Arrays.asList(
                    "ALTER TABLE t ADD COLUMN s.__DORIS_metric INT NULL",
                    "ALTER TABLE t ADD COLUMN s.__doris_shadow_metric INT NULL",
                    "ALTER TABLE t MODIFY COLUMN s.__DORIS_metric BIGINT",
                    "ALTER TABLE t MODIFY COLUMN s.__doris_shadow_metric BIGINT",
                    "ALTER TABLE t RENAME COLUMN s.__DORIS_metric TO metric",
                    "ALTER TABLE t RENAME COLUMN s.metric TO __doris_shadow_metric",
                    "ALTER TABLE t ADD COLUMN s._row_id BIGINT NULL",
                    "ALTER TABLE t MODIFY COLUMN s._row_id BIGINT",
                    "ALTER TABLE t RENAME COLUMN s.metric TO _last_updated_sequence_number",
                    "ALTER TABLE t DROP COLUMN s.__DORIS_metric")) {
                validateIcebergAlter(sql, table);
            }

            for (String sql : Arrays.asList(
                    "ALTER TABLE t ADD COLUMN __DORIS_metric INT NULL",
                    "ALTER TABLE t ADD COLUMN __doris_shadow_metric INT NULL",
                    "ALTER TABLE t MODIFY COLUMN __DORIS_metric BIGINT")) {
                org.apache.doris.nereids.exceptions.AnalysisException exception = Assertions.assertThrows(
                        org.apache.doris.nereids.exceptions.AnalysisException.class,
                        () -> validateIcebergAlter(sql, table));
                Assertions.assertTrue(exception.getMessage().contains("Incorrect column name"));
            }

            AnalysisException renameException = Assertions.assertThrows(AnalysisException.class,
                    () -> validateIcebergAlter(
                            "ALTER TABLE t RENAME COLUMN metric TO __DORIS_metric", table));
            Assertions.assertTrue(renameException.getMessage().contains("Incorrect column name"));
            AnalysisException dropException = Assertions.assertThrows(AnalysisException.class,
                    () -> validateIcebergAlter("ALTER TABLE t DROP COLUMN __DORIS_metric", table));
            Assertions.assertTrue(dropException.getMessage().contains("Do not support drop hidden column"));
        }
    }

    private void validateIcebergAlter(String sql, PluginDrivenMvccExternalTable table) throws Exception {
        AlterTableCommand command = parseAlter(sql);
        AlterTableCommand.checkColumnOperationsSupported(table, command.getOps());
        for (AlterTableOp op : command.getOps()) {
            op.setTableName(new TableNameInfo("iceberg", "db", "t"));
            op.validate(null);
        }
    }

    private AlterTableCommand parseAlter(String sql) {
        Plan plan = parser.parseSingle(sql);
        Assertions.assertInstanceOf(AlterTableCommand.class, plan);
        return (AlterTableCommand) plan;
    }
}
