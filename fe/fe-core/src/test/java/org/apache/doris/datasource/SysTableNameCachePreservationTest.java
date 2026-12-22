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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.datasource.log.InitCatalogLog;
import org.apache.doris.datasource.metacache.NameCacheValue;
import org.apache.doris.datasource.systable.NativeSysTable;
import org.apache.doris.datasource.systable.SysTable;
import org.apache.doris.datasource.test.TestExternalCatalog;
import org.apache.doris.datasource.test.TestExternalDatabase;
import org.apache.doris.datasource.test.TestExternalTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.DescribeCommand;
import org.apache.doris.nereids.trees.plans.commands.ShowCreateTableCommand;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that querying external system tables (e.g. {@code tbl$partitions}, {@code tbl$snapshots})
 * through {@link RelationUtil}, {@link DescribeCommand}, and {@link ShowCreateTableCommand} does not
 * invalidate {@link ExternalDatabase}'s cached {@code tableNames} snapshot or trigger redundant
 * remote {@code listTableNames()} calls.
 */
public class SysTableNameCachePreservationTest {
    private boolean originalNameMissRefresh;
    private long originalCacheExpireSeconds;
    private ExecutorService refreshExecutor;
    private ExternalMetaCacheMgr extMetaCacheMgr;

    @BeforeEach
    public void setUp() {
        originalNameMissRefresh = Config.enable_external_meta_cache_name_miss_refresh;
        originalCacheExpireSeconds = Config.external_cache_expire_time_seconds_after_access;
        Config.enable_external_meta_cache_name_miss_refresh = true;
        SysTableCatalogProvider.reset();
        refreshExecutor = Executors.newSingleThreadExecutor();
        extMetaCacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.when(extMetaCacheMgr.commonRefreshExecutor()).thenReturn(refreshExecutor);
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        SysTableCatalogProvider.reset();
        Config.enable_external_meta_cache_name_miss_refresh = originalNameMissRefresh;
        Config.external_cache_expire_time_seconds_after_access = originalCacheExpireSeconds;
        if (refreshExecutor != null) {
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testSysTableQueriesPreserveHotTableNamesSnapshotAcrossModes() throws Exception {
        for (int mode : new int[] {0, 1, 2}) {
            SysTableCatalogProvider.reset();
            String remoteBase = mode == 0 ? "tbl_base" : "TblBase";
            String remoteDollarBase = mode == 0 ? "tbl$part_src" : "Tbl$PartSrc";
            String lookupBase = mode == 0 ? "tbl_base" : "tblbase";
            String lookupDollarBase = mode == 0 ? "tbl$part_src" : "tbl$partsrc";

            SysTableCatalogProvider.putTable("db1", remoteBase);
            SysTableCatalogProvider.putTable("db1", remoteDollarBase);

            TestEnvFixture fixture = new TestEnvFixture(mode, true);
            try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
                fixture.bindContext();

                // Warm the tableNames snapshot with a regular table lookup.
                Assertions.assertNotNull(fixture.db.getTableNullable(lookupBase));
                Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount(), "mode=" + mode);
                NameCacheValue initialSnapshot = fixture.db.getCachedTableNamesForTest();
                Assertions.assertNotNull(initialSnapshot, "mode=" + mode);

                // 1. Repeated SELECT resolution via RelationUtil.getDbAndTable.
                for (int i = 0; i < 3; i++) {
                    Pair<DatabaseIf<?>, TableIf> resolved = RelationUtil.getDbAndTable(
                            ImmutableList.of(fixture.catalog.getName(), "db1", lookupBase + "$partitions"),
                            fixture.env,
                            Optional.empty());
                    Assertions.assertEquals(remoteBase, ((ExternalTable) resolved.second).getRemoteName(),
                            "mode=" + mode);
                    Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount(),
                            "RelationUtil $partitions must not reload tableNames, mode=" + mode);
                    Assertions.assertSame(initialSnapshot, fixture.db.getCachedTableNamesForTest(),
                            "RelationUtil $partitions must keep cached tableNames snapshot, mode=" + mode);
                }

                // Multi-dollar base table name with $partitions suffix.
                Pair<DatabaseIf<?>, TableIf> dollarResolved = RelationUtil.getDbAndTable(
                        ImmutableList.of(fixture.catalog.getName(), "db1", lookupDollarBase + "$partitions"),
                        fixture.env,
                        Optional.empty());
                Assertions.assertEquals(remoteDollarBase, ((ExternalTable) dollarResolved.second).getRemoteName(),
                        "mode=" + mode);
                Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount(), "mode=" + mode);
                Assertions.assertSame(initialSnapshot, fixture.db.getCachedTableNamesForTest(), "mode=" + mode);

                // 2. DESCRIBE ctl.db.tbl$partitions.
                DescribeCommand describeCmd = new DescribeCommand(
                        new TableNameInfo(fixture.catalog.getName(), "db1", lookupBase + "$partitions"),
                        false,
                        null);
                ShowResultSet descResult = describeCmd.doRun(fixture.ctx, null);
                Assertions.assertTrue(descResult.next(), "mode=" + mode);
                Assertions.assertEquals("partition_val", descResult.getString(0), "mode=" + mode);
                Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount(),
                        "DescribeCommand $partitions must not reload tableNames, mode=" + mode);
                Assertions.assertSame(initialSnapshot, fixture.db.getCachedTableNamesForTest(), "mode=" + mode);

                // 3. SHOW CREATE TABLE ctl.db.tbl$snapshots (getMetaData runs both validate and resolveShowCreateTarget).
                ShowCreateTableCommand showCreateCmd = new ShowCreateTableCommand(
                        new TableNameInfo(fixture.catalog.getName(), "db1", lookupBase + "$snapshots"),
                        false);
                showCreateCmd.getMetaData(fixture.ctx);
                Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount(),
                        "ShowCreateTableCommand $snapshots must not reload tableNames, mode=" + mode);
                Assertions.assertSame(initialSnapshot, fixture.db.getCachedTableNamesForTest(), "mode=" + mode);
            }
        }
    }

    @Test
    public void testColdDatabaseSysTableLookupLoadsTableNamesOnlyOnce() {
        SysTableCatalogProvider.putTable("db1", "tbl_cold");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNull(fixture.db.getCachedTableNamesForTest());
            Pair<DatabaseIf<?>, TableIf> first = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_cold$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_cold", first.second.getName());
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());
            NameCacheValue snapshot = fixture.db.getCachedTableNamesForTest();
            Assertions.assertNotNull(snapshot);

            Pair<DatabaseIf<?>, TableIf> second = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_cold$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_cold", second.second.getName());
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());
            Assertions.assertSame(snapshot, fixture.db.getCachedTableNamesForTest());
        }
    }

    @Test
    public void testNewlyCreatedBaseTableSysTableRefreshesOnceThenStaysCached() {
        SysTableCatalogProvider.putTable("db1", "tbl_old");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_old"));
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());

            SysTableCatalogProvider.putTable("db1", "tbl_new");
            Pair<DatabaseIf<?>, TableIf> first = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_new$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_new", first.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());
            NameCacheValue refreshedSnapshot = fixture.db.getCachedTableNamesForTest();
            Assertions.assertNotNull(refreshedSnapshot);

            Pair<DatabaseIf<?>, TableIf> second = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_new$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_new", second.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());
            Assertions.assertSame(refreshedSnapshot, fixture.db.getCachedTableNamesForTest());
        }
    }

    @Test
    public void testLiteralDollarTablesPreservePrecedenceAndMissRefresh() {
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        SysTableCatalogProvider.putTable("db1", "v$session");
        SysTableCatalogProvider.putTable("db1", "tbl_base$partitions");

        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_base"));
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());
            NameCacheValue snapshot = fixture.db.getCachedTableNamesForTest();

            // Existing literal '$' tables resolve directly without reloading tableNames.
            Pair<DatabaseIf<?>, TableIf> literalSession = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "v$session"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("v$session", literalSession.second.getName());
            Pair<DatabaseIf<?>, TableIf> literalShadow = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_base$partitions", literalShadow.second.getName());
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());
            Assertions.assertSame(snapshot, fixture.db.getCachedTableNamesForTest());

            // Newly created literal '$' table with no base table refreshes once and resolves.
            SysTableCatalogProvider.putTable("db1", "new$literal");
            Pair<DatabaseIf<?>, TableIf> newLiteral = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "new$literal"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("new$literal", newLiteral.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());

            // Newly created literal '$' table sharing prefix with an existing base table refreshes once and resolves.
            SysTableCatalogProvider.putTable("db1", "tbl_base$2026");
            Pair<DatabaseIf<?>, TableIf> newPrefixedLiteral = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$2026"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_base$2026", newPrefixedLiteral.second.getName());
            Assertions.assertEquals(3, fixture.catalog.getListTableNamesCount());
        }
    }

    @Test
    public void testMissingBaseSysTableRefreshesAtMostOnceAndThrowsExpectedError() {
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_base"));
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());

            AnalysisException ex = Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "missing_tbl$partitions"),
                    fixture.env,
                    Optional.empty()));
            Assertions.assertTrue(ex.getMessage().contains("Table [missing_tbl$partitions] does not exist"));
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount(),
                    "Missing base$sys_table should refresh tableNames at most once, not twice");
        }
    }

    @Test
    public void testInvalidSysTableSuffixThrowsExpectedErrors() {
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_base"));
            AnalysisException relEx = Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$bogus"),
                    fixture.env,
                    Optional.empty()));
            Assertions.assertTrue(relEx.getMessage().contains("Unknown sys table 'tbl_base$bogus'"));

            DescribeCommand descCmd = new DescribeCommand(
                    new TableNameInfo(fixture.catalog.getName(), "db1", "tbl_base$bogus"),
                    false,
                    null);
            org.apache.doris.common.AnalysisException descEx = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class,
                    () -> descCmd.doRun(fixture.ctx, null));
            Assertions.assertTrue(descEx.getMessage().contains("sys table not found: bogus"));

            ShowCreateTableCommand showCmd = new ShowCreateTableCommand(
                    new TableNameInfo(fixture.catalog.getName(), "db1", "tbl_base$bogus"),
                    false);
            org.apache.doris.common.AnalysisException showEx = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class,
                    () -> showCmd.getMetaData(fixture.ctx));
            Assertions.assertTrue(showEx.getMessage().contains("sys table not found: bogus"));
        }
    }

    @Test
    public void testDescribePlainTableRejectsUnauthorizedUserBeforeRemoteTableLookup() {
        SysTableCatalogProvider.putTable("db1", "secret_plain");
        TestEnvFixture fixture = new TestEnvFixture(0, false);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            DescribeCommand descCmd = new DescribeCommand(
                    new TableNameInfo(fixture.catalog.getName(), "db1", "secret_plain"),
                    false,
                    null);
            org.apache.doris.common.AnalysisException ex = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class,
                    () -> descCmd.doRun(fixture.ctx, null));
            Assertions.assertTrue(ex.getMessage().contains("command denied")
                    || ex.getMessage().contains("Access denied"));
            Assertions.assertEquals(0, fixture.catalog.getListTableNamesCount(),
                    "Unauthorized plain DESC must not enumerate remote table names before privilege check");
        }
    }

    @Test
    public void testColdMissingAndInvalidSuffixLoadTableNamesOnlyOnce() {
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        TestEnvFixture missingFixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = missingFixture.mockStaticEnv()) {
            missingFixture.bindContext();
            Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(missingFixture.catalog.getName(), "db1", "missing_tbl$partitions"),
                    missingFixture.env,
                    Optional.empty()));
            Assertions.assertEquals(1, missingFixture.catalog.getListTableNamesCount(),
                    "Cold missing_tbl$partitions must load tableNames only once");
        }

        TestEnvFixture bogusFixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = bogusFixture.mockStaticEnv()) {
            bogusFixture.bindContext();
            Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(bogusFixture.catalog.getName(), "db1", "tbl_base$bogus"),
                    bogusFixture.env,
                    Optional.empty()));
            Assertions.assertEquals(1, bogusFixture.catalog.getListTableNamesCount(),
                    "Cold tbl_base$bogus must load tableNames only once");
        }
    }

    @Test
    public void testConnectorExceptionOnRefreshDoesNotRetryRemoteListTableNames() {
        SysTableCatalogProvider.putTable("db1", "tbl_old");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();
            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_old"));
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());

            fixture.catalog.setFailureOnNextList(new DorisConnectorException("remote metastore unavailable"));
            Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "missing_tbl$partitions"),
                    fixture.env,
                    Optional.empty()));
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount(),
                    "Failing hot-miss refresh must not trigger a second failing listTableNames RPC");
        }
    }

    @Test
    public void testCacheBypassSessionDoesNotAddExtraRemoteCalls() {
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        fixture.catalog.setBypassTableNameCache(true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();
            Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "missing_tbl$partitions"),
                    fixture.env,
                    Optional.empty()));
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount(),
                    "Cache-bypass missing_tbl$partitions must not exceed 2 live listTableNames calls");
        }
    }

    @Test
    public void testWarmObjectsWithResetNamesCachePreservesLiteralDollarPrecedence() {
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        SysTableCatalogProvider.putTable("db1", "tbl_base$2026");
        SysTableCatalogProvider.putTable("db1", "tbl_base$partitions");
        SysTableCatalogProvider.putTable("db1", "tbl_sys_only");

        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_base"));
            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_sys_only"));
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());

            // Simulate tableNames reset/expiry while object cache retains base tables.
            fixture.db.resetMetaCacheNames();
            Assertions.assertNull(fixture.db.getCachedTableNamesForTest());

            Pair<DatabaseIf<?>, TableIf> literal2026 = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$2026"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_base$2026", literal2026.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());

            Pair<DatabaseIf<?>, TableIf> literalShadow = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_base$partitions", literalShadow.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());

            Pair<DatabaseIf<?>, TableIf> sysOnly = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_sys_only$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_sys_only", sysOnly.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());
        }
    }

    @Test
    public void testDisabledMetaCacheStillResolvesLiteralDollarAndSysTables() {
        Config.external_cache_expire_time_seconds_after_access = 0;
        SysTableCatalogProvider.putTable("db1", "v$session");
        SysTableCatalogProvider.putTable("db1", "tbl_base");
        SysTableCatalogProvider.putTable("db1", "tbl_base$2026");
        SysTableCatalogProvider.putTable("db1", "tbl_base$partitions");
        SysTableCatalogProvider.putTable("db1", "tbl_sys_only");

        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertEquals("v$session", RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "v$session"),
                    fixture.env, Optional.empty()).second.getName());
            Assertions.assertEquals("tbl_base$2026", RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$2026"),
                    fixture.env, Optional.empty()).second.getName());
            Assertions.assertEquals("tbl_base$partitions", RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_base$partitions"),
                    fixture.env, Optional.empty()).second.getName());
            Assertions.assertEquals("tbl_sys_only", RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_sys_only$partitions"),
                    fixture.env, Optional.empty()).second.getName());
        }
    }

    @Test
    public void testNewlyCreatedBaseWithLiteralOrInvalidSuffixRefreshesOnlyOnce() {
        SysTableCatalogProvider.putTable("db1", "tbl_old");
        TestEnvFixture fixture = new TestEnvFixture(0, true);
        try (MockedStatic<Env> mockedEnv = fixture.mockStaticEnv()) {
            fixture.bindContext();

            Assertions.assertNotNull(fixture.db.getTableNullable("tbl_old"));
            Assertions.assertEquals(1, fixture.catalog.getListTableNamesCount());

            // Newly created base + literal shadow table: single refresh must give literal table precedence.
            SysTableCatalogProvider.putTable("db1", "tbl_new");
            SysTableCatalogProvider.putTable("db1", "tbl_new$partitions");
            Pair<DatabaseIf<?>, TableIf> literalNew = RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_new$partitions"),
                    fixture.env,
                    Optional.empty());
            Assertions.assertEquals("tbl_new$partitions", literalNew.second.getName());
            Assertions.assertEquals(2, fixture.catalog.getListTableNamesCount());

            // Newly created base + invalid sys-table suffix: must refresh only once, not twice.
            SysTableCatalogProvider.putTable("db1", "tbl_new2");
            AnalysisException ex = Assertions.assertThrows(AnalysisException.class, () -> RelationUtil.getDbAndTable(
                    ImmutableList.of(fixture.catalog.getName(), "db1", "tbl_new2$bogus"),
                    fixture.env,
                    Optional.empty()));
            Assertions.assertTrue(ex.getMessage().contains("Unknown sys table 'tbl_new2$bogus'"));
            Assertions.assertEquals(3, fixture.catalog.getListTableNamesCount(),
                    "Invalid suffix on newly created base must refresh tableNames only once");
        }
    }

    private final class TestEnvFixture {
        final CountingSysTableCatalog catalog;
        final SysTableTestDatabase db;
        final Env env;
        ConnectContext ctx;

        TestEnvFixture(int lowerCaseMode, boolean allowShowPriv) {
            this.catalog = new CountingSysTableCatalog(lowerCaseMode);
            this.db = new SysTableTestDatabase(
                    catalog, Util.genIdByName(catalog.getName(), "db1"), "db1", "db1");
            this.env = Mockito.mock(Env.class);
            InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
            Mockito.when(internalCatalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            AccessControllerManager accessMgr = Mockito.mock(AccessControllerManager.class);
            Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
            Mockito.when(env.getExtMetaCacheMgr()).thenReturn(extMetaCacheMgr);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(env.getAccessManager()).thenReturn(accessMgr);
            Mockito.when(catalogMgr.getCatalog(catalog.getName())).thenReturn(catalog);
            try {
                Mockito.when(catalogMgr.getCatalogOrAnalysisException(catalog.getName())).thenReturn(catalog);
            } catch (org.apache.doris.common.AnalysisException e) {
                throw new RuntimeException(e);
            }
            Mockito.when(accessMgr.checkTblPriv(
                    Mockito.any(ConnectContext.class),
                    Mockito.eq(catalog.getName()),
                    Mockito.eq("db1"),
                    Mockito.anyString(),
                    Mockito.eq(PrivPredicate.SHOW))).thenReturn(allowShowPriv);
        }

        MockedStatic<Env> mockStaticEnv() {
            MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            catalog.setInitializedForTest(true);
            db.setInitializedForTest(true);
            catalog.addDatabaseForTest(db);
            return mockedEnv;
        }

        void bindContext() {
            this.ctx = new ConnectContext();
            this.ctx.setEnv(env);
            this.ctx.setThreadLocalInfo();
        }
    }

    public static class SysTableCatalogProvider implements TestExternalCatalog.TestCatalogProvider {
        private static final Map<String, Map<String, List<Column>>> MOCKED_META = new HashMap<>();

        static void reset() {
            MOCKED_META.clear();
        }

        static void putTable(String remoteDbName, String remoteTableName) {
            MOCKED_META.computeIfAbsent(remoteDbName, ignored -> Maps.newHashMap())
                    .put(remoteTableName, Lists.newArrayList(new Column("k1", PrimitiveType.INT)));
        }

        @Override
        public Map<String, Map<String, List<Column>>> getMetadata() {
            return MOCKED_META;
        }
    }

    private static class CountingSysTableCatalog extends TestExternalCatalog {
        private final AtomicInteger listTableNamesCount = new AtomicInteger();
        private volatile boolean bypassTableNameCache = false;
        private volatile RuntimeException listFailure = null;

        CountingSysTableCatalog(int mode) {
            super(1200L + mode, "sys_tbl_cache_ctl_" + mode, "", buildProps(mode), "");
        }

        void setBypassTableNameCache(boolean bypass) {
            this.bypassTableNameCache = bypass;
        }

        void setFailureOnNextList(RuntimeException failure) {
            this.listFailure = failure;
        }

        @Override
        protected boolean shouldBypassTableNameCache(SessionContext sessionContext) {
            return bypassTableNameCache;
        }

        @Override
        protected ExternalDatabase<? extends ExternalTable> buildDbForInit(
                String remoteDbName, String localDbName, long dbId, InitCatalogLog.Type logType, boolean checkExists) {
            String resolvedLocal = localDbName != null ? localDbName : remoteDbName;
            String resolvedRemote = remoteDbName != null ? remoteDbName : localDbName;
            SysTableTestDatabase created = new SysTableTestDatabase(this, dbId, resolvedLocal, resolvedRemote);
            created.setInitializedForTest(true);
            return created;
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext ctx, String dbName) {
            listTableNamesCount.incrementAndGet();
            if (listFailure != null) {
                throw listFailure;
            }
            return Lists.newArrayList(
                    SysTableCatalogProvider.MOCKED_META.getOrDefault(dbName, Collections.emptyMap()).keySet());
        }

        int getListTableNamesCount() {
            return listTableNamesCount.get();
        }

        private static Map<String, String> buildProps(int mode) {
            Map<String, String> props = Maps.newHashMap();
            props.put("catalog_provider.class", SysTableCatalogProvider.class.getName());
            props.put(ExternalCatalog.LOWER_CASE_TABLE_NAMES, String.valueOf(mode));
            return props;
        }
    }

    private static class SysTableTestDatabase extends TestExternalDatabase {
        SysTableTestDatabase(ExternalCatalog extCatalog, long id, String name, String remoteName) {
            super(extCatalog, id, name, remoteName);
        }

        @Override
        public TestExternalTable buildTableInternal(String remoteTableName, String localTableName, long tblId,
                ExternalCatalog catalog, ExternalDatabase db) {
            return new SysTableCapableTestTable(tblId, localTableName, remoteTableName, catalog, db);
        }
    }

    private static class SysTableCapableTestTable extends TestExternalTable {
        private final Map<String, SysTable> supportedSysTables;

        SysTableCapableTestTable(long id, String name, String remoteName, ExternalCatalog catalog, ExternalDatabase db) {
            super(id, name, remoteName, (TestExternalCatalog) catalog, (TestExternalDatabase) db);
            this.supportedSysTables = ImmutableMap.of(
                    "partitions", new TestNativeSysTable("partitions"),
                    "snapshots", new TestNativeSysTable("snapshots"));
        }

        @Override
        public Map<String, SysTable> getSupportedSysTables() {
            return supportedSysTables;
        }

        @Override
        public List<Column> getBaseSchema() {
            return Lists.newArrayList(new Column("k1", PrimitiveType.INT));
        }
    }

    private static class TestNativeSysTable extends NativeSysTable {
        TestNativeSysTable(String sysTableName) {
            super(sysTableName);
        }

        @Override
        public ExternalTable createSysExternalTable(ExternalTable sourceTable) {
            ExternalTable sysTable = Mockito.mock(ExternalTable.class);
            Mockito.when(sysTable.getName()).thenReturn(sourceTable.getName() + getSuffix());
            Mockito.when(sysTable.getBaseSchema())
                    .thenReturn(Lists.newArrayList(new Column("partition_val", PrimitiveType.STRING)));
            return sysTable;
        }
    }
}
