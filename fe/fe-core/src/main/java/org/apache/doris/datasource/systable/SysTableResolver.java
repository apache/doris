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

package org.apache.doris.datasource.systable;

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.metacache.NameCacheValue;
import org.apache.doris.info.TableValuedFunctionRefInfo;
import org.apache.doris.nereids.trees.expressions.functions.table.TableValuedFunction;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

import java.util.Optional;

/**
 * Central resolver for external system tables.
 *
 * <p>Provides a single place to resolve system table types and build the
 * execution artifacts needed by planners or describe commands.
 */
public final class SysTableResolver {

    private SysTableResolver() {
    }

    @FunctionalInterface
    public interface TableLookup<E extends Exception> {
        TableIf lookup(String tableName) throws E;
    }

    public static Optional<SysTable> resolveType(TableIf table, String tableNameWithSysTableName) {
        return table.findSysTable(tableNameWithSysTableName);
    }

    /**
     * Resolve a table name that may refer either to a literal table (including one containing {@code $})
     * or to an external system table ({@code <base>$<sys_table>}), without invalidating a hot
     * table-name cache on routine system-table probes.
     */
    public static <E extends Exception> ResolvedTable resolveTable(
            DatabaseIf<?> db, String tableName, TableLookup<E> requiredLookup) throws E {
        Pair<String, String> nameParts = SysTable.getTableNameWithSysTableName(tableName);
        if (Strings.isNullOrEmpty(nameParts.first) || Strings.isNullOrEmpty(nameParts.second)) {
            return ResolvedTable.literal(requiredLookup.lookup(tableName));
        }
        if (!(db instanceof ExternalDatabase)
                || !((ExternalDatabase<?>) db).shouldUseCachedSnapshotSysTableResolution()) {
            TableIf literal = db.getTableNullable(tableName);
            if (literal != null) {
                return ResolvedTable.literal(literal);
            }
            return ResolvedTable.sysTable(requiredLookup.lookup(nameParts.first));
        }
        ExternalDatabase<?> extDb = (ExternalDatabase<?>) db;
        NameCacheValue snapshotBefore = extDb.peekCachedTableNamesSnapshot();
        TableIf cachedLiteral = extDb.getTableFromSnapshotNullable(tableName, false);
        if (cachedLiteral != null) {
            return ResolvedTable.literal(cachedLiteral);
        }
        TableIf baseTable;
        try {
            baseTable = requiredLookup.lookup(nameParts.first);
        } catch (Exception e) {
            NameCacheValue snapshotAfterFailure = extDb.peekCachedTableNamesSnapshot();
            if (snapshotAfterFailure != null && snapshotAfterFailure != snapshotBefore) {
                TableIf refreshedLiteral = extDb.getTableFromSnapshotNullable(tableName, false);
                if (refreshedLiteral != null) {
                    return ResolvedTable.literal(refreshedLiteral);
                }
            }
            throw e;
        }
        NameCacheValue snapshotAfter = extDb.peekCachedTableNamesSnapshot();
        if (snapshotAfter == null) {
            // Mode 0/1 base lookup hit the warm object cache while tableNames remained cold; load tableNames once.
            TableIf loadedLiteral = extDb.getTableFromSnapshotNullable(tableName, true);
            if (loadedLiteral != null) {
                return ResolvedTable.literal(loadedLiteral);
            }
            return ResolvedTable.sysTable(baseTable);
        }
        if (snapshotAfter != snapshotBefore) {
            // Base lookup loaded or refreshed tableNames; give a literal '$' table in the new snapshot precedence.
            TableIf loadedLiteral = extDb.getTableFromSnapshotNullable(tableName, false);
            if (loadedLiteral != null) {
                return ResolvedTable.literal(loadedLiteral);
            }
            return ResolvedTable.sysTable(baseTable);
        }
        if (resolveType(baseTable, tableName).isPresent()) {
            return ResolvedTable.sysTable(baseTable);
        }
        // Snapshot was warm and unchanged, and suffix is not a valid sys table on baseTable: allow one normal
        // miss-refresh in case a literal '$' table sharing baseTable's prefix was newly created remotely.
        TableIf literal = db.getTableNullable(tableName);
        if (literal != null) {
            return ResolvedTable.literal(literal);
        }
        return ResolvedTable.sysTable(baseTable);
    }

    /**
     * Resolve system table for planning (Nereids). TVF path only needs TableValuedFunction.
     */
    public static Optional<SysTablePlan> resolveForPlan(TableIf table, String ctlName, String dbName,
            String tableNameWithSysTableName) {
        Optional<SysTable> typeOpt = resolveType(table, tableNameWithSysTableName);
        if (!typeOpt.isPresent()) {
            return Optional.empty();
        }
        SysTable type = typeOpt.get();
        if (type instanceof NativeSysTable && table instanceof ExternalTable) {
            ExternalTable sysExternalTable = ((NativeSysTable) type).createSysExternalTable((ExternalTable) table);
            return Optional.of(SysTablePlan.forNative(type, sysExternalTable));
        }
        if (type instanceof TvfSysTable) {
            TableValuedFunction tvf = ((TvfSysTable) type)
                    .createFunction(ctlName, dbName, tableNameWithSysTableName);
            return Optional.of(SysTablePlan.forTvf(type, tvf));
        }
        return Optional.empty();
    }

    /**
     * Resolve system table for DESCRIBE. TVF path needs TableValuedFunctionRefInfo.
     */
    public static Optional<SysTableDescribe> resolveForDescribe(TableIf table, String ctlName, String dbName,
            String tableNameWithSysTableName) {
        Optional<SysTable> typeOpt = resolveType(table, tableNameWithSysTableName);
        if (!typeOpt.isPresent()) {
            return Optional.empty();
        }
        SysTable type = typeOpt.get();
        if (type instanceof NativeSysTable && table instanceof ExternalTable) {
            ExternalTable sysExternalTable = ((NativeSysTable) type).createSysExternalTable((ExternalTable) table);
            return Optional.of(SysTableDescribe.forNative(type, sysExternalTable));
        }
        if (type instanceof TvfSysTable) {
            TableValuedFunctionRefInfo tvfRef = ((TvfSysTable) type)
                    .createFunctionRef(ctlName, dbName, tableNameWithSysTableName);
            return Optional.of(SysTableDescribe.forTvf(type, tvfRef));
        }
        return Optional.empty();
    }

    /**
     * Validate system table existence. For TVF path, ensures the TVF can be created.
     */
    public static boolean validateForQuery(TableIf table, String ctlName, String dbName,
            String tableNameWithSysTableName) {
        Optional<SysTable> typeOpt = resolveType(table, tableNameWithSysTableName);
        if (!typeOpt.isPresent()) {
            return false;
        }
        SysTable type = typeOpt.get();
        if (!type.useNativeTablePath()) {
            if (!(type instanceof TvfSysTable)) {
                return false;
            }
            ((TvfSysTable) type).createFunction(ctlName, dbName, tableNameWithSysTableName);
        }
        return true;
    }

    public static final class ResolvedTable {
        private final TableIf table;
        private final boolean sysTableReference;

        private ResolvedTable(TableIf table, boolean sysTableReference) {
            this.table = Preconditions.checkNotNull(table, "table is null");
            this.sysTableReference = sysTableReference;
        }

        public static ResolvedTable literal(TableIf table) {
            return new ResolvedTable(table, false);
        }

        public static ResolvedTable sysTable(TableIf baseTable) {
            return new ResolvedTable(baseTable, true);
        }

        public TableIf getTable() {
            return table;
        }

        public boolean isSysTableReference() {
            return sysTableReference;
        }
    }

    public static final class SysTablePlan {
        private final SysTable type;
        private final ExternalTable sysExternalTable;
        private final TableValuedFunction tvf;

        private SysTablePlan(SysTable type, ExternalTable sysExternalTable, TableValuedFunction tvf) {
            this.type = type;
            this.sysExternalTable = sysExternalTable;
            this.tvf = tvf;
        }

        public static SysTablePlan forNative(SysTable type, ExternalTable sysExternalTable) {
            Preconditions.checkNotNull(sysExternalTable, "sysExternalTable is null");
            return new SysTablePlan(type, sysExternalTable, null);
        }

        public static SysTablePlan forTvf(SysTable type, TableValuedFunction tvf) {
            Preconditions.checkNotNull(tvf, "tvf is null");
            return new SysTablePlan(type, null, tvf);
        }

        public boolean isNative() {
            return sysExternalTable != null;
        }

        public SysTable getSysTable() {
            return type;
        }

        public ExternalTable getSysExternalTable() {
            Preconditions.checkState(isNative(), "Not a native system table");
            return sysExternalTable;
        }

        public TableValuedFunction getTvf() {
            Preconditions.checkState(!isNative(), "Not a TVF system table");
            return tvf;
        }
    }

    public static final class SysTableDescribe {
        private final SysTable type;
        private final ExternalTable sysExternalTable;
        private final TableValuedFunctionRefInfo tvfRef;

        private SysTableDescribe(SysTable type, ExternalTable sysExternalTable, TableValuedFunctionRefInfo tvfRef) {
            this.type = type;
            this.sysExternalTable = sysExternalTable;
            this.tvfRef = tvfRef;
        }

        public static SysTableDescribe forNative(SysTable type, ExternalTable sysExternalTable) {
            Preconditions.checkNotNull(sysExternalTable, "sysExternalTable is null");
            return new SysTableDescribe(type, sysExternalTable, null);
        }

        public static SysTableDescribe forTvf(SysTable type, TableValuedFunctionRefInfo tvfRef) {
            Preconditions.checkNotNull(tvfRef, "tvfRef is null");
            return new SysTableDescribe(type, null, tvfRef);
        }

        public boolean isNative() {
            return sysExternalTable != null;
        }

        public SysTable getSysTable() {
            return type;
        }

        public ExternalTable getSysExternalTable() {
            Preconditions.checkState(isNative(), "Not a native system table");
            return sysExternalTable;
        }

        public TableValuedFunctionRefInfo getTvfRef() {
            Preconditions.checkState(!isNative(), "Not a TVF system table");
            return tvfRef;
        }
    }
}
