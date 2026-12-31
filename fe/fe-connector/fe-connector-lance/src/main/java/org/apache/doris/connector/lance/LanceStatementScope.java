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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The per-statement memo of table metadata. One statement asks for the same table version several times
 * (the query-begin pin, the schema, the column handles, the scan properties, the split plan), and each
 * miss opens the dataset again; the memo makes that one metadata read per table version per statement.
 */
final class LanceStatementScope {
    /**
     * Namespace for the per-statement table-metadata memo. Prefixed with the connector's type name so it
     * stays distinct from a sibling connector's memo inside a heterogeneous gateway; guarded by
     * {@code LanceStatementScopeTest}.
     */
    static final String TABLE_METADATA_NAMESPACE = "lance.table_metadata";
    /** Namespace for the per-statement memo of index metadata, read only for scans that can use an index. */
    static final String INDEX_METADATA_NAMESPACE = "lance.index_metadata";
    /** Namespace for the per-statement memo of the datasets file table functions name, one per resolved handle. */
    static final String FILE_METADATA_NAMESPACE = "lance.file_metadata";
    static final String ZONEMAP_STATISTICS_NAMESPACE = "lance.zonemap_statistics";

    private LanceStatementScope() {
    }

    /**
     * The metadata of {@code handle}'s table at its pinned version, or at the newest version when it has
     * none, on the handle's branch or the main chain. A newest-version read is also remembered under the
     * version it resolved to, so the pinned reads that follow it in the statement reuse it.
     */
    static LanceTableMetadata sharedMetadata(ConnectorSession session, LanceTableHandle handle,
            Supplier<LanceTableMetadata> loader) {
        String table = versionKey(handle.getTableName(), handle.getBranch(),
                handle.getVersion().isPresent() ? String.valueOf(handle.getVersion().getAsLong()) : "latest");
        LanceTableMetadata metadata = ConnectorStatementScopes.resolveInStatement(
                session, TABLE_METADATA_NAMESPACE, handle.getDbName(), table, loader);
        if (!handle.getVersion().isPresent()) {
            ConnectorStatementScopes.resolveInStatement(session, TABLE_METADATA_NAMESPACE, handle.getDbName(),
                    versionKey(handle.getTableName(), metadata.getBranch(), String.valueOf(metadata.getVersion())),
                    () -> metadata);
        }
        return metadata;
    }

    /**
     * A table version's key: {@code <table>@<version>} on the main chain, followed by {@code /tree/<branch>} on a
     * branch, as the branch's directory is named; a version is a number or {@code latest}, which holds no '/'.
     */
    private static String versionKey(String tableName, Optional<String> branch, String version) {
        return tableName + "@" + version + branch.map(name -> "/tree/" + name).orElse("");
    }

    /**
     * The metadata of the dataset {@code handle} names, at its pinned version: read when the table function
     * resolves the handle, and again by the scan only when the statement keeps no memo.
     *
     * <p>Kept per resolved handle, not per uri and version: a uri names no endpoint, so two table functions of a
     * statement can read two datasets at one uri and version, each with its own storage. Each reads its dataset to
     * resolve its handle, so a shared entry would spare no read.
     */
    static LanceTableMetadata sharedFileMetadata(ConnectorSession session, LanceFileTableHandle handle,
            Supplier<LanceTableMetadata> loader) {
        return ConnectorStatementScopes.resolveInStatement(session, FILE_METADATA_NAMESPACE, "",
                handle.getUri() + "@" + handle.getVersion() + "#" + handle.getResolution(), loader);
    }

    /**
     * The index metadata of {@code metadata}'s table version. The scan properties and the range list of one
     * statement both plan index segments, and they share one read.
     */
    static LanceIndexMetadata sharedIndexMetadata(ConnectorSession session, LanceTableHandle handle,
            LanceTableMetadata metadata, Supplier<LanceIndexMetadata> loader) {
        return ConnectorStatementScopes.resolveInStatement(session, INDEX_METADATA_NAMESPACE, handle.getDbName(),
                versionKey(handle.getTableName(), metadata.getBranch(), String.valueOf(metadata.getVersion())),
                loader);
    }

    static ZoneMapCache zoneMapCache(ConnectorSession session, LanceTableHandle handle, LanceTableMetadata metadata) {
        // One full four-column scan fits. All snapshots and catalogs in the statement share this allowance.
        int limit = LanceZoneMapPlanner.MAX_PRUNING_COLUMNS * LanceZoneMapStatisticsReader.MAX_ZONES_PER_COLUMN;
        if (session == null) {
            return new ZoneMapCache(new AtomicInteger(limit));
        }
        String namespace = ZONEMAP_STATISTICS_NAMESPACE + ":" + session.getQueryId();
        AtomicInteger remaining = session.getStatementScope().computeIfAbsentForPlanning(namespace,
                () -> new AtomicInteger(limit));
        // Length-prefix each coordinate to distinguish e.g. database a:b / table t from database a / table b:t.
        String snapshot = Stream.of(handle.getDbName(), handle.getTableName(),
                        metadata.getBranch().map(branch -> "branch:" + branch).orElse("main"),
                        String.valueOf(metadata.getVersion()))
                .map(component -> component.length() + ":" + component)
                .collect(Collectors.joining());
        return session.getStatementScope().computeIfAbsentForPlanning(
                namespace + ":" + session.getCatalogId() + ":" + snapshot, () -> new ZoneMapCache(remaining));
    }

    /** A snapshot's planning-only cache. A failed or over-budget read stays a miss for subsequent passes. */
    static final class ZoneMapCache {
        private final Map<String, Optional<ColumnZoneMapStatistics>> columns = new ConcurrentHashMap<>();
        private final AtomicInteger remaining;

        ZoneMapCache(AtomicInteger remaining) {
            this.remaining = remaining;
        }

        boolean needsRead(String name) {
            return !columns.containsKey(name) && remaining.get() > 0;
        }

        Optional<ColumnZoneMapStatistics> getOrLoad(String name, Supplier<Optional<ColumnZoneMapStatistics>> loader) {
            return columns.computeIfAbsent(name, ignored -> {
                if (remaining.get() == 0) {
                    return Optional.empty();
                }
                Optional<ColumnZoneMapStatistics> loaded = loader.get();
                int count = loaded.map(ColumnZoneMapStatistics::zoneCount).orElse(0);
                int available = remaining.getAndUpdate(left -> left >= count ? left - count : left);
                return count <= available ? loaded : Optional.empty();
            });
        }
    }
}
