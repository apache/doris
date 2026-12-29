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

import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * One Lance table, and the branch and dataset version a query pinned on it. A handle without a pin reads the
 * newest version of the main chain; the engine pins one at query begin ({@code beginQuerySnapshot} or a
 * time-travel clause) and threads it through {@code applySnapshot}, so every step of the statement reads the
 * same version, as BE does. A branch ({@code @branch}, or a tag created on a branch) is a chain of versions of
 * its own, under {@code <table>/tree/<branch>}, numbered from the version it was created from.
 */
final class LanceTableHandle implements ConnectorTableHandle {
    private static final long serialVersionUID = 1L;
    /** No version pinned: read the newest one in storage. */
    private static final long LATEST = -1;

    private final String dbName;
    private final String tableName;
    /** The branch the pinned version belongs to; null for the main chain. */
    private final String branch;
    private final long version;
    private final List<String> lazyColumns;

    LanceTableHandle(String dbName, String tableName) {
        this(dbName, tableName, null, LATEST, Collections.emptyList());
    }

    private LanceTableHandle(String dbName, String tableName, String branch, long version,
            List<String> lazyColumns) {
        this.dbName = Objects.requireNonNull(dbName, "dbName");
        this.tableName = Objects.requireNonNull(tableName, "tableName");
        this.branch = branch;
        this.version = version;
        this.lazyColumns = lazyColumns;
    }

    LanceTableHandle withLazyColumns(List<String> columns) {
        return new LanceTableHandle(dbName, tableName, branch, version,
                Collections.unmodifiableList(new ArrayList<>(columns)));
    }

    List<String> getLazyColumns() {
        return lazyColumns;
    }

    /** The same table and chain pinned to {@code pinnedVersion}; this handle itself when it is already pinned there. */
    LanceTableHandle withVersion(long pinnedVersion) {
        return pinnedVersion == version ? this
                : new LanceTableHandle(dbName, tableName, branch, pinnedVersion, lazyColumns);
    }

    /**
     * The same table pinned to {@code pinnedVersion} of {@code pinnedBranch}, or of the main chain when it is
     * empty.
     */
    LanceTableHandle withVersion(Optional<String> pinnedBranch, long pinnedVersion) {
        return Objects.equals(pinnedBranch.orElse(null), branch) ? withVersion(pinnedVersion)
                : new LanceTableHandle(dbName, tableName, pinnedBranch.orElse(null), pinnedVersion, lazyColumns);
    }

    /** The same table without a pin, reading the newest version of the main chain. */
    LanceTableHandle unpinned() {
        return withVersion(Optional.empty(), LATEST);
    }

    /** The remote database name, which for Lance is the escaped namespace Doris shows. */
    String getDbName() {
        return dbName;
    }

    String getTableName() {
        return tableName;
    }

    /** The branch the handle reads; empty for the main chain. */
    Optional<String> getBranch() {
        return Optional.ofNullable(branch);
    }

    /** The pinned version; empty for an unpinned handle. Lance versions start at 1. */
    OptionalLong getVersion() {
        return version > 0 ? OptionalLong.of(version) : OptionalLong.empty();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LanceTableHandle)) {
            return false;
        }
        LanceTableHandle that = (LanceTableHandle) o;
        return version == that.version && dbName.equals(that.dbName) && tableName.equals(that.tableName)
                && Objects.equals(branch, that.branch) && lazyColumns.equals(that.lazyColumns);
    }

    @Override
    public int hashCode() {
        return Objects.hash(dbName, tableName, branch, version, lazyColumns);
    }

    @Override
    public String toString() {
        return dbName + "." + tableName + (branch != null ? "@branch(" + branch + ")" : "")
                + (version > 0 ? "@" + version : "");
    }
}
