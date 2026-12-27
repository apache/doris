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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;

import io.delta.kernel.CommitRange;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Resolves catalog names to table roots; schema and partitions are always read from the Delta log. */
interface DeltaLakeTableResolver extends Closeable {
    List<String> listDatabases() throws IOException;

    List<String> listTables(String database) throws IOException;

    Optional<DeltaLakeTableReference> tableLocation(String database, String table) throws IOException;

    default void createDatabase(String database, Map<String, String> properties) throws IOException {
        throw filesystemOnly("CREATE DATABASE");
    }

    default void dropDatabase(String database, boolean ifExists, boolean force) throws IOException {
        throw filesystemOnly("DROP DATABASE");
    }

    default Optional<? extends DeltaLakeCreation> createTable(Engine engine, ConnectorCreateTableRequest request)
            throws IOException {
        throw filesystemOnly("CREATE TABLE");
    }

    default void dropTable(Engine engine, DeltaLakeTableHandle handle) throws IOException {
        throw filesystemOnly("DROP TABLE");
    }

    default void rollbackCreate(Engine engine, DeltaLakeCreation receipt) throws IOException {
        throw new DorisConnectorException("Automatic cleanup of failed CTAS " + receipt.database() + "."
                + receipt.table() + " was skipped because this catalog cannot verify creation ownership."
                + " Inspect the current table identity and storage before manual cleanup.");
    }

    default String writableTablePath(DeltaLakeTableHandle handle) throws IOException {
        throw filesystemOnly("ALTER TABLE");
    }

    private static DorisConnectorException filesystemOnly(String operation) {
        return new DorisConnectorException(operation + " is supported only for Delta Lake filesystem catalogs");
    }

    default DeltaLakeCommitReceipt.Source commitSource(String database, String table,
            DeltaLakeTableReference reference) {
        return DeltaKernelCompat.filesystemCommitSource(reference.path);
    }

    default void afterAlter(Engine engine, DeltaLakeTableHandle handle) {
    }

    default void afterRestore(Engine engine, DeltaLakeTableHandle handle, Snapshot previous) {
        afterAlter(engine, handle);
    }

    default Engine engine(DeltaLakeTableReference reference, Engine defaultEngine) {
        return defaultEngine;
    }

    default Map<String, String> backendProperties(DeltaLakeTableReference reference, Map<String, String> configured)
            throws IOException {
        return configured;
    }

    // Spark DESCRIBE DETAIL returns a name only when it resolves a catalog registration.
    default String registeredTableName(String database, String table) {
        return null;
    }

    default Snapshot managedSnapshot(Engine engine, String database, String table, DeltaLakeTableReference reference,
            Optional<Long> version, Optional<Long> timestampMillis) {
        throw new UnsupportedOperationException("Catalog-managed snapshots require Unity Catalog");
    }

    default CommitRange managedCommitRange(Engine engine, String database, String table,
            DeltaLakeTableReference reference, long start, long end) {
        throw new UnsupportedOperationException("Catalog-managed commit history requires Unity Catalog");
    }

    @Override
    default void close() throws IOException {
    }
}
