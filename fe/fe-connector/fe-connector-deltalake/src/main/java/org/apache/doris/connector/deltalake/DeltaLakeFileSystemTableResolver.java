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

import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Filesystem catalogs expose exactly warehouse/database/table/_delta_log. */
final class DeltaLakeFileSystemTableResolver implements DeltaLakeTableResolver {
    private final UUID ownerToken = UUID.randomUUID();
    private final Path warehouse;
    private final DeltaLakeFileIO fileIO;

    DeltaLakeFileSystemTableResolver(String warehouse, DeltaLakeFileIO fileIO) {
        this.warehouse = new Path(warehouse);
        this.fileIO = fileIO;
    }

    @Override
    public List<String> listDatabases() throws IOException {
        List<String> databases = new ArrayList<>();
        for (FileStatus child : children(warehouse)) {
            if (child.isDirectory()) {
                databases.add(child.getPath().getName());
            }
        }
        Collections.sort(databases);
        return databases;
    }

    @Override
    public List<String> listTables(String database) throws IOException {
        Path databasePath = child(warehouse, database);
        List<String> tables = new ArrayList<>();
        for (FileStatus entry : children(databasePath)) {
            if (entry.isDirectory() && hasDeltaLog(entry.getPath())) {
                tables.add(entry.getPath().getName());
            }
        }
        Collections.sort(tables);
        return tables;
    }

    @Override
    public Optional<DeltaLakeTableReference> tableLocation(String database, String table) throws IOException {
        Path path = child(child(warehouse, database), table);
        return hasDeltaLog(path) ? Optional.of(DeltaLakeTableReference.filesystem(fileIO.resolvePath(path.toString())))
                : Optional.empty();
    }

    @Override
    public void createDatabase(String database, Map<String, String> properties) throws IOException {
        Path path = child(warehouse, database);
        if (!properties.isEmpty()) {
            throw new DorisConnectorException("Delta Lake filesystem databases do not support properties: "
                    + properties.keySet());
        }
        // The FE handles IF NOT EXISTS, including a concurrent creator, via databaseExists().
        if (linkStatus(path) != null) {
            throw new DorisConnectorException("Delta Lake database path already exists: " + path);
        }
        if (!fileIO.mkdirs(path.toString())) {
            throw new DorisConnectorException("Could not create Delta Lake database " + path);
        }
    }

    @Override
    public void dropDatabase(String database, boolean ifExists, boolean force) throws IOException {
        Path path = child(warehouse, database);
        FileStatus status = linkStatus(path);
        if (status == null && ifExists) {
            return;
        }
        requireDirectory(path, status);
        FileSystem fs = fileIO.fileSystem(path);
        if (!force && fs.listStatus(path).length != 0) {
            throw new DorisConnectorException("Delta Lake database is not empty: " + path);
        }
        if (!fs.delete(path, force) && !(ifExists && linkStatus(path) == null)) {
            throw new DorisConnectorException("Could not drop Delta Lake database " + path);
        }
    }

    @Override
    public Optional<DeltaLakeCreatedTable> createTable(Engine engine, ConnectorCreateTableRequest request)
            throws IOException {
        Path database = child(warehouse, request.getDbName());
        Path table = child(database, request.getTableName());
        requireDirectory(database, linkStatus(database));
        FileStatus existing = linkStatus(table);
        if (existing != null) {
            if (!existing.isDirectory() || !isDeltaDirectory(table)) {
                throw new DorisConnectorException("Cannot create a Delta Lake table over an existing non-Delta path: "
                        + table);
            }
            if (request.isIfNotExists()) {
                return Optional.empty();
            }
            throw new DorisConnectorException("Delta Lake table already exists: " + table);
        }
        DeltaLakeCreateDirectories create = new DeltaLakeCreateDirectories(engine, fileIO, table);
        try {
            String path = fileIO.resolvePath(table.toString());
            var result = DeltaLakeDdl.createTable(create, path, request);
            return Optional.of(new DeltaLakeCreatedTable(request.getDbName(), request.getTableName(),
                    DeltaLakeTableReference.filesystem(path), result.id(), result.writeFingerprint(), ownerToken));
        } catch (TableAlreadyExistsException e) {
            if (!request.isIfNotExists()) {
                throw new DorisConnectorException("Delta Lake table already exists: " + table, e);
            }
            return Optional.empty();
        } catch (RuntimeException | Error e) {
            create.rollback(e);
            throw e;
        }
    }

    @Override
    public void rollbackCreate(Engine engine, DeltaLakeCreation receipt) throws IOException {
        if (receipt instanceof DeltaLakeCreatedTable created && ownerToken.equals(created.ownerToken())) {
            created.rollback(engine);
            return;
        }
        throw new DorisConnectorException("The creation receipt for failed CTAS " + receipt.database() + "."
                + receipt.table() + " does not belong to the current filesystem catalog instance; automatic cleanup"
                + " was skipped. Inspect the current table identity and storage before manual cleanup.");
    }

    @Override
    public String writableTablePath(DeltaLakeTableHandle handle) throws IOException {
        Path database = child(warehouse, handle.getDatabase());
        Path table = child(database, handle.getTable());
        requireDirectory(database, linkStatus(database));
        requireDirectory(table, linkStatus(table));
        if (!isDeltaDirectory(table)) {
            throw new DorisConnectorException("Expected a Delta Lake table with a _delta_log directory: " + table);
        }
        return fileIO.resolvePath(table.toString());
    }

    @Override
    public void dropTable(Engine engine, DeltaLakeTableHandle handle) throws IOException {
        String path = writableTablePath(handle);
        if (!handle.getTableId().equals(DeltaKernelCompat.tableId(TableManager.loadSnapshot(path).build(engine)))) {
            throw new DorisConnectorException("Delta Lake table was replaced before DROP TABLE: " + path);
        }
        Path table = new Path(path);
        if (!fileIO.fileSystem(table).delete(table, true)) {
            throw new DorisConnectorException("Could not drop Delta Lake table " + table);
        }
    }

    private boolean isDeltaDirectory(Path table) throws IOException {
        FileStatus log = linkStatus(new Path(table, "_delta_log"));
        return log != null && log.isDirectory();
    }

    private FileStatus linkStatus(Path path) throws IOException {
        try {
            return fileIO.fileSystem(path).getFileLinkStatus(path);
        } catch (FileNotFoundException e) {
            return null;
        }
    }

    private static void requireDirectory(Path path, FileStatus status) {
        if (status == null || !status.isDirectory()) {
            throw new DorisConnectorException("Delta Lake directory does not exist or is not a directory: " + path);
        }
    }

    private FileStatus[] children(Path path) throws IOException {
        try {
            return fileIO.fileSystem(path).listStatus(path);
        } catch (FileNotFoundException e) {
            // A new warehouse or an absent database is an empty namespace, not an IO failure.
            return new FileStatus[0];
        }
    }

    private boolean hasDeltaLog(Path table) throws IOException {
        Path log = new Path(table, "_delta_log");
        FileSystem fileSystem = fileIO.fileSystem(log);
        try {
            return fileSystem.getFileStatus(log).isDirectory();
        } catch (FileNotFoundException e) {
            return false;
        }
    }

    private static Path child(Path parent, String name) {
        // Hadoop Path treats an absolute child or URI as a replacement for the warehouse.
        if (name.isEmpty() || ".".equals(name) || "..".equals(name)
                || name.indexOf('/') >= 0 || name.indexOf('\\') >= 0 || name.indexOf(':') >= 0) {
            throw new IllegalArgumentException("Delta filesystem database/table must be a single path name: " + name);
        }
        return new Path(parent, name);
    }
}
