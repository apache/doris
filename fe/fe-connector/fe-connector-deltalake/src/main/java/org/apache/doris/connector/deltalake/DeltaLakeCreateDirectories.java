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

import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.defaults.engine.DefaultFileSystemClient;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ExpressionHandler;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.MetricsReporter;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.UUID;

/** Owns the empty directories reserved by a single filesystem-managed version-zero transaction. */
final class DeltaLakeCreateDirectories extends DefaultFileSystemClient implements Engine {
    private final Engine delegate;
    private final DeltaLakeFileIO io;
    private final FileSystem fs;
    private final Path table;
    private final Path log;
    private final Deque<Path> owned = new ArrayDeque<>();

    DeltaLakeCreateDirectories(Engine delegate, DeltaLakeFileIO io, Path table) throws IOException {
        super(io);
        this.delegate = delegate;
        this.io = io;
        fs = io.fileSystem(table);
        this.table = fs.makeQualified(table);
        log = new Path(this.table, "_delta_log");
    }

    @Override
    public boolean mkdirs(String path) throws IOException {
        Path directory = fs.makeQualified(new Path(path));
        if (!directory.equals(log) && !directory.equals(new Path(log, "_sidecars"))) {
            throw new IOException("Unexpected Delta CREATE directory: " + directory);
        }
        String scheme = table.toUri().getScheme();
        if ("s3".equalsIgnoreCase(scheme) || "s3a".equalsIgnoreCase(scheme)) {
            // S3 directories are virtual prefixes. The v0 conditional PUT publishes the first object.
            return true;
        }
        if (directory.equals(log)) {
            reserve(table, scheme);
        }
        reserve(directory, scheme);
        return true;
    }

    private void reserve(Path directory, String scheme) throws IOException {
        if ("file".equalsIgnoreCase(scheme)) {
            io.authenticated(() -> Files.createDirectory(Paths.get(directory.toUri())));
        } else if ("hdfs".equalsIgnoreCase(scheme)) {
            // Hadoop mkdirs succeeds for an existing directory. A no-replace rename grants ownership.
            Path staging = new Path(directory.getParent(), ".doris-create-" + UUID.randomUUID());
            if (!fs.mkdirs(staging)) {
                throw new IOException("Could not prepare temporary Delta directory " + staging);
            }
            try {
                FileUtil.rename(fs, staging, directory, Options.Rename.NONE);
            } catch (IOException e) {
                try {
                    fs.delete(staging, false);
                } catch (IOException cleanup) {
                    e.addSuppressed(cleanup);
                }
                throw e;
            }
        } else {
            throw new DorisConnectorException("Atomic Delta CREATE is unsupported for filesystem " + scheme);
        }
        owned.push(directory);
    }

    void rollback(Throwable failure) {
        if (owned.isEmpty()) {
            return;
        }
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof CommitStateUnknownException || cause instanceof ConcurrentWriteException
                    || cause instanceof SQLException sql && "08007".equals(sql.getSQLState())
                    || cause instanceof TableAlreadyExistsException
                    || (cause instanceof CommitFailedException && ((CommitFailedException) cause).isConflict())) {
                return;
            }
        }
        try {
            // The storage committer can fail while obtaining status after publishing v0. Other
            // in-flight or already published files also belong to their writer, not this attempt.
            for (Path directory : owned) {
                for (FileStatus child : fs.listStatus(directory)) {
                    if (!owned.contains(child.getPath())) {
                        return;
                    }
                }
            }
            for (Path directory : owned) {
                // FileSystem.delete(false) rejects a non-empty directory even if another writer
                // added a file after the listing. Check its type so we never unlink an existing file.
                if (!fs.getFileLinkStatus(directory).isDirectory() || !fs.delete(directory, false)) {
                    return;
                }
            }
        } catch (FileNotFoundException missing) {
            // Concurrent cleanup already changed this namespace; leave the rest alone.
        } catch (IOException | RuntimeException cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    @Override
    public FileSystemClient getFileSystemClient() {
        return this;
    }

    @Override
    public ExpressionHandler getExpressionHandler() {
        return delegate.getExpressionHandler();
    }

    @Override
    public JsonHandler getJsonHandler() {
        return delegate.getJsonHandler();
    }

    @Override
    public ParquetHandler getParquetHandler() {
        return delegate.getParquetHandler();
    }

    @Override
    public List<MetricsReporter> getMetricsReporters() {
        return delegate.getMetricsReporters();
    }
}
