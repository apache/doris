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

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultRowBasedColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.UUID;

/** Publish a V2 manifest only after every sidecar and the input replay have closed successfully. */
final class DeltaLakeV2Checkpoint {
    // Roll at batch boundaries. The manifest and replay suffix stay in memory, not all active AddFiles.
    private static final int ACTIONS_PER_SIDECAR = 100_000;

    private DeltaLakeV2Checkpoint() {
    }

    static void write(Engine engine, Snapshot snapshot) throws IOException {
        boolean parquet = Boolean.parseBoolean(
                snapshot.getTableProperties().get("delta.checkpoint.writeStatsAsStruct"));
        write(engine, snapshot, ACTIONS_PER_SIDECAR, parquet);
    }

    static void write(Engine engine, Snapshot snapshot, int partSize, boolean parquet) throws IOException {
        if (partSize <= 0) {
            throw new IllegalArgumentException("Delta checkpoint part size must be positive");
        }
        DeltaKernelCompat.validateCheckpoint(snapshot, true);
        String log = snapshot.getLogPath().toString();
        List<Row> manifest = new ArrayList<>();
        List<String> completed = new ArrayList<>();
        long totalBytes = 0;
        long files;
        long adds;
        var input = new DeltaKernelCompat.CheckpointInput(engine, snapshot, manifest);
        try (input) {
            if (input.hasNext()) {
                engine.getFileSystemClient().mkdirs(log + "/_sidecars");
            }
            while (input.hasNext()) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new IOException("Delta checkpoint interrupted");
                }
                String name = UUID.randomUUID() + ".parquet";
                String path = log + "/_sidecars/" + name;
                long before = input.fileCount();
                engine.getParquetHandler().writeParquetFileAtomically(path, new Part(input, partSize));
                completed.add(path);
                if (before == input.fileCount()) {
                    throw new IOException("Delta checkpoint sidecar writer did not consume input");
                }
                FileStatus file = completedFile(engine, path);
                totalBytes = Math.addExact(totalBytes, file.getSize());
                manifest.add(DeltaKernelCompat.checkpointAction("sidecar",
                        DeltaKernelCompat.sidecarReference(name, file)));
            }
            files = input.fileCount();
            adds = input.addCount();
        } catch (IOException | RuntimeException failure) {
            // No manifest publication has started, so none of these private UUIDs can be
            // referenced. An unsuccessful sidecar write can have an uncertain outcome and
            // is deliberately absent from this list.
            for (String path : completed) {
                try {
                    if (!engine.getFileSystemClient().delete(path)) {
                        failure.addSuppressed(new IOException("Cannot remove unpublished Delta sidecar: " + path));
                    }
                } catch (IOException | RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
        manifest.add(0, DeltaKernelCompat.checkpointMetadata(snapshot.getVersion(), files, totalBytes, adds));
        String name = String.format(Locale.ROOT, "%020d.checkpoint.%s.%s", snapshot.getVersion(),
                UUID.randomUUID(), parquet ? "parquet" : "json");
        String path = log + "/" + name;
        // UUIDs are immutable. Never delete a sidecar on an ambiguous manifest publication failure.
        var batch = new DefaultRowBasedColumnarBatch(DeltaKernelCompat.V2_MANIFEST, manifest);
        if (parquet) {
            DeltaKernelCompat.writeCheckpointManifest(engine, path, batch, input);
        } else {
            try (CloseableIterator<Row> rows = batch.getRows()) {
                engine.getJsonHandler().writeJsonFileAtomically(path, rows, false);
            }
        }
        FileStatus file = completedFile(engine, path);
        DeltaKernelCompat.publishCheckpointPointer(engine, snapshot, name, file,
                Math.addExact(files, manifest.size()), totalBytes, adds);
    }

    private static FileStatus completedFile(Engine engine, String path) throws IOException {
        FileStatus file = engine.getFileSystemClient().getFileStatus(path);
        if (file.getSize() <= 0) {
            throw new DorisConnectorException("Empty Delta checkpoint file: " + path);
        }
        return file;
    }

    /** The outer writer owns the replay. Closing a single part must not close subsequent parts. */
    private static final class Part implements CloseableIterator<FilteredColumnarBatch> {
        private final DeltaKernelCompat.CheckpointInput input;
        private final long limit;

        Part(DeltaKernelCompat.CheckpointInput input, int size) {
            this.input = input;
            limit = Math.addExact(input.fileCount(), size);
        }

        @Override
        public boolean hasNext() {
            return input.fileCount() < limit && input.hasNext();
        }

        @Override
        public FilteredColumnarBatch next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return input.next();
        }

        @Override
        public void close() {
            // CheckpointInput is closed once, before exposing the manifest.
        }
    }
}
