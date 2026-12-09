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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;

import org.apache.iceberg.DorisMetadataRows;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.Callable;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/** Pulls authenticated metadata on the FE and publishes only bounded, sanitized row batches. */
final class IcebergMetadataSplitSource implements ConnectorSplitSource {
    private static final int MAX_BATCH_ROWS = 256;
    private static final long TARGET_BATCH_BYTES = 1L << 20;
    private static final int MAX_SERIALIZED_BYTES = 6 << 20;
    private final Supplier<CloseableIterable<FileScanTask>> loader;
    private final Schema schema;
    private final IntPredicate keyFields;
    private final ConnectorScanContext scanContext;
    private final ConnectorContext context;
    private CloseableIterable<FileScanTask> tasks;
    private CloseableIterator<FileScanTask> taskIterator;
    private CloseableIterable<StructLike> rows;
    private CloseableIterator<StructLike> rowIterator;
    private DorisMetadataRows.CopiedRow pending;
    private ConnectorScanRange next;
    private long batchOrdinal;
    private boolean closed;

    IcebergMetadataSplitSource(Supplier<CloseableIterable<FileScanTask>> loader, Schema schema,
            ConnectorScanContext scanContext, ConnectorContext context) {
        this(loader, schema, schema, scanContext, context);
    }

    IcebergMetadataSplitSource(Supplier<CloseableIterable<FileScanTask>> loader, Schema schema, Schema metadataSchema,
            ConnectorScanContext scanContext, ConnectorContext context) {
        this.loader = loader;
        this.schema = schema;
        // Resolve carriers before projection can promote a nested user field named key_metadata to the root.
        this.keyFields = DorisMetadataRows.keyFieldFilter(metadataSchema);
        this.scanContext = scanContext;
        this.context = context;
    }

    @Override
    public boolean hasNext() {
        if (closed) {
            return false;
        }
        try {
            return authenticated(this::advance);
        } catch (RuntimeException failure) {
            try {
                close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private boolean advance() throws IOException {
        scanContext.checkCancelled();
        if (next != null) {
            return true;
        }
        if (tasks == null) {
            tasks = loader.get();
            scanContext.checkCancelled();
            taskIterator = tasks.iterator();
        }
        List<StructLike> batch = new ArrayList<>();
        long bytes = 0;
        while (batch.size() < MAX_BATCH_ROWS) {
            scanContext.checkCancelled();
            if (pending == null) {
                while (rowIterator == null || !rowIterator.hasNext()) {
                    // Empty manifests must not keep a cancelled producer opening more tasks.
                    scanContext.checkCancelled();
                    closeRows();
                    if (!taskIterator.hasNext()) {
                        break;
                    }
                    scanContext.checkCancelled();
                    rows = taskIterator.next().asDataTask().rows();
                    scanContext.checkCancelled();
                    rowIterator = rows.iterator();
                }
                if (rowIterator == null) {
                    break;
                }
                pending = DorisMetadataRows.copy(rowIterator.next(), schema, keyFields);
            }
            if (!batch.isEmpty() && bytes + pending.bytes() > TARGET_BATCH_BYTES) {
                break;
            }
            batch.add(pending.row());
            bytes += pending.bytes();
            pending = null;
        }
        if (batch.isEmpty()) {
            close();
            return false;
        }
        String serialized = IcebergSystemTableSerialization.serializeMetadataRows(
                // Scheduling hashes the serialized task. A projected constant must not send every
                // otherwise identical batch to one backend; the ordinal is stable for this source.
                DorisMetadataRows.task(schema, batch, batchOrdinal), MAX_SERIALIZED_BYTES);
        next = new IcebergScanRange.Builder().path("iceberg-metadata-batch").serializedSplit(serialized).build();
        batchOrdinal++;
        return true;
    }

    @Override
    public ConnectorScanRange next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        ConnectorScanRange result = next;
        next = null;
        return result;
    }

    List<ConnectorScanRange> collectForPlanning(long maximumRetainedBytes) throws IOException {
        List<ConnectorScanRange> ranges = new ArrayList<>();
        long retained = 0;
        try (IcebergMetadataSplitSource source = this) {
            while (source.hasNext()) {
                IcebergScanRange range = (IcebergScanRange) source.next();
                long charge = 512L + 2L * range.getSerializedSplit().length();
                // Disabling lazy planning must not turn bounded batches into an unbounded FE row cache.
                if (charge > maximumRetainedBytes - retained) {
                    throw new IllegalStateException("Iceberg encryption [METADATA_PLAN_TOO_LARGE]: "
                            + "enable enable_external_table_batch_mode for larger metadata results");
                }
                retained += charge;
                ranges.add(range);
            }
        }
        return ranges;
    }

    private <T> T authenticated(Callable<T> action) {
        try {
            return context == null ? action.call() : context.executeAuthenticated(action::call);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Failed to read Iceberg metadata rows", failure);
        }
    }

    private void closeRows() throws IOException {
        try {
            if (rowIterator != null) {
                rowIterator.close();
            }
        } finally {
            rowIterator = null;
            if (rows != null) {
                try {
                    rows.close();
                } finally {
                    rows = null;
                }
            }
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        next = null;
        pending = null;
        try {
            closeRows();
        } finally {
            try {
                if (taskIterator != null) {
                    taskIterator.close();
                }
            } finally {
                taskIterator = null;
                if (tasks != null) {
                    try {
                        tasks.close();
                    } finally {
                        tasks = null;
                    }
                }
            }
        }
    }
}
