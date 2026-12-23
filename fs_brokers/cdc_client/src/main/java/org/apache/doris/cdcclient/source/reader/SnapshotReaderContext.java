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

package org.apache.doris.cdcclient.source.reader;

import org.apache.doris.cdcclient.common.ManagedReader;

import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.cdc.connectors.base.source.reader.external.IncrementalSourceScanFetcher;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.Iterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import lombok.Getter;
import lombok.Setter;

/** Keeps one split's reader, state and outstanding result together. */
@Getter
public class SnapshotReaderContext<S extends SourceSplit, R, ST> implements AutoCloseable {
    private final S split;
    private final ST splitState;
    private ManagedReader<R> managedReader;
    private CompletableFuture<Void> submitFuture;
    @Setter private CompletableFuture<Iterator<SourceRecord>> pollFuture;
    private boolean closed;
    private Thread submitThread;

    public SnapshotReaderContext(S split, ST splitState) {
        this.split = split;
        this.splitState = splitState;
    }

    public void submitSplitAsync(ManagedReader<R> reader, Runnable submitSplit, Executor executor) {
        reader.setSnapshotSplitId(split.splitId());
        managedReader = reader;
        submitFuture =
                CompletableFuture.runAsync(
                        () -> {
                            synchronized (this) {
                                if (closed) {
                                    return;
                                }
                                submitThread = Thread.currentThread();
                            }
                            try {
                                submitSplit.run();
                            } finally {
                                synchronized (this) {
                                    submitThread = null;
                                }
                            }
                        },
                        executor);
    }

    Iterator<SourceRecord> pollReadyRecords() throws Exception {
        if (pollFuture == null || !pollFuture.isDone()) {
            return null;
        }
        Iterator<SourceRecord> records = pollFuture.get();
        pollFuture = null;
        return records;
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            if (submitThread != null
                    && managedReader.getReader() instanceof IncrementalSourceScanFetcher fetcher) {
                // A JDBC driver may ignore interruption in configure(). Fence the later execute().
                fetcher.getExecutorService().shutdownNow();
                submitThread.interrupt();
            }
        }
        if (submitFuture != null && !submitFuture.isDone()) {
            // An in-flight submit may still open a connection; close it after submit returns.
            submitFuture.whenComplete((ignored, failure) -> managedReader.close());
        } else if (managedReader != null) {
            managedReader.close();
        }
    }
}
