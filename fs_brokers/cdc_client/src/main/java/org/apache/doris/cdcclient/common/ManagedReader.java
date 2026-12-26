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

package org.apache.doris.cdcclient.common;

import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Keeps a snapshot slot until the connector and any active poll have exited. */
public final class ManagedReader<R> implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(ManagedReader.class);

    @FunctionalInterface
    public interface ReaderPoll<R, T> {
        Iterator<T> poll(R reader) throws InterruptedException;
    }

    private final CdcResourceManager resources;
    private final String jobId;
    private final Function<R, ExecutorService> closeReader;
    private final Runnable returnSlot;
    private R reader;
    private String snapshotSplitId;
    // Closing stops new polls permanently. A failed close can still be retried.
    private boolean closing;
    private boolean closeInProgress;
    // The poll and the connector worker must both exit before the slot can be reused.
    private Thread pollThread;
    private ExecutorService worker;

    ManagedReader(
            CdcResourceManager resources,
            String jobId,
            R reader,
            Function<R, ExecutorService> closeReader,
            Runnable returnSlot) {
        this.resources = resources;
        this.jobId = jobId;
        this.reader = reader;
        this.closeReader = closeReader;
        this.returnSlot = returnSlot;
    }

    public synchronized R getReader() {
        return closing ? null : reader;
    }

    public synchronized void setSnapshotSplitId(String splitId) {
        snapshotSplitId = splitId;
    }

    public <T> Iterator<T> poll(ReaderPoll<R, T> operation) throws InterruptedException {
        R pollingReader;
        synchronized (this) {
            if (closing) {
                return Collections.emptyIterator();
            }
            pollingReader = reader;
            pollThread = Thread.currentThread();
        }
        try {
            return operation.poll(pollingReader);
        } finally {
            synchronized (this) {
                pollThread = null;
                if (closing) {
                    releaseIfTerminated();
                }
            }
        }
    }

    private boolean isReleased() {
        return reader == null && worker == null;
    }

    @Override
    public void close() {
        R closingReader;
        ExecutorService closingWorker;
        synchronized (this) {
            if (isReleased() || closeInProgress) {
                return;
            }
            closing = true;
            // Stopping the producer alone leaves an empty snapshot queue polling indefinitely.
            // Interrupt under the same lock that clears the thread before the pool can reuse it.
            if (pollThread != null) {
                pollThread.interrupt();
            }
            closeInProgress = true;
            closingReader = reader;
            closingWorker = worker;
        }
        try {
            if (closingReader != null) {
                closingWorker = closeReader.apply(closingReader);
                if (closingWorker.isShutdown()) {
                    closingReader = null;
                }
            }
        } finally {
            synchronized (this) {
                reader = closingReader;
                worker = closingWorker;
                closeInProgress = false;
                releaseIfTerminated();
                if (!isReleased() && resources.registerClosingReader(this)) {
                    LOG.warn(
                            "CDC snapshot reader close pending, jobId={}, snapshotSplitId={}, "
                                    + "bytesPerSnapshotReader={}, polling={}",
                            jobId,
                            snapshotSplitId,
                            resources.getBytesPerSnapshotReader(),
                            pollThread != null);
                }
            }
        }
    }

    synchronized void releaseIfTerminated() {
        if (!closeInProgress && pollThread == null && worker != null && worker.isTerminated()) {
            resources.unregisterClosingReader(this);
            returnSlot.run();
            reader = null;
            worker = null;
        }
    }
}
