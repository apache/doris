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

package org.apache.doris.datasource.split;

import org.apache.doris.common.UserException;
import org.apache.doris.datasource.scan.FileScanEncryptionGuard;
import org.apache.doris.rpc.NativeFileEncryptionSupport;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.base.Preconditions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * If there are many files, splitting these files into scan ranges will consume a lot of time.
 * Even the simplest queries(e.g. select * from large_table limit 1) can get stuck or crash due to the split process.
 * Furthermore, during the splitting process, the backend did not do anything.
 * It is completely possible to split files whiling scanning data on the ready splits at once.
 * `SplitSource` introduce a lazy and batch mode to provide the file splits. Each `SplitSource` has a unique ID,
 * which is used by backends to call `FrontendServiceImpl#fetchSplitBatch` to fetch splits batch by batch.
 * `SplitSource`s are managed by `SplitSourceManager`, which stores `SplitSource` as a weak reference, and clean
 * the split source when its related scan node is GC.
 */
public class SplitSource {
    /** The producer is still running, but this fetch did not receive a split within its RPC wait window. */
    public static class SplitPendingException extends UserException {
        public SplitPendingException(long maxWaitTime) {
            super("Timeout waiting for the next split after " + maxWaitTime + " ms; production is still running",
                    null, false, false);
        }
    }

    private static final AtomicLong UNIQUE_ID_GENERATOR = new AtomicLong(0);

    private final long uniqueId;
    private final Backend backend;
    private final TNetworkAddress backendAddress;
    private final SplitAssignment splitAssignment;
    private final AtomicBoolean isLastBatch;
    private final AtomicBoolean firstBatchRequested = new AtomicBoolean();
    private final long maxWaitTime;
    private final int initialBatchSize;
    // Accessed only under getNextBatch's monitor; a denied final batch must not turn into EOF on retry.
    private UserException dispatchFailure;

    public SplitSource(Backend backend, SplitAssignment splitAssignment, long maxWaitTime) {
        this(backend, splitAssignment, maxWaitTime, Integer.MAX_VALUE);
    }

    public SplitSource(Backend backend, SplitAssignment splitAssignment, long maxWaitTime, int initialBatchSize) {
        Preconditions.checkArgument(maxWaitTime > 0, "Split fetch wait time must be positive");
        Preconditions.checkArgument(initialBatchSize > 0, "Initial split batch size must be positive");
        this.initialBatchSize = initialBatchSize;
        this.backendAddress = backend.getBrpcAddress();
        this.uniqueId = UNIQUE_ID_GENERATOR.getAndIncrement();
        this.backend = backend;
        this.splitAssignment = splitAssignment;
        this.maxWaitTime = maxWaitTime;
        this.isLastBatch = new AtomicBoolean(false);
        splitAssignment.registerSource(uniqueId);
    }

    public long getUniqueId() {
        return uniqueId;
    }

    /**
     * Get the next batch of file splits. If there's no more split, return empty list.
     */
    public synchronized List<TScanRangeLocations> getNextBatch(int maxBatchSize) throws UserException {
        Preconditions.checkArgument(maxBatchSize > 0, "Requested split batch size must be positive");
        if (dispatchFailure != null) {
            throw dispatchFailure;
        }
        if (isLastBatch.get()) {
            return Collections.emptyList();
        }
        if (firstBatchRequested.compareAndSet(false, true)) {
            // Limit startup RPC work independently of producer batches and buffered lookahead.
            maxBatchSize = Math.min(maxBatchSize, initialBatchSize);
        } else {
            splitAssignment.onMoreSplitsRequested();
        }
        List<TScanRangeLocations> scanRanges = new ArrayList<>(
                Math.min(maxBatchSize, splitAssignment.getSplitBatchSize()));
        long wireBytes = 0;
        long startTime = System.nanoTime();
        long waitNanos = TimeUnit.MILLISECONDS.toNanos(maxWaitTime);
        while (scanRanges.size() < maxBatchSize) {
            // Check producer errors even while draining a previously fetched batch.
            SplitAssignment.AssignmentQueue splits = splitAssignment.getAssignedSplits(backend);
            if (splitAssignment.isStoppedForFetch()) {
                scanRanges.clear();
                isLastBatch.set(true);
                break;
            }
            if (splits == null) {
                isLastBatch.set(true);
                break;
            }
            // Drain only the requested amount; the queue stores individual splits, but takes the lock once.
            int previousSize = scanRanges.size();
            // Byte limits include serialized metadata and key maps; leave the first non-fitting split queued.
            wireBytes += splits.drainTo(scanRanges, Math.min(64, maxBatchSize - scanRanges.size()),
                    FileScanRangeSize.MAX_BATCH_BYTES - wireBytes);
            int drained = scanRanges.size() - previousSize;
            if (drained > 0) {
                splitAssignment.notifyQueueSpace(backend);
                // Resuming a producer may publish an error or cancellation before we return.
                splitAssignment.getAssignedSplits(backend);
                if (splitAssignment.isStoppedForFetch()) {
                    scanRanges.clear();
                    isLastBatch.set(true);
                    break;
                }
                continue;
            }
            if (!scanRanges.isEmpty()) {
                break;
            }
            long remainingNanos = waitNanos - (System.nanoTime() - startTime);
            if (remainingNanos <= 0) {
                // A temporary gap between producer batches is neither EOF nor a query failure.
                // Let the BE retry after this bounded long poll rather than failing a slow listing.
                SplitAssignment.AssignmentQueue pending = splitAssignment.getAssignedSplits(backend);
                if (splitAssignment.isStoppedForFetch()) {
                    isLastBatch.set(true);
                    break;
                }
                if (pending == null) {
                    isLastBatch.set(true);
                    break;
                }
                throw new SplitPendingException(maxWaitTime);
            }
            try {
                SplitAssignment.QueuedSplit split = splitAssignment.awaitSplit(backend, remainingNanos);
                if (split != null) {
                    splitAssignment.notifyQueueSpace(backend);
                    // The awakened producer may fail or stop before this one-split fetch returns.
                    splitAssignment.getAssignedSplits(backend);
                    if (splitAssignment.isStoppedForFetch()) {
                        scanRanges.clear();
                        isLastBatch.set(true);
                        break;
                    }
                    scanRanges.add(split.range);
                    wireBytes += split.bytes;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new UserException(e.getMessage(), e);
            }
        }
        // Lazy splits leave FE after initial dispatch; apply the same checks before each RPC response.
        try {
            splitAssignment.bindBlobReadResources(scanRanges);
            // Keys leave FE only while the target reader and both private transports remain available.
            FileScanEncryptionGuard.checkBatch(scanRanges, () -> {
                if (!NativeFileEncryptionSupport.supported(backend)) {
                    return false;
                }
                NativeFileEncryptionSupport.require(backend, backendAddress);
                return true;
            });
        } catch (IllegalArgumentException | IllegalStateException e) {
            // The rejected ranges were already drained. Stop every producer and preserve the error,
            // including when this source had marked its last batch before checking the descriptors.
            dispatchFailure = new UserException(e.getMessage(), e);
            splitAssignment.setException(dispatchFailure);
            throw dispatchFailure;
        }
        return FileScanRangeCompactor.compactSplitBatch(scanRanges);
    }
}
