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

import org.apache.doris.cdcclient.utils.ConfigUtil;

import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Process-wide sink accounting and snapshot reader admission. */
public class CdcResourceManager {
    private static final Logger LOG = LoggerFactory.getLogger(CdcResourceManager.class);

    private final long sinkByteLimit;
    private final long sinkEarlyFlushMinBytes;
    private final AtomicLong sinkBufferedBytes = new AtomicLong();
    private final long snapshotQuotaBytes;
    private final long bytesPerSnapshotReader;
    private final int maxSnapshotReaders;
    private final Semaphore snapshotReaderSlots;
    // Only for task status. The semaphore owns the wait order.
    private final Set<String> waitingSnapshotTaskIds = ConcurrentHashMap.newKeySet();
    private final Set<ManagedReader<?>> closingReaders = ConcurrentHashMap.newKeySet();

    public CdcResourceManager() {
        this(Runtime.getRuntime().maxMemory(), System.getProperties());
    }

    CdcResourceManager(long heapBytes, Properties config) {
        String defaultRatio = Double.toString(1.0 / 3);
        double sinkRatio =
                Double.parseDouble(config.getProperty("cdc.sink.memory.ratio", defaultRatio));
        double snapshotRatio =
                Double.parseDouble(
                        config.getProperty("cdc.snapshot.reader.memory.ratio", defaultRatio));
        sinkByteLimit = (long) (heapBytes * sinkRatio);
        snapshotQuotaBytes = (long) (heapBytes * snapshotRatio);
        if (sinkByteLimit <= 0 || snapshotQuotaBytes <= 0 || !(sinkRatio + snapshotRatio < 1)) {
            throw new IllegalArgumentException(
                    "cdc.sink.memory.ratio ("
                            + sinkRatio
                            + ") and cdc.snapshot.reader.memory.ratio ("
                            + snapshotRatio
                            + ") must each allow at least one byte and sum to less than 1");
        }
        sinkEarlyFlushMinBytes =
                Long.parseLong(
                        config.getProperty(
                                "cdc.sink.early.flush.min.bytes",
                                Long.toString(10L * 1024 * 1024)));
        if (sinkEarlyFlushMinBytes <= 0) {
            throw new IllegalArgumentException("cdc.sink.early.flush.min.bytes must be positive");
        }
        bytesPerSnapshotReader = resolveBytesPerSnapshotReader(config, heapBytes);
        maxSnapshotReaders =
                (int) Math.min(Integer.MAX_VALUE, snapshotQuotaBytes / bytesPerSnapshotReader);
        snapshotReaderSlots = new Semaphore(maxSnapshotReaders, true);
        LOG.info(
                "CDC memory allocation initialized: maxHeapBytes={}, sinkSoftLimitBytes={}, "
                        + "sinkEarlyFlushMinBytes={}, snapshotQuotaBytes={}, bytesPerSnapshotReader={}, maxSnapshotReaders={}",
                heapBytes,
                sinkByteLimit,
                sinkEarlyFlushMinBytes,
                snapshotQuotaBytes,
                bytesPerSnapshotReader,
                maxSnapshotReaders);
    }

    private static long resolveBytesPerSnapshotReader(Properties config, long heapBytes) {
        long queueBytes = ConfigUtil.resolveMaxQueueSizeInBytes(config, heapBytes);
        if (queueBytes == 0) {
            queueBytes = ConfigUtil.defaultMaxQueueSizeInBytes(heapBytes);
        }
        // this estimate needs workload calibration; it is not a heap usage bound.
        double reservationBytes = Math.ceil(queueBytes * 1.5);
        if (reservationBytes >= Long.MAX_VALUE) {
            throw new ArithmeticException("CDC snapshot reader reservation bytes overflow");
        }
        return (long) reservationBytes;
    }

    public void addSinkBufferedBytes(long bytes) {
        sinkBufferedBytes.addAndGet(bytes);
    }

    public long getSinkBufferedBytes() {
        return sinkBufferedBytes.get();
    }

    public long getSinkByteLimit() {
        return sinkByteLimit;
    }

    public long getSinkEarlyFlushMinBytes() {
        return sinkEarlyFlushMinBytes;
    }

    public long getSnapshotQuotaBytes() {
        return snapshotQuotaBytes;
    }

    public long getBytesPerSnapshotReader() {
        return bytesPerSnapshotReader;
    }

    public boolean isWaitingForSnapshot(String taskId) {
        return waitingSnapshotTaskIds.contains(taskId);
    }

    public String getSnapshotQuotaWaitReason() {
        return "Waiting for CDC snapshot reader memory quota: requestedBytes="
                + bytesPerSnapshotReader
                + ", availableBytes="
                + getAvailableSnapshotBytes()
                + ", snapshotQuotaBytes="
                + snapshotQuotaBytes;
    }

    public void releaseTerminatedReaders() {
        closingReaders.forEach(ManagedReader::releaseIfTerminated);
    }

    public long getReservedSnapshotBytes() {
        return (maxSnapshotReaders - snapshotReaderSlots.availablePermits())
                * bytesPerSnapshotReader;
    }

    public long getAvailableSnapshotBytes() {
        return snapshotQuotaBytes - getReservedSnapshotBytes();
    }

    private void checkSnapshotCapacity() {
        if (maxSnapshotReaders == 0) {
            throw new IllegalArgumentException(
                    "CDC snapshot reader reservation exceeds memory quota: requestedBytes="
                            + bytesPerSnapshotReader
                            + ", limitBytes="
                            + snapshotQuotaBytes
                            + "; check cdc.snapshot.reader.memory.ratio and "
                            + ConfigUtil.MAX_QUEUE_BYTES_SYS_PROP);
        }
    }

    void retryClosingReaders() {
        for (ManagedReader<?> reader : closingReaders) {
            try {
                reader.close();
            } catch (RuntimeException e) {
                LOG.warn("Failed to close CDC snapshot reader", e);
            }
        }
    }

    boolean registerClosingReader(ManagedReader<?> reader) {
        return closingReaders.add(reader);
    }

    void unregisterClosingReader(ManagedReader<?> reader) {
        closingReaders.remove(reader);
    }

    public SnapshotQuota newSnapshotQuota(String jobId) {
        return new SnapshotQuota(jobId);
    }

    /** One snapshot task reuses its slots until it has started all its splits. */
    public final class SnapshotQuota implements AutoCloseable {
        private final String jobId;
        // Slots held by this task and ready for another split.
        private int availableSlots;
        private boolean closed;
        private Thread waitingThread;

        private SnapshotQuota(String jobId) {
            this.jobId = jobId;
        }

        public int tryAcquireReaderSlots(int requestedReaders) {
            return acquireReaderSlots(requestedReaders, null);
        }

        /** Only a scheduled job waits for its first slot. Extra slots must never delay a split. */
        public int acquireReaderSlots(int requestedReaders, String taskId) {
            checkSnapshotCapacity();
            releaseTerminatedReaders();
            if (requestedReaders <= 0) {
                return 0;
            }
            int acquiredSlots = 0;
            try {
                // A zero timeout respects queued waiters on a fair semaphore.
                if (!snapshotReaderSlots.tryAcquire(0, TimeUnit.SECONDS)) {
                    if (taskId == null) {
                        return 0;
                    }
                    awaitFirstSlot(taskId);
                }
                acquiredSlots = 1;

                // Start with whatever parallelism is available now.
                while (acquiredSlots < requestedReaders
                        && snapshotReaderSlots.tryAcquire(0, TimeUnit.SECONDS)) {
                    acquiredSlots++;
                }

                synchronized (this) {
                    if (closed) {
                        throw new CancellationException("Snapshot closed for job " + jobId);
                    }
                    availableSlots = acquiredSlots;
                    acquiredSlots = 0; // The quota now owns these slots.
                    return availableSlots;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CancellationException("Snapshot admission interrupted for job " + jobId);
            } finally {
                if (acquiredSlots > 0) {
                    snapshotReaderSlots.release(acquiredSlots);
                }
            }
        }

        private void awaitFirstSlot(String taskId) throws InterruptedException {
            synchronized (this) {
                if (closed) {
                    throw new CancellationException("Snapshot closed for job " + jobId);
                }
                waitingThread = Thread.currentThread();
            }
            try {
                LOG.info(
                        "CDC snapshot waiting for reader memory quota, jobId={}, taskId={}, reason={}",
                        jobId,
                        taskId,
                        getSnapshotQuotaWaitReason());
                waitingSnapshotTaskIds.add(taskId);
                snapshotReaderSlots.acquire();
            } finally {
                waitingSnapshotTaskIds.remove(taskId);
                synchronized (this) {
                    waitingThread = null;
                }
            }
        }

        public <R> ManagedReader<R> createSnapshotReader(
                Supplier<R> factory, Function<R, ExecutorService> closer) {
            // A connector may have terminated since the previous poll.
            releaseTerminatedReaders();
            synchronized (this) {
                if (closed || availableSlots == 0) {
                    return null;
                }
                availableSlots--;
            }
            try {
                Objects.requireNonNull(closer, "reader closer");
                R reader = Objects.requireNonNull(factory.get(), "created reader");
                return new ManagedReader<>(
                        CdcResourceManager.this, jobId, reader, closer, this::returnSlot);
            } catch (RuntimeException | Error failure) {
                returnSlot();
                throw failure;
            }
        }

        private synchronized void returnSlot() {
            if (closed) {
                snapshotReaderSlots.release();
            } else {
                availableSlots++;
            }
        }

        /** Release unused slots now. Active readers return theirs to the process on exit. */
        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                if (waitingThread != null) {
                    waitingThread.interrupt();
                }
                if (availableSlots > 0) {
                    snapshotReaderSlots.release(availableSlots);
                }
                availableSlots = 0;
            }
        }
    }
}
