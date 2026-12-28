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

package org.apache.doris.datasource;

import org.apache.doris.common.UserException;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.base.Preconditions;
import com.google.common.collect.Multimap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * When file splits are supplied in batch mode, splits are generated lazily and assigned in each call of `getNextBatch`.
 * `SplitGenerator` provides the file splits, and `FederationBackendPolicy` assigns these splits to backends.
 */
public class SplitAssignment {
    public static final long DEFAULT_FIRST_SPLIT_WAIT_MS = 30000;
    private static final Logger LOG = LogManager.getLogger(SplitAssignment.class);
    private final Set<Long> sources = new HashSet<>();
    private boolean sourcesClosed;
    private final Set<Long> stoppedBackends = ConcurrentHashMap.newKeySet();
    private final FederationBackendPolicy backendPolicy;
    private final SplitGenerator splitGenerator;
    private final ConcurrentHashMap<Long, BlockingQueue<TScanRangeLocations>> assignment
            = new ConcurrentHashMap<>();
    private final SplitToScanRange splitToScanRange;
    private final Map<String, String> locationProperties;
    private final List<String> pathPartitionKeys;
    private final boolean fileCacheAdmission;
    private final int splitBatchSize;
    private final int queueCapacity;
    private final Object assignLock = new Object();

    private final AtomicLong generatedSplits = new AtomicLong();
    private final AtomicLong enumeratedFiles = new AtomicLong();
    private final AtomicLong processedPartitions = new AtomicLong();
    private final Set<SplitProducer> producers = ConcurrentHashMap.newKeySet();
    private volatile long totalPartitions = -1;
    private volatile Split sampleSplit;
    // Guarded by assignLock. A speculative scan can be ready before the planner reaches it.
    private long firstReadNanos;
    private long firstReadyNanos;
    private final AtomicBoolean isStopped = new AtomicBoolean(false);
    private final AtomicBoolean scheduleFinished = new AtomicBoolean(false);

    private volatile UserException exception = null;
    private final List<Closeable> closeableResources = new ArrayList<>();
    private final Map<Long, Set<Runnable>> queueSpaceListeners = new HashMap<>();

    // Preserve branch-4.2 defaults for generators without explicit session controls.
    // Hive and Hudi supply their configured batch and queue limits through the overload below.
    public SplitAssignment(FederationBackendPolicy backendPolicy, SplitGenerator splitGenerator,
            SplitToScanRange splitToScanRange, Map<String, String> locationProperties,
            List<String> pathPartitionKeys, boolean fileCacheAdmission) {
        this(backendPolicy, splitGenerator, splitToScanRange, locationProperties, pathPartitionKeys,
                fileCacheAdmission, 8, 1024);
    }

    public SplitAssignment(
            FederationBackendPolicy backendPolicy,
            SplitGenerator splitGenerator,
            SplitToScanRange splitToScanRange,
            Map<String, String> locationProperties,
            List<String> pathPartitionKeys,
            boolean fileCacheAdmission,
            int splitBatchSize,
            int queueCapacity) {
        Preconditions.checkArgument(splitBatchSize > 0, "Split batch size must be positive");
        Preconditions.checkArgument(queueCapacity > 0, "Split queue capacity must be positive");
        this.backendPolicy = backendPolicy;
        this.splitGenerator = splitGenerator;
        this.splitToScanRange = splitToScanRange;
        this.locationProperties = locationProperties;
        this.pathPartitionKeys = pathPartitionKeys;
        this.fileCacheAdmission = fileCacheAdmission;
        this.splitBatchSize = splitBatchSize;
        this.queueCapacity = queueCapacity;
    }

    public void init() throws UserException {
        init(DEFAULT_FIRST_SPLIT_WAIT_MS);
    }

    public void init(long timeoutMillis) throws UserException {
        Preconditions.checkArgument(timeoutMillis > 0, "First split wait must be positive");
        long startNanos = System.nanoTime();
        start();
        awaitFirstSplit(timeoutMillis, startNanos);
    }

    void start() throws UserException {
        try {
            if (needMoreSplit()) {
                splitGenerator.startSplit(backendPolicy.numBackends());
            }
        } catch (UserException | RuntimeException | Error e) {
            stop();
            throw e;
        }
    }

    // Called by the Iceberg producer immediately before reading its first batch.
    public void markFirstSplitStart() {
        synchronized (assignLock) {
            firstReadNanos = System.nanoTime();
        }
    }

    void awaitFirstSplit(long timeoutMillis) throws UserException {
        // Time spent queued behind an earlier scan does not consume the read budget.
        awaitFirstSplit(timeoutMillis, 0);
    }

    private void awaitFirstSplit(long timeoutMillis, long start) throws UserException {
        boolean deferred = start == 0;
        long budget = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            synchronized (assignLock) {
                if (deferred) {
                    start = firstReadNanos == 0 ? System.nanoTime() : firstReadNanos;
                }
                while (sampleSplit == null && needMoreSplit()) {
                    long remaining = budget - (System.nanoTime() - start);
                    if (remaining <= 0) {
                        throw firstSplitTimeout(timeoutMillis);
                    }
                    TimeUnit.NANOSECONDS.timedWait(assignLock, remaining);
                }
                // Only charge a deferred read until its first result, even if the preceding scan was slow.
                if (deferred && !isStop() && firstReadyNanos != 0 && firstReadyNanos - start >= budget) {
                    throw firstSplitTimeout(timeoutMillis);
                }
            }
            if (exception != null) {
                throw exception;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stop();
            throw new UserException("Interrupted while waiting for first split", e);
        } catch (UserException | RuntimeException | Error e) {
            stop();
            throw e;
        }
    }

    private UserException firstSplitTimeout(long timeoutMillis) {
        return new UserException("Failed to get first split after waiting for " + timeoutMillis
                + " ms (processed/total partitions: " + processedPartitions.get() + "/"
                + (totalPartitions < 0 ? "unknown" : totalPartitions)
                + ", enumerated files: " + enumeratedFiles.get()
                + ", generated splits: " + generatedSplits.get()
                + ", active producers: " + producers.size() + ")");
    }

    public void setTotalPartitions(long count) {
        totalPartitions = count;
    }

    public void recordFileEnumeration(long partitions, long files) {
        processedPartitions.addAndGet(partitions);
        enumeratedFiles.addAndGet(files);
    }

    public boolean needMoreSplit() {
        return !scheduleFinished.get() && !isStopped.get() && exception == null;
    }

    private void appendBatch(Multimap<Backend, Split> batch) throws UserException {
        for (Backend backend : batch.keySet()) {
            Collection<TScanRangeLocations> locations = createScanRanges(backend, batch.get(backend));
            for (TScanRangeLocations location : locations) {
                BlockingQueue<TScanRangeLocations> queue;
                synchronized (queueSpaceListeners) {
                    if (!needMoreSplit() || stoppedBackends.contains(backend.getId())) {
                        break;
                    }
                    queue = getOrCreateAssignmentQueue(backend);
                }
                while (needMoreSplit() && !stoppedBackends.contains(backend.getId())) {
                    try {
                        if (queue.offer(location, 100, TimeUnit.MILLISECONDS)) {
                            if (isStop() || stoppedBackends.contains(backend.getId())) {
                                queue.clear();
                            }
                            break;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        setException(new UserException("Interrupted while publishing scan splits", e));
                    }
                }
            }
        }
    }

    Multimap<Backend, Split> assignBatch(List<Split> splits) throws UserException {
        Preconditions.checkArgument(splits.size() <= splitBatchSize, "Producer batch exceeds split batch size");
        generatedSplits.addAndGet(splits.size());
        synchronized (assignLock) {
            return backendPolicy.computeScanRangeAssignment(splits);
        }
    }

    Deque<TScanRangeLocations> createScanRanges(Backend backend, Collection<Split> splits)
            throws UserException {
        Deque<TScanRangeLocations> locations = new ArrayDeque<>(splits.size());
        for (Split split : splits) {
            locations.add(splitToScanRange.getScanRange(backend, locationProperties, split, pathPartitionKeys,
                    fileCacheAdmission));
        }
        // Publish readiness after range conversion initializes the scan-level parameters.
        synchronized (assignLock) {
            if (sampleSplit == null) {
                sampleSplit = splits.iterator().next();
                signalReady();
            }
        }
        return locations;
    }

    boolean offerBatch(Backend backend, Deque<TScanRangeLocations> pending, Runnable resume) {
        // Coordinate the failed offer and listener registration with consumer notifications so
        // capacity released just before suspension cannot be missed.
        synchronized (queueSpaceListeners) {
            // An error/stop may race range conversion. Do not register a waiter after its wakeup.
            if (!needMoreSplit()) {
                return false;
            }
            if (stoppedBackends.contains(backend.getId())) {
                pending.clear();
                removeQueueSpaceListener(backend, resume);
                return true;
            }
            BlockingQueue<TScanRangeLocations> queue = getOrCreateAssignmentQueue(backend);
            while (!pending.isEmpty()) {
                if (!queue.offer(pending.peekFirst())) {
                    queueSpaceListeners.computeIfAbsent(backend.getId(), key -> new HashSet<>()).add(resume);
                    return false;
                }
                pending.removeFirst();
            }
            removeQueueSpaceListener(backend, resume);
            return true;
        }
    }

    public void stopBackend(long backendId) {
        Set<Runnable> listeners;
        synchronized (queueSpaceListeners) {
            stoppedBackends.add(backendId);
            BlockingQueue<TScanRangeLocations> queue = assignment.get(backendId);
            if (queue != null) {
                queue.clear();
            }
            listeners = queueSpaceListeners.remove(backendId);
        }
        if (listeners != null) {
            listeners.forEach(Runnable::run);
        }
        if (stoppedBackends.size() == backendPolicy.numBackends()) {
            stop();
        }
    }

    void removeQueueSpaceListener(Backend backend, Runnable listener) {
        synchronized (queueSpaceListeners) {
            Set<Runnable> listeners = queueSpaceListeners.get(backend == null ? null : backend.getId());
            if (listeners != null) {
                listeners.remove(listener);
                if (listeners.isEmpty()) {
                    queueSpaceListeners.remove(backend == null ? null : backend.getId());
                }
            }
        }
    }

    void notifyQueueSpace(Backend backend) {
        Set<Runnable> listeners;
        synchronized (queueSpaceListeners) {
            listeners = queueSpaceListeners.remove(backend == null ? null : backend.getId());
        }
        if (listeners != null) {
            listeners.forEach(Runnable::run);
        }
    }

    public synchronized void publishSource(SplitSource source, SplitSourceManager manager) throws UserException {
        if (exception != null) {
            throw exception;
        }
        if (sourcesClosed) {
            throw new UserException("Split source registration closed");
        }
        manager.registerSplitSource(source);
        sources.add(source.getUniqueId());
    }

    public synchronized void unregisterSources(SplitSourceManager manager) {
        sourcesClosed = true;
        sources.forEach(manager::removeSplitSource);
        sources.clear();
    }

    public Split getSampleSplit() {
        return sampleSplit;
    }

    public void addToQueue(List<Split> splits) throws UserException {
        for (int begin = 0; begin < splits.size() && needMoreSplit();) {
            int end = begin + Math.min(splitBatchSize, splits.size() - begin);
            List<Split> batchSplits = new ArrayList<>(splits.subList(begin, end));
            appendBatch(assignBatch(batchSplits));
            begin = end;
        }
    }

    public int getSplitBatchSize() {
        return splitBatchSize;
    }

    // Called under assignLock on the first split or successful EOF.
    private void signalReady() {
        if (firstReadyNanos == 0) {
            firstReadyNanos = System.nanoTime();
        }
        assignLock.notifyAll();
    }

    private void notifyConsumers() {
        for (BlockingQueue<TScanRangeLocations> queue : assignment.values()) {
            synchronized (queue) {
                queue.notifyAll();
            }
        }
    }

    private BlockingQueue<TScanRangeLocations> getOrCreateAssignmentQueue(Backend backend) {
        return assignment.computeIfAbsent(backend.getId(), be -> new LinkedBlockingQueue<>(queueCapacity));
    }

    public BlockingQueue<TScanRangeLocations> getAssignedSplits(Backend backend) throws UserException {
        if (exception != null) {
            throw exception;
        }
        synchronized (queueSpaceListeners) {
            if (isStopped.get() || stoppedBackends.contains(backend.getId())) {
                return null;
            }
            BlockingQueue<TScanRangeLocations> splits = getOrCreateAssignmentQueue(backend);
            return scheduleFinished.get() && splits.isEmpty() ? null : splits;
        }
    }

    public void setException(UserException e) {
        synchronized (this) {
            if (isStopped.get()) {
                return;
            }
            if (exception == null) {
                exception = e;
            } else if (exception != e) {
                exception.addSuppressed(e);
            }
        }
        stop();
    }

    public void finishSchedule() {
        // Publish EOF and its timestamp together, just like the first non-empty batch.
        synchronized (assignLock) {
            signalReady();
            scheduleFinished.set(true);
        }
        notifyConsumers();
    }

    public void stop() {
        synchronized (this) {
            if (!isStopped.compareAndSet(false, true)) {
                return;
            }
        }
        synchronized (assignLock) {
            assignLock.notifyAll();
        }
        notifyConsumers();
        synchronized (queueSpaceListeners) {
            queueSpaceListeners.clear();
            assignment.values().forEach(BlockingQueue::clear);
            assignment.clear();
        }
        List<Closeable> resources;
        synchronized (closeableResources) {
            resources = new ArrayList<>(closeableResources);
            closeableResources.clear();
        }
        resources.forEach(this::closeResource);
    }

    public boolean isStop() {
        return isStopped.get();
    }

    boolean addProducer(SplitProducer producer) {
        synchronized (closeableResources) {
            if (!needMoreSplit()) {
                return false;
            }
            producers.add(producer);
            closeableResources.add(producer);
            return true;
        }
    }

    void producerFinished(SplitProducer producer) {
        removeCloseable(producer);
        producers.remove(producer);
    }

    public void addCloseable(Closeable resource) {
        synchronized (closeableResources) {
            if (!isStop()) {
                closeableResources.add(resource);
                return;
            }
        }
        closeResource(resource);
    }

    public void removeCloseable(Closeable resource) {
        synchronized (closeableResources) {
            closeableResources.remove(resource);
        }
    }

    private void closeResource(Closeable resource) {
        try {
            resource.close();
        } catch (Exception e) {
            LOG.warn("close resource error:{}", e.getMessage(), e);
        }
    }
}
