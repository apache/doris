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

/**
 * When file splits are supplied in batch mode, splits are generated lazily and assigned in each call of `getNextBatch`.
 * `SplitGenerator` provides the file splits, and `FederationBackendPolicy` assigns these splits to backends.
 */
public class SplitAssignment {
    private static final Logger LOG = LogManager.getLogger(SplitAssignment.class);
    private final Set<Long> sources = new HashSet<>();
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
    private Split sampleSplit = null;
    private static final long FIRST_SPLIT_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);
    private long firstSplitStart;
    private boolean firstSplitTimerDeferred;
    private long firstSplitReady;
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
        start();
        awaitFirstSplit();
    }

    long nanoTime() {
        return System.nanoTime();
    }

    void start() throws UserException {
        start(false);
    }

    void start(boolean deferTimer) throws UserException {
        firstSplitTimerDeferred = deferTimer;
        splitGenerator.startSplit(backendPolicy.numBackends());
        if (!deferTimer) {
            firstSplitStart = nanoTime();
        }
    }

    // A prefetched scan spends no budget queued behind an earlier scan. Start the
    // clock once, when the worker starts planning or the planner needs this scan.
    public void startFirstSplitTimer() {
        synchronized (assignLock) {
            if (firstSplitTimerDeferred) {
                firstSplitStart = nanoTime();
                firstSplitTimerDeferred = false;
            }
        }
    }

    // Waiting for an earlier scan must neither extend this producer's deadline nor
    // turn a split published on time into a timeout when observed later.
    void awaitFirstSplit() throws UserException {
        startFirstSplitTimer();
        synchronized (assignLock) {
            while (exception == null && !isStopped.get()) {
                boolean ready = sampleSplit != null || scheduleFinished.get();
                long elapsed = (ready ? firstSplitReady : nanoTime()) - firstSplitStart;
                long remaining = FIRST_SPLIT_TIMEOUT_NANOS - elapsed;
                if (remaining < 0 || (!ready && remaining == 0)) {
                    throw new UserException("Failed to get first split after waiting for 30 seconds.");
                }
                if (ready) {
                    return;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(assignLock, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new UserException(e.getMessage(), e);
                }
            }
        }
        if (exception != null) {
            throw exception;
        }
    }

    public boolean needMoreSplit() {
        return !scheduleFinished.get() && !isStopped.get() && exception == null;
    }

    private void appendBatch(Multimap<Backend, Split> batch) throws UserException {
        for (Backend backend : batch.keySet()) {
            Collection<TScanRangeLocations> locations = createScanRanges(backend, batch.get(backend));
            for (TScanRangeLocations location : locations) {
                while (needMoreSplit() && !stoppedBackends.contains(backend.getId())) {
                    try {
                        if (getOrCreateAssignmentQueue(backend).offer(location, 100, TimeUnit.MILLISECONDS)) {
                            if (stoppedBackends.contains(backend.getId())) {
                                getOrCreateAssignmentQueue(backend).clear();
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
                firstSplitReady = nanoTime();
                assignLock.notifyAll();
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

    public void registerSource(long uniqueId) {
        sources.add(uniqueId);
    }

    public Set<Long> getSources() {
        return sources;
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

    private void notifyAssignment() {
        synchronized (assignLock) {
            assignLock.notifyAll();
        }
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
        BlockingQueue<TScanRangeLocations> splits = getOrCreateAssignmentQueue(backend);
        if (scheduleFinished.get() && splits.isEmpty() || isStopped.get()
                || stoppedBackends.contains(backend.getId())) {
            return null;
        }
        return splits;
    }

    public void setException(UserException e) {
        addUserException(e);
        notifyAssignment();
        Set<Runnable> listeners = new HashSet<>();
        synchronized (queueSpaceListeners) {
            queueSpaceListeners.values().forEach(listeners::addAll);
            queueSpaceListeners.clear();
        }
        listeners.forEach(Runnable::run);
    }

    private synchronized void addUserException(UserException e) {
        if (exception != null) {
            exception.addSuppressed(e);
        } else {
            exception = e;
        }
    }

    public void finishSchedule() {
        synchronized (assignLock) {
            if (!scheduleFinished.get() && sampleSplit == null) {
                firstSplitReady = nanoTime();
            }
            scheduleFinished.set(true);
        }
        notifyAssignment();
    }

    public void stop() {
        if (!isStopped.compareAndSet(false, true)) {
            return;
        }
        List<Closeable> resources;
        synchronized (closeableResources) {
            resources = new ArrayList<>(closeableResources);
            closeableResources.clear();
        }
        resources.forEach(this::closeResource);
        notifyAssignment();
    }

    public boolean isStop() {
        return isStopped.get();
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
