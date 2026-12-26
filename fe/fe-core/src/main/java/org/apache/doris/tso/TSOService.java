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

package org.apache.doris.tso;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.IncrWindowNotReadyException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.CountingDataOutputStream;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.journal.local.LocalJournal;
import org.apache.doris.metric.GaugeMetric;
import org.apache.doris.metric.Metric.MetricUnit;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.persist.EditLog;

import com.google.common.base.Preconditions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

public class TSOService extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(TSOService.class);

    // Global timestamp with physical time and logical counter
    private final TSOTimestamp globalTimestamp = new TSOTimestamp();
    // Lock for thread-safe access to global timestamp
    private final ReentrantLock lock = new ReentrantLock();
    // Guard value for time window updates (in milliseconds)
    private static final long UPDATE_TIME_WINDOW_GUARD = 1;

    private final AtomicBoolean isInitialized = new AtomicBoolean(false);
    private final AtomicBoolean fatalClockBackwardReported = new AtomicBoolean(false);
    private volatile TSOServiceState durableState = new TSOServiceState(0, 0);
    private final TSOTransactionTracker transactionTracker = new TSOTransactionTracker(lock);
    private long pendingCalibrationPhysicalTime;
    private long pendingCalibrationWindowEnd;
    private long lastPersistNanos;

    /**
     * Immutable snapshot of the current TSO service status.
     */
    public static final class TSOStatusSnapshot {
        private final boolean initialized;
        private final long currentTso;
        private final long windowEndPhysicalTimeMs;
        private final long committedTso;

        public TSOStatusSnapshot(boolean initialized, long currentTso, long windowEndPhysicalTimeMs) {
            this(initialized, currentTso, windowEndPhysicalTimeMs, 0);
        }

        public TSOStatusSnapshot(boolean initialized, long currentTso, long windowEndPhysicalTimeMs,
                long committedTso) {
            this.initialized = initialized;
            this.currentTso = currentTso;
            this.windowEndPhysicalTimeMs = windowEndPhysicalTimeMs;
            this.committedTso = committedTso;
        }

        public long getCommittedTso() {
            return committedTso;
        }

        public boolean isInitialized() {
            return initialized;
        }

        public long getCurrentTso() {
            return currentTso;
        }

        public long getWindowEndPhysicalTimeMs() {
            return windowEndPhysicalTimeMs;
        }
    }

    private static final class TSOClockBackwardException extends RuntimeException {
        private TSOClockBackwardException(String message) {
            super(message);
        }
    }

    /**
     * Constructor initializes the TSO service with update interval
     */
    public TSOService() {
        super("TSO-service", Config.tso_service_update_interval_ms);
    }

    public void registerMetrics() {
        Map<String, LongSupplier> gauges = new LinkedHashMap<>();
        gauges.put("tso_committed", () -> durableState.getCommittedTso());
        gauges.put("tso_window_end_physical_time", () -> durableState.getWindowEndPhysicalTimeMs());
        gauges.put("tso_pending_transactions", transactionTracker::getPendingCount);
        gauges.put("tso_oldest_pending_tso", transactionTracker::getOldestPendingTso);
        gauges.put("tso_oldest_pending_txn_id", transactionTracker::getOldestPendingTxnId);
        gauges.put("tso_oldest_pending_age_ms", transactionTracker::getOldestPendingAgeMs);
        gauges.forEach((name, value) -> MetricRepo.DORIS_METRIC_REGISTER.addMetrics(
                new GaugeMetric<Long>(name, MetricUnit.NOUNIT, name) {
                    @Override
                    public Long getValue() {
                        return value.getAsLong();
                    }
                }));
    }

    /**
     * Periodically update timestamp after catalog is ready
     * This method is called by the MasterDaemon framework
     */
    @Override
    protected void runAfterCatalogReady() {
        Env env = Env.getCurrentEnv();
        if (!isTsoEnabled() || env == null || !env.isReady() || !env.isMaster()) {
            deactivate();
            return;
        }
        int maxUpdateRetryCount = Math.max(1, Config.tso_max_update_retry_count);
        boolean updated = false;
        Throwable lastFailure = null;
        if (!isInitialized.get()) {
            for (int i = 0; i < maxUpdateRetryCount; i++) {
                if (isInitialized.get()) {
                    break;
                }
                LOG.info("TSO service timestamp is not calibrated, start calibrate timestamp");
                try {
                    calibrateTimestamp();
                } catch (TSOClockBackwardException e) {
                    lastFailure = e;
                    if (fatalClockBackwardReported.compareAndSet(false, true)) {
                        LOG.error("TSO service calibrate timestamp failed due to clock backward beyond threshold", e);
                        throw e;
                    }
                    return;
                } catch (Exception e) {
                    lastFailure = e;
                    LOG.warn("TSO service calibrate timestamp failed", e);
                }
                if (!isInitialized.get()) {
                    try {
                        sleep(Config.tso_service_update_interval_ms);
                    } catch (InterruptedException ie) {
                        LOG.warn("TSO service sleep interrupted", ie);
                        Thread.currentThread().interrupt();
                    }
                }
            }
            if (!isInitialized.get()) {
                return;
            }
        }

        for (int i = 0; i < maxUpdateRetryCount; i++) {
            try {
                updateTimestamp();
                updated = true;
                break;
            } catch (Exception e) {
                lastFailure = e;
                LOG.warn("TSO service update timestamp failed, retry: {}", i, e);
                if (MetricRepo.isInit) {
                    MetricRepo.COUNTER_TSO_CLOCK_UPDATE_FAILED.increase(1L);
                }
                try {
                    sleep(Config.tso_service_update_interval_ms);
                } catch (InterruptedException ie) {
                    LOG.warn("TSO service sleep interrupted", ie);
                    Thread.currentThread().interrupt();
                }
            }
        }

        if (updated) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("TSO service updated timestamp");
            }
        } else if (lastFailure != null) {
            LOG.warn("TSO service update timestamp failed after {} retries",
                    maxUpdateRetryCount, lastFailure);
        } else {
            LOG.warn("TSO service update timestamp failed after {} retries", maxUpdateRetryCount);
        }
    }

    /**
     * Generate a single TSO timestamp
     *
     * @return Composed TSO timestamp combining physical time and logical counter
     * @throws RuntimeException if TSO is not calibrated or other errors occur
     */
    public long getTSO() {
        return getTSO(null, Collections.emptySet());
    }

    public long getCommitTSO(long dbId, long txnId, Set<Long> tableIds) {
        return getTSO(Pair.of(dbId, txnId), tableIds);
    }

    public long getCommitTSOAfterFence(long dbId, long txnId, Set<Long> tableIds,
            long rejectedTso, long fenceTso) {
        return getTSO(Pair.of(dbId, txnId), tableIds, rejectedTso, fenceTso);
    }

    public void markTxnFinished(long dbId, long txnId) {
        transactionTracker.markTxnFinished(dbId, txnId);
    }

    public void abandonCommitTso(long dbId, long txnId, long tso) {
        transactionTracker.abandonCommitTso(dbId, txnId, tso);
    }

    public void fenceAndAbandonCommitTso(long dbId, long txnId, long tso) throws UserException {
        try {
            long effectiveFenceTso = Env.getCurrentEnv().getGlobalTransactionMgr().advanceTsoFence(tso);
            Preconditions.checkState(effectiveFenceTso >= tso, "MetaService TSO fence must not regress");
            transactionTracker.abandonCommitTso(dbId, txnId, tso);
        } catch (Exception e) {
            deactivate();
            throw new UserException("Failed to fence an uncertain commit TSO", e);
        }
    }

    private long getTSO(Pair<Long, Long> transactionIdentity, Set<Long> tableIds) {
        return getTSO(transactionIdentity, tableIds, -1, -1);
    }

    private long getTSO(Pair<Long, Long> transactionIdentity, Set<Long> tableIds,
            long rejectedTso, long fenceTso) {
        if (!isTsoEnabled()) {
            throw new RuntimeException("TSO feature is disabled, please check enable_feature_changelog");
        }
        if (!isInitialized.get()) {
            throw new RuntimeException("TSO timestamp is not calibrated, please check");
        }
        int maxGetTSORetryCount = Math.max(1, Config.tso_max_get_retry_count);
        RuntimeException lastFailure = null;
        for (int i = 0; i < maxGetTSORetryCount; i++) {
            // Wait for environment to be ready and ensure we're running on master FE
            Env env = Env.getCurrentEnv();
            if (env == null || !env.isReady()) {
                LOG.warn("TSO service wait for catalog ready");
                lastFailure = new RuntimeException("Env is null or not ready");
                try {
                    sleep(200);
                } catch (InterruptedException ie) {
                    LOG.warn("TSO service sleep interrupted", ie);
                    Thread.currentThread().interrupt();
                }
                continue;
            } else if (!env.isMaster()) {
                LOG.warn("TSO service only run on master FE");
                if (fenceTso > 0) {
                    throw new RuntimeException(
                            "TXN_COMMIT_TSO_EXPIRED: retry the commit through the current master FE");
                }
                lastFailure = new RuntimeException("Current FE is not master");
                try {
                    sleep(200);
                } catch (InterruptedException ie) {
                    LOG.warn("TSO service sleep interrupted", ie);
                    Thread.currentThread().interrupt();
                }
                continue;
            }

            Pair<Long, Long> pair = generateTSO(transactionIdentity, tableIds, rejectedTso, fenceTso);
            long physical = pair.first;
            long logical = pair.second;

            if (physical == 0) {
                throw new RuntimeException("TSO timestamp is not calibrated, please check");
            }

            // Check for logical counter overflow
            if (logical > TSOTimestamp.MAX_LOGICAL_COUNTER) {
                LOG.warn("TSO timestamp logical counter overflow, please check");
                lastFailure = new RuntimeException("TSO timestamp logical counter overflow");
                try {
                    sleep(Config.tso_service_update_interval_ms);
                } catch (InterruptedException ie) {
                    LOG.warn("TSO service sleep interrupted", ie);
                    Thread.currentThread().interrupt();
                }
                continue;
            }
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TSO_CLOCK_GET_SUCCESS.increase(1L);
            }
            return TSOTimestamp.composeRealTso(physical, logical);
        }
        throw new RuntimeException("Failed to get TSO after " + maxGetTSORetryCount + " retries", lastFailure);
    }

    /**
     * Get the current composed TSO timestamp
     *
     * @return Current TSO timestamp combining physical time and logical counter
     */
    public long getCurrentTSO() {
        lock.lock();
        try {
            return globalTimestamp.composeTimestamp();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Get a read-only snapshot of the TSO service status without allocating a new TSO timestamp.
     *
     * @return Current initialization state, composed TSO, and window end physical time
     */
    public TSOStatusSnapshot getStatusSnapshot() {
        lock.lock();
        try {
            TSOServiceState state = durableState;
            return new TSOStatusSnapshot(isInitialized.get(), globalTimestamp.composeTimestamp(),
                    state.getWindowEndPhysicalTimeMs(), state.getCommittedTso());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Get the live safe read TSO watermark for each requested {@code (dbId, tableId)} pair without allocating a new
     * TSO. Every in-flight commit registered in {@link TSOTransactionTracker} for a table strictly bounds that table's
     * returned TSO to {@code oldestPendingTso - 1}, so any commit not yet visible in MetaService must have a strictly
     * greater commit TSO.
     *
     * @return map of {@code (dbId, tableId)} to live safe read TSO, or an empty map when TSO is not initialized
     */
    public Map<Pair<Long, Long>, Long> getLiveCommittedTsos(Collection<Pair<Long, Long>> dbTablePairs) {
        if (dbTablePairs == null || dbTablePairs.isEmpty()) {
            return Collections.emptyMap();
        }
        lock.lock();
        try {
            if (!isInitialized.get()) {
                return Collections.emptyMap();
            }
            return transactionTracker.liveCommittedTsos(globalTimestamp.composeTimestamp(), dbTablePairs);
        } finally {
            lock.unlock();
        }
    }

    /** Establish a bounded cloud read on the master without draining unrelated or later transactions. */
    public TSOStatusSnapshot waitForReadableWindow(Map<Long, List<Long>> dbToTableIds,
            long endTimestampMs, long timeoutMs) throws UserException {
        long startNanos = System.nanoTime();
        lock.lock();
        try {
            TSOStatusSnapshot snapshot = getStatusSnapshot();
            if (!snapshot.isInitialized()) {
                throw new UserException("TSO timestamp is not calibrated, please check");
            }
            if (endTimestampMs > TSOTimestamp.extractPhysicalTime(snapshot.getCurrentTso())) {
                throw windowError(ErrorCode.ERR_INCR_WINDOW_NOT_READY, "END_AFTER_CURRENT_TSO",
                        endTimestampMs, snapshot, timeoutMs);
            }
            if (snapshot.getCommittedTso() > 0
                    && endTimestampMs <= TSOTimestamp.extractPhysicalTime(snapshot.getCommittedTso())) {
                return snapshot;
            }
            // Logical zero matches the BE upper boundary for the physical interval [start, end).
            TSOTransactionTracker.WaitResult result = transactionTracker.awaitTransactions(dbToTableIds,
                    TSOTimestamp.composePhysicalTimestamp(endTimestampMs),
                    TimeUnit.MILLISECONDS.toNanos(timeoutMs) - (System.nanoTime() - startNanos));
            snapshot = getStatusSnapshot();
            if (result == TSOTransactionTracker.WaitResult.RESET) {
                throw windowError(ErrorCode.ERR_INCR_WINDOW_NOT_READY, "TSO_MASTER_CHANGED",
                        endTimestampMs, snapshot, timeoutMs);
            }
            if (!Env.getCurrentEnv().isMaster()) {
                throw windowError(ErrorCode.ERR_INCR_WINDOW_NOT_READY, "TSO_MASTER_CHANGED",
                        endTimestampMs, snapshot, timeoutMs);
            }
            if (result == TSOTransactionTracker.WaitResult.TIMED_OUT) {
                throw windowError(ErrorCode.ERR_INCR_VISIBLE_WAIT_TIMEOUT, "VISIBLE_WAIT_TIMEOUT",
                        endTimestampMs, snapshot, timeoutMs);
            }
            return snapshot;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UserException("interrupted while waiting for incremental read transactions", e);
        } finally {
            lock.unlock();
        }
    }

    private IncrWindowNotReadyException windowError(ErrorCode code, String reason, long endTimestampMs,
            TSOStatusSnapshot snapshot, long timeoutMs) {
        return new IncrWindowNotReadyException(code, reason, endTimestampMs, snapshot.getCurrentTso(),
                snapshot.getCommittedTso(), Config.tso_service_window_duration_ms, timeoutMs);
    }

    /**
     * Calibrate the TSO timestamp when service starts
     * This ensures the timestamp is consistent with the last persisted value
     *
     * Algorithm:
     * - If Tnow - Tlast < 1ms, then Tnext = Tlast + 1
     * - Otherwise Tnext = Tnow
     */
    private void calibrateTimestamp() throws UserException {
        if (isInitialized.get()) {
            return;
        }
        // Check if Env is ready before calibration
        Env env = Env.getCurrentEnv();
        if (env == null || !env.isReady() || !env.isMaster()) {
            LOG.warn("Env is not ready or not master, skip TSO timestamp calibration");
            return;
        }

        long timeLast = durableState.getWindowEndPhysicalTimeMs(); // Last timestamp from image/editlog replay
        long timeNow = System.currentTimeMillis() + Config.tso_time_offset_debug_mode;
        long nextPhysicalTime;
        long timeWindowEnd;
        lock.lock();
        try {
            nextPhysicalTime = pendingCalibrationPhysicalTime;
            timeWindowEnd = pendingCalibrationWindowEnd;
        } finally {
            lock.unlock();
        }
        if (nextPhysicalTime == 0) {
            long backwardMs = timeLast - timeNow;
            if (backwardMs > Config.tso_clock_backward_startup_threshold_ms) {
                throw new TSOClockBackwardException("TSO clock backward too much during calibration, backwardMs="
                        + backwardMs + ", thresholdMs=" + Config.tso_clock_backward_startup_threshold_ms
                        + ", lastWindowEndTSO=" + timeLast + ", currentMillis=" + timeNow);
            }
            // Calculate next physical time to ensure monotonicity.
            nextPhysicalTime = timeNow - timeLast < 1 ? timeLast + 1 : timeNow;
            timeWindowEnd = persistCalibrationWindow(nextPhysicalTime);
        } else {
            Preconditions.checkState(timeWindowEnd > nextPhysicalTime,
                    "pending calibration window must cover its TSO");
        }

        long proposedFenceTso;
        while (true) {
            proposedFenceTso = TSOTimestamp.composePhysicalTimestamp(nextPhysicalTime);
            if (!Config.isCloudMode()) {
                break;
            }
            long effectiveFenceTso = env.getGlobalTransactionMgr().advanceTsoFence(proposedFenceTso);
            Preconditions.checkState(effectiveFenceTso >= proposedFenceTso,
                    "MetaService TSO fence must not regress");
            if (effectiveFenceTso == proposedFenceTso) {
                break;
            }
            nextPhysicalTime = TSOTimestamp.extractPhysicalTime(effectiveFenceTso) + 1;
            timeWindowEnd = persistCalibrationWindow(nextPhysicalTime);
        }
        lock.lock();
        try {
            pendingCalibrationPhysicalTime = 0;
            pendingCalibrationWindowEnd = 0;
        } finally {
            lock.unlock();
        }
        isInitialized.set(true);
        fatalClockBackwardReported.set(false);

        LOG.info("TSO timestamp calibrated: lastTimestamp={}, currentMillis={}, nextPhysicalTime={}, "
                        + "timeWindowEnd={}, fenceTso={}",
                timeLast, timeNow, nextPhysicalTime, timeWindowEnd, proposedFenceTso);
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_TSO_CLOCK_CALCULATED.increase(1L);
        }
    }

    private long persistCalibrationWindow(long physicalTime) {
        lock.lock();
        try {
            transactionTracker.reset();
        } finally {
            lock.unlock();
        }

        // Persist the allocation window before publishing its inclusive commit fence.
        long windowEnd = physicalTime + Config.tso_service_window_duration_ms;
        writeTimestampToBDBJE(windowEnd);
        setTSOPhysical(physicalTime, true);
        lock.lock();
        try {
            pendingCalibrationPhysicalTime = physicalTime;
            pendingCalibrationWindowEnd = windowEnd;
        } finally {
            lock.unlock();
        }
        return windowEnd;
    }

    /**
     * Update timestamp periodically to maintain time window
     * This method handles various time-related issues:
     * 1. Clock drift detection
     * 2. Clock backward detection
     * 3. Logical counter overflow handling
     * 4. Time window renewal
     */
    private void updateTimestamp() {
        // Check if Env is ready
        Env env = Env.getCurrentEnv();
        if (env == null || !env.isReady() || !env.isMaster()) {
            LOG.warn("Env is not ready or not master, skip TSO timestamp update");
            return;
        }

        // 1. Check if TSO has been calibrated
        long currentTime = System.currentTimeMillis() + Config.tso_time_offset_debug_mode;
        long prevPhysicalTime = 0;
        long prevLogicalCounter = 0;

        lock.lock();
        try {
            prevPhysicalTime = globalTimestamp.getPhysicalTimestamp();
            prevLogicalCounter = globalTimestamp.getLogicalCounter();
        } finally {
            lock.unlock();
        }

        if (prevPhysicalTime == 0) {
            LOG.error("TSO timestamp is not calibrated, please check");
            return;
        }

        // 2. Check for serious clock issues
        long timeLag = currentTime - prevPhysicalTime;
        if (timeLag >= 3 * Config.tso_service_update_interval_ms) {
            // Clock drift (time difference too large), log clearly and trigger corresponding metric
            LOG.warn("TSO clock drift detected, lastPhysicalTime={}, currentTime={}, "
                            + "timeLag={} (exceeds 3 * update interval {})",
                    prevPhysicalTime, currentTime, timeLag, 3 * Config.tso_service_update_interval_ms);
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TSO_CLOCK_DRIFT_DETECTED.increase(1L);
            }
        } else if (timeLag < 0) {
            // Clock backward (current time earlier than last recorded time)
            // log clearly and trigger corresponding metric
            LOG.warn("TSO clock backward detected, lastPhysicalTime={}, currentTime={}, "
                            + "timeLag={} (current time is earlier than last physical time)",
                    prevPhysicalTime, currentTime, timeLag);
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TSO_CLOCK_BACKWARD_DETECTED.increase(1L);
            }
        }

        // 3. Update time based on conditions
        long nextPhysicalTime = prevPhysicalTime;
        if (timeLag > UPDATE_TIME_WINDOW_GUARD) {
            // Align physical time to current time
            nextPhysicalTime = currentTime;
        } else if (Config.enable_tso_forward_when_counter_full
                && prevLogicalCounter > TSOTimestamp.MAX_LOGICAL_COUNTER / 2) {
            // Logical counter nearly full → advance to next millisecond
            nextPhysicalTime = prevPhysicalTime + 1;
        } else {
            // Logical counter not nearly full → just increment logical counter
            // do nothing
        }

        // 4. Check if time window right boundary needs renewal
        if ((durableState.getWindowEndPhysicalTimeMs() - nextPhysicalTime) <= UPDATE_TIME_WINDOW_GUARD
                || System.nanoTime() - lastPersistNanos
                        >= TimeUnit.MILLISECONDS.toNanos(Config.tso_service_window_duration_ms)) {
            long nextWindowEnd = Math.max(durableState.getWindowEndPhysicalTimeMs(),
                    nextPhysicalTime + Config.tso_service_window_duration_ms);
            writeTimestampToBDBJE(nextWindowEnd);
        }

        // 5. Update global timestamp
        setTSOPhysical(nextPhysicalTime, false);
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_TSO_CLOCK_UPDATED.increase(1L);
        }
    }

    /**
     * Write the right boundary of TSO time window to BDBJE for persistence
     *
     * @param timestamp The timestamp to write
     */
    private void writeTimestampToBDBJE(long timestamp) {
        if (!isTsoEnabled()) {
            LOG.debug("TSO timestamp {} is not persisted to journal, "
                    + "please check if enable_feature_changelog is set to true",
                    new TSOTimestamp(timestamp, 0));
            return;
        }

        // Check if Env is ready
        Env env = Env.getCurrentEnv();
        if (env == null) {
            throw new RuntimeException("Env is null, failed to write TSO timestamp to BDBJE, timestamp="
                    + timestamp);
        }

        // Check if Env is ready and is master
        if (!env.isReady()) {
            throw new RuntimeException("Env is not ready, failed to write TSO timestamp to BDBJE, timestamp="
                    + timestamp);
        }

        if (!env.isMaster()) {
            throw new RuntimeException("Current node is not master, failed to write TSO timestamp to BDBJE, "
                    + "timestamp=" + timestamp);
        }

        TSOServiceState nextState;
        lock.lock();
        try {
            long committedTso = Config.isCloudMode()
                    ? transactionTracker.candidateCommittedTso(globalTimestamp.composeTimestamp(),
                            durableState.getCommittedTso()) : 0;
            nextState = new TSOServiceState(timestamp, committedTso);
        } finally {
            lock.unlock();
        }

        // Check if EditLog is available
        EditLog editLog = env.getEditLog();
        if (editLog == null) {
            throw new RuntimeException("EditLog is null, failed to write TSO timestamp to BDBJE, timestamp="
                    + timestamp);
        }

        // Additional check to ensure EditLog's journal is properly initialized
        if (editLog.getJournal() == null) {
            throw new RuntimeException("EditLog's journal is null, failed to write TSO timestamp to BDBJE, "
                    + "timestamp=" + timestamp);
        }

        if (editLog.getJournal() instanceof LocalJournal) {
            if (!((LocalJournal) editLog.getJournal()).isReadyToFlush()) {
                throw new RuntimeException("EditLog's journal is not ready to flush, failed to write TSO "
                        + "timestamp to BDBJE, timestamp=" + timestamp);
            }
        }

        long persistStartNanos = System.nanoTime();
        try {
            editLog.logTSOTimestampWindowEnd(nextState);
            // Readers must never observe a candidate that has not survived a journal write.
            durableState = nextState;
            lastPersistNanos = System.nanoTime();
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TSO_STATE_PERSISTED.increase(1L);
            }
        } catch (Exception e) {
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TSO_STATE_PERSIST_FAILED.increase(1L);
            }
            throw new RuntimeException("Failed to write TSO timestamp to BDBJE, timestamp=" + timestamp, e);
        } finally {
            if (MetricRepo.isInit) {
                MetricRepo.HISTO_TSO_STATE_PERSIST_LATENCY.update(
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - persistStartNanos));
            }
        }
    }

    /**
     * Generate a single TSO timestamp by incrementing the logical counter
     *
     * @return Pair of (physicalTime, updatedLogicalCounter) for the base timestamp
     */
    private Pair<Long, Long> generateTSO() {
        return generateTSO(null, Collections.emptySet());
    }

    private Pair<Long, Long> generateTSO(Pair<Long, Long> transactionIdentity, Set<Long> tableIds) {
        return generateTSO(transactionIdentity, tableIds, -1, -1);
    }

    private Pair<Long, Long> generateTSO(Pair<Long, Long> transactionIdentity, Set<Long> tableIds,
            long rejectedTso, long fenceTso) {
        lock.lock();
        try {
            if (!isTsoEnabled() || !isInitialized.get()) {
                return Pair.of(0L, 0L);
            }
            long physicalTime = globalTimestamp.getPhysicalTimestamp();
            if (physicalTime == 0) {
                return Pair.of(0L, 0L);
            }
            if (fenceTso > 0 && globalTimestamp.composeTimestamp() < fenceTso) {
                throw new RuntimeException("TXN_COMMIT_TSO_EXPIRED: local TSO "
                        + globalTimestamp.composeTimestamp() + " is behind MetaService fence " + fenceTso);
            }
            long logicalCounter = globalTimestamp.getLogicalCounter();
            if (logicalCounter >= TSOTimestamp.MAX_LOGICAL_COUNTER) {
                return Pair.of(physicalTime, logicalCounter + 1);
            }
            long nextLogical = logicalCounter + 1;
            globalTimestamp.setLogicalCounter(nextLogical);
            if (transactionIdentity != null) {
                long tso = TSOTimestamp.composeRealTso(physicalTime, nextLogical);
                if (fenceTso > 0) {
                    transactionTracker.replaceFenced(transactionIdentity, rejectedTso, fenceTso,
                            tso, System.nanoTime(), tableIds);
                } else {
                    transactionTracker.register(transactionIdentity, tso, System.nanoTime(), tableIds);
                }
            }
            return Pair.of(physicalTime, nextLogical);
        } finally {
            lock.unlock();
        }
    }

    private void deactivate() {
        lock.lock();
        try {
            if (isInitialized.getAndSet(false)) {
                transactionTracker.reset();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Set the physical time component of the global timestamp
     *
     * @param next New physical time value
     * @param force Whether to force update even if physical time is zero
     */
    private void setTSOPhysical(long next, boolean force) {
        lock.lock();
        try {
            // Do not update the zero physical time if the `force` flag is false.
            if (!force && globalTimestamp.getPhysicalTimestamp() == 0) {
                return;
            }
            if (next - globalTimestamp.getPhysicalTimestamp() > 0) {
                globalTimestamp.setPhysicalTimestamp(next);
                globalTimestamp.setLogicalCounter(0L);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Replay handler for TSO window end timestamp from edit log.
     * This method updates TSO service state.
     * It is safe to call during checkpoint replay when TSOService may not be initialized.
     *
     * @param windowEnd New window end physical time
     */
    public void replayWindowEndTSO(TSOServiceState state) {
        durableState = state;
    }

    public long getWindowEndTSO() {
        return durableState.getWindowEndPhysicalTimeMs();
    }

    public long saveTSO(CountingDataOutputStream dos, long checksum) throws IOException {
        if (!isTsoEnabled()) {
            return checksum;
        }
        TSOServiceState state = durableState;
        long currentWindowEnd = state.getWindowEndPhysicalTimeMs();
        if (currentWindowEnd <= 0) {
            return checksum;
        }
        state.write(dos);
        checksum ^= currentWindowEnd;
        LOG.info("Save TSO window end {} and committed TSO {} to image", currentWindowEnd, state.getCommittedTso());
        return checksum;
    }

    public long loadTSO(DataInputStream dis, long checksum) throws IOException {
        TSOServiceState state = TSOServiceState.read(dis);
        durableState = state;
        long newChecksum = checksum ^ state.getWindowEndPhysicalTimeMs();
        LOG.info("Finished replay TSO windowEndTSO {} from image", durableState.getWindowEndPhysicalTimeMs());
        return newChecksum;
    }

    /**
     * Returns whether TSO is globally enabled by the changelog feature switch.
     */
    private boolean isTsoEnabled() {
        return Config.enable_feature_changelog;
    }
}
