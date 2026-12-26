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

package org.apache.doris.changelog;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.stream.OlapStreamMonitorCollector;
import org.apache.doris.catalog.stream.StreamPendingAgeTracker;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.MasterDaemon;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Samples IVM refresh summaries and OLAP table streams independently of the metrics scrape path. */
public class ChangelogMonitor extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(ChangelogMonitor.class);
    private static final long CHECK_INTERVAL_MS = 1000;
    // Publish completed stream samples in bounded batches (or once per second) so large clusters
    // avoid O(N^2) snapshot rebuilds while still publishing early healthy streams before slow work.
    private static final int STREAM_PUBLISH_BATCH_SIZE = 128;
    private static final long STREAM_PUBLISH_FLUSH_NANOS = TimeUnit.SECONDS.toNanos(1);

    @FunctionalInterface
    interface StreamCollector {
        List<ChangelogMonitorSnapshot.StreamHealth> collect(Env env, LongSupplier wallClockMs,
                LongSupplier nanoClock, StreamPendingAgeTracker tracker,
                Map<Long, ChangelogMonitorSnapshot.StreamHealth> previousByStreamId,
                Consumer<ChangelogMonitorSnapshot.StreamHealth> onStreamSampled,
                BooleanSupplier cancelled);
    }

    private final Env env;
    private final StreamCollector streamCollector;
    private final ExecutorService streamExecutor;
    private volatile SamplingState state = new SamplingState();

    private static class SamplingState {
        private final Object publishLock = new Object();
        private long lastIvmRoundNanos;
        private boolean ivmHasRun;
        private long lastStreamRoundNanos;
        private boolean streamHasRun;
        private final AtomicBoolean streamInFlight = new AtomicBoolean(false);
        private volatile ChangelogMonitorSnapshot snapshot;
        private final StreamPendingAgeTracker pendingAgeTracker = new StreamPendingAgeTracker();
        private List<ChangelogMonitorSnapshot.IvmRefresh> lastIvmRefreshes = Collections.emptyList();
        private Map<Long, ChangelogMonitorSnapshot.StreamHealth> lastStreamHealths = Collections.emptyMap();
    }

    public ChangelogMonitor(Env env) {
        this(env, OlapStreamMonitorCollector::collectIncremental);
    }

    ChangelogMonitor(Env env, StreamCollector streamCollector) {
        super("changelog-monitor", CHECK_INTERVAL_MS);
        this.env = env;
        this.streamCollector = streamCollector;
        this.streamExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "changelog-monitor-stream-collector");
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    protected void runAfterCatalogReady() {
        sampleAsyncStream(System.nanoTime(), System::currentTimeMillis, System::nanoTime);
    }

    void sample(long nowNanos) {
        sample(nowNanos, System::currentTimeMillis, () -> nowNanos);
    }

    void sample(long nowNanos, long nowWallMs) {
        sample(nowNanos, () -> nowWallMs, () -> nowNanos);
    }

    /** Synchronous sampling used by deterministic unit tests. */
    void sample(long nowNanos, LongSupplier wallClockMs, LongSupplier nanoClock) {
        SamplingState current = state;
        if (!isActive()) {
            clearState(current);
            return;
        }
        long interval = TimeUnit.SECONDS.toNanos(Math.max(1, Config.changelog_monitor_interval_seconds));
        if (current.ivmHasRun && nowNanos - current.lastIvmRoundNanos < interval) {
            return;
        }
        current.ivmHasRun = true;
        current.lastIvmRoundNanos = nowNanos;
        current.streamHasRun = true;
        current.lastStreamRoundNanos = nowNanos;
        try {
            ChangelogMonitorSnapshot next = collect(current, wallClockMs, nanoClock);
            if (next != null) {
                synchronized (current.publishLock) {
                    if (current == state) {
                        current.lastIvmRefreshes = next.ivmRefreshes();
                        current.lastStreamHealths = next.streamHealthById();
                        current.snapshot = next;
                    }
                }
            }
        } catch (RuntimeException e) {
            LOG.warn("Failed to collect a changelog monitor snapshot", e);
            handleStreamFailure(current);
        }
    }

    /**
     * Daemon sampling path: IVM refresh summaries are collected and published synchronously on their
     * own cadence, while OLAP stream collection runs on a dedicated daemon thread so stalled Cloud
     * MetaService RPCs never delay IVM metric publication.
     */
    void sampleAsyncStream(long nowNanos, LongSupplier wallClockMs, LongSupplier nanoClock) {
        SamplingState current = state;
        if (!isActive()) {
            clearState(current);
            return;
        }
        long interval = TimeUnit.SECONDS.toNanos(Math.max(1, Config.changelog_monitor_interval_seconds));
        if (!current.ivmHasRun || nowNanos - current.lastIvmRoundNanos >= interval) {
            current.ivmHasRun = true;
            current.lastIvmRoundNanos = nowNanos;
            collectAndPublishIvm(current, wallClockMs);
        }
        if ((!current.streamHasRun || nowNanos - current.lastStreamRoundNanos >= interval)
                && current.streamInFlight.compareAndSet(false, true)) {
            current.streamHasRun = true;
            current.lastStreamRoundNanos = nowNanos;
            streamExecutor.execute(() -> {
                try {
                    if (current != state || !isActive()) {
                        return;
                    }
                    collectAndPublishStream(current, wallClockMs, nanoClock);
                } finally {
                    current.streamInFlight.set(false);
                }
            });
        }
    }

    private void clearState(SamplingState current) {
        synchronized (current.publishLock) {
            current.snapshot = null;
            current.ivmHasRun = false;
            current.streamHasRun = false;
            current.pendingAgeTracker.clear();
            current.lastIvmRefreshes = Collections.emptyList();
            current.lastStreamHealths = Collections.emptyMap();
        }
    }

    private void collectAndPublishIvm(SamplingState current, LongSupplier wallClockMs) {
        try {
            List<ChangelogMonitorSnapshot.IvmRefresh> collected = collectIvmRefreshes();
            synchronized (current.publishLock) {
                if (current != state) {
                    return;
                }
                current.lastIvmRefreshes = collected;
                current.snapshot = new ChangelogMonitorSnapshot(
                        wallClockMs.getAsLong(), collected, new ArrayList<>(current.lastStreamHealths.values()));
            }
        } catch (RuntimeException e) {
            LOG.warn("Failed to collect IVM refresh metrics; preserving prior IVM snapshot", e);
        }
    }

    private void collectAndPublishStream(SamplingState current, LongSupplier wallClockMs, LongSupplier nanoClock) {
        Map<Long, ChangelogMonitorSnapshot.StreamHealth> priorHealths;
        synchronized (current.publishLock) {
            if (current != state) {
                return;
            }
            priorHealths = current.lastStreamHealths;
        }
        List<ChangelogMonitorSnapshot.StreamHealth> pendingPublish = new ArrayList<>(STREAM_PUBLISH_BATCH_SIZE);
        long[] lastPublishNanos = {nanoClock.getAsLong()};
        BooleanSupplier cancelled = () -> current != state || !isActive();
        try {
            List<ChangelogMonitorSnapshot.StreamHealth> streamHealths = streamCollector.collect(
                    env, wallClockMs, nanoClock, current.pendingAgeTracker, priorHealths,
                    sampled -> {
                        if (cancelled.getAsBoolean()) {
                            return;
                        }
                        pendingPublish.add(sampled);
                        long now = nanoClock.getAsLong();
                        if (pendingPublish.size() >= STREAM_PUBLISH_BATCH_SIZE
                                || now - lastPublishNanos[0] >= STREAM_PUBLISH_FLUSH_NANOS) {
                            publishStreamBatch(current, pendingPublish, wallClockMs);
                            pendingPublish.clear();
                            lastPublishNanos[0] = now;
                        }
                    }, cancelled);
            if (cancelled.getAsBoolean()) {
                return;
            }
            synchronized (current.publishLock) {
                if (current != state || !isActive()) {
                    return;
                }
                ChangelogMonitorSnapshot next = new ChangelogMonitorSnapshot(
                        wallClockMs.getAsLong(), current.lastIvmRefreshes, streamHealths);
                current.lastStreamHealths = next.streamHealthById();
                current.snapshot = next;
            }
        } catch (RuntimeException e) {
            if (cancelled.getAsBoolean()) {
                return;
            }
            LOG.warn("Failed to collect OLAP stream monitoring health; preserving prior stream snapshot", e);
            handleStreamFailure(current);
        }
    }

    private void publishStreamBatch(SamplingState current,
            List<ChangelogMonitorSnapshot.StreamHealth> batch, LongSupplier wallClockMs) {
        if (batch.isEmpty()) {
            return;
        }
        synchronized (current.publishLock) {
            if (current != state) {
                return;
            }
            Map<Long, ChangelogMonitorSnapshot.StreamHealth> merged =
                    new LinkedHashMap<>(current.lastStreamHealths);
            for (ChangelogMonitorSnapshot.StreamHealth sampled : batch) {
                merged.put(sampled.streamId(), sampled);
            }
            ChangelogMonitorSnapshot next = new ChangelogMonitorSnapshot(
                    wallClockMs.getAsLong(), current.lastIvmRefreshes, new ArrayList<>(merged.values()));
            current.lastStreamHealths = next.streamHealthById();
            current.snapshot = next;
        }
    }

    private void handleStreamFailure(SamplingState current) {
        current.pendingAgeTracker.invalidateCaughtUpObservations();
        synchronized (current.publishLock) {
            if (current != state) {
                return;
            }
            if (!current.lastStreamHealths.isEmpty() && current.snapshot != null) {
                List<ChangelogMonitorSnapshot.StreamHealth> sanitized =
                        sanitizeRetainedStreamHealths(current.lastStreamHealths);
                ChangelogMonitorSnapshot refreshed = new ChangelogMonitorSnapshot(
                        current.snapshot.sampleTimeMs(), current.lastIvmRefreshes, sanitized);
                current.lastStreamHealths = refreshed.streamHealthById();
                current.snapshot = refreshed;
            }
        }
    }

    private List<ChangelogMonitorSnapshot.IvmRefresh> collectIvmRefreshes() {
        List<ChangelogMonitorSnapshot.IvmRefresh> collected = new ArrayList<>();
        for (Database db : env.getInternalCatalog().getDbs()) {
            for (Table table : db.getTables()) {
                if (table instanceof MTMV mv && mv.isIvm()) {
                    collected.add(new ChangelogMonitorSnapshot.IvmRefresh(
                            db.getFullName(), mv.getName(), mv.getId(), mv.getIvmRefreshMetricValues()));
                }
            }
        }
        return collected;
    }

    private boolean isActive() {
        return Config.enable_changelog_monitor && env.isMaster() && env.isReady();
    }

    private static List<ChangelogMonitorSnapshot.StreamHealth> sanitizeRetainedStreamHealths(
            Map<Long, ChangelogMonitorSnapshot.StreamHealth> priorHealths) {
        List<ChangelogMonitorSnapshot.StreamHealth> preserved = new ArrayList<>(priorHealths.size());
        for (ChangelogMonitorSnapshot.StreamHealth prior : priorHealths.values()) {
            preserved.add(OlapStreamMonitorCollector.clearCaughtUpForRetainedStream(prior));
        }
        return preserved;
    }

    ChangelogMonitorSnapshot collect(SamplingState current, LongSupplier wallClockMs, LongSupplier nanoClock) {
        List<ChangelogMonitorSnapshot.IvmRefresh> refreshes;
        boolean ivmFailed = false;
        try {
            refreshes = collectIvmRefreshes();
        } catch (RuntimeException e) {
            LOG.warn("Failed to collect IVM refresh metrics; preserving prior IVM snapshot", e);
            ivmFailed = true;
            refreshes = current.lastIvmRefreshes;
        }
        List<ChangelogMonitorSnapshot.StreamHealth> streamHealths;
        boolean streamFailed = false;
        try {
            streamHealths = streamCollector.collect(
                    env, wallClockMs, nanoClock, current.pendingAgeTracker, current.lastStreamHealths,
                    null, () -> current != state || !isActive());
        } catch (RuntimeException e) {
            LOG.warn("Failed to collect OLAP stream monitoring health; preserving prior stream snapshot", e);
            streamFailed = true;
            current.pendingAgeTracker.invalidateCaughtUpObservations();
            streamHealths = sanitizeRetainedStreamHealths(current.lastStreamHealths);
        }
        if (ivmFailed && streamFailed) {
            // Neither collector succeeded: keep null on first round, and never advance sampleTimeMs on prior snapshots.
            if (current.snapshot == null) {
                return null;
            }
            return current.lastStreamHealths.isEmpty()
                    ? current.snapshot
                    : new ChangelogMonitorSnapshot(current.snapshot.sampleTimeMs(), refreshes, streamHealths);
        }
        if (ivmFailed && streamHealths.isEmpty() && current.lastStreamHealths.isEmpty()) {
            // Preserve pre-existing IVM-only failure contract (null on first round, unchanged snapshot thereafter)
            // without resurrecting streams that were just dropped in a successful stream collection.
            return current.snapshot;
        }
        return new ChangelogMonitorSnapshot(wallClockMs.getAsLong(), refreshes, streamHealths);
    }

    public static long getSnapshotExpireMs() {
        int configured = Config.changelog_monitor_snapshot_expire_seconds;
        long seconds = configured > 0 ? configured : 3L * Math.max(1, Config.changelog_monitor_interval_seconds);
        return TimeUnit.SECONDS.toMillis(seconds);
    }

    public static long getSnapshotExpireNanos() {
        return TimeUnit.MILLISECONDS.toNanos(getSnapshotExpireMs());
    }

    public void reset() {
        // An in-flight round can only publish into the old state.
        state = new SamplingState();
    }

    public ChangelogMonitorSnapshot getSnapshot() {
        return isActive() ? state.snapshot : null;
    }
}
