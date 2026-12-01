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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Samples IVM refresh summaries and OLAP table streams independently of the metrics scrape path. */
public class ChangelogMonitor extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(ChangelogMonitor.class);
    private static final long CHECK_INTERVAL_MS = 1000;

    private final Env env;
    private volatile SamplingState state = new SamplingState();

    private static class SamplingState {
        private long lastRoundNanos;
        private boolean hasRun;
        private volatile ChangelogMonitorSnapshot snapshot;
        private final StreamPendingAgeTracker pendingAgeTracker = new StreamPendingAgeTracker();
        private List<ChangelogMonitorSnapshot.IvmRefresh> lastIvmRefreshes = Collections.emptyList();
        private Map<Long, ChangelogMonitorSnapshot.StreamHealth> lastStreamHealths = Collections.emptyMap();
    }

    public ChangelogMonitor(Env env) {
        super("changelog-monitor", CHECK_INTERVAL_MS);
        this.env = env;
    }

    @Override
    protected void runAfterCatalogReady() {
        sample(System.nanoTime(), System::currentTimeMillis, System::nanoTime);
    }

    void sample(long nowNanos) {
        sample(nowNanos, System::currentTimeMillis, () -> nowNanos);
    }

    void sample(long nowNanos, long nowWallMs) {
        sample(nowNanos, () -> nowWallMs, () -> nowNanos);
    }

    void sample(long nowNanos, LongSupplier wallClockMs, LongSupplier nanoClock) {
        SamplingState current = state;
        if (!isActive()) {
            current.snapshot = null;
            current.hasRun = false;
            current.pendingAgeTracker.clear();
            current.lastIvmRefreshes = Collections.emptyList();
            current.lastStreamHealths = Collections.emptyMap();
            return;
        }

        long interval = TimeUnit.SECONDS.toNanos(Math.max(1, Config.changelog_monitor_interval_seconds));
        if (current.hasRun && nowNanos - current.lastRoundNanos < interval) {
            return;
        }
        current.hasRun = true;
        current.lastRoundNanos = nowNanos;
        try {
            ChangelogMonitorSnapshot next = collect(current, wallClockMs, nanoClock);
            if (next != null) {
                current.lastIvmRefreshes = next.ivmRefreshes();
                current.lastStreamHealths = next.streamHealthById();
                current.snapshot = next;
            }
        } catch (RuntimeException e) {
            LOG.warn("Failed to collect a changelog monitor snapshot", e);
            current.pendingAgeTracker.invalidateCaughtUpObservations();
            if (!current.lastStreamHealths.isEmpty() && current.snapshot != null) {
                List<ChangelogMonitorSnapshot.StreamHealth> sanitized =
                        sanitizeRetainedStreamHealths(current.lastStreamHealths);
                ChangelogMonitorSnapshot refreshed = new ChangelogMonitorSnapshot(
                        current.snapshot.sampleTimeMs(), current.snapshot.ivmRefreshes(), sanitized);
                current.lastStreamHealths = refreshed.streamHealthById();
                current.snapshot = refreshed;
            }
        }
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
            List<ChangelogMonitorSnapshot.IvmRefresh> collected = new ArrayList<>();
            for (Database db : env.getInternalCatalog().getDbs()) {
                for (Table table : db.getTables()) {
                    if (table instanceof MTMV mv && mv.isIvm()) {
                        collected.add(new ChangelogMonitorSnapshot.IvmRefresh(
                                db.getFullName(), mv.getName(), mv.getId(), mv.getIvmRefreshMetricValues()));
                    }
                }
            }
            refreshes = collected;
        } catch (RuntimeException e) {
            LOG.warn("Failed to collect IVM refresh metrics; preserving prior IVM snapshot", e);
            ivmFailed = true;
            refreshes = current.lastIvmRefreshes;
        }
        List<ChangelogMonitorSnapshot.StreamHealth> streamHealths;
        boolean streamFailed = false;
        try {
            streamHealths = OlapStreamMonitorCollector.collect(
                    env, wallClockMs, nanoClock, current.pendingAgeTracker, current.lastStreamHealths);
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
