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

import org.apache.doris.catalog.stream.StreamResumabilityChecker;
import org.apache.doris.mtmv.ivm.IvmRefreshSummary;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** The complete results of one monitoring round on the Master FE. */
public final class ChangelogMonitorSnapshot {
    private final long sampleTimeMs;
    private final List<IvmRefresh> ivmRefreshes;
    private final List<StreamHealth> streamHealths;
    private final Map<Long, StreamHealth> streamHealthById;

    public ChangelogMonitorSnapshot(long sampleTimeMs, List<IvmRefresh> ivmRefreshes,
            List<StreamHealth> streamHealths) {
        this.sampleTimeMs = sampleTimeMs;
        this.ivmRefreshes = List.copyOf(ivmRefreshes);
        this.streamHealths = List.copyOf(streamHealths);
        if (this.streamHealths.isEmpty()) {
            this.streamHealthById = Collections.emptyMap();
        } else {
            Map<Long, StreamHealth> index = new LinkedHashMap<>(this.streamHealths.size() * 2);
            for (StreamHealth health : this.streamHealths) {
                index.put(health.streamId(), health);
            }
            this.streamHealthById = Collections.unmodifiableMap(index);
        }
    }

    public ChangelogMonitorSnapshot(long sampleTimeMs, List<IvmRefresh> ivmRefreshes) {
        this(sampleTimeMs, ivmRefreshes, List.of());
    }

    public long sampleTimeMs() {
        return sampleTimeMs;
    }

    public List<IvmRefresh> ivmRefreshes() {
        return ivmRefreshes;
    }

    public List<StreamHealth> streamHealths() {
        return streamHealths;
    }

    public Map<Long, StreamHealth> streamHealthById() {
        return streamHealthById;
    }

    public StreamHealth findStreamHealth(long streamId) {
        return streamHealthById.get(streamId);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ChangelogMonitorSnapshot other)) {
            return false;
        }
        return sampleTimeMs == other.sampleTimeMs
                && ivmRefreshes.equals(other.ivmRefreshes)
                && streamHealths.equals(other.streamHealths);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sampleTimeMs, ivmRefreshes, streamHealths);
    }

    public record IvmRefresh(String dbName, String mvName, long mvId, IvmRefreshSummary.MetricValues values) {
    }

    public record PartitionHealth(long partitionId, String partitionName, long baselineOffset,
            boolean caughtUp, long caughtUpTimeMs, double pendingAgeSeconds, long oldestPendingTimeMs,
            long provenOldestWriteTimeMs, StreamResumabilityChecker.Result resumeResult) {
    }

    public record StreamHealth(String dbName, String streamName, long streamId, boolean sampledSuccessfully,
            long sampleTimeMs, long sampleTimeNanos, double pendingAgeSeconds,
            StreamResumabilityChecker.Result resumeResult, Map<Long, PartitionHealth> partitions) {
        public StreamHealth {
            partitions = Map.copyOf(partitions);
        }

        /** Check freshness using monotonic nanoseconds to avoid wall-clock NTP jump artifacts. */
        public boolean isFreshAt(long nowNanos, long expireNanos) {
            return sampledSuccessfully && nowNanos - sampleTimeNanos <= expireNanos;
        }
    }
}
