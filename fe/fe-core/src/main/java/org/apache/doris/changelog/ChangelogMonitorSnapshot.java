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

import java.util.List;
import java.util.Map;

/** The complete results of one monitoring round on the Master FE. */
public record ChangelogMonitorSnapshot(long sampleTimeMs, List<IvmRefresh> ivmRefreshes,
        List<StreamHealth> streamHealths) {
    public ChangelogMonitorSnapshot {
        ivmRefreshes = List.copyOf(ivmRefreshes);
        streamHealths = List.copyOf(streamHealths);
    }

    public ChangelogMonitorSnapshot(long sampleTimeMs, List<IvmRefresh> ivmRefreshes) {
        this(sampleTimeMs, ivmRefreshes, List.of());
    }

    public StreamHealth findStreamHealth(long streamId) {
        for (StreamHealth health : streamHealths) {
            if (health.streamId() == streamId) {
                return health;
            }
        }
        return null;
    }

    public record IvmRefresh(String dbName, String mvName, long mvId, IvmRefreshSummary.MetricValues values) {
    }

    public record PartitionHealth(long partitionId, String partitionName, long baselineOffset,
            double pendingAgeSeconds, long oldestPendingTimeMs, StreamResumabilityChecker.Result resumeResult) {
    }

    public record StreamHealth(String dbName, String streamName, long streamId, boolean sampledSuccessfully,
            long sampleTimeMs, double pendingAgeSeconds, StreamResumabilityChecker.Result resumeResult,
            Map<Long, PartitionHealth> partitions) {
        public StreamHealth {
            partitions = Map.copyOf(partitions);
        }

        public boolean isFreshAt(long nowMs, long expireMs) {
            return sampledSuccessfully && sampleTimeMs > 0 && nowMs - sampleTimeMs <= expireMs;
        }
    }
}
