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

package org.apache.doris.metric;

import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.metric.Metric.MetricType;
import org.apache.doris.metric.Metric.MetricUnit;

import java.util.List;

final class StreamSnapshotMetrics {
    private static final String PENDING_AGE_DESC =
            "Age in seconds of the oldest unconsumed change of this OLAP table stream, or -1 if unknown";
    private static final String CAN_RESUME_DESC =
            "Whether this OLAP table stream checkpoint can resume completely (1=yes, 0=no, -1=unknown)";

    private StreamSnapshotMetrics() {
    }

    static void visit(MetricVisitor visitor, ChangelogMonitorSnapshot snapshot, long nowNanos, long expireNanos) {
        List<ChangelogMonitorSnapshot.StreamHealth> healths = snapshot.streamHealths();
        if (healths.isEmpty()) {
            return;
        }
        // Emit one complete metric family at a time to satisfy Prometheus exposition format grouping.
        for (ChangelogMonitorSnapshot.StreamHealth health : healths) {
            boolean fresh = health.isFreshAt(nowNanos, expireNanos);
            double pendingAge = fresh ? health.pendingAgeSeconds() : -1.0;
            visit(visitor, labels(health), "stream_pending_age_seconds", MetricType.GAUGE, MetricUnit.SECONDS,
                    PENDING_AGE_DESC, pendingAge);
        }
        for (ChangelogMonitorSnapshot.StreamHealth health : healths) {
            boolean fresh = health.isFreshAt(nowNanos, expireNanos);
            int canResume = fresh ? health.resumeResult().status().code() : -1;
            visit(visitor, labels(health), "stream_can_resume", MetricType.GAUGE, MetricUnit.NOUNIT,
                    CAN_RESUME_DESC, canResume);
        }
    }

    private static List<MetricLabel> labels(ChangelogMonitorSnapshot.StreamHealth health) {
        return List.of(
                new MetricLabel("db_name", health.dbName()),
                new MetricLabel("stream_name", health.streamName()),
                new MetricLabel("stream_id", Long.toString(health.streamId())));
    }

    private static void visit(MetricVisitor visitor, List<MetricLabel> labels, String name, MetricType type,
            MetricUnit unit, String description, Number value) {
        Metric<Number> metric = new Metric<>(name, type, unit, description) {
            @Override
            public Number getValue() {
                return value;
            }
        };
        visitor.visit(MetricVisitor.FE_PREFIX, metric.setLabels(labels));
    }
}
