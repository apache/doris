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
import org.apache.doris.mtmv.ivm.IvmRefreshSummary;

import java.util.List;

final class IvmRefreshSnapshotMetrics {
    private IvmRefreshSnapshotMetrics() {
    }

    static void visit(MetricVisitor visitor, ChangelogMonitorSnapshot snapshot) {
        List<ChangelogMonitorSnapshot.IvmRefresh> refreshes = snapshot.ivmRefreshes();
        for (ChangelogMonitorSnapshot.IvmRefresh refresh : refreshes) {
            visit(visitor, baseLabels(refresh), "ivm_consecutive_failures", MetricType.GAUGE, MetricUnit.NOUNIT,
                    "Consecutive failed refresh tasks of this IVM materialized view",
                    refresh.values().consecutiveFailures());
        }
        for (ChangelogMonitorSnapshot.IvmRefresh refresh : refreshes) {
            visit(visitor, baseLabels(refresh), "ivm_refresh_failed_tasks_total", MetricType.COUNTER, MetricUnit.NOUNIT,
                    "Total failed refresh tasks of this IVM materialized view",
                    refresh.values().failedTaskCount());
        }
        for (ChangelogMonitorSnapshot.IvmRefresh refresh : refreshes) {
            visit(visitor, baseLabels(refresh), "ivm_refresh_fallbacks_total", MetricType.COUNTER, MetricUnit.NOUNIT,
                    "Total automatic refresh fallbacks of this IVM materialized view",
                    refresh.values().fallbackCount());
        }
        for (ChangelogMonitorSnapshot.IvmRefresh refresh : refreshes) {
            IvmRefreshSummary.MetricValues values = refresh.values();
            if (values.hasCompletedRefresh()) {
                visit(visitor, baseLabels(refresh), "ivm_refresh_duration_seconds", MetricType.GAUGE,
                        MetricUnit.SECONDS,
                        "Duration of the last successful or failed refresh of this IVM materialized view",
                        values.lastRefreshDurationMs() / 1000.0);
            }
        }
        for (ChangelogMonitorSnapshot.IvmRefresh refresh : refreshes) {
            IvmRefreshSummary.MetricValues values = refresh.values();
            visit(visitor, modeLabels(refresh, "incremental"), "ivm_refresh_execution_seconds_total",
                    MetricType.COUNTER, MetricUnit.SECONDS,
                    "Total execution time of refresh phases of this IVM materialized view, by mode "
                            + "(excluding canceled refreshes)",
                    values.incrementalDurationMs() / 1000.0);
            visit(visitor, modeLabels(refresh, "rebuild"), "ivm_refresh_execution_seconds_total",
                    MetricType.COUNTER, MetricUnit.SECONDS,
                    "Total execution time of refresh phases of this IVM materialized view, by mode "
                            + "(excluding canceled refreshes)",
                    values.rebuildDurationMs() / 1000.0);
        }
        for (ChangelogMonitorSnapshot.IvmRefresh refresh : refreshes) {
            visit(visitor, baseLabels(refresh), "ivm_refresh_rows_total", MetricType.COUNTER, MetricUnit.NOUNIT,
                    "Total committed loaded rows written by refresh tasks of this IVM materialized view "
                            + "(excluding canceled refreshes)",
                    refresh.values().refreshRows());
        }
    }

    private static List<MetricLabel> baseLabels(ChangelogMonitorSnapshot.IvmRefresh refresh) {
        return List.of(new MetricLabel("db_name", refresh.dbName()),
                new MetricLabel("mv_name", refresh.mvName()),
                new MetricLabel("mv_id", Long.toString(refresh.mvId())));
    }

    private static List<MetricLabel> modeLabels(ChangelogMonitorSnapshot.IvmRefresh refresh, String mode) {
        return List.of(new MetricLabel("db_name", refresh.dbName()),
                new MetricLabel("mv_name", refresh.mvName()),
                new MetricLabel("mv_id", Long.toString(refresh.mvId())),
                new MetricLabel("mode", mode));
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
