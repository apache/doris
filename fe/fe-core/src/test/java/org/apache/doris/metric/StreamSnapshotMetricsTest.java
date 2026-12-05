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

import org.apache.doris.catalog.stream.StreamResumabilityChecker.Reason;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Result;
import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

class StreamSnapshotMetricsTest {
    @Test
    void rendersFreshExpiredAndFailedStreamsGroupedByMetricFamily() {
        long nowMs = 100_000L;
        long nowNanos = TimeUnit.MILLISECONDS.toNanos(100_000L);
        long expireNanos = TimeUnit.MILLISECONDS.toNanos(45_000L);
        ChangelogMonitorSnapshot snapshot = new ChangelogMonitorSnapshot(nowMs, List.of(), List.of(
                new StreamHealth("sales", "s\"fresh", 10L, true, 90_000L,
                        TimeUnit.MILLISECONDS.toNanos(90_000L), 12.5, Result.resumable(), Map.of()),
                new StreamHealth("sales", "s_expired_ttl", 11L, true, 95_000L,
                        TimeUnit.MILLISECONDS.toNanos(95_000L), 30.0,
                        Result.cannotResume(Reason.TTL_EXPIRED), Map.of()),
                new StreamHealth("sales", "s_exact_boundary", 14L, true, 55_000L,
                        nowNanos - expireNanos, 3.0,
                        Result.cannotResume(Reason.BASE_TABLE_MISSING), Map.of()),
                new StreamHealth("sales", "s_unknown_fresh", 15L, true, 95_000L,
                        TimeUnit.MILLISECONDS.toNanos(95_000L), 2.0,
                        Result.unknown(Reason.TSO_UNINITIALIZED), Map.of()),
                new StreamHealth("sales", "s_stale_sample", 12L, true, 40_000L,
                        nowNanos - expireNanos - 1L, 5.0, Result.resumable(), Map.of()),
                new StreamHealth("sales", "s_failed", 13L, false, 0L, 0L, -1.0,
                        Result.unknown(Reason.STATE_UNAVAILABLE), Map.of())));

        MetricVisitor prometheus = new PrometheusMetricVisitor();
        StreamSnapshotMetrics.visit(prometheus, snapshot, nowNanos, expireNanos);
        String out = prometheus.finish();
        Assertions.assertTrue(out.contains("# TYPE doris_fe_stream_pending_age_seconds gauge"));
        Assertions.assertTrue(out.contains("# TYPE doris_fe_stream_can_resume gauge"));
        // Verify Prometheus family grouping: all pending_age samples appear before the can_resume family header.
        int lastPendingIdx = out.lastIndexOf("doris_fe_stream_pending_age_seconds{");
        int canResumeHeaderIdx = out.indexOf("# TYPE doris_fe_stream_can_resume gauge");
        Assertions.assertTrue(lastPendingIdx > 0 && lastPendingIdx < canResumeHeaderIdx,
                "Expected all pending_age samples before can_resume family header:\n" + out);

        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s\\\"fresh\", stream_id=\"10\"} 12.5"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s\\\"fresh\", stream_id=\"10\"} 1"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_expired_ttl\", stream_id=\"11\"} 0"));
        // Exact boundary (age == expireNanos) is still fresh.
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s_exact_boundary\", stream_id=\"14\"} 3.0"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_exact_boundary\", stream_id=\"14\"} 0"));
        // Fresh UNKNOWN reports pending age and -1 for can_resume.
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s_unknown_fresh\", stream_id=\"15\"} 2.0"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_unknown_fresh\", stream_id=\"15\"} -1"));
        // Stale sample (expireNanos + 1) reports -1 for both metrics.
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s_stale_sample\", stream_id=\"12\"} -1.0"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_stale_sample\", stream_id=\"12\"} -1"));
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s_failed\", stream_id=\"13\"} -1.0"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_failed\", stream_id=\"13\"} -1"));

        MetricVisitor json = new JsonMetricVisitor();
        StreamSnapshotMetrics.visit(json, snapshot, nowNanos, expireNanos);
        var samples = JsonParser.parseString(json.finish()).getAsJsonArray();
        Assertions.assertEquals(12, samples.size());
        boolean foundFreshAge = false;
        for (JsonElement elem : samples) {
            JsonObject obj = elem.getAsJsonObject();
            JsonObject tags = obj.getAsJsonObject("tags");
            if ("doris_fe_stream_pending_age_seconds".equals(tags.get("metric").getAsString())
                    && "10".equals(tags.get("stream_id").getAsString())) {
                Assertions.assertEquals("sales", tags.get("db_name").getAsString());
                Assertions.assertEquals(12.5, obj.get("value").getAsDouble(), 1e-6);
                foundFreshAge = true;
            }
        }
        Assertions.assertTrue(foundFreshAge);

        // Empty streamHealths emits nothing.
        MetricVisitor emptyProm = new PrometheusMetricVisitor();
        StreamSnapshotMetrics.visit(emptyProm, new ChangelogMonitorSnapshot(nowMs, List.of(), List.of()),
                nowNanos, expireNanos);
        Assertions.assertFalse(emptyProm.finish().contains("doris_fe_stream_"));
    }
}
