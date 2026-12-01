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

import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class StreamSnapshotMetricsTest {
    @Test
    void rendersFreshExpiredAndFailedStreams() {
        long nowMs = 100_000L;
        long expireMs = 45_000L;
        ChangelogMonitorSnapshot snapshot = new ChangelogMonitorSnapshot(nowMs, List.of(), List.of(
                new StreamHealth("sales", "s\"fresh", 10L, true, 90_000L, 12.5,
                        Result.resumable(), Map.of()),
                new StreamHealth("sales", "s_expired_ttl", 11L, true, 95_000L, 30.0,
                        Result.cannotResume(Reason.TTL_EXPIRED), Map.of()),
                new StreamHealth("sales", "s_stale_sample", 12L, true, 40_000L, 5.0,
                        Result.resumable(), Map.of()),
                new StreamHealth("sales", "s_failed", 13L, false, 0L, -1.0,
                        Result.unknown(Reason.STATE_UNAVAILABLE), Map.of())));

        MetricVisitor prometheus = new PrometheusMetricVisitor();
        StreamSnapshotMetrics.visit(prometheus, snapshot, nowMs, expireMs);
        String out = prometheus.finish();
        Assertions.assertTrue(out.contains("# TYPE doris_fe_stream_pending_age_seconds gauge"));
        Assertions.assertTrue(out.contains("# TYPE doris_fe_stream_can_resume gauge"));
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s\\\"fresh\", stream_id=\"10\"} 12.5"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s\\\"fresh\", stream_id=\"10\"} 1"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_expired_ttl\", stream_id=\"11\"} 0"));
        // Stale sample (> 45s old) reports -1 for both metrics.
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s_stale_sample\", stream_id=\"12\"} -1.0"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_stale_sample\", stream_id=\"12\"} -1"));
        Assertions.assertTrue(out.contains("doris_fe_stream_pending_age_seconds"
                + "{db_name=\"sales\", stream_name=\"s_failed\", stream_id=\"13\"} -1.0"));
        Assertions.assertTrue(out.contains("doris_fe_stream_can_resume"
                + "{db_name=\"sales\", stream_name=\"s_failed\", stream_id=\"13\"} -1"));

        MetricVisitor json = new JsonMetricVisitor();
        StreamSnapshotMetrics.visit(json, snapshot, nowMs, expireMs);
        var samples = JsonParser.parseString(json.finish()).getAsJsonArray();
        Assertions.assertEquals(8, samples.size());
    }
}
