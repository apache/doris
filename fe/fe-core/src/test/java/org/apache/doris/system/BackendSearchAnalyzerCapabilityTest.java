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

package org.apache.doris.system;

import org.apache.doris.common.Config;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.thrift.TBackendInfo;

import com.google.gson.JsonObject;
import org.junit.Assert;
import org.junit.Test;

public class BackendSearchAnalyzerCapabilityTest {
    @Test
    public void requireFreshHeartbeatAfterUpgradeOrImageRestore() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        Assert.assertFalse(new TBackendInfo().isSetSupportsSearchAnalyzer());
        long now = System.currentTimeMillis();
        BackendHbResponse response = heartbeat(now);
        Assert.assertTrue(backend.handleHbResponse(replay(response), true));
        Assert.assertTrue(backend.isSearchAnalyzerSupported());
        Assert.assertTrue(backend.handleHbResponse(heartbeat(now), false));
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assert.assertFalse(restored.isSearchAnalyzerSupported());

        JsonObject legacy = GsonUtils.GSON.toJsonTree(response).getAsJsonObject();
        legacy.remove("supportsSearchAnalyzer");
        Assert.assertTrue(backend.handleHbResponse(GsonUtils.GSON.fromJson(legacy, BackendHbResponse.class), true));
        Assert.assertTrue(backend.isAlive());
        Assert.assertFalse(backend.isSearchAnalyzerSupported());

        long skew = 4_000L * Config.heartbeat_interval_second;
        for (long time : new long[] {now - skew, now + skew}) {
            backend.handleHbResponse(heartbeat(time), true);
            Assert.assertTrue(backend.isAlive());
            Assert.assertFalse(backend.isSearchAnalyzerSupported());
        }
    }

    @Test
    public void failedHeartbeatRevokesSupportWithoutBypassingLivenessGraceOnReplay() {
        Backend leader = new Backend(1, "127.0.0.1", 9050);
        Backend follower = new Backend(1, "127.0.0.1", 9050);
        long now = System.currentTimeMillis();
        BackendHbResponse fresh = heartbeat(now);
        fresh.setPaimonRustReaderSupported(true);
        leader.handleHbResponse(fresh, false);
        follower.handleHbResponse(replay(fresh), true);
        Assert.assertTrue(follower.isSearchAnalyzerSupported());

        long tolerance = Config.max_backend_heartbeat_failure_tolerance_count;
        try {
            Config.max_backend_heartbeat_failure_tolerance_count = 2;
            BackendHbResponse failure = new BackendHbResponse(1, "127.0.0.1", now, "timeout");
            Assert.assertTrue(leader.handleHbResponse(failure, false));
            Assert.assertTrue(leader.isAlive());
            Assert.assertFalse(leader.isSearchAnalyzerSupported());
            follower.handleHbResponse(replay(leader.heartbeatForJournal(failure)), true);
            Assert.assertTrue(follower.isAlive());
            Assert.assertFalse(follower.isSearchAnalyzerSupported());
            Assert.assertTrue(follower.isPaimonRustReaderSupported());

            Assert.assertTrue(leader.handleHbResponse(failure, false));
            follower.handleHbResponse(replay(leader.heartbeatForJournal(failure)), true);
            Assert.assertFalse(leader.isAlive());
            Assert.assertFalse(follower.isAlive());
        } finally {
            Config.max_backend_heartbeat_failure_tolerance_count = tolerance;
        }
    }

    private BackendHbResponse heartbeat(long time) {
        BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, time, 1_000,
                "test-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        response.setSearchAnalyzerSupported(true);
        return response;
    }

    private BackendHbResponse replay(BackendHbResponse response) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(response), BackendHbResponse.class);
    }
}
