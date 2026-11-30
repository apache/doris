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
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class BackendTimestampTzPartitionRoutingTest {
    @Test
    void capabilitySurvivesHeartbeatReplayAndBackendImage() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        Assertions.assertFalse(backend.isTimestampTzPartitionRoutingSupported());
        BackendHbResponse response = heartbeat();
        response.setTimestampTzPartitionRoutingSupported(true);
        BackendHbResponse replay = roundTrip(response);
        Assertions.assertTrue(replay.isTimestampTzPartitionRoutingSupported());
        Assertions.assertTrue(backend.handleHbResponse(replay, true));
        Assertions.assertTrue(backend.isTimestampTzPartitionRoutingSupported());
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertTrue(restored.isTimestampTzPartitionRoutingSupported());
    }

    @Test
    void legacyHeartbeatRevokesPreviouslyAdvertisedSupport() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendHbResponse response = heartbeat();
        response.setTimestampTzPartitionRoutingSupported(true);
        backend.handleHbResponse(response, false);
        Assertions.assertTrue(backend.isTimestampTzPartitionRoutingSupported());

        TBackendInfo legacy = new TBackendInfo();
        Assertions.assertFalse(legacy.isSetSupportsTimestamptzPartitionRouting());
        Assertions.assertFalse(legacy.isSupportsTimestamptzPartitionRouting());
        Assertions.assertTrue(backend.handleHbResponse(heartbeat(), false));
        Assertions.assertFalse(backend.isTimestampTzPartitionRoutingSupported());
        Assertions.assertFalse(GsonUtils.GSON.fromJson("{}", Backend.class)
                .isTimestampTzPartitionRoutingSupported());
        JsonObject legacyJson = GsonUtils.GSON.toJsonTree(response).getAsJsonObject();
        legacyJson.remove("supportsTimestampTzPartitionRouting");
        Assertions.assertFalse(GsonUtils.GSON.fromJson(legacyJson, BackendHbResponse.class)
                .isTimestampTzPartitionRoutingSupported());
    }

    @Test
    void failedHeartbeatPreservesKnownSupportOnLeaderAndFollower() {
        Backend leader = new Backend(1, "127.0.0.1", 9050);
        Backend follower = new Backend(1, "127.0.0.1", 9050);
        BackendHbResponse success = heartbeat();
        success.setTimestampTzPartitionRoutingSupported(true);
        leader.handleHbResponse(success, false);
        follower.handleHbResponse(roundTrip(success), true);
        Assertions.assertTrue(leader.isTimestampTzPartitionRoutingSupported());
        Assertions.assertTrue(follower.isTimestampTzPartitionRoutingSupported());

        long previousTolerance = Config.max_backend_heartbeat_failure_tolerance_count;
        Config.max_backend_heartbeat_failure_tolerance_count = 3;
        try {
            BackendHbResponse failure = new BackendHbResponse(1, "127.0.0.1", 1000, "fixture failure");
            leader.handleHbResponse(failure, false);
            BackendHbResponse journal = roundTrip(leader.heartbeatForJournal(failure));
            follower.handleHbResponse(journal, true);
            Assertions.assertTrue(leader.isAlive());
            Assertions.assertTrue(follower.isAlive());
            Assertions.assertTrue(leader.isTimestampTzPartitionRoutingSupported());
            Assertions.assertTrue(follower.isTimestampTzPartitionRoutingSupported());

            // A backend that has never advertised support still blocks range creation
            // while unavailable; only previously confirmed capability can be retained.
            Backend unknown = new Backend(2, "127.0.0.2", 9050);
            unknown.handleHbResponse(new BackendHbResponse(2, "127.0.0.2", 0, "fixture failure"), false);
            Assertions.assertFalse(unknown.isTimestampTzPartitionRoutingSupported());
        } finally {
            Config.max_backend_heartbeat_failure_tolerance_count = previousTolerance;
        }
    }

    private BackendHbResponse roundTrip(BackendHbResponse response) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(response), BackendHbResponse.class);
    }

    private BackendHbResponse heartbeat() {
        return new BackendHbResponse(1, 9060, 8040, 8060, 1000, 1000, "test-version", Tag.VALUE_MIX,
                0, 0, false, 8070);
    }
}
