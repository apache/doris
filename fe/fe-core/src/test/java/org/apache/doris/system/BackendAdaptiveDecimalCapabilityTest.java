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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class BackendAdaptiveDecimalCapabilityTest {
    @Test
    void onlyDirectFreshObservationsOfTheCurrentInstanceAuthorizeTheState() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        long now = System.currentTimeMillis();
        BackendHbResponse observed = heartbeat(now, 10, true);
        backend.handleHbResponse(observed, true);
        Assertions.assertFalse(backend.isAdaptiveDecimalAggV1Supported());
        backend.handleHbResponse(observed, false);
        Assertions.assertTrue(backend.isAdaptiveDecimalAggV1Supported());
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertFalse(restored.isAdaptiveDecimalAggV1Supported());
        backend.setLastStartTime(11);
        Assertions.assertFalse(backend.isAdaptiveDecimalAggV1Supported());
        backend.handleHbResponse(heartbeat(now, 11, true), false);
        Assertions.assertTrue(backend.isAdaptiveDecimalAggV1Supported());
        backend.handleHbResponse(heartbeat(now, 11, false), false);
        Assertions.assertFalse(backend.isAdaptiveDecimalAggV1Supported());
        backend.handleHbResponse(heartbeat(now - 3_000L * Config.heartbeat_interval_second - 1, 11, true), false);
        Assertions.assertFalse(backend.isAdaptiveDecimalAggV1Supported());
        backend.handleHbResponse(heartbeat(now, 0, true), false);
        Assertions.assertFalse(backend.isAdaptiveDecimalAggV1Supported());
    }

    @Test
    void legacyAndFailedHeartbeatsRevokeAnObservedCapability() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        long now = System.currentTimeMillis();
        backend.handleHbResponse(heartbeat(now, 10, true), false);
        Assertions.assertTrue(backend.isAdaptiveDecimalAggV1Supported());
        backend.handleHbResponse(new BackendHbResponse(1, "127.0.0.1", now, "heartbeat failure"), false);
        Assertions.assertFalse(backend.isAdaptiveDecimalAggV1Supported());
        TBackendInfo legacy = new TBackendInfo();
        Assertions.assertFalse(legacy.isSetSupportsAdaptiveDecimalAggV1());
        Assertions.assertFalse(heartbeat(now, 10, false).isAdaptiveDecimalAggV1Supported());
    }

    private static BackendHbResponse heartbeat(long time, long epoch, boolean capable) {
        BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, time, epoch,
                "fixture-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        response.setAdaptiveDecimalAggV1Supported(capable);
        return response;
    }
}
