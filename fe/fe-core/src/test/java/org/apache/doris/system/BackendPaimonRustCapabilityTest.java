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

import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.thrift.TBackendInfo;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Set;

public class BackendPaimonRustCapabilityTest {
    @Test
    public void newCapabilitiesNeedAHeartbeatAndClearOnDowngradeOrFailure() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendHbResponse current = heartbeat();
        current.setPaimonRustReaderSupported(true);
        current.setConnectorCapabilities(Set.of("deltalake-delete"));
        BackendHbResponse replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(current), BackendHbResponse.class);
        Assertions.assertTrue(backend.handleHbResponse(replay, true));
        Assertions.assertEquals(Set.of("paimon-rust-reader", "deltalake-delete"), backend.getConnectorCapabilities());
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertEquals(Set.of("paimon-rust-reader"), restored.getConnectorCapabilities());

        JsonObject legacy = GsonUtils.GSON.toJsonTree(current).getAsJsonObject();
        legacy.remove("connectorCapabilities");
        Assertions.assertTrue(backend.handleHbResponse(GsonUtils.GSON.fromJson(legacy, BackendHbResponse.class), true));
        Assertions.assertEquals(Set.of("paimon-rust-reader"), backend.getConnectorCapabilities());
        Assertions.assertTrue(backend.handleHbResponse(current, false));
        backend.handleHbResponse(new BackendHbResponse(1, "127.0.0.1", 1000, "unavailable"), false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("deltalake-delete"));
    }

    @Test
    public void reuseImmutableCapabilitiesUntilEitherHeartbeatFieldChanges() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendHbResponse response = heartbeat();
        response.setPaimonRustReaderSupported(true);
        response.setConnectorCapabilities(Set.of("deltalake-delete-dv", "deltalake-delete-cow"));
        backend.handleHbResponse(response, false);
        Set<String> snapshot = backend.getConnectorCapabilities();
        Assertions.assertSame(snapshot, backend.getConnectorCapabilities());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> snapshot.remove("paimon-rust-reader"));

        BackendHbResponse replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(response), BackendHbResponse.class);
        backend.handleHbResponse(replay, true);
        Assertions.assertSame(snapshot, backend.getConnectorCapabilities());

        replay.setPaimonRustReaderSupported(false);
        Assertions.assertTrue(backend.handleHbResponse(replay, true));
        Assertions.assertEquals(response.getConnectorCapabilities(), backend.getConnectorCapabilities());
        replay.setPaimonRustReaderSupported(true);
        backend.handleHbResponse(replay, true);
        Assertions.assertEquals(snapshot, backend.getConnectorCapabilities());

        replay.setConnectorCapabilities(Set.of("deltalake-delete-dv"));
        Assertions.assertTrue(backend.handleHbResponse(replay, true));
        Assertions.assertEquals(Set.of("paimon-rust-reader", "deltalake-delete-dv"),
                backend.getConnectorCapabilities());
        Assertions.assertEquals(Set.of("paimon-rust-reader", "deltalake-delete-dv", "deltalake-delete-cow"), snapshot);
        backend.handleHbResponse(new BackendHbResponse(1, "127.0.0.1", 1000, "unavailable"), false);
        Assertions.assertEquals(Set.of("paimon-rust-reader"), backend.getConnectorCapabilities());
        backend.handleHbResponse(response, false);
        Assertions.assertEquals(snapshot, backend.getConnectorCapabilities());
    }

    @Test
    public void testCapabilitySurvivesHeartbeatReplayAndBackendImage() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        Assertions.assertFalse(backend.isPaimonRustReaderSupported());
        BackendHbResponse response = heartbeat();
        response.setPaimonRustReaderSupported(true);
        BackendHbResponse replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(response), BackendHbResponse.class);
        Assertions.assertTrue(replay.isPaimonRustReaderSupported());
        Assertions.assertTrue(backend.handleHbResponse(replay, true));
        Assertions.assertTrue(backend.isPaimonRustReaderSupported());
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertTrue(restored.isPaimonRustReaderSupported());
    }

    @Test
    public void testLegacyHeartbeatClearsPreviouslyAdvertisedSupport() {
        Backend backend = new Backend(1, "127.0.0.1", 9050);
        BackendHbResponse response = heartbeat();
        response.setPaimonRustReaderSupported(true);
        backend.handleHbResponse(response, false);
        Assertions.assertTrue(backend.isPaimonRustReaderSupported());

        TBackendInfo legacy = new TBackendInfo();
        Assertions.assertFalse(legacy.isSetSupportsPaimonRustReader());
        Assertions.assertFalse(legacy.isSupportsPaimonRustReader());
        BackendHbResponse legacyResponse = heartbeat();
        Assertions.assertFalse(legacyResponse.isPaimonRustReaderSupported());
        Assertions.assertTrue(backend.handleHbResponse(legacyResponse, false));
        Assertions.assertFalse(backend.isPaimonRustReaderSupported());

        JsonObject legacyJson = GsonUtils.GSON.toJsonTree(heartbeat()).getAsJsonObject();
        legacyJson.remove("supportsPaimonRustReader");
        BackendHbResponse replay = GsonUtils.GSON.fromJson(legacyJson, BackendHbResponse.class);
        Assertions.assertFalse(replay.isPaimonRustReaderSupported());
        Assertions.assertFalse(GsonUtils.GSON.fromJson("{}", Backend.class).isPaimonRustReaderSupported());
    }

    private BackendHbResponse heartbeat() {
        return new BackendHbResponse(1, 9060, 8040, 8060, 1000, 1000, "test-version", Tag.VALUE_MIX,
                0, 0, false, 8070);
    }
}
