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

import org.apache.doris.connector.ConnectorBackendCapabilities;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

class BackendPaimonRustWriterCapabilityTest {
    @Test
    void freshCapabilityIsRuntimeStateAndDoesNotSurviveAnImage() {
        Backend backend = backend();
        Assertions.assertFalse(backend.isPaimonRustWriterSupported());
        backend.handleHbResponse(heartbeat(System.currentTimeMillis(), true), false);
        Assertions.assertTrue(backend.isPaimonRustWriterSupported());
        Assertions.assertTrue(backend.getConnectorCapabilities().contains("paimon-rust-writer"));
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertFalse(restored.isPaimonRustWriterSupported());
    }

    @Test
    void unavailableCapabilityClearsPreviouslyVerifiedSupport() {
        Backend backend = backend();
        backend.handleHbResponse(heartbeat(System.currentTimeMillis(), true), false);
        Assertions.assertTrue(backend.isPaimonRustWriterSupported());
        Assertions.assertTrue(backend.handleHbResponse(heartbeat(System.currentTimeMillis(), false), false));
        Assertions.assertFalse(backend.isPaimonRustWriterSupported());
        Assertions.assertTrue(backend.isAlive());
    }

    @Test
    void failedHeartbeatClearsCapabilityBeforeTheLivenessGraceExpires() {
        Backend backend = backend();
        backend.handleHbResponse(heartbeat(System.currentTimeMillis(), true), false);
        Assertions.assertTrue(backend.isPaimonRustWriterSupported());
        Assertions.assertTrue(backend.handleHbResponse(
                new BackendHbResponse(1, "127.0.0.1", backend.getLastUpdateMs(), "fixture failure"), false));
        Assertions.assertFalse(backend.isPaimonRustWriterSupported());
    }

    @Test
    void historicalReplayCannotEnableExecutionButFreshBroadcastCan() {
        Backend backend = backend();
        long beforeProcessStart = ManagementFactory.getRuntimeMXBean().getStartTime() - 1;
        backend.handleHbResponse(heartbeat(beforeProcessStart, true), true);
        Assertions.assertFalse(backend.isPaimonRustWriterSupported());
        backend.handleHbResponse(heartbeat(System.currentTimeMillis(), true), true);
        Assertions.assertTrue(backend.isPaimonRustWriterSupported());
    }

    @Test
    void staleOrFutureHeartbeatsCannotEnableExecution() {
        for (long offset : new long[] {-TimeUnit.DAYS.toMillis(1), TimeUnit.DAYS.toMillis(1)}) {
            Backend backend = backend();
            backend.handleHbResponse(heartbeat(System.currentTimeMillis() + offset, true), false);
            Assertions.assertFalse(backend.isPaimonRustWriterSupported());
        }
    }

    @Test
    void mixedAndEmptyFleetsCannotSelectRustWriter() {
        Backend supported = backend();
        supported.handleHbResponse(heartbeat(System.currentTimeMillis(), true), false);
        Backend legacy = new Backend(2, "127.0.0.2", 9050);
        legacy.handleHbResponse(heartbeat(System.currentTimeMillis(), false), false);
        Assertions.assertTrue(ConnectorBackendCapabilities.intersect(Collections.singletonList(supported))
                .contains("paimon-rust-writer"));
        Assertions.assertFalse(ConnectorBackendCapabilities.intersect(Arrays.asList(supported, legacy))
                .contains("paimon-rust-writer"));
        Assertions.assertTrue(ConnectorBackendCapabilities.intersect(Collections.emptyList()).isEmpty());
        Assertions.assertFalse(new org.apache.doris.thrift.TBackendInfo().isSetSupportsPaimonRustWriter());
    }

    @Test
    void readerV2RequiresFreshVersionedRuntimeHeartbeat() {
        Backend backend = backend();
        BackendHbResponse response = heartbeat(System.currentTimeMillis(), true);
        response.setPaimonRustReaderSupported(true);
        backend.handleHbResponse(response, false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        response.setPaimonRustReaderVersion(2);
        backend.handleHbResponse(response, false);
        Assertions.assertTrue(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        Backend restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(backend), Backend.class);
        Assertions.assertFalse(restored.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        backend.handleHbResponse(new BackendHbResponse(1, "127.0.0.1", backend.getLastUpdateMs(), "failure"), false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        response.setPaimonRustReaderVersion(0);
        backend.handleHbResponse(response, false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
        response.setPaimonRustReaderVersion(2);
        response.setPaimonRustReaderSupported(false);
        backend.handleHbResponse(response, false);
        Assertions.assertFalse(backend.getConnectorCapabilities().contains("paimon-rust-reader-v2"));
    }

    private static Backend backend() {
        return new Backend(1, "127.0.0.1", 9050);
    }

    private static BackendHbResponse heartbeat(long time, boolean supports) {
        BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, time, time - 1000,
                "fixture-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        response.setPaimonRustWriterSupported(supports);
        return response;
    }
}
