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

package org.apache.doris.datasource.scan;

import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

public class PluginDrivenScanNodeBackendCapabilityTest {
    private static final String PAIMON_RUST_READER = "paimon-rust-reader";

    @Test
    public void emptyBackendSetAdvertisesNoCapabilities() {
        Assertions.assertEquals(Collections.emptySet(),
                PluginDrivenScanNode.commonBackendCapabilities(Collections.emptyList()));
    }

    @Test
    public void capabilityMustBeSupportedByEveryEligibleBackend() {
        Backend capable1 = capableBackend(1);
        Backend capable2 = capableBackend(2);
        Backend legacy = new Backend(3, "127.0.0.1", 9050);

        Assertions.assertEquals(Collections.singleton(PAIMON_RUST_READER),
                PluginDrivenScanNode.commonBackendCapabilities(Collections.singletonList(capable1)));
        Assertions.assertEquals(Collections.singleton(PAIMON_RUST_READER),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(capable1, capable2)));
        Assertions.assertEquals(Collections.emptySet(),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(capable1, legacy)));
    }

    @Test
    public void returnedCapabilitiesAreIndependentOfBackendSets() {
        Backend capable = capableBackend(1);
        Set<String> common = PluginDrivenScanNode.commonBackendCapabilities(
                Collections.singletonList(capable));

        Assertions.assertTrue(common.remove(PAIMON_RUST_READER));
        Assertions.assertTrue(capable.getConnectorCapabilities().contains(PAIMON_RUST_READER));
    }

    @Test
    public void lanceApproximationRequiresEveryCandidateToHaveAFreshLease() {
        Backend first = new Backend(1, "127.0.0.1", 9050);
        Backend second = new Backend(2, "127.0.0.2", 9050);
        long now = System.currentTimeMillis();
        BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, now, now,
                "fixture-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        response.setLanceApproxModeSupported(true);
        first.handleHbResponse(response, false);
        Assertions.assertEquals(Collections.emptySet(),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second)));
        second.handleHbResponse(response, false);
        Assertions.assertEquals(Collections.singleton("lance-approx-mode"),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second)));
        Set<String> common = PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second));
        common.clear();
        Assertions.assertTrue(first.getConnectorCapabilities().contains("lance-approx-mode"));
        response.setLanceApproxModeSupported(false);
        second.handleHbResponse(response, false);
        Assertions.assertEquals(Collections.emptySet(),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second)));
    }

    @Test
    public void hudiUuidRequiresEveryEligibleBackendToHaveAFreshLease() {
        Backend first = new Backend(1, "127.0.0.1", 9050);
        Backend second = new Backend(2, "127.0.0.2", 9050);
        long now = System.currentTimeMillis();
        BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, now, now,
                "fixture-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        response.setHudiUuidReaderSupported(true);
        first.handleHbResponse(response, false);
        Assertions.assertEquals(Collections.emptySet(),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second)));
        second.handleHbResponse(response, false);
        Assertions.assertEquals(Collections.singleton("hudi-uuid-reader"),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second)));
        response.setHudiUuidReaderSupported(false);
        second.handleHbResponse(response, false);
        Assertions.assertTrue(second.isAlive());
        Assertions.assertEquals(Collections.emptySet(),
                PluginDrivenScanNode.commonBackendCapabilities(Arrays.asList(first, second)));
    }

    @Test
    public void hudiUuidRejectsCloudSmoothUpgradeSourcesBeforeScheduling() {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(node, "scanNodeProperties",
                Map.of(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS, "Hudi UUID reads"));
        Backend source = new Backend(7, "127.0.0.1", 9050);
        source.setSmoothUpgradeSrc(true);
        FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(policy.getBackends()).thenReturn(Arrays.asList(new Backend(8, "127.0.0.2", 9050), source));
        Deencapsulation.setField(node, "backendPolicy", policy);
        UserException error = Assertions.assertThrows(UserException.class, node::createScanRangeLocations);
        Assertions.assertTrue(error.getMessage().contains("Hudi UUID reads"));
        Assertions.assertTrue(error.getMessage().contains("smooth upgrade source"));
        Assertions.assertTrue(error.getMessage().contains("backend 7"));
    }

    private static Backend capableBackend(long id) {
        return GsonUtils.GSON.fromJson(
                "{\"id\":" + id + ",\"supportsPaimonRustReader\":true}", Backend.class);
    }
}
