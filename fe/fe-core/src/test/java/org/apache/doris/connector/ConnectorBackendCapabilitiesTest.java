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

package org.apache.doris.connector;

import org.apache.doris.datasource.scan.FederationBackendPolicy;
import org.apache.doris.system.Backend;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Set;

public class ConnectorBackendCapabilitiesTest {
    @Test
    public void sessionUsesOnlyBackendsSelectedForThisStatement() {
        Backend selected = Mockito.mock(Backend.class);
        Mockito.when(selected.getConnectorCapabilities()).thenReturn(Set.of("paimon-rust-reader", "native-avro-reader"));
        try (MockedStatic<FederationBackendPolicy> policy = Mockito.mockStatic(FederationBackendPolicy.class)) {
            policy.when(FederationBackendPolicy::getQueryAvailableBackends)
                    .thenReturn(Collections.singletonList(selected));
            ConnectorSessionImpl session = new ConnectorSessionImpl("q", "user", "UTC", "en", 1, "catalog",
                    Collections.emptyMap(), Collections.emptyMap());
            Assertions.assertEquals(Set.of("paimon-rust-reader", "native-avro-reader"), session.getBackendCapabilities());
            policy.verify(FederationBackendPolicy::getQueryAvailableBackends);
        }
    }

    @Test
    public void selectedOldBackendStillPreventsAdmission() {
        Backend current = Mockito.mock(Backend.class);
        Backend old = Mockito.mock(Backend.class);
        Mockito.when(current.getConnectorCapabilities()).thenReturn(Set.of("paimon-rust-reader", "native-avro-reader"));
        Mockito.when(old.getConnectorCapabilities()).thenReturn(Collections.emptySet());
        Assertions.assertTrue(ConnectorBackendCapabilities.intersect(List.of(current, old)).isEmpty());
        Assertions.assertTrue(ConnectorBackendCapabilities.intersect(Collections.emptyList()).isEmpty());
    }
}
