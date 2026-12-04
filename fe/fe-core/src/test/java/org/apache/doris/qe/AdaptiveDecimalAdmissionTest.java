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

package org.apache.doris.qe;

import org.apache.doris.planner.PlanFragment;
import org.apache.doris.system.Backend;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

class AdaptiveDecimalAdmissionTest {
    @Test
    void queuedPlanChecksItsAssignedProcessAndCapabilityAtDispatch() throws Exception {
        PlanFragment fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(fragment.getAdaptiveDecimalBackend()).thenReturn(new PlanFragment.AdaptiveDecimalBackend(7, 100));
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getProcessEpoch()).thenReturn(100L);
        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(true);

        Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> id == 7 ? backend : null);
        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(false);
        Assertions.assertThrows(Coordinator.AdaptiveDecimalReplanException.class,
                () -> Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> backend));

        Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(true);
        Mockito.when(backend.getProcessEpoch()).thenReturn(101L);
        Assertions.assertThrows(Coordinator.AdaptiveDecimalReplanException.class,
                () -> Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> backend));
        Assertions.assertThrows(Coordinator.AdaptiveDecimalReplanException.class,
                () -> Coordinator.validateAdaptiveDecimalBackend(List.of(fragment), id -> null));
    }

    @Test
    void ordinaryPlanNeedsNoBackendCheck() throws Exception {
        PlanFragment ordinary = Mockito.mock(PlanFragment.class);
        Coordinator.validateAdaptiveDecimalBackend(List.of(ordinary), id -> {
            throw new AssertionError("ordinary aggregate must not require a private state capability");
        });
    }
}
