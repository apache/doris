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

package org.apache.doris.rpc;

import org.apache.doris.system.Backend;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

class FrontendRpcKeyRegistrationTest {
    private static Backend worker() {
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getBrpcPort()).thenReturn(8060);
        return backend;
    }

    @Test
    void anUninitializedDeadBackendHasNoEndpointToProbe() throws Exception {
        Backend backend = Mockito.mock(Backend.class);
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> {
                    throw new AssertionError("An uninitialized endpoint must not be contacted");
                }, 0);
    }

    @Test
    void probesAreIssuedTogetherAndCancelledAtTheDeadline() {
        Backend first = worker();
        Backend second = worker();
        Mockito.when(first.isAlive()).thenReturn(true);
        Mockito.when(second.isAlive()).thenReturn(true);
        SettableFuture<Boolean> a = SettableFuture.create();
        SettableFuture<Boolean> b = SettableFuture.create();
        AtomicInteger probes = new AtomicInteger();
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(first, second), backend -> {
                    probes.incrementAndGet();
                    return backend == first ? a : b;
                }, 30));
        Assertions.assertEquals(2, probes.get());
        Assertions.assertTrue(a.isCancelled());
        Assertions.assertTrue(b.isCancelled());
    }

    @Test
    void waitsUntilAReachableWorkerRegistersTheKey() throws Exception {
        Backend backend = worker();
        AtomicInteger probes = new AtomicInteger();
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend),
                ignored -> Futures.immediateFuture(probes.incrementAndGet() >= 2), 1000);
        Assertions.assertEquals(2, probes.get());
    }

    @Test
    void unregisteredWorkersCannotOpenQueryListeners() {
        Backend backend = worker();
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(backend), ignored -> Futures.immediateFuture(false), 0));
    }

    @Test
    void unreachableAliveWorkersCannotBeTreatedAsRegistered() {
        Backend backend = worker();
        Mockito.when(backend.isAlive()).thenReturn(true);
        Assertions.assertThrows(IOException.class, () -> FrontendRpcKeyRegistration.awaitPublication(
                () -> List.of(backend), ignored -> Futures.immediateFuture(null), 0));
    }

    @Test
    void unreachableDeadWorkersDoNotPreventRecovery() throws Exception {
        Backend backend = worker();
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend), ignored -> Futures.immediateFuture(null), 0);
    }

    @Test
    void legacyOrRegisteredWorkersAndEmptyClustersCanStart() throws Exception {
        Backend backend = worker();
        FrontendRpcKeyRegistration.awaitPublication(() -> List.of(backend), ignored -> Futures.immediateFuture(true), 0);
        FrontendRpcKeyRegistration.awaitPublication(List::of, ignored -> Futures.immediateFuture(false), 0);
    }
}
