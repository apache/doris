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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.GenericPool;
import org.apache.doris.ha.BDBHA;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.FrontendHbResponse;
import org.apache.doris.system.HeartbeatMgr;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TFrontendPingFrontendResult;
import org.apache.doris.thrift.TFrontendPingFrontendStatusCode;
import org.apache.doris.thrift.TFrontendRpcRegistrationRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.function.Supplier;

class FrontendRpcAuthorityTest {
    @ParameterizedTest
    @ValueSource(strings = {"master.example", "remote.example"})
    @SuppressWarnings("unchecked")
    void verifiesFreshColocatedEndpointAndJournalsBeforeAcknowledging(String host) throws Exception {
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        HeartbeatMgr manager = Mockito.mock(HeartbeatMgr.class);
        Frontend member = new Frontend(FrontendNodeType.FOLLOWER, "joining", host, 9011);
        GenericPool<FrontendService.Client> saved = ClientPool.frontendHeartbeatPool;
        GenericPool<FrontendService.Client> pool = Mockito.mock(GenericPool.class);
        FrontendService.Client endpoint = Mockito.mock(FrontendService.Client.class);
        ClientPool.frontendHeartbeatPool = pool;
        try (MockedStatic<Env> envs = Mockito.mockStatic(Env.class)) {
            envs.when(Env::getCurrentEnv).thenReturn(env);
            envs.when(Env::getCurrentHeartbeatMgr).thenReturn(manager);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.isMaster()).thenReturn(true);
            Mockito.when(env.getClusterId()).thenReturn(7);
            Mockito.when(env.getToken()).thenReturn("synthetic token");
            Mockito.when(env.getSelfNode()).thenReturn(new HostInfo("master.example", 9010));
            Mockito.when(env.getFeByName("joining")).thenReturn(member);
            Mockito.when(env.withFrontendRpcAuthorityLock(Mockito.any())).thenAnswer(
                    invocation -> ((Supplier<?>) invocation.getArgument(0)).get());
            Mockito.when(manager.getMasterEpoch()).thenReturn(10L);
            Mockito.when(env.getHaProtocol()).thenReturn(Mockito.mock(BDBHA.class));
            Mockito.doCallRealMethod().when(manager).applyFrontendHeartbeat(Mockito.any(FrontendHbResponse.class));
            Mockito.when(pool.borrowObject(new TNetworkAddress(host, 19020))).thenReturn(endpoint);
            Mockito.when(endpoint.ping(Mockito.any())).thenReturn(new TFrontendPingFrontendResult()
                    .setStatus(TFrontendPingFrontendStatusCode.OK).setNodeName("joining").setEditLogPort(9011)
                    .setRpcPort(19020).setRpcPublicKey("synthetic public key").setProcessUUID(11));
            TFrontendRpcRegistrationRequest request = new TFrontendRpcRegistrationRequest().setClusterId(7)
                    .setToken("synthetic token").setNodeName("joining").setHost(host).setEditLogPort(9011)
                    .setRpcPort(19020).setPublicKey("synthetic public key");
            Assertions.assertEquals(TStatusCode.OK, FrontendRpcAuthority.register(request).getStatus().getStatusCode());
            Assertions.assertEquals(19020, member.getRpcPort());
            Assertions.assertEquals("synthetic public key", member.getRpcPublicKey());
            Mockito.verify(manager).applyFrontendHeartbeat(Mockito.any());
            Mockito.verify(env.getEditLog()).logHeartbeat(Mockito.any());
            request.setNodeName("other");
            Mockito.when(env.getFeByName("other")).thenReturn(null);
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED,
                    FrontendRpcAuthority.register(request).getStatus().getStatusCode());
            request.setNodeName("joining");
            Mockito.when(endpoint.ping(Mockito.any())).thenReturn(new TFrontendPingFrontendResult()
                    .setStatus(TFrontendPingFrontendStatusCode.OK).setNodeName("other").setEditLogPort(9012)
                    .setRpcPort(19020).setRpcPublicKey("synthetic public key"));
            Assertions.assertEquals(TStatusCode.NOT_AUTHORIZED,
                    FrontendRpcAuthority.register(request).getStatus().getStatusCode());
            Mockito.when(endpoint.ping(Mockito.any())).thenReturn(new TFrontendPingFrontendResult()
                    .setStatus(TFrontendPingFrontendStatusCode.OK).setNodeName("joining").setEditLogPort(9011)
                    .setRpcPort(19020).setRpcPublicKey("replacement public key").setProcessUUID(12));
            request.setPublicKey("replacement public key");
            // Resolve the deep stub before do-style stubbing starts Mockito's pending state.
            org.apache.doris.persist.EditLog journal = env.getEditLog();
            Mockito.doThrow(new IllegalStateException("synthetic journal failure"))
                    .when(journal).logHeartbeat(Mockito.any());
            for (int attempt = 0; attempt < 2; attempt++) {
                Assertions.assertEquals(TStatusCode.INTERNAL_ERROR,
                        FrontendRpcAuthority.register(request).getStatus().getStatusCode());
                Assertions.assertEquals("synthetic public key", member.getRpcPublicKey());
                Assertions.assertEquals(11, member.getProcessUUID());
            }
            Mockito.doNothing().when(journal).logHeartbeat(Mockito.any());
            Assertions.assertEquals(TStatusCode.OK,
                    FrontendRpcAuthority.register(request).getStatus().getStatusCode());
            Assertions.assertEquals("replacement public key", member.getRpcPublicKey());
        } finally {
            ClientPool.frontendHeartbeatPool = saved;
        }
    }
}
