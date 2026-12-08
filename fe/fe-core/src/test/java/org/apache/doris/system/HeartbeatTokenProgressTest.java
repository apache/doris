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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.GenericPool;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TFrontendPingFrontendResult;
import org.apache.doris.thrift.TFrontendPingFrontendStatusCode;
import org.apache.doris.thrift.TMasterInfo;
import org.apache.doris.thrift.TNetworkAddress;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HeartbeatTokenProgressTest {
    private HeartbeatMgr manager;
    private AtomicReference<TMasterInfo> masterInfo;
    private TMasterInfo previousMaster;
    private MockedStatic<FrontendOptions> frontendOptions;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        Field field = HeartbeatMgr.class.getDeclaredField("masterInfo");
        field.setAccessible(true);
        masterInfo = (AtomicReference<TMasterInfo>) field.get(null);
        previousMaster = masterInfo.get();
        frontendOptions = Mockito.mockStatic(FrontendOptions.class);
        frontendOptions.when(FrontendOptions::getLocalHostAddress).thenReturn("127.0.0.1");
        manager = new HeartbeatMgr(Mockito.mock(SystemInfoService.class), false);
        manager.setMaster(1, "cluster-token", 7);
    }

    @AfterEach
    void tearDown() {
        masterInfo.set(previousMaster);
        frontendOptions.close();
    }

    @Test
    void keepsSuccessfulRequestTimeAndReportedReplayPositionSeparately() {
        manager.prepareHeartbeatRound(Set.of("BE:1", "FE:follower"));
        assertEquals(Long.MIN_VALUE, manager.getMinBackendHeartbeatTime());
        assertEquals(-1, manager.getMinFrontendReplayedJournalId());
        manager.updateHeartbeatProgress("BE:1", 7, 100, -1, true);
        manager.updateHeartbeatProgress("FE:follower", 7, 101, 90, true);
        assertEquals(100, manager.getMinBackendHeartbeatTime());
        assertEquals(90, manager.getMinFrontendReplayedJournalId());
        // A newer ping may still report lagging replay; its request time is not replay progress.
        manager.updateHeartbeatProgress("FE:follower", 7, 200, 90, true);
        assertEquals(90, manager.getMinFrontendReplayedJournalId());
        manager.updateHeartbeatProgress("FE:follower", 7, 201, 110, true);
        assertEquals(110, manager.getMinFrontendReplayedJournalId());
    }

    @Test
    @SuppressWarnings("unchecked")
    void frontendPingReportsReplayProgressAndFailure() throws Exception {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getEpoch()).thenReturn(7L);
        Mockito.when(env.getHeartbeatMgr()).thenReturn(manager);
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));
        FrontendService.Client client = Mockito.mock(FrontendService.Client.class);
        GenericPool<FrontendService.Client> pool = Mockito.mock(GenericPool.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        TFrontendPingFrontendResult result = new TFrontendPingFrontendResult()
                .setStatus(TFrontendPingFrontendStatusCode.OK).setReplayedJournalId(100);
        Mockito.when(client.ping(Mockito.any())).thenReturn(result);
        GenericPool<FrontendService.Client> previousPool = ClientPool.frontendHeartbeatPool;
        ClientPool.frontendHeartbeatPool = pool;
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            manager.prepareHeartbeatRound(Set.of("FE:follower"));
            Frontend frontend = new Frontend(FrontendNodeType.FOLLOWER, "follower", "127.0.0.2", 9010);
            HeartbeatMgr.FrontendHeartbeatHandler handler =
                    new HeartbeatMgr.FrontendHeartbeatHandler(frontend, 1, "cluster-token");
            assertEquals(HeartbeatResponse.HbStatus.OK, handler.call().getStatus());
            assertEquals(100, manager.getMinFrontendReplayedJournalId());
            result.setStatus(TFrontendPingFrontendStatusCode.FAILED).setMsg("not ready");
            assertEquals(HeartbeatResponse.HbStatus.BAD, handler.call().getStatus());
            assertEquals(-1, manager.getMinFrontendReplayedJournalId());
        } finally {
            ClientPool.frontendHeartbeatPool = previousPool;
        }
    }

    @Test
    void failuresRestartsAndOldResponsesCannotReuseConfirmations() {
        manager.prepareHeartbeatRound(Set.of("BE:1", "FE:follower"));
        manager.updateHeartbeatProgress("BE:1", 7, 100, -1, true);
        manager.updateHeartbeatProgress("BE:1", 7, 102, -1, false);
        manager.updateHeartbeatProgress("BE:1", 7, 101, -1, true);
        manager.updateHeartbeatProgress("BE:1", 6, 103, -1, true);
        assertEquals(Long.MIN_VALUE, manager.getMinBackendHeartbeatTime());
        manager.updateHeartbeatProgress("BE:1", 7, 104, -1, true);
        assertEquals(104, manager.getMinBackendHeartbeatTime());

        manager.updateHeartbeatProgress("FE:follower", 7, 100, 200, true);
        manager.updateHeartbeatProgress("FE:follower", 7, 101, -1, false);
        assertEquals(-1, manager.getMinFrontendReplayedJournalId());
        // The restarted FE reports a lower replay position; never retain the previous maximum.
        manager.updateHeartbeatProgress("FE:follower", 7, 102, 50, true);
        manager.updateHeartbeatProgress("FE:follower", 7, 100, 200, true);
        assertEquals(50, manager.getMinFrontendReplayedJournalId());
    }

    @Test
    void membershipAndMasterChangesResetMissingProgress() {
        manager.prepareHeartbeatRound(Set.of("BE:1", "FE:follower"));
        manager.updateHeartbeatProgress("BE:1", 7, 100, -1, true);
        manager.updateHeartbeatProgress("FE:follower", 7, 100, 200, true);
        manager.prepareHeartbeatRound(Set.of("BE:1", "BE:2", "FE:follower"));
        assertEquals(Long.MIN_VALUE, manager.getMinBackendHeartbeatTime());
        manager.prepareHeartbeatRound(Set.of("BE:1"));
        assertEquals(100, manager.getMinBackendHeartbeatTime());
        assertEquals(Long.MAX_VALUE, manager.getMinFrontendReplayedJournalId());
        manager.updateHeartbeatProgress("FE:follower", 7, 101, 200, true);
        assertEquals(Long.MAX_VALUE, manager.getMinFrontendReplayedJournalId());

        manager.setMaster(1, "cluster-token", 8);
        manager.prepareHeartbeatRound(Set.of("BE:1"));
        manager.updateHeartbeatProgress("BE:1", 7, 200, -1, true);
        assertEquals(Long.MIN_VALUE, manager.getMinBackendHeartbeatTime());
    }

    @Test
    void persistsTokensWithNodeResponsesAndKeepsFirstCommittedBarrier() {
        Env env = Mockito.mock(Env.class);
        TokenManager tokens = Mockito.mock(TokenManager.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.when(env.getTokenManager()).thenReturn(tokens);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        TokenManager.Snapshot pending = new TokenManager.Snapshot(List.of(
                new TokenManager.TokenEntry("T1", "A"), new TokenManager.TokenEntry("T2", "B")), "T1");
        Mockito.when(tokens.getSnapshot()).thenReturn(pending);
        AtomicLong journal = new AtomicLong(99);
        Mockito.when(editLog.logHeartbeat(Mockito.any())).thenAnswer(invocation -> journal.incrementAndGet());
        HbPackage record = new HbPackage();
        BackendHbResponse response = new BackendHbResponse(1L, "backend", 1, "unavailable");
        record.addHbResponse(response);
        assertEquals(-1, manager.getTokenJournalId(pending));
        manager.persistHeartbeat(env, record);
        assertEquals(List.of(response), record.getHbResults());
        assertEquals(pending.getTokens(), record.getTokens());
        assertEquals("T1", record.getActiveSigningTokenId());
        assertEquals(100, manager.getTokenJournalId(pending));
        manager.persistHeartbeat(env, new HbPackage());
        assertEquals(101, journal.get());
        assertEquals(100, manager.getTokenJournalId(pending));

        TokenManager.Snapshot activated = new TokenManager.Snapshot(pending.getTokens(), "T2");
        Mockito.when(tokens.getSnapshot()).thenReturn(activated);
        Mockito.doThrow(new IllegalStateException("journal failure")).when(editLog).logHeartbeat(Mockito.any());
        assertThrows(IllegalStateException.class, () -> manager.persistHeartbeat(env, new HbPackage()));
        assertEquals(-1, manager.getTokenJournalId(activated));
        assertEquals(100, manager.getTokenJournalId(pending));
        manager.setMaster(1, "cluster-token", 8);
        assertEquals(-1, manager.getTokenJournalId(pending));
    }
}
