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

import org.apache.doris.catalog.BrokerMgr;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TokenManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TMasterInfo;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class HeartbeatTokenPersistenceTest {
    private HeartbeatMgr manager;
    private AtomicReference<TMasterInfo> masterInfo;
    private TMasterInfo previousMaster;
    private MockedStatic<FrontendOptions> frontendOptions;
    private MockedStatic<Env> mockedEnv;
    private final Env env = Mockito.mock(Env.class);
    private final TokenManager tokens = Mockito.mock(TokenManager.class);
    private final EditLog editLog = Mockito.mock(EditLog.class);
    private final TokenManager.Snapshot pending = new TokenManager.Snapshot(List.of(
            new TokenManager.TokenEntry("T1", "A"), new TokenManager.TokenEntry("T2", "B")), "T1");

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        Field field = HeartbeatMgr.class.getDeclaredField("masterInfo");
        field.setAccessible(true);
        masterInfo = (AtomicReference<TMasterInfo>) field.get(null);
        previousMaster = masterInfo.get();
        frontendOptions = Mockito.mockStatic(FrontendOptions.class);
        frontendOptions.when(FrontendOptions::getLocalHostAddress).thenReturn("127.0.0.1");
        SystemInfoService nodeMgr = Mockito.mock(SystemInfoService.class);
        Mockito.when(nodeMgr.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of());
        manager = new HeartbeatMgr(nodeMgr, false);
        // Keep this round test focused on heartbeat logging, without scheduling the TTL refresh worker.
        Deencapsulation.setField(manager, "lastChangelogTtlRefreshMs", Long.MAX_VALUE);
        BrokerMgr brokers = Mockito.mock(BrokerMgr.class);
        Mockito.when(brokers.getBrokerListMap()).thenReturn(Map.of());
        Mockito.when(env.getBrokerMgr()).thenReturn(brokers);
        Mockito.when(env.getFrontends(null)).thenReturn(List.of());
        Mockito.when(env.getFrontendInfos()).thenReturn(List.of());
        mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        manager.setMaster(1, "cluster-token", 7);
        Mockito.when(env.getTokenManager()).thenReturn(tokens);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(tokens.getSnapshot()).thenReturn(pending);
    }

    @AfterEach
    void tearDown() {
        masterInfo.set(previousMaster);
        frontendOptions.close();
        mockedEnv.close();
    }

    @Test
    void recordsTimeAfterSuccessfulWriteAndPreservesItAcrossHeartbeats() {
        AtomicLong writeCompleted = new AtomicLong();
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(manager.getTokenPersistTimeMs(pending).isEmpty());
            writeCompleted.set(System.currentTimeMillis());
            return null;
        }).when(editLog).logHeartbeat(Mockito.any());
        manager.runAfterCatalogReady();
        ArgumentCaptor<HbPackage> records = ArgumentCaptor.forClass(HbPackage.class);
        Mockito.verify(editLog).logHeartbeat(records.capture());
        HbPackage record = records.getValue();
        Assertions.assertTrue(record.getHbResults().isEmpty());
        Assertions.assertEquals(pending.getTokens(), record.getTokens());
        Assertions.assertEquals("T1", record.getActiveSigningTokenId());
        long firstTime = manager.getTokenPersistTimeMs(pending).orElseThrow();
        Assertions.assertTrue(firstTime - writeCompleted.get() >= 0);
        Assertions.assertTrue(System.currentTimeMillis() - firstTime >= 0);

        Mockito.doNothing().when(editLog).logHeartbeat(Mockito.any());
        manager.runAfterCatalogReady();
        Assertions.assertEquals(firstTime, manager.getTokenPersistTimeMs(pending).orElseThrow());
        Mockito.verify(editLog, Mockito.times(2)).logHeartbeat(Mockito.any());
    }

    @Test
    void failedWritesDoNotStartTheDelayForANewSnapshot() {
        Mockito.doThrow(new IllegalStateException("journal failure")).when(editLog).logHeartbeat(Mockito.any());
        Assertions.assertThrows(IllegalStateException.class, () -> manager.runAfterCatalogReady());
        Assertions.assertTrue(manager.getTokenPersistTimeMs(pending).isEmpty());
        Mockito.verify(tokens, Mockito.never()).advance(env);
        Mockito.doNothing().when(editLog).logHeartbeat(Mockito.any());
        manager.runAfterCatalogReady();
        long firstTime = manager.getTokenPersistTimeMs(pending).orElseThrow();

        TokenManager.Snapshot activated = new TokenManager.Snapshot(pending.getTokens(), "T2");
        Mockito.when(tokens.getSnapshot()).thenReturn(activated);
        Mockito.doThrow(new IllegalStateException("journal failure")).when(editLog).logHeartbeat(Mockito.any());
        Assertions.assertThrows(IllegalStateException.class, () -> manager.runAfterCatalogReady());
        Assertions.assertTrue(manager.getTokenPersistTimeMs(activated).isEmpty());
        Assertions.assertEquals(firstTime, manager.getTokenPersistTimeMs(pending).orElseThrow());
    }

    @Test
    void advancesOnlyAfterLoggingAndPersistsTheChangeInTheNextRound() {
        TokenManager.Snapshot activated = new TokenManager.Snapshot(pending.getTokens(), "T2");
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(manager.getTokenPersistTimeMs(pending).isPresent());
            Mockito.when(tokens.getSnapshot()).thenReturn(activated);
            return null;
        }).when(tokens).advance(env);
        manager.runAfterCatalogReady();
        Assertions.assertTrue(manager.getTokenPersistTimeMs(activated).isEmpty());
        Mockito.doNothing().when(tokens).advance(env);
        manager.runAfterCatalogReady();
        ArgumentCaptor<HbPackage> records = ArgumentCaptor.forClass(HbPackage.class);
        Mockito.verify(editLog, Mockito.times(2)).logHeartbeat(records.capture());
        Assertions.assertEquals("T1", records.getAllValues().get(0).getActiveSigningTokenId());
        Assertions.assertEquals("T2", records.getAllValues().get(1).getActiveSigningTokenId());
        Assertions.assertTrue(manager.getTokenPersistTimeMs(activated).isPresent());
    }

    @Test
    void masterChangeRequiresTheRecoveredSnapshotToBePersistedAgain() {
        manager.runAfterCatalogReady();
        Assertions.assertTrue(manager.getTokenPersistTimeMs(pending).isPresent());
        manager.setMaster(1, "cluster-token", 8);
        Assertions.assertTrue(manager.getTokenPersistTimeMs(pending).isEmpty());
        long beforeWrite = System.currentTimeMillis();
        manager.runAfterCatalogReady();
        Assertions.assertTrue(manager.getTokenPersistTimeMs(pending).orElseThrow() - beforeWrite >= 0);
    }
}
