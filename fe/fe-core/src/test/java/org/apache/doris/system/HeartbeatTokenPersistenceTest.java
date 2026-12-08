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
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TMasterInfo;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HeartbeatTokenPersistenceTest {
    private HeartbeatMgr manager;
    private AtomicReference<TMasterInfo> masterInfo;
    private TMasterInfo previousMaster;
    private MockedStatic<FrontendOptions> frontendOptions;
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
        manager = new HeartbeatMgr(Mockito.mock(SystemInfoService.class), false);
        manager.setMaster(1, "cluster-token", 7);
        Mockito.when(env.getTokenManager()).thenReturn(tokens);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(tokens.getSnapshot()).thenReturn(pending);
    }

    @AfterEach
    void tearDown() {
        masterInfo.set(previousMaster);
        frontendOptions.close();
    }

    @Test
    void recordsTimeAfterSuccessfulWriteAndPreservesItAcrossHeartbeats() {
        AtomicLong writeCompleted = new AtomicLong();
        Mockito.doAnswer(invocation -> {
            assertTrue(manager.getTokenPersistTimeMs(pending).isEmpty());
            writeCompleted.set(System.currentTimeMillis());
            return null;
        }).when(editLog).logHeartbeat(Mockito.any());
        HbPackage record = new HbPackage();
        BackendHbResponse response = new BackendHbResponse(1L, "backend", 1, "unavailable");
        record.addHbResponse(response);
        manager.persistHeartbeat(env, record);
        assertEquals(List.of(response), record.getHbResults());
        assertEquals(pending.getTokens(), record.getTokens());
        assertEquals("T1", record.getActiveSigningTokenId());
        long firstTime = manager.getTokenPersistTimeMs(pending).orElseThrow();
        assertTrue(firstTime - writeCompleted.get() >= 0);
        assertTrue(System.currentTimeMillis() - firstTime >= 0);

        Mockito.doNothing().when(editLog).logHeartbeat(Mockito.any());
        manager.persistHeartbeat(env, new HbPackage());
        assertEquals(firstTime, manager.getTokenPersistTimeMs(pending).orElseThrow());
        Mockito.verify(editLog, Mockito.times(2)).logHeartbeat(Mockito.any());
    }

    @Test
    void failedWritesDoNotStartTheDelayForANewSnapshot() {
        Mockito.doThrow(new IllegalStateException("journal failure")).when(editLog).logHeartbeat(Mockito.any());
        assertThrows(IllegalStateException.class, () -> manager.persistHeartbeat(env, new HbPackage()));
        assertTrue(manager.getTokenPersistTimeMs(pending).isEmpty());
        Mockito.doNothing().when(editLog).logHeartbeat(Mockito.any());
        manager.persistHeartbeat(env, new HbPackage());
        long firstTime = manager.getTokenPersistTimeMs(pending).orElseThrow();

        TokenManager.Snapshot activated = new TokenManager.Snapshot(pending.getTokens(), "T2");
        Mockito.when(tokens.getSnapshot()).thenReturn(activated);
        Mockito.doThrow(new IllegalStateException("journal failure")).when(editLog).logHeartbeat(Mockito.any());
        assertThrows(IllegalStateException.class, () -> manager.persistHeartbeat(env, new HbPackage()));
        assertTrue(manager.getTokenPersistTimeMs(activated).isEmpty());
        assertEquals(firstTime, manager.getTokenPersistTimeMs(pending).orElseThrow());
    }

    @Test
    void masterChangeRequiresTheRecoveredSnapshotToBePersistedAgain() {
        manager.persistHeartbeat(env, new HbPackage());
        assertTrue(manager.getTokenPersistTimeMs(pending).isPresent());
        manager.setMaster(1, "cluster-token", 8);
        assertTrue(manager.getTokenPersistTimeMs(pending).isEmpty());
        long beforeWrite = System.currentTimeMillis();
        manager.persistHeartbeat(env, new HbPackage());
        assertTrue(manager.getTokenPersistTimeMs(pending).orElseThrow() - beforeWrite >= 0);
    }
}
