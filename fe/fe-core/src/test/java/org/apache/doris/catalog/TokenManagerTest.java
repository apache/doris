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

package org.apache.doris.catalog;

import org.apache.doris.catalog.TokenManager.Snapshot;
import org.apache.doris.catalog.TokenManager.TokenEntry;
import org.apache.doris.common.Config;
import org.apache.doris.ha.MasterInfo;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.HeartbeatMgr;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenManagerTest {
    private final AtomicLong now = new AtomicLong(100);
    private final Env env = Mockito.mock(Env.class);
    private final HeartbeatMgr heartbeatMgr = Mockito.mock(HeartbeatMgr.class);
    private TokenManager manager;
    private int previousPeriod;
    private int previousTimeout;
    private int previousCapacity;

    @BeforeEach
    void setUp() {
        previousPeriod = Config.token_generate_period_hour;
        previousTimeout = Config.token_rotation_wait_timeout_second;
        previousCapacity = Config.token_queue_size;
        Config.token_generate_period_hour = 1;
        Config.token_rotation_wait_timeout_second = 10;
        Config.token_queue_size = 2;
        manager = new TokenManager(now::get);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getEpoch()).thenReturn(7L);
        Mockito.when(env.getHeartbeatMgr()).thenReturn(heartbeatMgr);
        Mockito.when(heartbeatMgr.getTokenJournalId(Mockito.any())).thenReturn(-1L);
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(Long.MAX_VALUE);
        Mockito.when(heartbeatMgr.getMinFrontendReplayedJournalId()).thenReturn(Long.MAX_VALUE);
        manager.initializeMaster(env);
    }

    @AfterEach
    void tearDown() {
        Config.token_generate_period_hour = previousPeriod;
        Config.token_rotation_wait_timeout_second = previousTimeout;
        Config.token_queue_size = previousCapacity;
    }

    private Snapshot prepare() {
        now.addAndGet(TimeUnit.HOURS.toNanos(1));
        manager.advance(env);
        assertTrue(manager.getSnapshot().hasPendingToken());
        return manager.getSnapshot();
    }

    private void persisted(long journalId) {
        Mockito.when(heartbeatMgr.getTokenJournalId(manager.getSnapshot())).thenReturn(journalId);
    }

    @Test
    void waitsForCandidatePersistenceAndFrontendReplay() {
        Snapshot pending = prepare();
        String active = pending.getActiveSigningTokenId();
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
        persisted(100);
        Mockito.when(heartbeatMgr.getMinFrontendReplayedJournalId()).thenReturn(99L);
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
        Mockito.when(heartbeatMgr.getMinFrontendReplayedJournalId()).thenReturn(100L);
        manager.advance(env);
        assertFalse(manager.getSnapshot().hasPendingToken());
        assertNotEquals(active, manager.getSnapshot().getActiveSigningTokenId());
        assertTrue(manager.getSnapshot().contains(pending.getActiveToken()));
    }

    @Test
    void waitsForBackendRequestAfterTokenPublication() {
        long oldRequest = now.get();
        Snapshot pending = prepare();
        persisted(100);
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(oldRequest);
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(now.get());
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(now.incrementAndGet());
        manager.advance(env);
        assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void timeoutCannotActivateAnUnpersistedCandidate() {
        Snapshot pending = prepare();
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(Long.MIN_VALUE);
        Mockito.when(heartbeatMgr.getMinFrontendReplayedJournalId()).thenReturn(-1L);
        now.addAndGet(TimeUnit.SECONDS.toNanos(10));
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
        persisted(100);
        manager.advance(env);
        assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void masterTermChangeStopsRotation() {
        Snapshot pending = prepare();
        persisted(100);
        Mockito.when(env.getEpoch()).thenReturn(8L);
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
    }

    @Test
    void imageRecoveryPreservesCandidateAndResetsWait() throws Exception {
        Snapshot pending = prepare();
        MasterInfo image = new MasterInfo("host", 8030, 9020);
        image.setTokens(pending.getTokens(), pending.getActiveSigningTokenId());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        image.write(new DataOutputStream(bytes));
        MasterInfo loaded = MasterInfo.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        manager = new TokenManager(now::get);
        manager.replay(loaded.getTokens(), loaded.getActiveSigningTokenId());
        Mockito.when(env.getEpoch()).thenReturn(8L);
        now.incrementAndGet();
        manager.initializeMaster(env);
        assertEquals(pending.getActiveSigningTokenId(), manager.getSnapshot().getActiveSigningTokenId());
        assertTrue(manager.getSnapshot().hasPendingToken());
        manager.advance(env);
        assertTrue(manager.getSnapshot().hasPendingToken());
        persisted(220);
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(now.get());
        manager.advance(env);
        assertTrue(manager.getSnapshot().hasPendingToken());
        Mockito.when(heartbeatMgr.getMinBackendHeartbeatTime()).thenReturn(now.incrementAndGet());
        manager.advance(env);
        assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void recoveryWithOldActiveStillAcceptsTheActivatedToken() throws Exception {
        Snapshot pending = prepare();
        HbPackage record = new HbPackage();
        record.setTokens(pending.getTokens(), pending.getActiveSigningTokenId());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        record.write(new DataOutputStream(bytes));
        persisted(100);
        manager.advance(env);
        String activatedToken = manager.getSnapshot().getActiveToken();
        assertNotEquals(pending.getActiveToken(), activatedToken);

        HbPackage restored = HbPackage.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        TokenManager follower = new TokenManager(now::get);
        follower.replay(restored.getTokens(), restored.getActiveSigningTokenId());
        assertEquals(pending.getActiveToken(), follower.getSnapshot().getActiveToken());
        assertTrue(follower.getSnapshot().contains(activatedToken));
        Snapshot recovered = follower.getSnapshot();
        HbPackage ordinary = GsonUtils.GSON.fromJson("{\"hbr\":[]}", HbPackage.class);
        follower.replay(ordinary.getTokens(), ordinary.getActiveSigningTokenId());
        assertSame(recovered, follower.getSnapshot());
    }

    @Test
    void evictsOnlyAfterActivationAndKeepsOnePendingToken() {
        String original = manager.getSnapshot().getActiveToken();
        Snapshot pending = prepare();
        now.addAndGet(TimeUnit.HOURS.toNanos(1));
        manager.advance(env);
        assertSame(pending, manager.getSnapshot());
        persisted(100);
        manager.advance(env);
        assertEquals(2, manager.getSnapshot().getTokens().size());
        prepare();
        assertEquals(3, manager.getSnapshot().getTokens().size());
        assertTrue(manager.getSnapshot().contains(original));
        persisted(200);
        manager.advance(env);
        assertEquals(2, manager.getSnapshot().getTokens().size());
        assertFalse(manager.getSnapshot().contains(original));
    }

    @Test
    void rejectsMalformedSnapshotsWithoutChangingState() {
        Snapshot previous = manager.getSnapshot();
        assertThrows(IllegalArgumentException.class, () -> manager.replay(null, "T1"));
        assertThrows(IllegalArgumentException.class,
                () -> manager.replay(List.of(new TokenEntry("T1", "A")), "missing"));
        assertThrows(IllegalArgumentException.class,
                () -> manager.replay(List.of(new TokenEntry("T1", "A"), new TokenEntry("T1", "B")), "T1"));
        assertSame(previous, manager.getSnapshot());
    }
}
