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
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TMasterInfo;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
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
    private final AtomicLong journal = new AtomicLong(100);
    private final List<HbPackage> committed = new ArrayList<>();
    private final Env env = Mockito.mock(Env.class);
    private final EditLog editLog = Mockito.mock(EditLog.class);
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
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.doAnswer(invocation -> {
            HbPackage record = invocation.getArgument(0);
            // A pending journal record must not be the publicly readable state yet.
            Snapshot previous = manager.getSnapshot();
            if (previous != null) {
                assertTrue(previous.getJournalId() <= journal.get());
            }
            committed.add(record);
            return journal.incrementAndGet();
        }).when(editLog).logHeartbeat(Mockito.any());
        manager.initializeMaster(env);
    }

    @AfterEach
    void tearDown() {
        Config.token_generate_period_hour = previousPeriod;
        Config.token_rotation_wait_timeout_second = previousTimeout;
        Config.token_queue_size = previousCapacity;
    }

    private Snapshot prepare(Set<String> nodes) {
        now.addAndGet(TimeUnit.HOURS.toNanos(1));
        manager.advance(env, nodes);
        assertTrue(manager.getSnapshot().hasPendingToken());
        return manager.getSnapshot();
    }

    @Test
    void waitsForRequestTimesForBothFrontendAndBackend() throws Exception {
        String active = manager.getSnapshot().getActiveSigningTokenId();
        long oldRequest = manager.heartbeatRequestTime();
        Set<String> nodes = Set.of("FE:follower", "BE:1");
        Snapshot pending = prepare(nodes);
        TMasterInfo heartbeat = new TMasterInfo();
        heartbeat.setEpoch(7);
        manager.prepareHeartbeat(heartbeat);
        assertEquals(2, heartbeat.getTokensSize());
        assertEquals(pending.getActiveToken(), heartbeat.getAuthToken());
        assertEquals(active, heartbeat.getActiveSigningTokenId());

        // The response arrives after publication, but its request preceded publication.
        manager.recordHeartbeat("FE:follower", 7, oldRequest, 1, true, true);
        manager.recordHeartbeat("BE:1", 7, now.get(), 1, true, true);
        manager.advance(env, nodes);
        assertSame(pending, manager.getSnapshot()); // Equality is not after the change either.

        now.incrementAndGet();
        manager.recordHeartbeat("FE:follower", 7, now.get(), 1, true, true);
        manager.advance(env, nodes);
        assertSame(pending, manager.getSnapshot());
        manager.recordHeartbeat("BE:1", 7, now.get(), 1, true, true);
        manager.advance(env, nodes);
        assertFalse(manager.getSnapshot().hasPendingToken());
        assertNotEquals(active, manager.getSnapshot().getActiveSigningTokenId());
        assertTrue(manager.getSnapshot().contains(pending.getActiveToken()));
    }

    @Test
    void ignoresOldEpochAndLateResponsesAfterFailure() {
        Set<String> nodes = Set.of("BE:1");
        Snapshot pending = prepare(nodes);
        now.incrementAndGet();
        manager.recordHeartbeat("BE:1", 6, now.get(), 1, true, true);
        manager.advance(env, nodes);
        assertSame(pending, manager.getSnapshot());
        long first = now.incrementAndGet();
        manager.recordHeartbeat("BE:1", 7, first + 1, 0, false, false);
        manager.recordHeartbeat("BE:1", 7, first, 1, true, true);
        manager.advance(env, nodes);
        assertSame(pending, manager.getSnapshot());
        now.addAndGet(2);
        manager.recordHeartbeat("BE:1", 7, now.get(), 2, true, true);
        manager.advance(env, nodes);
        assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void legacyBackendDoesNotConfirmCandidateButTimeoutCanActivate() {
        Set<String> nodes = Set.of("BE:old", "FE:old");
        Snapshot pending = prepare(nodes);
        now.incrementAndGet();
        manager.recordHeartbeat("BE:old", 7, now.get(), 1, false, true);
        manager.recordHeartbeat("FE:old", 7, now.get(), 1, false, true);
        manager.advance(env, nodes);
        assertSame(pending, manager.getSnapshot());
        now.addAndGet(TimeUnit.SECONDS.toNanos(10));
        manager.advance(env, nodes);
        assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void failedCommitDoesNotPublishCandidateOrActiveId() {
        Snapshot previous = manager.getSnapshot();
        Mockito.doAnswer(invocation -> {
            assertSame(previous, manager.getSnapshot());
            throw new IllegalStateException("injected journal failure");
        }).when(editLog).logHeartbeat(Mockito.any());
        now.addAndGet(TimeUnit.HOURS.toNanos(1));
        assertThrows(IllegalStateException.class, () -> manager.advance(env, Set.of()));
        assertSame(previous, manager.getSnapshot());
    }

    @Test
    void failedActivationKeepsSendingPreviousToken() {
        Snapshot pending = prepare(Set.of());
        Mockito.doAnswer(invocation -> {
            assertSame(pending, manager.getSnapshot());
            throw new IllegalStateException("injected activation failure");
        }).when(editLog).logHeartbeat(Mockito.any());
        assertThrows(IllegalStateException.class, () -> manager.advance(env, Set.of()));
        assertSame(pending, manager.getSnapshot());
        assertTrue(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void imageAndJournalRecoveryPreservePendingTokenAndResetWait() throws Exception {
        Snapshot pending = prepare(Set.of("BE:1"));
        MasterInfo image = new MasterInfo("host", 8030, 9020);
        image.setTokens(pending.getTokens(), pending.getActiveSigningTokenId());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        image.write(new DataOutputStream(bytes));
        MasterInfo loaded = MasterInfo.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        manager = new TokenManager(now::get);
        manager.replay(loaded.getTokens(), loaded.getActiveSigningTokenId(), 150);
        Mockito.when(env.getReplayedJournalId()).thenReturn(220L);
        Mockito.when(env.getEpoch()).thenReturn(8L);
        manager.initializeMaster(env);
        assertEquals(220, manager.getSnapshot().getJournalId());
        assertEquals(pending.getActiveSigningTokenId(), manager.getSnapshot().getActiveSigningTokenId());
        assertTrue(manager.getSnapshot().hasPendingToken());
        manager.advance(env, Set.of("BE:1"));
        assertTrue(manager.getSnapshot().hasPendingToken());
        now.incrementAndGet();
        manager.recordHeartbeat("BE:1", 8, now.get(), 1, true, true);
        journal.set(220);
        manager.advance(env, Set.of("BE:1"));

        HbPackage activation = committed.get(committed.size() - 1);
        bytes.reset();
        activation.write(new DataOutputStream(bytes));
        HbPackage restored = HbPackage.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        TokenManager follower = new TokenManager(now::get);
        follower.replay(restored.getTokens(), restored.getActiveSigningTokenId(), journal.get());
        assertEquals(manager.getSnapshot().getActiveToken(), follower.getSnapshot().getActiveToken());
        Snapshot recovered = follower.getSnapshot();
        HbPackage ordinary = GsonUtils.GSON.fromJson("{\"hbr\":[]}", HbPackage.class);
        follower.replay(ordinary.getTokens(), ordinary.getActiveSigningTokenId(), journal.incrementAndGet());
        assertSame(recovered, follower.getSnapshot());
    }

    @Test
    void evictsOnlyAfterActivationAndKeepsOnePendingToken() {
        String original = manager.getSnapshot().getActiveToken();
        prepare(Set.of());
        manager.advance(env, Set.of());
        assertEquals(2, manager.getSnapshot().getTokens().size());
        prepare(Set.of());
        assertEquals(3, manager.getSnapshot().getTokens().size());
        assertTrue(manager.getSnapshot().contains(original));
        manager.advance(env, Set.of());
        assertEquals(2, manager.getSnapshot().getTokens().size());
        assertFalse(manager.getSnapshot().contains(original));
    }

    @Test
    void rejectsMalformedSnapshotsWithoutChangingState() {
        Snapshot previous = manager.getSnapshot();
        assertThrows(IllegalArgumentException.class, () -> manager.replay(null, "T1", 500));
        assertThrows(IllegalArgumentException.class,
                () -> manager.replay(List.of(new TokenEntry("T1", "A")), "missing", 500));
        assertThrows(IllegalArgumentException.class,
                () -> manager.replay(List.of(new TokenEntry("T1", "A"), new TokenEntry("T1", "B")), "T1", 500));
        assertSame(previous, manager.getSnapshot());
    }
}
