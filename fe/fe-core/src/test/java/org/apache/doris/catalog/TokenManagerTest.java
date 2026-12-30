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
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.ha.MasterInfo;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.HeartbeatMgr;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

class TokenManagerTest {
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
        Config.token_rotation_wait_timeout_second = 60;
        Config.token_queue_size = 2;
        manager = new TokenManager();
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getEpoch()).thenReturn(7L);
        Mockito.when(env.getHeartbeatMgr()).thenReturn(heartbeatMgr);
        Mockito.when(heartbeatMgr.getTokenPersistTimeMs(Mockito.any())).thenReturn(OptionalLong.empty());
        manager.initializeMaster(env);
    }

    @AfterEach
    void tearDown() {
        Config.token_generate_period_hour = previousPeriod;
        Config.token_rotation_wait_timeout_second = previousTimeout;
        Config.token_queue_size = previousCapacity;
    }

    private Snapshot prepare() {
        Deencapsulation.setField(manager, "lastRotationTimeMs",
                System.currentTimeMillis() - TimeUnit.HOURS.toMillis(1));
        manager.advance(env);
        Assertions.assertTrue(manager.getSnapshot().hasPendingToken());
        return manager.getSnapshot();
    }

    private void persistedAt(long timeMs) {
        Mockito.when(heartbeatMgr.getTokenPersistTimeMs(manager.getSnapshot())).thenReturn(OptionalLong.of(timeMs));
    }

    private void persisted() {
        persistedAt(System.currentTimeMillis());
    }

    private void elapsePropagationDelay() {
        persistedAt(System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(60));
    }

    @Test
    void waitsForPropagationAfterPersistenceRatherThanPublication() {
        Snapshot pending = prepare();
        String active = pending.getActiveToken().getTokenId();
        // An overdue generation cycle cannot activate a candidate without a successful log write.
        manager.advance(env);
        Assertions.assertSame(pending, manager.getSnapshot());
        persisted();
        manager.advance(env);
        Assertions.assertSame(pending, manager.getSnapshot());
        elapsePropagationDelay();
        manager.advance(env);
        Assertions.assertFalse(manager.getSnapshot().hasPendingToken());
        Assertions.assertNotEquals(active, manager.getSnapshot().getActiveToken().getTokenId());
        Assertions.assertTrue(manager.getSnapshot().contains(pending.getActiveToken().getToken()));
    }

    @Test
    void zeroDelayStillRequiresCandidatePersistence() {
        Config.token_rotation_wait_timeout_second = 0;
        Snapshot pending = prepare();
        manager.advance(env);
        Assertions.assertSame(pending, manager.getSnapshot());
        persisted();
        manager.advance(env);
        Assertions.assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void futurePersistenceTimeDoesNotActivateCandidate() {
        Snapshot pending = prepare();
        persistedAt(System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1));
        manager.advance(env);
        Assertions.assertSame(pending, manager.getSnapshot());
    }

    @Test
    void masterTermChangeStopsRotation() {
        Snapshot pending = prepare();
        persisted();
        elapsePropagationDelay();
        Mockito.when(env.getEpoch()).thenReturn(8L);
        manager.advance(env);
        Assertions.assertSame(pending, manager.getSnapshot());
    }

    @Test
    void imageRecoveryPreservesCandidateAndResetsWait() throws Exception {
        Snapshot pending = prepare();
        persisted();
        elapsePropagationDelay();
        MasterInfo image = new MasterInfo("host", 8030, 9020);
        image.setTokens(pending.getTokens(), pending.getActiveToken().getTokenId());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        image.write(new DataOutputStream(bytes));
        MasterInfo loaded = MasterInfo.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        manager = new TokenManager();
        manager.replay(loaded.getTokens(), loaded.getActiveSigningTokenId());
        Mockito.when(env.getEpoch()).thenReturn(8L);
        manager.initializeMaster(env);
        Assertions.assertEquals(pending.getActiveToken().getTokenId(),
                manager.getSnapshot().getActiveToken().getTokenId());
        Assertions.assertTrue(manager.getSnapshot().hasPendingToken());
        manager.advance(env);
        Assertions.assertTrue(manager.getSnapshot().hasPendingToken());
        persisted();
        manager.advance(env);
        Assertions.assertTrue(manager.getSnapshot().hasPendingToken());
        elapsePropagationDelay();
        manager.advance(env);
        Assertions.assertFalse(manager.getSnapshot().hasPendingToken());
    }

    @Test
    void recoveryWithOldActiveStillAcceptsTheActivatedToken() throws Exception {
        Snapshot pending = prepare();
        HbPackage record = new HbPackage();
        record.setTokens(pending.getTokens(), pending.getActiveToken().getTokenId());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        record.write(new DataOutputStream(bytes));
        persisted();
        elapsePropagationDelay();
        manager.advance(env);
        String activatedToken = manager.getSnapshot().getActiveToken().getToken();
        Assertions.assertNotEquals(pending.getActiveToken().getToken(), activatedToken);

        HbPackage restored = HbPackage.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        TokenManager follower = new TokenManager();
        follower.replay(restored.getTokens(), restored.getActiveSigningTokenId());
        Assertions.assertEquals(pending.getActiveToken().getToken(),
                follower.getSnapshot().getActiveToken().getToken());
        Assertions.assertTrue(follower.getSnapshot().contains(activatedToken));
        Snapshot recovered = follower.getSnapshot();
        HbPackage ordinary = GsonUtils.GSON.fromJson("{\"hbr\":[]}", HbPackage.class);
        follower.replay(ordinary.getTokens(), ordinary.getActiveSigningTokenId());
        Assertions.assertSame(recovered, follower.getSnapshot());
    }

    @Test
    void evictsOnlyAfterActivationAndKeepsOnePendingToken() {
        String original = manager.getSnapshot().getActiveToken().getToken();
        Snapshot pending = prepare();
        Deencapsulation.setField(manager, "lastRotationTimeMs",
                System.currentTimeMillis() - TimeUnit.HOURS.toMillis(1));
        manager.advance(env);
        Assertions.assertSame(pending, manager.getSnapshot());
        persisted();
        elapsePropagationDelay();
        manager.advance(env);
        Assertions.assertEquals(2, manager.getSnapshot().getTokens().size());
        prepare();
        Assertions.assertEquals(3, manager.getSnapshot().getTokens().size());
        Assertions.assertTrue(manager.getSnapshot().contains(original));
        persisted();
        elapsePropagationDelay();
        manager.advance(env);
        Assertions.assertEquals(2, manager.getSnapshot().getTokens().size());
        Assertions.assertFalse(manager.getSnapshot().contains(original));
    }

    @Test
    void ticketRetentionReservesAnActiveTokenSlot() {
        Assertions.assertTrue(TokenManager.ticketRetentionWarning(10800, 12, 6).isEmpty());
        Assertions.assertTrue(TokenManager.ticketRetentionWarning(1, 12, 1).isPresent());
        Assertions.assertTrue(TokenManager.ticketRetentionWarning(3600, 1, 2).isEmpty());
        String warning = TokenManager.ticketRetentionWarning(3601, 1, 2).orElseThrow();
        Assertions.assertTrue(warning.contains("token_queue_size to at least 3"));
        Assertions.assertTrue(TokenManager.ticketRetentionWarning(86400, 1, 25).isEmpty());
        // TokenManager clamps nonpositive generation periods to one hour.
        Assertions.assertTrue(TokenManager.ticketRetentionWarning(10800, 0, 4).isEmpty());
        Assertions.assertTrue(TokenManager.ticketRetentionWarning(10800, 0, 3).isPresent());
    }

    @Test
    void rejectsMalformedSnapshotsWithoutChangingState() {
        Snapshot previous = manager.getSnapshot();
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.replay(null, "T1"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> manager.replay(List.of(new TokenEntry("T1", "A")), "missing"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> manager.replay(List.of(new TokenEntry("T1", "A"), new TokenEntry("T1", "B")), "T1"));
        Assertions.assertSame(previous, manager.getSnapshot());
    }
}
