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

import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.UserException;
import org.apache.doris.system.HeartbeatMgr;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TMySqlLoadAcquireTokenResult;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableList;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Internal authentication tokens. Only the Master changes the authoritative state,
 * using heartbeat progress to activate candidates. HeartbeatMgr persists snapshots; other FEs replay them.
 */
public class TokenManager {
    private static final Logger LOG = LogManager.getLogger(TokenManager.class);

    private final int thriftTimeoutMs = 300 * 1000;
    private final LongSupplier clock;
    private final SecureRandom random = new SecureRandom();
    private volatile Snapshot snapshot;
    private boolean masterInitialized;
    private long masterEpoch;
    private long tokenChangeTime;
    private long lastRotationTime;

    public static final class TokenEntry {
        @SerializedName("tokenId")
        private final String tokenId;
        @SerializedName("token")
        private final String token;

        public TokenEntry(String tokenId, String token) {
            this.tokenId = tokenId;
            this.token = token;
        }

        public String getTokenId() {
            return tokenId;
        }

        public String getToken() {
            return token;
        }
    }

    // An immutable publication unit, not an additional persisted rotation object.
    public static final class Snapshot {
        private final List<TokenEntry> tokens;
        private final String activeSigningTokenId;

        public Snapshot(List<TokenEntry> tokens, String activeSigningTokenId) {
            if (tokens == null || tokens.isEmpty() || activeSigningTokenId == null) {
                throw new IllegalArgumentException("Incomplete internal token snapshot");
            }
            Set<String> ids = new HashSet<>();
            Set<String> values = new HashSet<>();
            int activeIndex = -1;
            for (int i = 0; i < tokens.size(); i++) {
                TokenEntry entry = tokens.get(i);
                if (entry == null || entry.tokenId == null || entry.tokenId.isEmpty()
                        || entry.token == null || entry.token.isEmpty()
                        || !ids.add(entry.tokenId) || !values.add(entry.token)) {
                    throw new IllegalArgumentException("Invalid internal token entry");
                }
                if (entry.tokenId.equals(activeSigningTokenId)) {
                    activeIndex = i;
                }
            }
            if (activeIndex < 0 || activeIndex < tokens.size() - 2) {
                throw new IllegalArgumentException("Invalid active internal token ID");
            }
            this.tokens = ImmutableList.copyOf(tokens);
            this.activeSigningTokenId = activeSigningTokenId;
        }

        public List<TokenEntry> getTokens() {
            return tokens;
        }

        public String getActiveSigningTokenId() {
            return activeSigningTokenId;
        }

        public String getActiveToken() {
            return tokens.get(hasPendingToken() ? tokens.size() - 2 : tokens.size() - 1).token;
        }

        public boolean hasPendingToken() {
            return !tokens.get(tokens.size() - 1).tokenId.equals(activeSigningTokenId);
        }

        public boolean contains(String token) {
            return tokens.stream().anyMatch(entry -> entry.token.equals(token));
        }
    }

    public TokenManager() {
        this(System::nanoTime);
    }

    TokenManager(LongSupplier clock) {
        this.clock = clock;
    }

    public Snapshot getSnapshot() {
        return snapshot;
    }

    private TokenEntry generateToken() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return new TokenEntry(UUID.randomUUID().toString(), Base64.getEncoder().encodeToString(bytes));
    }

    // Invoked after fencing/replay, before Master services become ready.
    public synchronized void initializeMaster(Env env) {
        masterInitialized = false;
        masterEpoch = env.getEpoch();
        if (snapshot == null) {
            TokenEntry token = generateToken();
            snapshot = new Snapshot(ImmutableList.of(token), token.tokenId);
        }
        tokenChangeTime = clock.getAsLong();
        lastRotationTime = tokenChangeTime;
        masterInitialized = true;
    }

    public synchronized void replay(List<TokenEntry> tokens, String activeSigningTokenId) {
        if (tokens == null && activeSigningTokenId == null) {
            return; // An old heartbeat/Image has no token update.
        }
        Snapshot next = new Snapshot(tokens, activeSigningTokenId);
        if (snapshot != null) {
            validateTokenIds(next.tokens);
        }
        snapshot = next;
        masterInitialized = false;
    }

    private void validateTokenIds(List<TokenEntry> tokens) {
        for (TokenEntry entry : tokens) {
            for (TokenEntry previous : snapshot.tokens) {
                if (entry.tokenId.equals(previous.tokenId) && !entry.token.equals(previous.token)) {
                    throw new IllegalArgumentException("Internal token ID was reused");
                }
            }
        }
    }

    public synchronized void advance(Env env) {
        if (!env.isMaster() || !masterInitialized || masterEpoch != env.getEpoch()) {
            return;
        }
        long now = clock.getAsLong();
        if (snapshot.hasPendingToken()) {
            HeartbeatMgr heartbeatMgr = env.getHeartbeatMgr();
            long journalId = heartbeatMgr.getTokenJournalId(snapshot);
            // Even timeout activation must not expose a token absent from the committed FE journal.
            if (journalId < 0) {
                return;
            }
            boolean complete = heartbeatMgr.getMinBackendHeartbeatTime() > tokenChangeTime
                    && heartbeatMgr.getMinFrontendReplayedJournalId() >= journalId;
            boolean timedOut = now - tokenChangeTime
                    >= TimeUnit.SECONDS.toNanos(Math.max(0, Config.token_rotation_wait_timeout_second));
            if (!complete && !timedOut) {
                return;
            }
            if (!complete) {
                LOG.warn("Activating internal token after heartbeat wait timed out");
            }
            List<TokenEntry> tokens = snapshot.tokens;
            snapshot = new Snapshot(tokens, tokens.get(tokens.size() - 1).tokenId);
            lastRotationTime = clock.getAsLong();
        }

        int retained = Math.max(1, Config.token_queue_size);
        if (snapshot.tokens.size() > retained) {
            List<TokenEntry> tokens = snapshot.tokens;
            snapshot = new Snapshot(tokens.subList(tokens.size() - retained, tokens.size()),
                    snapshot.activeSigningTokenId);
        }
        if (clock.getAsLong() - lastRotationTime
                >= TimeUnit.HOURS.toNanos(Math.max(1, Config.token_generate_period_hour))) {
            List<TokenEntry> tokens = new ArrayList<>(snapshot.tokens);
            tokens.add(generateToken());
            snapshot = new Snapshot(tokens, snapshot.activeSigningTokenId);
            tokenChangeTime = clock.getAsLong();
        }
    }

    public String acquireToken() throws UserException {
        if (Env.getCurrentEnv().isMaster() || FeConstants.runningUnitTest) {
            Snapshot current = snapshot;
            if (current == null) {
                throw new UserException("Internal tokens have not been initialized");
            }
            return current.getActiveToken();
        } else {
            try {
                return acquireTokenFromMaster();
            } catch (TException e) {
                LOG.warn("acquire token error", e);
                throw new UserException("Acquire token from master failed", e);
            }
        }
    }

    private String acquireTokenFromMaster() throws TException {
        TNetworkAddress thriftAddress = getMasterAddress();
        FrontendService.Client client = getClient(thriftAddress);

        if (LOG.isDebugEnabled()) {
            LOG.debug("Send acquire token to Master {}", thriftAddress);
        }

        boolean isReturnToPool = false;
        try {
            TMySqlLoadAcquireTokenResult result = client.acquireToken();
            isReturnToPool = true;
            if (result.getStatus().getStatusCode() != TStatusCode.OK) {
                throw new TException("get acquire token failed.");
            }
            return result.getToken();
        } catch (TTransportException e) {
            boolean ok = ClientPool.frontendPool.reopenOrClear(thriftAddress, client, thriftTimeoutMs);
            if (!ok) {
                throw e;
            }
            if (e.getType() == TTransportException.TIMED_OUT) {
                throw e;
            } else {
                TMySqlLoadAcquireTokenResult result = client.acquireToken();
                if (result.getStatus().getStatusCode() != TStatusCode.OK) {
                    throw new TException("acquire token from master failed. " + result.getStatus());
                }
                isReturnToPool = true;
                return result.getToken();
            }
        } finally {
            if (isReturnToPool) {
                ClientPool.frontendPool.returnObject(thriftAddress, client);
            } else {
                ClientPool.frontendPool.invalidateObject(thriftAddress, client);
            }
        }
    }

    /**
     * Check if the token is valid.
     * A lagging FE delegates a local miss to the Master, without learning tokens from requests.
     */
    public boolean checkAuthToken(String token) throws UserException {
        if (token == null || token.isEmpty()) {
            return false;
        }
        Snapshot current = snapshot;
        if (current != null && current.contains(token)) {
            return true;
        }
        if (Env.getCurrentEnv().isMaster() || FeConstants.runningUnitTest) {
            return false;
        } else {
            try {
                return checkTokenFromMaster(token);
            } catch (TException e) {
                LOG.warn("check token error", e);
                throw new UserException("Check token from master failed", e);
            }
        }
    }

    private boolean checkTokenFromMaster(String token) throws TException {
        TNetworkAddress thriftAddress = getMasterAddress();
        FrontendService.Client client = getClient(thriftAddress);

        if (LOG.isDebugEnabled()) {
            LOG.debug("Send check token to Master {}", thriftAddress);
        }

        boolean isReturnToPool = false;
        try {
            boolean result = client.checkToken(token);
            isReturnToPool = true;
            return result;
        } catch (TTransportException e) {
            boolean ok = ClientPool.frontendPool.reopenOrClear(thriftAddress, client, thriftTimeoutMs);
            if (!ok) {
                throw e;
            }
            if (e.getType() == TTransportException.TIMED_OUT) {
                throw e;
            } else {
                boolean result = client.checkToken(token);
                isReturnToPool = true;
                return result;
            }
        } finally {
            if (isReturnToPool) {
                ClientPool.frontendPool.returnObject(thriftAddress, client);
            } else {
                ClientPool.frontendPool.invalidateObject(thriftAddress, client);
            }
        }
    }


    private TNetworkAddress getMasterAddress() throws TException {
        Env.getCurrentEnv().checkReadyOrThrowTException();
        String masterHost = Env.getCurrentEnv().getMasterHost();
        int masterRpcPort = Env.getCurrentEnv().getMasterRpcPort();
        return new TNetworkAddress(masterHost, masterRpcPort);
    }

    private FrontendService.Client getClient(TNetworkAddress thriftAddress) throws TException {
        try {
            return ClientPool.frontendPool.borrowObject(thriftAddress, thriftTimeoutMs);
        } catch (Exception e) {
            // may throw NullPointerException. add err msg
            throw new TException("Failed to get master client.", e);
        }
    }
}
