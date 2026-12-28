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

package org.apache.doris.httpv2;

import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;

import com.google.common.base.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.function.LongSupplier;

/**
 * Node-local in-memory dual-token manager for FE http_token authentication and rotation.
 * Keeps at most two generations in memory (current and previous with a configurable grace window).
 */
public class HttpTokenManager {
    private static final Logger LOG = LogManager.getLogger(HttpTokenManager.class);

    public static final long DEFAULT_GRACE_PERIOD_SECONDS = 3L * 3600L;
    public static final long DEFAULT_GRACE_PERIOD_MS = DEFAULT_GRACE_PERIOD_SECONDS * 1000L;

    private static final HttpTokenManager INSTANCE = new HttpTokenManager();

    private static final class TokenState {
        final String currentToken;
        final String previousToken;
        final long previousExpireAtMs;
        final boolean initialized;

        TokenState(String currentToken, String previousToken, long previousExpireAtMs, boolean initialized) {
            this.currentToken = currentToken == null ? "" : currentToken;
            this.previousToken = previousToken == null ? "" : previousToken;
            this.previousExpireAtMs = previousExpireAtMs;
            this.initialized = initialized;
        }
    }

    public static final class RotateResult {
        public final boolean ok;
        public final boolean badRequest;
        public final String errorMsg;
        public final long previousExpireAtMs;

        RotateResult(boolean ok, boolean badRequest, String errorMsg, long previousExpireAtMs) {
            this.ok = ok;
            this.badRequest = badRequest;
            this.errorMsg = errorMsg;
            this.previousExpireAtMs = previousExpireAtMs;
        }
    }

    private final Object rotateLock = new Object();
    private volatile TokenState state = new TokenState("", "", 0L, false);
    private volatile LongSupplier clockMs = System::currentTimeMillis;

    public static HttpTokenManager getInstance() {
        return INSTANCE;
    }

    public void init(String token) {
        synchronized (rotateLock) {
            state = new TokenState(token == null ? "" : token.trim(), "", 0L, true);
        }
    }

    public boolean verify(String token) {
        if (Strings.isNullOrEmpty(token)) {
            return false;
        }
        TokenState s = state;
        String current = s.initialized ? s.currentToken : Strings.nullToEmpty(Config.http_token).trim();
        if (!current.isEmpty() && constantTimeEquals(token, current)) {
            return true;
        }
        return s.initialized && !s.previousToken.isEmpty()
                && clockMs.getAsLong() < s.previousExpireAtMs
                && constantTimeEquals(token, s.previousToken);
    }

    public RotateResult rotate(long gracePeriodSeconds) {
        synchronized (rotateLock) {
            long graceMs;
            try {
                if (gracePeriodSeconds < 0L) {
                    throw new ArithmeticException();
                }
                graceMs = Math.multiplyExact(gracePeriodSeconds, 1000L);
            } catch (ArithmeticException e) {
                return new RotateResult(false, true, "invalid grace_period_seconds", 0L);
            }

            String configuredToken;
            try {
                configuredToken = ConfigBase.readEffectiveConfigValue("http_token");
            } catch (Exception e) {
                LOG.warn("Failed to read configured http_token during rotation");
                return new RotateResult(false, false, "Failed to read configured http_token", 0L);
            }
            if (Strings.isNullOrEmpty(configuredToken)) {
                return new RotateResult(false, true, "Configured http_token must not be empty", 0L);
            }

            TokenState s = state;
            String current = s.initialized ? s.currentToken : Strings.nullToEmpty(Config.http_token).trim();
            if (configuredToken.equals(current)) {
                if (!s.initialized) {
                    state = new TokenState(current, "", 0L, true);
                }
                LOG.info("rotate_http_token succeeded (idempotent, unchanged)");
                return new RotateResult(true, false, "", state.previousExpireAtMs);
            }

            long expireAtMs;
            try {
                expireAtMs = Math.addExact(clockMs.getAsLong(), graceMs);
                if (expireAtMs <= 0L) {
                    throw new ArithmeticException();
                }
            } catch (ArithmeticException e) {
                return new RotateResult(false, true, "invalid grace_period_seconds", 0L);
            }

            state = new TokenState(configuredToken, gracePeriodSeconds == 0L ? "" : current, expireAtMs, true);
            Config.http_token = configuredToken;
            LOG.info("rotate_http_token succeeded");
            return new RotateResult(true, false, "", expireAtMs);
        }
    }

    public void setClockForTest(LongSupplier testClockMs) {
        this.clockMs = testClockMs == null ? System::currentTimeMillis : testClockMs;
    }

    public void resetForTest(String token) {
        synchronized (rotateLock) {
            this.clockMs = System::currentTimeMillis;
            this.state = new TokenState(token == null ? "" : token.trim(), "", 0L, true);
            Config.http_token = this.state.currentToken;
        }
    }

    private static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }
}
