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

package org.apache.doris.cloud.security;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

public class SecurityCheckerScopeTest {
    @Test
    void nestedHttpAndProbeScopesKeepTheOuterHookInstalled() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        checker.executeChecked(() -> {
            checker.beginChecking("https://catalog.example.com");
            checker.endChecking();
            Assertions.assertTrue(checker.active.get());
            checker.checkEndpointForSsrf("catalog.example.com", 443);
            Assertions.assertTrue(checker.active.get());
            return null;
        });
        Assertions.assertFalse(checker.active.get());
        Assertions.assertEquals(List.of("start", "connect", "stop"), checker.events);
    }

    @Test
    void taskFailuresDoNotLeakHooksOntoAReusedWorker() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        IOException original = new IOException("test failure");
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<?> failed = pool.submit(() -> {
                IOException observed = Assertions.assertThrows(IOException.class, () -> checker.executeChecked(() -> {
                    Assertions.assertTrue(checker.active.get());
                    throw original;
                }));
                Assertions.assertSame(original, observed);
            });
            failed.get();
            pool.submit(() -> Assertions.assertFalse(checker.active.get())).get();
            Assertions.assertEquals(1, checker.starts.get());
            Assertions.assertEquals(1, checker.stops.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void partialHookInstallFailureCleansStateAndNeverExecutesTheTask() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        checker.failStart = true;
        Assertions.assertThrows(IOException.class, () -> checker.executeChecked(() -> {
            Assertions.fail("task executed without a working security hook");
            return null;
        }));
        Assertions.assertFalse(checker.active.get());
        checker.failStart = false;
        checker.executeChecked(() -> {
            Assertions.assertTrue(checker.active.get());
            return null;
        });
        Assertions.assertEquals(2, checker.starts.get());
        Assertions.assertEquals(2, checker.stops.get());
    }

    private static final class RecordingChecker extends SecurityChecker {
        private final ThreadLocal<Boolean> active = ThreadLocal.withInitial(() -> false);
        private final List<String> events = new ArrayList<>();
        private final AtomicInteger starts = new AtomicInteger();
        private final AtomicInteger stops = new AtomicInteger();
        private boolean failStart;

        @Override
        public String getSafeJdbcUrl(String url) {
            return url;
        }

        @Override
        public void startSSRFChecking(String uri) throws Exception {
            startSSRFChecking();
        }

        @Override
        public void startSSRFChecking() throws IOException {
            starts.incrementAndGet();
            active.set(true);
            events.add("start");
            if (failStart) {
                throw new IOException("test hook install failure");
            }
        }

        @Override
        public void stopSSRFChecking() {
            stops.incrementAndGet();
            active.remove();
            events.add("stop");
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        protected void doConnect(String host, int port, int timeout) {
            Assertions.assertTrue(active.get());
            events.add("connect");
        }
    }
}
