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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.lock.MonitoredReentrantReadWriteLock;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Striped;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

class CatalogPropertyUpdateConcurrencyTest {
    @ParameterizedTest(name = "replay={0}")
    @CsvSource({"false", "true"})
    void hudiLifecycleWaitDoesNotPinTheCatalogManager(boolean replay) throws Exception {
        CatalogMgr mgr = new CatalogMgr();
        Env env = mockEnv(mgr);
        HmsRuntimeCatalog catalog = new HmsRuntimeCatalog(73014L, "hudi_updating");
        LatchingCatalog unrelated = new LatchingCatalog(73015L, "hudi_unrelated");
        register(mgr, catalog);
        register(mgr, unrelated);
        CountDownLatch stripeHeld = new CountDownLatch(1);
        CountDownLatch allowHudiCapture = new CountDownLatch(1);
        AtomicBoolean capture = new AtomicBoolean();
        AtomicReference<Thread> hudiThread = new AtomicReference<>();
        AtomicReference<Thread> updateThread = new AtomicReference<>();
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            Future<HMSExternalCatalog.HudiScanRuntimeContext> hudi = executor.submit(() -> inEnv(env, () -> {
                hudiThread.set(Thread.currentThread());
                return env.getExtMetaCacheMgr().withCatalogLifecycleLock(catalog.getId(), () -> {
                    stripeHeld.countDown();
                    await(allowHudiCapture);
                    return capture.get() ? catalog.getHudiScanRuntimeContext() : null;
                });
            }));
            Assertions.assertTrue(stripeHeld.await(10L, TimeUnit.SECONDS));
            Future<?> update = executor.submit(() -> inEnv(env, () -> {
                updateThread.set(Thread.currentThread());
                Map<String, String> props = Collections.singletonMap("comment", "updated");
                if (replay) {
                    CatalogLog log = new CatalogLog();
                    log.setCatalogId(catalog.getId());
                    log.setNewProps(props);
                    mgr.replayAlterCatalogProps(log, catalog.getProperties(), true);
                } else {
                    mgr.alterCatalogProps(catalog.getName(), props);
                }
                return null;
            }));
            Awaitility.await().atMost(10L, TimeUnit.SECONDS).until(() -> {
                Thread thread = updateThread.get();
                ThreadInfo info = thread == null ? null
                        : ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId());
                return info != null && info.getLockOwnerId() == hudiThread.get().getId();
            });
            Future<?> otherMutation = executor.submit(() -> inEnv(env, () -> {
                CatalogLog comment = new CatalogLog();
                comment.setCatalogId(unrelated.getId());
                comment.setComment("available during lifecycle contention");
                mgr.replayAlterCatalogComment(comment);
                return null;
            }));
            Assertions.assertDoesNotThrow(() -> otherMutation.get(3L, TimeUnit.SECONDS));
            capture.set(true);
            allowHudiCapture.countDown();
            HMSExternalCatalog.HudiScanRuntimeContext runtime = hudi.get(5L, TimeUnit.SECONDS);
            Assertions.assertNotNull(runtime);
            Assertions.assertSame(catalog.authenticator, runtime.getAuthenticator());
            update.get(5L, TimeUnit.SECONDS);
            Assertions.assertEquals("updated", catalog.getProperties().get("comment"));
            Assertions.assertTrue(catalog.getRuntimeGeneration() > runtime.getGeneration());
        } finally {
            // A failing baseline releases the stripe without entering the permanent monitor/stripe cycle.
            if (allowHudiCapture.getCount() != 0) {
                capture.set(false);
                allowHudiCapture.countDown();
            }
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10L, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest(name = "replay={0}")
    @CsvSource({"false", "true"})
    void slowInitializationDoesNotHoldManagerLockDuringPropertyUpdate(boolean replay) throws Exception {
        CatalogMgr mgr = new CatalogMgr();
        Env env = mockEnv(mgr);
        LatchingCatalog catalog = new LatchingCatalog(73007L, "updating");
        LatchingCatalog unrelated = new LatchingCatalog(73008L, "unrelated");
        register(mgr, catalog);
        register(mgr, unrelated);
        CountDownLatch initializationStarted = new CountDownLatch(1);
        CountDownLatch allowInitialization = new CountDownLatch(1);
        catalog.initialize = () -> {
            initializationStarted.countDown();
            await(allowInitialization);
            throw new IllegalStateException("stop after the simulated remote initialization");
        };
        ExecutorService executor = Executors.newFixedThreadPool(3);
        AtomicReference<Thread> updateThread = new AtomicReference<>();
        try {
            Future<?> initialization = executor.submit(() -> inEnv(env, () -> {
                Assertions.assertThrows(RuntimeException.class, catalog::makeSureInitialized);
                return null;
            }));
            Assertions.assertTrue(initializationStarted.await(10L, TimeUnit.SECONDS));
            Future<?> update = executor.submit(() -> inEnv(env, () -> {
                updateThread.set(Thread.currentThread());
                CatalogLog log = new CatalogLog();
                log.setCatalogId(catalog.getId());
                log.setNewProps(Collections.singletonMap("comment", "updated"));
                if (replay) {
                    mgr.replayAlterCatalogProps(log, catalog.getProperties(), true);
                } else {
                    mgr.alterCatalogProps(catalog.getName(), log.getNewProps());
                }
                return null;
            }));
            Awaitility.await().atMost(10L, TimeUnit.SECONDS).until(() -> {
                Thread thread = updateThread.get();
                if (thread == null) {
                    return false;
                }
                ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId());
                return info != null && info.getThreadState() == Thread.State.BLOCKED
                        && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(catalog);
            });
            Future<?> otherMutation = executor.submit(() -> inEnv(env, () -> {
                CatalogLog comment = new CatalogLog();
                comment.setCatalogId(unrelated.getId());
                comment.setComment("applied during initialization");
                mgr.replayAlterCatalogComment(comment);
                return null;
            }));
            // Waiting for one remote initialization must not block mutations of every other catalog.
            Assertions.assertDoesNotThrow(() -> otherMutation.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals("applied during initialization", unrelated.getComment());
            Assertions.assertFalse(update.isDone());
            allowInitialization.countDown();
            initialization.get(5L, TimeUnit.SECONDS);
            update.get(5L, TimeUnit.SECONDS);
            Assertions.assertEquals("updated", catalog.getProperties().get("comment"));
        } finally {
            allowInitialization.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10L, TimeUnit.SECONDS));
        }
    }

    @Test
    void journalingRetainsManagerOrderingWithoutHoldingCatalogMonitor() throws Exception {
        CatalogMgr mgr = new CatalogMgr();
        Env env = mockEnv(mgr);
        LatchingCatalog catalog = new LatchingCatalog(73009L, "journaling");
        register(mgr, catalog);
        MonitoredReentrantReadWriteLock lock = Deencapsulation.getField(mgr, "lock");
        EditLog editLog = env.getEditLog();
        inEnv(env, () -> {
            Mockito.doAnswer(invocation -> {
                Assertions.assertTrue(lock.isWriteLockedByCurrentThread(), "Catalog journal order must be serialized");
                Assertions.assertFalse(Thread.holdsLock(catalog), "Journal IO must not pin catalog initialization");
                Striped<Lock> lifecycleLocks = Deencapsulation.getField(
                        env.getExtMetaCacheMgr(), "catalogLifecycleLocks");
                Assertions.assertFalse(((ReentrantLock) lifecycleLocks.get(catalog.getId())).isHeldByCurrentThread(),
                        "Journal IO must not retain the Hudi lifecycle fence");
                CatalogLog log = invocation.getArgument(1);
                Assertions.assertEquals("updated", log.getNewProps().get("comment"));
                Assertions.assertEquals("updated", catalog.getProperties().get("comment"));
                return null;
            }).when(editLog).logCatalogLog(Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS),
                    Mockito.any(CatalogLog.class));
            mgr.alterCatalogProps(catalog.getName(), Collections.singletonMap("comment", "updated"));
            Mockito.verify(editLog, Mockito.times(1)).logCatalogLog(
                    Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any(CatalogLog.class));
            return null;
        });
    }

    @ParameterizedTest(name = "change={0}")
    @CsvSource({"properties", "drop", "replacement"})
    void liveAlterRevalidatesAfterConcurrentCatalogChanges(String change) throws Exception {
        CatalogMgr mgr = new CatalogMgr();
        Env env = mockEnv(mgr);
        LatchingCatalog catalog = new LatchingCatalog(73010L, "changing");
        register(mgr, catalog);
        CountDownLatch validationStarted = new CountDownLatch(1);
        CountDownLatch allowValidation = new CountDownLatch(1);
        AtomicInteger validations = new AtomicInteger();
        AtomicReference<Map<String, String>> retrySnapshot = new AtomicReference<>();
        catalog.validation = (current, updated) -> {
            if (updated.containsKey("requested")) {
                if (validations.incrementAndGet() == 1) {
                    validationStarted.countDown();
                    await(allowValidation);
                } else {
                    retrySnapshot.set(ImmutableMap.copyOf(current));
                }
            }
        };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<DdlException> update = executor.submit(() -> inEnv(env, () -> {
                try {
                    mgr.alterCatalogProps("changing", Collections.singletonMap("requested", "accepted"));
                    return null;
                } catch (DdlException e) {
                    return e;
                }
            }));
            Assertions.assertTrue(validationStarted.await(10L, TimeUnit.SECONDS));
            LatchingCatalog replacement = new LatchingCatalog(73011L, "changing");
            inEnv(env, () -> {
                if (change.equals("properties")) {
                    mgr.alterCatalogProps("changing", Collections.singletonMap("concurrent", "committed"));
                } else {
                    mgr.dropCatalog("changing", false);
                    if (change.equals("replacement")) {
                        register(mgr, replacement);
                    }
                }
                return null;
            });
            allowValidation.countDown();
            DdlException failure = update.get(5L, TimeUnit.SECONDS);
            if (change.equals("properties")) {
                Assertions.assertNull(failure);
                Assertions.assertEquals(2, validations.get());
                Assertions.assertEquals("committed", retrySnapshot.get().get("concurrent"));
                Assertions.assertEquals("committed", catalog.getProperties().get("concurrent"));
                Assertions.assertEquals("accepted", catalog.getProperties().get("requested"));
            } else {
                // A detached validation result must never publish into the removed catalog instance.
                Assertions.assertFalse(catalog.getProperties().containsKey("requested"));
                if (change.equals("replacement")) {
                    Assertions.assertNull(failure);
                    Assertions.assertSame(replacement, mgr.getCatalog("changing"));
                    Assertions.assertEquals("accepted", replacement.getProperties().get("requested"));
                    Mockito.verify(env.getEditLog()).logCatalogLog(Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS),
                            Mockito.argThat(log -> log.getCatalogId() == replacement.getId()));
                } else {
                    Assertions.assertNotNull(failure);
                    Assertions.assertTrue(failure.getMessage().contains("No catalog found"));
                    Mockito.verify(env.getEditLog(), Mockito.never()).logCatalogLog(
                            Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any(CatalogLog.class));
                }
            }
        } finally {
            allowValidation.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10L, TimeUnit.SECONDS));
        }
    }

    @Test
    void staleValidationDoesNotWaitForReplacementInitializationBeforeRejectingType() throws Exception {
        CatalogMgr mgr = new CatalogMgr();
        Env env = mockEnv(mgr);
        LatchingCatalog original = new LatchingCatalog(73012L, "revalidated", InitCatalogLog.Type.HMS);
        LatchingCatalog replacement = new LatchingCatalog(73013L, "revalidated", InitCatalogLog.Type.REMOTE_DORIS);
        register(mgr, original);
        CountDownLatch validationStarted = new CountDownLatch(1);
        CountDownLatch allowValidation = new CountDownLatch(1);
        CountDownLatch initializationStarted = new CountDownLatch(1);
        CountDownLatch allowInitialization = new CountDownLatch(1);
        original.validation = (current, updated) -> {
            validationStarted.countDown();
            await(allowValidation);
        };
        replacement.initialize = () -> {
            initializationStarted.countDown();
            await(allowInitialization);
            throw new IllegalStateException("stop after the simulated remote health check");
        };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<DdlException> update = executor.submit(() -> inEnv(env, () -> {
                try {
                    mgr.alterCatalogProps("revalidated", ImmutableMap.of("type", "hms", "requested", "accepted"));
                    return null;
                } catch (DdlException e) {
                    return e;
                }
            }));
            Assertions.assertTrue(validationStarted.await(10L, TimeUnit.SECONDS));
            inEnv(env, () -> {
                mgr.dropCatalog("revalidated", false);
                register(mgr, replacement);
                return null;
            });
            Future<?> initialization = executor.submit(() -> inEnv(env, () -> {
                Assertions.assertThrows(RuntimeException.class, replacement::makeSureInitialized);
                return null;
            }));
            Assertions.assertTrue(initializationStarted.await(10L, TimeUnit.SECONDS));
            allowValidation.countDown();
            DdlException failure = Assertions.assertDoesNotThrow(() -> update.get(3L, TimeUnit.SECONDS));
            Assertions.assertNotNull(failure);
            Assertions.assertTrue(failure.getMessage().contains("Can't modify the type"));
            Assertions.assertFalse(initialization.isDone());
            Assertions.assertFalse(original.getProperties().containsKey("requested"));
            Assertions.assertFalse(replacement.getProperties().containsKey("requested"));
            Mockito.verify(env.getEditLog(), Mockito.never()).logCatalogLog(
                    Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any(CatalogLog.class));
            allowInitialization.countDown();
            initialization.get(5L, TimeUnit.SECONDS);
        } finally {
            allowValidation.countDown();
            allowInitialization.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10L, TimeUnit.SECONDS));
        }
    }

    private static Env mockEnv(CatalogMgr mgr) {
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(env.getCatalogMgr()).thenReturn(mgr);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class, invocation -> {
            String name = invocation.getMethod().getName();
            if (name.equals("withCatalogLifecycleLock") || name.equals("getCatalogLifecycleLock")) {
                return invocation.callRealMethod();
            }
            return Mockito.RETURNS_DEEP_STUBS.answer(invocation);
        });
        Striped<Lock> lifecycleLocks = Striped.lock(64);
        Deencapsulation.setField(cacheMgr, "catalogLifecycleLocks", lifecycleLocks);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        return env;
    }

    private static <T> T inEnv(Env env, Callable<T> action) throws Exception {
        // Static mocks are thread-local; each simulated query/mutation must use the same serving Env.
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            return action.call();
        }
    }

    private static void register(CatalogMgr mgr, ExternalCatalog catalog) {
        mgr.getIdToCatalog().put(catalog.getId(), catalog);
        Map<String, CatalogIf> names = Deencapsulation.getField(mgr, "nameToCatalog");
        names.put(catalog.getName(), catalog);
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(20L, TimeUnit.SECONDS), "test latch was not released");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class HmsRuntimeCatalog extends HMSExternalCatalog {
        private final ExecutionAuthenticator authenticator = new ExecutionAuthenticator() { };

        private HmsRuntimeCatalog(long id, String name) {
            super(id, name, null, new HashMap<>(ImmutableMap.of("type", "hms", "test_connection", "false",
                    "hive.metastore.uris", "thrift://metastore.example.com:9083")), "");
            initialized = true;
            executionAuthenticator = authenticator;
        }

        @Override
        protected void initLocalObjectsImpl() {
        }

        @Override
        public void validatePropertiesBeforeUpdateUnlocked(Map<String, String> current, Map<String, String> updated) {
        }

        @Override
        public boolean validatePropertiesBeforeUpdate(Map<String, String> current, Map<String, String> updated) {
            return true;
        }
    }

    private static final class LatchingCatalog extends ExternalCatalog {
        private Runnable initialize = () -> { };
        private BiConsumer<Map<String, String>, Map<String, String>> validation;

        private LatchingCatalog(long id, String name) {
            this(id, name, InitCatalogLog.Type.TEST);
        }

        private LatchingCatalog(long id, String name, InitCatalogLog.Type type) {
            super(id, name, type, "");
            catalogProperty = new CatalogProperty(null,
                    new HashMap<>(Collections.singletonMap(CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, "removal-test")));
        }

        @Override
        protected void initLocalObjectsImpl() {
            initialize.run();
        }

        @Override
        public void validatePropertiesBeforeUpdateUnlocked(Map<String, String> current, Map<String, String> updated) {
            if (validation != null) {
                validation.accept(current, updated);
            }
        }

        @Override
        public boolean validatePropertiesBeforeUpdate(Map<String, String> current, Map<String, String> updated) {
            return true;
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext context, String dbName) {
            return Collections.emptyList();
        }

        @Override
        public boolean tableExist(SessionContext context, String dbName, String tableName) {
            return false;
        }
    }
}
