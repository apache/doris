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

package org.apache.doris.connector.maxcompute;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class MaxComputeNetworkSecurityTest {
    @Test
    void policyRejectionPrecedesMetadataRequestsAndKeepsTheirRuntimeFailures() {
        AtomicInteger calls = new AtomicInteger();
        ConnectorMetadata target = new ConnectorMetadata() {
            @Override
            public List<String> listDatabaseNames(ConnectorSession session) {
                calls.incrementAndGet();
                return List.of("test");
            }
        };
        RecordingContext context = new RecordingContext();
        ConnectorMetadata secured = MaxComputeNetworkSecurity.wrap(ConnectorMetadata.class, target, context);
        context.reject = true;
        Assertions.assertThrows(SecurityException.class, () -> secured.listDatabaseNames(null));
        Assertions.assertEquals(0, calls.get());
        context.reject = false;
        Assertions.assertEquals(List.of("test"), secured.listDatabaseNames(null));
        Assertions.assertEquals(1, calls.get());
        Assertions.assertTrue(secured.equals(secured));
    }

    @Test
    void consumingTheDefaultLazySplitSourceReentersNetworkChecking() throws Exception {
        AtomicInteger remoteCalls = new AtomicInteger();
        ConnectorScanPlanProvider target = new ConnectorScanPlanProvider() {
            @Override
            public boolean supportsBatchScan(ConnectorSession session, ConnectorTableHandle table) {
                return true;
            }

            @Override
            public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
                remoteCalls.incrementAndGet();
                return List.of();
            }
        };
        RecordingContext context = new RecordingContext();
        ConnectorScanPlanProvider secured = MaxComputeNetworkSecurity.wrap(ConnectorScanPlanProvider.class,
                target, context);
        ConnectorScanRequest request = ConnectorScanRequest.builder(new ConnectorTableHandle() {}, List.of()).build();
        try (ConnectorSplitSource source = secured.streamSplits(null, request)) {
            context.reject = true;
            Assertions.assertThrows(SecurityException.class, source::hasNext);
            Assertions.assertEquals(0, remoteCalls.get());
            context.reject = false;
            Assertions.assertFalse(source.hasNext());
            Assertions.assertEquals(1, remoteCalls.get());
        }
    }

    @Test
    void commitIsProtectedEvenAfterItsMetadataCallReturned() {
        RecordingContext context = new RecordingContext();
        context.reject = true;
        MaxComputeConnectorTransaction transaction = new MaxComputeConnectorTransaction(1L, 100L, context);
        Assertions.assertThrows(SecurityException.class, transaction::commit);
    }

    @Test
    void targetRuntimeExceptionsAreNotHiddenByReflection() {
        IllegalStateException failure = new IllegalStateException("test failure");
        ConnectorMetadata target = new ConnectorMetadata() {
            @Override
            public List<String> listDatabaseNames(ConnectorSession session) {
                throw failure;
            }
        };
        ConnectorMetadata secured = MaxComputeNetworkSecurity.wrap(ConnectorMetadata.class, target,
                new RecordingContext());
        Assertions.assertSame(failure, Assertions.assertThrows(IllegalStateException.class,
                () -> secured.listDatabaseNames(null)));
    }

    @Test
    void isolatedScanProviderKeepsItsLoaderOnSplitWorkers() throws Exception {
        String fixtureName = IsolatedScanProvider.class.getName();
        byte[] bytecode;
        try (InputStream input = getClass().getResourceAsStream("/" + fixtureName.replace('.', '/') + ".class")) {
            Assertions.assertNotNull(input);
            bytecode = input.readAllBytes();
        }
        ClassLoader sharedLoader = ConnectorScanPlanProvider.class.getClassLoader();
        ClassLoader pluginLoader = new ClassLoader(sharedLoader) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                synchronized (getClassLoadingLock(name)) {
                    if (name.equals(fixtureName)) {
                        Class<?> loaded = findLoadedClass(name);
                        if (loaded == null) {
                            loaded = defineClass(name, bytecode, 0, bytecode.length);
                        }
                        if (resolve) {
                            resolveClass(loaded);
                        }
                        return loaded;
                    }
                    return super.loadClass(name, resolve);
                }
            }
        };
        List<ClassLoader> observed = new CopyOnWriteArrayList<>();
        ConnectorScanPlanProvider target = (ConnectorScanPlanProvider) Class.forName(fixtureName, true, pluginLoader)
                .getConstructor(List.class).newInstance(observed);
        ConnectorScanPlanProvider secured = MaxComputeNetworkSecurity.wrap(
                ConnectorScanPlanProvider.class, target, new RecordingContext());
        Assertions.assertNotSame(sharedLoader, target.getClass().getClassLoader());
        Assertions.assertSame(pluginLoader, secured.getClass().getClassLoader());
        ConnectorScanRequest request = ConnectorScanRequest.builder(new ConnectorTableHandle() {}, List.of()).build();
        ClassLoader workerLoader = new ClassLoader(sharedLoader) {};
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            worker.submit(() -> {
                ClassLoader previous = Thread.currentThread().getContextClassLoader();
                Thread.currentThread().setContextClassLoader(workerLoader);
                try (ConnectorSplitSource source = onScanWorker(secured, () -> secured.streamSplits(null, request))) {
                    // The SPI default source has its own shared loader; its wrapper must retain the owning plugin.
                    Assertions.assertSame(pluginLoader, source.getClass().getClassLoader());
                    Assertions.assertFalse(onScanWorker(secured, source::hasNext));
                    Assertions.assertSame(workerLoader, Thread.currentThread().getContextClassLoader());
                } finally {
                    Thread.currentThread().setContextClassLoader(previous);
                }
                return null;
            }).get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(List.of(pluginLoader, pluginLoader), observed);
        } finally {
            worker.shutdownNow();
            Assertions.assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private static <T> T onScanWorker(ConnectorScanPlanProvider provider, Callable<T> task) throws Exception {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(provider.getClass().getClassLoader());
            return task.call();
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    public static final class IsolatedScanProvider implements ConnectorScanPlanProvider {
        private final List<ClassLoader> observed;

        public IsolatedScanProvider(List<ClassLoader> observed) {
            this.observed = observed;
        }

        @Override
        public boolean supportsBatchScan(ConnectorSession session, ConnectorTableHandle table) {
            return true;
        }

        @Override
        public ConnectorSplitSource streamSplits(ConnectorSession session, ConnectorScanRequest request) {
            observed.add(Thread.currentThread().getContextClassLoader());
            return ConnectorScanPlanProvider.super.streamSplits(session, request);
        }

        @Override
        public List<ConnectorScanRange> planScan(ConnectorSession session, ConnectorScanRequest request) {
            observed.add(Thread.currentThread().getContextClassLoader());
            return List.of();
        }
    }

    private static final class RecordingContext implements ConnectorContext {
        private boolean reject;

        @Override
        public String getCatalogName() {
            return "test";
        }

        @Override
        public long getCatalogId() {
            return 1;
        }

        @Override
        public <T> T executeNetworkChecked(Callable<T> task) throws Exception {
            if (reject) {
                throw new SecurityException("test policy rejection");
            }
            return task.call();
        }
    }
}
