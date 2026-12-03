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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorTestResult;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageProperties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

class IcebergStorageProbeNetworkTest {
    @Test
    void rejectedStorageProbeDoesNotReachFileIoSetup() throws Exception {
        ProbeContext context = new ProbeContext();
        context.reject = true;
        ConnectorTestResult result = Assertions.assertDoesNotThrow(() -> probe(context));
        Assertions.assertFalse(result.isSuccess());
        Assertions.assertTrue(result.getMessage().contains("blocked fixture"));
        Assertions.assertEquals(1, context.networkCount);
        Assertions.assertEquals(1, context.endpointReads);
        Assertions.assertFalse(context.networkActive);
    }

    @Test
    void fileIoSetupIsInsideTheNetworkScopeAndRestoresTheCaller() throws Exception {
        ProbeContext context = new ProbeContext();
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        ConnectorTestResult result = Assertions.assertDoesNotThrow(() -> probe(context));
        Assertions.assertFalse(result.isSuccess());
        Assertions.assertTrue(result.getMessage().contains("probe boundary"));
        Assertions.assertEquals(1, context.networkCount);
        Assertions.assertEquals(2, context.endpointReads);
        Assertions.assertTrue(context.setupWasChecked);
        Assertions.assertFalse(context.networkActive);
        Assertions.assertSame(previous, Thread.currentThread().getContextClassLoader());
    }

    @Test
    void absentStorageDoesNotEnterTheNetworkScope() throws Exception {
        ProbeContext context = new ProbeContext();
        context.absentStorage = true;
        Assertions.assertNull(probe(context));
        Assertions.assertEquals(0, context.networkCount);
        Assertions.assertEquals(0, context.endpointReads);
    }

    private static ConnectorTestResult probe(ProbeContext context) throws Exception {
        IcebergConnector connector = new IcebergConnector(Map.of("iceberg.catalog.type", "hadoop",
                "warehouse", "s3://fixture-bucket/key"), context);
        Method method = IcebergConnector.class.getDeclaredMethod("probeStorage", String.class);
        method.setAccessible(true);
        return (ConnectorTestResult) method.invoke(connector, "hadoop");
    }

    private static final class ProbeContext implements ConnectorContext, ConnectorStorageContext {
        private boolean reject;
        private boolean absentStorage;
        private boolean networkActive;
        private boolean setupWasChecked;
        private int networkCount;
        private int endpointReads;
        private final StorageProperties storage = (StorageProperties) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {S3CompatibleFileSystemProperties.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "providerName":
                            return "S3";
                        case "hasStaticCredentials":
                            return true;
                        case "getEndpoint":
                            if (++endpointReads == 1) {
                                return "https://storage.example.com";
                            }
                            // Stop before SDK construction while observing the real probe setup boundary.
                            setupWasChecked = networkActive;
                            throw new IllegalStateException("probe boundary");
                        default:
                            throw new AssertionError("Unexpected storage operation: " + method.getName());
                    }
                });

        @Override
        public String getCatalogName() {
            return "fixture";
        }

        @Override
        public long getCatalogId() {
            return 0;
        }

        @Override
        public ConnectorStorageContext getStorageContext() {
            return this;
        }

        @Override
        public List<StorageProperties> getStorageProperties() {
            return absentStorage ? List.of() : List.of(storage);
        }

        @Override
        public <T> T executeNetworkChecked(Callable<T> task) throws Exception {
            networkCount++;
            if (reject) {
                throw new SecurityException("blocked fixture");
            }
            networkActive = true;
            try {
                return task.call();
            } finally {
                networkActive = false;
            }
        }
    }
}
