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

package org.apache.doris.connector.iceberg.dlf.client;

import org.apache.doris.kerberos.HadoopAuthenticator;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import shade.doris.hive.org.apache.thrift.TException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.PrivilegedExceptionAction;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

class DLFCachedClientPoolAuthenticationTest {
    @Test
    void proxyPoolAcquisitionAndRpcUseHmsIdentityAndRestoreStorageIdentity() throws Exception {
        AtomicReference<String> acquiredAs = new AtomicReference<>();
        Configuration conf = new Configuration(false);
        conf.set("hadoop.username", "metastore-user");
        HadoopAuthenticator auth = HadoopAuthenticator.getHadoopAuthenticator(conf);
        try (DLFCachedClientPool pool = pool(auth, acquiredAs)) {
            UserGroupInformation.createRemoteUser("storage-user").doAs((PrivilegedExceptionAction<Void>) () -> {
                Assertions.assertEquals("metastore-user", pool.run(client -> currentUser()));
                Assertions.assertEquals("metastore-user", acquiredAs.get());
                Assertions.assertEquals("storage-user", currentUser());
                Assertions.assertEquals("metastore-user", pool.run(client -> currentUser(), true));
                Assertions.assertEquals("storage-user", currentUser());
                return null;
            });
        }
    }

    @Test
    void proxyPoolPreservesCheckedFailuresAndInterruptions() throws Exception {
        Configuration conf = new Configuration(false);
        conf.set("hadoop.username", "metastore-user");
        HadoopAuthenticator auth = HadoopAuthenticator.getHadoopAuthenticator(conf);
        try (DLFCachedClientPool pool = pool(auth, new AtomicReference<>())) {
            TException rpcFailure = new TException("fixture RPC failure");
            Assertions.assertSame(rpcFailure, Assertions.assertThrows(TException.class,
                    () -> pool.run(client -> {
                        throw rpcFailure;
                    })));
        }
        InterruptedException interrupted = new InterruptedException("fixture interruption");
        try (DLFCachedClientPool pool = pool(auth, new AtomicReference<>(), interrupted)) {
            try {
                Assertions.assertSame(interrupted, Assertions.assertThrows(InterruptedException.class,
                        () -> pool.run(client -> currentUser(), false)));
                Assertions.assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test
    void dlfOnlyPoolRetainsTheCallingIdentity() throws Exception {
        try (DLFCachedClientPool pool = pool(null, new AtomicReference<>())) {
            String user = UserGroupInformation.createRemoteUser("storage-user")
                    .doAs((PrivilegedExceptionAction<String>) () -> pool.run(client -> currentUser()));
            Assertions.assertEquals("storage-user", user);
        }
    }

    private static DLFCachedClientPool pool(HadoopAuthenticator auth, AtomicReference<String> acquiredAs) {
        return pool(auth, acquiredAs, null);
    }

    private static DLFCachedClientPool pool(HadoopAuthenticator auth, AtomicReference<String> acquiredAs,
            InterruptedException interruption) {
        Configuration conf = new Configuration(false);
        DLFClientPool delegate = new DLFClientPool(1, conf) {
            @Override
            public <R> R run(Action<R, IMetaStoreClient, TException> action)
                    throws TException, InterruptedException {
                return action.run(null);
            }

            @Override
            public <R> R run(Action<R, IMetaStoreClient, TException> action, boolean retry)
                    throws TException, InterruptedException {
                if (interruption != null) {
                    throw interruption;
                }
                return action.run(null);
            }
        };
        return new DLFCachedClientPool(conf, Map.of(), auth) {
            @Override
            protected DLFClientPool clientPool() {
                acquiredAs.set(currentUser());
                return delegate;
            }
        };
    }

    private static String currentUser() {
        try {
            return UserGroupInformation.getCurrentUser().getUserName();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
