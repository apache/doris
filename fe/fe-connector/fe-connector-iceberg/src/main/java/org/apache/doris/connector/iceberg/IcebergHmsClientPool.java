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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.kerberos.HadoopAuthenticator;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.iceberg.ClientPool;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hive.HiveCatalog;
import shade.doris.hive.org.apache.thrift.TException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.security.PrivilegedAction;

/** Applies the HMS identity at Iceberg's metastore client acquisition and RPC boundary. */
final class IcebergHmsClientPool implements ClientPool<IMetaStoreClient, TException> {

    private final ClientPool<IMetaStoreClient, TException> delegate;
    private final HadoopAuthenticator authenticator;

    private IcebergHmsClientPool(ClientPool<IMetaStoreClient, TException> delegate,
            HadoopAuthenticator authenticator) {
        this.delegate = delegate;
        this.authenticator = authenticator;
    }

    static ClientPool<IMetaStoreClient, TException> wrap(
            ClientPool<IMetaStoreClient, TException> delegate, HadoopAuthenticator authenticator) {
        return new IcebergHmsClientPool(delegate, authenticator);
    }

    static Catalog install(Catalog catalog, HadoopAuthenticator authenticator) {
        if (authenticator == null) {
            return catalog;
        }
        if (!(catalog instanceof HiveCatalog)) {
            throw new DorisConnectorException("Expected an Iceberg HiveCatalog for HMS authentication");
        }
        try {
            // Replace only the pool so FileIO keeps the storage identity and HMS RPCs use the metastore identity.
            clientPoolField().set(catalog, wrap(clients((HiveCatalog) catalog), authenticator));
            return catalog;
        } catch (ReflectiveOperationException e) {
            throw new DorisConnectorException("Failed to install Iceberg HMS authentication boundary", e);
        }
    }

    @SuppressWarnings("unchecked")
    static ClientPool<IMetaStoreClient, TException> clients(HiveCatalog catalog) {
        try {
            return (ClientPool<IMetaStoreClient, TException>) clientPoolField().get(catalog);
        } catch (ReflectiveOperationException e) {
            throw new DorisConnectorException("Failed to access Iceberg HMS clients", e);
        }
    }

    private static Field clientPoolField() throws ReflectiveOperationException {
        Field field = HiveCatalog.class.getDeclaredField("clients");
        field.setAccessible(true);
        return field;
    }

    @Override
    public <R> R run(Action<R, IMetaStoreClient, TException> action) throws TException, InterruptedException {
        return run(action, false);
    }

    @Override
    public <R> R run(Action<R, IMetaStoreClient, TException> action, boolean retry)
            throws TException, InterruptedException {
        try {
            return authenticator.getUGI().doAs(
                    (PrivilegedAction<R>) () -> runUnchecked(action, retry));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to execute an Iceberg HMS operation", e);
        } catch (ClientPoolException e) {
            throw (TException) e.getCause();
        } catch (ClientPoolInterruptedException e) {
            Thread.currentThread().interrupt();
            throw (InterruptedException) e.getCause();
        }
    }

    private <R> R runUnchecked(Action<R, IMetaStoreClient, TException> action, boolean retry) {
        try {
            return delegate.run(action, retry);
        } catch (TException e) {
            throw new ClientPoolException(e);
        } catch (InterruptedException e) {
            throw new ClientPoolInterruptedException(e);
        }
    }

    private static final class ClientPoolException extends RuntimeException {
        private ClientPoolException(TException cause) {
            super(cause);
        }
    }

    private static final class ClientPoolInterruptedException extends RuntimeException {
        private ClientPoolInterruptedException(InterruptedException cause) {
            super(cause);
        }
    }
}
