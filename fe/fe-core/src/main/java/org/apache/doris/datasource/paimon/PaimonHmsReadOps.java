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

package org.apache.doris.datasource.paimon;

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.NameMapping;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.Table;

import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** A read-only SDK client and its immutable settings for one HMS catalog generation. */
public final class PaimonHmsReadOps implements AutoCloseable {
    private final ExecutionAuthenticator authenticator;
    private final Map<String, String> readerOptions;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private Catalog client;

    public PaimonHmsReadOps(Catalog client, ExecutionAuthenticator authenticator, Map<String, String> properties) {
        this.client = client;
        this.authenticator = authenticator;
        this.readerOptions = PaimonReaderOptions.compatibleCatalogOptions(properties);
    }

    public Table loadTable(NameMapping names, String branch) throws Exception {
        Identifier identifier = new Identifier(names.getRemoteDbName(), names.getRemoteTblName(), branch, null);
        lock.readLock().lock();
        try {
            // ALTER can retire this generation between obtaining the delegate and entering loadTable.
            if (client == null) {
                throw new IllegalStateException("HMS catalog was reset while loading " + identifier + ", please retry");
            }
            return authenticator.execute(() ->
                    PaimonReaderOptions.copyWithCatalogOptions(client.getTable(identifier), readerOptions));
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void close() throws Exception {
        lock.writeLock().lock();
        try {
            client.close();
        } finally {
            client = null;
            lock.writeLock().unlock();
        }
    }
}
