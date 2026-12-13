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

package org.apache.doris.datasource.metacache.paimon;

import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;

import org.apache.paimon.table.Table;

import java.io.IOException;
import java.util.concurrent.Callable;

/**
 * Loads the base Paimon table handle used by cache entries and runtime projections.
 */
public final class PaimonTableLoader {

    @FunctionalInterface
    private interface Invalidation {
        void apply(PaimonExternalCatalog catalog) throws Exception;
    }

    private void invalidateSdkCache(long catalogId, Invalidation action) throws Exception {
        // Only the dedicated catalog has an SDK table cache. Never open an HMS reader on REFRESH.
        ExternalCatalog catalog = catalog(catalogId);
        if (catalog instanceof PaimonExternalCatalog) {
            action.apply((PaimonExternalCatalog) catalog);
        }
    }

    public void invalidate(NameMapping nameMapping) {
        try {
            invalidateSdkCache(nameMapping.getCtlId(), c -> c.invalidatePaimonTable(nameMapping));
        } catch (Exception e) {
            throw new CacheException("failed to invalidate paimon table %s.%s.%s: %s",
                    e, nameMapping.getCtlId(), nameMapping.getLocalDbName(), nameMapping.getLocalTblName(),
                    e.getMessage());
        }
    }

    public void invalidateDatabase(ExternalDatabase<?> database) {
        try {
            invalidateSdkCache(database.getCatalog().getId(),
                    c -> c.invalidatePaimonDatabase(database.getRemoteName()));
        } catch (Exception e) {
            throw new CacheException("failed to invalidate paimon database %s.%s: %s",
                    e, database.getCatalog().getId(), database.getFullName(), e.getMessage());
        }
    }

    public void invalidateDatabase(long catalogId, String localDbName) {
        try {
            invalidateSdkCache(catalogId, c -> c.invalidatePaimonDatabaseByLocalName(localDbName));
        } catch (Exception e) {
            throw new CacheException("failed to invalidate paimon database %s.%s: %s",
                    e, catalogId, localDbName, e.getMessage());
        }
    }

    public void invalidateCatalog(long catalogId) {
        try {
            invalidateSdkCache(catalogId, PaimonExternalCatalog::invalidatePaimonCatalog);
        } catch (Exception e) {
            throw new CacheException("failed to invalidate paimon catalog %s: %s",
                    e, catalogId, e.getMessage());
        }
    }

    /** Load a fresh base handle on a Doris cache miss, or a branch handle for a single relation. */
    public static Table load(ExternalCatalog catalog, NameMapping nameMapping, String branch) {
        try {
            if (catalog instanceof HMSExternalCatalog) {
                return ((HMSExternalCatalog) catalog).getPaimonReadOps().loadTable(nameMapping, branch);
            }
            PaimonExternalCatalog dedicated = (PaimonExternalCatalog) catalog;
            // Evict the SDK table entry too so a Doris REFRESH cannot reload the same stale handle.
            return branch == null ? dedicated.reloadPaimonTable(nameMapping)
                    : dedicated.getPaimonTable(nameMapping, branch, null);
        } catch (Exception e) {
            throw new CacheException("failed to load paimon table %s.%s.%s: %s",
                    e, nameMapping.getCtlId(), nameMapping.getLocalDbName(), nameMapping.getLocalTblName(),
                    e.getMessage());
        }
    }

    public ExternalCatalog catalog(NameMapping nameMapping) throws IOException {
        return catalog(nameMapping.getCtlId());
    }

    private ExternalCatalog catalog(long catalogId) throws IOException {
        return (ExternalCatalog) Env.getCurrentEnv().getCatalogMgr()
                .getCatalogOrException(catalogId, id -> new IOException("Catalog not found: " + id));
    }

    public <T> T executeAuthenticated(NameMapping nameMapping, Callable<T> task) {
        try {
            return catalog(nameMapping).getExecutionAuthenticator().execute(task);
        } catch (Exception e) {
            throw new CacheException("failed to load authenticated paimon metadata %s.%s.%s: %s",
                    e, nameMapping.getCtlId(), nameMapping.getLocalDbName(), nameMapping.getLocalTblName(),
                    e.getMessage());
        }
    }
}
