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

package org.apache.doris.qe;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.test.TestExternalCatalog;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** An external catalog whose metastore can fail, for the tests of the kernel and of the client protocols. */
public abstract class ExternalCatalogLookupFailureTestBase extends TestWithFeService {
    protected static final String CATALOG = "lookup_failure_catalog";
    protected static final String DATABASE = "example_db";
    protected static final String FAILURE = "Metastore authentication failed";
    protected static final String ROOT_PASSWORD = "Root_password1";
    protected TestExternalCatalog catalog;
    protected boolean initializationUnavailable;
    protected boolean failAfterLookup;

    @Override
    protected void runBeforeAll() throws Exception {
        executeSql("SET PASSWORD = PASSWORD('" + ROOT_PASSWORD + "')");
        executeSql("CREATE USER 'lookup_unprivileged_user'");
        createDatabase(DATABASE);
        connectContext.setDatabase(DATABASE);
        createTable("CREATE TABLE healthy_table (id INT) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES ('replication_num'='1')");
    }

    @BeforeEach
    public void prepareCatalog() {
        FailingProvider.unavailable = false;
        FailingProvider.lookupCount = 0;
        initializationUnavailable = false;
        failAfterLookup = false;
        catalog = new TestExternalCatalog(Env.getCurrentEnv().getNextId(), CATALOG, "",
                new HashMap<>(Map.of("catalog_provider.class", FailingProvider.class.getName())), "") {
            @Override
            public ExternalDatabase<? extends ExternalTable> getDbNullable(String dbName) {
                ExternalDatabase<? extends ExternalTable> db = super.getDbNullable(dbName);
                if (failAfterLookup) {
                    // Invalidate after the first successful probe, before forwarding can publish its default database.
                    failAfterLookup = false;
                    resetToUninitialized(false);
                    initializationUnavailable = true;
                }
                return db;
            }

            @Override
            protected void initLocalObjectsImpl() {
                if (initializationUnavailable) {
                    throw new IllegalStateException(FAILURE);
                }
            }
        };
        Deencapsulation.invoke(Env.getCurrentEnv().getCatalogMgr(), "addCatalog", catalog);
    }

    @AfterEach
    public void removeCatalog() {
        FailingProvider.unavailable = false;
        Deencapsulation.invoke(Env.getCurrentEnv().getCatalogMgr(), "removeCatalog", catalog.getId());
        catalog.onClose();
        Env.getCurrentEnv().getExtMetaCacheMgr().removeCatalog(catalog.getId());
        connectContext.setThreadLocalInfo();
    }

    public static class FailingProvider implements TestExternalCatalog.TestCatalogProvider {
        public static boolean unavailable;
        public static int lookupCount;

        @Override
        public Map<String, Map<String, List<Column>>> getMetadata() {
            lookupCount++;
            if (unavailable) {
                throw new IllegalStateException(FAILURE);
            }
            return Map.of(DATABASE, Map.of("t", List.of(new Column("id", Type.INT))));
        }
    }
}
