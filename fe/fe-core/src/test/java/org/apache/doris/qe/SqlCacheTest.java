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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.UserException;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.proto.Types.PUniqueId;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.UUID;

public class SqlCacheTest extends TestWithFeService {
    // The mysql client sends this one when it connects.
    private static final String LOGIN_QUERY = "select @@version_comment limit 1";
    // The table is empty, so the frontend answers without a backend.
    private static final String TABLE_QUERY = "select * from sql_cache_db.tbl";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("sql_cache_db");
        createTable("create table sql_cache_db.tbl (k1 int) distributed by hash(k1) buckets 1"
                + " properties('replication_num' = '1')");
    }

    @BeforeEach
    public void emptySqlCache() {
        Env.getCurrentEnv().getSqlCacheManager().invalidateAll();
    }

    @Test
    public void testCacheKey() {
        TUniqueId queryId = new TUniqueId();
        UUID uuid = UUID.randomUUID();
        queryId.setHi(uuid.getMostSignificantBits());
        queryId.setLo(uuid.getLeastSignificantBits());
        UserIdentity admin = new UserIdentity("admin", "127.0.0.1");

        SessionVariable sessionVariable = new SessionVariable();
        SqlCacheContext cacheContext = new SqlCacheContext(admin);
        cacheContext.setOriginSql("SELECT * FROM tbl");
        PUniqueId key1 = cacheContext.doComputeCacheKeyMd5(ImmutableSet.of(), sessionVariable);

        SqlCacheContext cacheContext2 = new SqlCacheContext(admin);
        cacheContext2.setOriginSql(
                "-- Same query with comments and extra spaces\n"
                    + "/* Comment */  SELECT   *   FROM   tbl  "
        );
        PUniqueId key2 = cacheContext2.doComputeCacheKeyMd5(ImmutableSet.of(), sessionVariable);
        Assertions.assertEquals(key1, key2);

        SqlCacheContext cacheContext3 = new SqlCacheContext(admin);
        cacheContext3.setOriginSql(
                "-- Same query with comments and extra spaces\n"
                        + "/* Comment */  SELeCT   *   FROM   tbl  "
        );
        PUniqueId key3 = cacheContext3.doComputeCacheKeyMd5(ImmutableSet.of(), sessionVariable);
        Assertions.assertNotEquals(key1, key3);
    }

    @Test
    public void testSqlCache() throws Exception {
        connectContext.getSessionVariable().setEnableSqlCache(true);
        executeNereidsSql("select 100");
        executeNereidsSql("select 200");

        Env currentEnv = Env.getCurrentEnv();
        NereidsSqlCacheManager sqlCacheManager = currentEnv.getSqlCacheManager();
        Assertions.assertEquals(2, sqlCacheManager.getSqlCaches().asMap().size());
        sqlCacheManager.getSqlCaches().asMap().values().forEach(sqlCacheContext -> {
            Assertions.assertNotNull(sqlCacheContext.getPhysicalPlan());
            Assertions.assertFalse(sqlCacheContext.getPhysicalPlan().isEmpty());
        });

        executeNereidsSql("admin set frontend config ('sql_cache_manage_num'='1')");
        Assertions.assertEquals(1, sqlCacheManager.getSqlCaches().asMap().size());
    }

    @Test
    public void testRepeatQueryBeforePasswordIsSet() throws Exception {
        ConnectContext session = newRootSession(true);
        Assertions.assertFalse(query(session, LOGIN_QUERY).isCached());
        Assertions.assertFalse(query(session, LOGIN_QUERY).isCached());
        // The second run did have a cached result to find.
        Assertions.assertTrue(query(newRootSession(false), LOGIN_QUERY).isCached());
    }

    @Test
    public void testCachedTableQueryIsRefusedBeforePasswordIsSet() throws Exception {
        query(newRootSession(false), TABLE_QUERY);
        Assertions.assertTrue(query(newRootSession(false), TABLE_QUERY).isCached());

        ConnectContext session = newRootSession(true);
        UserException error = Assertions.assertThrows(UserException.class, () -> query(session, TABLE_QUERY));
        Assertions.assertEquals(ErrorCode.ERR_MUST_CHANGE_PASSWORD, error.getMysqlErrorCode());
    }

    @Test
    public void testSqlCacheIsUsedOncePasswordIsSet() throws Exception {
        query(newRootSession(false), TABLE_QUERY);

        ConnectContext session = newRootSession(true);
        query(session, "set password = password('root-password')");
        Assertions.assertTrue(query(session, TABLE_QUERY).isCached());
    }

    private ConnectContext newRootSession(boolean passwordResetRequired) throws Exception {
        ConnectContext session = createDefaultCtx();
        session.setCommand(MysqlCommand.COM_QUERY);
        session.getSessionVariable().setEnableSqlCache(true);
        session.setPasswordResetRequired(passwordResetRequired);
        return session;
    }

    private StmtExecutor query(ConnectContext session, String sql) throws Exception {
        session.setThreadLocalInfo();
        try {
            new MysqlConnectProcessor(session).executeQuery(sql);
            Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, session.getState().getStateType(),
                    session.getState().getErrorMessage());
            return session.getExecutor();
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }
}
