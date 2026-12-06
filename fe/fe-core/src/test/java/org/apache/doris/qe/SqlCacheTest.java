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

import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.logical.LogicalSqlCache;
import org.apache.doris.proto.Types.PUniqueId;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class SqlCacheTest extends TestWithFeService {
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

    @ParameterizedTest
    @CsvSource({"false, 0, 0", "true, 0, 0", "false, -1, 0", "true, 0, -1"})
    public void testReplayAfterOverflowModeChange(boolean initialOverflow, int initialOffset, int nextOffset)
            throws Exception {
        String sql = "select sum(amount) from t";
        ConnectContext connection = new ConnectContext();
        connection.setEnv(Env.getCurrentEnv());
        connection.setCurrentUserIdentity(UserIdentity.ROOT);
        connection.getSessionVariable().setEnableSqlCache(true);
        NereidsSqlCacheManager manager = new NereidsSqlCacheManager();
        for (int request = 0; request < 3; request++) {
            boolean overflow = request == 0 ? initialOverflow : !initialOverflow;
            int version = Config.be_exec_version + (request == 0 ? initialOffset : nextOffset);
            VariableMgr.setVar(connection.getSessionVariable(), new SetVar(SetType.SESSION,
                    SessionVariable.CHECK_OVERFLOW_FOR_DECIMAL, new StringLiteral(Boolean.toString(overflow))));
            connection.setQueryId(new TUniqueId(0, request));
            try (StatementContext statement = createStatementCtx(sql, connection)) {
                statement.initializeBeExecVersion(version);
                Optional<LogicalSqlCache> hit = manager.tryParseSql(connection, sql);
                if (request == 2) {
                    Assertions.assertEquals(Optional.of(new TUniqueId(0, 1)), hit.map(LogicalSqlCache::getQueryId));
                } else {
                    Assertions.assertFalse(hit.isPresent());
                    SqlCacheContext candidate = statement.getSqlCacheContext().orElseThrow();
                    if (overflow) {
                        candidate.recordResultExecVersion(version);
                    }
                    candidate.setColLabels(List.of());
                    candidate.setFieldInfos(List.of());
                    candidate.setResultExprs(List.of());
                    candidate.setPhysicalPlan(sql);
                    candidate.setResultSetInFe(Mockito.mock(ResultSet.class));
                    manager.tryAddFeSqlCache(connection, sql);
                    if (request == 0) {
                        Assertions.assertEquals(Optional.of(connection.queryId()),
                                manager.tryParseSql(connection, sql).map(LogicalSqlCache::getQueryId));
                    }
                }
            }
        }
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
}
