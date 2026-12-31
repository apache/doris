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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.proto.Types.PUniqueId;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.qe.cache.SqlCache;
import org.apache.doris.qe.protocol.ClientRequest;
import org.apache.doris.qe.protocol.FakeClientRequest;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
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

    // The cache keeps rows in the text format of a plain query, which is not what a prepared statement answers with.
    @Test
    public void testPreparedStatementsNeitherReadNorFillTheCache() throws Exception {
        String sql = "select 300";
        MetricRepo.init();
        NereidsSqlCacheManager cacheManager = Env.getCurrentEnv().getSqlCacheManager();
        CacheAnalyzer analyzer = Mockito.mock(CacheAnalyzer.class);
        Mockito.when(analyzer.getCache()).thenReturn(Mockito.mock(SqlCache.class));
        Mockito.when(analyzer.getScanTables()).thenReturn(List.of());
        connectContext.getSessionVariable().setEnableSqlCache(true);
        try {
            for (FakeClientRequest request : FakeClientRequest.values()) {
                int cached = request == FakeClientRequest.PREPARE || request == FakeClientRequest.EXECUTE ? 0 : 1;
                connectContext.setCommand(ClientRequest.QUERY);
                cacheManager.getSqlCaches().invalidateAll();
                executeNereidsSql(sql);
                Assertions.assertEquals(1, cacheManager.getSqlCaches().asMap().size());

                connectContext.setCommand(request);
                StatementContext statementContext = connectContext.getStatementContext();
                Assertions.assertEquals(cached == 1, cacheManager.tryParseSql(connectContext, sql).isPresent(),
                        request.name());
                long searches = MetricRepo.COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES.getValue();
                List<StatementBase> statements = Deencapsulation.invoke(new ConnectProcessor(connectContext) {},
                        "parseFromSqlCache", sql);
                Assertions.assertEquals(cached == 1, statements != null, request.name());
                Assertions.assertEquals(cached, MetricRepo.COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES.getValue() - searches,
                        request.name());

                connectContext.setStatementContext(statementContext);
                cacheManager.getSqlCaches().invalidateAll();
                cacheManager.tryAddFeSqlCache(connectContext, sql);
                Assertions.assertEquals(cached, cacheManager.getSqlCaches().asMap().size(), request.name());
                cacheManager.getSqlCaches().invalidateAll();
                cacheManager.tryAddBeCache(connectContext, sql, analyzer);
                Assertions.assertEquals(cached, cacheManager.getSqlCaches().asMap().size(), request.name());
            }
        } finally {
            connectContext.setCommand(ClientRequest.IDLE);
            cacheManager.getSqlCaches().invalidateAll();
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
