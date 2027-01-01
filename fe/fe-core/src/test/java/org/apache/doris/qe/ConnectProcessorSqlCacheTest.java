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
import org.apache.doris.catalog.Env;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.Dialect;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.Plugin;
import org.apache.doris.plugin.PluginInfo;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Locale;

/**
 * Verifies the SQL text used for the sql cache lookup.
 *
 * <p>The cache entry is written under the dialect-converted statement text
 * (StmtExecutor calls tryAddBeCache with parsedStmt.getOrigStmt().originStmt,
 * which is convertedStmt for a single statement). The lookup must use the same
 * text, otherwise a non-doris dialect whose converter rewrites the SQL fills the
 * cache on every execution but never hits it.
 */
public class ConnectProcessorSqlCacheTest extends TestWithFeService {

    private static final String ORIGIN_SQL = "select 1";
    private static final String CONVERTED_SQL = "SELECT 1";

    /**
     * Converts every PRESTO statement by upper-casing it. The converted text stays
     * semantically identical and parseable, but differs from the client's original
     * text in a way the cache-key normalization does not remove (unlike comments or
     * whitespace), so lookup and write keys really diverge without the fix.
     */
    private static class ConvertingPrestoPlugin extends Plugin implements DialectConverterPlugin {
        @Override
        public ImmutableSet<Dialect> acceptDialects() {
            return ImmutableSet.of(Dialect.PRESTO);
        }

        @Override
        public String convertSql(String originSql, SessionVariable sessionVariable) {
            return originSql.toUpperCase(Locale.ROOT);
        }

        @Override
        public List<StatementBase> parseSqlWithDialect(String sql, SessionVariable sessionVariable) {
            return null;
        }
    }

    @Override
    public void runBeforeAll() throws IOException, InterruptedException {
        Env.getCurrentEnv().getPluginMgr().registerBuiltinPlugin(
                new PluginInfo("connectProcessorSqlCacheTestPrestoPlugin", PluginInfo.PluginType.DIALECT, "test"),
                new ConvertingPrestoPlugin());
    }

    @Test
    public void testSqlCacheLookupUsesDialectConvertedStmt() throws Exception {
        connectContext.getSessionVariable().setSqlDialect(Dialect.PRESTO.getDialectName());
        connectContext.getSessionVariable().setEnableSqlCache(true);

        CapturingConnectProcessor processor = new CapturingConnectProcessor(connectContext);
        processor.executeQuery(ORIGIN_SQL);

        Assertions.assertEquals(CONVERTED_SQL, processor.getSqlCacheLookupStmt());
        Assertions.assertNotEquals(ORIGIN_SQL, processor.getSqlCacheLookupStmt());
    }

    @Test
    public void testSqlCacheLookupUnchangedForDorisDialect() throws Exception {
        connectContext.getSessionVariable().setSqlDialect(Dialect.DORIS.getDialectName());
        connectContext.getSessionVariable().setEnableSqlCache(true);

        CapturingConnectProcessor processor = new CapturingConnectProcessor(connectContext);
        processor.executeQuery(ORIGIN_SQL);

        // doris dialect is returned as-is by the converter, so nothing changes
        Assertions.assertEquals(ORIGIN_SQL, processor.getSqlCacheLookupStmt());
    }

    @Test
    public void testSqlCacheLookupSkippedWhenSqlCacheDisabled() throws Exception {
        connectContext.getSessionVariable().setSqlDialect(Dialect.PRESTO.getDialectName());
        connectContext.getSessionVariable().setEnableSqlCache(false);

        CapturingConnectProcessor processor = new CapturingConnectProcessor(connectContext);
        processor.executeQuery(ORIGIN_SQL);

        Assertions.assertNull(processor.getSqlCacheLookupStmt());
    }

    private static class CapturingConnectProcessor extends ConnectProcessor {
        private String sqlCacheLookupStmt;

        CapturingConnectProcessor(ConnectContext context) {
            super(context);
        }

        @Override
        public void processOnce() {
            // no-op
        }

        @Override
        List<StatementBase> parseFromSqlCache(String originStmt) {
            sqlCacheLookupStmt = originStmt;
            // initialize StatementContext like the real implementation does, then
            // force a miss so executeQuery stops before executing the statement
            ConnectContext ctx = ConnectContext.get();
            ctx.setStatementContext(new StatementContext(ctx, new OriginStatement(originStmt, 0)));
            return null;
        }

        @Override
        protected List<StatementBase> parseWithFallback(
                String originStmt, String convertedStmt, SessionVariable sessionVariable) {
            return null;
        }

        String getSqlCacheLookupStmt() {
            return sqlCacheLookupStmt;
        }
    }
}
