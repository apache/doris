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

package org.apache.doris.nereids.parser;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Env;
import org.apache.doris.metric.LongCounterMetric;
import org.apache.doris.metric.Metric.MetricUnit;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.exceptions.SparkDialectConverterErrorException;
import org.apache.doris.nereids.exceptions.SparkDialectInvalidSyntaxException;
import org.apache.doris.nereids.exceptions.SparkDialectUnsupportedException;
import org.apache.doris.nereids.parser.spark.SparkSqlDialectConverter;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;

/** Tests the Spark query/native routing boundary independently of query plan conversion. */
public class NereidsParserSparkDialectTest {
    private static final String SQL = "SELECT 1 /* sensitive-spark-sql */";
    private static final String INVALID_SPARK_SQL = "SELECT (1";

    private boolean originalMetricRepoInitialized;
    private String originalSqlConverterServiceUrl;
    private LongCounterMetric originalConvertSuccess;
    private LongCounterMetric originalInvalidSyntax;
    private LongCounterMetric originalUnsupported;
    private LongCounterMetric originalConverterError;
    private LongCounterMetric originalNativeRoute;
    private List<StatementBase> nativeStatements;

    @BeforeEach
    public void setUp() {
        originalSqlConverterServiceUrl = GlobalVariable.sqlConverterServiceUrl;
        GlobalVariable.sqlConverterServiceUrl = "";
        nativeStatements = new NereidsParser().parseSQL(SQL);
        originalMetricRepoInitialized = MetricRepo.isInit;
        originalConvertSuccess = MetricRepo.COUNTER_SPARK_DIALECT_CONVERT_SUCCESS;
        originalInvalidSyntax = MetricRepo.COUNTER_SPARK_DIALECT_INVALID_SYNTAX;
        originalUnsupported = MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED;
        originalConverterError = MetricRepo.COUNTER_SPARK_DIALECT_CONVERTER_ERROR;
        originalNativeRoute = MetricRepo.COUNTER_SPARK_DIALECT_NATIVE_ROUTE;
        MetricRepo.COUNTER_SPARK_DIALECT_CONVERT_SUCCESS = newCounter("test_spark_convert_success");
        MetricRepo.COUNTER_SPARK_DIALECT_INVALID_SYNTAX = newCounter("test_spark_invalid_syntax");
        MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED = newCounter("test_spark_unsupported");
        MetricRepo.COUNTER_SPARK_DIALECT_CONVERTER_ERROR = newCounter("test_spark_converter_error");
        MetricRepo.COUNTER_SPARK_DIALECT_NATIVE_ROUTE = newCounter("test_spark_native_route");
        MetricRepo.isInit = true;
    }

    @AfterEach
    public void tearDown() {
        GlobalVariable.sqlConverterServiceUrl = originalSqlConverterServiceUrl;
        NereidsParser.setEmbeddedSparkConverterForTest(new SparkSqlDialectConverter());
        MetricRepo.COUNTER_SPARK_DIALECT_CONVERT_SUCCESS = originalConvertSuccess;
        MetricRepo.COUNTER_SPARK_DIALECT_INVALID_SYNTAX = originalInvalidSyntax;
        MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED = originalUnsupported;
        MetricRepo.COUNTER_SPARK_DIALECT_CONVERTER_ERROR = originalConverterError;
        MetricRepo.COUNTER_SPARK_DIALECT_NATIVE_ROUTE = originalNativeRoute;
        MetricRepo.isInit = originalMetricRepoInitialized;
    }

    @Test
    public void sparkInvalidSyntaxFailsClosedByDefault() {
        NereidsParser parser = parserWithNativeFallback(INVALID_SPARK_SQL);

        SparkDialectInvalidSyntaxException actual = Assertions.assertThrowsExactly(
                SparkDialectInvalidSyntaxException.class,
                () -> parseSpark(parser, INVALID_SPARK_SQL, false));

        Assertions.assertFalse(actual.getMessage().isEmpty());
        Assertions.assertEquals(Optional.of(1), actual.getLine());
        Assertions.assertEquals(Optional.of(9), actual.getColumn());
        Assertions.assertEquals(1L, MetricRepo.COUNTER_SPARK_DIALECT_INVALID_SYNTAX.getValue().longValue());
        Mockito.verify(parser, Mockito.never()).parseSQL(INVALID_SPARK_SQL);
    }

    @Test
    public void sparkInvalidSyntaxFailsClosedEvenWhenNativeRetryIsEnabled() {
        NereidsParser parser = parserWithNativeFallback(INVALID_SPARK_SQL);

        SparkDialectInvalidSyntaxException actual = Assertions.assertThrowsExactly(
                SparkDialectInvalidSyntaxException.class,
                () -> parseSpark(parser, INVALID_SPARK_SQL, true));

        Assertions.assertEquals(Optional.of(1), actual.getLine());
        Assertions.assertEquals(Optional.of(9), actual.getColumn());
        Assertions.assertEquals(1L, MetricRepo.COUNTER_SPARK_DIALECT_INVALID_SYNTAX.getValue().longValue());
        Mockito.verify(parser, Mockito.never()).parseSQL(INVALID_SPARK_SQL);
    }

    @Test
    public void sparkUnsupportedFeatureFailsClosedEvenWhenNativeRetryIsEnabled() {
        NereidsParser parser = parserWithNativeFallback(SQL);
        Assertions.assertThrowsExactly(SparkDialectUnsupportedException.class,
                () -> parseSpark(parser, SQL, false));
        Assertions.assertThrowsExactly(SparkDialectUnsupportedException.class,
                () -> parseSpark(parser, SQL, true));

        Assertions.assertEquals(2L, MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED.getValue().longValue());
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void unexpectedSparkFailureIsAConverterErrorAndNeverFallsBack() {
        RuntimeException cause = new RuntimeException("unexpected parser failure");
        NereidsParser parser = parserWithNativeFallback(SQL);
        try (TestLogAppender appender = TestLogAppender.attach(NereidsParser.class, Level.WARN)) {
            SparkSqlDialectConverter converter = Mockito.mock(SparkSqlDialectConverter.class);
            Mockito.when(converter.parseSqlWithDialect(Mockito.anyString(), Mockito.any(SessionVariable.class)))
                    .thenThrow(cause);
            NereidsParser.setEmbeddedSparkConverterForTest(converter);

            SparkDialectConverterErrorException actual = Assertions.assertThrowsExactly(
                    SparkDialectConverterErrorException.class, () -> parseSpark(parser, SQL, true));

            Assertions.assertSame(cause, actual.getCause());
            Assertions.assertTrue(appender.contains(Level.WARN, "unexpected error"));
            Assertions.assertTrue(appender.contains(Level.WARN, RuntimeException.class.getName()));
            Assertions.assertFalse(appender.contains(Level.WARN, SQL));
        }
        Assertions.assertEquals(1L, MetricRepo.COUNTER_SPARK_DIALECT_CONVERTER_ERROR.getValue().longValue());
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void nonQueryStatementsAreParsedNativelyUnderSparkDialect() {
        String[] nativeStmts = {
                "SET GLOBAL sql_dialect='doris'",
                "set sql_dialect='doris'",
                "INSTALL PLUGIN FROM \"/tmp/p.zip\"",
                "UNINSTALL PLUGIN SparkSqlConverter",
                "SHOW TABLES",
                "show databases",
                "SHOW TABLES -- ; x",
                "SHOW TABLES /* ; */",
                "SHOW TABLES;",
                "SHOW TABLES;;",
                "INSERT INTO t VALUES (1)",
                "INSERT INTO t VALUES (1);",
                "INSERT INTO t VALUES (1);;",
                "INSERT INTO t VALUES (1), (2)",
                "INSERT INTO t VALUES (1),(2);",
                "INSERT INTO t PARTITION (p=1) VALUES (1), (2)",
                "INSERT INTO t VALUES ('SELECT * FROM x')",
                "INSERT INTO t (a) VALUES (1)",
                "INSERT INTO t (a) VALUES (1), (2)",
                "INSERT INTO t (select) VALUES (1)",
                "INSERT INTO t VALUES (1) /* SELECT */",
                "INSERT OVERWRITE TABLE t VALUES (1)",
                "INSERT OVERWRITE TABLE t VALUES (1), (2)",
                "INSERT OVERWRITE TABLE t VALUES (1),(2);",
                "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/t' SELECT * FROM s",
                "INSERT INTO t REPLACE WHERE a > 1",
                "WITH c AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c AS (SELECT 1) INSERT INTO t VALUES (1), (2)",
                "WITH c (a) AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c (a, b) AS (SELECT 1, 2) INSERT INTO t VALUES (1), (2)",
                "INSERT INTO `select from` VALUES (1)",
                "SET a=1; SET b=2",
                "USE db; INSERT INTO t VALUES (1); SHOW TABLES",
                "CREATE TABLE t (a INT)",
                "CREATE TABLE t AS SELECT 1",
                "USE db",
                "DELETE FROM t WHERE a=1",
                "UPDATE t SET a=1",
                "EXPLAIN",
                "EXPLAIN INSERT INTO t VALUES (1)",
                "SHOW (",
                "SHOW )",
                "  /* c */ SHOW TABLES",
                "-- c\nSHOW TABLES",
                "-- comment\nSET sql_dialect='doris'",
                "SETTINGS foo",
                "SELECT @@session.auto_increment_increment",
                "SELECT @uservar"
        };
        assertNativeStatements(nativeStmts);
    }

    @Test
    public void queryStatementsAreRoutedToSparkConverter() {
        String[] queries = {
                "SELECT 1",
                "select a from t",
                "  /* c */ SELECT 1",
                "WITH c AS (SELECT 1) SELECT * FROM c",
                "with c as (select 1), d as (select 2) select * from c join d",
                "WITH c AS (SELECT ') INSERT (') SELECT 1",
                "(SELECT 1) UNION (SELECT 2)",
                "VALUES (1),(2)",
                "FROM t SELECT a",
                "TABLE t",
                "INSERT INTO t SELECT * FROM s",
                "INSERT INTO TABLE t SELECT * FROM s",
                "INSERT INTO t WITH c AS (SELECT 1) SELECT * FROM c",
                "INSERT INTO t (SELECT 1)",
                "INSERT INTO t VALUES (1) UNION SELECT 2",
                "INSERT INTO t VALUES (1), (2) UNION SELECT 3",
                "INSERT INTO t (a) VALUES (1) UNION SELECT 2",
                "INSERT INTO t (a, b) VALUES (1), (2) UNION SELECT 3",
                "INSERT OVERWRITE TABLE t (a) VALUES (1) UNION SELECT 2",
                "WITH c AS (SELECT 1) INSERT INTO t (a) VALUES (1) UNION SELECT 2",
                "INSERT OVERWRITE TABLE t SELECT * FROM s",
                "INSERT OVERWRITE t SELECT * FROM s",
                "INSERT OVERWRITE TABLE t WITH c AS (SELECT 1) SELECT * FROM c",
                "EXPLAIN INSERT INTO t SELECT * FROM s",
                "EXPLAIN INSERT OVERWRITE TABLE t SELECT * FROM s",
                "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
                "WITH c AS (SELECT 1) INSERT OVERWRITE TABLE t SELECT * FROM c",
                "insert into t (a) select a from s",
                "WITH c (a) AS (SELECT 1) SELECT * FROM c",
                "WITH c (a) AS (SELECT 1) INSERT INTO t SELECT * FROM c",
                "INSERT INTO t IF NOT EXISTS VALUES (1)",
                "INSERT INTO t IF NOT EXISTS SELECT * FROM s",
                "EXPLAIN SELECT 1",
                "explain select a from t",
                "EXPLAIN EXTENDED SELECT a FROM t",
                "SELECT 1;",
                "SELECT 1;;",
                // Multi-statement payloads whose segments all parse in Spark grammar reach the
                // converter's unsupported-conversion boundary; the routing contract (never
                // native) is what these rows assert.
                "SET a=1; SET b=2; SELECT 1",
                "SELECT ';'",
                "SELECT ') ; ('",
                "SELECT '/* not a comment */'",
                "SELECT '--x'",
                "SELECT 1 -- ; DROP",
                "SELECT 1 /* ; ( */"
        };
        for (String sql : queries) {
            NereidsParser parser = parserWithNativeFallback(sql);

            Assertions.assertThrowsExactly(SparkDialectUnsupportedException.class,
                    () -> parseSpark(parser, sql, false), "should reach the Spark converter: " + sql);

            Mockito.verify(parser, Mockito.never()).parseSQL(sql);
        }
        Assertions.assertEquals(queries.length,
                MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED.getValue().longValue());
    }

    @Test
    public void malformedQueryShapedStatementsFailClosed() {
        String[] invalidQueries = {
                "SHOW TABLES /*",
                "SELECT 1; SELECT 2",
                "SELECT 1;; SELECT 2",
                "USE db; SELECT 1",
                "EXPLAIN /* SELECT 1",
                "SHOW /*",
                "SELECT 1 /* unclosed",
                "WITH c (a) AS (SELECT 1"
        };
        for (String sql : invalidQueries) {
            NereidsParser parser = parserWithNativeFallback(sql);

            Assertions.assertThrowsExactly(SparkDialectInvalidSyntaxException.class,
                    () -> parseSpark(parser, sql, false), "should fail in the Spark converter: " + sql);

            Mockito.verify(parser, Mockito.never()).parseSQL(sql);
        }
        Assertions.assertEquals(invalidQueries.length,
                MetricRepo.COUNTER_SPARK_DIALECT_INVALID_SYNTAX.getValue().longValue());
    }

    @Test
    public void configuredHttpServiceKeepsSparkPluginFirstBehavior() {
        GlobalVariable.sqlConverterServiceUrl = "http://127.0.0.1:5001";
        List<StatementBase> converted = ImmutableList.of(Mockito.mock(StatementBase.class));
        DialectConverterPlugin plugin = resultPlugin(converted);
        NereidsParser parser = parserWithNativeFallback(SQL);

        SparkSqlDialectConverter converter = Mockito.mock(SparkSqlDialectConverter.class);
        NereidsParser.setEmbeddedSparkConverterForTest(converter);
        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK, ImmutableList.of(plugin));

        Assertions.assertSame(converted, statements);
        Mockito.verifyNoInteractions(converter);
        Mockito.verify(plugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
        Assertions.assertEquals(0L, MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED.getValue().longValue());
        Assertions.assertEquals(0L, MetricRepo.COUNTER_SPARK_DIALECT_NATIVE_ROUTE.getValue().longValue());
    }

    @Test
    public void configuredHttpServiceKeepsNativeFallbackWhenPluginsFail() {
        GlobalVariable.sqlConverterServiceUrl = "http://127.0.0.1:5001";
        DialectConverterPlugin throwingPlugin = throwingPlugin(new RuntimeException("http failure"));
        DialectConverterPlugin nullPlugin = resultPlugin(null);
        NereidsParser parser = parserWithNativeFallback(SQL);

        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK,
                ImmutableList.of(throwingPlugin, nullPlugin));

        Assertions.assertSame(nativeStatements, statements);
        Mockito.verify(throwingPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(nullPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(parser).parseSQL(SQL);
        Assertions.assertEquals(0L, MetricRepo.COUNTER_SPARK_DIALECT_UNSUPPORTED.getValue().longValue());
    }

    @Test
    public void nonSparkPluginsKeepFailOpenBehaviorForThrowAndNull() {
        DialectConverterPlugin throwingPlugin = throwingPlugin(new RuntimeException("trino failure"));
        DialectConverterPlugin nullPlugin = resultPlugin(null);
        NereidsParser parser = parserWithNativeFallback(SQL);

        List<StatementBase> statements = parseWithPlugins(parser, Dialect.TRINO,
                ImmutableList.of(throwingPlugin, nullPlugin));

        Assertions.assertSame(nativeStatements, statements);
        Mockito.verify(throwingPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(nullPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(parser).parseSQL(SQL);
        Assertions.assertEquals(0L, MetricRepo.COUNTER_SPARK_DIALECT_NATIVE_ROUTE.getValue().longValue());
    }

    private void assertNativeStatements(String[] statements) {
        for (String sql : statements) {
            NereidsParser parser = Mockito.spy(new NereidsParser());
            List<StatementBase> expected = ImmutableList.of();
            Mockito.doReturn(expected).when(parser).parseSQL(sql);

            List<StatementBase> actual = Assertions.assertDoesNotThrow(
                    () -> parseSpark(parser, sql, false), "should be native: " + sql);

            Assertions.assertSame(expected, actual, "should be native: " + sql);
            Mockito.verify(parser).parseSQL(sql);
        }
        Assertions.assertEquals(statements.length,
                MetricRepo.COUNTER_SPARK_DIALECT_NATIVE_ROUTE.getValue().longValue());
        Assertions.assertEquals(0L, MetricRepo.COUNTER_SPARK_DIALECT_CONVERT_SUCCESS.getValue().longValue());
    }

    private NereidsParser parserWithNativeFallback(String sql) {
        NereidsParser parser = Mockito.spy(new NereidsParser());
        Mockito.doReturn(nativeStatements).when(parser).parseSQL(sql);
        return parser;
    }

    private static DialectConverterPlugin throwingPlugin(RuntimeException failure) {
        DialectConverterPlugin plugin = Mockito.mock(DialectConverterPlugin.class);
        Mockito.when(plugin.parseSqlWithDialect(Mockito.anyString(), Mockito.any(SessionVariable.class)))
                .thenThrow(failure);
        return plugin;
    }

    private static DialectConverterPlugin resultPlugin(List<StatementBase> result) {
        DialectConverterPlugin plugin = Mockito.mock(DialectConverterPlugin.class);
        Mockito.when(plugin.parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class)))
                .thenReturn(result);
        return plugin;
    }

    private static List<StatementBase> parseSpark(NereidsParser parser, String sql, boolean retryOriginSql) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlDialect(Dialect.SPARK.getDialectName());
        sessionVariable.retryOriginSqlOnConvertFail = retryOriginSql;
        return parser.parseSQL(sql, sessionVariable);
    }

    private static List<StatementBase> parseWithPlugins(NereidsParser parser, Dialect dialect,
            List<DialectConverterPlugin> plugins) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlDialect(dialect.getDialectName());

        Env env = Mockito.mock(Env.class);
        PluginMgr pluginMgr = Mockito.mock(PluginMgr.class);
        Mockito.when(env.getPluginMgr()).thenReturn(pluginMgr);
        Mockito.when(pluginMgr.getActiveDialectPluginList(dialect)).thenReturn(plugins);

        try (MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            return parser.parseSQL(SQL, sessionVariable);
        }
    }

    private static LongCounterMetric newCounter(String name) {
        return new LongCounterMetric(name, MetricUnit.REQUESTS, "test counter");
    }
}
