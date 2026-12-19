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
import org.apache.doris.metric.AutoMappedMetric;
import org.apache.doris.metric.LongCounterMetric;
import org.apache.doris.metric.Metric.MetricUnit;
import org.apache.doris.metric.MetricLabel;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.exceptions.DialectConverterErrorException;
import org.apache.doris.nereids.exceptions.DialectInvalidSyntaxException;
import org.apache.doris.nereids.exceptions.DialectUnsupportedException;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.Plugin;
import org.apache.doris.plugin.PluginInfo;
import org.apache.doris.plugin.PluginInfo.PluginType;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.plugin.dialect.EmbeddedDialectConverterPlugin;
import org.apache.doris.plugin.dialect.HttpDialectConverterPlugin;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.sqlparser.spark.SparkDispatchClassifier;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;

/** Tests dialect plugin routing and the embedded Spark converter through NereidsParser. */
public class NereidsParserSparkDialectTest {
    private static final String SQL = "SELECT 1 /* sensitive-spark-sql */";
    private static final String INVALID_SPARK_SQL = "SELECT (1";
    private static final String SPARK_LABEL = Dialect.SPARK.getDialectName();

    private boolean originalMetricRepoInitialized;
    private String originalSqlConverterServiceUrl;
    private AutoMappedMetric<LongCounterMetric> originalConvertSuccess;
    private AutoMappedMetric<LongCounterMetric> originalInvalidSyntax;
    private AutoMappedMetric<LongCounterMetric> originalUnsupported;
    private AutoMappedMetric<LongCounterMetric> originalConverterError;
    private AutoMappedMetric<LongCounterMetric> originalNativeRoute;
    private List<StatementBase> nativeStatements;
    private HttpDialectConverterPlugin httpPlugin;
    private EmbeddedDialectConverterPlugin embeddedPlugin;

    @BeforeEach
    public void setUp() {
        originalSqlConverterServiceUrl = GlobalVariable.sqlConverterServiceUrl;
        GlobalVariable.sqlConverterServiceUrl = "";
        httpPlugin = new HttpDialectConverterPlugin();
        embeddedPlugin = new EmbeddedDialectConverterPlugin();
        nativeStatements = new NereidsParser().parseSQL(SQL);
        originalMetricRepoInitialized = MetricRepo.isInit;
        originalConvertSuccess = MetricRepo.COUNTER_DIALECT_CONVERT_SUCCESS;
        originalInvalidSyntax = MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX;
        originalUnsupported = MetricRepo.COUNTER_DIALECT_UNSUPPORTED;
        originalConverterError = MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR;
        originalNativeRoute = MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE;
        MetricRepo.COUNTER_DIALECT_CONVERT_SUCCESS = newLabeledCounter("test_dialect_convert_success");
        MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX = newLabeledCounter("test_dialect_invalid_syntax");
        MetricRepo.COUNTER_DIALECT_UNSUPPORTED = newLabeledCounter("test_dialect_unsupported");
        MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR = newLabeledCounter("test_dialect_converter_error");
        MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE = newLabeledCounter("test_dialect_native_route");
        MetricRepo.isInit = true;
    }

    @AfterEach
    public void tearDown() {
        GlobalVariable.sqlConverterServiceUrl = originalSqlConverterServiceUrl;
        SqlDialectConverterRegistry.resetForTest();
        MetricRepo.COUNTER_DIALECT_CONVERT_SUCCESS = originalConvertSuccess;
        MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX = originalInvalidSyntax;
        MetricRepo.COUNTER_DIALECT_UNSUPPORTED = originalUnsupported;
        MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR = originalConverterError;
        MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE = originalNativeRoute;
        MetricRepo.isInit = originalMetricRepoInitialized;
    }

    @Test
    public void sparkInvalidSyntaxFailsClosedByDefault() {
        NereidsParser parser = parserWithNativeFallback(INVALID_SPARK_SQL);

        DialectInvalidSyntaxException actual = Assertions.assertThrowsExactly(
                DialectInvalidSyntaxException.class,
                () -> parseSpark(parser, INVALID_SPARK_SQL, false));

        Assertions.assertEquals(Dialect.SPARK, actual.getDialect());
        Assertions.assertFalse(actual.getMessage().isEmpty());
        Assertions.assertEquals(Optional.of(1), actual.getLine());
        Assertions.assertEquals(Optional.of(9), actual.getColumn());
        Assertions.assertEquals(1L, counterValue(MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(INVALID_SPARK_SQL);
    }

    @Test
    public void sparkInvalidSyntaxFailsClosedEvenWhenNativeRetryIsEnabled() {
        NereidsParser parser = parserWithNativeFallback(INVALID_SPARK_SQL);

        DialectInvalidSyntaxException actual = Assertions.assertThrowsExactly(
                DialectInvalidSyntaxException.class,
                () -> parseSpark(parser, INVALID_SPARK_SQL, true));

        Assertions.assertEquals(Dialect.SPARK, actual.getDialect());
        Assertions.assertEquals(Optional.of(1), actual.getLine());
        Assertions.assertEquals(Optional.of(9), actual.getColumn());
        Assertions.assertEquals(1L, counterValue(MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(INVALID_SPARK_SQL);
    }

    @Test
    public void sparkUnsupportedFeatureFailsClosedEvenWhenNativeRetryIsEnabled() {
        NereidsParser parser = parserWithNativeFallback(SQL);
        DialectUnsupportedException first = Assertions.assertThrowsExactly(DialectUnsupportedException.class,
                () -> parseSpark(parser, SQL, false));
        DialectUnsupportedException second = Assertions.assertThrowsExactly(DialectUnsupportedException.class,
                () -> parseSpark(parser, SQL, true));

        Assertions.assertEquals(Dialect.SPARK, first.getDialect());
        Assertions.assertEquals(Dialect.SPARK, second.getDialect());
        Assertions.assertEquals(2L, counterValue(MetricRepo.COUNTER_DIALECT_UNSUPPORTED, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void successfulConversionReturnsStatementsAndRecordsLabeledMetric() {
        List<StatementBase> converted = ImmutableList.of(Mockito.mock(StatementBase.class));
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        Mockito.when(converter.convert(Mockito.eq(SQL), Mockito.any(SessionVariable.class)))
                .thenReturn(Optional.of(converted));
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

        NereidsParser parser = parserWithNativeFallback(SQL);
        List<StatementBase> actual = parseSpark(parser, SQL, false);

        Assertions.assertSame(converted, actual);
        LongCounterMetric metric = MetricRepo.COUNTER_DIALECT_CONVERT_SUCCESS.getOrAdd(SPARK_LABEL);
        Assertions.assertEquals(1L, metric.getValue().longValue());
        Assertions.assertTrue(metric.getLabels().contains(new MetricLabel("dialect", SPARK_LABEL)));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void nullResultFromConverterIsConverterErrorCountedOnce() {
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        Mockito.when(converter.convert(Mockito.eq(SQL), Mockito.any(SessionVariable.class)))
                .thenReturn(null);
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

        NereidsParser parser = parserWithNativeFallback(SQL);
        DialectConverterErrorException actual = Assertions.assertThrowsExactly(
                DialectConverterErrorException.class, () -> parseSpark(parser, SQL, true));

        Assertions.assertEquals(Dialect.SPARK, actual.getDialect());
        Assertions.assertEquals(1L, counterValue(MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void jvmErrorIsNotSwallowedByEmbeddedConverter() {
        AssertionError fatal = new AssertionError("fatal jvm error");
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        Mockito.when(converter.convert(Mockito.anyString(), Mockito.any(SessionVariable.class)))
                .thenThrow(fatal);
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

        NereidsParser parser = parserWithNativeFallback(SQL);
        AssertionError actual = Assertions.assertThrowsExactly(
                AssertionError.class, () -> parseSpark(parser, SQL, false));

        Assertions.assertSame(fatal, actual);
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void sparkConverterInternalExceptionLogsWarnWithoutSql() {
        IllegalStateException cause = new IllegalStateException("internal parser bug");
        NereidsParser parser = parserWithNativeFallback(SQL);
        try (TestLogAppender appender = TestLogAppender.attach(EmbeddedDialectConverterPlugin.class, Level.WARN);
                MockedStatic<SparkDispatchClassifier> classifierMock =
                        Mockito.mockStatic(SparkDispatchClassifier.class)) {
            classifierMock.when(() -> SparkDispatchClassifier.classifyAndParse(SQL)).thenThrow(cause);

            DialectConverterErrorException actual = Assertions.assertThrowsExactly(
                    DialectConverterErrorException.class, () -> parseSpark(parser, SQL, true));

            Assertions.assertEquals(Dialect.SPARK, actual.getDialect());
            Assertions.assertSame(cause, actual.getCause());
            Assertions.assertTrue(appender.contains(Level.WARN, "unexpected error"));
            Assertions.assertTrue(appender.contains(Level.WARN, IllegalStateException.class.getName()));
            Assertions.assertFalse(appender.contains(Level.WARN, SQL));
        }
        Assertions.assertEquals(1L, counterValue(MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void dialectUnsupportedExceptionRejectsNullDialect() {
        NullPointerException error = Assertions.assertThrowsExactly(
                NullPointerException.class,
                () -> new DialectUnsupportedException(null, "feature", 1, 0));
        Assertions.assertEquals("dialect", error.getMessage());
    }

    @Test
    public void emptyResultFromConverterIsConverterErrorAndNeverFallsBack() {
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        Mockito.when(converter.convert(Mockito.eq(SQL), Mockito.any(SessionVariable.class)))
                .thenReturn(Optional.of(ImmutableList.of()));
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

        NereidsParser parser = parserWithNativeFallback(SQL);
        DialectConverterErrorException actual = Assertions.assertThrowsExactly(
                DialectConverterErrorException.class, () -> parseSpark(parser, SQL, true));

        Assertions.assertEquals(Dialect.SPARK, actual.getDialect());
        Assertions.assertEquals(1L, counterValue(MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR, SPARK_LABEL));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
    }

    @Test
    public void unexpectedSparkFailureIsAConverterErrorAndNeverFallsBack() {
        RuntimeException cause = new RuntimeException("unexpected parser failure");
        NereidsParser parser = parserWithNativeFallback(SQL);
        try (TestLogAppender appender = TestLogAppender.attach(EmbeddedDialectConverterPlugin.class, Level.WARN)) {
            SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
            Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
            Mockito.when(converter.convert(Mockito.anyString(), Mockito.any(SessionVariable.class)))
                    .thenThrow(cause);
            SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

            DialectConverterErrorException actual = Assertions.assertThrowsExactly(
                    DialectConverterErrorException.class, () -> parseSpark(parser, SQL, true));

            Assertions.assertEquals(Dialect.SPARK, actual.getDialect());
            Assertions.assertSame(cause, actual.getCause());
            Assertions.assertTrue(appender.contains(Level.WARN, "unexpected error"));
            Assertions.assertTrue(appender.contains(Level.WARN, RuntimeException.class.getName()));
            Assertions.assertFalse(appender.contains(Level.WARN, SQL));
        }
        Assertions.assertEquals(1L, counterValue(MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR, SPARK_LABEL));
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
                "WITH c AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c AS (SELECT 1) INSERT INTO t VALUES (1), (2)",
                "WITH c (a) AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c (a, b) AS (SELECT 1, 2) INSERT INTO t VALUES (1), (2)",
                "WITH c AS (SELECT 1) DELETE FROM t USING c WHERE t.id = c.id",
                "WITH c (a) AS (SELECT 1) UPDATE t SET a = c.a FROM c WHERE t.id = c.id",
                "WITH c AS (SELECT 1) INSERT INTO t WITH LABEL l1 VALUES (1)",
                "EXPLAIN VERBOSE INSERT INTO t VALUES (1)",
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
                "INSERT INTO db.user SELECT * FROM s",
                "INSERT OVERWRITE TABLE user SELECT * FROM s",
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
                "INSERT INTO t REPLACE WHERE a > 1 SELECT * FROM s",
                "EXPLAIN SELECT 1",
                "explain select a from t",
                "EXPLAIN EXTENDED SELECT a FROM t",
                "SELECT 1;",
                "SELECT 1;;",
                "SELECT ';'",
                "SELECT ') ; ('",
                "SELECT '/* not a comment */'",
                "SELECT '--x'",
                "SELECT 1 -- ; DROP",
                "SELECT 1 /* ; ( */"
        };
        for (String sql : queries) {
            NereidsParser parser = parserWithNativeFallback(sql);

            Assertions.assertThrowsExactly(DialectUnsupportedException.class,
                    () -> parseSpark(parser, sql, false), "should reach the Spark converter: " + sql);

            Mockito.verify(parser, Mockito.never()).parseSQL(sql);
        }
        Assertions.assertEquals(queries.length,
                counterValue(MetricRepo.COUNTER_DIALECT_UNSUPPORTED, SPARK_LABEL));
    }

    @Test
    public void malformedQueryShapedStatementsFailClosed() {
        String[] invalidQueries = {
                "SHOW TABLES /*",
                "SELECT 1; SELECT 2",
                "SELECT 1;; SELECT 2",
                "USE db; SELECT 1",
                "SET a=1; SET b=2; SELECT 1",
                "INSERT INTO t REPLACE WHERE a > 1",
                "INSERT INTO t SELECT a FROM s LIMIT 1, 2",
                "INSERT INTO t SELECT (1",
                "EXPLAIN INSERT INTO t SELECT (1",
                "EXPLAIN VERBOSE SELECT 1",
                "EXPLAIN PARSED PLAN SELECT 1",
                "EXPLAIN EXPLAIN SELECT (1",
                "EXPLAIN /* SELECT 1",
                "SHOW /*",
                "SELECT 1 /* unclosed",
                "WITH c (a) AS (SELECT 1"
        };
        for (String sql : invalidQueries) {
            NereidsParser parser = parserWithNativeFallback(sql);

            Assertions.assertThrowsExactly(DialectInvalidSyntaxException.class,
                    () -> parseSpark(parser, sql, false), "should fail in the Spark converter: " + sql);

            Mockito.verify(parser, Mockito.never()).parseSQL(sql);
        }
        Assertions.assertEquals(invalidQueries.length,
                counterValue(MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX, SPARK_LABEL));
    }

    @Test
    public void sqlRewritePluginDeclaringHandlesViaSqlRewriteSkipsEmbeddedOnReparse() {
        DialectConverterPlugin rewritePlugin = new SqlRewriteSparkPlugin();
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

        NereidsParser parser = parserWithNativeFallback(SQL);
        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK,
                ImmutableList.of(rewritePlugin, httpPlugin, embeddedPlugin));

        Assertions.assertSame(nativeStatements, statements);
        Mockito.verifyNoInteractions(converter);
        Mockito.verify(parser).parseSQL(SQL);
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_UNSUPPORTED, SPARK_LABEL));
    }

    @Test
    public void blankOrCommaOnlyHttpServiceUrlIsTreatedAsUnconfigured() {
        SessionVariable session = new SessionVariable();
        session.setSqlDialect(SPARK_LABEL);
        for (String blankUrl : new String[] {"", "   ", ",", " , , "}) {
            GlobalVariable.sqlConverterServiceUrl = blankUrl;
            Assertions.assertFalse(httpPlugin.handlesViaSqlRewrite(session), "url='" + blankUrl + "'");
            Assertions.assertNull(httpPlugin.convertSql(SQL, session), "url='" + blankUrl + "'");

            NereidsParser parser = parserWithNativeFallback(SQL);
            Assertions.assertThrowsExactly(DialectUnsupportedException.class,
                    () -> parseSpark(parser, SQL, false), "url='" + blankUrl + "'");
            Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
        }
    }

    @Test
    public void installedSparkPluginTakesPrecedenceWhenHttpUrlIsEmpty() {
        List<StatementBase> converted = ImmutableList.of(Mockito.mock(StatementBase.class));
        DialectConverterPlugin customPlugin = resultPlugin(converted);
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);

        NereidsParser parser = parserWithNativeFallback(SQL);
        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK,
                ImmutableList.of(customPlugin, httpPlugin, embeddedPlugin));

        Assertions.assertSame(converted, statements);
        Mockito.verify(customPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verifyNoInteractions(converter);
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_UNSUPPORTED, SPARK_LABEL));
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE, SPARK_LABEL));
    }

    @Test
    public void pluginMgrOrdersCustomPluginBeforeHttpBeforeEmbedded() {
        PluginMgr pluginMgr = new PluginMgr();
        CustomSparkPlugin customPlugin = new CustomSparkPlugin();
        pluginMgr.registerBuiltinPlugin(embeddedPlugin.getPluginInfo(), embeddedPlugin);
        pluginMgr.registerBuiltinPlugin(httpPlugin.getPluginInfo(), httpPlugin);
        pluginMgr.registerBuiltinPlugin(
                new PluginInfo("zCustomSparkPlugin", PluginType.DIALECT, "test"), customPlugin);

        List<DialectConverterPlugin> ordered = pluginMgr.getActiveDialectPluginList(Dialect.SPARK);
        Assertions.assertEquals(3, ordered.size());
        Assertions.assertSame(customPlugin, ordered.get(0));
        Assertions.assertSame(httpPlugin, ordered.get(1));
        Assertions.assertSame(embeddedPlugin, ordered.get(2));
    }

    @Test
    public void configuredHttpServiceKeepsSparkPluginFirstBehavior() {
        GlobalVariable.sqlConverterServiceUrl = "http://127.0.0.1:5001";
        List<StatementBase> converted = ImmutableList.of(Mockito.mock(StatementBase.class));
        DialectConverterPlugin plugin = resultPlugin(converted);
        NereidsParser parser = parserWithNativeFallback(SQL);

        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);
        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK,
                ImmutableList.of(plugin, httpPlugin, embeddedPlugin));

        Assertions.assertSame(converted, statements);
        Mockito.verifyNoInteractions(converter);
        Mockito.verify(plugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_UNSUPPORTED, SPARK_LABEL));
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE, SPARK_LABEL));
    }

    @Test
    public void configuredHttpServiceKeepsNativeFallbackWhenPluginsFail() {
        GlobalVariable.sqlConverterServiceUrl = "http://127.0.0.1:5001";
        DialectConverterPlugin throwingPlugin = throwingPlugin(new RuntimeException("http failure"));
        DialectConverterPlugin nullPlugin = resultPlugin(null);
        SqlDialectConverter converter = Mockito.mock(SqlDialectConverter.class);
        Mockito.when(converter.getDialect()).thenReturn(Dialect.SPARK);
        SqlDialectConverterRegistry.registerForTest(Dialect.SPARK, converter);
        NereidsParser parser = parserWithNativeFallback(SQL);

        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK,
                ImmutableList.of(throwingPlugin, nullPlugin, httpPlugin, embeddedPlugin));

        Assertions.assertSame(nativeStatements, statements);
        Mockito.verify(throwingPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(nullPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verifyNoInteractions(converter);
        Mockito.verify(parser).parseSQL(SQL);
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_UNSUPPORTED, SPARK_LABEL));
    }

    @Test
    public void throwingHandlesViaSqlRewriteContinuesToNextPluginAndFallback() {
        DialectConverterPlugin brokenRewritePlugin = Mockito.mock(DialectConverterPlugin.class);
        Mockito.when(brokenRewritePlugin.handlesViaSqlRewrite(Mockito.any(SessionVariable.class)))
                .thenThrow(new RuntimeException("handlesViaSqlRewrite failure"));
        List<StatementBase> converted = ImmutableList.of(Mockito.mock(StatementBase.class));
        DialectConverterPlugin fallbackPlugin = resultPlugin(converted);
        NereidsParser parser = parserWithNativeFallback(SQL);

        List<StatementBase> statements = parseWithPlugins(parser, Dialect.SPARK,
                ImmutableList.of(brokenRewritePlugin, fallbackPlugin, httpPlugin, embeddedPlugin));

        Assertions.assertSame(converted, statements);
        Mockito.verify(fallbackPlugin).parseSqlWithDialect(Mockito.eq(SQL), Mockito.any(SessionVariable.class));
        Mockito.verify(parser, Mockito.never()).parseSQL(SQL);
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
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE, SPARK_LABEL));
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
                counterValue(MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE, SPARK_LABEL));
        Assertions.assertEquals(0L, counterValue(MetricRepo.COUNTER_DIALECT_CONVERT_SUCCESS, SPARK_LABEL));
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

    private List<StatementBase> parseSpark(NereidsParser parser, String sql, boolean retryOriginSql) {
        return parseWithPlugins(parser, Dialect.SPARK, sql, retryOriginSql,
                ImmutableList.of(httpPlugin, embeddedPlugin));
    }

    private static List<StatementBase> parseWithPlugins(NereidsParser parser, Dialect dialect,
            List<DialectConverterPlugin> plugins) {
        return parseWithPlugins(parser, dialect, SQL, false, plugins);
    }

    private static List<StatementBase> parseWithPlugins(NereidsParser parser, Dialect dialect, String sql,
            boolean retryOriginSql, List<DialectConverterPlugin> plugins) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlDialect(dialect.getDialectName());
        sessionVariable.retryOriginSqlOnConvertFail = retryOriginSql;

        Env env = Mockito.mock(Env.class);
        PluginMgr pluginMgr = Mockito.mock(PluginMgr.class);
        Mockito.when(env.getPluginMgr()).thenReturn(pluginMgr);
        Mockito.when(pluginMgr.getActiveDialectPluginList(dialect)).thenReturn(plugins);

        try (MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            return parser.parseSQL(sql, sessionVariable);
        }
    }

    private static AutoMappedMetric<LongCounterMetric> newLabeledCounter(String name) {
        return new AutoMappedMetric<>(dialect -> {
            LongCounterMetric counter = new LongCounterMetric(name, MetricUnit.REQUESTS, "test counter");
            counter.addLabel(new MetricLabel("dialect", dialect));
            return counter;
        });
    }

    private static long counterValue(AutoMappedMetric<LongCounterMetric> metric, String dialect) {
        LongCounterMetric counter = metric.getMetrics().get(dialect);
        return counter == null ? 0L : counter.getValue();
    }

    private static final class CustomSparkPlugin extends Plugin implements DialectConverterPlugin {
        @Override
        public ImmutableSet<Dialect> acceptDialects() {
            return ImmutableSet.of(Dialect.SPARK);
        }

        @Override
        public List<StatementBase> parseSqlWithDialect(String sql, SessionVariable sessionVariable) {
            return null;
        }
    }

    private static final class SqlRewriteSparkPlugin extends Plugin implements DialectConverterPlugin {
        @Override
        public ImmutableSet<Dialect> acceptDialects() {
            return ImmutableSet.of(Dialect.SPARK);
        }

        @Override
        public boolean handlesViaSqlRewrite(SessionVariable sessionVariable) {
            return true;
        }

        @Override
        public List<StatementBase> parseSqlWithDialect(String sql, SessionVariable sessionVariable) {
            return null;
        }
    }
}
