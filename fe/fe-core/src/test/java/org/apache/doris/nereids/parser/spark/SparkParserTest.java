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

package org.apache.doris.nereids.parser.spark;

import org.apache.doris.nereids.parser.spark.parser.SqlBaseLexer;
import org.apache.doris.nereids.parser.spark.parser.SqlBaseParser;

import org.antlr.v4.runtime.Token;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Parser-foundation tests for the Spark 3.4.3 SQL grammar facade.
 */
public class SparkParserTest {
    private static final List<String> VALID_SQL = Arrays.asList(
            "SELECT 1",
            "SELECT a, b FROM t WHERE a > 1 ORDER BY b LIMIT 10",
            "SELECT `weird col`, count(*) FROM db.t GROUP BY 1",
            "SELECT * FROM t LATERAL VIEW explode(arr) v AS x",
            "SELECT * FROM t TABLESAMPLE (10 PERCENT)");

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT 1",
            "SELECT a, b FROM t WHERE a > 1 ORDER BY b LIMIT 10",
            "SELECT `weird col`, count(*) FROM db.t GROUP BY 1",
            "SELECT * FROM t LATERAL VIEW explode(arr) v AS x",
            "SELECT * FROM t TABLESAMPLE (10 PERCENT)"
    })
    public void testRepresentativeSparkQueryParses(String sql) {
        // Given a representative Spark SQL statement

        // When
        SqlBaseParser.SingleStatementContext statement = SparkParser.parse(sql);

        // Then
        Assertions.assertNotNull(statement);
        Assertions.assertNotNull(statement.EOF());
        Assertions.assertEquals(Token.EOF, statement.EOF().getSymbol().getType());
    }

    @Test
    public void testKeywordsAreCaseInsensitive() {
        // Given
        String sql = "sElEcT 1 FROM t";

        // When
        SqlBaseParser.SingleStatementContext statement = SparkParser.parse(sql);

        // Then
        Assertions.assertEquals(Token.EOF, statement.EOF().getSymbol().getType());
    }

    @Test
    public void testIdentifierTextPreservesOriginalCase() {
        // Given
        String sql = "SELECT MyCol FROM T";

        // When
        SqlBaseParser.SingleStatementContext statement = SparkParser.parse(sql);

        // Then
        Assertions.assertEquals("SELECTMyColFROMT<EOF>", statement.getText());
    }

    @Test
    public void testMalformedSelectReportsFirstTokenLocation() {
        // Given
        String sql = "SELECT FROM";

        // When
        SparkSyntaxException error = Assertions.assertThrows(
                SparkSyntaxException.class, () -> SparkParser.parse(sql));

        // Then
        Assertions.assertEquals(1, error.getLine());
        Assertions.assertEquals(7, error.getColumn());
    }

    @Test
    public void testIncompleteFromIsAnImplicitAlias() {
        // Given
        String sql = "SELECT a\nFROM";

        // When
        SqlBaseParser.SingleStatementContext statement = SparkParser.parse(sql);
        SqlBaseParser.QueryContext query = (SqlBaseParser.QueryContext) statement.statement().getChild(0);
        SqlBaseParser.QueryTermDefaultContext queryTerm =
                (SqlBaseParser.QueryTermDefaultContext) query.queryTerm();
        SqlBaseParser.QueryPrimaryDefaultContext queryPrimary =
                (SqlBaseParser.QueryPrimaryDefaultContext) queryTerm.queryPrimary();
        SqlBaseParser.RegularQuerySpecificationContext querySpecification =
                (SqlBaseParser.RegularQuerySpecificationContext) queryPrimary.querySpecification();
        SqlBaseParser.NamedExpressionContext expression =
                querySpecification.selectClause().namedExpressionSeq().namedExpression(0);

        // Then
        Assertions.assertNull(querySpecification.fromClause());
        Assertions.assertEquals(SqlBaseLexer.FROM, expression.name.getStart().getType());
    }

    @Test
    public void testUnclosedCommentReportsItsStartLocation() {
        // Given
        String sql = "SELECT 1\nFROM t\n/* unclosed";

        // When
        SparkSyntaxException error = Assertions.assertThrows(
                SparkSyntaxException.class, () -> SparkParser.parse(sql));

        // Then
        Assertions.assertEquals(3, error.getLine());
        Assertions.assertEquals(0, error.getColumn());
    }

    @Test
    public void testConcurrentParsingUsesIndependentParserState() throws Exception {
        // Given
        int threadCount = 8;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        for (int thread = 0; thread < threadCount; thread++) {
            results.add(executor.submit(() -> {
                start.await();
                for (String sql : VALID_SQL) {
                    Assertions.assertNotNull(SparkParser.parse(sql));
                }
                return true;
            }));
        }

        // When
        start.countDown();

        // Then
        try {
            for (Future<Boolean> result : results) {
                Assertions.assertTrue(result.get(10, TimeUnit.SECONDS));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testMultipleStatementsAreRejected() {
        // Given
        String sql = "SELECT 1; SELECT 2";

        // When / Then
        Assertions.assertThrows(SparkSyntaxException.class, () -> SparkParser.parse(sql));
    }

    @Test
    public void testLongInListParsesWithinSmokeTimeout() {
        // Given
        StringBuilder sql = new StringBuilder("SELECT 1 WHERE 1 IN (");
        for (int value = 0; value < 500; value++) {
            if (value > 0) {
                sql.append(',');
            }
            sql.append(value);
        }
        sql.append(')');

        // When / Then
        Assertions.assertTimeout(Duration.ofSeconds(5),
                () -> Assertions.assertNotNull(SparkParser.parse(sql.toString())));
    }
}
