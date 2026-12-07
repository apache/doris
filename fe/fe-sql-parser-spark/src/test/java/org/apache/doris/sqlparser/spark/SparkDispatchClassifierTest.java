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

package org.apache.doris.sqlparser.spark;

import org.apache.doris.sqlparser.spark.SparkDispatchClassifier.Classification;
import org.apache.doris.sqlparser.spark.SparkDispatchClassifier.SparkDispatch;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Parse-tree-first tests for the Spark query/native routing boundary. */
public class SparkDispatchClassifierTest {
    @Test
    public void queriesRouteToSpark() {
        String[] queries = {
                "SELECT 1",
                "FROM t SELECT a",
                "TABLE t",
                "VALUES (1),(2)",
                "(SELECT 1) UNION (SELECT 2)",
                "WITH c AS (SELECT 1) SELECT * FROM c",
                "WITH c (a) AS (SELECT 1) SELECT * FROM c",
                "INSERT INTO t SELECT * FROM s",
                "INSERT INTO db.user SELECT * FROM s",
                "INSERT INTO user SELECT * FROM s",
                "INSERT OVERWRITE TABLE user SELECT * FROM s",
                "INSERT OVERWRITE db.user SELECT * FROM s",
                "INSERT INTO catalog.db.user (a, user) SELECT a, b FROM s",
                "WITH c AS (SELECT 1) INSERT INTO db.user SELECT * FROM c",
                "EXPLAIN INSERT INTO db.user SELECT * FROM s",
                "FROM s INSERT INTO db.user SELECT *",
                "INSERT INTO t (a) SELECT a FROM s",
                "INSERT INTO t WITH c AS (SELECT 1) SELECT * FROM c",
                "INSERT OVERWRITE TABLE t SELECT * FROM s",
                "EXPLAIN SELECT 1",
                "EXPLAIN EXTENDED SELECT a FROM t",
                "EXPLAIN VERBOSE SELECT 1",
                "EXPLAIN TREE SELECT a FROM t",
                "EXPLAIN GRAPH SELECT 1",
                "EXPLAIN PARSED PLAN SELECT 1",
                "EXPLAIN ANALYZED PLAN PROCESS SELECT 1",
                "EXPLAIN ALL PLAN INSERT INTO t SELECT * FROM s",
                "EXPLAIN VERBOSE WITH c AS (SELECT 1) SELECT * FROM c",
                "EXPLAIN EXPLAIN SELECT (1",
                "EXPLAIN EXPLAIN INSERT INTO t SELECT (1",
                "EXPLAIN VERBOSE EXPLAIN SELECT 1",
                "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
                // VALUES is a Spark query primary; trailing set operations, query organization,
                // table aliases, and nested subqueries must all route to Spark.
                "INSERT INTO t (a) VALUES (1) UNION SELECT 2",
                "INSERT INTO t (a, b) VALUES (1), (2) UNION SELECT 3",
                "INSERT OVERWRITE TABLE t (a) VALUES (1) UNION SELECT 2",
                "WITH c AS (SELECT 1) INSERT INTO t (a) VALUES (1) UNION SELECT 2",
                "INSERT INTO t VALUES (1) ORDER BY 1",
                "INSERT INTO t VALUES (1) LIMIT 1",
                "INSERT INTO t VALUES (1) AS v(a)",
                "INSERT INTO t VALUES ((SELECT 1))",
                "INSERT INTO t REPLACE WHERE a > 1",
                "INSERT INTO t REPLACE WHERE a > 1 SELECT * FROM s",
                // Doris-valid / malformed Spark INSERT queries must fail closed instead of
                // silently falling back to Doris semantics when Spark parsing fails.
                "INSERT INTO t SELECT a FROM s LIMIT 1, 2",
                "INSERT INTO t SELECT (1",
                "EXPLAIN INSERT INTO t SELECT (1",
                "INSERT INTO t WITH LABEL l1 SELECT * FROM s",
                "INSERT INTO t WITH LABEL l1 VALUES (1) UNION SELECT 2",
                "INSERT INTO t WITH LABEL l1 VALUES ((SELECT 1))",
                "INSERT INTO t WITH LABEL l1 VALUES ((VALUES (1)))",
                "INSERT INTO t WITH LABEL l1 VALUES ((WITH c AS (SELECT 1) SELECT * FROM c))",
                "INSERT INTO t WITH LABEL VALUES (1)",
                "WITH c AS (SELECT 1) INSERT INTO t WITH LABEL l1 SELECT * FROM c",
                "WITH c AS (SELECT 1) INSERT INTO t WITH LABEL l1 VALUES ((SELECT 1))",
                "WITH c AS (SELECT 1), DELETE FROM t",
                "SELECT 1; SHOW TABLES",
        };
        for (String sql : queries) {
            Assertions.assertEquals(SparkDispatch.SPARK_QUERY, SparkDispatchClassifier.classify(sql), sql);
        }
    }

    @Test
    public void nativeStatementsRouteNatively() {
        String[] nativeStmts = {
                "SHOW TABLES",
                "SHOW BACKENDS",
                "SET GLOBAL sql_dialect='doris'",
                "CREATE TABLE t (a INT)",
                "CREATE TABLE t (a INT) DISTRIBUTED BY HASH(a) BUCKETS 4",
                "CREATE TABLE t AS SELECT 1",
                "USE db",
                "DELETE FROM t WHERE a=1",
                "UPDATE t SET a=1",
                "EXPLAIN",
                "EXPLAIN INSERT INTO t VALUES (1)",
                "INSERT INTO t VALUES (1)",
                "INSERT INTO db.user VALUES (1)",
                "INSERT INTO t VALUES (1), (2)",
                "INSERT INTO t PARTITION (p=1) VALUES (1), (2)",
                "INSERT INTO t (a) VALUES (1)",
                "INSERT INTO t (select) VALUES (1)",
                "INSERT INTO t WITH LABEL l1 VALUES (1)",
                "INSERT INTO t WITH LABEL select VALUES (1)",
                "INSERT INTO t WITH LABEL values VALUES (1)",
                "INSERT INTO t WITH LABEL l1 VALUES (map('k', 'v'))",
                "INSERT INTO db.select WITH LABEL l1 VALUES (1), (2)",
                "EXPLAIN INSERT INTO t WITH LABEL l1 VALUES (1)",
                "EXPLAIN VERBOSE INSERT INTO t VALUES (1)",
                "EXPLAIN TREE INSERT INTO t WITH LABEL l1 VALUES (1)",
                "EXPLAIN GRAPH DELETE FROM t WHERE a = 1",
                "EXPLAIN VERBOSE WITH c AS (SELECT 1) DELETE FROM t USING c WHERE t.id = c.id",
                "WITH c AS (SELECT 1) DELETE FROM t USING c WHERE t.id = c.id",
                "WITH c (a) AS (SELECT 1) UPDATE t SET a = c.a FROM c WHERE t.id = c.id",
                "WITH c AS (SELECT 1) INSERT INTO t WITH LABEL l1 VALUES (1)",
                "INSERT OVERWRITE TABLE t VALUES (1)",
                "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/t' SELECT * FROM s",
                "WITH c AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c (a) AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c (a, b) AS (SELECT 1, 2) INSERT INTO t VALUES (1), (2)",
                "INSERT INTO t (a) VALUES (1);",
                "INSERT INTO t (a, b) VALUES (1), (2)",
                "WITH c (a) AS (SELECT 1) INSERT INTO t (a) VALUES (1)",
                "SELECT @@session.auto_increment_increment",
                "SELECT @uservar",
                null,
                "",
        };
        for (String sql : nativeStmts) {
            Assertions.assertEquals(SparkDispatch.NATIVE, SparkDispatchClassifier.classify(sql),
                    String.valueOf(sql));
        }
    }

    @Test
    public void multiStatementBatchesFollowTheirSegments() {
        // All-native batches execute natively; any query segment routes the batch to Spark.
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SET a=1; SET b=2"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SET a='😀'; SHOW TABLES"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("USE db; INSERT INTO t VALUES (1); SHOW TABLES"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SHOW TABLES;;"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SHOW TABLES; "));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("USE db; SELECT 1"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SET a=1; SET b=2; SELECT 1"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SELECT 1; SELECT @@session.auto_increment_increment"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SELECT '😀'; SELECT 2"));
        // Semicolons inside strings or comments are not statement separators.
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SELECT 'a;b'; SELECT 2"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SHOW TABLES /* ; */"));
    }

    @Test
    public void malformedInputFailsClosedExceptMySqlSigils() {
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SELECT 1 /* unclosed"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SELECT @uservar /* unclosed"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("WITH c AS (SELECT 1"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("WITH c (a) AS (SELECT 1"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SETTINGS foo"));
    }

    @Test
    public void classifyAndParseRetainsParseTreeOrSyntaxError() {
        Classification parsed = SparkDispatchClassifier.classifyAndParse("INSERT INTO db.user SELECT * FROM s");
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY, parsed.getDispatch());
        Assertions.assertTrue(parsed.getStatement().isPresent());
        Assertions.assertFalse(parsed.getSyntaxError().isPresent());

        Classification syntaxError = SparkDispatchClassifier.classifyAndParse("SELECT (1");
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY, syntaxError.getDispatch());
        Assertions.assertFalse(syntaxError.getStatement().isPresent());
        Assertions.assertTrue(syntaxError.getSyntaxError().isPresent());
        Assertions.assertEquals(1, syntaxError.getSyntaxError().get().getLine());
        Assertions.assertEquals(9, syntaxError.getSyntaxError().get().getColumn());

        Classification multiStmt = SparkDispatchClassifier.classifyAndParse("SET a=1; SET b=2; SELECT 1");
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY, multiStmt.getDispatch());
        Assertions.assertFalse(multiStmt.getStatement().isPresent());
        Assertions.assertTrue(multiStmt.getSyntaxError().isPresent());

        Classification replaceWhere =
                SparkDispatchClassifier.classifyAndParse("INSERT INTO t REPLACE WHERE a > 1 SELECT * FROM s");
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY, replaceWhere.getDispatch());
        Assertions.assertTrue(replaceWhere.getStatement().isPresent());
        Assertions.assertFalse(replaceWhere.getSyntaxError().isPresent());

        Classification dorisLimitInsert =
                SparkDispatchClassifier.classifyAndParse("INSERT INTO t SELECT a FROM s LIMIT 1, 2");
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY, dorisLimitInsert.getDispatch());
        Assertions.assertFalse(dorisLimitInsert.getStatement().isPresent());
        Assertions.assertTrue(dorisLimitInsert.getSyntaxError().isPresent());

        Classification nativeRoute = SparkDispatchClassifier.classifyAndParse("SHOW TABLES");
        Assertions.assertEquals(SparkDispatch.NATIVE, nativeRoute.getDispatch());
        Assertions.assertFalse(nativeRoute.getStatement().isPresent());
        Assertions.assertFalse(nativeRoute.getSyntaxError().isPresent());
    }
}
