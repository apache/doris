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

import org.apache.doris.nereids.parser.spark.SparkDispatchClassifier.SparkDispatch;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Direct token-level tests for the Spark query/native routing boundary. */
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
                "INSERT INTO t (a) SELECT a FROM s",
                "INSERT INTO t WITH c AS (SELECT 1) SELECT * FROM c",
                "INSERT OVERWRITE TABLE t SELECT * FROM s",
                "EXPLAIN SELECT 1",
                "EXPLAIN EXTENDED SELECT a FROM t",
                "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
                // VALUES is a Spark query primary; with a column list the row-group scan must
                // still run so a trailing set operation fails closed instead of running natively.
                "INSERT INTO t (a) VALUES (1) UNION SELECT 2",
                "INSERT INTO t (a, b) VALUES (1), (2) UNION SELECT 3",
                "INSERT OVERWRITE TABLE t (a) VALUES (1) UNION SELECT 2",
                "WITH c AS (SELECT 1) INSERT INTO t (a) VALUES (1) UNION SELECT 2",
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
                "SET GLOBAL sql_dialect='doris'",
                "CREATE TABLE t (a INT)",
                "CREATE TABLE t AS SELECT 1",
                "USE db",
                "DELETE FROM t WHERE a=1",
                "UPDATE t SET a=1",
                "EXPLAIN",
                "EXPLAIN INSERT INTO t VALUES (1)",
                "INSERT INTO t VALUES (1)",
                "INSERT INTO t VALUES (1), (2)",
                "INSERT INTO t PARTITION (p=1) VALUES (1), (2)",
                "INSERT INTO t (a) VALUES (1)",
                "INSERT OVERWRITE TABLE t VALUES (1)",
                "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/t' SELECT * FROM s",
                "INSERT INTO t REPLACE WHERE a > 1",
                "WITH c AS (SELECT 1) INSERT INTO t VALUES (1)",
                // CTE with a column-alias list: the first paren group is the alias list, the
                // second is the body, and the follower INSERT ... VALUES stays native.
                "WITH c (a) AS (SELECT 1) INSERT INTO t VALUES (1)",
                "WITH c (a, b) AS (SELECT 1, 2) INSERT INTO t VALUES (1), (2)",
                // The simple column-list INSERT VALUES forms stay native (no set operation).
                "INSERT INTO t (a) VALUES (1)",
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
                SparkDispatchClassifier.classify("USE db; INSERT INTO t VALUES (1); SHOW TABLES"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SHOW TABLES;;"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SHOW TABLES; "));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("USE db; SELECT 1"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("SET a=1; SET b=2; SELECT 1"));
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
                SparkDispatchClassifier.classify("WITH c AS (SELECT 1"));
        Assertions.assertEquals(SparkDispatch.SPARK_QUERY,
                SparkDispatchClassifier.classify("WITH c (a) AS (SELECT 1"));
        Assertions.assertEquals(SparkDispatch.NATIVE,
                SparkDispatchClassifier.classify("SETTINGS foo"));
    }
}
