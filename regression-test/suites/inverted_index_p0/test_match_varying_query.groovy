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

suite("test_match_varying_query") {
    sql "DROP TABLE IF EXISTS test_match_varying_query"
    sql """
        CREATE TABLE test_match_varying_query (
            id INT NOT NULL,
            txt STRING NULL,
            plain STRING NULL,
            q STRING NULL,
            INDEX idx_txt (txt) USING INVERTED PROPERTIES("parser" = "english")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO test_match_varying_query VALUES
            (1, 'apple', 'apple', 'apple'), (2, 'banana', 'banana', 'banana'),
            (3, 'apple', 'apple', 'banana'), (4, NULL, NULL, 'apple')
    """
    sql "sync"

    // One MATCH analyzes one query text per batch, so a text that varies by row is refused.
    for (def query : [
            "SELECT id, txt MATCH q FROM test_match_varying_query ORDER BY id",
            "SELECT id, plain MATCH q FROM test_match_varying_query ORDER BY id",
            "SELECT id, IF(txt MATCH_PHRASE q, 1, 0) FROM test_match_varying_query ORDER BY id",
            "SELECT id, MAX(IF(txt MATCH_ALL q, 1, 0)) FROM test_match_varying_query GROUP BY id",
            """SELECT id FROM (SELECT * FROM test_match_varying_query ORDER BY id LIMIT 3) t
               WHERE txt MATCH_REGEXP q OR id = 100 ORDER BY id""",
            """SELECT a.id FROM test_match_varying_query a JOIN test_match_varying_query b
               ON a.id = b.id AND (a.txt MATCH b.q OR a.id = 100) ORDER BY a.id"""]) {
        test {
            sql query
            exception "MATCH requires a constant query"
        }
    }

    // Every load evaluates these definitions, so they are refused when they are created.
    test {
        sql """
            CREATE MATERIALIZED VIEW mv_match_varying_query AS
            SELECT id AS mv_id, IF(txt MATCH q, 1, 0) AS mv_hit FROM test_match_varying_query
        """
        exception "MATCH requires a constant query"
    }
    sql "DROP TABLE IF EXISTS test_match_varying_query_generated"
    test {
        sql """
            CREATE TABLE test_match_varying_query_generated (
                id INT, txt STRING, q STRING, hit BOOLEAN AS (txt MATCH q)
            ) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_allocation" = "tag.location.default: 1")
        """
        exception "MATCH requires a constant query"
    }

    sql "DROP VIEW IF EXISTS test_match_varying_query_view"
    test {
        sql """
            CREATE VIEW IF NOT EXISTS test_match_varying_query_view AS
            SELECT id, IF(txt MATCH q, 1, 0) AS hit FROM test_match_varying_query
        """
        exception "MATCH requires a constant query"
    }

    order_qt_literal "SELECT id, txt MATCH 'apple', plain MATCH 'apple' FROM test_match_varying_query"
    order_qt_constant_expression """
        SELECT id, IF(txt MATCH CONCAT('app', 'le'), 1, 0) FROM test_match_varying_query
    """
    order_qt_constant_alias """
        SELECT id, IF(txt MATCH text, 1, 0)
        FROM (SELECT id, txt, 'banana' AS text FROM test_match_varying_query) t
    """
    // BE computes this text for every row, and it is the same in each.
    order_qt_constant_column """
        SELECT id, plain MATCH CONCAT('apple', CAST(MAP_SIZE({'k': 1}) AS STRING)),
               plain MATCH ARRAY_JOIN(ARRAY_MAP(x -> LOWER(x), ['APPLE']), ' ')
        FROM test_match_varying_query
    """
    order_qt_null_query "SELECT id, txt MATCH NULL FROM test_match_varying_query"
    order_qt_filter "SELECT id FROM test_match_varying_query WHERE txt MATCH 'banana' OR id = 4"

    // A branch that is never taken does not make the query vary. Loads evaluate the stored definition.
    sql """
        CREATE TABLE test_match_varying_query_generated (
            id INT, txt STRING, q STRING, hit BOOLEAN AS (txt MATCH IF(FALSE, q, 'apple'))
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    create_sync_mv(context.dbName, "test_match_varying_query_generated", "mv_match_constant_query", """
        SELECT id AS mv_id, IF(txt MATCH IF(FALSE, q, 'banana'), 1, 0) AS mv_hit
        FROM test_match_varying_query_generated""")
    sql """
        INSERT INTO test_match_varying_query_generated (id, txt, q) VALUES
            (1, 'apple', 'apple'), (2, 'banana', 'banana'), (3, 'apple', 'banana')
    """
    streamLoad {
        table "test_match_varying_query_generated"
        set 'column_separator', ','
        set 'columns', 'id, txt, q'
        inputText "4,apple,apple\n5,banana,banana\n6,apple,banana\n"
        time 10000
    }
    sql "sync"
    order_qt_generated "SELECT id, hit FROM test_match_varying_query_generated"
    order_qt_mv "SELECT * FROM test_match_varying_query_generated INDEX mv_match_constant_query"

    // IF NOT EXISTS keeps an existing object, so the new definition is not checked.
    sql """
        CREATE VIEW test_match_varying_query_view AS
        SELECT id, IF(txt MATCH 'banana', 1, 0) AS hit FROM test_match_varying_query
    """
    sql """
        CREATE VIEW IF NOT EXISTS test_match_varying_query_view AS
        SELECT id, IF(txt MATCH q, 1, 0) AS hit FROM test_match_varying_query
    """
    order_qt_view "SELECT * FROM test_match_varying_query_view"
    sql """
        CREATE MATERIALIZED VIEW IF NOT EXISTS mv_match_constant_query AS
        SELECT id AS mv_id, IF(txt MATCH q, 1, 0) AS mv_hit FROM test_match_varying_query_generated
    """
    sql """
        CREATE TABLE IF NOT EXISTS test_match_varying_query_generated (
            id INT, txt STRING, q STRING, hit BOOLEAN AS (txt MATCH q)
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
}
