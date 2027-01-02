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

// With enable_mor_value_predicate_pushdown_tables, a value predicate filters each rowset of a merge-on-read table
// before the merge. A row whose latest version does not match then comes back in an older version that does. The same
// query thus has another result with and without the variable, and no cache may serve the result of one setting to the
// other.
suite("mor_value_predicate_pushdown_cache") {
    sql "DROP TABLE IF EXISTS mor_value_predicate_pushdown_cache"
    sql """
        CREATE TABLE mor_value_predicate_pushdown_cache (
            k1 INT,
            v1 INT,
            v2 VARCHAR(100)
        ) UNIQUE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "false",
            "disable_auto_compaction" = "true"
        )
    """
    sql "INSERT INTO mor_value_predicate_pushdown_cache VALUES (1, 100, 'old'), (2, 200, 'keep'), (3, 300, 'keep')"
    // No row here has v1 = 100, but the zone map [50, 500] cannot rule it out, so the predicate is checked row by row.
    sql "INSERT INTO mor_value_predicate_pushdown_cache VALUES (1, 500, 'new'), (4, 50, 'other')"

    def useOnly = { String cache ->
        for (String variable : ["enable_sql_cache", "enable_query_cache", "enable_condition_cache"]) {
            sql "set ${variable} = ${variable == cache}"
        }
    }
    def pushdownOff = { sql "set enable_mor_value_predicate_pushdown_tables = ''" }
    def pushdownOn = { sql "set enable_mor_value_predicate_pushdown_tables = '*'" }
    def assertCached = { String query ->
        explain {
            sql "physical plan ${query}"
            contains "PhysicalSqlCache"
        }
    }
    def assertNotCached = { String query ->
        explain {
            sql "physical plan ${query}"
            notContains "PhysicalSqlCache"
        }
    }

    // Every query below fills a cache with one setting and is then run with the other. Each pair has a query of its own,
    // so that it finds only what its first run has left.
    withGlobalLock("cache_last_version_interval_second") {
        // Cache results at once, and have room for them next to those of suites that run at the same time.
        setFeConfigTemporary([cache_last_version_interval_second: 0, sql_cache_manage_num: 10000]) {
            useOnly("enable_sql_cache")
            def sqlCacheOffFirst = "SELECT k1, v1, v2 FROM mor_value_predicate_pushdown_cache WHERE v1 = 100"
            pushdownOff()
            order_qt_sql_cache_off_first_off sqlCacheOffFirst
            assertCached(sqlCacheOffFirst)
            pushdownOn()
            assertNotCached(sqlCacheOffFirst)
            order_qt_sql_cache_off_first_on sqlCacheOffFirst

            def sqlCacheOnFirst = "SELECT v2, v1, k1 FROM mor_value_predicate_pushdown_cache WHERE v1 = 100"
            order_qt_sql_cache_on_first_on sqlCacheOnFirst
            assertCached(sqlCacheOnFirst)
            pushdownOff()
            assertNotCached(sqlCacheOnFirst)
            order_qt_sql_cache_on_first_off sqlCacheOnFirst
        }
    }

    useOnly("enable_query_cache")
    def queryCacheOffFirst = "SELECT v1, COUNT(*) FROM mor_value_predicate_pushdown_cache WHERE v1 = 100 GROUP BY v1"
    pushdownOff()
    order_qt_query_cache_off_first_off queryCacheOffFirst
    pushdownOn()
    order_qt_query_cache_off_first_on queryCacheOffFirst

    def queryCacheOnFirst = "SELECT v1, MAX(v2) FROM mor_value_predicate_pushdown_cache WHERE v1 = 100 GROUP BY v1"
    order_qt_query_cache_on_first_on queryCacheOnFirst
    pushdownOff()
    order_qt_query_cache_on_first_off queryCacheOnFirst

    // The condition cache of a BE is shared by all sessions. With the pushdown, it remembers that no row of the second
    // rowset matches. Without the pushdown, that rowset must still be read: it has the version that hides the old row.
    // The scan looks up the cache for the second rowset only when a predicate filters it, which without the pushdown
    // takes one on a key column, and one that does not become a key range.
    useOnly("enable_condition_cache")
    def conditionCacheOnFirst = "SELECT * FROM mor_value_predicate_pushdown_cache WHERE k1 != 3 AND v1 = 100"
    pushdownOn()
    order_qt_condition_cache_on_first_on conditionCacheOnFirst
    pushdownOff()
    order_qt_condition_cache_on_first_off conditionCacheOnFirst

    // The variable lists tables by name. After this rename it has the same text but no longer applies to the table, so
    // the query cache and the condition cache must not serve what they kept before it.
    sql "DROP DATABASE IF EXISTS mor_value_predicate_pushdown_cache_old_db FORCE"
    sql "DROP DATABASE IF EXISTS mor_value_predicate_pushdown_cache_new_db FORCE"
    sql "CREATE DATABASE mor_value_predicate_pushdown_cache_old_db"
    sql """
        CREATE TABLE mor_value_predicate_pushdown_cache_old_db.mor_table (
            k1 INT,
            v1 INT,
            v2 VARCHAR(100)
        ) UNIQUE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "false",
            "disable_auto_compaction" = "true"
        )
    """
    sql """
        INSERT INTO mor_value_predicate_pushdown_cache_old_db.mor_table
        VALUES (1, 100, 'old'), (2, 200, 'keep'), (3, 300, 'keep')
    """
    sql "INSERT INTO mor_value_predicate_pushdown_cache_old_db.mor_table VALUES (1, 500, 'new'), (4, 50, 'other')"
    sql """
        set enable_mor_value_predicate_pushdown_tables = 'mor_value_predicate_pushdown_cache_old_db.mor_table'
    """
    useOnly("enable_query_cache")
    order_qt_query_cache_before_rename """
        SELECT v1, COUNT(*) FROM mor_value_predicate_pushdown_cache_old_db.mor_table WHERE v1 = 100 GROUP BY v1
    """
    useOnly("enable_condition_cache")
    order_qt_condition_cache_before_rename """
        SELECT * FROM mor_value_predicate_pushdown_cache_old_db.mor_table WHERE k1 != 3 AND v1 = 100
    """
    sql "ALTER DATABASE mor_value_predicate_pushdown_cache_old_db RENAME mor_value_predicate_pushdown_cache_new_db"
    order_qt_condition_cache_after_rename """
        SELECT * FROM mor_value_predicate_pushdown_cache_new_db.mor_table WHERE k1 != 3 AND v1 = 100
    """
    useOnly("enable_query_cache")
    order_qt_query_cache_after_rename """
        SELECT v1, COUNT(*) FROM mor_value_predicate_pushdown_cache_new_db.mor_table WHERE v1 = 100 GROUP BY v1
    """
}
