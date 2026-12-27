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

import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_ivm_search_analyzer") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "SET enable_sql_cache = false"
    sql "SET enable_match_without_inverted_index = false"

    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_search_mv"
    sql "DROP TABLE IF EXISTS ivm_search_docs"
    sql "DROP TABLE IF EXISTS ivm_search_labels"
    sql "DROP FUNCTION IF EXISTS ivm_search_tag(string)"

    sql """
        CREATE TABLE ivm_search_docs (id INT NOT NULL, v INT)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true")
    """
    sql """
        CREATE TABLE ivm_search_labels (
            id INT NOT NULL, tag STRING,
            INDEX it(tag) USING INVERTED PROPERTIES ("parser"="standard", "lower_case"="false")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql "INSERT INTO ivm_search_labels VALUES (1,'APP'), (2,'app'), (3,'APP'), (4,'app')"
    sql "INSERT INTO ivm_search_docs VALUES (1,10), (2,20)"
    def original = "CREATE ALIAS FUNCTION ivm_search_tag(string) WITH PARAMETER(txt) AS SEARCH(txt, '{}')"
    sql original
    // Keep SEARCH on the static side of the join so the delta can still use the index.
    sql """
        CREATE MATERIALIZED VIEW ivm_search_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "excluded_trigger_tables"="ivm_search_labels")
        AS SELECT d.id, d.v FROM ivm_search_docs d
        JOIN (SELECT id FROM ivm_search_labels WHERE ivm_search_tag('tag:APP')) l ON d.id = l.id
    """

    def mvId = sql("SELECT Id FROM mv_infos('database'='${context.dbName}') WHERE Name='ivm_search_mv'")[0][0]
    def lastTaskId = null
    def refresh = { mode ->
        sql "REFRESH MATERIALIZED VIEW ivm_search_mv ${mode}"
        def task
        Awaitility.await().atMost(120, SECONDS).pollInterval(1, SECONDS).until {
            def rows = sql """
                SELECT TaskId, Status, IvmRefreshMethod FROM tasks('type'='mv')
                WHERE MvId = '${mvId}' ORDER BY CreateTime DESC, TaskId DESC LIMIT 1
            """
            task = rows ? rows[0] : null
            // The method is set last, so its value means that the whole result is published.
            return task && task[0] != lastTaskId && task[1] in ['SUCCESS', 'FAILED', 'CANCELED']
                    && !(task[2] in [null, '\\N'])
        }
        lastTaskId = task[0]
    }
    def versions = {
        sql_return_maparray("SHOW PARTITIONS FROM ivm_search_mv").collect {
            [it.PartitionId, it.VisibleVersion, it.CommittedVersion]
        }
    }
    def offsets = {
        sql """
            SELECT STREAM_ID, UNIT, CONSUMPTION_STATUS FROM information_schema.table_stream_consumption
            WHERE DB_NAME = '${context.dbName}' AND starts_with(STREAM_NAME, '__doris_ivm_stream_${mvId}_')
            ORDER BY STREAM_ID, UNIT
        """
    }

    refresh("COMPLETE")
    qt_initial "SELECT id FROM ivm_search_mv ORDER BY id"

    // The saved definition calls the alias by name. Rebinding it would select 4 instead of 3.
    sql "DROP FUNCTION ivm_search_tag(string)"
    sql """
        CREATE ALIAS FUNCTION ivm_search_tag(string) WITH PARAMETER(txt)
        AS SEARCH(txt, '{"search_analyzer":"standard"}')
    """
    sql "INSERT INTO ivm_search_docs VALUES (3,30), (4,40)"
    sql "SYNC"
    def beforeVersions = versions()
    def beforeOffsets = offsets()
    assertFalse(beforeVersions.isEmpty())
    assertFalse(beforeOffsets.isEmpty())

    refresh("INCREMENTAL")
    qt_rejected """
        SELECT Status, ErrorMsg LIKE '%MATCH and SEARCH analyzer options are not supported in materialized view definitions%'
        FROM tasks('type'='mv') WHERE TaskId = '${lastTaskId}'
    """
    assertEquals(beforeVersions, versions())
    assertEquals(beforeOffsets, offsets())
    qt_unchanged "SELECT id FROM ivm_search_mv ORDER BY id"

    // Reuse the unconsumed batch without another insert or a rebuild.
    sql "DROP FUNCTION ivm_search_tag(string)"
    sql original
    refresh("INCREMENTAL")
    qt_retry """
        SELECT Status, IvmRefreshMethod, IvmRebuiltPartitions
        FROM tasks('type'='mv') WHERE TaskId = '${lastTaskId}'
    """
    qt_recovered "SELECT id FROM ivm_search_mv ORDER BY id"
}
