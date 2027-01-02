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

suite("test_ivm_list_partition_unicode_name") {
    sql """SET enable_materialized_view_rewrite = false;"""
    sql """SET enable_dml_materialized_view_rewrite = false;"""

    String dbName = context.config.getDbNameByFile(context.file)

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_auto_list_unicode"""
    sql """DROP TABLE IF EXISTS t_ivm_auto_list_unicode"""

    sql """
        CREATE TABLE t_ivm_auto_list_unicode (
            id INT NOT NULL,
            tag VARCHAR(32) NOT NULL,
            val INT
        ) UNIQUE KEY(id, tag)
        AUTO PARTITION BY LIST (tag) ()
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    // Initial rows already contain colliding Unicode and punctuation partition keys,
    // a CREATE-time colliding pair ('2026-10-01' and '20261001' both map to primary name p_20261001),
    // plus '2026-11-01' (primary name p_20261101) so the later '20261101' exercises
    // refresh-time occupied-name fallback.
    sql """
        INSERT INTO t_ivm_auto_list_unicode VALUES
            (1, '北京', 10),
            (2, '上海', 20),
            (3, 'a-b', 30),
            (4, 'a/b', 40),
            (10, '2026-11-01', 100),
            (12, '2026-10-01', 120),
            (13, '20261001', 130)
    """

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_auto_list_unicode
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        PARTITION BY (tag)
        DISTRIBUTED BY HASH(tag) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT tag, SUM(val) AS sv FROM t_ivm_auto_list_unicode GROUP BY tag
    """

    def jobName = getJobName(dbName, "mv_ivm_auto_list_unicode")
    sql """REFRESH MATERIALIZED VIEW mv_ivm_auto_list_unicode COMPLETE"""
    waitingMTMVTaskFinished(jobName)

    order_qt_initial """SELECT tag, sv FROM mv_ivm_auto_list_unicode ORDER BY tag"""

    // Dynamically add new colliding Unicode, punctuation, empty-string, and occupied-name partitions
    sql """
        INSERT INTO t_ivm_auto_list_unicode VALUES
            (5, '深圳', 50),
            (6, 'a_b', 60),
            (7, 'ab', 70),
            (8, '', 80),
            (9, '北京', 5),
            (11, '20261101', 110)
    """

    sql """REFRESH MATERIALIZED VIEW mv_ivm_auto_list_unicode INCREMENTAL"""
    waitingMTMVTaskFinished(jobName)

    order_qt_after_incr """SELECT tag, sv FROM mv_ivm_auto_list_unicode ORDER BY tag"""
}
