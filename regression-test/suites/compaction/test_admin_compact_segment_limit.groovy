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

suite("test_admin_compact_segment_limit", "p0") {
    sql "DROP TABLE IF EXISTS test_admin_compact_segment_limit"
    sql """
        CREATE TABLE test_admin_compact_segment_limit (k INT, v STRING)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "compaction_policy" = "time_series",
            "time_series_compaction_goal_size_mbytes" = "10"
        )
    """
    def tablets = sql_return_maparray "SHOW TABLETS FROM test_admin_compact_segment_limit"
    def tabletId = tablets[0].TabletId
    def hosts = [:]
    def ports = [:]
    getBackendIpHttpPort(hosts, ports)
    def checkData = {
        sql "SELECT COUNT(*), SUM(k), SUM(LENGTH(v)) FROM test_admin_compact_segment_limit"
    }
    def waitForFull = { boolean limited ->
        def deadline = System.currentTimeMillis() + 90000L
        def pending = tablets.collect { it.BackendId.toString() }
        def last = [:]
        while (!pending.isEmpty() && System.currentTimeMillis() < deadline) {
            if (isCloudMode()) {
                sql "SELECT COUNT(*) FROM test_admin_compact_segment_limit"
            }
            pending.removeAll { id ->
                def (code, out, err) = be_show_tablet_status(hosts[id], ports[id], tabletId)
                assertEquals(0, code)
                def status = parseJson(out.trim())
                last[id] = status
                def data = status.rowsets.findAll { it.contains(" DATA ") && !it.startsWith("[0-1] ") }
                if (status["last full status"] != "[OK]" || data.size() != 1) {
                    return false
                }
                int segments = data[0].tokenize()[1].toInteger()
                return limited ? segments == 1 : segments > 1
            }
            if (!pending.isEmpty()) {
                sleep(500)
            }
        }
        assertTrue(pending.isEmpty(), "Unexpected FULL output for tablet ${tabletId}, limited=${limited}: ${last}")
    }

    // Two batches of hashes exceed the 20 MiB time-series segment target after compression.
    for (int offset : [0, 200000]) {
        sql """INSERT INTO test_admin_compact_segment_limit
               SELECT number + ${offset}, SHA2(CAST(number + ${offset} AS STRING), 512)
               FROM numbers("number" = "200000")"""
    }
    def before = checkData()
    sql """ADMIN COMPACT TABLE test_admin_compact_segment_limit PARTITION (test_admin_compact_segment_limit)
           PROPERTIES ('type' = 'full')"""
    waitForFull(false)

    sql "ADMIN COMPACT TABLET ${tabletId} PROPERTIES ('type' = 'full', 'max_segments_per_rowset' = '1')"
    waitForFull(true)
    assertEquals(before, checkData())

    sql "INSERT INTO test_admin_compact_segment_limit VALUES (400000, 'extra')"
    def withExtra = checkData()
    sql """ADMIN COMPACT TABLE test_admin_compact_segment_limit PARTITION (test_admin_compact_segment_limit)
           PROPERTIES ('max_segments_per_rowset' = '1', 'type' = 'FULL')"""
    waitForFull(true)
    assertEquals(withExtra, checkData())
}
