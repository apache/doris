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

suite("test_variant_path_reader_lock", "nonConcurrent") {
    def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
    def backendIPs = [:]
    def backendHttpPorts = [:]
    getBackendIpHttpPort(backendIPs, backendHttpPorts)
    def statusOf = { tablet ->
        def (code, out, err) = be_show_tablet_status(
                backendIPs["${tablet.BackendId}"], backendHttpPorts["${tablet.BackendId}"], tablet.TabletId)
        assert code == 0 : err
        parseJson(out)
    }

    ["V2", "V3"].each { format ->
        sql "DROP TABLE IF EXISTS variant_path_reader_lock"
        sql """
            CREATE TABLE variant_path_reader_lock (
                k INT,
                v VARIANT<PROPERTIES("variant_max_subcolumns_count" = "3")>
            ) DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES("replication_num" = "1", "disable_auto_compaction" = "true",
                       "storage_format" = "${format}")
        """
        sql """INSERT INTO variant_path_reader_lock VALUES
            (1, ${variantV2Function}('{"id":11,"obj":{"x":1,"y":2},"rare":7}')),
            (2, ${variantV2Function}('{"id":12,"obj":{"x":3,"y":4}}'))"""
        sql """INSERT INTO variant_path_reader_lock VALUES
            (3, ${variantV2Function}('{"id":13,"obj":{"x":5,"z":6}}')),
            (4, ${variantV2Function}('{"id":14,"obj":{"x":7,"z":8},"rare":9}'))"""

        // Read a cold leaf before a subtree scan can load all external metadata.
        quickTest "leaf_${format}", "SELECT k, v['id'], v['missing'] FROM variant_path_reader_lock ORDER BY k"
        quickTest "prefix_${format}", "SELECT k, v['obj'] FROM variant_path_reader_lock ORDER BY k"
        quickTest "root_${format}", "SELECT k, v FROM variant_path_reader_lock ORDER BY k"
        def tablet = sql_return_maparray("SHOW TABLETS FROM variant_path_reader_lock")[0]
        def before = statusOf(tablet)
        assert before.rowsets.size() > 1 : before
        trigger_and_wait_compaction("variant_path_reader_lock", "full", 1800)
        def after = statusOf(tablet)
        quickTest "compaction_status_${format}", "SELECT '${after['last full status'].toString().replace("'", "''")}'"
        assert after.rowsets.size() == 1 : after
        assert after.rowsets.intersect(before.rowsets).isEmpty() : after
        quickTest "merged_${format}", """SELECT k, v['obj']['x'], v['obj']['y'], v['obj']['z'], v['rare']
                     FROM variant_path_reader_lock ORDER BY k"""
        quickTest "merged_root_${format}", "SELECT k, v FROM variant_path_reader_lock ORDER BY k"
    }
}
