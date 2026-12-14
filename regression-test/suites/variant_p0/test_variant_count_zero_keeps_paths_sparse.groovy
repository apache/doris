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

suite("test_variant_count_zero_keeps_paths_sparse") {
    sql " set debug_variant_max_subcolumns_count = 2048 "
    sql " set debug_variant_enable_nested_group = false "
    sql " set debug_variant_enable_doc_mode = false "
    sql " set debug_variant_doc_materialization_min_rows = 0 "
    sql """ set debug_variant_enable_typed_paths_to_sparse = false """
    sql """ set debug_variant_max_sparse_column_statistics_size = 10 """
    sql """ set debug_variant_doc_hash_shard_count = 0 """
    sql """ set describe_extend_variant_column = true """

    // a count of 0 keeps every dynamic path sparse, while template paths and a positive count give subcolumns
    sql "DROP TABLE IF EXISTS test_variant_count_zero"
    sql """
        CREATE TABLE test_variant_count_zero (
            k INT,
            zero VARIANT<PROPERTIES("variant_max_subcolumns_count" = "0")>,
            typed VARIANT<'t' : BIGINT, PROPERTIES("variant_max_subcolumns_count" = "0")>,
            counted VARIANT<PROPERTIES("variant_max_subcolumns_count" = "2048")>
        )
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    sql """INSERT INTO test_variant_count_zero VALUES
        (1, parse_to_variant('{"a": 1, "b": "x"}'), parse_to_variant('{"t": 1, "a": 1}'), parse_to_variant('{"a": 1}'))"""
    sql """INSERT INTO test_variant_count_zero VALUES
        (2, parse_to_variant('{"a": 2, "c": {"d": 2}}'), parse_to_variant('{"t": 2, "b": "y"}'), parse_to_variant('{"b": 2}'))"""
    qt_desc_load "DESC test_variant_count_zero"
    order_qt_read_load """SELECT k, zero, zero['a'], zero['c']['d'], typed['t'], typed['b'], counted['a']
        FROM test_variant_count_zero"""

    trigger_and_wait_compaction("test_variant_count_zero", "full")
    qt_desc_compacted "DESC test_variant_count_zero"
    order_qt_read_compacted """SELECT k, zero, zero['a'], zero['c']['d'], typed['t'], typed['b'], counted['a']
        FROM test_variant_count_zero"""

    // a column added to the table has the same meaning, and a table created from it too
    sql """ALTER TABLE test_variant_count_zero
        ADD COLUMN added VARIANT<PROPERTIES("variant_max_subcolumns_count" = "0")>"""
    waitForSchemaChangeDone {
        sql """SHOW ALTER TABLE COLUMN WHERE TableName = 'test_variant_count_zero' ORDER BY CreateTime DESC LIMIT 1"""
        time 600
    }
    sql """INSERT INTO test_variant_count_zero VALUES
        (3, parse_to_variant('{"a": 3}'), parse_to_variant('{"t": 3}'), parse_to_variant('{"a": 3}'), parse_to_variant('{"e": 3}'))"""
    trigger_and_wait_compaction("test_variant_count_zero", "full")
    qt_desc_added "DESC test_variant_count_zero"
    order_qt_read_added "SELECT k, added, added['e'] FROM test_variant_count_zero"

    sql "DROP TABLE IF EXISTS test_variant_count_zero_ctas"
    sql """
        CREATE TABLE test_variant_count_zero_ctas
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1") AS SELECT * FROM test_variant_count_zero
    """
    qt_desc_ctas "DESC test_variant_count_zero_ctas"
    order_qt_read_ctas "SELECT k, zero['a'], typed['t'], added['e'] FROM test_variant_count_zero_ctas"

    // CTAS of an unbound VARIANT expression adopts the default subcolumn limit (2048) under V2
    sql """ set debug_variant_max_sparse_column_statistics_size = 10000 """
    sql "DROP TABLE IF EXISTS test_variant_count_zero_ctas_expr"
    sql """
        CREATE TABLE test_variant_count_zero_ctas_expr
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1") AS SELECT 1 AS k, parse_to_variant('{"a": 1, "b": "x"}') AS v
    """
    qt_desc_ctas_expr "DESC test_variant_count_zero_ctas_expr"
    order_qt_read_ctas_expr "SELECT k, v, v['a'] FROM test_variant_count_zero_ctas_expr"

    // the serialize type behind this is internal
    test {
        sql """
            CREATE TABLE test_variant_serialize_type_rejected (
                k INT,
                v VARIANT<PROPERTIES("variant_serialize_type" = "v1")>
            )
            DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "only support for"
    }

    // SHOW CREATE TABLE shows it in a comment, which the parser skips. Only compare column definitions;
    // table properties depend on the deployment mode and FE configuration.
    def columnDefinitions = { row ->
        def ddl = row[1].toString()
        [row[0], ddl.substring(ddl.indexOf("(\n") + 2, ddl.indexOf("\n) ENGINE="))]
    }
    quickRunTest("show_create", "SHOW CREATE TABLE test_variant_count_zero", false, columnDefinitions)

    // full compaction with count=0 and capped sparse stats (size=1) across two rowsets
    def backendIPs = [:]
    def backendHttpPorts = [:]
    getBackendIpHttpPort(backendIPs, backendHttpPorts)
    def dataRowsetState = { String tableName ->
        def tablet = sql_return_maparray("SHOW TABLETS FROM ${tableName}")[0]
        def (code, out, err) = be_show_tablet_status(
            backendIPs["${tablet.BackendId}"], backendHttpPorts["${tablet.BackendId}"], tablet.TabletId)
        if (code != 0) {
            throw new Exception("Unable to read tablet status: ${err}")
        }
        def status = parseJson(out)
        def ids = status.rowsets.collect { it.split(/\s+/) }
            .findAll { !(it[0] == "[0-1]" && it[1] == "0") }
            .collect { it[4] }.toSet()
        [status: status["last full status"].toString().replace("'", "''"), ids: ids]
    }
    sql "DROP TABLE IF EXISTS test_variant_count_zero_capped_sparse_stats"
    sql """
        CREATE TABLE test_variant_count_zero_capped_sparse_stats (
            k INT,
            v VARIANT<PROPERTIES(
                "variant_max_subcolumns_count" = "0",
                "variant_max_sparse_column_statistics_size" = "1",
                "variant_doc_hash_shard_count" = "1"
            )>
        )
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    sql """INSERT INTO test_variant_count_zero_capped_sparse_stats VALUES
        (1, parse_to_variant('{"a": 1}')),
        (3, parse_to_variant('{"a": 2}'))"""
    sql """INSERT INTO test_variant_count_zero_capped_sparse_stats VALUES
        (2, parse_to_variant('{"b": 2}')),
        (4, parse_to_variant('{"a": 3}'))"""
    def cappedBefore = dataRowsetState("test_variant_count_zero_capped_sparse_stats")
    trigger_and_wait_compaction("test_variant_count_zero_capped_sparse_stats", "full")
    def cappedAfter = dataRowsetState("test_variant_count_zero_capped_sparse_stats")
    qt_capped_sparse_compaction_merged """SELECT '${cappedAfter.status}', ${cappedBefore.ids.size()},
        ${cappedAfter.ids.size()}, ${cappedBefore.ids.intersect(cappedAfter.ids).isEmpty()}"""
    order_qt_capped_sparse_read """SELECT k, v, v['a'], v['b']
        FROM test_variant_count_zero_capped_sparse_stats"""
}
