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

suite("virtual_slot_batch_reuse") {
    sql "set enable_sql_cache=false"
    sql "set experimental_enable_virtual_slot_for_cse=true"
    sql "set short_circuit_evaluation=false"
    sql "set check_overflow_for_decimal=false"
    sql "set enable_decimal256=false"
    sql "set decimal_overflow_scale=6"

    // Insert both rows into the same segment so the filter evaluates a mixed batch.
    sql "drop table if exists virtual_slot_batch_reuse"
    sql """
        CREATE TABLE virtual_slot_batch_reuse (
            id INT NOT NULL, x DECIMAL(20,4) NOT NULL, f BOOLEAN NOT NULL,
            y DECIMAL(20,4) NOT NULL, m MAP<INT,FLOAT> NOT NULL, j JSON NULL,
            mode_arg VARCHAR(8) NOT NULL, a DOUBLE NULL, b DOUBLE NOT NULL,
            threshold INT NOT NULL, s STRING NULL, payload STRING NOT NULL,
            d DATETIME NULL, path_arg STRING NOT NULL, needles ARRAY<STRING> NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO virtual_slot_batch_reuse VALUES
        (1, 0.0001, TRUE, 1, map(3,1073741824,2,-1073741824,1,1), NULL, 'bad',
         CAST('-0.0' AS DOUBLE), 2, 1, 't', 'ab', NULL, '', ['a']),
        (2, -1, FALSE, 1, map(1,-2), '{"k":"x"}', 'one', NULL, 2, 1, NULL, 'cd',
         '2025-01-01 00:00:00', '/a', ['q'])
    """

    // Some functions behave differently on a single row. Check that projection reuses the
    // value from the original batch without assuming which function result is correct.
    def checkFirstRow = { String expr, String predicate ->
        def query = "SELECT id, ${expr} FROM virtual_slot_batch_reuse"
        def full = sql "${query} ORDER BY id"
        def filtered = sql "${query} WHERE ${predicate} ORDER BY id"
        assertEquals([full.first()], filtered)
    }

    def product = "x * IF(f, CAST(0.0001 AS DECIMAL(20,4)), y)"
    checkFirstRow("CAST(${product} AS STRING)", "${product} >= 0")
    def dot = "inner_product(m, CAST(map(1,1,2,1,3,1) AS MAP<INT,FLOAT>))"
    checkFirstRow(dot, "${dot} > -1")
    checkFirstRow("signbit(coalesce(a,b))", "coalesce(a,b) < threshold")

    def path = "IF(f,'bad','\$')"
    for (def expr : ["length(CAST(json_search(j, mode_arg, 'x') AS STRING))",
                     "json_length(j,${path})", "json_contains(j,j,${path})",
                     "length(json_extract_string(j,${path}))", "size(json_keys(j,${path}))",
                     "element_at(split_by_regexp(payload,IF(f,'[',','),1),1)",
                     "convert_tz(d,IF(f,'BadZone','UTC'),'UTC')",
                     "xpath_string(IF(f,'bad','<a>ok</a>'),path_arg)"]) {
        checkFirstRow(expr, "${expr} IS NULL")
    }

    def pos = "element_at(multi_search_all_positions(IF(f,'abc','xyz'),needles),1)"
    qt_filtered_search_position """
        SELECT ${pos} FROM virtual_slot_batch_reuse WHERE ${pos} > 0 ORDER BY id
    """

    // The mixed batch includes a multibyte character. Reuse the empty strings for rows 1 to 3.
    sql "drop table if exists virtual_slot_padding"
    sql """
        CREATE TABLE virtual_slot_padding (id INT NOT NULL, s STRING NOT NULL, n INT NOT NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO virtual_slot_padding VALUES (1,'a',0),(2,'b',0),(3,'c',0),(4,'中',1)"
    for (def pad : ["lpad", "rpad"]) {
        def padded = "${pad}(s,1500000000,'')"
        "qt_${pad}" """
            SELECT id, concat('[', ${padded}, ']') FROM virtual_slot_padding
            WHERE length(${padded}) = n ORDER BY id
        """
    }

    // Retain two non-adjacent rows and check the row order for both cached columns.
    def sparse = """
        SELECT id, upper(s), concat(s, '!') FROM virtual_slot_padding
        WHERE upper(s) != 'B' AND concat(s, '!') != '中!' ORDER BY id
    """
    explain {
        sql sparse
        verbose true
        contains "virtualColumn=upper("
        contains "virtualColumn=concat("
    }
    qt_sparse sparse
    qt_empty """
        SELECT id, upper(s) FROM virtual_slot_padding WHERE upper(s) = 'Z' ORDER BY id
    """

    sql "set short_circuit_evaluation=true"
    // Short-circuit IF builds a vector even for one row. The same search
    // is valid in this mode and must return the first position.
    qt_search_position """
        SELECT ${pos} FROM virtual_slot_batch_reuse WHERE ${pos} > 0 ORDER BY id
    """

    // Only row 2 reaches TRIM. LOWER must produce a constant NULL for this row.
    qt_null_selector """
        SELECT id FROM virtual_slot_batch_reuse
        WHERE coalesce(length(lower(s)), length(trim(payload, lower(s))), 0) >= threshold
        ORDER BY id
    """

    // The full result is ['t,x', 'x']. Neither value is NULL. Only the
    // second row reaches TRIM, where CONCAT_WS must return a constant 'x'.
    def joined = "concat_ws(',',lower(s),'x')"
    qt_constant_selector """
        SELECT id FROM virtual_slot_batch_reuse
        WHERE IF(length(${joined}) = 1, length(trim(payload,${joined})), 0) >= threshold
        ORDER BY id
    """

    // Row 1 survives. Recovering field b after filtering must preserve field a,
    // which is also the virtual slot used by the projection.
    sql "set enable_prune_nested_column=true"
    sql "drop table if exists virtual_slot_lazy_struct"
    sql """
        CREATE TABLE virtual_slot_lazy_struct (
            id INT NOT NULL, s STRUCT<a:STRING,b:INT> NOT NULL, threshold INT NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO virtual_slot_lazy_struct VALUES (1, named_struct('a','a','b',42),1)"
    def lazyFields = """
        SELECT element_at(s,'a'), element_at(s,'b') FROM virtual_slot_lazy_struct
        WHERE ascii(element_at(s,'a')) > threshold ORDER BY id
    """
    explain {
        sql lazyFields
        verbose true
        contains "virtualColumn=element_at("
        contains "predicate access paths: [s.a]"
        contains "all access paths: [s.a, s.b]"
    }
    qt_lazy_fields lazyFields

    // Both rows survive the NULL check. The keys become available only after filtering.
    sql "set enable_fold_constant_by_be=false"
    sql "drop table if exists virtual_slot_lazy_map"
    sql """
        CREATE TABLE virtual_slot_lazy_map (
            id INT NOT NULL, m MAP<STRING,INT> NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO virtual_slot_lazy_map VALUES (1, map('a',1)), (2, map('b',2))"
    def lazyKeys = """
        SELECT map_contains_key(m,'a') FROM virtual_slot_lazy_map
        WHERE map_contains_key(m,'a') IS NOT NULL ORDER BY id
    """
    explain {
        sql lazyKeys
        verbose true
        contains "virtualColumn=map_contains_key("
        contains "predicate access paths: [m.NULL]"
        contains "all access paths: [m.KEYS, m.NULL]"
    }
    qt_lazy_keys lazyKeys

    // A single NULL input makes CONCAT_WS return a constant. Reuse both slots
    // before expanding that constant for output, regardless of their order.
    def suffix = "concat_ws('',lower(s),'c')"
    def nestedTrim = """
        SELECT trim(payload,${suffix}), ${suffix} FROM virtual_slot_batch_reuse
        WHERE id = 2 AND length(trim(payload,${suffix})) >= threshold ORDER BY id
    """
    explain {
        sql nestedTrim
        verbose true
        contains "virtualColumn=concat_ws("
        contains "virtualColumn=trim("
    }
    qt_nested_trim nestedTrim
}
