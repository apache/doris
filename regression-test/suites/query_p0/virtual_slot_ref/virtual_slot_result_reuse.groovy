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

suite("virtual_slot_result_reuse") {
    // The query text is the same with and without virtual slots. Run both scans.
    sql "set enable_sql_cache=false"
    sql "set experimental_enable_virtual_slot_for_cse=true"
    sql "drop table if exists virtual_slot_result_reuse"
    sql """
        CREATE TABLE virtual_slot_result_reuse (
            id BIGINT, name STRING, amount BIGINT
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO virtual_slot_result_reuse VALUES
            (1, ' ALPHA ', 1), (2, NULL, 2), (3, '  中文 Gamma ', 3),
            (4, '  DELTA ', NULL), (5, '', 5), (6, '  BETA ', -2)
    """

    def both = """
        SELECT id, trim(lower(name)) AS normalized
        FROM virtual_slot_result_reuse
        WHERE trim(lower(name)) REGEXP 'alpha'
           OR trim(lower(name)) REGEXP 'beta'
           OR trim(lower(name)) REGEXP 'gamma'
        ORDER BY id
    """
    explain {
        sql both
        contains "__DORIS_VIRTUAL_COL__"
        verbose true
    }
    qt_filter_project both
    qt_filter """
        SELECT id FROM virtual_slot_result_reuse
        WHERE trim(lower(name)) REGEXP 'alpha'
           OR trim(lower(name)) REGEXP 'gamma'
        ORDER BY id
    """
    qt_arithmetic """
        SELECT id, id + amount FROM virtual_slot_result_reuse
        WHERE id + amount > 2 AND id + amount < 9
        ORDER BY id DESC LIMIT 2
    """
    def arithmetic = """
        SELECT id, id + amount FROM virtual_slot_result_reuse
        WHERE id + amount < 3 OR id + amount > 5
        ORDER BY id
    """
    explain {
        sql arithmetic
        contains "(id + amount)[#"
        verbose true
    }
    qt_arithmetic_or arithmetic
    qt_arithmetic_subset """
        SELECT id, abs(amount + 1) FROM virtual_slot_result_reuse
        WHERE id = 4 OR abs(amount + 1) > 4 OR abs(amount + 1) < 3
        ORDER BY id
    """
    // Force IF to evaluate its two branches on different row selectors.
    sql "set short_circuit_evaluation=true"
    qt_short_circuit """
        SELECT id, trim(lower(name)) FROM virtual_slot_result_reuse
        WHERE id = 2 OR (id < 5 AND trim(lower(name)) REGEXP 'alpha|gamma')
        ORDER BY id
    """
    qt_branches """
        SELECT id, trim(lower(name)) FROM virtual_slot_result_reuse
        WHERE IF(id % 2 = 0, trim(lower(name)) REGEXP 'beta', trim(lower(name)) REGEXP 'gamma')
        ORDER BY id
    """
    qt_no_survivors """
        SELECT trim(lower(name)) FROM virtual_slot_result_reuse
        WHERE trim(lower(name)) REGEXP 'missing'
        ORDER BY 1
    """
    sql "set short_circuit_evaluation=false"
    sql "set experimental_enable_virtual_slot_for_cse=false"
    qt_without_virtual_slot both
    qt_arithmetic_without_virtual_slot arithmetic

    // A scalar comparison treats -0.0 and +0.0 as equal. The second reference
    // must see the same value as the first reference, even with an inverted index.
    sql "set experimental_enable_virtual_slot_for_cse=true"
    sql "set enable_condition_cache=false"
    sql "drop table if exists virtual_slot_index_reuse"
    sql """
        CREATE TABLE virtual_slot_index_reuse (
            id INT NOT NULL, a ARRAY<DOUBLE> NOT NULL, flag BOOLEAN NOT NULL,
            INDEX inv(a) USING INVERTED
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql "INSERT INTO virtual_slot_index_reuse VALUES (1, array(cast('-0.0' AS DOUBLE)), true)"
    def containsZero = "array_contains(a, CAST(0.0 AS DOUBLE))"
    def projected = """
        SELECT id, ${containsZero} FROM virtual_slot_index_reuse
        WHERE ${containsZero} = flag ORDER BY id
    """
    explain {
        sql projected
        verbose true
        contains "virtualColumn=array_contains("
    }
    for (def useIndex : [false, true]) {
        sql "set enable_inverted_index_query=${useIndex}"
        "qt_project_index_${useIndex}"(projected)
        "qt_filter_index_${useIndex}" """
            SELECT id FROM virtual_slot_index_reuse
            WHERE ${containsZero} = flag AND NOT ${containsZero} ORDER BY id
        """
    }
}
