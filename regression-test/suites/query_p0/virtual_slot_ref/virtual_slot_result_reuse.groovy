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
    // Keep all non-NULL delays at zero. Neither SLEEP nor its wrapper may share a slot.
    def delay = """
        SELECT id, sleep(CAST(abs(amount) DIV 10 AS INT))
        FROM virtual_slot_result_reuse
        WHERE NOT sleep(CAST(abs(amount) DIV 10 AS INT))
        ORDER BY id
    """
    explain {
        sql delay
        notContains "virtualColumn=sleep("
        verbose true
    }
    qt_sleep delay
    explain {
        sql """
            SELECT IF(sleep(CAST(abs(amount) DIV 10 AS INT)), 1, id)
            FROM virtual_slot_result_reuse
            WHERE IF(sleep(CAST(abs(amount) DIV 10 AS INT)), 1, id) > 0
        """
        notContains "virtualColumn=if(sleep("
        notContains "virtualColumn=sleep("
        verbose true
    }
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
    sql "set experimental_enable_virtual_slot_for_cse=false"
    qt_without_virtual_slot both
    qt_arithmetic_without_virtual_slot arithmetic
    qt_sleep_without_virtual_slot delay
}
