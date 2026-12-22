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

    // The filter sees two rows. Each projection sees only the first row.
    // Keep the two rows in one segment so that the filter takes the mixed path.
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

    def product = "x * IF(f, CAST(0.0001 AS DECIMAL(20,4)), y)"
    qt_decimal """
        SELECT CAST(${product} AS STRING) FROM virtual_slot_batch_reuse
        WHERE ${product} >= 0 ORDER BY id
    """

    def dot = "inner_product(m, CAST(map(1,1,2,1,3,1) AS MAP<INT,FLOAT>))"
    qt_map """
        SELECT ${dot} FROM virtual_slot_batch_reuse WHERE ${dot} > -1 ORDER BY id
    """

    qt_negative_zero """
        SELECT signbit(coalesce(a,b)) FROM virtual_slot_batch_reuse
        WHERE coalesce(a,b) < threshold ORDER BY id
    """

    def len = "length(CAST(json_search(j, mode_arg, 'x') AS STRING))"
    test {
        sql "SELECT ${len} FROM virtual_slot_batch_reuse WHERE ${len} IS NULL ORDER BY id"
        exception "the one_or_all argument bad"
    }

    def path = "IF(f,'bad','\$')"
    for (def expr : ["json_length(j,${path})", "json_contains(j,j,${path})",
                     "length(json_extract_string(j,${path}))", "size(json_keys(j,${path}))"]) {
        test {
            sql "SELECT ${expr} FROM virtual_slot_batch_reuse WHERE ${expr} IS NULL ORDER BY id"
            exception "Invalid Json Path"
        }
    }

    def pos = "element_at(multi_search_all_positions(IF(f,'abc','xyz'),needles),1)"
    test {
        sql "SELECT ${pos} FROM virtual_slot_batch_reuse WHERE ${pos} > 0 ORDER BY id"
        exception "non-constant needles in constant haystack"
    }

    def part = "element_at(split_by_regexp(payload,IF(f,'[',','),1),1)"
    qt_single_pattern """
        SELECT ${part} FROM virtual_slot_batch_reuse WHERE ${part} IS NULL ORDER BY id
    """

    def zone = "convert_tz(d,IF(f,'BadZone','UTC'),'UTC')"
    test {
        sql "SELECT ${zone} FROM virtual_slot_batch_reuse WHERE ${zone} IS NULL ORDER BY id"
        exception "invalid timezone"
    }

    def xml = "xpath_string(IF(f,'bad','<a>ok</a>'),path_arg)"
    test {
        sql "SELECT ${xml} FROM virtual_slot_batch_reuse WHERE ${xml} IS NULL ORDER BY id"
        exception "failed to parse XML string"
    }

    // The mixed batch includes a multibyte character. Projection sees three
    // ASCII rows, whose requested lengths exceed the column size limit.
    sql "drop table if exists virtual_slot_padding"
    sql """
        CREATE TABLE virtual_slot_padding (id INT NOT NULL, s STRING NOT NULL, n INT NOT NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO virtual_slot_padding VALUES (1,'a',0),(2,'b',0),(3,'c',0),(4,'中',1)"
    for (def pad : ["lpad(s,1500000000,'')", "rpad(s,1500000000,'')"]) {
        test {
            sql "SELECT id,${pad} FROM virtual_slot_padding WHERE length(${pad}) = n ORDER BY id"
            exception "string column length is too large"
        }
    }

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

    // Only one 16 MiB result buffer fits within the query limit.
    // Row 1 survives. The filter removes the long strings from row 2.
    sql "drop table if exists virtual_slot_wide_reuse"
    sql """
        CREATE TABLE virtual_slot_wide_reuse (
            id INT NOT NULL, n INT NOT NULL, m INT NOT NULL, threshold INT NOT NULL,
            s STRING NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO virtual_slot_wide_reuse VALUES
        (1,1,12000000,1,repeat('a',8388609)), (2,12000000,1,2,NULL)
    """
    sql "drop table if exists virtual_slot_lazy_struct"
    sql """
        CREATE TABLE virtual_slot_lazy_struct (
            id INT NOT NULL, s STRUCT<a:STRING,b:INT> NOT NULL, threshold INT NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO virtual_slot_lazy_struct VALUES
            (1, named_struct('a',repeat('a',8388609),'b',42),1)
    """
    // One row is enough. Each REPEAT needs a 16 MiB buffer for 8 MiB plus one byte.
    // Both filters below reject this row, so the output never needs both buffers.
    sql "drop table if exists virtual_slot_two_strings"
    sql """
        CREATE TABLE virtual_slot_two_strings (n INT NOT NULL, bound INT NOT NULL)
        DUPLICATE KEY(n) DISTRIBUTED BY HASH(n) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO virtual_slot_two_strings VALUES (8388609, 1)"
    sql "set enable_reserve_memory=false"
    sql "set exec_mem_limit='26M'"
    // LENGTH consumes the first string before the second REPEAT runs. No filter
    // mask exists yet. Holding both strings until the predicate ends exceeds 26 MiB.
    def sumLengths = """
        SELECT repeat('a',n), repeat('b',n) FROM virtual_slot_two_strings
        WHERE length(repeat('a',n)) + length(repeat('b',n)) = bound ORDER BY n
    """
    explain {
        sql sumLengths
        verbose true
        contains "virtualColumn=repeat('a',"
        contains "virtualColumn=repeat('b',"
    }
    qt_two_strings_one_predicate sumLengths
    // The first predicate accepts the entire batch. Checking the mask between
    // predicates alone cannot release its string before the next allocation.
    qt_first_predicate_passes """
        SELECT repeat('a',n), repeat('b',n) FROM virtual_slot_two_strings
        WHERE length(repeat('a',n)) > bound AND length(repeat('b',n)) = bound ORDER BY n
    """
    qt_two_predicates """
        SELECT repeat('a',n), repeat('b',n) FROM virtual_slot_wide_reuse
        WHERE length(repeat('a',n)) = threshold AND length(repeat('b',n)) = threshold
        ORDER BY id
    """
    // In-place filtering can retain the first buffer even when only 'x' survives.
    // The projection then needs a second buffer for the long string in row 1.
    qt_projection """
        SELECT repeat('x',n), length(repeat('y',m)), crc32(repeat('y',m))
        FROM virtual_slot_wide_reuse WHERE length(repeat('x',n)) = 1 ORDER BY id
    """

    // ASCII shares the NULL map of s. The filter keeps 97 > 1 and drops
    // 1 <= 2. The string is one byte over 8 MiB, so its buffer needs 16 MiB.
    // A cached reference to the map would force a second 16 MiB allocation.
    // Check both a single slot and a second slot that depends on the first.
    sql "set short_circuit_evaluation=false"
    // Keep both rows in one batch. With separate batches, neither needs compaction.
    sql "set preferred_block_size_bytes=33554432"
    qt_shared_null_map """
        SELECT ASCII(s) FROM virtual_slot_wide_reuse
        WHERE IFNULL(ASCII(s), m) > threshold ORDER BY id
    """
    qt_nested_null_map """
        SELECT ASCII(s), IFNULL(ASCII(s), m) FROM virtual_slot_wide_reuse
        WHERE IFNULL(ASCII(s), m) > threshold ORDER BY id
    """

    // The row survives. Loading b must not clone the 16 MiB buffer of a.
    sql "set enable_prune_nested_column=true"
    def lazyFields = """
        SELECT crc32(element_at(s,'a')), element_at(s,'b') FROM virtual_slot_lazy_struct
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
}
