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
suite("test_scan_key_bound_edge", "p0") {
    sql """ set enable_fold_constant_by_be = false """

    // A 1-byte 0xff string TYPE_MAX sentinel collapsed s > UNHEX('FF') and truncated
    // scan keys before multi-byte 0xff-prefixed values (e.g. UNHEX('FF61')); the 16-byte
    // 0xff TYPE_MAX sentinel keeps short 0xff-prefixed keys within range.
    sql "drop table if exists test_scan_key_string_ff_key"
    sql """
      create table test_scan_key_string_ff_key (
        s varchar(8) not null,
        id int not null
      ) engine=olap
      DUPLICATE KEY(s)
      distributed by hash(s) buckets 1
      properties("replication_num" = "1");
    """
    sql """
        insert into test_scan_key_string_ff_key values
            (UNHEX('FF61'), 1), (UNHEX('FF'), 2), (UNHEX('62'), 3),
            (UNHEX('61'), 4), (UNHEX('FE61'), 5), (UNHEX('F48FBFBF'), 6)
    """
    sql """ sync """

    qt_string_key_no_filter """ select id, HEX(s) from test_scan_key_string_ff_key order by id """
    qt_string_key_gt """ select id, HEX(s) from test_scan_key_string_ff_key where s > 'a' order by id """
    qt_string_key_ge_ff """ select id, HEX(s) from test_scan_key_string_ff_key where s >= UNHEX('FF') order by id """
    qt_string_key_le_ff """ select id, HEX(s) from test_scan_key_string_ff_key where s <= UNHEX('FF') order by id """
    qt_string_key_between """ select id, HEX(s) from test_scan_key_string_ff_key where s >= UNHEX('61') and s <= UNHEX('62') order by id """

    // Same sentinel on a non key column: the range must not clamp a real value away.
    sql "drop table if exists test_scan_key_string_ff_value"
    sql """
      create table test_scan_key_string_ff_value (
        id int not null,
        payload varchar(8) not null
      ) engine=olap
      DUPLICATE KEY(id)
      distributed by hash(id) buckets 1
      properties("replication_num" = "1");
    """
    sql """
        insert into test_scan_key_string_ff_value values
            (1, UNHEX('FF61')), (2, UNHEX('FF')), (3, UNHEX('62')),
            (4, UNHEX('61')), (5, UNHEX('FE61')), (6, UNHEX('F48FBFBF'))
    """
    sql """ sync """

    qt_string_value_eq """ select id from test_scan_key_string_ff_value where payload = UNHEX('FF61') order by id """
    qt_string_value_ge """ select id from test_scan_key_string_ff_value where payload >= UNHEX('FF61') order by id """
    qt_string_value_gt """ select id from test_scan_key_string_ff_value where payload > UNHEX('FF') order by id """
    qt_string_value_in """ select id from test_scan_key_string_ff_value where payload in (UNHEX('FF61'), UNHEX('FF')) order by id """
    qt_string_value_eq_ff """ select id from test_scan_key_string_ff_value where payload = UNHEX('FF') order by id """

    // A nullable string key column: IS NOT NULL intersects a whole range into this one, and the
    // whole range carries the sentinel as its high end.
    sql "drop table if exists test_scan_key_string_ff_nullable"
    sql """
      create table test_scan_key_string_ff_nullable (
        s varchar(8) null,
        id int not null
      ) engine=olap
      DUPLICATE KEY(s)
      distributed by hash(id) buckets 1
      properties("replication_num" = "1");
    """
    sql """
        insert into test_scan_key_string_ff_nullable values
            (UNHEX('FF61'), 1), (UNHEX('FF'), 2), (UNHEX('61'), 3), (null, 4)
    """
    sql """ sync """

    qt_string_key_not_null """
        select id, HEX(s) from test_scan_key_string_ff_nullable where s is not null order by id
    """
    qt_string_key_ge_and_not_null """
        select id, HEX(s) from test_scan_key_string_ff_nullable
        where s >= UNHEX('FF61') and s is not null order by id
    """
    qt_string_key_ge_ff_and_not_null """
        select id, HEX(s) from test_scan_key_string_ff_nullable
        where s >= UNHEX('FF') and s is not null order by id
    """

    // Composite key (k, s) where the trailing VARCHAR column has only a lower bound.
    sql "drop table if exists test_scan_key_string_ff_second_key"
    sql """
      create table test_scan_key_string_ff_second_key (
        k int not null,
        s varchar(8) not null,
        id int not null
      ) engine=olap
      DUPLICATE KEY(k, s)
      distributed by hash(k) buckets 1
      properties("replication_num" = "1");
    """
    sql """
        insert into test_scan_key_string_ff_second_key values
            (0, UNHEX('FF61'), 0),
            (1, UNHEX('FF61'), 1), (1, UNHEX('FF'), 2), (1, UNHEX('61'), 3),
            (2, UNHEX('FF61'), 4),
            (3, UNHEX('FF61'), 5), (3, UNHEX('61'), 6)
    """
    sql """ sync """

    qt_second_key_prefix_only """
        select id, HEX(s) from test_scan_key_string_ff_second_key where k = 1 order by id
    """
    qt_second_key_gt """
        select id, HEX(s) from test_scan_key_string_ff_second_key
        where k = 1 and s > 'a' order by id
    """
    qt_second_key_in_prefix_gt """
        select id, HEX(s) from test_scan_key_string_ff_second_key
        where k in (1, 3) and s > 'a' order by id
    """
    qt_second_key_in """
        select id, HEX(s) from test_scan_key_string_ff_second_key
        where k = 1 and s in (UNHEX('FF61'), UNHEX('61')) order by id
    """

    // CHAR(2) zero-pads to its declared length: a 1-byte 0xff sentinel padded to 0xff 0x00
    // and missed 0xff 0x61, whereas the 16-byte 0xff TYPE_MAX fills both bytes with 0xff.
    sql "drop table if exists test_scan_key_char_ff_key"
    sql """
      create table test_scan_key_char_ff_key (
        s char(2) not null,
        id int not null
      ) engine=olap
      DUPLICATE KEY(s)
      distributed by hash(id) buckets 1
      properties("replication_num" = "1");
    """
    sql """ insert into test_scan_key_char_ff_key values (UNHEX('FF61'), 1), (UNHEX('FF'), 2) """
    sql """ sync """

    qt_char_key_no_filter """ select id, HEX(s) from test_scan_key_char_ff_key order by id """
    qt_char_key_gt """ select id, HEX(s) from test_scan_key_char_ff_key where s > 'a' order by id """

    // Low trailing bytes (0x00..0x02) on VARCHAR and NUL-padded CHAR(4) bounds must compare
    // unpadded Field values without colliding with storage key markers.
    sql "drop table if exists test_scan_key_varchar_low_byte"
    sql """
      create table test_scan_key_varchar_low_byte (
        s varchar(8) not null,
        id int not null
      ) engine=olap
      DUPLICATE KEY(s)
      distributed by hash(s) buckets 1
      properties("replication_num" = "1");
    """
    sql """
        insert into test_scan_key_varchar_low_byte values
            ('a', 1), (UNHEX('6100'), 2), (UNHEX('6101'), 3), (UNHEX('6102'), 4), ('b', 5)
    """
    sql """ sync """
    qt_varchar_low_byte_range """
        select id, HEX(s) from test_scan_key_varchar_low_byte
        where s > 'a' and s <= UNHEX('6101') order by id
    """

    sql "drop table if exists test_scan_key_char_nul_bound"
    sql """
      create table test_scan_key_char_nul_bound (
        c char(4) not null,
        id int not null
      ) engine=olap
      DUPLICATE KEY(c)
      distributed by hash(c) buckets 1
      properties("replication_num" = "1");
    """
    sql """ insert into test_scan_key_char_nul_bound values ('0', 0), ('a', 1), ('b', 2) """
    sql """ sync """
    qt_char_ge_lt_nul """
        select id, c from test_scan_key_char_nul_bound
        where c >= cast('a' as char(4)) and c < cast(UNHEX('6100') as char(4))
        order by id
    """
    qt_char_gt_lt_nul """
        select id, c from test_scan_key_char_nul_bound
        where c > cast('a' as char(4)) and c < cast(UNHEX('6100') as char(4))
        order by id
    """

    // Merge-on-write UNIQUE KEY composite VARCHAR key: verifies OlapTuple::encode_key_with_padding<true>
    // on the primary-key index with short-prefix separation ('a' vs UNHEX('6100')), 0xff-prefixed
    // trailing range bounds, and whole-range (!=) keeping >16-byte 0xff keys unclipped.
    sql "drop table if exists test_scan_key_mow_varchar_ff"
    sql """
      create table test_scan_key_mow_varchar_ff (
        s1 varchar(32) not null,
        s2 varchar(32) not null,
        id int not null
      ) engine=olap
      UNIQUE KEY(s1, s2)
      distributed by hash(s1) buckets 1
      properties(
        "replication_num" = "1",
        "enable_unique_key_merge_on_write" = "true"
      );
    """
    sql """
        insert into test_scan_key_mow_varchar_ff values
            ('a', UNHEX('FF61'), 1),
            ('a', UNHEX('FF'), 2),
            ('a', 'b', 3),
            ('a1', 'b', 4),
            ('b', REPEAT(UNHEX('FF'), 17), 5)
    """
    sql """ sync """
    qt_mow_prefix_eq """
        select id, HEX(s1), HEX(s2) from test_scan_key_mow_varchar_ff
        where s1 = 'a' order by id
    """
    qt_mow_prefix_and_ge_ff """
        select id, HEX(s1), HEX(s2) from test_scan_key_mow_varchar_ff
        where s1 = 'a' and s2 >= UNHEX('FF') order by id
    """
    qt_mow_whole_range_ne_keeps_17ff """
        select id, HEX(s1), length(s2) from test_scan_key_mow_varchar_ff
        where s1 != 'a' order by id
    """
}
