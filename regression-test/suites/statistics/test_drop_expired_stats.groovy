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

suite("test_drop_expired_stats") {

    sql """drop database if exists test_drop_expired_stats"""
    sql """create database test_drop_expired_stats"""
    sql """use test_drop_expired_stats"""
    sql """set global enable_auto_analyze=false"""

    sql """CREATE TABLE table1 (
            key1 bigint NOT NULL,
            key2 bigint NOT NULL,
            value1 int NOT NULL,
            value2 int NOT NULL,
            value3 int NOT NULL
        )ENGINE=OLAP
        DUPLICATE KEY(`key1`, `key2`)
        COMMENT "OLAP"
        DISTRIBUTED BY HASH(`key1`) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1"
        )
    """

    sql """CREATE TABLE table2 (
            key1 bigint NOT NULL,
            key2 bigint NOT NULL,
            value1 int NOT NULL
        )ENGINE=OLAP
        DUPLICATE KEY(`key1`, `key2`)
        COMMENT "OLAP"
        DISTRIBUTED BY HASH(`key1`) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1"
        )
    """

    sql """CREATE TABLE table3 (
            key1 bigint NOT NULL,
            key2 bigint NOT NULL,
            value1 int NOT NULL
        )ENGINE=OLAP
        DUPLICATE KEY(`key1`, `key2`)
        COMMENT "OLAP"
        DISTRIBUTED BY HASH(`key1`) BUCKETS 1
        ROLLUP (
            kept_rollup (key1, value1),
            dropped_rollup (key2, key1)
        )
        PROPERTIES (
            "replication_num" = "1"
        )
    """

    def id1 = getTableId("test_drop_expired_stats", "table1")
    def id2 = getTableId("test_drop_expired_stats", "table2")
    def id3 = getTableId("test_drop_expired_stats", "table3")

    sql """analyze table table1 with sync"""
    sql """analyze table table2 with sync"""
    sql """analyze table table3 with sync"""
    def result = sql """select * from __internal_schema.column_statistics where tbl_id = ${id1}"""
    assertEquals(5, result.size())
    result = sql """select * from __internal_schema.column_statistics where tbl_id = ${id2}"""
    assertEquals(3, result.size())
    order_qt_rollups_before """
        select if(idx_id = '-1', 'table', 'rollup'), col_id from __internal_schema.column_statistics
        where tbl_id = '${id3}'
    """
    sql """drop table table1"""
    sql """alter table table3 drop rollup dropped_rollup"""
    sql """drop expired stats"""
    result = sql """select * from __internal_schema.column_statistics where tbl_id = ${id1}"""
    assertEquals(0, result.size())
    result = sql """select * from __internal_schema.column_statistics where tbl_id = ${id2}"""
    assertEquals(3, result.size())

    // Only the statistics of the dropped rollup must go.
    order_qt_rollups_after """
        select if(idx_id = '-1', 'table', 'rollup'), col_id from __internal_schema.column_statistics
        where tbl_id = '${id3}'
    """

    // The cleaner reads the statistics in pages of 10000 rows, the oldest first. Fill the first page with copies of a
    // row of table2, except for the last row, which is for table1. Only that one must go, as table1 is dropped.
    sql """
        insert into __internal_schema.column_statistics
        select * except(number) replace(
            concat(id, '-', number) as id,
            if(number < 9999, tbl_id, '${id1}') as tbl_id,
            date_add('2000-01-01', interval number second) as update_time)
        from __internal_schema.column_statistics, numbers("number" = "10000")
        where tbl_id = '${id2}' and col_id = 'key1'
    """
    sql """drop expired stats"""
    order_qt_full_page """
        select if(tbl_id = '${id1}', 'table1', 'table2'), count(*) from __internal_schema.column_statistics
        where tbl_id in ('${id1}', '${id2}') group by 1
    """

    // Fill the first page with the statistics of 10000 dropped tables, more than one DELETE can take. No table has a
    // negative id.
    qt_insert_dropped_tables """
        insert into __internal_schema.column_statistics
        select * except(number) replace(
            concat(id, '-', number) as id,
            concat('-', number + 2) as tbl_id,
            date_add('1999-01-01', interval number second) as update_time)
        from __internal_schema.column_statistics, numbers("number" = "10000")
        where tbl_id = '${id2}' and col_id = 'key1' and update_time > '2001-01-01'
    """
    sql """drop expired stats"""
    qt_dropped_tables "select count(*) from __internal_schema.column_statistics where tbl_id like '-%'"

    sql """drop database if exists test_drop_expired_stats"""
    sql """drop expired stats"""
    result = sql """select * from __internal_schema.column_statistics where tbl_id = ${id1}"""
    assertEquals(0, result.size())
    result = sql """select * from __internal_schema.column_statistics where tbl_id = ${id2}"""
    assertEquals(0, result.size())
}

