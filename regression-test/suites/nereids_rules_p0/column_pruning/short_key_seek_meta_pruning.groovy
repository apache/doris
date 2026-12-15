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

suite("short_key_seek_meta_pruning", "p0") {
    // NULL_MAP_ONLY on a nullable TINYINT key column across multiple short-key blocks.
    sql "DROP TABLE IF EXISTS sk_seek_null_only_tinyint_tbl"
    sql """
        CREATE TABLE sk_seek_null_only_tinyint_tbl (
            k1 TINYINT NULL,
            v  INT
        ) ENGINE = OLAP
        DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 4
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "disable_auto_compaction" = "true"
        )
    """

    sql """
        INSERT INTO sk_seek_null_only_tinyint_tbl
        SELECT
            CASE
                WHEN number < 400 THEN NULL
                ELSE CAST((number % 200) - 100 AS TINYINT)
            END AS k1,
            number AS v
        FROM numbers("number" = "12000")
    """

    sql "SET max_scan_key_num = 300"

    explain {
        sql "SELECT count(*), sum(v) FROM sk_seek_null_only_tinyint_tbl WHERE k1 IS NOT NULL"
        contains "k1.NULL"
    }

    // OFFSET_ONLY on a nullable VARCHAR key column across multiple short-key blocks.
    sql "DROP TABLE IF EXISTS sk_seek_offset_only_str_tbl"
    sql """
        CREATE TABLE sk_seek_offset_only_str_tbl (
            k1 VARCHAR(64) NULL,
            k2 INT NULL,
            v  INT
        ) ENGINE = OLAP
        DUPLICATE KEY(k1, k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "disable_auto_compaction" = "true"
        )
    """

    sql """
        INSERT INTO sk_seek_offset_only_str_tbl
        SELECT
            CASE
                WHEN number < 100 THEN NULL
                ELSE concat('key_prefix_', lpad(cast(number AS STRING), 6, '0'))
            END AS k1,
            10 AS k2,
            number AS v
        FROM numbers("number" = "2500")
    """

    explain {
        sql "SELECT count(*), sum(length(k1)), sum(v) FROM sk_seek_offset_only_str_tbl WHERE k1 IS NOT NULL"
        contains "k1.OFFSET"
    }

    order_qt_tinyint_is_not_null """
        SELECT count(*), sum(v) FROM sk_seek_null_only_tinyint_tbl WHERE k1 IS NOT NULL
    """

    order_qt_tinyint_is_null """
        SELECT count(*), sum(v) FROM sk_seek_null_only_tinyint_tbl WHERE k1 IS NULL
    """

    order_qt_str_offset_is_not_null """
        SELECT count(*), sum(length(k1)), sum(v)
        FROM sk_seek_offset_only_str_tbl
        WHERE k1 IS NOT NULL
    """

    order_qt_str_offset_non_empty """
        SELECT count(*), sum(length(k1)), sum(v)
        FROM sk_seek_offset_only_str_tbl
        WHERE k1 != '' AND k1 IS NOT NULL
    """

    order_qt_str_composite_key_seek """
        SELECT count(*), sum(length(k1)), sum(v)
        FROM sk_seek_offset_only_str_tbl
        WHERE k1 IS NOT NULL AND k2 = 10
    """
}
