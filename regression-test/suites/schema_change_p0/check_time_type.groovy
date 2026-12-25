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

suite("check_time_type", "p0") {
    sql "DROP TABLE IF EXISTS check_time_type"
    sql "DROP TABLE IF EXISTS check_time_type_create"
    sql "DROP TABLE IF EXISTS check_time_type_ctas"

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v TIME
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v ARRAY<TIME>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v MAP<STRING, TIME>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v MAP<TIME, INT>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v STRUCT<a:INT, t:TIME>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v ARRAY<STRUCT<m:MAP<STRING, TIME(6)>>>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    sql "SET enable_agg_state = true"
    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v AGG_STATE<max_by(INT, TIME)> GENERIC
            )
            AGGREGATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "Time type is not supported for olap table"
    }

    sql """
        CREATE TABLE check_time_type
        (
            k1 INT,
            k2 INT,
            v1 INT,
            v2 ARRAY<VARCHAR(32)>,
            v3 STRUCT<a:INT>,
            v4 VARCHAR(64)
        )
        DUPLICATE KEY (k1, k2)
        DISTRIBUTED BY HASH(k2) BUCKETS 1
        PROPERTIES (
            "light_schema_change" = "true",
            "replication_num" = "1"
        )
    """

    sql """
        INSERT INTO check_time_type VALUES (1, 2, 3, ["a"], {1}, "[\x2712:34:56\x27,\x2722:10:10\x27]")
    """

    // Runtime CAST to TIME and ARRAY<TIME> in queries remains supported.
    sql """
        SELECT k1, CAST("12:34:56" AS TIME), CAST(v4 AS ARRAY<TIME>) FROM check_time_type ORDER BY k1
    """

    test {
        sql """
            CREATE TABLE check_time_type_ctas
            PROPERTIES ("replication_num" = "1")
            AS SELECT k1, CAST(v4 AS ARRAY<TIME>) AS times FROM check_time_type
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """ ALTER TABLE check_time_type ADD COLUMN new_col TIME """
        exception "errCode = 2, detailMessage = Time type is not supported for olap table"
    }

    test {
        sql """ ALTER TABLE check_time_type ADD COLUMN new_arr ARRAY<TIME> """
        exception "errCode = 2, detailMessage = Time type is not supported for olap table"
    }

    test {
        sql """ ALTER TABLE check_time_type ADD COLUMN new_map MAP<INT, TIME> """
        exception "errCode = 2, detailMessage = Time type is not supported for olap table"
    }

    test {
        sql """ ALTER TABLE check_time_type ADD COLUMN new_struct STRUCT<a:INT, t:TIME> """
        exception "errCode = 2, detailMessage = Time type is not supported for olap table"
    }

    test {
        sql """ ALTER TABLE check_time_type MODIFY COLUMN v2 ARRAY<TIME> """
        exception "errCode = 2, detailMessage = Time type is not supported for olap table"
    }

    test {
        sql """ ALTER TABLE check_time_type MODIFY COLUMN v3 STRUCT<a:INT, t:TIME> """
        exception "errCode = 2, detailMessage = Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE MATERIALIZED VIEW mv_check_time_type AS
            SELECT k1 AS m_k1, CAST(v4 AS TIME) AS m_t FROM check_time_type ORDER BY k1
        """
        exception "Time type is not supported for olap table"
    }

    sql """
        SELECT * FROM check_time_type ORDER BY k1, k2
    """
}
