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
    sql "DROP TABLE IF EXISTS check_time_type_variant_sink"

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

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v AGG_STATE<max_by(INT, VARBINARY)> GENERIC
            )
            AGGREGATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "doris do not support varbinary"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v VARIANT<'a' : TIME>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "VARIANT unsupported sub-type"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v VARIANT<'a' : ARRAY<TIME>>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "VARIANT unsupported sub-type"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v VARIANT<'a' : FILE>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "VARIANT unsupported sub-type"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v VARIANT<'a' : ARRAY<FILE>>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "VARIANT unsupported sub-type"
    }

    test {
        sql """
            CREATE TABLE check_time_type_create (
                k1 INT,
                v VARIANT<'a' : VARBINARY>
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        exception "VARIANT unsupported sub-type"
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
        INSERT INTO check_time_type VALUES (1, 2, 3, ["a"], {1}, '["12:34:56","22:10:10"]')
    """

    // Runtime CAST to TIME and ARRAY<TIME> in queries remains supported.
    order_qt_runtime_cast """
        SELECT k1, CAST("12:34:56" AS TIME), CAST(v4 AS ARRAY<TIME>) FROM check_time_type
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
        sql """ ALTER TABLE check_time_type ADD COLUMN new_var_tpl VARIANT<'a' : TIME> """
        exception "VARIANT unsupported sub-type"
    }

    test {
        sql """ ALTER TABLE check_time_type ADD COLUMN new_vb VARBINARY """
        exception "doris do not support varbinary"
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
        sql """ ALTER TABLE check_time_type MODIFY COLUMN v4 VARBINARY """
        exception "doris do not support varbinary"
    }

    test {
        sql """
            CREATE MATERIALIZED VIEW mv_check_time_type AS
            SELECT k1 AS m_k1, CAST(v4 AS TIME) AS m_t FROM check_time_type ORDER BY k1
        """
        exception "Time type is not supported for olap table"
    }

    test {
        sql """
            CREATE MATERIALIZED VIEW mv_check_varbinary_type AS
            SELECT k1 AS m_k1, CAST(v4 AS VARBINARY) AS m_vb FROM check_time_type ORDER BY k1
        """
        exception "doris do not support varbinary"
    }

    sql """
        CREATE TABLE check_time_type_variant_sink (
            k1 INT,
            v VARIANT
        )
        DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    test {
        sql """ SELECT CAST(CAST("12:34:56" AS TIME) AS VARIANT) """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST(CAST(v4 AS ARRAY<TIME>) AS VARIANT) FROM check_time_type """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST(MAP("t", CAST("12:34:56" AS TIME)) AS VARIANT) """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST(NAMED_STRUCT("t", CAST("12:34:56" AS TIME)) AS VARIANT) """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST('{"a":"12:34:56"}' AS VARIANT<'a' : TIME>) """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST(X'ABCD' AS VARIANT) """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST([X'ABCD'] AS VARIANT) """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST(v AS TIME) FROM check_time_type_variant_sink """
        exception "not cast"
    }

    test {
        sql """ SELECT CAST(v AS ARRAY<TIME>) FROM check_time_type_variant_sink """
        exception "not cast"
    }

    test {
        sql """
            INSERT INTO check_time_type_variant_sink
            SELECT k1, CAST("12:34:56" AS TIME) FROM check_time_type
        """
        exception "not cast"
    }

    test {
        sql """
            INSERT INTO check_time_type_variant_sink
            SELECT k1, CAST(v4 AS ARRAY<TIME>) FROM check_time_type
        """
        exception "not cast"
    }

    order_qt_select_base """
        SELECT * FROM check_time_type
    """
}
