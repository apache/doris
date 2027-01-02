// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file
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

// RANGE window frames with INTERVAL offset boundaries over temporal ORDER BY
// columns, e.g. RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND INTERVAL '1' HOUR
// FOLLOWING. Covers ascending and descending sort order, NULL timestamps,
// duplicate timestamps, leap year and month boundaries, and combinations of
// UNBOUNDED / CURRENT ROW / INTERVAL PRECEDING / INTERVAL FOLLOWING boundaries.
suite("test_window_range_interval_frame") {
    sql "DROP TABLE IF EXISTS test_window_range_interval_frame"
    sql """
        CREATE TABLE test_window_range_interval_frame (
            id INT NOT NULL,
            grp TINYINT NOT NULL,
            ts DATETIME NULL,
            dt DATE NULL,
            val INT NULL
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """

    // grp 1: ascending cases. Leap day (2024-02-29), month boundary (2024-02-29 ->
    // 2024-03-01), duplicate timestamps (2024-02-29 10:00/10:30), NULL timestamps.
    // grp 2: descending cases with a duplicate timestamp and a NULL timestamp.
    sql """
        INSERT INTO test_window_range_interval_frame VALUES
        (1, 1, '2024-02-28 10:00:00', '2024-02-28', 10),
        (2, 1, '2024-02-29 10:00:00', '2024-02-29', 20),
        (3, 1, '2024-02-29 10:30:00', '2024-02-29', 30),
        (4, 1, '2024-03-01 09:00:00', '2024-03-01', 40),
        (5, 1, '2024-03-02 08:00:00', '2024-03-02', 50),
        (6, 1, NULL, NULL, 60),
        (7, 1, NULL, NULL, 70),
        (8, 1, '2024-01-31 23:59:59', '2024-01-31', 80),
        (9, 1, '2023-03-01 00:00:00', '2023-03-01', 90),
        (10, 1, '2025-02-28 12:00:00', '2025-02-28', 100),
        (11, 2, '2024-05-10 00:00:00', '2024-05-10', 1),
        (12, 2, '2024-05-12 06:30:00', '2024-05-12', 2),
        (13, 2, '2024-05-15 12:00:00', '2024-05-15', 3),
        (14, 2, '2024-05-15 12:00:00', '2024-05-15', 4),
        (15, 2, NULL, NULL, 5)
    """

    // ascending, INTERVAL on both sides of the frame
    order_qt_asc_day_both """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND INTERVAL '1' DAY FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, wide frame: the frame edges jump across duplicate timestamps
    // (2024-02-29 10:00/10:30) and irregular gaps (2023-03-01 -> 2024-01-31 -> 2025-02-28)
    order_qt_asc_gap_duplicates """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '10' DAY PRECEDING AND INTERVAL '10' DAY FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, UNBOUNDED PRECEDING and INTERVAL PRECEDING
    order_qt_asc_unbounded_preceding """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1' DAY PRECEDING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, INTERVAL PRECEDING and CURRENT ROW
    order_qt_asc_preceding_current """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, CURRENT ROW and INTERVAL FOLLOWING
    order_qt_asc_current_following """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN CURRENT ROW AND INTERVAL '30' MINUTE FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, month arithmetic across the leap day: 2024-03-01 - 1 month = 2024-02-01,
    // 2024-01-31 + 1 month = 2024-02-29, 2024-03-31 - 1 month = 2024-02-29 (clamped)
    order_qt_asc_month """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND INTERVAL '1' MONTH FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, year arithmetic across the leap day: 2024-02-29 - 1 year = 2023-02-28
    order_qt_asc_year """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '1' YEAR PRECEDING AND CURRENT ROW) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending, both boundaries PRECEDING: a value band strictly before the current row
    order_qt_asc_preceding_band """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND INTERVAL '1' DAY PRECEDING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending over a DATE column with a DAY offset, duplicate dates form peer groups
    order_qt_date_day """
        SELECT id, dt, sum(val) OVER (
            PARTITION BY grp ORDER BY dt
            RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // ascending over a DATE column with a MONTH offset
    order_qt_date_month """
        SELECT id, dt, sum(val) OVER (
            PARTITION BY grp ORDER BY dt
            RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND INTERVAL '1' MONTH FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 1
    """

    // both partitions in one query
    order_qt_partition_both """
        SELECT id, grp, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '3' DAY PRECEDING AND INTERVAL '3' DAY FOLLOWING) AS s
        FROM test_window_range_interval_frame
    """

    // descending, INTERVAL PRECEDING and CURRENT ROW
    order_qt_desc_day """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts DESC
            RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT ROW) AS s
        FROM test_window_range_interval_frame WHERE grp = 2
    """

    // descending, INTERVAL on both sides of the frame
    order_qt_desc_both """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts DESC
            RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND INTERVAL '1' DAY FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 2
    """

    // descending, INTERVAL PRECEDING and UNBOUNDED FOLLOWING
    order_qt_desc_unbounded_following """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts DESC
            RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND UNBOUNDED FOLLOWING) AS s
        FROM test_window_range_interval_frame WHERE grp = 2
    """

    // month clamping makes DATETIME bounds non-monotone: in grp 1 the start bound of
    // 03-31 01:00 (02-29 01:00) is below that of 03-30 23:00 (02-29 23:00), so id 3
    // must see id 1 again; in grp 2 the end bound of 01-31 01:00 (02-29 01:00) is below
    // that of 01-30 23:00 (02-29 23:00), so id 5 must drop id 6 again
    sql "DROP TABLE IF EXISTS test_window_range_interval_frame_clamp"
    sql """
        CREATE TABLE test_window_range_interval_frame_clamp (
            id INT NOT NULL,
            grp TINYINT NOT NULL,
            ts DATETIME NULL,
            val INT NOT NULL
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO test_window_range_interval_frame_clamp VALUES
        (1, 1, '2024-02-29 12:00:00', 1),
        (2, 1, '2024-03-30 23:00:00', 2),
        (3, 1, '2024-03-31 01:00:00', 4),
        (4, 2, '2024-01-30 23:00:00', 1),
        (5, 2, '2024-01-31 01:00:00', 2),
        (6, 2, '2024-02-29 12:00:00', 4),
        (7, 2, NULL, 8)
    """
    order_qt_month_clamp """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts
            RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND INTERVAL '1' MONTH FOLLOWING) AS s
        FROM test_window_range_interval_frame_clamp
    """

    // the start bound moves back across trailing NULLs: id 4 has an empty frame (its
    // start 02-29 23:00 is past id 6), then id 5 (start 02-29 01:00) must find id 6 again
    order_qt_month_clamp_nulls_last """
        SELECT id, ts, sum(val) OVER (
            PARTITION BY grp ORDER BY ts NULLS LAST
            RANGE BETWEEN INTERVAL '1' MONTH FOLLOWING AND INTERVAL '2' MONTH FOLLOWING) AS s
        FROM test_window_range_interval_frame_clamp WHERE grp = 2
    """

    // invalid: RANGE with INTERVAL offset requires exactly one ORDER BY column
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts, id
                RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "requires exactly one ORDER BY column"
    }

    // invalid: the ORDER BY column must be temporal
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY val
                RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "requires ORDER BY column of type DATE, DATEV2, DATETIME or DATETIMEV2"
    }

    // invalid: ROWS frames do not support INTERVAL offsets
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                ROWS BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "cannot use INTERVAL offset"
    }

    // invalid: negative interval
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN INTERVAL '-1' DAY PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "must not be negative"
    }

    // invalid: unsupported time unit
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN INTERVAL '1' WEEK PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "Unsupported time unit in WindowFrame INTERVAL offset"
    }

    // invalid: a DATE column only supports YEAR/MONTH/DAY interval units
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY dt
                RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "only supports YEAR/MONTH/DAY time units"
    }

    // invalid: mixing numeric and INTERVAL offsets in a RANGE frame
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN 3 PRECEDING AND INTERVAL '1' DAY FOLLOWING) AS s
            FROM test_window_range_interval_frame
        """
        exception "but got numeric offset"
    }

    // invalid: both PRECEDING boundaries with different time units cannot be ordered
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND INTERVAL '1' MONTH PRECEDING) AS s
            FROM test_window_range_interval_frame
        """
        exception "requires the same time unit"
    }

    // invalid: UNBOUNDED FOLLOWING as the start boundary
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "cannot use UNBOUNDED FOLLOWING as left boundary"
    }

    // invalid: FOLLOWING before PRECEDING
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN INTERVAL '1' DAY FOLLOWING AND INTERVAL '1' DAY PRECEDING) AS s
            FROM test_window_range_interval_frame
        """
        exception "FOLLOWING left boundary requires"
    }

    // invalid: non-integer interval value
    test {
        sql """
            SELECT sum(val) OVER (
                PARTITION BY grp ORDER BY ts
                RANGE BETWEEN INTERVAL 'abc' DAY PRECEDING AND CURRENT ROW) AS s
            FROM test_window_range_interval_frame
        """
        exception "Unsupported interval value in WindowFrame"
    }
}
