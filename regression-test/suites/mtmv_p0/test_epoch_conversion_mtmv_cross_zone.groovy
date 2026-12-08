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

suite("test_epoch_conversion_mtmv_cross_zone", "mtmv") {
    def dbName = context.config.getDbNameByFile(context.file)
    sql "DROP TABLE IF EXISTS epoch_conversion_base"
    sql """
        CREATE TABLE epoch_conversion_base (
            id INT,
            dt DATETIME,
            d DATE,
            s STRING,
            epoch BIGINT,
            millis BIGINT,
            micros BIGINT,
            u UUID,
            offset_string STRING,
            offset_array ARRAY<STRING>,
            serialized_array STRING,
            variant_text STRING
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES('replication_num' = '1')
    """

    // Load the same local calendar in two write sessions. The stored DATETIME/DATE is unchanged,
    // but interpreting it as epoch seconds must use the query zone, not the MV's zone.
    sql "SET time_zone = '+00:00'"
    sql """
        INSERT INTO epoch_conversion_base VALUES
        (1, '2024-01-01 00:00:00', '2024-01-01', '2024-01-01 00:00:00',
         1704067200, 1704067200000, 1704067200000000,
         CAST('018cc251f40070008000000000000000' AS UUID), '2023-12-31 20:00:00+00:00',
         ['2023-12-31 20:00:00+00:00'], '["2023-12-31 20:00:00+00:00"]',
         '"2024-01-01 00:00:00+00:00"')
    """
    sql "SET time_zone = '+08:00'"
    sql """
        INSERT INTO epoch_conversion_base VALUES
        (2, '2024-01-01 00:00:00', '2024-01-01', '2024-01-01 00:00:00',
         1704067200, 1704067200000, 1704067200000000,
         CAST('018cc251f40070008000000000000000' AS UUID), '2023-12-31 20:00:00+00:00',
         ['2023-12-31 20:00:00+00:00'], '["2023-12-31 20:00:00+00:00"]',
         '"2024-01-01 00:00:00+00:00"')
    """
    sql "SYNC"

    def conversions = [
        from_second: 'from_second(epoch)',
        from_millisecond: 'from_millisecond(millis)',
        from_microsecond: 'from_microsecond(micros)',
        unix_datetime: 'unix_timestamp(dt)',
        unix_date: 'unix_timestamp(d)',
        unix_string: 'unix_timestamp(s)',
        unix_format: "unix_timestamp(s, '%Y-%m-%d %H:%i:%s')",
        second_timestamp: 'second_timestamp(dt)',
        millisecond_timestamp: 'millisecond_timestamp(dt)',
        microsecond_timestamp: 'microsecond_timestamp(dt)',
        uuid_local: 'uuid_v7_to_datetime(u)',
        cast_datetime: 'cast(offset_string as DATETIME(6))',
        cast_variant_datetime: 'cast(parse_to_variant(variant_text) as DATETIME(6))',
        cast_date: 'cast(offset_string as DATE)',
        cast_array: 'cast(offset_array as ARRAY<DATETIME(6)>)',
        cast_serialized_array: 'cast(serialized_array as ARRAY<DATETIME(6)>)',
        cast_serialized_dates: 'cast(serialized_array as ARRAY<DATE>)',
        uuid_explicit: "uuid_v7_to_datetime(u, 'UTC')"
    ]
    for (def entry : conversions) {
        def mvName = "epoch_conversion_mv_${entry.key}"
        def query = "SELECT id, ${entry.value} AS converted FROM epoch_conversion_base"
        sql "SET time_zone = '+00:00'"
        sql "DROP MATERIALIZED VIEW IF EXISTS ${mvName}"
        sql """
            CREATE MATERIALIZED VIEW ${mvName}
            BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
            DISTRIBUTED BY RANDOM BUCKETS 1
            PROPERTIES('replication_num' = '1')
            AS ${query}
        """
        waitingMTMVTaskFinishedByMvName(mvName, dbName)
        mv_rewrite_success(query, mvName)
        "order_qt_utc_${entry.key}"(query)

        sql "SET time_zone = '+08:00'"
        if (entry.key in ['uuid_explicit', 'cast_date', 'cast_serialized_dates']) {
            mv_rewrite_success(query, mvName)
        } else {
            mv_rewrite_fail(query, mvName)
        }
        "order_qt_plus_eight_${entry.key}"(query)
    }
}
