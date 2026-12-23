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

suite("test_auto_partition_range_names") {
    def partitionNames = """
        SELECT PARTITION_NAME FROM information_schema.partitions
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'auto_partition_range_names'
        ORDER BY PARTITION_NAME
    """

    for (def testCase in [
            ["year", "2027-01-01 00:00:00"],
            ["month", "2027-01-01 00:00:00"],
            ["day", "2026-12-19 00:00:00"],
            ["hour", "2026-12-18 15:00:00"],
            ["minute", "2026-12-18 14:31:00"],
            ["second", "2026-12-18 14:30:43"]]) {
        def (unit, boundary) = testCase
        sql "DROP TABLE IF EXISTS auto_partition_range_names"
        sql """
            CREATE TABLE auto_partition_range_names (k DATETIME NOT NULL)
            AUTO PARTITION BY RANGE(date_trunc(k, '${unit}')) ()
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES("replication_num" = "1")
        """
        sql "INSERT INTO auto_partition_range_names VALUES ('2026-12-18 14:30:42'), ('${boundary}')"
        qt_partition_names partitionNames
        qt_scalar_names "SELECT auto_partition_name('range', '${unit}', k) FROM auto_partition_range_names ORDER BY k"
    }

    sql "DROP TABLE IF EXISTS auto_partition_range_names"
    sql """
        CREATE TABLE auto_partition_range_names (k DATE NOT NULL)
        AUTO PARTITION BY RANGE(date_trunc(k, 'day')) (
            PARTITION p20261218000000 VALUES [('2026-12-18'), ('2026-12-19'))
        )
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql "INSERT INTO auto_partition_range_names VALUES ('2026-12-18'), ('2026-12-19')"
    qt_legacy_names partitionNames
    qt_legacy_rows "SELECT k FROM auto_partition_range_names PARTITION(p20261218000000)"
    qt_new_rows "SELECT k FROM auto_partition_range_names PARTITION(p20261219)"
    qt_legacy_scalar "SELECT auto_partition_name('range', 'DAY', k) FROM auto_partition_range_names ORDER BY k"
}
