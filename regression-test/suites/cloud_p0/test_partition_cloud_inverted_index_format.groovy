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

import org.apache.doris.regression.suite.ClusterOptions
import org.apache.doris.regression.util.Http

suite("test_cloud_show_inverted_index_storage_format", "p0, docker") {
    def options = new ClusterOptions()
    options.cloudMode = true
    options.setFeNum(1)
    options.setBeNum(1)

    docker(options) {
        setFeConfig("enable_partition_inverted_index_storage_format_rollout", "true")

        def assertPartitionFormats = { tableName, expectedPartitionCount, expectedFormat ->
            def partitions = sql_return_maparray("SHOW PARTITIONS FROM ${tableName}")
            assertEquals(expectedPartitionCount, partitions.size())
            partitions.each { partition ->
                assertEquals(expectedFormat, partition.InvertedIndexStorageFormat)
                def partitionDetails = sql_return_maparray("SHOW PARTITION ${partition.PartitionId}")
                assertEquals(1, partitionDetails.size())
                assertEquals(expectedFormat, partitionDetails[0].InvertedIndexStorageFormat)

                def tablets = sql_return_maparray(
                        "SHOW TABLETS FROM ${tableName} PARTITION(${partition.PartitionName})")
                assertTrue(!tablets.isEmpty())
                tablets.each { tablet ->
                    def tabletMeta = Http.opsGet(tablet.MetaUrl, true, false)
                    assertEquals(expectedFormat, tabletMeta.inverted_index_storage_format)
                }
            }
        }

        sql "DROP TABLE IF EXISTS test_cloud_show_inverted_format_range"
        sql """
            CREATE TABLE test_cloud_show_inverted_format_range (
                k INT,
                v VARCHAR(20),
                INDEX idx_v (v) USING INVERTED
            )
            DUPLICATE KEY(k)
            PARTITION BY RANGE(k) (
                PARTITION p1 VALUES [("0"), ("10")),
                PARTITION p2 VALUES [("10"), ("20")),
                PARTITION p3 VALUES [("20"), ("30"))
            )
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "inverted_index_storage_format" = "V3"
            )
        """
        sql """
            INSERT INTO test_cloud_show_inverted_format_range VALUES
                (1, 'range-1a'), (2, 'range-1b'), (3, 'range-1c'),
                (11, 'range-2a'), (12, 'range-2b'), (13, 'range-2c'),
                (21, 'range-3a'), (22, 'range-3b'), (23, 'range-3c')
        """

        sql "DROP TABLE IF EXISTS test_cloud_show_inverted_format_list"
        sql """
            CREATE TABLE test_cloud_show_inverted_format_list (
                k INT,
                category VARCHAR(20),
                INDEX idx_category (category) USING INVERTED
            )
            DUPLICATE KEY(k, category)
            PARTITION BY LIST(category) (
                PARTITION p_east VALUES IN ('east', 'north'),
                PARTITION p_west VALUES IN ('west', 'south'),
                PARTITION p_central VALUES IN ('central', 'overseas')
            )
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "inverted_index_storage_format" = "V2"
            )
        """
        sql """
            INSERT INTO test_cloud_show_inverted_format_list VALUES
                (1, 'east'), (2, 'north'), (3, 'west'),
                (4, 'south'), (5, 'central'), (6, 'overseas')
        """

        sql "DROP TABLE IF EXISTS test_cloud_show_inverted_format_auto"
        sql """
            CREATE TABLE test_cloud_show_inverted_format_auto (
                k INT,
                category VARCHAR(20),
                INDEX idx_category (category) USING INVERTED
            )
            DUPLICATE KEY(k, category)
            AUTO PARTITION BY LIST(category) ()
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "inverted_index_storage_format" = "V3"
            )
        """
        sql """
            INSERT INTO test_cloud_show_inverted_format_auto VALUES
                (1, 'book'), (2, 'book'), (3, 'music'),
                (4, 'music'), (5, 'video'), (6, 'video')
        """

        sql "DROP TABLE IF EXISTS test_cloud_show_inverted_format_dynamic"
        sql """
            CREATE TABLE test_cloud_show_inverted_format_dynamic (
                k INT,
                dt DATE,
                v VARCHAR(20),
                INDEX idx_v (v) USING INVERTED
            )
            DUPLICATE KEY(k, dt)
            PARTITION BY RANGE(dt) ()
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "dynamic_partition.enable" = "true",
                "dynamic_partition.time_unit" = "DAY",
                "dynamic_partition.start" = "-3",
                "dynamic_partition.end" = "3",
                "dynamic_partition.prefix" = "p",
                "dynamic_partition.buckets" = "1",
                "dynamic_partition.create_history_partition" = "true",
                "inverted_index_storage_format" = "V3"
            )
        """
        sql """
            INSERT INTO test_cloud_show_inverted_format_dynamic
            SELECT 1, date_sub(curdate(), INTERVAL 3 DAY), 'dynamic-0'
            UNION ALL SELECT 2, date_sub(curdate(), INTERVAL 2 DAY), 'dynamic-1a'
            UNION ALL SELECT 3, date_sub(curdate(), INTERVAL 2 DAY), 'dynamic-1b'
            UNION ALL SELECT 4, date_sub(curdate(), INTERVAL 1 DAY), 'dynamic-2a'
            UNION ALL SELECT 5, date_sub(curdate(), INTERVAL 1 DAY), 'dynamic-2b'
            UNION ALL SELECT 6, curdate(), 'dynamic-3a'
            UNION ALL SELECT 7, curdate(), 'dynamic-3b'
            UNION ALL SELECT 8, date_add(curdate(), INTERVAL 1 DAY), 'dynamic-4'
            UNION ALL SELECT 9, date_add(curdate(), INTERVAL 2 DAY), 'dynamic-5'
            UNION ALL SELECT 10, date_add(curdate(), INTERVAL 3 DAY), 'dynamic-6'
        """
        sql "SYNC"

        def rangeCount = sql "SELECT COUNT(*) FROM test_cloud_show_inverted_format_range"
        def listCount = sql "SELECT COUNT(*) FROM test_cloud_show_inverted_format_list"
        def autoCount = sql "SELECT COUNT(*) FROM test_cloud_show_inverted_format_auto"
        def dynamicCount = sql "SELECT COUNT(*) FROM test_cloud_show_inverted_format_dynamic"
        assertEquals(9L, rangeCount[0][0])
        assertEquals(6L, listCount[0][0])
        assertEquals(6L, autoCount[0][0])
        assertEquals(10L, dynamicCount[0][0])

        assertPartitionFormats("test_cloud_show_inverted_format_range", 3, "V3")
        assertPartitionFormats("test_cloud_show_inverted_format_list", 3, "V2")
        assertPartitionFormats("test_cloud_show_inverted_format_auto", 3, "V3")
        assertPartitionFormats("test_cloud_show_inverted_format_dynamic", 7, "V3")

        sql "DROP TABLE IF EXISTS test_cloud_show_inverted_format_snii"
        sql """
            CREATE TABLE test_cloud_show_inverted_format_snii (
                k INT,
                v VARCHAR(20),
                INDEX idx_v (v) USING INVERTED
            )
            DUPLICATE KEY(k)
            PARTITION BY RANGE(k) (
                PARTITION p_v2 VALUES [("0"), ("10"))
            )
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "inverted_index_storage_format" = "V2"
            )
        """
        sql """ALTER TABLE test_cloud_show_inverted_format_snii
                SET ("partition.inverted_index_storage_format" = "SNII")"""
        sql """ALTER TABLE test_cloud_show_inverted_format_snii
                ADD PARTITION p_snii VALUES [("10"), ("20"))"""
        def sniiPartitions = sql_return_maparray("SHOW PARTITIONS FROM test_cloud_show_inverted_format_snii")
        assertEquals("V2", sniiPartitions.find { it.PartitionName == "p_v2" }.InvertedIndexStorageFormat)
        assertEquals("SNII", sniiPartitions.find { it.PartitionName == "p_snii" }.InvertedIndexStorageFormat)

    }
}
