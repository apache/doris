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

// Regression test for: BE SIGSEGV in MergeSorterState when writing to a
// sorted Iceberg table with data large enough to trigger multiple file flushes.
// MergeSorterState::reset() was not clearing _queue between flush cycles,
// leaving stale cursors that caused a null pointer dereference in
// update_batch_size() on the next flush.

suite("test_iceberg_write_sorted_order", "p0,external") {

    def test_sorted_write_multi_flush = { String catalog_name ->
        sql """ DROP TABLE IF EXISTS test_iceberg_sorted_write """
        sql """
            CREATE TABLE test_iceberg_sorted_write (
                id     INT,
                name   STRING,
                value  DOUBLE
            ) ENGINE = iceberg
            ORDER BY (id ASC)
            PROPERTIES (
                "compression-codec" = "zstd",
                "write-format" = "parquet"
            )
        """

        sql """
            INSERT INTO test_iceberg_sorted_write
            SELECT number,
                   concat('name_', cast(number AS STRING)),
                   number * 1.5
            FROM numbers("number" = "10000")
        """

        def files = sql """ SELECT count(*), sum(record_count), min(record_count)
                            FROM test_iceberg_sorted_write\$files """
        def file_count  = files[0][0].toLong()
        def total_rows  = files[0][1].toLong()
        def min_rows    = files[0][2].toLong()

        assertTrue(file_count > 1L,  "Expected multiple files from multi-flush write, got ${file_count}")
        assertEquals(10000L, total_rows)
        assertTrue(min_rows > 0L, "Expected every sorted data file to contain rows")

        sql """ DROP TABLE IF EXISTS test_iceberg_sorted_write """
    }

    String enabled = context.config.otherConfigs.get("enableHiveTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable Hive test.")
        return
    }

    // Send two full blocks to the same writer so each crosses the flush threshold.
    // A short tail arriving first could otherwise share a single flush with the larger block.
    sql """ SET batch_size = 5000 """
    sql """ SET parallel_pipeline_task_num = 1 """
    sql """ SET enable_local_exchange = false """
    sql """ SET iceberg_write_target_file_size_bytes = 51200 """

    for (String hivePrefix : ["hive2", "hive3"]) {
        setHivePrefix(hivePrefix)
        try {
            String hms_port      = context.config.otherConfigs.get(hivePrefix + "HmsPort")
            String hdfs_port     = context.config.otherConfigs.get(hivePrefix + "HdfsPort")
            String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
            String catalog_name  = "test_iceberg_sorted_write_${hivePrefix}"

            sql """ DROP CATALOG IF EXISTS ${catalog_name} """
            sql """
                CREATE CATALOG IF NOT EXISTS ${catalog_name} PROPERTIES (
                    'type'                 = 'iceberg',
                    'iceberg.catalog.type' = 'hms',
                    'hive.metastore.uris'  = 'thrift://${externalEnvIp}:${hms_port}',
                    'fs.defaultFS'         = 'hdfs://${externalEnvIp}:${hdfs_port}',
                    'use_meta_cache'       = 'true'
                )
            """

            sql """ DROP DATABASE IF EXISTS `${catalog_name}`.`sorted_write_test` """
            sql """ CREATE DATABASE `${catalog_name}`.`sorted_write_test` """
            sql """ USE `${catalog_name}`.`sorted_write_test` """

            sql """ SET enable_fallback_to_original_planner = false """

            test_sorted_write_multi_flush(catalog_name)

            sql """ DROP DATABASE IF EXISTS `${catalog_name}`.`sorted_write_test` """
            sql """ DROP CATALOG IF EXISTS ${catalog_name} """
        } finally {
        }
    }
}
