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

suite("test_mc_write_static_partitions", "p2,external,maxcompute,external_remote,external_remote_maxcompute") {
    String enabled = context.config.otherConfigs.get("enableMaxComputeTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable MaxCompute test.")
        return
    }

    String endpoint = context.config.otherConfigs.get("mcEndpoint")
    assertTrue(endpoint != null && !endpoint.trim().isEmpty(),
            "Configure mcEndpoint before enabling MaxCompute suites")
    String ak = context.config.otherConfigs.get("ak")
    String sk = context.config.otherConfigs.get("sk")
    String mc_catalog_name = "test_mc_write_static_partitions"
    String defaultProject = context.config.otherConfigs.get("mcWriteProject") ?: "mc_doris_test_write"

    sql """drop catalog if exists ${mc_catalog_name}"""
    sql """
    CREATE CATALOG IF NOT EXISTS ${mc_catalog_name} PROPERTIES (
        "type" = "max_compute",
        "mc.default.project" = "${defaultProject}",
        "mc.access_key" = "${ak}",
        "mc.secret_key" = "${sk}",
        "mc.endpoint" = "${endpoint}",
        "mc.quota" = "pay-as-you-go",
        "mc.enable.namespace.schema" = "true"
    );
    """

    sql """switch ${mc_catalog_name}"""

    def uuid = UUID.randomUUID().toString().replace("-", "").substring(0, 8)
    String db = "mc_write_sp_${uuid}"

    sql """drop database if exists ${db}"""
    sql """create database ${db}"""
    sql """use ${db}"""

    try {
        // Test 1: Single partition column static partition INSERT INTO
        String tb1 = "static_single_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb1}"""
        sql """
        CREATE TABLE ${tb1} (
            id INT,
            name STRING,
            ds STRING
        ) PARTITION BY (ds)()
        """
        sql """INSERT INTO ${tb1} PARTITION(ds='20250101') VALUES (1, 'a'), (2, 'b')"""
        sql """INSERT INTO ${tb1} PARTITION(ds='20250102') VALUES (3, 'c')"""
        order_qt_static_single_all """ SELECT * FROM ${tb1} """
        order_qt_static_single_p1 """ SELECT * FROM ${tb1} WHERE ds = '20250101' """
        order_qt_static_single_p2 """ SELECT * FROM ${tb1} WHERE ds = '20250102' """

        // Explain: static partition INSERT should NOT have SORT node
        explain {
            sql("INSERT INTO ${tb1} PARTITION(ds='20250103') VALUES (4, 'd')")
            notContains "SORT"
        }
        // Explain: static partition INSERT OVERWRITE should NOT have SORT node
        explain {
            sql("INSERT OVERWRITE TABLE ${tb1} PARTITION(ds='20250101') VALUES (5, 'e')")
            notContains "SORT"
        }

        // Test 2: Multi-level partition columns static partition INSERT INTO
        String tb2 = "static_multi_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb2}"""
        sql """
        CREATE TABLE ${tb2} (
            id INT,
            val STRING,
            ds STRING,
            region STRING
        ) PARTITION BY (ds, region)()
        """
        sql """INSERT INTO ${tb2} PARTITION(ds='20250101', region='bj') VALUES (1, 'v1'), (2, 'v2')"""
        sql """INSERT INTO ${tb2} PARTITION(ds='20250101', region='sh') VALUES (3, 'v3')"""
        order_qt_static_multi_all """ SELECT * FROM ${tb2} """
        order_qt_static_multi_bj """ SELECT * FROM ${tb2} WHERE region = 'bj' """

        // Explain: all partition columns statically specified should NOT have SORT node
        explain {
            sql("INSERT INTO ${tb2} PARTITION(ds='20250102', region='gz') VALUES (4, 'v4')")
            notContains "SORT"
        }

        test {
            sql """ INSERT INTO ${tb2} PARTITION(ds='20250101', region='bj', ds='20250102') VALUES (1, 'v1'), (2, 'v2');"""
            exception "Duplicate partition column: ds"
        }

        // Test 3: Static partition INSERT INTO SELECT
        String tb3_src = "src_part_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb3_src}"""
        sql """
        CREATE TABLE ${tb3_src} (
            id INT,
            name STRING,
            ds STRING
        ) PARTITION BY (ds)()
        """
        sql """INSERT INTO ${tb3_src} VALUES (1, 'a', '20250101'), (2, 'b', '20250102')"""

        String tb3_dst = "dst_static_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb3_dst}"""
        sql """
        CREATE TABLE ${tb3_dst} (
            id INT,
            name STRING,
            ds STRING
        ) PARTITION BY (ds)()
        """
        sql """INSERT INTO ${tb3_dst} PARTITION(ds='20250201') SELECT id, name FROM ${tb3_src}"""
        order_qt_static_select """ SELECT * FROM ${tb3_dst} """

        // Explain: static partition INSERT INTO SELECT should NOT have SORT node
        explain {
            sql("INSERT INTO ${tb3_dst} PARTITION(ds='20250202') SELECT id, name FROM ${tb3_src}")
            notContains "SORT"
        }

        // Test 4: INSERT OVERWRITE static partition
        String tb4 = "overwrite_part_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb4}"""
        sql """
        CREATE TABLE ${tb4} (
            id INT,
            name STRING,
            ds STRING
        ) PARTITION BY (ds)()
        """
        sql """INSERT INTO ${tb4} PARTITION(ds='20250101') VALUES (1, 'old1'), (2, 'old2')"""
        sql """INSERT INTO ${tb4} PARTITION(ds='20250102') VALUES (3, 'keep')"""
        sql """INSERT OVERWRITE TABLE ${tb4} PARTITION(ds='20250101') VALUES (10, 'new1')"""
        order_qt_overwrite_all """ SELECT * FROM ${tb4} """
        order_qt_overwrite_p1 """ SELECT * FROM ${tb4} WHERE ds = '20250101' """
        order_qt_overwrite_p2 """ SELECT * FROM ${tb4} WHERE ds = '20250102' """

        // Explain prints a parent before its child, so a VSORT index that precedes the VEXCHANGE index
        // means the exchange feeds the sort: rows are shuffled by the partition columns and then sorted
        // inside each final writer stream. A VMERGING-EXCHANGE would be the extra global sort that
        // MaxCompute dynamic-partition writes must not have -- its merging receiver can deadlock against
        // local-channel backpressure and hang the INSERT until the client-side socket times out.
        def checkPartitionShuffleThenSort = { String explainString ->
            int sortIndex = explainString.indexOf(":VSORT")
            int exchangeIndex = explainString.indexOf(":VEXCHANGE")
            sortIndex >= 0 && exchangeIndex > sortIndex
                    && !explainString.contains("VMERGING-EXCHANGE")
        }

        // Test 5: Dynamic partition regression (ensure not broken)
        // Dynamic partition: partition column 'ds' is in the data, SORT node IS expected
        String tb5 = "dynamic_reg_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb5}"""
        sql """
        CREATE TABLE ${tb5} (
            id INT,
            name STRING,
            ds STRING
        ) PARTITION BY (ds)()
        """
        sql """INSERT INTO ${tb5} VALUES (1, 'a', '20250101'), (2, 'b', '20250102')"""
        order_qt_dynamic_regression """ SELECT * FROM ${tb5} """

        // Dynamic partition writes need a partition shuffle followed by a local sort, and no merging
        // exchange (its merging receiver can deadlock against local-channel backpressure).
        explain {
            sql("INSERT INTO ${tb5} VALUES (3, 'c', '20250103')")
            check { explainString -> checkPartitionShuffleThenSort(explainString) }
        }
        // Explain: dynamic partition INSERT INTO SELECT must use the same non-merging plan shape.
        explain {
            sql("INSERT INTO ${tb5} SELECT * FROM ${tb3_src}")
            check { explainString -> checkPartitionShuffleThenSort(explainString) }
        }

        // Test 6: INSERT OVERWRITE non-partitioned table
        String tb6 = "overwrite_nopart_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb6}"""
        sql """
        CREATE TABLE ${tb6} (
            id INT,
            name STRING
        )
        """
        sql """INSERT INTO ${tb6} VALUES (1, 'old')"""
        sql """INSERT OVERWRITE TABLE ${tb6} VALUES (2, 'new')"""
        order_qt_overwrite_no_part """ SELECT * FROM ${tb6} """

        // Explain: non-partitioned table INSERT should NOT have SORT node
        explain {
            sql("INSERT INTO ${tb6} VALUES (3, 'val')")
            notContains "SORT"
        }
        // Explain: non-partitioned table INSERT OVERWRITE should NOT have SORT node
        explain {
            sql("INSERT OVERWRITE TABLE ${tb6} VALUES (4, 'val2')")
            notContains "SORT"
        }

        // Test 7: Multi-level partition with partial static (only some partition cols specified)
        // When only some partition columns are statically specified (partial static),
        // the remaining partition columns are dynamic, so SORT node IS expected
        String tb7 = "partial_static_${uuid}"
        sql """DROP TABLE IF EXISTS ${tb7}"""
        sql """
        CREATE TABLE ${tb7} (
            id INT,
            val STRING,
            ds STRING,
            region STRING
        ) PARTITION BY (ds, region)()
        """
        // A remaining dynamic partition column also requires shuffle followed by local sort.
        explain {
            sql("INSERT INTO ${tb7} PARTITION(ds='20250101') VALUES (1, 'v1', 'bj')")
            check { explainString -> checkPartitionShuffleThenSort(explainString) }
        }
        // Explain: all static partition should NOT have SORT node
        explain {
            sql("INSERT INTO ${tb7} PARTITION(ds='20250101', region='bj') VALUES (1, 'v1')")
            notContains "SORT"
        }
    } finally {
        sql """drop database if exists ${mc_catalog_name}.${db}"""
    }
}
