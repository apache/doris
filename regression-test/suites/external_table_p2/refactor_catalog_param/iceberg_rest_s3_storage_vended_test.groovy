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

suite("iceberg_rest_s3_storage_vended_test", "p2,external") {
    def testQueryAndInsert = { String catalog_name, String db_name, String prefix ->
        def dbResult = sql """
            show databases  like "${db_name}";
        """
        assert dbResult.size() == 1

        sql """
            use ${db_name};
        """
        // =======  BASIC TABLE OPERATIONS TEST  =======
        def table_name = prefix + "_table"
        sql """
            CREATE TABLE ${table_name} (
            user_id            BIGINT       NOT NULL COMMENT "user id",
            name               VARCHAR(20)           COMMENT "name",
            age                INT                   COMMENT "age"
        );
        """
        sql """
            insert into ${table_name} values (1, 'a', 10);
        """
        // query
        def queryResult = sql """
            SELECT * FROM ${table_name};
        """
        assert queryResult.size() == 1

        // =======  BRANCH/TAG TEST  =======
        def branch_name = prefix + "_branch"
        def tag_name = prefix + "_tag"
        sql """
            ALTER TABLE ${table_name} CREATE BRANCH ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} CREATE TAG ${tag_name};
        """
        sql """
            INSERT OVERWRITE TABLE ${table_name} VALUES (1, 'a', 10),(2, 'b', 20), (3, 'c', 30)
        """
        def originalQueryResult = sql """
            SELECT * FROM ${table_name};
        """
        assert originalQueryResult.size() == 3
        sql """
            insert into ${table_name}@branch(${branch_name}) values (4, 'd', 40)
        """
        def branchQueryResult = sql """
            SELECT * FROM ${table_name}@branch(${branch_name});
        """
        assert branchQueryResult.size() == 2


        def tagQueryResult = sql """
            SELECT * FROM ${table_name}@tag(${tag_name});
        """
        assert tagQueryResult.size() == 1

        // Note: Tags are read-only in Iceberg, only branches support write operations

        sql """
            ALTER TABLE ${table_name} drop branch ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} drop tag ${tag_name};
        """
        // =======  SYSTEM TABLES TEST  =======
        // Test $files system table
        def files_result = sql """
        SELECT * FROM ${table_name}\$files;
    """
        assertTrue(!files_result.isEmpty())

        // Test $entries system table
        def entries_result = sql """
        SELECT * FROM ${table_name}\$entries;
    """
        assertTrue(!entries_result.isEmpty())

        // Test $history system table
        def history_result = sql """
        SELECT * FROM ${table_name}\$history;
    """
        assertTrue(!history_result.isEmpty())

        // Test $manifests system table
        def manifests_result = sql """
        SELECT * FROM ${table_name}\$manifests;
    """
        assertTrue(!manifests_result.isEmpty())

        // Test $metadata_log_entries system table
        def metadata_log_result = sql """
        SELECT * FROM ${table_name}\$metadata_log_entries;
    """
        assertTrue(!metadata_log_result.isEmpty())

        // An unpartitioned table has a single partition entry.
        assertEquals(1, sql("SELECT * FROM ${table_name}\$partitions").size())

        // Test $refs system table
        def refs_result = sql """
        SELECT * FROM ${table_name}\$refs;
    """
        assertTrue(!refs_result.isEmpty())

        // Test $snapshots system table
        def snapshots_result = sql """
        SELECT * FROM ${table_name}\$snapshots;
    """
        assertTrue(!snapshots_result.isEmpty())

        // =======  TIME TRAVEL TEST  =======
        def iceberg_meta_result = sql """
        SELECT snapshot_id FROM ${catalog_name}.${db_name}.${table_name}\$snapshots WHERE parent_id IS NULL;
        """
        def first_snapshot_id = iceberg_meta_result.get(0).get(0);
        def time_travel = sql """
        SELECT * FROM ${table_name} FOR VERSION AS OF ${first_snapshot_id};
        """
        assertEquals([[1L, "a", 10]], time_travel)


        sql """
            DROP TABLE ${table_name};
        """

        // =======  PARTITION TABLE TEST  =======
        table_name = prefix + "_partition_table"
        sql """
            CREATE TABLE ${table_name} (
              `ts` DATETIME COMMENT 'ts',
              `col1` BOOLEAN COMMENT 'col1',
              `col2` INT COMMENT 'col2',
              `col3` BIGINT COMMENT 'col3',
              `col4` FLOAT COMMENT 'col4',
              `col5` DOUBLE COMMENT 'col5',
              `col6` DECIMAL(9,4) COMMENT 'col6',
              `col7` STRING COMMENT 'col7',
              `col8` DATE COMMENT 'col8',
              `col9` DATETIME COMMENT 'col9',
              `pt1` STRING COMMENT 'pt1',
              `pt2` STRING COMMENT 'pt2'
            )
            PARTITION BY LIST (day(ts), pt1, pt2) ()
            PROPERTIES (
              'write-format'='orc',
              'compression-codec'='zlib'
            );
        """

        sql """
            INSERT OVERWRITE  TABLE ${table_name} values 
            ('2023-01-01 00:00:00', true, 1, 1, 1.0, 1.0, 1.0000, '1', '2023-01-01', '2023-01-01 00:00:00', 'a', '1'),
            ('2023-01-02 00:00:00', false, 2, 2, 2.0, 2.0, 2.0000, '2', '2023-01-02', '2023-01-02 00:00:00', 'b', '2'),
            ('2023-01-03 00:00:00', true, 3, 3, 3.0, 3.0, 3.0000, '3', '2023-01-03', '2023-01-03 00:00:00', 'c', '3');
        """
        def partitionQueryResult = sql """
            SELECT * FROM ${table_name} WHERE pt1='a' and pt2='1';
        """
        assert partitionQueryResult.size() == 1

        // =======  PARTITION TABLE BRANCH/TAG TEST  =======
        branch_name = prefix + "_partition_branch"
        tag_name = prefix + "_partition_tag"

        sql """
            ALTER TABLE ${table_name} CREATE BRANCH ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} CREATE TAG ${tag_name};
        """

        // Partition table branch write operation
        sql """
            insert into ${table_name}@branch(${branch_name}) values ('2023-01-04 00:00:00', false, 4, 4, 4.0, 4.0, 4.0000, '4', '2023-01-04', '2023-01-04 00:00:00', 'd', '4')
        """

        def partitionBranchResult = sql """
            SELECT * FROM ${table_name}@branch(${branch_name}) ORDER BY col2;
        """
        assertEquals([1, 2, 3, 4], partitionBranchResult.collect { it[2] as int })

        def partitionTagResult = sql """
            SELECT * FROM ${table_name}@tag(${tag_name}) ORDER BY col2;
        """
        assertEquals([1, 2, 3], partitionTagResult.collect { it[2] as int })

        // Test partition table system tables
        def partition_files_result = sql """
            SELECT * FROM ${table_name}\$partitions;
        """
        assertEquals(3, partition_files_result.size())

        sql """
            ALTER TABLE ${table_name} drop branch ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} drop tag ${tag_name};
        """

        sql """
            DROP TABLE ${table_name};
        """

    }

    // Use a separate opt-in because the general external suite may only have a local REST service.
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergVendedStorageTest"))) {
        logger.info("SKIP multi-cloud REST vending (enableIcebergVendedStorageTest is off)")
        return
    }
    String host = requireConf("externalEnvIp")
    ["oss", "cos", "s3", "s3a"].each { scheme ->
        String provider = scheme == "s3a" ? "s3" : scheme
        String port = requireConf("iceberg_rest_uri_port_${provider}")
        String bucket = requireConf(provider == "s3" ? "awsBucket" : "${provider}Bucket")
        String protocol = scheme == "s3a" ? "s3a" : "s3"
        // Create a unique namespace so a failing run cannot replace unrelated test data.
        String prefix = "iceberg_rest_on_${scheme}_vended"
        String suffix = UUID.randomUUID().toString().replace("-", "")
        String catalog = "${prefix}_${suffix}"
        String database = "vended_${suffix}"
        sql """CREATE CATALOG ${catalog} PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'iceberg.rest.uri'='http://${host}:${port}',
            'iceberg.rest.vended-credentials-enabled'='true',
            'warehouse'='${protocol}://${bucket}/iceberg_rest_warehouse'
        )"""
        try {
            sql "SWITCH ${catalog}"
            sql "CREATE DATABASE ${database}"
            try {
                testQueryAndInsert(catalog, database, prefix)
            } finally {
                sql "DROP DATABASE IF EXISTS ${database} FORCE"
            }
            assertTrue(sql("SHOW DATABASES LIKE '${database}'").isEmpty())
        } finally {
            sql "SWITCH internal"
            sql "DROP CATALOG ${catalog}"
        }
    }
}
