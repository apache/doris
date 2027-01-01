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

suite("create_ann_index_test") {
    sql "set enable_segment_limit_pushdown=true;"
    sql "drop table if exists tbl_not_null"
    sql """
    CREATE TABLE `tbl_not_null` (
      `id` int NOT NULL COMMENT "",
      `embedding` array<float> NOT NULL COMMENT ""
    ) ENGINE=OLAP
    DUPLICATE KEY(`id`) COMMENT "OLAP"
    DISTRIBUTED BY HASH(`id`) BUCKETS 2
    PROPERTIES (
      "replication_num" = "1"
    );
    """

    // Test that CREATE INDEX for ANN is supported
    sql """
    CREATE INDEX idx_test_ann ON tbl_not_null(`embedding`) USING ANN PROPERTIES(
        "index_type"="hnsw",
        "metric_type"="l2_distance",
        "dim"="1"
    );
    """

    def ann = """(embedding) USING ANN PROPERTIES (
        "index_type"="hnsw", "metric_type"="l2_distance", "dim"="128"
    )"""
    def mixedAlter = "DROP INDEX idx_missing, ADD INDEX IF NOT EXISTS idx_test_ann ${ann}"

    // CloudPropertyAnalyzer forces light_schema_change=true in cloud mode.
    if (!isCloudMode()) {
        sql "DROP TABLE IF EXISTS tbl_ann_no_light_schema_change"
        test {
            sql """
                CREATE TABLE tbl_ann_no_light_schema_change (
                    id INT NOT NULL,
                    embedding ARRAY<FLOAT> NOT NULL,
                    INDEX idx_ann ${ann}
                ) UNIQUE KEY(id)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                            "light_schema_change"="false")
            """
            exception "ANN indexes require light_schema_change = true"
        }

        sql """
            CREATE TABLE tbl_ann_no_light_schema_change (
                id INT NOT NULL,
                bf INT,
                embedding ARRAY<FLOAT> NOT NULL,
                INDEX idx_test_ann (id) USING INVERTED
            ) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num"="1", "light_schema_change"="false", "bloom_filter_columns"="bf")
        """
        test {
            sql "CREATE INDEX idx_ann ON tbl_ann_no_light_schema_change ${ann}"
            exception "ANN indexes require light_schema_change = true"
        }
        test {
            sql "ALTER TABLE tbl_ann_no_light_schema_change ADD INDEX IF NOT EXISTS idx_ann ${ann}"
            exception "ANN indexes require light_schema_change = true"
        }

        // The table prerequisite takes precedence over both duplicate and missing index checks.
        test {
            sql "CREATE INDEX IF NOT EXISTS idx_test_ann ON tbl_ann_no_light_schema_change ${ann}"
            exception "ANN indexes require light_schema_change = true"
        }
        test {
            sql "ALTER TABLE tbl_ann_no_light_schema_change ${mixedAlter}"
            exception "ANN indexes require light_schema_change = true"
        }

        // A rejected ADD INDEX must leave the bloom filter on bf intact.
        def originalDdl = master_sql("SHOW CREATE TABLE tbl_ann_no_light_schema_change")[0][1]
        test {
            sql "ALTER TABLE tbl_ann_no_light_schema_change DROP COLUMN bf, ADD INDEX idx_ann ${ann}"
            exception "ANN indexes require light_schema_change = true"
        }
        assertEquals(originalDdl, master_sql("SHOW CREATE TABLE tbl_ann_no_light_schema_change")[0][1])
    }

    sql "drop table if exists tbl_mor_without_ann"
    sql """
    CREATE TABLE `tbl_mor_without_ann` (
      `id` int NOT NULL COMMENT "",
      `embedding` array<float> NOT NULL COMMENT ""
    ) ENGINE=OLAP
    UNIQUE KEY(`id`) COMMENT "OLAP"
    DISTRIBUTED BY HASH(`id`) BUCKETS 2
    PROPERTIES (
      "replication_num" = "1",
      "enable_unique_key_merge_on_write" = "false"
    );
    """

    test {
        sql """
        CREATE INDEX idx_test_ann_on_mor ON tbl_mor_without_ann(`embedding`) USING ANN PROPERTIES(
            "index_type"="hnsw",
            "metric_type"="l2_distance",
            "dim"="1"
        );
        """
        exception "ANN index can only be built on table with DUP_KEYS or UNIQUE_KEYS with merge-on-write enabled"
    }

    // Test cases for creating tables with ANN indexes

    // 1. Case for nullable column
    sql "drop table if exists tbl_nullable_ann"
    test {
        sql """
            CREATE TABLE tbl_nullable_ann (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NULL COMMENT "",
                INDEX idx_nullable_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance",
                    "dim"="1"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "ANN index must be built on a column that is not nullable"
    }

    // 2. Invalid properties cases
    // dim is not a positive integer
    sql "drop table if exists tbl_ann_invalid_dim"
    test {
        sql """
            CREATE TABLE tbl_ann_invalid_dim (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance",
                    "dim"="-1"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "dim of ann index must be a positive integer"
    }

    // dim is not a number
    sql "drop table if exists tbl_ann_invalid_dim_str"
    test {
        sql """
            CREATE TABLE tbl_ann_invalid_dim_str (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance",
                    "dim"="abc"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "dim of ann index must be a positive integer"
    }

    // dim is missing
    sql "drop table if exists tbl_ann_missing_dim"
    test {
        sql """
            CREATE TABLE tbl_ann_missing_dim (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "dim of ann index must be specified"
    }

    // index_type is missing
    sql "drop table if exists tbl_ann_missing_index_type"
    test {
        sql """
            CREATE TABLE tbl_ann_missing_index_type (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "metric_type"="l2_distance",
                    "dim"="1"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "index_type of ann index be specified."
    }

    // metric_type is missing
    sql "drop table if exists tbl_ann_missing_metric_type"
    test {
        sql """
            CREATE TABLE tbl_ann_missing_metric_type (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "dim"="1"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "metric_type of ann index must be specified."
    }

    // index_type is incorrect
    sql "drop table if exists tbl_ann_invalid_index_type"
    test {
        sql """
            CREATE TABLE tbl_ann_invalid_index_type (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="unknown",
                    "metric_type"="l2_distance",
                    "dim"="1"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "only support ann index with type hnsw, ivf or ivf_on_disk"
    }

    // metric_type is incorrect
    sql "drop table if exists tbl_ann_invalid_metric_type"
    test {
        sql """
            CREATE TABLE tbl_ann_invalid_metric_type (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="cosine",
                    "dim"="1"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "only support ann index with metric l2_distance or inner_product"
    }

    // 不支持的属性 quantization (已移除)
    sql "drop table if exists tbl_ann_invalid_quantization"
    test {
        sql """
            CREATE TABLE tbl_ann_invalid_quantization (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance",
                    "dim"="1",
                    "quantization"="flat"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "unknown ann index property"
    }

    // Unknown property
    sql "drop table if exists tbl_ann_unknown_property"
    test {
        sql """
            CREATE TABLE tbl_ann_unknown_property (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance",
                    "dim"="1",
                    "unknown"="xxx"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """
        exception "unknown ann index property: unknown"
    }

    // 3. Valid CREATE TABLE with ANN index (l2_distance)
    sql "drop table if exists tbl_ann_valid_l2"
    sql """
        CREATE TABLE tbl_ann_valid_l2 (
            id INT NOT NULL COMMENT "",
            embedding ARRAY<FLOAT> NOT NULL COMMENT "",
            INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                "index_type"="hnsw",
                "metric_type"="l2_distance",
                "dim"="128"
            )
        ) ENGINE=OLAP
        DUPLICATE KEY(id) COMMENT "OLAP"
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1"
        );
    """

    // With light schema change enabled, the original clause order and IF NOT EXISTS apply.
    sql "CREATE INDEX IF NOT EXISTS idx_test_ann ON tbl_ann_valid_l2 ${ann}"
    test {
        sql "ALTER TABLE tbl_ann_valid_l2 ${mixedAlter}"
        exception "index idx_missing does not exist"
    }

    // 4. Valid CREATE TABLE with ANN index (inner_product)
    sql "drop table if exists tbl_ann_valid_inner_product"
    sql """
        CREATE TABLE tbl_ann_valid_inner_product (
            id INT NOT NULL COMMENT "",
            embedding ARRAY<FLOAT> NOT NULL COMMENT "",
            INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                "index_type"="hnsw",
                "metric_type"="inner_product",
                "dim"="128"
            )
        ) ENGINE=OLAP
        DUPLICATE KEY(id) COMMENT "OLAP"
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1"
        );
    """

    sql "drop table if exists tbl_ann_on_mow"
    sql """
        CREATE TABLE tbl_ann_on_mow (
            id INT NOT NULL COMMENT "",
            embedding ARRAY<FLOAT> NOT NULL COMMENT "",
            INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                "index_type"="hnsw",
                "metric_type"="inner_product",
                "dim"="128"
            )
        ) ENGINE=OLAP
        UNIQUE KEY(id) COMMENT "OLAP"
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true"
        );
    """

    sql "drop table if exists tbl_efconstruction"
    sql """
        CREATE TABLE tbl_efconstruction (
            id INT NOT NULL COMMENT "",
            embedding ARRAY<FLOAT> NOT NULL COMMENT "",
            INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                "index_type"="hnsw",
                "metric_type"="inner_product",
                "dim"="128",
                "ef_construction"="41"
            )
        ) ENGINE=OLAP
        DUPLICATE KEY(id) COMMENT "OLAP"
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1"
        );
    """

    sql "drop table if exists tbl_efconstruction"

    test {
        sql """
            CREATE TABLE tbl_efconstruction (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="inner_product",
                    "dim"="128",
                    "ef_construction"="-41"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );
        """

        exception "ef_construction of ann index must be a positive integer"
    }

    sql "drop table if exists tbl_index_file_v1"
    test {
        sql """
            CREATE TABLE tbl_index_file_v1 (
                id INT NOT NULL COMMENT "",
                embedding ARRAY<FLOAT> NOT NULL COMMENT "",
                INDEX idx_test_ann (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw",
                    "metric_type"="inner_product",
                    "dim"="128",
                    "ef_construction"="41"
                )
            ) ENGINE=OLAP
            DUPLICATE KEY(id) COMMENT "OLAP"
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1",
                "inverted_index_storage_format" = "V1"
            );
        """

        exception "Inverted index V1 is deprecated and no longer allowed for new index creation."
    }

    // CREATE INDEX with ivf_on_disk type on existing table
    sql "drop table if exists tbl_ann_ivf_on_disk_create_idx"
    sql """
        CREATE TABLE tbl_ann_ivf_on_disk_create_idx (
            id INT NOT NULL COMMENT "",
            embedding ARRAY<FLOAT> NOT NULL COMMENT ""
        ) ENGINE=OLAP
        DUPLICATE KEY(id) COMMENT "OLAP"
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1"
        );
    """
    sql """
        CREATE INDEX idx_ivf_on_disk ON tbl_ann_ivf_on_disk_create_idx (`embedding`) USING ANN PROPERTIES(
            "index_type"="ivf_on_disk",
            "metric_type"="l2_distance",
            "dim"="128",
            "nlist"="64"
        );
    """
}
