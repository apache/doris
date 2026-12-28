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

// Doris pads a CHAR(n) value written into a Paimon table with spaces to n characters, as Spark and Flink do, so
// that a key written by Doris and by Spark is one row of a primary-key table. Doris reads a value back as it is
// stored, trailing spaces included, which the queries below show between brackets.
suite("test_paimon_write_char_padding", "p0,external,paimon") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable paimon test.")
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalogName = "test_pw_char_padding_catalog"
    String dbName = "test_pw_char_padding_db"

    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.${dbName};

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_pk;
        CREATE TABLE paimon.${dbName}.t_char_pk (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '1'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_nested;
        CREATE TABLE paimon.${dbName}.t_char_nested (
            id INT, arr ARRAY<CHAR(3)>, m MAP<CHAR(2), CHAR(3)>, s STRUCT<code: CHAR(3), n: INT>
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_part;
        CREATE TABLE paimon.${dbName}.t_char_part (
            id INT, p CHAR(3)
        ) USING paimon
        PARTITIONED BY (p);

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_bucketed;
        CREATE TABLE paimon.${dbName}.t_char_bucketed (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '4',
            'changelog-producer' = 'full-compaction'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_rowkind;
        CREATE TABLE paimon.${dbName}.t_char_rowkind (
            id INT, rk CHAR(3), code CHAR(3)
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1',
            'rowkind.field' = 'rk'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_rowkind_part;
        CREATE TABLE paimon.${dbName}.t_char_rowkind_part (
            id INT, rk CHAR(3)
        ) USING paimon
        PARTITIONED BY (rk)
        TBLPROPERTIES (
            'primary-key' = 'id,rk',
            'bucket' = '1',
            'rowkind.field' = 'rk'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_merge;
        CREATE TABLE paimon.${dbName}.t_char_merge (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '1'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_bucketed;
        CREATE TABLE paimon.${dbName}.t_char_orc_bucketed (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '4',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_bucketed_fc;
        CREATE TABLE paimon.${dbName}.t_char_orc_bucketed_fc (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '4',
            'file.format' = 'orc',
            'changelog-producer' = 'full-compaction'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_spark;
        CREATE TABLE paimon.${dbName}.t_char_orc_spark (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '4',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_spark_one_bucket;
        CREATE TABLE paimon.${dbName}.t_char_orc_spark_one_bucket (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '1',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_spark_dynamic;
        CREATE TABLE paimon.${dbName}.t_char_orc_spark_dynamic (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '-1',
            'dynamic-bucket.target-row-num' = '1',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_spark_merge;
        CREATE TABLE paimon.${dbName}.t_char_orc_spark_merge (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '4',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_cross_partition;
        CREATE TABLE paimon.${dbName}.t_char_orc_cross_partition (
            c CHAR(3), v INT, p STRING
        ) USING paimon
        PARTITIONED BY (p)
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '-1',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_partition_key_merge;
        CREATE TABLE paimon.${dbName}.t_char_orc_partition_key_merge (
            c CHAR(3), v INT, p CHAR(3)
        ) USING paimon
        PARTITIONED BY (p)
        TBLPROPERTIES (
            'primary-key' = 'c,p',
            'bucket' = '1',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_avro_level0_merge;
        CREATE TABLE paimon.${dbName}.t_char_avro_level0_merge (
            c CHAR(3), v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '1',
            'file.format' = 'orc',
            'file.format.per.level' = '0:avro'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_orc_spark_rowkind;
        CREATE TABLE paimon.${dbName}.t_char_orc_spark_rowkind (
            c CHAR(3), rk STRING, v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '4',
            'rowkind.field' = 'rk',
            'file.format' = 'orc'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_rowkind_key;
        CREATE TABLE paimon.${dbName}.t_char_rowkind_key (
            c CHAR(3), rk STRING, v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '1',
            'rowkind.field' = 'rk'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_map_avro;
        CREATE TABLE paimon.${dbName}.t_char_map_avro (
            id INT, m MAP<CHAR(2), INT>
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1',
            'file.format' = 'avro'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_rowkind_default;
        CREATE TABLE paimon.${dbName}.t_char_rowkind_default (
            c CHAR(3), rk STRING DEFAULT '+I', v INT
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'c',
            'bucket' = '1',
            'rowkind.field' = 'rk'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_rowkind_overwrite;
        CREATE TABLE paimon.${dbName}.t_char_rowkind_overwrite (
            id INT, p CHAR(3), rk STRING, v INT
        ) USING paimon
        PARTITIONED BY (p)
        TBLPROPERTIES (
            'primary-key' = 'id,p',
            'bucket' = '1',
            'rowkind.field' = 'rk'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_map_row_key;
        CREATE TABLE paimon.${dbName}.t_char_map_row_key (
            id INT, m MAP<STRUCT<c: CHAR(2), r: STRUCT<i: INT>>, INT>
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_map_nested_map_key;
        CREATE TABLE paimon.${dbName}.t_char_map_nested_map_key (
            id INT, m MAP<STRUCT<c: CHAR(2), m: MAP<STRING, INT>>, INT>
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1',
            'file.format' = 'avro'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_map_nan_key;
        CREATE TABLE paimon.${dbName}.t_char_map_nan_key (
            id INT, m MAP<STRUCT<c: CHAR(2), d: DOUBLE>, INT>
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1',
            'file.format' = 'avro'
        );

        DROP TABLE IF EXISTS paimon.${dbName}.t_char_map_nested_nan_key;
        CREATE TABLE paimon.${dbName}.t_char_map_nested_nan_key (
            id INT, m MAP<STRUCT<c: CHAR(2), m: MAP<DOUBLE, INT>>, INT>
        ) USING paimon
        TBLPROPERTIES (
            'primary-key' = 'id',
            'bucket' = '1',
            'file.format' = 'avro'
        );
    """

    sql """drop catalog if exists ${catalogName}"""
    sql """
        CREATE CATALOG ${catalogName} PROPERTIES (
            'type' = 'paimon',
            'paimon.catalog.type' = 'filesystem',
            'warehouse' = 's3://warehouse/wh',
            's3.endpoint' = 'http://${externalEnvIp}:${minioPort}',
            's3.access_key' = 'admin',
            's3.secret_key' = 'password',
            's3.path.style.access' = 'true'
        );
    """
    sql """switch ${catalogName}"""
    sql """use ${dbName}"""

    sql """create database if not exists internal.${dbName}"""
    sql """drop table if exists internal.${dbName}.char_merge_source"""
    sql """
        create table internal.${dbName}.char_merge_source (
            c char(3), v int
        ) duplicate key(c) distributed by hash(c) buckets 1
        properties ('replication_num' = '1')
    """
    sql """drop table if exists internal.${dbName}.char_nan_source"""
    sql """
        create table internal.${dbName}.char_nan_source (
            pos varchar(8), neg varchar(8)
        ) duplicate key(pos) distributed by hash(pos) buckets 1
        properties ('replication_num' = '1')
    """
    sql """drop table if exists internal.${dbName}.char_orc_merge_source"""
    sql """
        create table internal.${dbName}.char_orc_merge_source (
            c char(3), v int
        ) duplicate key(c) distributed by hash(c) buckets 1
        properties ('replication_num' = '1')
    """

    try {
        // A primary key Doris writes is padded, and Spark's write of the same key replaces it.
        sql """INSERT INTO t_char_pk VALUES ('k', 1)"""
        order_qt_pk_padded """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_pk"""
        spark_paimon """INSERT INTO paimon.${dbName}.t_char_pk VALUES ('k', 2)"""
        sql """refresh table t_char_pk"""
        order_qt_pk_one_row_with_spark """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_pk"""

        // CHAR values nested in ARRAY, MAP and STRUCT are padded too; a NULL element stays NULL.
        sql """INSERT INTO t_char_nested VALUES
            (1, ['a', NULL, 'abc'], map('k', 'v'), named_struct('code', 'a', 'n', 7))"""
        order_qt_nested_padded """
            SELECT id, concat('[', arr[1], ']'), arr[2] IS NULL, concat('[', arr[3], ']'),
                concat('[', map_keys(m)[1], ']'), concat('[', map_values(m)[1], ']'),
                concat('[', struct_element(s, 'code'), ']'), struct_element(s, 'n')
            FROM t_char_nested
        """

        // Padding would turn the distinct map keys 'k' and 'k ' into the same key 'k ', and a map holds one entry
        // per key (Paimon's Avro reader keeps one of the two), so such a map fails the write. Keys that stay
        // distinct are padded, and with padding off both keys are written as they are.
        test {
            sql """INSERT INTO t_char_map_avro VALUES (1, map('k', 1, 'k ', 2))"""
            exception "turns the keys 'k' and 'k ' into the same key 'k '"
        }
        sql """INSERT INTO t_char_map_avro VALUES (2, map('k', 1, 'kk', 2))"""
        sql """set enable_paimon_write_char_padding = false"""
        sql """INSERT INTO t_char_map_avro VALUES (3, map('k', 1, 'k ', 2))"""
        sql """set enable_paimon_write_char_padding = true"""
        order_qt_map_keys_made_equal_fail """
            SELECT id, map_size(m), concat('[', array_join(array_sort(map_keys(m)), '|'), ']'),
                array_join(array_sort(map_values(m)), '|')
            FROM t_char_map_avro
        """

        // SQL rejects complex MAP keys before the Paimon writer runs, even when padding would keep them distinct.
        // PaimonWriteSchemaTest covers the writer's complex-key normalization directly; these statements check
        // the SQL boundary and that rejected writes leave each table empty.
        test {
            sql """INSERT INTO t_char_map_row_key VALUES (1, map(named_struct('c', 'k', 'r', named_struct('i', 1)), 7))"""
            exception "MAP key type must be a primitive type"
        }
        test {
            sql """
                INSERT INTO t_char_map_row_key VALUES (2, map(named_struct('c', 'k', 'r', named_struct('i', 1)), 1,
                    named_struct('c', 'k ', 'r', named_struct('i', 1)), 2))
            """
            exception "MAP key type must be a primitive type"
        }
        order_qt_map_row_key_rejected """SELECT count(*) FROM t_char_map_row_key"""

        // A STRUCT containing a MAP is still a complex key, regardless of the nested entry order.
        test {
            sql """
                INSERT INTO t_char_map_nested_map_key VALUES (1, map(named_struct('c', 'k', 'm', map('a', 1, 'b', 2)),
                    10, named_struct('c', 'k ', 'm', map('b', 2, 'a', 1)), 20))
            """
            exception "MAP key type must be a primitive type"
        }
        test {
            sql """INSERT INTO t_char_map_nested_map_key VALUES (2, map(named_struct('c', 'k', 'm', map('a', 1)), 10))"""
            exception "MAP key type must be a primitive type"
        }
        order_qt_map_nested_map_key_rejected """SELECT count(*) FROM t_char_map_nested_map_key"""

        // Runtime NaN values do not bypass the key-type check in INSERT SELECT.
        sql """INSERT INTO internal.${dbName}.char_nan_source VALUES ('NaN', '-NaN')"""
        test {
            sql """
                INSERT INTO t_char_map_nan_key
                SELECT 1, map(named_struct('c', 'k', 'd', cast(pos AS DOUBLE)), 10,
                    named_struct('c', 'k ', 'd', cast(neg AS DOUBLE)), 20)
                FROM internal.${dbName}.char_nan_source
            """
            exception "MAP key type must be a primitive type"
        }
        test {
            sql """
                INSERT INTO t_char_map_nan_key
                SELECT 2, map(named_struct('c', 'k', 'd', cast(neg AS DOUBLE)), 10) FROM internal.${dbName}.char_nan_source
            """
            exception "MAP key type must be a primitive type"
        }
        order_qt_map_nan_key_rejected """SELECT count(*) FROM t_char_map_nan_key"""

        // Nesting those NaNs inside another MAP also fails at the outer STRUCT key.
        test {
            sql """
                INSERT INTO t_char_map_nested_nan_key
                SELECT 1, map(named_struct('c', 'k', 'm', map(cast(pos AS DOUBLE), 1, cast(neg AS DOUBLE), 2)), 10,
                    named_struct('c', 'k ', 'm', map(cast(pos AS DOUBLE), 2)), 20)
                FROM internal.${dbName}.char_nan_source
            """
            exception "MAP key type must be a primitive type"
        }
        test {
            sql """
                INSERT INTO t_char_map_nested_nan_key
                SELECT 2, map(named_struct('c', 'k', 'm', map(cast(pos AS DOUBLE), 1, cast(neg AS DOUBLE), 2)), 10,
                    named_struct('c', 'k ', 'm', map(cast(pos AS DOUBLE), 1)), 20)
                FROM internal.${dbName}.char_nan_source
            """
            exception "MAP key type must be a primitive type"
        }
        order_qt_map_nested_nan_key_rejected """SELECT count(*) FROM t_char_map_nested_nan_key"""

        // A partition value is padded whether it comes from the rows or from a static PARTITION clause, so a
        // second static overwrite of 'x' replaces the partition the first one wrote.
        sql """INSERT OVERWRITE TABLE t_char_part PARTITION (p = 'x') SELECT 1"""
        sql """INSERT INTO t_char_part VALUES (2, 'y')"""
        order_qt_partition_padded """SELECT id, concat('[', p, ']') FROM t_char_part"""
        sql """INSERT OVERWRITE TABLE t_char_part PARTITION (p = 'x') SELECT 3"""
        order_qt_static_overwrite_replaces_padded """SELECT id, concat('[', p, ']') FROM t_char_part"""

        // With padding off, values are written as they are.
        sql """set enable_paimon_write_char_padding = false"""
        sql """INSERT INTO t_char_pk VALUES ('u', 3), ('w', 4)"""
        sql """INSERT OVERWRITE TABLE t_char_part PARTITION (p = 'z') SELECT 5"""
        sql """set enable_paimon_write_char_padding = true"""
        order_qt_pk_padding_off """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_pk"""
        order_qt_partition_padding_off """SELECT id, concat('[', p, ']') FROM t_char_part"""

        // UPDATE and DELETE carry the key read back from the table, so with padding on they still match the
        // keys written unpadded: 'u' is deleted and 'w' is updated in place, without a padded duplicate.
        sql """DELETE FROM t_char_pk WHERE v = 3"""
        sql """UPDATE t_char_pk SET v = 40 WHERE v = 4"""
        order_qt_dml_matches_unpadded_keys """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_pk"""

        // ORC pads every CHAR value it writes and strips the trailing spaces from one it reads, so Doris reads back
        // 'k' for the 'k  ' that it, Spark and Flink write. Paimon puts a row in the bucket of its key as the writer
        // holds it, and merges only the data files whose key ranges, kept as the writer held the keys, overlap.
        // So the rows of an ORC table are padded whatever they do, and the DELETE and UPDATE below, which read the
        // keys back without the spaces, write them padded and reach them.
        sql """INSERT INTO t_char_orc_bucketed VALUES ('k', 1), ('ab', 2), ('x', 3), ('m', 4), ('zz', 5), ('abc', 6)"""
        sql """DELETE FROM t_char_orc_bucketed WHERE v IN (1, 3, 4, 5)"""
        sql """UPDATE t_char_orc_bucketed SET v = v * 10 WHERE v IN (2, 6)"""
        order_qt_orc_dml_reaches_keys """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_bucketed"""

        // The same reaches the padded keys Spark writes into ORC tables: written back unpadded, the key of a DELETE
        // or UPDATE would hash another of 4 buckets, ask the dynamic bucket index for a key it does not hold, or, as
        // the smallest key 'ab' of a one-bucket table, sort below the range ['ab ', 'x  '] of the file holding it.
        // A key Doris writes again replaces the one Spark wrote.
        spark_paimon_multi """
            INSERT INTO paimon.${dbName}.t_char_orc_spark
                VALUES ('k', 1), ('ab', 2), ('x', 3), ('m', 4), ('zz', 5), ('abc', 6);
            INSERT INTO paimon.${dbName}.t_char_orc_spark_one_bucket VALUES ('k', 1), ('ab', 2), ('x', 3);
            INSERT INTO paimon.${dbName}.t_char_orc_spark_dynamic
                VALUES ('k', 1), ('ab', 2), ('x', 3), ('m', 4), ('zz', 5), ('abc', 6);
            INSERT INTO paimon.${dbName}.t_char_orc_spark_merge VALUES ('k', 1), ('ab', 2);
            INSERT INTO paimon.${dbName}.t_char_orc_spark_rowkind VALUES ('k', '+I', 1), ('ab', '+I', 2);
        """
        sql """refresh table t_char_orc_spark"""
        sql """refresh table t_char_orc_spark_one_bucket"""
        sql """refresh table t_char_orc_spark_dynamic"""
        sql """refresh table t_char_orc_spark_merge"""
        sql """refresh table t_char_orc_spark_rowkind"""
        sql """DELETE FROM t_char_orc_spark WHERE v IN (1, 3, 4, 5)"""
        sql """UPDATE t_char_orc_spark SET v = v * 10 WHERE v IN (2, 6)"""
        order_qt_orc_spark_dml """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark"""
        sql """INSERT INTO t_char_orc_spark VALUES ('ab', 7), ('k', 8)"""
        order_qt_orc_spark_upsert """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark"""
        sql """UPDATE t_char_orc_spark_one_bucket SET v = 20 WHERE c = 'ab'"""
        order_qt_orc_spark_one_bucket_update """
            SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark_one_bucket
        """
        sql """DELETE FROM t_char_orc_spark_one_bucket WHERE c = 'ab'"""
        order_qt_orc_spark_one_bucket_delete """
            SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark_one_bucket
        """
        sql """DELETE FROM t_char_orc_spark_dynamic WHERE v IN (1, 3, 4, 5)"""
        sql """UPDATE t_char_orc_spark_dynamic SET v = v * 10 WHERE v IN (2, 6)"""
        order_qt_orc_spark_dynamic_bucket """
            SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark_dynamic
        """

        // A '-D' row of a rowkind.field table carries the key Doris read back, and is padded on an ORC table too.
        sql """INSERT INTO t_char_orc_spark_rowkind SELECT c, '-D', v FROM t_char_orc_spark_rowkind WHERE v = 1"""
        order_qt_orc_spark_rowkind_delete """SELECT concat('[', c, ']'), rk, v FROM t_char_orc_spark_rowkind"""

        // MERGE matches 'k' to the 'k  ' Spark wrote, as Doris reads it back as 'k', and inserts 'q' padded. A
        // source key that ends with a space, 'ab ', matches none of the keys read back without their spaces, yet
        // padding would make it the stored 'ab ' that MERGE did not match, so that MERGE fails and writes nothing.
        sql """INSERT INTO internal.${dbName}.char_orc_merge_source VALUES ('k', 10), ('q', 30)"""
        sql """
            MERGE INTO t_char_orc_spark_merge t
            USING internal.${dbName}.char_orc_merge_source s ON t.c = s.c
            WHEN MATCHED THEN UPDATE SET v = s.v
            WHEN NOT MATCHED THEN INSERT (c, v) VALUES (s.c, s.v)
        """
        order_qt_orc_spark_merge """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark_merge"""
        sql """INSERT INTO internal.${dbName}.char_orc_merge_source VALUES ('ab ', 40)"""
        test {
            sql """
                MERGE INTO t_char_orc_spark_merge t
                USING internal.${dbName}.char_orc_merge_source s ON t.c = s.c
                WHEN NOT MATCHED THEN INSERT (c, v) VALUES (s.c, s.v)
            """
            exception "rtrim(<key>)"
        }
        order_qt_orc_spark_merge_trailing_space_fails """
            SELECT concat('[', c, ']'), char_length(c), v FROM t_char_orc_spark_merge
        """

        // Each writer of a cross-partition table bootstraps its global key index from the keys the files hold, which
        // ORC gives back without the trailing spaces that the keys Doris and Spark write carry. The writer indexes
        // them padded, so a key written again into another partition, 'k' written by Doris and 'm' by Spark, finds
        // the stored row and deletes it from its old partition: each key keeps one row, in its last partition.
        spark_paimon """INSERT INTO paimon.${dbName}.t_char_orc_cross_partition VALUES ('m', 1, 'p1')"""
        sql """refresh table t_char_orc_cross_partition"""
        sql """INSERT INTO t_char_orc_cross_partition VALUES ('k', 1, 'p1')"""
        sql """INSERT INTO t_char_orc_cross_partition VALUES ('k', 2, 'p2'), ('m', 2, 'p2')"""
        order_qt_orc_cross_partition_upsert """
            SELECT concat('[', c, ']'), char_length(c), v, p FROM t_char_orc_cross_partition
        """

        // Paimon keeps a partition value in the partition, so Doris reads it back as it is stored, padded, from an ORC
        // table too. MERGE does not match 'x' to the stored 'x  ', and padding 'x' would let it replace the row it did
        // not match, so that MERGE fails as on a table that writes no ORC files; one that pads the partition key in
        // the MERGE matches the row and updates it.
        spark_paimon """INSERT INTO paimon.${dbName}.t_char_orc_partition_key_merge VALUES ('k', 1, 'x')"""
        sql """refresh table t_char_orc_partition_key_merge"""
        test {
            sql """
                MERGE INTO t_char_orc_partition_key_merge t
                USING (SELECT 'k' AS c, 9 AS v, 'x' AS p) s ON t.c = s.c AND t.p = s.p
                WHEN MATCHED THEN UPDATE SET v = s.v
                WHEN NOT MATCHED THEN INSERT (c, v, p) VALUES (s.c, s.v, s.p)
            """
            exception "rpad(<key>, 3, ' ')"
        }
        sql """
            MERGE INTO t_char_orc_partition_key_merge t
            USING (SELECT 'k' AS c, 9 AS v, 'x' AS p) s ON t.c = s.c AND t.p = rpad(s.p, 3, ' ')
            WHEN MATCHED THEN UPDATE SET v = s.v
            WHEN NOT MATCHED THEN INSERT (c, v, p) VALUES (s.c, s.v, rpad(s.p, 3, ' '))
        """
        order_qt_orc_partition_key_merge """
            SELECT concat('[', c, ']'), v, concat('[', p, ']') FROM t_char_orc_partition_key_merge
        """

        // A table that writes ORC files at some levels only, here all but level 0, which writes Avro, gives a key back
        // padded from its Avro files and without its trailing spaces from its ORC files: 'q', whose two files the
        // compaction merges into an ORC file (it would only move a single file up a level), comes back as 'q', and
        // 'k', written after, as 'k  '. MERGE does not match 'k' to the stored 'k  ', nor 'q  ' to the stored 'q', and
        // padding either would let it replace the row it did not match, so both fail; a key as long as the column,
        // which padding does not change, is inserted, and 'k  ', which matches, is updated.
        spark_paimon_multi """
            INSERT INTO paimon.${dbName}.t_char_avro_level0_merge VALUES ('q', 0);
            INSERT INTO paimon.${dbName}.t_char_avro_level0_merge VALUES ('q', 1);
            CALL paimon.sys.compact(table => '${dbName}.t_char_avro_level0_merge');
            INSERT INTO paimon.${dbName}.t_char_avro_level0_merge VALUES ('k', 2);
        """
        sql """refresh table t_char_avro_level0_merge"""
        order_qt_avro_level0_keys_read_back """
            SELECT concat('[', c, ']'), char_length(c), v FROM t_char_avro_level0_merge
        """
        for (String key : ["k", "q  "]) {
            test {
                sql """
                    MERGE INTO t_char_avro_level0_merge t
                    USING (SELECT '${key}' AS c, 9 AS v) s ON t.c = s.c
                    WHEN MATCHED THEN UPDATE SET v = s.v
                    WHEN NOT MATCHED THEN INSERT (c, v) VALUES (s.c, s.v)
                """
                exception "at some levels only"
            }
        }
        sql """
            MERGE INTO t_char_avro_level0_merge t
            USING (SELECT 'k  ' AS c, 20 AS v UNION ALL SELECT 'abc', 30) s ON t.c = s.c
            WHEN MATCHED THEN UPDATE SET v = s.v
            WHEN NOT MATCHED THEN INSERT (c, v) VALUES (s.c, s.v)
        """
        order_qt_avro_level0_merge """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_avro_level0_merge"""

        // BE cannot route a CHAR bucket key that the writer pads by Paimon's bucket, since it would hash the
        // unpadded value. Rows of one bucket would then reach several of the four writers, each would compact
        // the bucket, and Paimon would give up committing the compaction, and with it the changelog, after the
        // rows were committed. The write goes to one writer instead, and both snapshots are committed.
        sql """set parallel_pipeline_task_num = 4"""
        explain {
            sql """SHAPE PLAN INSERT INTO t_char_bucketed
                SELECT cast(number AS STRING), cast(number AS INT) FROM numbers("number" = "100")"""
            contains "PhysicalPaimonTableSink"
            contains "PhysicalDistribute[DistributionSpecGather]"
            contains "PhysicalProject"
            contains "PhysicalTVFRelation"
        }
        sql """INSERT INTO t_char_bucketed
            SELECT cast(number AS STRING), cast(number AS INT) FROM numbers("number" = "100")"""
        sql """set parallel_pipeline_task_num = 0"""
        order_qt_bucketed_padded """
            SELECT count(*), count(DISTINCT c), min(char_length(c)), max(char_length(c)) FROM t_char_bucketed
        """
        order_qt_bucketed_compaction_committed """
            SELECT snapshot_id, commit_kind, changelog_record_count FROM t_char_bucketed\$snapshots
        """

        // The writer pads the CHAR bucket key of an ORC table too, so that table also gets one writer, and both
        // snapshots of the full-compaction table are committed.
        sql """set parallel_pipeline_task_num = 4"""
        explain {
            sql """SHAPE PLAN INSERT INTO t_char_orc_bucketed_fc
                SELECT cast(number AS STRING), cast(number AS INT) FROM numbers("number" = "100")"""
            contains "PhysicalPaimonTableSink"
            contains "PhysicalDistribute[DistributionSpecGather]"
            contains "PhysicalProject"
            contains "PhysicalTVFRelation"
        }
        sql """INSERT INTO t_char_orc_bucketed_fc
            SELECT cast(number AS STRING), cast(number AS INT) FROM numbers("number" = "100")"""
        sql """set parallel_pipeline_task_num = 0"""
        order_qt_orc_bucketed_compaction_committed """
            SELECT snapshot_id, commit_kind, changelog_record_count FROM t_char_orc_bucketed_fc\$snapshots
        """

        // Paimon takes the row kind from the value of the rowkind.field as it is, so that value is not padded:
        // '-D' deletes the row of key 1.
        sql """INSERT INTO t_char_rowkind VALUES (1, '+I', 'a'), (2, '+I', 'b')"""
        sql """INSERT INTO t_char_rowkind VALUES (1, '-D', 'a')"""
        order_qt_rowkind_field_not_padded """
            SELECT id, concat('[', rk, ']'), concat('[', code, ']') FROM t_char_rowkind
        """

        // Paimon takes the kind of a row from its rowkind.field, so only a '+I' row inserts and is padded. A '-D'
        // row carries a key to delete, which Doris reads back as it is stored: here 'k', written with padding off,
        // and 'k  '.
        sql """set enable_paimon_write_char_padding = false"""
        sql """INSERT INTO t_char_rowkind_key VALUES ('k', '+I', 1)"""
        sql """set enable_paimon_write_char_padding = true"""
        sql """INSERT INTO t_char_rowkind_key VALUES ('k', '+I', 2), ('j', '+I', 3)"""
        order_qt_rowkind_key_inserted """SELECT concat('[', c, ']'), rk, v FROM t_char_rowkind_key"""
        sql """INSERT INTO t_char_rowkind_key SELECT c, '-D', v FROM t_char_rowkind_key WHERE v IN (1, 2)"""
        order_qt_rowkind_key_deleted """SELECT concat('[', c, ']'), rk, v FROM t_char_rowkind_key"""

        // Paimon decodes the row kind ignoring case, after filling a NULL with the field's default, so '+i' and a
        // NULL under DEFAULT '+I' insert and are padded: the '+I' rows of the same keys replace them.
        sql """INSERT INTO t_char_rowkind_default VALUES ('k', '+i', 1), ('j', NULL, 2)"""
        sql """INSERT INTO t_char_rowkind_default VALUES ('k', '+I', 3), ('j', '+I', 4)"""
        order_qt_rowkind_default_and_case """SELECT concat('[', c, ']'), rk, v FROM t_char_rowkind_default"""

        // An overwrite replaces the partitions it writes, so none of its rows matches a stored key, and all of them
        // are padded like the static partition value: a '+U' row lands in the overwritten partition 'x  ', and a
        // '+I' and a '-D' of one key cancel out, leaving partition 'y  ' empty.
        sql """INSERT OVERWRITE TABLE t_char_rowkind_overwrite PARTITION (p = 'x') SELECT 1, '+U', 9"""
        sql """INSERT OVERWRITE TABLE t_char_rowkind_overwrite PARTITION (p = 'y') VALUES (2, '+I', 1), (2, '-D', 1)"""
        order_qt_rowkind_overwrite_padded """SELECT id, concat('[', p, ']'), rk, v FROM t_char_rowkind_overwrite"""

        // MERGE matches its source rows to the table, and checks the keys it inserts for duplicates, by the key as
        // Doris holds it, unpadded. Padding a shorter key that MERGE inserts would change the key after those
        // checks, so the MERGE fails and writes nothing. A MERGE that pads the key itself matches the padded
        // row, and its duplicate check then sees 'm' and 'm ' as one key.
        sql """INSERT INTO internal.${dbName}.char_merge_source VALUES ('k', 1)"""
        test {
            sql """
                MERGE INTO t_char_merge t
                USING internal.${dbName}.char_merge_source s ON t.c = s.c
                WHEN NOT MATCHED THEN INSERT (c, v) VALUES (s.c, s.v)
            """
            exception "rpad(<key>, 3, ' ')"
        }
        order_qt_merge_short_key_fails """SELECT concat('[', c, ']'), v FROM t_char_merge"""
        for (int i = 0; i < 2; i++) {
            // The first MERGE inserts 'k  ', the second one matches it.
            sql """
                MERGE INTO t_char_merge t
                USING internal.${dbName}.char_merge_source s ON t.c = rpad(s.c, 3, ' ')
                WHEN MATCHED THEN UPDATE SET v = t.v + 10
                WHEN NOT MATCHED THEN INSERT (c, v) VALUES (rpad(s.c, 3, ' '), s.v)
            """
        }
        order_qt_merge_padded_key """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_merge"""
        sql """TRUNCATE TABLE internal.${dbName}.char_merge_source"""
        sql """INSERT INTO internal.${dbName}.char_merge_source VALUES ('m', 1), ('m ', 2)"""
        test {
            sql """
                MERGE INTO t_char_merge t
                USING internal.${dbName}.char_merge_source s ON t.c = rpad(s.c, 3, ' ')
                WHEN NOT MATCHED THEN INSERT (c, v) VALUES (rpad(s.c, 3, ' '), s.v)
            """
            exception "Paimon MERGE attempted to insert multiple rows with the same primary key"
        }

        // With padding off, MERGE writes the keys as they are, as before: 'm' and 'm ' are two rows.
        sql """set enable_paimon_write_char_padding = false"""
        sql """
            MERGE INTO t_char_merge t
            USING internal.${dbName}.char_merge_source s ON t.c = s.c
            WHEN NOT MATCHED THEN INSERT (c, v) VALUES (s.c, s.v)
        """
        sql """set enable_paimon_write_char_padding = true"""
        order_qt_merge_padding_off """SELECT concat('[', c, ']'), char_length(c), v FROM t_char_merge"""

        // The static partition of an overwrite names a rowkind.field partition value as the rows carry it,
        // unpadded: an overwrite of '+I' replaces that partition, and one whose source turns out empty at run
        // time clears it.
        sql """INSERT INTO t_char_rowkind_part VALUES (1, '+I'), (2, '+I')"""
        sql """INSERT OVERWRITE TABLE t_char_rowkind_part PARTITION (rk = '+I') SELECT 3"""
        order_qt_rowkind_partition_overwrite """SELECT id, concat('[', rk, ']') FROM t_char_rowkind_part"""
        sql """
            INSERT OVERWRITE TABLE t_char_rowkind_part PARTITION (rk = '+I')
            SELECT v FROM internal.${dbName}.char_merge_source WHERE v < 0
        """
        order_qt_rowkind_partition_empty_overwrite """SELECT id, concat('[', rk, ']') FROM t_char_rowkind_part"""
    } finally {
        sql """set enable_paimon_write_char_padding = true"""
        sql """set parallel_pipeline_task_num = 0"""
    }
}
