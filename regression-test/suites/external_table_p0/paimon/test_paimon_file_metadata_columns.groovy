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

suite("test_paimon_file_metadata_columns", "p0,external") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("Paimon test is disabled")
        return
    }

    String catalogName = "test_paimon_file_metadata_columns"
    String crossFileCatalogName = "test_paimon_file_metadata_columns_cross_file"
    String dbName = "paimon_file_metadata_columns_db"
    String hdfsPort = context.config.otherConfigs.get("hive2HdfsPort")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String crossFileTable = "file_metadata_cross_file_positions"

    def verifyMetadata = { String tableName ->
        def rows = sql """
            select id, `__paimon_file_path`, `__paimon_row_index`
            from ${tableName}
            where id > 2
            order by id, `__paimon_file_path`, `__paimon_row_index`
        """
        assertTrue(rows.size() > 0)
        rows.each { row ->
            assertTrue(row[1] != null && !row[1].toString().isEmpty())
            assertTrue(row[2].toString().toLong() >= 0L)
        }

        def distinctLocations = sql """
            select count(*), count(`__paimon_file_path`), count(`__paimon_row_index`),
                   count(distinct concat(`__paimon_file_path`, '#', `__paimon_row_index`))
            from ${tableName}
            where id > 2
        """
        assertEquals(distinctLocations[0][0], distinctLocations[0][1])
        assertEquals(distinctLocations[0][0], distinctLocations[0][2])
        assertEquals(distinctLocations[0][0], distinctLocations[0][3])

        def groupedRows = sql """
            select `__paimon_file_path`, count(*), min(`__paimon_row_index`),
                   max(`__paimon_row_index`)
            from ${tableName}
            where `__paimon_row_index` >= 0
            group by `__paimon_file_path`
            order by `__paimon_file_path`
        """
        assertTrue(groupedRows.size() > 0)
        groupedRows.each { row ->
            assertTrue(row[0] != null && !row[0].toString().isEmpty())
            assertTrue(row[2].toString().toLong() >= 0L)
            assertTrue(row[3].toString().toLong() >= row[2].toString().toLong())
        }

        explain {
            sql("""select count(*) from ${tableName} where `__paimon_row_index` >= 0""")
            contains "pushdown agg=NONE"
        }
    }

    sql """drop catalog if exists ${catalogName}"""
    sql """create catalog ${catalogName} properties (
        "type" = "paimon",
        "paimon.catalog.type" = "filesystem",
        "warehouse" = "hdfs://${externalEnvIp}:${hdfsPort}/user/doris/paimon1",
        "meta.cache.paimon.table.ttl-second" = "0"
    )"""
    sql """drop catalog if exists ${crossFileCatalogName}"""
    sql """create catalog ${crossFileCatalogName} properties (
        "type" = "paimon",
        "warehouse" = "s3://warehouse/wh",
        "s3.region" = "us-east-1",
        "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
        "s3.access_key" = "admin",
        "s3.secret_key" = "password",
        "s3.path.style.access" = "true",
        "meta.cache.paimon.table.ttl-second" = "0"
    )"""

    def originalRust = sql("select @@enable_paimon_rust_reader")[0][0]
    try {
        // Two independent append commits create two physical data files.  The selected rows omit
        // the first row in each file, so their reported positions must remain physical 1/2 rather
        // than being renumbered after filtering or scanner-range splitting.
        spark_paimon_multi """
            create database if not exists paimon.${dbName};
            drop table if exists paimon.${dbName}.${crossFileTable};
            create table paimon.${dbName}.${crossFileTable} (id int, payload string)
                using paimon tblproperties (
                    'bucket'='1',
                    'bucket-key'='id',
                    'file.format'='parquet'
                );
            insert into paimon.${dbName}.${crossFileTable} values
                (1, 'first-1'), (2, 'first-2'), (3, 'first-3');
            insert into paimon.${dbName}.${crossFileTable} values
                (4, 'second-1'), (5, 'second-2'), (6, 'second-3');
        """

        sql """switch ${catalogName}"""
        sql """use db1"""
        sql """set enable_file_scanner_v2=true"""
        sql """set force_jni_scanner=false"""
        // A one-byte split forces one native source file through multiple scanner ranges.
        sql """set file_split_size=1"""
        sql """set file_split_size_on_fe=0"""

        verifyMetadata("deletion_vector_orc")
        verifyMetadata("deletion_vector_parquet")

        sql """switch ${crossFileCatalogName}"""
        sql """use ${dbName}"""
        def sparkCrossFileRows = spark_paimon """
            select id, `__paimon_file_path`, `__paimon_row_index`
            from paimon.${dbName}.${crossFileTable}
            where id in (2, 3, 5, 6)
            order by id
        """
        sparkCrossFileRows.each { row ->
            assertTrue(row[1] != null && !row[1].toString().isEmpty())
            assertTrue(row[2].toString().toLong() >= 0L)
        }
        assertTrue(sparkCrossFileRows.groupBy { it[1].toString() }.size() > 1,
                "cross-file fixture must contain more than one Paimon data file")
        assertTrue(sparkCrossFileRows.any { it[2].toString().toLong() > 0L },
                "filtered fixture must retain at least one non-zero physical row position")

        String crossFileQuery = """
            select id, `__paimon_file_path`, `__paimon_row_index`
            from ${crossFileTable}
            where id in (2, 3, 5, 6)
            order by id
        """
        for (int rust : [0, 1]) {
            sql "set enable_paimon_rust_reader=${rust}"
            // File positions require native readers even when Rust would accept the data schema.
            String plan = sql("explain " + crossFileQuery).flatten().join("\n")
            def counts = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
            assertTrue(counts.find(), plan)
            assertTrue(counts.group(1).toInteger() > 0 && counts.group(1) == counts.group(2), plan)
            assertSparkDorisResultEquals(sparkCrossFileRows, sql(crossFileQuery))
            assertSparkDorisResultEquals(sparkCrossFileRows.findAll { it[2].toString().toLong() > 0L },
                    sql(crossFileQuery.replace("where id", "where `__paimon_row_index` > 0 and id")))
        }

        sql """switch ${catalogName}"""
        sql """use db1"""
        sql """set force_jni_scanner=true"""
        test {
            sql """select `__paimon_file_path` from deletion_vector_parquet"""
            exception "Paimon metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro reader"
        }

        sql """set force_jni_scanner=false"""
        def metadataQuery = "select `__paimon_row_index` from deletion_vector_orc order by 1"
        def metadataRows = sql(metadataQuery)
        sql """set enable_file_scanner_v2=false"""
        assertEquals(metadataRows, sql(metadataQuery))
    } finally {
        sql "set enable_paimon_rust_reader=${originalRust}"
        sql """unset variable file_split_size"""
        sql """unset variable file_split_size_on_fe"""
        sql """set force_jni_scanner=false"""
        sql """set enable_file_scanner_v2=true"""
        sql """drop catalog if exists ${crossFileCatalogName}"""
        sql """drop catalog if exists ${catalogName}"""
    }
}
