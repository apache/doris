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

suite("test_s3tables_write_partitions", "p2,external") {
    // Native S3 Tables requires a dedicated test namespace, independent of the Glue REST suites.
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableNativeS3TablesTest"))) {
        logger.info("SKIP native S3 Tables writes (enableNativeS3TablesTest is off)")
        return
    }
    // The provisioned namespace is shared. Clean up only tables created by this run.
    String suffix = UUID.randomUUID().toString().replace("-", "")
    List<String> createdTables = []
    def format_compressions = ["parquet_snappy", "orc_zlib"]

    def test_s3_columns_out_of_order = {  String format_compression ->
        def parts = format_compression.split("_")
        def format = parts[0]
        def compression = parts[1]
        def source_tbl = "source_${format_compression}_${suffix}"
        def target_tbl = "target_${format_compression}_${suffix}"
        sql """
            CREATE TABLE ${source_tbl} (
                `col3` bigint,
                `col6` int,
                `col1` bigint,
                `col4` int,
                `col2` bigint,
                `col5` int
                ) ENGINE = iceberg
                properties (
                    "compression-codec" = ${compression},
                    "write-format"=${format}
                )
        """;
        createdTables.add(source_tbl)
        sql """
            CREATE TABLE ${target_tbl} (
                `col1` bigint,
                `col2` bigint,
                `col3` bigint,
                `col4` int,
                `col5` int,
                `col6` int
                ) ENGINE = iceberg
                PARTITION BY LIST (
                      col4, col5, col6
                )()
                properties (
                    "compression-codec" = ${compression},
                    "write-format"=${format}
                )
        """;
        createdTables.add(target_tbl)

        sql """
            INSERT INTO ${source_tbl} (
              col1, col2, col3, col4, col5, col6
            ) VALUES (1, 2, 3, 4, 5, 6);
            """
        order_qt_columns_out_of_order01 """ SELECT * FROM ${source_tbl} """

        sql """
            INSERT INTO ${target_tbl} (
              col1, col2, col3, col4, col5, col6
            ) VALUES (1, 2, 3, 4, 5, 6);
            """

        order_qt_columns_out_of_order02 """ SELECT * FROM ${target_tbl} """

    }

    // Use a provisioned catalog so the framework never logs credential-bearing CREATE statements.
    String catalog_name = requireConf("icebergNativeS3TablesCatalogName")
    String namespace = requireConf("icebergS3TablesNamespace")
    assertTrue(catalog_name ==~ /[a-zA-Z_][a-zA-Z_0-9]*/)
    assertTrue(namespace ==~ /[a-z0-9_]+/)
    sql "switch ${catalog_name}"
    assertTrue(sql("show catalog ${catalog_name}").any {
        it[0].equalsIgnoreCase("iceberg.catalog.type") && it[1].equalsIgnoreCase("s3tables")
    })
    sql "use `${namespace}`"
    sql """ set enable_fallback_to_original_planner=false """

    try {
        for (String format_compression in format_compressions) {
            logger.info("Process format_compression " + format_compression)
            test_s3_columns_out_of_order(format_compression)
        }
    } finally {
        createdTables.reverseEach { table -> sql "drop table if exists ${table}" }
    }

}
