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

import org.apache.doris.regression.util.ExportTestHelper

suite("test_outfile_csv_compress", "p0") {
    // open nereids
    sql """ set enable_nereids_planner=true """
    sql """ set enable_fallback_to_original_planner=false """

    def helper = ExportTestHelper.forInputFixture(delegate)

    def create_table = {table_name -> 
        sql """ DROP TABLE IF EXISTS ${table_name} """
        sql """
            CREATE TABLE IF NOT EXISTS ${table_name} (
                `id` int,
                `name` varchar(128) NOT NULL COMMENT ""
                )
            DISTRIBUTED BY HASH(name) PROPERTIES("replication_num" = "1");
        """
        sql """ INSERT INTO ${table_name} values(1, 'zhangsan');"""
        for (int i = 0; i < 10; i++) {
            sql """ insert into ${table_name} select id + ${i}, concat(name, id + ${i}) from ${table_name};"""
        }

        // small table
        sql """ DROP TABLE IF EXISTS small_${table_name} """
        sql """
            CREATE TABLE IF NOT EXISTS small_${table_name} (
                `id` int,
                `name` int
                )
            DISTRIBUTED BY HASH(name) PROPERTIES("replication_num" = "1");
        """
        sql """INSERT INTO small_${table_name} values(1, 2);"""
    }

    def table_name = "test_outfile_csv_compress"
    create_table(table_name)

    String outputPrefix = "outfile/${table_name}/${UUID.randomUUID()}/"
    String outFilePath = helper.uri(outputPrefix + "outfile_")
    def csv_outfile_result = { the_table_name, compression_type, format_type ->
        def result = sql """
                select * from ${the_table_name}
                into outfile "${outFilePath}"
                FORMAT AS ${format_type}
                PROPERTIES(
                    ${helper.storageProperties()},
                    "compress_type" = "${compression_type}"
                );
            """
        return result[0][3]
    }

    try {
        for (String compression_type: ["plain", "gz", "bz2", "snappyblock", "lz4block", "zstd"]) {
            for (String format_type : ["csv"]) {
                def outfile_url = csv_outfile_result(table_name, compression_type, format_type);
                qt_select """ select c1, c2 from s3(
                            "uri" = "${outfile_url}",
                            ${helper.storageProperties()},
                            "format" = "${format_type}",
                            "compress_type" = "${compression_type}"
                        ) order by c1, c2 limit 10;
                        """
                qt_select """ select count(c1), count(c2) from s3(
                            "uri" = "${outfile_url}",
                            ${helper.storageProperties()},
                            "format" = "${format_type}",
                            "compress_type" = "${compression_type}"
                        );
                        """
                qt_select """desc function s3(
                            "uri" = "${outfile_url}",
                            ${helper.storageProperties()},
                            "format" = "${format_type}",
                            "compress_type" = "${compression_type}"
                        );
                        """
            }
        }

        for (String compression_type: ["plain", "gz", "bz2", "snappyblock", "lz4block", "zstd"]) {
            for (String format_type : ["csv_with_names", "csv_with_names_and_types"]) {
                def outfile_url = csv_outfile_result(table_name, compression_type, format_type);
                qt_select """ select id, name from s3(
                            "uri" = "${outfile_url}",
                            ${helper.storageProperties()},
                            "format" = "${format_type}",
                            "compress_type" = "${compression_type}"
                        ) order by id, name limit 10;
                        """
                qt_select """ select count(id), count(name) from s3(
                            "uri" = "${outfile_url}",
                            ${helper.storageProperties()},
                            "format" = "${format_type}",
                            "compress_type" = "${compression_type}"
                        );
                        """
                qt_select """desc function s3(
                            "uri" = "${outfile_url}",
                            ${helper.storageProperties()},
                            "format" = "${format_type}",
                            "compress_type" = "${compression_type}"
                        );
                        """
            }
        }

        for (String compression_type: ["plain", "gz", "bz2", "snappyblock", "lz4block", "zstd"]) {
            def small = "small_${table_name}"
            def outfile_url = csv_outfile_result(small, compression_type, "csv");
            qt_select """ select c1, c2 from s3(
                        "uri" = "${outfile_url}",
                        ${helper.storageProperties()},
                        "format" = "csv",
                        "compress_type" = "${compression_type}"
                    ) order by c1, c2 limit 10;
                    """
            qt_select """ select count(c1), count(c2) from s3(
                        "uri" = "${outfile_url}",
                        ${helper.storageProperties()},
                        "format" = "csv",
                        "compress_type" = "${compression_type}"
                    );
                    """
            qt_select """desc function s3(
                        "uri" = "${outfile_url}",
                        ${helper.storageProperties()},
                        "format" = "csv",
                        "compress_type" = "${compression_type}"
                    );
                    """
        }

        // test invalid compression_type
        test {
            sql """
                    select * from ${table_name}
                    into outfile "${outFilePath}"
                    FORMAT AS CSV
                    PROPERTIES(
                        ${helper.storageProperties()},
                        "compress_type" = "invalid"
                    );
                """
            exception """Unknown compression type"""
        }

        // test empty table
        sql """drop table if exists test_outfile_csv_compress_empty_table"""
        sql """create table test_outfile_csv_compress_empty_table(k1 int) distributed by hash(k1) buckets 1 properties("replication_num" = "1")"""
        def empty_outfile_url = csv_outfile_result("test_outfile_csv_compress_empty_table", "gz", "csv");
        qt_select """desc function s3(
                    "uri" = "${empty_outfile_url}",
                    ${helper.storageProperties()},
                    "format" = "csv",
                    "compress_type" = "gz"
                );
                """

        // test bom compress
        def result = sql """
                select * from ${table_name}
                into outfile "${outFilePath}"
                FORMAT AS CSV
                PROPERTIES(
                    ${helper.storageProperties()},
                    "compress_type" = "gz",
                    "with_bom" = "true"
                );
            """
        def outfile_url = result[0][3]
        qt_select """ select c1, c2 from s3(
                    "uri" = "${outfile_url}",
                    ${helper.storageProperties()},
                    "format" = "csv",
                    "with_bom" = "true",
                    "compress_type" = "gz"
                ) order by c1, c2 limit 10;
                """
    } finally {
        helper.deleteFiles(outputPrefix)
    }
}

