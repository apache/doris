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

suite("test_export_csv", "p0") {
    // open nereids
    sql """ set enable_nereids_planner=true """
    sql """ set enable_fallback_to_original_planner=false """

    def helper = new ExportTestHelper(delegate)

    def table_export_name = "test_export_csv"
    def outfile_path_prefix = "regression/test_export_csv"

    // create table and insert
    sql """ DROP TABLE IF EXISTS ${table_export_name} """
    sql """
    CREATE TABLE IF NOT EXISTS ${table_export_name} (
        `user_id` LARGEINT NOT NULL COMMENT "用户id",
        `date` DATE NOT NULL COMMENT "数据灌入日期时间",
        `datetime` DATETIME NOT NULL COMMENT "数据灌入日期时间",
        `city` VARCHAR(20) COMMENT "用户所在城市",
        `age` SMALLINT COMMENT "用户年龄",
        `sex` TINYINT COMMENT "用户性别",
        `bool_col` boolean COMMENT "",
        `int_col` int COMMENT "",
        `bigint_col` bigint COMMENT "",
        `largeint_col` largeint COMMENT "",
        `float_col` float COMMENT "",
        `double_col` double COMMENT "",
        `char_col` CHAR(10) COMMENT "",
        `decimal_col` decimal COMMENT "",
        `ipv4_col` ipv4 COMMENT "",
        `ipv6_col` ipv6 COMMENT ""
        )
        DISTRIBUTED BY HASH(user_id) PROPERTIES("replication_num" = "1");
    """
    StringBuilder sb = new StringBuilder()
    int i = 1
    for (; i < 100; i ++) {
        sb.append("""
            (${i}, '2017-10-01', '2017-10-01 00:00:00', 'Beijing', ${i}, ${i % 128}, true, ${i}, ${i}, ${i}, ${i}.${i}, ${i}.${i}, 'char${i}', ${i}, '0.0.0.${i}', '::${i}'),
        """)
    }
    sb.append("""
            (${i}, '2017-10-01', '2017-10-01 00:00:00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
        """)
    sql """ INSERT INTO ${table_export_name} VALUES
            ${sb.toString()}
        """
    def insert_res = sql "show last insert;"
    logger.info("insert result: " + insert_res.toString())
    qt_select_export1 """ SELECT * FROM ${table_export_name} t ORDER BY user_id; """

    def waiting_export = { export_label, directory, suffix ->
        while (true) {
            def res = sql """ show export where label = "${export_label}" """
            logger.info("export state: " + res[0][2])
            if (res[0][2] == "FINISHED") {
                def infos = parseJson(res[0][11]).flatten()
                assertFalse(infos.isEmpty())
                infos.each { info ->
                    assertEquals("1", info.fileNumber)
                    assertTrue(info.url.startsWith(helper.uri(directory + "/")))
                    assertFalse(info.url.contains("*"))
                    assertTrue(info.url.endsWith("_0.${suffix}"))
                }
                break;
            } else if (res[0][2] == "CANCELLED") {
                throw new IllegalStateException("""export failed: ${res[0][10]}""")
            } else {
                sleep(5000)
            }
        }
    }

    // 1. test more type
    def uuid = UUID.randomUUID().toString()
    def outFilePath = "${outfile_path_prefix}/${table_export_name}_${uuid}"
    def label = "label_${uuid}"
    try {
        // exec export
        sql """
            EXPORT TABLE ${table_export_name} TO "${helper.uri(outFilePath)}/"
            PROPERTIES(
                "label" = "${label}",
                "format" = "csv",
                "column_separator"=","
            ) WITH S3 (${helper.storageProperties()});
        """
        waiting_export.call(label, outFilePath, "csv")
        
    } finally {
        helper.deleteFiles("${outFilePath}/")
    }

    // 2. test csv column_separator and line_delimiter
    uuid = UUID.randomUUID().toString()
    outFilePath = "${outfile_path_prefix}/${table_export_name}_${uuid}"
    label = "label_${uuid}"
    try {
        // exec export
        sql """
            EXPORT TABLE ${table_export_name} where user_id < 11 TO "${helper.uri(outFilePath)}/"
            PROPERTIES(
                "label" = "${label}",
                "format" = "csv",
                "column_separator"="ab",
                "line_delimiter" = "cc"
            ) WITH S3 (${helper.storageProperties()});
        """
        waiting_export.call(label, outFilePath, "csv")
        
    } finally {
        helper.deleteFiles("${outFilePath}/")
    }

    // 3. test csv_with_names
    uuid = UUID.randomUUID().toString()
    outFilePath = "${outfile_path_prefix}/${table_export_name}_${uuid}"
    label = "label_${uuid}"
    try {
        // exec export
        sql """
            EXPORT TABLE ${table_export_name} where user_id < 11 TO "${helper.uri(outFilePath)}/"
            PROPERTIES(
                "label" = "${label}",
                "format" = "csv_with_names",
                "column_separator"="ab",
                "line_delimiter" = "cc"
            ) WITH S3 (${helper.storageProperties()});
        """
        waiting_export.call(label, outFilePath, "csv")
        
    } finally {
        helper.deleteFiles("${outFilePath}/")
    }

    // 4. test csv_with_names_and_types
    uuid = UUID.randomUUID().toString()
    outFilePath = "${outfile_path_prefix}/${table_export_name}_${uuid}"
    label = "label_${uuid}"
    try {
        // exec export
        sql """
            EXPORT TABLE ${table_export_name} where user_id < 11 TO "${helper.uri(outFilePath)}/"
            PROPERTIES(
                "label" = "${label}",
                "format" = "csv_with_names_and_types",
                "column_separator"="ab",
                "line_delimiter" = "cc"
            ) WITH S3 (${helper.storageProperties()});
        """
        waiting_export.call(label, outFilePath, "csv")
        
    } finally {
        helper.deleteFiles("${outFilePath}/")
    }

    // 5. test csv with compression
    uuid = UUID.randomUUID().toString()
    outFilePath = "${outfile_path_prefix}/${table_export_name}_${uuid}"
    label = "label_${uuid}"
    try {
        // exec export
        sql """
            EXPORT TABLE ${table_export_name} where user_id < 11 TO "${helper.uri(outFilePath)}/"
            PROPERTIES(
                "label" = "${label}",
                "format" = "csv",
                "compress_type"="gz"
            ) WITH S3 (${helper.storageProperties()});
        """
        waiting_export.call(label, outFilePath, "csv.gz")
        
    } finally {
        helper.deleteFiles("${outFilePath}/")
    }

    try_sql("DROP TABLE IF EXISTS ${table_export_name}")
}
