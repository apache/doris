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

suite("test_export_with_parallelism", "p2") {
    // open nereids
    sql """ set enable_nereids_planner=true """
    sql """ set enable_fallback_to_original_planner=false """

    
    String ak = getS3AK()
    String sk = getS3SK()
    String s3_endpoint = getS3Endpoint()
    String region = getS3Region()
    String bucket = context.config.otherConfigs.get("s3BucketName");


    def table_export_name = "test_export_with_parallelism"
    def table_load_name = "test_load_with_parallelism"


    // create table and insert data
    sql """ DROP TABLE IF EXISTS ${table_export_name} """
    sql """
    CREATE TABLE IF NOT EXISTS ${table_export_name} (
        `id` int(11) NULL,
        `name` string NULL,
        `age` int(11) NULL
        )
        DISTRIBUTED BY HASH(id) BUCKETS 3
        PROPERTIES("replication_num" = "1");
    """
    StringBuilder sb = new StringBuilder()
    int i = 1
    for (; i < 100; i ++) {
        sb.append("""
            (${i}, 'ftw-${i}', ${i + 18}),
        """)
    }
    sb.append("""
            (${i}, NULL, NULL)
        """)
    sql """ INSERT INTO ${table_export_name} VALUES
            ${sb.toString()}
        """
    qt_select_export """ SELECT * FROM ${table_export_name} t ORDER BY id; """


    def waiting_export = { export_label, parallelism, parallelWriters = false ->
        while (true) {
            def res = sql """ show export where label = "${export_label}" """
            logger.info("export state: " + res[0][2])
            if (res[0][2] == "FINISHED") {
                def json = parseJson(res[0][11])
                assert json instanceof List

                // because parallelism = min(parallelism, tablets_num)
                assertEquals(Integer.min(3, parallelism), json.size())

                if (parallelWriters) {
                    def writers = json[0]
                    assertTrue(writers.size() > 1)
                    writers.each { assertEquals("1", it.fileNumber) }
                    return writers.collect { it.url }
                }

                List<String> resultUrl = new ArrayList<String>();
                // because parallelism = min(parallelism, tablets_num)
                for (int idx = 0; idx < parallelism && idx < 3; ++idx) {
                    assertEquals("1", json.fileNumber[idx][0])
                    assertFalse(json.url[idx][0].contains("*"))
                    assertTrue(json.url[idx][0].contains("_0."))
                    log.info("outfile_path: ${json.url[idx][0]}")
                    resultUrl.add(json.url[idx][0])
                }

                return resultUrl;
            } else if (res[0][2] == "CANCELLED") {
                throw new IllegalStateException("""export failed: ${res[0][10]}""")
            } else {
                sleep(5000)
            }
        }
    }

    def test_export = {format, file_suffix, isDelete, parallelism, whereExpr ->
        def uuid = UUID.randomUUID().toString()
        def outFilePath = """${bucket}/export/${table_export_name}/${uuid}/exp_"""
        // exec export
        sql """
            EXPORT TABLE ${table_export_name}  ${whereExpr}  TO "s3://${outFilePath}"
            PROPERTIES(
                "label" = "${uuid}",
                "format" = "${format}",
                "parallelism" = "${parallelism}",
                "data_consistency" = "none",
                "delete_existing_files"="${isDelete}"
            )
            WITH s3 (
                "s3.endpoint" = "${s3_endpoint}",
                "s3.region" = "${region}",
                "s3.secret_key"="${sk}",
                "s3.access_key" = "${ak}",
                "provider" = "${getS3Provider()}"
            );
        """

        def outfile_url_list = waiting_export.call(uuid, parallelism)
        outfile_url_list.each { assertTrue(it.endsWith("_0.${file_suffix}")) }

        // create table and insert
        sql """ DROP TABLE IF EXISTS ${table_load_name} """
        sql """
        CREATE TABLE IF NOT EXISTS ${table_load_name} (
            `id` int(11) NULL,
            `name` string NULL,
            `age` int(11) NULL
            )
            DISTRIBUTED BY HASH(id) BUCKETS 3
            PROPERTIES("replication_num" = "1");
        """

        // because parallelism = min(parallelism, tablets_num)
        for (int j = 0; j < parallelism && j < 3; ++j) {
            def csvSchemaProps = ""
            if (format in ["csv", "csv_with_names", "csv_with_names_and_types"]) {
                csvSchemaProps = """
                        "column_separator" = "\t",
                        "csv_schema" = "id:int;name:string;age:int",
                """
            }
            // check data correctness
            sql """ insert into ${table_load_name}
                        select * from s3(
                        "uri" = "http://${bucket}.${s3_endpoint}${outfile_url_list.get(j).substring(5 + bucket.length())}",
                        "s3.access_key"= "${ak}",
                        "s3.secret_key" = "${sk}",
                        "format" = "${format}",
                        ${csvSchemaProps}
                        "region" = "${region}",
                        "provider" = "${getS3Provider()}",
                        "use_path_style" = "false" -- aliyun does not support path_style
                );
                """
        }

        order_qt_select """ select * from ${table_load_name}; """
    }

    // parallelism = 2
    test_export('csv', 'csv', true, 2,"");
    test_export('parquet', 'parquet', true, 2,"");
    test_export('orc', 'orc', true, 2,"");
    test_export('csv_with_names', 'csv', true, 2,"");
    test_export('csv_with_names_and_types', 'csv', true, 2,"");


    // parallelism = 3
    test_export('csv', 'csv', true, 3,"");
    test_export('parquet', 'parquet', true, 3,"");
    test_export('orc', 'orc', true, 3,"");
    test_export('csv_with_names', 'csv', true, 3,"");
    test_export('csv_with_names_and_types', 'csv', true, 3,"");

    // parallelism = 4
    test_export('csv', 'csv', true, 4,"");
    test_export('parquet', 'parquet', true, 4,"");
    test_export('orc', 'orc', true, 4,"");
    test_export('csv_with_names', 'csv', true, 4,"");
    test_export('csv_with_names_and_types', 'csv', true, 4,"");


    // where ...
    test_export('parquet', 'parquet', true, 4, " where id > 10 ");
    test_export('orc', 'orc', true, 5, " where age < 50");
    test_export('parquet', 'parquet', true, 6,  """ where name != 'ftw-1'  """);
    test_export('orc', 'orc', true, 7, " where age%2 = 0 ");
    test_export('parquet', 'parquet', true, 9,  """ where age = 13 """);
    test_export('orc', 'orc', true, 10, " where id = 13 ");

    // One FE task can receive a separate attachment from each parallel writer.
    def helper = new ExportTestHelper(delegate)
    def label = "parallel_writers_${UUID.randomUUID().toString().replace('-', '')}"
    def directory = "regression/test_export_with_parallelism/${label}/"
    def oldParallel = sql("select @@enable_parallel_outfile, @@parallel_pipeline_task_num")[0]
    try {
        sql "set enable_parallel_outfile = true"
        sql "set parallel_pipeline_task_num = 3"
        sql """EXPORT TABLE ${table_export_name} TO "${helper.uri(directory)}part_"
               PROPERTIES("label" = "${label}", "format" = "parquet", "parallelism" = "1",
                          "data_consistency" = "none")
               WITH S3 (${helper.storageProperties()})"""
        def urls = waiting_export(label, 1, true)
        assertEquals(urls.size(), urls.toSet().size())
        assertEquals(helper.keys(directory).collect { helper.uri(it) }.toSet(), urls.toSet())
        def reads = urls.collect { url ->
            """SELECT * FROM S3("uri" = "${url}", "format" = "parquet", ${helper.storageProperties()})"""
        }
        def actual = sql "SELECT * FROM (${reads.join(' UNION ALL ')}) t ORDER BY id"
        def expected = sql "SELECT * FROM ${table_export_name} ORDER BY id"
        assertEquals(expected, actual)
    } finally {
        try {
            sql "set enable_parallel_outfile = ${oldParallel[0]}"
            sql "set parallel_pipeline_task_num = ${oldParallel[1]}"
        } finally {
            helper.deleteFiles(directory)
        }
    }
}
