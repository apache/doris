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

import java.nio.file.Files

suite("test_tvf_p0", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableHiveTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String nameNodeHost = context.config.otherConfigs.get("externalEnvIp")
        String hdfsPort = context.config.otherConfigs.get("hive2HdfsPort")

        qt_eof_check """select * from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/bad_store_sales.parquet",
            "format" = "parquet")
            where ss_store_sk = 4 and ss_addr_sk is null order by ss_item_sk"""

        // array_ancestor_null.parquet is parquet file whose values in the array column are all nulls in a page
        qt_array_ancestor_null """select count(list_double_col) from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/array_ancestor_null.parquet",
            "FS.DEFAULTFS" = "hdfs://${nameNodeHost}:${hdfsPort}",
            "format" = "parquet");
        """

        // all_nested_types.parquet is parquet file that contains all complext types
        qt_nested_types_parquet """select count(array0), count(array1), count(array2), count(array3), count(struct0), count(struct1), count(map0)
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/all_nested_types.parquet",
            "format" = "parquet");
        """

        // all_nested_types.orc is orc file that contains all complext types
        qt_nested_types_orc """select count(array0), count(array1), count(array2), count(array3), count(struct0), count(struct1), count(map0)
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/orc/all_nested_types.orc",
            "format" = "orc");
        """

        // (1): a row of complex type may be stored across more pages
        qt_row_cross_pages """select count(id), count(m1), count(m2)
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/row_cross_pages.parquet",
            "format" = "parquet");
        """

        // test for page v2 & fix_length_byte_array stored decimal
        qt_fix_byte_array """select *
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/fix_byte_array.snappy.parquet",
            "format" = "parquet");
        """

        // test for wrong page header
        qt_wrong_page_header """select * from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/wrong_page_header.parquet",
            "format" = "parquet") order by ss_ticket_number,ss_item_sk limit 10;
        """

        def checkViewfs = { String viewfsConfig ->
            // The same site reference must not route an otherwise native S3 writer to HDFS.
            sql """EXPLAIN SELECT 1 INTO OUTFILE "s3://outfile-bucket/test/data_" FORMAT AS CSV PROPERTIES (
                "s3.endpoint" = "https://s3.us-east-1.amazonaws.com", "s3.region" = "us-east-1",
                "s3.access_key" = "test-ak", "s3.secret_key" = "test-sk",
                "hadoop.config.resources" = "${viewfsConfig}")"""
            qt_viewfs """select count(id), count(m1), count(m2)
                from hdfs(
                "uri" = "viewfs://my-cluster/ns1/catalog/tvf/parquet/row_cross_pages.parquet",
                "format" = "parquet",
                "hadoop.config.resources" = "${viewfsConfig}")"""
        }
        String viewfsConfig = context.config.otherConfigs.get("viewfsHadoopConfigResources")
        if (viewfsConfig) {
            checkViewfs(viewfsConfig)
        } else if (context.config.otherConfigs.get("provisionViewfsFixture")?.toBoolean()) {
            // Only the single-container CI profile can provision the mount on the FE directly.
            def frontends = sql_return_maparray("SHOW FRONTENDS")
            if (frontends.size() != 1
                    || !NetworkInterface.getByInetAddress(InetAddress.getByName(frontends[0].Host))) {
                throw new IllegalStateException("Set viewfsHadoopConfigResources to an XML file on each FE "
                        + "when the runner and FE do not share a single host")
            }
            def configDir = new File(getFeConfig("hadoop_config_dir")).toPath()
            Files.createDirectories(configDir)
            def resource = Files.createTempFile(configDir, "test_tvf_viewfs_", ".xml")
            try {
                Files.writeString(resource, """<configuration>
                    <property><name>fs.viewfs.mounttable.my-cluster.link./ns1</name>
                        <value>hdfs://${nameNodeHost}:${hdfsPort}/</value></property>
                    <property><name>fs.viewfs.mounttable.my-cluster.homedir</name><value>/ns1</value></property>
                </configuration>""")
                checkViewfs(resource.fileName.toString())
            } finally {
                Files.delete(resource)
            }
        } else {
            logger.info("Set viewfsHadoopConfigResources to the FE's ViewFS XML resource to run qt_viewfs")
        }

        // (2): a row of complex type may be stored across more pages 
        qt_row_cross_pages_2  """select count(id), count(experiment)
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/row_cross_pages_2.parquet",
            "format" = "parquet");
        """ //149923

        qt_row_cross_pages_3  """select count(id), count(experiment)
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/row_cross_pages_2.parquet",
            "format" = "parquet") where id > 49923 ;
        """  // 74815 

        qt_row_cross_pages_4  """select count(id), count(experiment)
            from hdfs(
            "uri" = "hdfs://${nameNodeHost}:${hdfsPort}/catalog/tvf/parquet/row_cross_pages_2.parquet",
            "format" = "parquet")  where id < 300 ;
        """ //457 
    
    }
}
