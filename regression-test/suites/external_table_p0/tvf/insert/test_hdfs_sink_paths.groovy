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

suite("test_hdfs_sink_paths", "p0,external") {
    if (!context.config.otherConfigs.get("enableHiveTest")?.toBoolean()) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("hive2HdfsPort")
    def root = "hdfs://${host}:${port}"
    def base = "tmp/test_hdfs_sink_paths"

    // Each second insert must delete the previous output in the same directory the writer uses.
    def writeTwice = { String prefix, String storage ->
        for (int value : [1, 2]) {
            sql """INSERT INTO hdfs(
                "file_path" = "${prefix}", "format" = "csv", "delete_existing_files" = "true",
                "HADOOP.USERNAME" = "doris", ${storage}
            ) SELECT ${value}"""
        }
    }
    writeTwice("${base}/relative/out_", "'FS.DEFAULTFS'='${root}'")
    order_qt_relative """SELECT * FROM hdfs(
        "uri" = "${root}/${base}/relative/*", "hadoop.username" = "doris", "format" = "csv"
    )"""

    // The default includes a path already present in the qualified prefix. The BE strips only the root.
    writeTwice("${root}/${base}/qualified/out_", "'fs.defaultFS'='${root}/${base}'")
    order_qt_qualified """SELECT * FROM hdfs(
        "uri" = "${root}/${base}/qualified/*", "hadoop.username" = "doris", "format" = "csv"
    )"""

    if (context.config.otherConfigs.get("provisionViewfsFixture")?.toBoolean()) {
        // The single-container profile shares the FE configuration directory with this runner.
        def frontends = sql_return_maparray("SHOW FRONTENDS")
        if (frontends.size() != 1
                || !NetworkInterface.getByInetAddress(InetAddress.getByName(frontends[0].Host))) {
            throw new IllegalStateException("The temporary ViewFS mount requires a single local FE")
        }
        def dir = new File(getFeConfig("hadoop_config_dir")).toPath()
        Files.createDirectories(dir)
        for (String mount : ["default", "reports"]) {
            def resource = Files.createTempFile(dir, "test_hdfs_sink_", ".xml")
            try {
                String siteDefault = mount == "default" ? "" :
                        "<property><name>fs.defaultFS</name><value>viewfs://reports</value></property>"
                Files.writeString(resource, """<configuration>
                    ${siteDefault}
                    <property><name>fs.viewfs.mounttable.${mount}.link./warehouse</name>
                        <value>${root}/${base}</value></property>
                </configuration>""")
                writeTwice("viewfs:///warehouse/${mount}/out_", "'hadoop.config.resources'='${resource.fileName}'")
                String readBack = """SELECT * FROM hdfs(
                    "uri" = "${root}/${base}/${mount}/*", "hadoop.username" = "doris", "format" = "csv"
                )"""
                if (mount == "default") {
                    order_qt_default_viewfs readBack
                } else {
                    order_qt_named_viewfs readBack
                }
            } finally {
                Files.delete(resource)
            }
        }
    }
}
