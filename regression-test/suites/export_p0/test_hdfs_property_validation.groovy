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

suite("test_hdfs_property_validation", "p0") {
    // EXPLAIN checks the valid path without opening a writer or requiring a running Hadoop service.
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "hdfs://127.0.0.1:8020/test/output/"
        FORMAT AS CSV PROPERTIES (
            "fs.defaultFS" = "hdfs://127.0.0.1:8020",
            "hadoop.username" = "hadoop",
            "dfs.client.use.datanode.hostname" = "true")
    """

    // All failures must come from FE analysis.
    for (String key : ["fs.unlisted", "dfs.unlisted", "hadoop.unlisted", "fs.viewfs.mounttable.ns.homedir"]) {
        test {
            sql """
                SELECT * FROM hdfs(
                    "uri" = "hdfs://127.0.0.1:8020/test/data.csv",
                    "format" = "csv",
                    "${key}" = "unused")
            """
            exception "Unsupported Hadoop property: ${key}"
        }
    }

    sql 'DROP RESOURCE IF EXISTS "test_hdfs_property_validation_resource"'
    sql """
        CREATE RESOURCE "test_hdfs_property_validation_resource"
        PROPERTIES ("type" = "hdfs", "fs.defaultFS" = "hdfs://127.0.0.1:8020")
    """
    try {
        test {
            sql """
                SELECT * FROM hdfs(
                    "resource" = "test_hdfs_property_validation_resource",
                    "uri" = "hdfs://127.0.0.1:8020/test/data.csv",
                    "format" = "csv",
                    "dfs.unlisted" = "unused")
            """
            exception "Unsupported Hadoop property: dfs.unlisted"
        }
    } finally {
        sql 'DROP RESOURCE "test_hdfs_property_validation_resource"'
    }

    test {
        sql """
            SELECT 1 INTO OUTFILE "hdfs://127.0.0.1:8020/test/output/"
            FORMAT AS CSV PROPERTIES (
                "fs.defaultFS" = "hdfs://127.0.0.1:8020",
                "dfs.unlisted" = "unused")
        """
        exception "Unsupported Hadoop property: dfs.unlisted"
    }

    sql "DROP TABLE IF EXISTS test_hdfs_property_validation_tbl"
    sql """
        CREATE TABLE test_hdfs_property_validation_tbl (id INT)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    test {
        sql """
            EXPORT TABLE test_hdfs_property_validation_tbl
            TO "hdfs://127.0.0.1:8020/test/export/"
            WITH HDFS (
                "fs.defaultFS" = "hdfs://127.0.0.1:8020",
                "hadoop.unlisted" = "unused")
        """
        exception "Unsupported Hadoop property: hadoop.unlisted"
    }
}
