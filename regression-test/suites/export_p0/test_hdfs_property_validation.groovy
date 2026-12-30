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
            "hadoop.password" = "unused",
            "dfs.client.hedged.read.threadpool.size" = "128",
            "dfs.client.hedged.read.threshold.millis" = "500",
            "dfs.client.retry.max.attempts" = "0x3",
            "dfs.client.use.datanode.hostname" = "true")
    """

    test {
        sql """
            EXPLAIN SELECT 1 INTO OUTFILE "hdfs://ns/data/out_" FORMAT AS CSV PROPERTIES (
                "fs.defaultFS" = "hdfs://other")
        """
        exception "conflicts with fs.defaultFS"
    }
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "jfs://cluster/test/output/" FORMAT AS CSV PROPERTIES (
            "hadoop.username" = "writer", "fs.jfs.impl" = " io.juicefs.JuiceFileSystem ",
            "juicefs.meta" = "redis://127.0.0.1:6379/1")
    """

    // Check provider selection both before and after binding typed values.
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "jfs://cluster/test/output/" FORMAT AS CSV PROPERTIES (
            "fs.defaultFS" = "  jfs://cluster  ", "juicefs.meta" = "redis://127.0.0.1:6379/1")
    """
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "hdfs://ns/test/output/" FORMAT AS CSV PROPERTIES (
            "fs.defaultFS" = "hdfs://ns", "hdfs.authentication.type" = " simple ",
            "ipc.client.fallback-to-simple-auth-allowed" = " false ")
    """
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "oss://bucket/test/output/" FORMAT AS CSV PROPERTIES (
            "oss.hdfs.enabled" = "true", "oss.hdfs.fs.defaultFS" = "oss://bucket",
            "oss.endpoint" = "cn-hangzhou.oss-dls.aliyuncs.com", "oss.access_key" = "ak", "oss.secret_key" = "sk")
    """
    test {
        sql '''
            EXPLAIN SELECT 1 INTO OUTFILE "hdfs://ns/test/output/" FORMAT AS CSV PROPERTIES (
                "fs.defaultFS" = "hdfs://ns", "dfs.client.read.shortcircuit" = "${local.reader}")
        '''
        exception "Unsupported Hadoop property: dfs.client.read.shortcircuit"
    }

    // The typed binder ignores blank defaults and trims explicit URI values.
    for (String defaultFs : ["", "  ", "  hdfs://127.0.0.1:8020  "]) {
        sql """
            EXPLAIN SELECT 1 INTO OUTFILE "hdfs://127.0.0.1:8020/test/output/"
            FORMAT AS CSV PROPERTIES ("fs.defaultFS" = "${defaultFs}", "hadoop.username" = "doris")
        """
    }

    for (String scheme : ["webhdfs", "swebhdfs"]) {
        sql """
            EXPLAIN SELECT 1 INTO OUTFILE "${scheme}://NN.EXAMPLE.ORG:9870/test/output/"
            FORMAT AS CSV PROPERTIES ("fs.defaultFS" = "${scheme}://nn.example.org:9870")
        """
        test {
            sql """
                EXPLAIN SELECT 1 INTO OUTFILE "${scheme}://NN.EXAMPLE.ORG:9870/test/output/"
                FORMAT AS CSV PROPERTIES ("fs.defaultFS" = "${scheme}://nn.example.org:9871")
            """
            exception "Unsupported Hadoop property: fs.defaultFS"
        }
    }

    // Exercise both the SQL default and the default OUTFILE derives from the destination.
    for (String defaultFs : ["webhdfs://127.0.0.1:9870", "swebhdfs://127.0.0.1:9871",
                             "abfss://exports@account.dfs.core.windows.net",
                             "abfss://Finance@onelake.dfs.fabric.microsoft.com",
                             "wasbs://exports@account.blob.core.windows.net",
                             "gs://export-bucket", "gs://report_archive", "obs://export-bucket", "s3a://export-bucket",
                             "ftp://127.0.0.1:21"]) {
        sql """
            EXPLAIN SELECT 1 INTO OUTFILE "${defaultFs}/test/output/"
            FORMAT AS CSV PROPERTIES ("fs.defaultFS" = "${defaultFs}", "hadoop.username" = "doris")
        """
    }
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "abfs://exports@account.dfs.core.windows.net/test/output/"
        FORMAT AS CSV PROPERTIES ("hadoop.username" = "doris")
    """
    for (String defaultFs : ["file:///", "s3a://another-bucket", "s3a://user@export-bucket"]) {
        test {
            sql """
                EXPLAIN SELECT 1 INTO OUTFILE "s3a://export-bucket/test/output/"
                FORMAT AS CSV PROPERTIES ("fs.defaultFS" = "${defaultFs}", "hadoop.username" = "doris")
            """
            exception "Unsupported Hadoop property: fs.defaultFS"
        }
    }
    test {
        sql """
            EXPLAIN INSERT INTO hdfs(
                "file_path" = "hdfs://127.0.0.1:8020/test/output_",
                "format" = "csv",
                "fs.defaultFS" = "webhdfs://127.0.0.1:9870") SELECT 1
        """
        exception "Unsupported Hadoop property: fs.defaultFS"
    }

    // A native S3 sink must not need the shared Hadoop site file on the FE.
    sql """
        EXPLAIN INSERT INTO s3(
            "file_path" = "s3://writer-bucket/test/output_", "format" = "csv",
            "s3.endpoint" = "s3.us-east-1.amazonaws.com", "s3.region" = "us-east-1",
            "s3.access_key" = "test-ak", "s3.secret_key" = "test-sk",
            "hadoop.config.resources" = "shared-site.xml", "delete_existing_files" = "true") SELECT 1
    """
    // A shared XML reference must not override the provider selected by its native endpoint.
    sql """
        EXPLAIN INSERT INTO s3(
            "file_path" = "gs://writer-bucket/test/output_", "format" = "csv",
            "gs.endpoint" = "https://storage.googleapis.com", "gs.access_key" = "test-ak",
            "gs.secret_key" = "test-sk", "hadoop.config.resources" = "shared-site.xml") SELECT 1
    """
    // WITH S3 binds before table lookup. Stop there so the test needs no object store.
    test {
        sql """
            LOAD LABEL shared_site_load (
                DATA INFILE("s3://reader-bucket/input/*") INTO TABLE missing_shared_site_table
            ) WITH S3 (
                "s3.endpoint" = "http://127.0.0.1:9000", "s3.region" = "us-east-1",
                "s3.access_key" = "test-ak", "s3.secret_key" = "test-sk",
                "hadoop.config.resources" = "shared-site.xml")
        """
        exception "Unknown table 'missing_shared_site_table'"
    }

    // Ordinary HDFS writers still need the NameNode list when overriding a node address.
    test {
        sql """
            EXPLAIN INSERT INTO hdfs(
                "file_path" = "hdfs://cold/test/output_", "format" = "csv",
                "dfs.nameservices" = "cold", "dfs.namenode.rpc-address.cold.nn2" = "nn2:8020") SELECT 1
        """
        exception "Missing property: dfs.ha.namenodes.cold"
    }

    test {
        sql """
            EXPLAIN INSERT INTO hdfs(
                "file_path" = "hdfs://cold/test/output_", "format" = "csv",
                "fs.defaultFS" = "hdfs://cold", "dfs.namenode.rpc-address.cold.nn2" = "nn2:8020") SELECT 1
        """
        exception "Unsupported Hadoop property: dfs.namenode.rpc-address.cold.nn2"
    }

    // The file prefix is not a URI to parse. Only its filesystem root is a routing hint.
    sql """
        EXPLAIN INSERT INTO hdfs(
            "file_path" = "hdfs://127.0.0.1:8020/team reports/output_",
            "format" = "csv", "HADOOP.USERNAME" = "etl") SELECT 1
    """
    sql """
        EXPLAIN SELECT 1 INTO OUTFILE "hdfs://ns/test/output/" FORMAT AS CSV PROPERTIES (
            "fs.defaultFS" = "hdfs://ns", "dfs.nameservices" = "ns", "dfs.ha.namenodes.ns" = "nn1,nn2",
            "dfs.namenode.rpc-address.ns.nn1" = "  nn1.example.org:8020  ",
            "dfs.namenode.rpc-address.ns.nn2" = "nn2.example.org:8020",
            "dfs.client.failover.proxy.provider.ns" =
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider")
    """
    test {
        sql """
            EXPLAIN INSERT INTO hdfs(
                "file_path" = "hdfs://127.0.0.1:8020/test/output_",
                "format" = "csv", "FS.DEFAULTFS" = "file:///") SELECT 1
        """
        exception "Unsupported Hadoop property: fs.defaultFS"
    }

    // Only Hadoop interprets tuning values. EXPLAIN does not construct the writer.
    sql """
        EXPLAIN INSERT INTO hdfs(
            "file_path" = "hdfs://127.0.0.1:8020/test/output_",
            "format" = "csv",
            "dfs.client.read.prefetch.size" = "4194304",
            "dfs.client.hedged.read.threadpool.size" = "-1",
            "dfs.client.failover.random.order" = "default") SELECT 1
    """
    test {
        sql """
            EXPLAIN INSERT INTO hdfs(
                "file_path" = "hdfs://127.0.0.1:8020/test/output_",
                "format" = "csv",
                "fs.local.support" = "true") SELECT 1
        """
        exception "hdfs() requires an HDFS-compatible filesystem"
    }
    test {
        sql """
            EXPLAIN INSERT INTO hdfs(
                "file_path" = "hdfs://127.0.0.1:8020/test/output_",
                "format" = "csv",
                "hadoop.rpc.protection" = "unsupported") SELECT 1
        """
        exception "Unsupported Hadoop property: hadoop.rpc.protection"
    }

    // All failures must come from FE analysis.
    for (String key : ["fs.unlisted", "dfs.unlisted", "hadoop.unlisted", "fs.viewfs.mounttable.ns.homedir",
                        "dfs.client.retry.unlisted", "dfs.domain.socket.path", "dfs.client.use.legacy.blockreader.local",
                        "hadoop.security.authentication"]) {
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
    // A regular user may still set ordinary client options. All typed aliases remain checked.
    def user = "test_hdfs_property_reader"
    def password = "T1_" + UUID.randomUUID().toString().replace("-", "")
    def db = (sql "SELECT DATABASE()")[0][0]
    try_sql "DROP USER '${user}'"
    sql """CREATE USER '${user}' IDENTIFIED BY '${password}'"""
    try {
        sql """GRANT SELECT_PRIV ON ${db}.* TO '${user}'"""
        if (isCloudMode()) {
            def cluster = (sql "SHOW CLUSTERS")[0][0]
            sql """GRANT USAGE_PRIV ON CLUSTER `${cluster}` TO '${user}'"""
        }
        connect(user, password, getCurDbConnectUrl()) {
            sql """EXPLAIN SELECT 1 INTO OUTFILE 'hdfs://NN.EXAMPLE.ORG/data/out_' FORMAT AS CSV PROPERTIES (
                       'fs.defaultFS'='hdfs://nn.example.org:8020', 'hadoop.security.token.service.use_ip'=' false ')"""
            sql """EXPLAIN SELECT id FROM test_hdfs_property_validation_tbl
                   INTO OUTFILE 'hdfs://nn/data/out_' FORMAT AS CSV PROPERTIES (
                       'fs.defaultFS'='hdfs://nn', 'hadoop.username'='doris', 'dfs.replication'='2')"""
            test {
                sql """EXPLAIN SELECT 1 INTO OUTFILE 'hdfs://nn/data/out_' FORMAT AS CSV PROPERTIES (
                           'fs.defaultFS'='hdfs://nn', 'hdfs.authentication.type'='simple',
                           'hadoop.security.authentication'='unsupported')"""
                exception "Unsupported Hadoop property: hadoop.security.authentication"
            }
        }
    } finally {
        sql """DROP USER '${user}'"""
    }

    test {
        sql """
            EXPORT TABLE test_hdfs_property_validation_tbl
            TO "abfss://exports@account.dfs.core.windows.net/test/export/"
            WITH HDFS (
                "fs.defaultFS" = "abfss://other@account.dfs.core.windows.net",
                "hadoop.username" = "doris")
        """
        exception "Unsupported Hadoop property: fs.defaultFS"
    }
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
