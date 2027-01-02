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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

suite("test_hive_mixed_hadoop_bindings", "p0,external") {
    sql "drop catalog if exists test_hive_viewfs_oss_hdfs"
    sql """create catalog test_hive_viewfs_oss_hdfs properties (
        "type" = "hms", "hive.metastore.uris" = "thrift://127.0.0.1:9083", "test_connection" = "false",
        "fs.defaultFS" = "viewfs://mounts", "oss.hdfs.fs.defaultFS" = "oss://bucket",
        "oss.endpoint" = "cn-hangzhou.oss-dls.aliyuncs.com", "oss.access_key" = "ak", "oss.secret_key" = "sk"
    )"""
    test {
        sql """alter catalog test_hive_viewfs_oss_hdfs set properties ("fs.defaultFS" = "file:///")"""
        exception "Unsupported Hadoop property: fs.defaultFS"
    }

    sql "drop catalog if exists test_hive_optional_oss_root"
    sql """create catalog test_hive_optional_oss_root properties (
        "type" = "hms", "hive.metastore.uris" = "thrift://127.0.0.1:9083", "test_connection" = "false",
        "fs.defaultFS" = "viewfs://mounts",
        "oss.endpoint" = "cn-hangzhou.oss-dls.aliyuncs.com", "oss.access_key" = "ak", "oss.secret_key" = "sk"
    )"""
    sql """alter catalog test_hive_optional_oss_root set properties (
        "fs.defaultFS" = "jfs://volume", "oss.hdfs.fs.defaultFS" = "oss://bucket",
        "fs.jfs.impl" = "io.juicefs.JuiceFileSystem", "fs.AbstractFileSystem.jfs.impl" = "io.juicefs.JuiceFS",
        "juicefs.volume.meta" = "redis://127.0.0.1:6379/0"
    )"""
    test {
        sql """alter catalog test_hive_optional_oss_root set properties ("juicefs.volume.unlisted" = "unused")"""
        exception "Unsupported Hadoop property: juicefs.volume.unlisted"
    }

    sql "drop catalog if exists test_hive_minio_hdfs"
    sql """create catalog test_hive_minio_hdfs properties (
        "type" = "hms", "hive.metastore.uris" = "thrift://127.0.0.1:9083", "test_connection" = "false",
        "s3.endpoint" = "http://127.0.0.1:9000", "s3.region" = "us-east-1",
        "warehouse" = "s3a://warehouse/", "fs.s3a.path.style.access" = "true", "fs.s3a.connection.maximum" = "80",
        "fs.s3a.connection.request.timeout" = "15000", "fs.s3a.connection.establish.timeout" = "2500"
    )"""
    test {
        sql """alter catalog test_hive_minio_hdfs set properties ("fs.s3a.unknown" = "unused")"""
        exception "Unsupported Hadoop property: fs.s3a.unknown"
    }

    sql "drop catalog if exists test_hive_azure_hdfs"
    sql """create catalog test_hive_azure_hdfs properties (
        "type" = "hms", "hive.metastore.uris" = "thrift://127.0.0.1:9083", "test_connection" = "false",
        "azure.endpoint" = "https://acct.blob.core.windows.net", "azure.account_name" = "acct",
        "azure.account_key" = "key", "fs.azure.readaheadqueue.depth" = "8",
        "fs.azure.read.request.size" = "8388608", "fs.azure.read.readahead.blocksize" = "8388608"
    )"""
    test {
        sql """alter catalog test_hive_azure_hdfs set properties ("fs.azure.unlisted" = "unused")"""
        exception "Unsupported Hadoop property: fs.azure.unlisted"
    }

    sql "drop catalog if exists test_hive_juicefs_gcs"
    sql """create catalog test_hive_juicefs_gcs properties (
        "type" = "hms", "hive.metastore.uris" = "thrift://127.0.0.1:9083", "test_connection" = "false",
        "fs.defaultFS" = "jfs://cluster", "gs.endpoint" = "http://127.0.0.1:9000",
        "gs.access_key" = "gcs-ak", "gs.secret_key" = "gcs-sk", "fs.s3a.endpoint.region" = "us-east-1"
    )"""
    test {
        sql """alter catalog test_hive_juicefs_gcs set properties ("fs.s3a.unknown" = "unused")"""
        exception "Unsupported Hadoop property: fs.s3a.unknown"
    }
}
