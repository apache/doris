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

import org.apache.doris.regression.suite.ClusterOptions

suite("test_internal_bucket_protection", "p0,docker") {
    if (!isCloudMode()) {
        return
    }
    def options = new ClusterOptions()
    options.cloudMode = true
    options.enableStorageVault = true
    options.setFeNum(1)
    options.setBeNum(1)
    options.feConfigs += ["enable_delete_existing_files=true", "cloud_cluster_check_interval_second=1"]

    docker(options) {
        sql "DROP TABLE IF EXISTS internal_bucket_source"
        sql """CREATE TABLE internal_bucket_source (k INT) DUPLICATE KEY(k)
               DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
        sql "INSERT INTO internal_bucket_source VALUES (1)"

        // A non-default vault with no live object service. All failures must precede remote I/O.
        def props = """
            "s3.endpoint"="store.example.invalid", "s3.region"="us-east-1",
            "s3.access_key"="test-ak", "s3.secret_key"="test-sk"
        """
        sql """CREATE STORAGE VAULT protected_files PROPERTIES (
                "type"="S3", "provider"="S3", "s3.bucket"="protected-bucket",
                "s3.root.path"="warehouse", "s3_validity_check"="false", $props)"""

        def path = "s3://protected-bucket/outside-warehouse/data"
        def denied = "Direct access to an internal storage bucket is forbidden"
        test {
            sql """SELECT * FROM S3("uri"="$path", "format"="csv", $props)"""
            exception denied
        }
        test {
            sql """SELECT * FROM internal_bucket_source INTO OUTFILE "$path"
                   FORMAT AS CSV PROPERTIES ("delete_existing_files"="true", $props)"""
            exception denied
        }
        test {
            sql """EXPORT TABLE internal_bucket_source TO "$path"
                   PROPERTIES ("delete_existing_files"="true") WITH S3 ($props)"""
            exception denied
        }
    }
}
