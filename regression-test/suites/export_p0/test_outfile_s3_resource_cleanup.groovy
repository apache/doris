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
import org.apache.doris.regression.util.JdbcUtils

suite("test_outfile_s3_resource_cleanup", "docker") {
    if ("Azure".equalsIgnoreCase(getS3Provider())) {
        logger.info("Skipping named S3 OUTFILE because only Azure Blob Storage is configured")
        return
    }
    // This setting is immutable. Keep deletion enabled only in this suite's cluster.
    def options = new ClusterOptions()
    options.feConfigs += ['enable_delete_existing_files=true']
    docker(options) {
        def config = sql "ADMIN SHOW FRONTEND CONFIG LIKE 'enable_delete_existing_files'"
        assertTrue(config[0][1].toBoolean())

        def client = getS3Client()
        def token = getS3SessionToken()
        def session = token ? """ "s3.session_token" = "${token}", """ : ""
        String bucket = getS3BucketName()
        String prefix = "regression/test_outfile_s3_resource_cleanup/${UUID.randomUUID()}/"
        String target = "s3://${bucket}/${prefix}part"
        def keys = { client.listObjects(bucket, prefix).objectSummaries.collect { it.key }.toSet() }
        try {
            JdbcUtils.executeToList(context.getConnection(), """CREATE RESOURCE "cleanup_store" PROPERTIES (
                "type" = "s3", "s3.bucket" = "${bucket}", "s3.root.path" = "${prefix}",
                "s3.endpoint" = "${getS3Endpoint()}", "s3.region" = "${getS3Region()}",
                "s3.access_key" = "${getS3AK()}", "s3.secret_key" = "${getS3SK()}",
                ${session}"provider" = "${getS3Provider()}", "s3_validity_check" = "false")""")
            sql """SELECT 1 INTO OUTFILE "${target}" PROPERTIES (
                "s3.resource" = "cleanup_store", "success_file_name" = "_SUCCESS")"""
            def previous = keys()
            assertTrue(previous.contains(prefix + "part_SUCCESS"))
            assertTrue(previous.any { it.endsWith(".csv") })

            test {
                sql """SELECT 2 INTO OUTFILE "${target}" PROPERTIES (
                    "s3.resource" = "cleanup_store", "file_suffix" = "csv?x",
                    "delete_existing_files" = "true")"""
                exception "Invalid file_suffix for s3.resource"
            }
            assertEquals(previous, keys())

            test {
                sql """SELECT 2 INTO OUTFILE "${target}" FORMAT AS JSON PROPERTIES (
                    "s3.resource" = "cleanup_store", "delete_existing_files" = "true")"""
                exception "Unsupported s3.resource OUTFILE format"
            }
            assertEquals(previous, keys())

            sql """ALTER RESOURCE "cleanup_store" PROPERTIES ("use_path_style" = "0")"""
            test {
                sql """SELECT 2 INTO OUTFILE "${target}" PROPERTIES (
                    "s3.resource" = "cleanup_store", "delete_existing_files" = "true")"""
                exception "Invalid use_path_style"
            }
            assertEquals(previous, keys())
            sql """ALTER RESOURCE "cleanup_store" PROPERTIES ("use_path_style" = "false")"""

            // A malformed writer timeout must fail before FE cleanup can remove a valid export.
            sql """ALTER RESOURCE "cleanup_store" PROPERTIES ("s3.connection.request.timeout" = "3s")"""
            test {
                sql """SELECT 2 INTO OUTFILE "${target}" PROPERTIES (
                    "s3.resource" = "cleanup_store", "delete_existing_files" = "true")"""
                exception "Invalid AWS_REQUEST_TIMEOUT_MS"
            }
            assertEquals(previous, keys())
            sql """ALTER RESOURCE "cleanup_store" PROPERTIES ("s3.connection.request.timeout" = "3000")"""

            sql """SELECT 3 INTO OUTFILE "s3://${bucket}/${prefix}new_" PROPERTIES (
                "s3.resource" = "cleanup_store", "delete_existing_files" = "true")"""
            def current = keys()
            assertTrue(current.any { it.startsWith(prefix + "new_") })
            assertTrue(previous.intersect(current).isEmpty())
        } finally {
            try_sql 'DROP RESOURCE IF EXISTS "cleanup_store"'
            keys().each { client.deleteObject(bucket, it) }
        }
    }
}
