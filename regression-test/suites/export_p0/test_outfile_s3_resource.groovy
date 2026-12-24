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

import org.apache.doris.regression.util.JdbcUtils

suite("test_outfile_s3_resource", "p0") {
    if ("Azure".equalsIgnoreCase(getS3Provider())) {
        logger.info("Skipping named S3 OUTFILE because only Azure Blob Storage is configured")
        return
    }
    def bucket = getS3BucketName()
    def client = getS3Client()
    def token = getS3SessionToken()
    def session = token ? """ "s3.session_token" = "${token}", """ : ""
    def keys = { String path -> client.listObjects(bucket, path).objectSummaries.collect { it.key } }
    def storage = """
        "s3.endpoint" = "${getS3Endpoint()}", "s3.region" = "${getS3Region()}",
        "s3.access_key" = "${getS3AK()}", "s3.secret_key" = "${getS3SK()}",
        ${session}"provider" = "${getS3Provider()}"
    """
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def resource = "outfile_store_${suffix}"
    def spacedResource = "outfile_spaced_${suffix}"
    def user = "outfile_user_${suffix}"
    def password = UUID.randomUUID().toString()
    String prefix = "regression/test_outfile_s3_resource/${suffix}/"
    def target = "s3://${bucket}/${prefix}part"
    def exportSql = """
        SELECT 42 AS id INTO OUTFILE "${target}" FORMAT AS ORC
        PROPERTIES ("s3.resource" = "${resource}", "success_file_name" = "_SUCCESS")
    """
    def url = "jdbc:mysql://${context.config.jdbcUrl.split('/')[2]}/information_schema"

    try {
        JdbcUtils.executeToList(context.getConnection(), """CREATE RESOURCE "${resource}" PROPERTIES (
            "type" = "s3", "s3.bucket" = "${bucket}", "s3.root.path" = "${prefix}",
            "s3_validity_check" = "false", ${storage})""")
        JdbcUtils.executeToList(context.getConnection(), "CREATE USER '${user}' IDENTIFIED BY '${password}'")
        if (isCloudMode()) {
            // SHOW CLUSTERS sorts by name, so a standby group can appear before the session's group.
            def cluster = sql_return_maparray("SHOW CLUSTERS").find { it.is_current == "TRUE" }?.cluster
            assertTrue(cluster != null && !cluster.isEmpty(), "Expected a current compute group for OUTFILE")
            sql "GRANT USAGE_PRIV ON CLUSTER `${cluster}` TO '${user}'"
        }
        connectToDoris(user, password, url) {
            test {
                sql exportSql
                exception "privilege(s) on resource ${resource}"
            }
        }
        sql "GRANT USAGE_PRIV ON RESOURCE '${resource}' TO '${user}'"
        connectToDoris(user, password, url) {
            sql exportSql
        }

        assertTrue(keys(prefix).contains(prefix + "part_SUCCESS"))
        // The suite SQL logger prints full statements. Compare only the data for credential-bearing queries.
        def (rows, _) = JdbcUtils.executeToList(context.getConnection(),
                """SELECT id FROM S3("uri" = "${target}*.orc", "format" = "orc", ${storage}) ORDER BY id""")
        assertEquals(1, rows.size())
        assertEquals("42", rows[0][0].toString())

        test {
            sql """SELECT 1 INTO OUTFILE "${target}" PROPERTIES (
                "s3.resource" = "${resource}", "s3.region" = "us-east-1")"""
            exception "cannot be combined with s3.resource"
        }
        test {
            sql """SELECT 1 INTO OUTFILE "s3://${bucket}/${prefix}../outside_"
                PROPERTIES ("s3.resource" = "${resource}")"""
            exception "outside the S3 resource"
        }
        String spaced = prefix + "export archive/"
        JdbcUtils.executeToList(context.getConnection(), """CREATE RESOURCE "${spacedResource}" PROPERTIES (
            "type" = "s3", "s3.bucket" = "${bucket}", "s3.root.path" = "${spaced}",
            "fs.s3.support" = "true", "s3.credentials_provider_type" = "ENVIRONMENT",
            "s3_validity_check" = "false", ${storage})""")
        sql """SELECT 1 INTO OUTFILE "s3://${bucket}/${spaced}part"
            PROPERTIES ("s3.resource" = "${spacedResource}", "file_suffix" = "", "success_file_name" = "_SUCCESS")"""
        def spacedKeys = keys(spaced)
        assertTrue(spacedKeys.contains(spaced + "part_SUCCESS"))
        assertTrue(spacedKeys.any { it.endsWith(".csv") })

        def deleteConfig = sql "ADMIN SHOW FRONTEND CONFIG LIKE 'enable_delete_existing_files'"
        def deleteEnabled = deleteConfig[0][1].toBoolean()
        // Reusing the same prefix makes an accidental cleanup visible in the previous export.
        test {
            sql """SELECT 1 INTO OUTFILE "s3://${bucket}/${spaced}part" PROPERTIES (
                "s3.resource" = "${spacedResource}", "file_suffix" = "csv?x",
                "delete_existing_files" = "${deleteEnabled}")"""
            exception "Invalid file_suffix for s3.resource"
        }
        assertEquals(spacedKeys.toSet(), keys(spaced).toSet())

        if (deleteEnabled) {
            // Collapsing the extra slash would erase the marker created by the preceding export.
            test {
                sql """SELECT 1 INTO OUTFILE "s3://${bucket}/${spaced}/part"
                    PROPERTIES ("s3.resource" = "${resource}", "delete_existing_files" = "true")"""
                exception "repeated slashes"
            }
            assertTrue(keys(spaced).contains(spaced + "part_SUCCESS"))
            sql """SELECT 7 INTO OUTFILE "s3://${bucket}/${prefix}new_"
                PROPERTIES ("s3.resource" = "${resource}", "delete_existing_files" = "true")"""
            assertTrue(keys(prefix + "part").isEmpty())
            assertFalse(keys(prefix + "new_").isEmpty())
        }

        sql "REVOKE USAGE_PRIV ON RESOURCE '${resource}' FROM '${user}'"
        connectToDoris(user, password, url) {
            test {
                sql exportSql
                exception "privilege(s) on resource ${resource}"
            }
        }
    } finally {
        try_sql "DROP USER IF EXISTS '${user}'"
        try_sql """DROP RESOURCE IF EXISTS "${resource}" """
        try_sql """DROP RESOURCE IF EXISTS "${spacedResource}" """
        keys(prefix).each { client.deleteObject(bucket, it) }
    }
}
