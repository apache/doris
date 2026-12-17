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

suite("test_outfile_s3_resource", "p0") {
    // The MinIO override takes precedence over the runner's default storage provider.
    if (!getConf("exportMinioPort") && "Azure".equalsIgnoreCase(getS3Provider())) {
        logger.info("Skipping named S3 OUTFILE because only Azure Blob Storage is configured")
        return
    }
    def helper = new ExportTestHelper(delegate)
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def resource = "outfile_store_${suffix}"
    def spacedResource = "outfile_spaced_${suffix}"
    def envResource = "outfile_env_${suffix}"
    def user = "outfile_user_${suffix}"
    def password = UUID.randomUUID().toString()
    String prefix = "regression/test_outfile_s3_resource/${suffix}/"
    def bucket = new URI(helper.uri(prefix)).authority
    def target = helper.uri(prefix + "part")
    def exportSql = """
        SELECT 42 AS id INTO OUTFILE "${target}" FORMAT AS ORC
        PROPERTIES ("s3.resource" = "${resource}", "success_file_name" = "_SUCCESS")
    """
    def url = "jdbc:mysql://${context.config.jdbcUrl.split('/')[2]}/information_schema"

    try {
        sql """CREATE RESOURCE "${resource}" PROPERTIES (
            "type" = "s3", "s3.bucket" = "${bucket}", "s3.root.path" = "${prefix}",
            "s3_validity_check" = "false", ${helper.storageProperties()})"""
        sql "CREATE USER '${user}' IDENTIFIED BY '${password}'"
        if (isCloudMode()) {
            def cluster = (sql "SHOW CLUSTERS")[0][0]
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

        assertTrue(helper.keys(prefix).contains(prefix + "part_SUCCESS"))
        qt_read_back """SELECT id FROM S3("uri" = "${target}*.orc", "format" = "orc",
                ${helper.storageProperties()}) ORDER BY id"""

        test {
            sql """SELECT 1 INTO OUTFILE "${target}" PROPERTIES (
                "s3.resource" = "${resource}", "s3.region" = "us-east-1")"""
            exception "cannot be combined with s3.resource"
        }
        test {
            sql """SELECT 1 INTO OUTFILE "${helper.uri(prefix + '../outside_')}"
                PROPERTIES ("s3.resource" = "${resource}")"""
            exception "outside the S3 resource"
        }
        String spaced = prefix + "export archive/"
        sql """CREATE RESOURCE "${spacedResource}" PROPERTIES (
            "type" = "s3", "s3.bucket" = "${bucket}", "s3.root.path" = "${spaced}",
            "s3.credentials_provider_type" = "ENVIRONMENT",
            "s3_validity_check" = "false", ${helper.storageProperties()})"""
        sql """SELECT 1 INTO OUTFILE "${helper.uri(spaced + 'part')}"
            PROPERTIES ("s3.resource" = "${spacedResource}", "success_file_name" = "_SUCCESS")"""
        def spacedKeys = helper.keys(spaced)
        assertTrue(spacedKeys.contains(spaced + "part_SUCCESS"))
        assertTrue(spacedKeys.any { it.endsWith(".csv") })

        sql """CREATE RESOURCE "${envResource}" PROPERTIES (
            "type" = "s3", "s3.bucket" = "${bucket}", "s3.root.path" = "${prefix}",
            "s3.endpoint" = "https://s3.us-east-1.amazonaws.com", "s3.region" = "us-east-1",
            "s3.credentials_provider_type" = "ENV", "s3_validity_check" = "false")"""
        test {
            sql """SELECT 1 INTO OUTFILE "${target}" PROPERTIES ("s3.resource" = "${envResource}")"""
            exception "requires static credentials or a role"
        }

        def deleteConfig = sql "ADMIN SHOW FRONTEND CONFIG LIKE 'enable_delete_existing_files'"
        if (deleteConfig[0][1].toBoolean()) {
            // Collapsing the extra slash would erase the marker created by the preceding export.
            test {
                sql """SELECT 1 INTO OUTFILE "${helper.uri(spaced + '/part')}"
                    PROPERTIES ("s3.resource" = "${resource}", "delete_existing_files" = "true")"""
                exception "repeated slashes"
            }
            assertTrue(helper.keys(spaced).contains(spaced + "part_SUCCESS"))
            sql """SELECT 7 INTO OUTFILE "${helper.uri(prefix + 'new_')}"
                PROPERTIES ("s3.resource" = "${resource}", "delete_existing_files" = "true")"""
            assertTrue(helper.keys(prefix + "part").isEmpty())
            assertFalse(helper.keys(prefix + "new_").isEmpty())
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
        try_sql """DROP RESOURCE IF EXISTS "${envResource}" """
        helper.deleteFiles(prefix)
    }
}
