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

// MetaCacheEntryTest covers in-flight load invalidation with latches. Exercise the JDBC
// cache contract here without relying on contention in a particular Caffeine hash bin.
suite("test_jdbc_refresh_catalog_manual_miss_load", "p0,external,nonConcurrent") {
    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String mysqlPort = context.config.otherConfigs.get("mysql_57_port")
    String driverUrl = "https://${getS3BucketName()}.${getS3Endpoint()}/regression/jdbc_driver/mysql-connector-j-8.4.0.jar"
    String nameSuffix = UUID.randomUUID().toString().replace("-", "")
    String catalogName = "jdbc_manual_miss_load_" + nameSuffix
    String remoteDbName = "jdbc_manual_miss_load_db_" + nameSuffix.substring(0, 12)
    String mysqlJdbcUrl = "jdbc:mysql://${externalEnvIp}:${mysqlPort}"
    def configRows = sql """ADMIN SHOW FRONTEND CONFIG LIKE 'enable_external_meta_cache_manual_miss_load'"""
    String originalManualMissLoadValue = configRows[0][1].toString()

    def executeOnRemoteMysql = { String statement ->
        connect("root", "123456", mysqlJdbcUrl) {
            sql statement
        }
    }

    def getSchemaCacheSize = {
        def statRows = sql """
            SELECT ESTIMATED_SIZE
            FROM information_schema.catalog_meta_cache_statistics
            WHERE CATALOG_NAME = '${catalogName}' AND ENTRY_NAME = 'schema'
        """
        return ((Number) statRows[0][0]).intValue()
    }

    try {
        sql """ADMIN SET FRONTEND CONFIG ('enable_external_meta_cache_manual_miss_load' = 'true')"""
        executeOnRemoteMysql("""CREATE DATABASE ${remoteDbName}""")
        executeOnRemoteMysql("""CREATE TABLE ${remoteDbName}.refresh_probe (k INT)""")
        sql """CREATE CATALOG ${catalogName} PROPERTIES(
                "type" = "jdbc",
                "user" = "root",
                "password" = "123456",
                "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysqlPort}/${remoteDbName}?useSSL=false",
                "driver_url" = "${driverUrl}",
                "driver_class" = "com.mysql.cj.jdbc.Driver",
                "only_specified_database" = "true",
                "include_database_list" = "${remoteDbName}"
            )"""

        def initialSchema = sql """DESC ${catalogName}.${remoteDbName}.refresh_probe"""
        assertEquals(1, getSchemaCacheSize())

        executeOnRemoteMysql("""ALTER TABLE ${remoteDbName}.refresh_probe ADD COLUMN refreshed_value INT""")
        assertEquals(initialSchema, sql("""DESC ${catalogName}.${remoteDbName}.refresh_probe"""))

        sql """REFRESH CATALOG ${catalogName}"""
        assertEquals(0, getSchemaCacheSize())

        def refreshedSchema = sql """DESC ${catalogName}.${remoteDbName}.refresh_probe"""
        assertTrue(refreshedSchema.any { it[0] == "refreshed_value" })
        assertEquals(1, getSchemaCacheSize())
    } finally {
        try_sql("""ADMIN SET FRONTEND CONFIG ('enable_external_meta_cache_manual_miss_load' = '${originalManualMissLoadValue}')""")
        try_sql("""DROP CATALOG IF EXISTS ${catalogName}""")
        try {
            executeOnRemoteMysql("""DROP DATABASE IF EXISTS ${remoteDbName}""")
        } catch (Throwable t) {
            logger.warn("failed to drop remote test database during cleanup", t)
        }
    }
}
