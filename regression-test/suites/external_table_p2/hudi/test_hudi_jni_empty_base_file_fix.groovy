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

suite("test_hudi_jni_empty_base_file_fix", "p2,external,hudi,nonConcurrent") {
    String enabled = context.config.otherConfigs.get("enableHudiTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable hudi test")
        return
    }

    String catalogName = "test_hudi_jni_empty_base_file_fix"
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String hudiHmsPort = context.config.otherConfigs.get("hudiHmsPort")
    String hudiMinioPort = context.config.otherConfigs.get("hudiMinioPort")
    String hudiMinioAccessKey = context.config.otherConfigs.get("hudiMinioAccessKey")
    String hudiMinioSecretKey = context.config.otherConfigs.get("hudiMinioSecretKey")
    String emptyBaseFileTable = context.config.otherConfigs.get("hudiEmptyBaseFileTable")
    String configKey = "enable_hudi_jni_empty_base_file_fix"

    def configRows = sql_return_maparray """
        ADMIN SHOW FRONTEND CONFIG LIKE '${configKey}';
    """
    assertEquals(1, configRows.size(), "Expected exactly one ${configKey} config row")
    String originalConfigValue = configRows[0].Value.toString()
    assertTrue(originalConfigValue.toBoolean(),
            "${configKey} should be enabled by default")

    String morTable = "${catalogName}.regression_hudi.user_activity_log_mor_non_partition"
    String morPartitionTable = "${catalogName}.regression_hudi.user_activity_log_mor_partition"
    String cowTable = "${catalogName}.regression_hudi.user_activity_log_cow_non_partition"
    String snapshotQuery = """
        SELECT user_id, event_time, action
        FROM ${morTable}
        ORDER BY event_time, user_id
        LIMIT 10;
    """
    String partitionOnlyQuery = """
        SELECT dt, COUNT(*) AS row_count
        FROM ${morPartitionTable}
        GROUP BY dt
        ORDER BY dt
        LIMIT 10;
    """
    String cowQuery = """
        SELECT user_id, event_time, action
        FROM ${cowTable}
        ORDER BY event_time, user_id
        LIMIT 10;
    """

    try {
        sql """DROP CATALOG IF EXISTS ${catalogName};"""
        sql """
            CREATE CATALOG IF NOT EXISTS ${catalogName} PROPERTIES (
                'type'='hms',
                'hive.metastore.uris' = 'thrift://${externalEnvIp}:${hudiHmsPort}',
                's3.endpoint' = 'http://${externalEnvIp}:${hudiMinioPort}',
                's3.access_key' = '${hudiMinioAccessKey}',
                's3.secret_key' = '${hudiMinioSecretKey}',
                's3.region' = 'us-east-1',
                'use_path_style' = 'true'
            );
        """

        sql """SET enable_fallback_to_original_planner=false;"""
        sql """SET force_jni_scanner=true;"""
        sql """ADMIN SET FRONTEND CONFIG ("${configKey}" = "true");"""
        def enabledConfig = sql_return_maparray """
            ADMIN SHOW FRONTEND CONFIG LIKE '${configKey}';
        """
        assertTrue(enabledConfig[0].Value.toString().toBoolean(),
                "${configKey} should be enabled dynamically")

        def enabledSnapshotResult = sql snapshotQuery
        def enabledPartitionResult = sql partitionOnlyQuery
        def enabledCowResult = sql cowQuery
        assertTrue(!enabledSnapshotResult.isEmpty(), "Expected non-empty MOR snapshot result")
        assertTrue(!enabledPartitionResult.isEmpty(), "Expected non-empty MOR partition result")
        assertTrue(!enabledCowResult.isEmpty(), "Expected non-empty COW result")

        sql """SET force_jni_scanner=false;"""
        assertEquals(enabledSnapshotResult, sql(snapshotQuery),
                "MOR result changed when force_jni_scanner was disabled")
        assertEquals(enabledCowResult, sql(cowQuery),
                "COW native result differs from forced JNI result")
        sql """SET force_jni_scanner=true;"""

        def timeline = sql """
            SELECT timestamp
            FROM hudi_meta("table"="${morTable}", "query_type" = "timeline")
            WHERE action = 'commit' OR action = 'deltacommit'
            ORDER BY timestamp
            LIMIT 3;
        """
        assertTrue(!timeline.isEmpty(), "Expected at least one MOR commit timestamp")

        String firstTimestamp = timeline[0][0].toString()
        String enabledTimeTravelResult = sql """
            SELECT COUNT(user_id)
            FROM ${morTable}
            FOR TIME AS OF "${firstTimestamp}";
        """
        def enabledIncrementalResult = sql """
            SELECT COUNT(user_id)
            FROM ${morTable}@incr('beginTime' = '${firstTimestamp}');
        """

        if (emptyBaseFileTable != null && !emptyBaseFileTable.trim().isEmpty()) {
            logger.info("query configured delta-only MOR table: ${emptyBaseFileTable}")
            def emptyBaseFileResult = sql """
                SELECT *
                FROM ${emptyBaseFileTable}
                LIMIT 10;
            """
            assertTrue(!emptyBaseFileResult.isEmpty(),
                    "Expected non-empty result from ${emptyBaseFileTable}")
            logger.info("delta-only MOR query returned ${emptyBaseFileResult.size()} rows")
        } else {
            logger.warn("hudiEmptyBaseFileTable is not configured; "
                    + "the incident-specific delta-only MOR query is not covered")
        }

        sql """ADMIN SET FRONTEND CONFIG ("${configKey}" = "false");"""
        def disabledConfig = sql_return_maparray """
            ADMIN SHOW FRONTEND CONFIG LIKE '${configKey}';
        """
        assertTrue(!disabledConfig[0].Value.toString().toBoolean(),
                "${configKey} should be disabled dynamically")

        assertEquals(enabledSnapshotResult, sql(snapshotQuery),
                "MOR snapshot result changed when ${configKey} was disabled")
        assertEquals(enabledPartitionResult, sql(partitionOnlyQuery),
                "MOR partition-only result changed when ${configKey} was disabled")
        assertEquals(enabledCowResult, sql(cowQuery),
                "COW result changed when ${configKey} was disabled")
        assertEquals(enabledTimeTravelResult,
                sql("""
                    SELECT COUNT(user_id)
                    FROM ${morTable}
                    FOR TIME AS OF "${firstTimestamp}";
                """),
                "MOR time travel result changed when ${configKey} was disabled")
        assertEquals(enabledIncrementalResult,
                sql("""
                    SELECT COUNT(user_id)
                    FROM ${morTable}@incr('beginTime' = '${firstTimestamp}');
                """),
                "MOR incremental result changed when ${configKey} was disabled")

        sql """ADMIN SET FRONTEND CONFIG ("${configKey}" = "true");"""
        50.times {
            def result = sql """
                SELECT user_id
                FROM ${morTable}
                ORDER BY user_id
                LIMIT 1;
            """
            assertEquals(1, result.size(), "Unexpected repeated-query result size")
        }
    } finally {
        try {
            sql """ADMIN SET FRONTEND CONFIG ("${configKey}" = "${originalConfigValue}");"""
        } finally {
            sql """SET force_jni_scanner=false;"""
            sql """DROP CATALOG IF EXISTS ${catalogName};"""
        }
    }
}
