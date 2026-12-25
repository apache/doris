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

import org.codehaus.groovy.runtime.dgmimpl.arrays.LongArrayGetAtMetaMethod

import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;

// Constants for backend configuration check
final String BACKEND_CONFIG_CHECK_FAILED_PREFIX = "Backend configuration check failed: "
final String ENABLE_FILE_CACHE_CHECK_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "enable_file_cache is empty or not set to true"
final String FILE_CACHE_BACKGROUND_MONITOR_INTERVAL_CHECK_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "file_cache_background_monitor_interval_ms is empty or not set to true"
final String FILE_CACHE_PATH_CHECK_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "file_cache_path is empty or not configured"
final String WEB_SERVER_PORT_CHECK_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "webserver_port is empty or not configured"
final String BRPC_PORT_CHECK_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "brpc_port is empty or not configured"
final String ENABLE_FILE_CACHE_QUERY_LIMIT_CHECK_FALSE_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "enable_file_cache_query_limit is empty or not set to false"
final String ENABLE_FILE_CACHE_QUERY_LIMIT_CHECK_TRUE_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "enable_file_cache_query_limit is empty or not set to true"
final String FILE_CACHE_QUERY_LIMIT_BYTES_CHECK_FAILED_MSG = BACKEND_CONFIG_CHECK_FAILED_PREFIX + "file_cache_query_limit_bytes is empty or not configured"
// Constants for cache query features check
final String FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX = "File cache features check failed: "
final String BASE_NORMAL_QUEUE_CURR_SIZE_IS_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "base normal_queue_curr_size is 0"
final String BASE_NORMAL_QUEUE_CURR_ELEMENTS_IS_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "base normal_queue_curr_elements is 0"
final String TOTAL_READ_COUNTS_DID_NOT_INCREASE_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "total_read_counts did not increase after cache operation"
final String INITIAL_NORMAL_QUEUE_CURR_SIZE_NOT_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "initial normal_queue_curr_size is not 0"
final String INITIAL_NORMAL_QUEUE_CURR_ELEMENTS_NOT_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "initial normal_queue_curr_elements is not 0"
final String INITIAL_NORMAL_QUEUE_MAX_SIZE_IS_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "initial normal_queue_max_size is 0"
final String INITIAL_NORMAL_QUEUE_MAX_ELEMENTS_IS_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "initial normal_queue_max_elements is 0"
final String NORMAL_QUEUE_CURR_SIZE_NOT_GREATER_THAN_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "normal_queue_curr_size is not greater than 0 after cache operation"
final String NORMAL_QUEUE_CURR_ELEMENTS_NOT_GREATER_THAN_ZERO_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "normal_queue_curr_elements is not greater than 0 after cache operation"
final String NORMAL_QUEUE_CURR_SIZE_GREATER_THAN_QUERY_CACHE_CAPACITY_MSG = FILE_CACHE_FEATURES_CHECK_FAILED_PREFIX + "normal_queue_curr_size is greater than query cache capacity"

suite("test_file_cache_query_limit", "external_docker,hive,external_docker_hive,p0,external,nonConcurrent") {
    String enableHiveTest = context.config.otherConfigs.get("enableHiveTest")
    if (enableHiveTest == null || !enableHiveTest.equalsIgnoreCase("true")) {
        logger.info("disable hive test.")
        return
    }

    // Note: This test case assumes a single backend scenario. Testing with single backend is logically equivalent
    // to testing with multiple backends having identical configurations, but simpler in logic.
    // The assumption is load-bearing rather than cosmetic: the HTTP calls below clear and inspect ONE backend's
    // file cache while the queries are served by the whole cluster, so with several backends the inspected cache
    // never reflects what the query actually cached. Skip instead of reporting a false failure.
    def aliveBackends = sql_return_maparray("show backends").findAll {
        it.Alive.toString().equalsIgnoreCase("true")
    }
    if (aliveBackends.size() != 1) {
        logger.info("skip test_file_cache_query_limit: it assumes a single backend, found ${aliveBackends.size()}")
        return
    }
    // The backend HTTP/brpc endpoints must be addressed by the backend's own host. externalEnvIp is the
    // third-party docker host (hive/es/...), which in a multi-host deployment runs no backend at all, so
    // curling it silently yields no file cache metrics.
    String beHost = aliveBackends[0].Host

    withStableFileCache {
        // The per-query file cache limit is best-effort: once a query reaches it, BlockFileCache::try_reserve()
        // evicts only the query's own blocks that no reader holds, and admits the new block anyway when the rest
        // are still being read. The bound asserted below holds only while few blocks are held at once, so the
        // scans run with one scanner per instance; with up to 16 the limited query caches well over its limit.
        sql """set max_file_scanners_concurrency=1"""

        // Check backend configuration prerequisites
        def enableFileCacheResult = sql """show backend config like 'enable_file_cache';"""
        logger.info("enable_file_cache configuration: " + enableFileCacheResult)
        assertFalse(enableFileCacheResult.size() == 0 || !enableFileCacheResult[0][3].equalsIgnoreCase("true"),
                ENABLE_FILE_CACHE_CHECK_FAILED_MSG)

        def fileCacheBackgroundMonitorIntervalMsResult = sql """show backend config like 'file_cache_background_monitor_interval_ms';"""
        logger.info("file_cache_background_monitor_interval_ms configuration: " + fileCacheBackgroundMonitorIntervalMsResult)
        assertFalse(fileCacheBackgroundMonitorIntervalMsResult.size() == 0 || fileCacheBackgroundMonitorIntervalMsResult[0][3] == null ||
                fileCacheBackgroundMonitorIntervalMsResult[0][3].trim().isEmpty(), FILE_CACHE_BACKGROUND_MONITOR_INTERVAL_CHECK_FAILED_MSG)

        String catalog_name = "test_file_cache_query_limit"
        String ex_db_name = "tpch1_parquet"
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        String hms_port = context.config.otherConfigs.get(hivePrefix + "HmsPort")
        int queryCacheCapacity

        // Poll a file_cache_statistics metric until predicate holds, or until timeout.
        // file_cache_statistics is refreshed by the background monitor on its own cadence,
        // so waiting a single fixed interval (the previous behavior) races the refresh and
        // makes assertions flaky. On timeout we swallow the exception so the caller's
        // assertFalse below can surface its own metric-specific message.
        def pollFileCacheMetric = { String metricName, Closure predicate, long timeoutSeconds ->
            try {
                Awaitility.await()
                        .atMost(timeoutSeconds, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .until {
                            def r = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                                    where METRIC_NAME = '${metricName}' limit 1;"""
                            return r.size() > 0 && predicate(Double.valueOf(r[0][0]))
                        }
            } catch (org.awaitility.core.ConditionTimeoutException ignored) {
                // fall through; the caller's assert will surface the precise failure
            }
        }

        // Sum a file_cache_statistics metric across ALL cache paths. file_cache_statistics reports one
        // row per (cache_path, metric_name); a single data file routes to exactly one path, so reading
        // a single arbitrary path's row with "limit 1" can miss a counter that moved on another path.
        // Used for cluster-wide absolute counters (total_hit_counts / total_read_counts). METRIC_VALUE
        // is a numeric string (std::to_string(double)), so CAST(... AS DOUBLE) is safe.
        def cacheMetricSum = { String metricName ->
            def r = sql """select sum(cast(METRIC_VALUE as double)) from information_schema.file_cache_statistics
                    where METRIC_NAME = '${metricName}';"""
            return (r.size() == 0 || r[0][0] == null) ? null : Double.valueOf(r[0][0].toString())
        }

        sql """drop catalog if exists ${catalog_name} """

        sql """CREATE CATALOG ${catalog_name} PROPERTIES (
            'type'='hms',
            'hive.metastore.uris' = 'thrift://${externalEnvIp}:${hms_port}',
            'hadoop.username' = 'hive'
        );"""

        String query_sql =
                """select sum(l_quantity) as sum_qty,
                sum(l_extendedprice) as sum_base_price,
                sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
                sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
                avg(l_quantity) as avg_qty,
                avg(l_extendedprice) as avg_price,
                avg(l_discount) as avg_disc,
                count(*) as count_order
                from ${catalog_name}.${ex_db_name}.lineitem
                where l_shipdate <= date '1998-12-01' - interval '90' day
                group by l_returnflag, l_linestatus
                order by l_returnflag, l_linestatus;"""

        def webserverPortResult = sql """SHOW BACKEND CONFIG LIKE 'webserver_port';"""
        logger.info("webserver_port configuration: " + webserverPortResult)
        assertFalse(webserverPortResult.size() == 0 || webserverPortResult[0][3] == null || webserverPortResult[0][3].trim().isEmpty(),
                WEB_SERVER_PORT_CHECK_FAILED_MSG)

        String webserver_port = webserverPortResult[0][3]

        def brpcPortResult = sql """SHOW BACKEND CONFIG LIKE 'brpc_port';"""
        logger.info("brpcPortResult configuration: " + brpcPortResult)
        assertFalse(brpcPortResult.size() == 0 || brpcPortResult[0][3] == null || brpcPortResult[0][3].trim().isEmpty(),
                BRPC_PORT_CHECK_FAILED_MSG)

        String brpc_port = brpcPortResult[0][3]

        // Search file cache capacity
        def command = ["curl", "-X", "POST", "${beHost}:${brpc_port}/vars"]
        def stringCommand = command.collect{it.toString()}
        def process = new ProcessBuilder(stringCommand as String[]).redirectErrorStream(true).start()

        def output = new StringBuilder()
        def errorOutput = new StringBuilder()
        process.inputStream.eachLine{line -> output.append(line).append("\n")}
        process.errorStream.eachLine{line -> errorOutput.append(line).append("\n")}

        // Wait for process completion and check exit status
        def exitCode = process.waitFor()
        def fileCacheCapacityResult = output.toString().split("\n").find { it.contains("file_cache_capacity") }?.split(":")?.last()?.trim()

        logger.info("File cache capacity: ${fileCacheCapacityResult}")
        assertTrue(fileCacheCapacityResult != null, "Failed to find file_cache_capacity in brpc metrics")
        def fileCacheCapacity = Long.valueOf(fileCacheCapacityResult)

        // Run file cache base test for setting the parameter file_cache_query_limit_bytes
        logger.info("========================= Start running file cache base test ========================")

        // Clear file cache
        command = ["curl", "-X", "POST", "${beHost}:${webserver_port}/api/file_cache?op=clear&sync=true"]
        stringCommand = command.collect{it.toString()}
        process = new ProcessBuilder(stringCommand as String[]).redirectErrorStream(true).start()

        output = new StringBuilder()
        errorOutput = new StringBuilder()
        process.inputStream.eachLine{line -> output.append(line).append("\n")}
        process.errorStream.eachLine{line -> errorOutput.append(line).append("\n")}

        // Wait for process completion and check exit status
        exitCode = process.waitFor()
        logger.info("File cache clear command output: ${output.toString()}")
        assertTrue(exitCode == 0, "File cache clear failed with exit code ${exitCode}. Error: ${errorOutput.toString()}")

        // brpc metrics will be updated at most 5 seconds
        def totalWaitTime = (fileCacheBackgroundMonitorIntervalMsResult[0][3].toLong() / 1000) as int
        def interval = 1
        def iterations = totalWaitTime / interval
        long pollTimeoutSeconds = Math.max(30L, (long) totalWaitTime * 6L)

        // Poll until the cache clear has drained the LRU queue. The HTTP clear endpoint with sync=true
        // deletes blocks synchronously, but the queue counters are republished by the background monitor
        // thread on its own cadence — so a single fixed-time wait can race the refresh.
        pollFileCacheMetric('normal_queue_curr_size', { it == 0.0 }, pollTimeoutSeconds)
        pollFileCacheMetric('normal_queue_curr_elements', { it == 0.0 }, pollTimeoutSeconds)

        def initialNormalQueueCurrSizeResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_curr_size' limit 1;"""
        logger.info("normal_queue_curr_size result: " + initialNormalQueueCurrSizeResult)
        assertFalse(initialNormalQueueCurrSizeResult.size() == 0 || Double.valueOf(initialNormalQueueCurrSizeResult[0][0]) != 0.0,
                INITIAL_NORMAL_QUEUE_CURR_SIZE_NOT_ZERO_MSG)

        def initialNormalQueueCurrElementsResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_curr_elements' limit 1;"""
        logger.info("normal_queue_curr_elements result: " + initialNormalQueueCurrElementsResult)
        assertFalse(initialNormalQueueCurrElementsResult.size() == 0 || Double.valueOf(initialNormalQueueCurrElementsResult[0][0]) != 0.0,
                INITIAL_NORMAL_QUEUE_CURR_ELEMENTS_NOT_ZERO_MSG)

        double initialNormalQueueCurrSize = Double.valueOf(initialNormalQueueCurrSizeResult[0][0])
        double initialNormalQueueCurrElements = Double.valueOf(initialNormalQueueCurrElementsResult[0][0])

        logger.info("Initial normal queue curr size and elements - size: ${initialNormalQueueCurrSize} , " +
                "elements: ${initialNormalQueueCurrElements}")

        setBeConfigTemporary([
                "enable_file_cache_query_limit": "false"
        ]) {
            // Execute test logic with modified configuration for file_cache_query_limit
            logger.info("Backend configuration set - enable_file_cache_query_limit: false")

            // Waiting for backend configuration update
            (1..iterations).each { count ->
                Thread.sleep(interval * 1000)
                def elapsedSeconds = count * interval
                def remainingSeconds = totalWaitTime - elapsedSeconds
                logger.info("Waited for backend configuration update ${elapsedSeconds} seconds, ${remainingSeconds} seconds remaining")
            }

            // Check if the configuration is modified
            def enableFileCacheQueryLimitResult = sql """SHOW BACKEND CONFIG LIKE 'enable_file_cache_query_limit';"""
            logger.info("enable_file_cache_query_limit configuration: " + enableFileCacheQueryLimitResult)
            assertFalse(enableFileCacheQueryLimitResult.size() == 0 || enableFileCacheQueryLimitResult[0][3] == null || enableFileCacheQueryLimitResult[0][3] != "false",
                    ENABLE_FILE_CACHE_QUERY_LIMIT_CHECK_FALSE_FAILED_MSG)

            sql """switch ${catalog_name}"""
            // load the table into file cache
            sql query_sql

            // Poll until the query has populated the cache.
            pollFileCacheMetric('normal_queue_curr_elements', { it > 0.0 }, pollTimeoutSeconds)
            pollFileCacheMetric('normal_queue_curr_size', { it > 0.0 }, pollTimeoutSeconds)

            def baseNormalQueueCurrElementsResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_curr_elements' limit 1;"""
            logger.info("normal_queue_curr_elements result: " + baseNormalQueueCurrElementsResult)
            assertFalse(baseNormalQueueCurrElementsResult.size() == 0 || Double.valueOf(baseNormalQueueCurrElementsResult[0][0]) == 0.0,
                    BASE_NORMAL_QUEUE_CURR_ELEMENTS_IS_ZERO_MSG)

            def baseNormalQueueCurrSizeResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_curr_size' limit 1;"""
            logger.info("normal_queue_curr_size result: " + baseNormalQueueCurrSizeResult)
            assertFalse(baseNormalQueueCurrSizeResult.size() == 0 || Double.valueOf(baseNormalQueueCurrSizeResult[0][0]) == 0.0,
                    BASE_NORMAL_QUEUE_CURR_SIZE_IS_ZERO_MSG)

            int baseNormalQueueCurrElements = Double.valueOf(baseNormalQueueCurrElementsResult[0][0]) as Long
            queryCacheCapacity = Double.valueOf(baseNormalQueueCurrSizeResult[0][0]) as Long
        }

        // The parameter file_cache_query_limit_percent must be set smaller than the cache capacity required by the query
        def fileCacheQueryLimitPercent = (queryCacheCapacity / fileCacheCapacity) * 100
        logger.info("file_cache_query_limit_percent: " + fileCacheQueryLimitPercent)

        logger.info("========================== End running file cache base test =========================")

        logger.info("==================== Start running file cache query limit test 1 ====================")

        def fileCacheQueryLimitPercentTest1 = (fileCacheQueryLimitPercent / 2) as Long
        logger.info("file_cache_query_limit_percent_test1: " + fileCacheQueryLimitPercentTest1)

        // Clear file cache
        process = new ProcessBuilder(stringCommand as String[]).redirectErrorStream(true).start()

        output = new StringBuilder()
        errorOutput = new StringBuilder()
        process.inputStream.eachLine{line -> output.append(line).append("\n")}
        process.errorStream.eachLine{line -> errorOutput.append(line).append("\n")}

        // Wait for process completion and check exit status
        exitCode = process.waitFor()
        logger.info("File cache clear command output: ${output.toString()}")
        assertTrue(exitCode == 0, "File cache clear failed with exit code ${exitCode}. Error: ${errorOutput.toString()}")

        // Poll until the file cache is fully cleared again.
        pollFileCacheMetric('normal_queue_curr_size', { it == 0.0 }, pollTimeoutSeconds)
        pollFileCacheMetric('normal_queue_curr_elements', { it == 0.0 }, pollTimeoutSeconds)

        // ===== Normal Queue Metrics Check =====
        // Check normal queue current size
        initialNormalQueueCurrSizeResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_curr_size' limit 1;"""
        logger.info("normal_queue_curr_size result: " + initialNormalQueueCurrSizeResult)
        assertFalse(initialNormalQueueCurrSizeResult.size() == 0 || Double.valueOf(initialNormalQueueCurrSizeResult[0][0]) != 0.0,
                INITIAL_NORMAL_QUEUE_CURR_SIZE_NOT_ZERO_MSG)

        // Check normal queue current elements
        initialNormalQueueCurrElementsResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_curr_elements' limit 1;"""
        logger.info("normal_queue_curr_elements result: " + initialNormalQueueCurrElementsResult)
        assertFalse(initialNormalQueueCurrElementsResult.size() == 0 || Double.valueOf(initialNormalQueueCurrElementsResult[0][0]) != 0.0,
                INITIAL_NORMAL_QUEUE_CURR_ELEMENTS_NOT_ZERO_MSG)

        // Check normal queue max size
        def initialNormalQueueMaxSizeResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_max_size' limit 1;"""
        logger.info("normal_queue_max_size result: " + initialNormalQueueMaxSizeResult)
        assertFalse(initialNormalQueueMaxSizeResult.size() == 0 || Double.valueOf(initialNormalQueueMaxSizeResult[0][0]) == 0.0,
                INITIAL_NORMAL_QUEUE_MAX_SIZE_IS_ZERO_MSG)

        // Check normal queue max elements
        def initialNormalQueueMaxElementsResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                where METRIC_NAME = 'normal_queue_max_elements' limit 1;"""
        logger.info("normal_queue_max_elements result: " + initialNormalQueueMaxElementsResult)
        assertFalse(initialNormalQueueMaxElementsResult.size() == 0 || Double.valueOf(initialNormalQueueMaxElementsResult[0][0]) == 0.0,
                INITIAL_NORMAL_QUEUE_MAX_ELEMENTS_IS_ZERO_MSG)

        initialNormalQueueCurrSize = Double.valueOf(initialNormalQueueCurrSizeResult[0][0])
        initialNormalQueueCurrElements = Double.valueOf(initialNormalQueueCurrElementsResult[0][0])
        double initialNormalQueueMaxSize = Double.valueOf(initialNormalQueueMaxSizeResult[0][0])
        double initialNormalQueueMaxElements = Double.valueOf(initialNormalQueueMaxElementsResult[0][0])

        logger.info("Initial normal queue curr size and elements - size: ${initialNormalQueueCurrSize} , " +
                    "elements: ${initialNormalQueueCurrElements}")

        logger.info("Initial normal queue max size and elements - size: ${initialNormalQueueMaxSize} , " +
                    "elements: ${initialNormalQueueMaxElements}")

        // ===== Hit And Read Counts Metrics Check =====
        // total_hit_counts / total_read_counts are cluster-wide LIVE counters reported per cache-path
        // (one row per path). A data file routes to exactly one path, so a bare "limit 1" may inspect a
        // path the query never touched and miss the increment (this is what made the sibling
        // test_file_cache_statistics flaky). Sum across all paths so the totals always include whichever
        // path(s) the query's files routed to.
        double initialTotalHitCounts = cacheMetricSum('total_hit_counts')
        double initialTotalReadCounts = cacheMetricSum('total_read_counts')
        logger.info("Initial total_hit_counts (sum): ${initialTotalHitCounts}, total_read_counts (sum): ${initialTotalReadCounts}")

        // Set backend configuration parameters for file_cache_query_limit test 1
        setBeConfigTemporary([
                "enable_file_cache_query_limit": "true"
        ]) {
            // Execute test logic with modified configuration for file_cache_query_limit
            logger.info("Backend configuration set - enable_file_cache_query_limit: true")

            sql """set file_cache_query_limit_percent =  ${fileCacheQueryLimitPercentTest1}"""

            // Waiting for backend configuration update
            (1..iterations).each { count ->
                Thread.sleep(interval * 1000)
                def elapsedSeconds = count * interval
                def remainingSeconds = totalWaitTime - elapsedSeconds
                logger.info("Waited for backend configuration update ${elapsedSeconds} seconds, ${remainingSeconds} seconds remaining")
            }

            // Check if the configuration is modified
            def enableFileCacheQueryLimitResult = sql """SHOW BACKEND CONFIG LIKE 'enable_file_cache_query_limit';"""
            logger.info("enable_file_cache_query_limit configuration: " + enableFileCacheQueryLimitResult)
            assertFalse(enableFileCacheQueryLimitResult.size() == 0 || enableFileCacheQueryLimitResult[0][3] == null || enableFileCacheQueryLimitResult[0][3] != "true",
                    ENABLE_FILE_CACHE_QUERY_LIMIT_CHECK_TRUE_FAILED_MSG)

            sql """switch ${catalog_name}"""

            // load the table into file cache
            sql query_sql

            // Poll until the query has populated the cache under the new file_cache_query_limit.
            pollFileCacheMetric('normal_queue_curr_size', { it > 0.0 }, pollTimeoutSeconds)
            pollFileCacheMetric('normal_queue_curr_elements', { it > 0.0 }, pollTimeoutSeconds)

            // Get updated value of normal queue current elements and max elements after cache operations
            def updatedNormalQueueCurrSizeResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                    where METRIC_NAME = 'normal_queue_curr_size' limit 1;"""
            logger.info("normal_queue_curr_size result: " + updatedNormalQueueCurrSizeResult)

            def updatedNormalQueueCurrElementsResult = sql """select METRIC_VALUE from information_schema.file_cache_statistics
                    where METRIC_NAME = 'normal_queue_curr_elements' limit 1;"""
            logger.info("normal_queue_curr_elements result: " + updatedNormalQueueCurrElementsResult)

            // Check if updated values are greater than initial values
            double updatedNormalQueueCurrSize = Double.valueOf(updatedNormalQueueCurrSizeResult[0][0])
            double updatedNormalQueueCurrElements = Double.valueOf(updatedNormalQueueCurrElementsResult[0][0])

            logger.info("Updated normal queue curr size and elements - size: ${updatedNormalQueueCurrSize} , " +
                    "elements: ${updatedNormalQueueCurrElements}")

            assertTrue(updatedNormalQueueCurrSize > 0.0, NORMAL_QUEUE_CURR_SIZE_NOT_GREATER_THAN_ZERO_MSG)
            assertTrue(updatedNormalQueueCurrElements > 0.0, NORMAL_QUEUE_CURR_ELEMENTS_NOT_GREATER_THAN_ZERO_MSG)

            logger.info("Normal queue curr size and query cache capacity comparison - normal queue curr size: ${updatedNormalQueueCurrSize as Long} , " +
                    "query cache capacity: ${fileCacheCapacity}")

            assertTrue((updatedNormalQueueCurrSize as Long) <= queryCacheCapacity,
                    NORMAL_QUEUE_CURR_SIZE_GREATER_THAN_QUERY_CACHE_CAPACITY_MSG)

            // Get updated values for hit and read counts after cache operations (summed across paths)
            double updatedTotalHitCounts = cacheMetricSum('total_hit_counts')
            double updatedTotalReadCounts = cacheMetricSum('total_read_counts')

            logger.info("Total hit and read counts comparison - hit counts: ${initialTotalHitCounts} -> " +
                    "${updatedTotalHitCounts} , read counts: ${initialTotalReadCounts} -> ${updatedTotalReadCounts}")

            assertTrue(updatedTotalReadCounts > initialTotalReadCounts, TOTAL_READ_COUNTS_DID_NOT_INCREASE_MSG)
        }

        logger.info("===================== End running file cache query limit test 1 =====================")

        return true;
    }
}
