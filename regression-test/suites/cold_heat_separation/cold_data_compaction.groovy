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

import com.amazonaws.services.s3.model.ListObjectsRequest

suite("test_cold_data_compaction", "nonConcurrent") {
    def retryUntilTimeout = { int timeoutSecond, Closure check ->
        long start = System.currentTimeMillis()
        while (true) {
            def (done, status) = check()
            logger.info(status.toString())
            if (done) {
                return
            }
            if (System.currentTimeMillis() - start > timeoutSecond * 1000L) {
                throw new RuntimeException("Operation timeout after ${timeoutSecond}s: ${status}")
            }
            sleep(10_000)
        }
    }

    // The cold compaction producer checks both limits with a 1 GiB reservation.
    // Prefer another 512 MiB for growth while the rowsets are cooling down.
    def memoryHeadroom = { be ->
        def (rc, profile, err) = curl("GET", "http://${be.Host}:${be.HttpPort}/profile", null, 5, "", "", 1)
        def (code, metrics, error) = curl("GET", "http://${be.Host}:${be.BrpcPort}/vars/meminfo_*", null, 5, "", "", 1)
        def limit = { name ->
            def match = profile =~ /${name}: ([0-9.]+)(?: (GB|MB|KB|B))?/
            if (!match.find()) {
                return null
            }
            def units = [GB: 1L << 30, MB: 1L << 20, KB: 1L << 10, B: 1L]
            return (match.group(1).toBigDecimal() * units[match.group(2) ?: "B"]).longValue()
        }
        def used = metrics =~ /meminfo_process_memory_usage\s*:\s*(\d+)/
        def available = metrics =~ /meminfo_sys_mem_avail\s*:\s*(-?\d+)/
        def soft = limit("Soft Mem Limit")
        def warning = limit("System Mem Available Warning Water Mark")
        if (rc != 0 || code != 0 || soft == null || warning == null || !used.find() || !available.find()) {
            logger.warn("Cannot read memory limits or usage on BE ${be.BackendId}: ${err} ${error}")
            return null
        }
        return Math.min(soft - used.group(1).toLong(), available.group(1).toLong() - warning)
    }

    def candidates = []
    retryUntilTimeout(3600) {
        def backends = sql_return_maparray("show backends").findAll {
            it.Alive.toString().toBoolean() && !it.SystemDecommissioned.toString().toBoolean() && it.NodeRole == "mix"
        }
        def headroom = backends.collectEntries { be -> [(be.BackendId): memoryHeadroom(be)] }
        def eligible = backends.findAll { headroom[it.BackendId] != null && headroom[it.BackendId] > (1L << 30) }
        candidates = eligible.findAll { headroom[it.BackendId] >= (1536L << 20) } ?: eligible
        // Keep running the test on clusters without these metrics.
        if (candidates.isEmpty()) {
            candidates = backends.findAll { headroom[it.BackendId] == null }
        }
        return [!candidates.isEmpty(), "BE memory headroom (bytes): ${headroom}, candidates: ${candidates*.BackendId}"]
    }

    String suffix = UUID.randomUUID().toString().replace("-", "")
    String s3Prefix = "regression/cold_data_compaction/${suffix}"
    multi_sql """
            DROP TABLE IF EXISTS t_recycle_in_s3;
            CREATE RESOURCE "remote_s3_${suffix}"
            PROPERTIES
            (
                "type" = "s3",
                "s3.endpoint" = "${getS3Endpoint()}",
                "s3.region" = "${getS3Region()}",
                "s3.bucket" = "${getS3BucketName()}",
                "s3.root.path" = "${s3Prefix}",
                "s3.access_key" = "${getS3AK()}",
                "s3.secret_key" = "${getS3SK()}",
                "s3.connection.maximum" = "50",
                "s3.connection.request.timeout" = "3000",
                "s3.connection.timeout" = "1000"
            );
            CREATE STORAGE POLICY test_policy_${suffix}
            PROPERTIES(
                "storage_resource" = "remote_s3_${suffix}",
                "cooldown_ttl" = "5"
            );
    """

    // The FE does not consider compaction memory when placing a single replica.
    // Only retry placement while the table is empty. Never retry a failed load.
    def targetBe
    String tabletId
    for (int attempt = 1; attempt <= 20; attempt++) {
        // Use a distinct schema per run so ALTER cannot change a later run's cached schema.
        sql """
            CREATE TABLE t_recycle_in_s3
            (
                k1 BIGINT,
                k2 LARGEINT,
                v1_${suffix} VARCHAR(2048)
            )
            DISTRIBUTED BY HASH (k1) BUCKETS 1
            PROPERTIES(
                "storage_policy" = "test_policy_${suffix}",
                "disable_auto_compaction" = "true",
                "replication_num" = "1"
            )
        """
        def tablets = sql_return_maparray("show tablets from t_recycle_in_s3")
        assertEquals(1, tablets.size())
        def tablet = tablets[0]
        tabletId = tablet.TabletId
        targetBe = candidates.find { it.BackendId == tablet.BackendId }
        logger.info("Placement attempt ${attempt}: tablet ${tabletId}, BE ${tablet.BackendId}, selected=${targetBe != null}")
        if (targetBe != null) {
            break
        }
        sql "drop table t_recycle_in_s3 force"
    }
    assertTrue(targetBe != null, "Could not place tablet on a BE with enough memory: ${candidates*.BackendId}".toString())

    // INSERT VALUES can execute on a different BE. Send five independent loads to the replica.
    ["Tom", "Jelly", "Spike", "Tyke", "Tuffy"].eachWithIndex { name, index ->
        streamLoad {
            table "t_recycle_in_s3"
            directToBe targetBe.Host, targetBe.HttpPort as int
            set "group_commit", "off_mode"
            set "column_separator", ","
            inputText "${index + 1},${index + 1},${name}\n"
            check { result, exception, start, end ->
                if (exception != null) {
                    throw exception
                }
                def response = parseJson(result)
                assertEquals("Success", response.Status)
                assertEquals(1L, response.NumberTotalRows.toLong())
                assertEquals(1L, response.NumberLoadedRows.toLong())
            }
        }
    }

    def target = "tablet ${tabletId} on BE ${targetBe.BackendId}"
    def s3 = getS3Client()
    def listFiles = {
        s3.listObjects(new ListObjectsRequest().withBucketName(getS3BucketName())
                .withPrefix("${s3Prefix}/data/${tabletId}/")).getObjectSummaries()
    }
    def before
    retryUntilTimeout(3600) {
        def data = sql_return_maparray("show data from t_recycle_in_s3").find { it.TableName == "t_recycle_in_s3" }
        boolean uploaded = data.Size.startsWith("0") && !data.RemoteSize.startsWith("0")
        before = uploaded ? listFiles() : []
        return [uploaded && before.size() >= 6,
                "Waiting for S3 upload of ${target}: local size ${data.Size}, remote size ${data.RemoteSize}" +
                (uploaded ? ", ${before.size()} files, expected 6" : "")]
    }
    def (code, status, err) = be_show_tablet_status(targetBe.Host, targetBe.HttpPort, tabletId)
    logger.info("Tablet status before compaction for ${target}: code=${code}, out=${status}, err=${err}")
    logger.info("Files before compaction for ${target}: ${before*.key}")
    assertEquals(6, before.size())
    assertEquals(5, before.count { it.key.endsWith(".dat") })

    // Only change the replica's BE. Always restore its original values.
    def (rc, out, error) = show_be_config(targetBe.Host, targetBe.HttpPort)
    assertEquals(0, rc)
    def config = parseJson(out)
    def withBeConfig = { String key, String value, Closure action ->
        String original = config.find { it[0] == key }[2]
        if (original == value) {
            action()
            return
        }
        def update = { String newValue ->
            def (result, body, message) = update_be_config(targetBe.Host, targetBe.HttpPort, key, newValue)
            assertEquals(0, result)
            assertEquals("OK", parseJson(body)[0].status)
        }
        try {
            update(value)
            action()
        } finally {
            update(original)
        }
    }
    withBeConfig("disable_auto_compaction", "false") {
        withBeConfig("cold_data_compaction_score_threshold", "4") {
            sql """alter table t_recycle_in_s3 set ("disable_auto_compaction" = "false")"""
            retryUntilTimeout(3600) {
                def files = listFiles()
                return [files.size() == 2,
                        "Waiting for cold compaction and GC of ${target}: ${files.size()} files, expected 2"]
            }
        }
    }

    sql "drop table t_recycle_in_s3 force"
    retryUntilTimeout(3600) {
        def files = listFiles()
        return [files.isEmpty(), "Waiting for GC after dropping ${target}: ${files.size()} files, expected 0"]
    }
}
