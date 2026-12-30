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

import com.amazonaws.auth.AWSStaticCredentialsProvider
import com.amazonaws.auth.BasicAWSCredentials
import com.amazonaws.client.builder.AwsClientBuilder.EndpointConfiguration
import com.amazonaws.services.s3.AmazonS3ClientBuilder
import com.amazonaws.services.s3.model.ListObjectsV2Request
import org.apache.doris.regression.action.ProfileAction
import org.apache.doris.regression.util.DebugPoint
import org.apache.doris.regression.util.NodeType
import org.apache.doris.regression.util.Http
import java.util.concurrent.atomic.AtomicReference

suite("test_paimon_rust_write_distributed_failures", "p0,external,paimon,nonConcurrent") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        return
    }
    def hosts = [:]
    def ports = [:]
    getBackendIpHttpPort(hosts, ports)
    ports = ports.collectEntries { id, port -> [id, port as int] }
    def backends = ports.keySet().findAll { ports[it] > 0 }
    if (backends.size() < 2) {
        logger.info("Paimon distributed failure tests require at least two BEs")
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    def client = AmazonS3ClientBuilder.standard()
            .withEndpointConfiguration(new EndpointConfiguration(
                    "http://${externalEnvIp}:${minioPort}", "us-east-1"))
            .withPathStyleAccessEnabled(true)
            .withCredentials(new AWSStaticCredentialsProvider(new BasicAWSCredentials("admin", "password")))
            .build()
    def keys = { String table, String directory ->
        def result = [] as Set
        String token = null
        while (true) {
            def listing = client.listObjectsV2(new ListObjectsV2Request()
                    .withBucketName("warehouse")
                    .withPrefix("wh/test_paimon_rust_distributed_db.db/${table}/${directory}/")
                    .withContinuationToken(token))
            result.addAll(listing.objectSummaries.collect { it.key }.findAll { !it.endsWith("/") })
            if (!listing.truncated) {
                break
            }
            token = listing.nextContinuationToken
        }
        return result
    }
    def awaitCondition = { String description, Closure condition ->
        long deadline = System.currentTimeMillis() + 60000
        while (!condition()) {
            assertTrue(System.currentTimeMillis() < deadline, "Timed out: ${description}")
            sleep(100)
        }
    }
    def insertSql = { String table ->
        """INSERT INTO test_paimon_rust_distributed_catalog.test_paimon_rust_distributed_db.${table}
            SELECT id, payload FROM internal.regression_test.paimon_rust_distributed_source"""
    }
    def bePoint = { backend, String point, boolean enabled ->
        if (enabled) {
            DebugPoint.enableDebugPoint(hosts[backend], ports[backend], NodeType.BE, point, [timeout:120])
        } else {
            DebugPoint.disableDebugPoint(hosts[backend], ports[backend], NodeType.BE, point)
        }
    }
    def hasPaimonTask = { backend ->
        Http.opsGet("http://${hosts[backend]}:${ports[backend]}/api/running_pipeline_tasks", false, false)
                .toString().toLowerCase().contains("paimon")
    }
    def master = sql_return_maparray("SHOW FRONTENDS").find { it.IsMaster.toString().equalsIgnoreCase("true") }
    def transactionEvents = {
        String metrics = Http.GET("http://${master.Host}:${master.HttpPort}/metrics", false, false).toString()
        def events = [:]
        ["committed", "aborted", "outcome_unknown", "commit_retry"].each { event ->
            def value = metrics =~ /(?m)^doris_fe_connector_write_events_total\{[^}]*event="paimon:${event}"[^}]*\}\s+([0-9.]+)/
            events[event] = value.find() ? value.group(1).toDouble() as long : 0L
        }
        return events
    }
    def originalProfile = sql "SELECT @@enable_profile"
    def originalRust = sql "SELECT @@enable_paimon_rust_writer"
    def savedReader = sql("SELECT @@enable_paimon_rust_reader")[0][0]
    def originalScanner = sql "SELECT @@force_jni_scanner"
    def originalParallelism = sql "SELECT @@parallel_pipeline_task_num"
    String blockPoint = "FfiPaimonWriteBackend.prepare.block"
    String failPoint = "FfiPaimonWriteBackend.prepare.fail"
    def healthy = backends[0]
    def failing = backends[1]
    try {
        sql "SET enable_profile=true"
        sql "SWITCH internal"
        sql "CREATE DATABASE IF NOT EXISTS regression_test"
        sql "USE regression_test"
        sql "DROP TABLE IF EXISTS paimon_rust_distributed_source"
        sql """CREATE TABLE paimon_rust_distributed_source (id BIGINT, payload STRING)
            DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 8
            PROPERTIES ('replication_num'='1')"""
        sql """INSERT INTO paimon_rust_distributed_source
            SELECT number, repeat('x', 1024) FROM numbers('number'='10000')"""
        def sourceBackends = sql_return_maparray("SHOW TABLETS FROM paimon_rust_distributed_source")
                .collect { it.BackendId.toString() }.toSet()
        assertTrue(sourceBackends.size() >= 2, "Source tablets must be placed on multiple BEs")
        // Use BEs that actually own source tablets.
        def writers = backends.findAll { sourceBackends.contains(it.toString()) }
        healthy = writers[0]
        failing = writers[1]
        spark_paimon_multi "CREATE DATABASE IF NOT EXISTS paimon.test_paimon_rust_distributed_db"
        ["t_multi", "t_be_failure", "t_fe_before", "t_fe_after", "t_fe_unknown"].each { table ->
            // Keep multi-BE append failures, and also exercise FE rollback/reconciliation
            // with primary-key files and restored per-bucket sequence state.
            String tableOptions = table.startsWith("t_fe_")
                    ? "'primary-key'='id', 'bucket'='1'" : "'bucket'='-1'"
            spark_paimon_multi """
                DROP TABLE IF EXISTS paimon.test_paimon_rust_distributed_db.${table};
                CREATE TABLE paimon.test_paimon_rust_distributed_db.${table} (id BIGINT, payload STRING)
                USING paimon TBLPROPERTIES (${tableOptions}, 'file.format'='parquet',
                    'target-file-size'='1 b');
            """
        }
        def logFormats = [avro: "row", row: "avro"]
        logFormats.each { data, log ->
            spark_paimon_multi """
                DROP TABLE IF EXISTS paimon.test_paimon_rust_distributed_db.retry_${data};
                CREATE TABLE paimon.test_paimon_rust_distributed_db.retry_${data} (id BIGINT, payload STRING)
                USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                    'file.format'='${data}', 'metadata.stats-mode'='none',
                    'changelog-producer'='input', 'changelog-file.format'='${log}');
            """
        }
        sql "DROP CATALOG IF EXISTS test_paimon_rust_distributed_catalog"
        sql """CREATE CATALOG test_paimon_rust_distributed_catalog PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${externalEnvIp}:${minioPort}', 's3.region'='us-east-1',
            's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
        sql "SET enable_paimon_rust_writer=true"
        sql "SET force_jni_scanner=true"
        sql "SET parallel_pipeline_task_num=1"
        ["t_multi", "t_be_failure", "t_fe_before", "t_fe_after", "t_fe_unknown"].each { table ->
            sql """INSERT INTO test_paimon_rust_distributed_catalog.test_paimon_rust_distributed_db.${table}
                VALUES (-1, 'baseline')"""
        }
        sql "SWITCH test_paimon_rust_distributed_catalog"
        sql "USE test_paimon_rust_distributed_db"
        def beforeEvents = transactionEvents()
        sql insertSql("t_multi")
        order_qt_multi "SELECT COUNT(*), SUM(id) FROM t_multi"
        assertSparkDorisResultEquals(
                spark_paimon("SELECT COUNT(*), SUM(id) FROM paimon.test_paimon_rust_distributed_db.t_multi"),
                sql("SELECT COUNT(*), SUM(id) FROM t_multi"))

        def oldData = keys("t_be_failure", "bucket-0")
        def oldSnapshots = keys("t_be_failure", "snapshot")
        bePoint(healthy, blockPoint, true)
        bePoint(failing, blockPoint, true)
        bePoint(failing, failPoint, true)
        // Delay the successful BE's final report to exercise cancellation/report ordering.
        bePoint(healthy, "FragmentMgr::coordinator_callback.report_delay", true)
        def controlError = new AtomicReference<Throwable>()
        Thread controller = Thread.start("paimon-partial-be-failure") {
            try {
                awaitCondition("both BEs hold prepared input") { hasPaimonTask(healthy) && hasPaimonTask(failing) }
                bePoint(healthy, blockPoint, false)
                awaitCondition("healthy BE finishes its writer") { !hasPaimonTask(healthy) }
            } catch (Throwable t) {
                controlError.set(t)
            } finally {
                bePoint(healthy, blockPoint, false)
                bePoint(failing, blockPoint, false)
            }
        }
        try {
            test {
                sql insertSql("t_be_failure")
                exception "Injected Paimon Rust prepare failure"
            }
        } finally {
            controller.join(65000)
            bePoint(healthy, blockPoint, false)
            bePoint(failing, blockPoint, false)
            bePoint(failing, failPoint, false)
            bePoint(healthy, "FragmentMgr::coordinator_callback.report_delay", false)
        }
        assertFalse(controller.alive)
        assertNull(controlError.get())
        awaitCondition("partial BE failure removes uncommitted data") { keys("t_be_failure", "bucket-0") == oldData }
        assertEquals(oldSnapshots, keys("t_be_failure", "snapshot"))
        order_qt_be_failure "SELECT COUNT(*), SUM(id) FROM t_be_failure"

        oldData = keys("t_fe_before", "bucket-0")
        oldSnapshots = keys("t_fe_before", "snapshot")
        try {
            GetDebugPoint().enableDebugPointForAllFEs("PaimonTransaction.commit.before", [timeout:120])
            test {
                sql insertSql("t_fe_before")
                exception "Injected Paimon failure before commit"
            }
        } finally {
            GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.before")
        }
        assertEquals(oldData, keys("t_fe_before", "bucket-0"))
        assertEquals(oldSnapshots, keys("t_fe_before", "snapshot"))
        order_qt_fe_before "SELECT COUNT(*), SUM(id) FROM t_fe_before"

        oldSnapshots = keys("t_fe_after", "snapshot")
        try {
            GetDebugPoint().enableDebugPointForAllFEs("PaimonTransaction.commit.after", [timeout:120])
            sql insertSql("t_fe_after")
        } finally {
            GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.after")
        }
        assertEquals(oldSnapshots.size() + 1, keys("t_fe_after", "snapshot").size())
        order_qt_fe_after "SELECT COUNT(*), SUM(id) FROM t_fe_after"
        assertSparkDorisResultEquals(
                spark_paimon("SELECT COUNT(*), SUM(id) FROM paimon.test_paimon_rust_distributed_db.t_fe_after"),
                sql("SELECT COUNT(*), SUM(id) FROM t_fe_after"))

        oldData = keys("t_fe_unknown", "bucket-0")
        oldSnapshots = keys("t_fe_unknown", "snapshot")
        try {
            GetDebugPoint().enableDebugPointForAllFEs("PaimonTransaction.commit.unknown", [timeout:120])
            test {
                sql insertSql("t_fe_unknown")
                exception "Injected Paimon commit failure with unknown outcome"
            }
        } finally {
            GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.unknown")
        }
        // A missing snapshot does not prove an in-flight remote publish cannot finish.
        // Preserve prepared files when the FE cannot determine the commit outcome.
        assertTrue(keys("t_fe_unknown", "bucket-0").size() > oldData.size())
        assertEquals(oldSnapshots, keys("t_fe_unknown", "snapshot"))
        order_qt_fe_unknown "SELECT COUNT(*), SUM(id) FROM t_fe_unknown"
        def afterEvents = transactionEvents()
        assertEquals(2L, afterEvents.committed - beforeEvents.committed)
        assertEquals(2L, afterEvents.aborted - beforeEvents.aborted)
        assertEquals(1L, afterEvents.outcome_unknown - beforeEvents.outcome_unknown)
        assertEquals(2L, afterEvents.commit_retry - beforeEvents.commit_retry)

        // Check data and input log files together. A retry can produce a correct deduplicated
        // snapshot while still publishing duplicate log events or leaking prepared files.
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 67108864]) {
            logFormats.each { data, log ->
                def name = "retry_${data}"
                def snapshotIds = { sql("SELECT snapshot_id FROM ${name}\$snapshots ORDER BY snapshot_id") }
                sql "INSERT INTO ${name} SELECT -1,'seed'"
                def initial = snapshotIds()
                def files = keys(name, "bucket-0")
                assertTrue(files.any { it.contains("/data-") && it.endsWith(".${data}") })
                assertTrue(files.any { it.contains("/changelog-") && it.endsWith(".${log}") })
                // One source and one bucket make each extra message a separate prepare.
                def batch = { int start ->
                    """INSERT INTO ${name} SELECT number + ${start}, repeat('x',1024)
                        FROM numbers('number'='4096')"""
                }
                try {
                    GetDebugPoint().enableDebugPointForAllFEs("PaimonTransaction.commit.before", [timeout:120])
                    test {
                        sql batch(0)
                        exception "Injected Paimon failure before commit"
                    }
                } finally {
                    GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.before")
                }
                awaitCondition("aborted ${data} commit removes both sets of files") {
                    keys(name, "bucket-0") == files
                }
                assertEquals(initial, snapshotIds())
                assertEquals([[-1L,"seed"]], sql("SELECT * FROM ${name}"))
                try {
                    GetDebugPoint().enableDebugPointForAllFEs("PaimonTransaction.commit.after", [timeout:120])
                    sql batch(0)
                    String queryId = sql("SELECT last_query_id()")[0][0].toString()
                    def profile = new ProfileAction(context).getProfile(queryId, ["PaimonWriteBackend: Rust FFI", "RustWriteTime",
                            "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
                    assertTrue((profile =~ /PreparedCommitMessages:\s*([0-9]+)/).findAll().any {
                        (it[1] as long) > 1
                    }, "Mixed writer did not prepare the same bucket twice")
                } finally {
                    GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.after")
                }
                def published = snapshotIds()
                assertEquals(initial.size() + 1, published.size())
                assertEquals([[4097L,4097L]], sql("SELECT count(*),count(distinct id) FROM ${name}"))
                assertEquals([[4096L,4096L,0L,4095L,4096L]], sql("""SELECT count(*),count(distinct id),min(id),max(id),
                               sum(if(rowkind='+I' AND payload=repeat('x',1024),1,0))
                        FROM ${name}\$audit_log @incr('startSnapshotId'=${initial.last()[0]},
                            'endSnapshotId'=${published.last()[0]}, 'incrementalBetweenScanMode'='changelog')"""))

                files = keys(name, "bucket-0")
                try {
                    GetDebugPoint().enableDebugPointForAllFEs("PaimonTransaction.commit.unknown", [timeout:120])
                    test {
                        sql batch(4096)
                        exception "Injected Paimon commit failure with unknown outcome"
                    }
                } finally {
                    GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.unknown")
                }
                // Until publication is resolved, both data and log files must remain available.
                def pending = keys(name, "bucket-0") - files
                assertTrue(pending.any { it.contains("/data-") && it.endsWith(".${data}") })
                assertTrue(pending.any { it.contains("/changelog-") && it.endsWith(".${log}") })
                assertEquals(published, snapshotIds())
                assertEquals([[0L]], sql("SELECT count(*) FROM ${name} WHERE id >= 4096"))
            }
        }

        def verifyCommit = { String backend ->
            def id = sql("SELECT last_query_id()")[0][0].toString()
            new ProfileAction(context).getProfile(id, ["PaimonWriteBackend: ${backend}".toString(),
                    "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
        }
        // Gauges are registered lazily. Once observed, a missing gauge cannot prove release.
        def observed = [] as Set
        def usage = { backend ->
            String metrics = Http.GET("http://${hosts[backend]}:${ports[backend]}/metrics", false, false).toString()
            def active = metrics =~ /(?m)^doris_be_paimon_rust_active_writers\s+([0-9.]+)/
            def credit = metrics =~ /(?m)^doris_be_paimon_rust_fixed_memory_bytes\s+([0-9.]+)/
            if (!active.find()) {
                assertFalse(observed.contains(backend), "Lost Rust writer gauge on BE ${backend}")
                return [0d, 0d]
            }
            observed.add(backend)
            assertTrue(credit.find(), "Missing Rust writer credit on BE ${backend}")
            [active.group(1).toDouble(), credit.group(1).toDouble()]
        }
        def idle = { backends.every { backend -> usage(backend).every { it == 0 } } }
        def formats = [parquet: "'file.compression'='snappy'", orc: "'orc.compress'='NONE'",
                       avro: "'avro.codec'='deflate'", row: "'file.compression'='zstd'"]
        def db = "paimon.test_paimon_rust_distributed_db"
        // Spark's raw ROW projection also returns zero values on Spark-only PK files.
        // Use the snapshot audit view to exercise the independent key/value decoder.
        def sparkRef = { name, rowPk -> rowPk ? "${db}.`${name}\$audit_log`" : "${db}.${name}" }
        def verifyVisible = { String query, List expected ->
            assertEquals(expected, sql(query), query)
            sql "SET force_jni_scanner=false"
            sql "SET enable_paimon_rust_reader=true"
            try {
                assertEquals(expected, sql(query), query)
                String id = sql("SELECT last_query_id()")[0][0].toString()
                new ProfileAction(context).getProfile(id, ["PaimonRustReader", "Profile Completion State: COMPLETE"])
            } finally {
                sql "SET force_jni_scanner=true"
            }
        }
        def atCommit = { String phase, Closure action ->
            String point = "PaimonTransaction.commit.${phase}"
            try {
                GetDebugPoint().enableDebugPointForAllFEs(point, [timeout:120])
                action()
            } finally {
                GetDebugPoint().disableDebugPointForAllFEs(point)
            }
        }
        // An overwrite must preserve the old snapshot on abort. A retry must append
        // only once, even on a table where merging identical keys could hide duplicates.
        formats.each { fmt, option ->
            [false, true].each { pk ->
                String table = "fault_${fmt}_${pk ? 'pk' : 'append'}"
                String mode = pk ? "'primary-key'='id', 'bucket'='1', 'changelog-producer'='input'" : "'bucket'='-1'"
                spark_paimon_multi """
                    DROP TABLE IF EXISTS ${db}.${table};
                    CREATE TABLE ${db}.${table} (id INT, payload STRING) USING paimon TBLPROPERTIES (
                        ${mode}, 'file.format'='${fmt}', ${option}, 'metadata.stats-mode'='none',
                        'orc.create.index'='false', 'write-only'='true');
                """
                sql "REFRESH DATABASE test_paimon_rust_distributed_catalog.test_paimon_rust_distributed_db"
                sql "INSERT INTO ${table} SELECT 0,'seed'"
                verifyCommit("Rust FFI")
                def ids = { sql("SELECT snapshot_id FROM ${table}\$snapshots ORDER BY snapshot_id").flatten() }
                def original = ids()
                def files = keys(table, "bucket-0")
                assertTrue(files.any { it.endsWith(".${fmt}") }, table)
                String rows = "SELECT id,payload FROM ${table}"
                String overwrite = "INSERT OVERWRITE TABLE ${table} SELECT 1,'one' UNION ALL SELECT 2,'two'"
                def unchanged = {
                    awaitCondition("${table} closes writers and removes aborted files") {
                        idle() && files == keys(table, "bucket-0")
                    }
                    assertEquals(original, ids(), table)
                    verifyVisible(rows, [[0,"seed"]])
                }
                // Only mutate the tiny seed object of this freshly created MinIO table.
                // A damaged split must fail the query, never masquerade as an empty scan.
                def data = files.findAll { it.contains("/data-") }
                assertEquals(1, data.size(), table)
                String objectKey = data.first()
                byte[] bytes = client.getObject("warehouse", objectKey).objectContent.withCloseable { it.bytes }
                def put = { byte[] content ->
                    def meta = new com.amazonaws.services.s3.model.ObjectMetadata()
                    meta.setContentLength(content.length)
                    client.putObject("warehouse", objectKey, new ByteArrayInputStream(content), meta)
                }
                ["missing","truncated"].each { fault ->
                    sql "SET force_jni_scanner=false"
                    sql "SET enable_paimon_rust_reader=true"
                    try {
                        if (fault == "missing") {
                            client.deleteObject("warehouse", objectKey)
                        } else {
                            put(Arrays.copyOf(bytes, 2))
                        }
                        test {
                            sql rows
                            // FE validates positional PK ROW files before it can select a reader.
                            exception((pk && fmt == "row") ? "Cannot verify primary-key Paimon Row layout" : "paimon-rust")
                        }
                    } finally {
                        put(bytes)
                        sql "SET force_jni_scanner=true"
                    }
                    unchanged()
                }

                setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 1]) {
                    test {
                        sql overwrite
                        exception "exceeds writer budget 1"
                    }
                }
                unchanged()
                try {
                    backends.each { bePoint(it, failPoint, true) }
                    test {
                        sql overwrite
                        exception "Injected Paimon Rust prepare failure"
                    }
                } finally {
                    backends.each { bePoint(it, failPoint, false) }
                }
                unchanged()
                atCommit("before") {
                    test {
                        sql overwrite
                        exception "Injected Paimon failure before commit"
                    }
                }
                unchanged()
                def retries = transactionEvents().commit_retry
                atCommit("after") {
                    sql "INSERT INTO ${table} SELECT 1,'one' UNION ALL SELECT 2,'two'"
                    verifyCommit("Rust FFI")
                }
                assertEquals(retries + 1, transactionEvents().commit_retry)
                def published = ids()
                assertEquals(original.size() + 1, published.size(), table)
                verifyVisible("${rows} ORDER BY id", [[0,"seed"],[1,"one"],[2,"two"]])
                if (pk) {
                    assertEquals([["+I",1],["+I",2]], sql("""SELECT rowkind,id FROM ${table}\$audit_log
                        @incr('startSnapshotId'=${original.last()},'endSnapshotId'=${published.last()},
                            'incrementalBetweenScanMode'='changelog') ORDER BY id"""))
                }
                // Prove that restoring the budget and removing all fault points allows
                // the exact failed overwrite to run on the original JDBC connection.
                sql overwrite
                verifyCommit("Rust FFI")
                assertEquals(published.size() + 1, ids().size(), table)
                verifyVisible("${rows} ORDER BY id", [[1,"one"],[2,"two"]])
                verifyVisible("${rows} FOR VERSION AS OF ${original.last()}", [[0,"seed"]])
                assertEquals([[1,"one"],[2,"two"]], spark_paimon("SELECT id,payload FROM ${sparkRef(table, pk && fmt == "row")} ORDER BY id"))
                awaitCondition("${table} releases retry credit", idle)

                // An uncertain overwrite must retain the old files as well as the new
                // candidates. Neither a rollback nor an automatic resubmit is safe here.
                def stable = ids()
                def committedFiles = keys(table, "bucket-0")
                def unknown = transactionEvents().outcome_unknown
                atCommit("unknown") {
                    test {
                        sql "INSERT OVERWRITE TABLE ${table} SELECT 3,'pending'"
                        exception "Injected Paimon commit failure with unknown outcome"
                    }
                }
                assertEquals(unknown + 1, transactionEvents().outcome_unknown)
                def allFiles = keys(table, "bucket-0")
                assertTrue(allFiles.containsAll(committedFiles), table)
                assertTrue((allFiles - committedFiles).any { it.contains("/data-") }, table)
                assertEquals(stable, ids(), table)
                verifyVisible("${rows} ORDER BY id", [[1,"one"],[2,"two"]])
                awaitCondition("${table} releases unresolved writers", idle)
            }
        }

        // Pin one writer per source BE. The competing statement must be rejected
        // without consuming the first statement's credit or publishing either write.
        def savedFiles = keys("t_be_failure", "bucket-0")
        def savedSnapshots = keys("t_be_failure", "snapshot")
        def sessionId = sql("SELECT connection_id()")[0][0]
        awaitCondition("previous writers closed", idle)
        setBeConfigTemporary([paimon_rust_writer_max_concurrency: 1]) {
            String append = insertSql("t_be_failure")
            [append, append.replace("INSERT INTO", "INSERT OVERWRITE TABLE")].each { statement ->
                try {
                    writers.each { bePoint(it, blockPoint, true) }
                    def cancel = extraThread("paimon-cancel-writer") {
                        sql "SET enable_paimon_rust_writer=true"
                        sql "SET parallel_pipeline_task_num=1"
                        try {
                            awaitCondition("all source BEs hold Rust credit") {
                                writers.every { backend -> usage(backend).every { it > 0 } }
                            }
                            test {
                                sql append
                                exception "Paimon Rust writer concurrency limit 1 reached"
                            }
                            assertTrue(writers.every { backend -> usage(backend)[0] == 1 })
                        } finally {
                            sql "KILL QUERY ${sessionId}"
                        }
                    }
                    try {
                        test {
                            sql statement
                            exception "cancel"
                        }
                    } finally {
                        cancel.get(90, java.util.concurrent.TimeUnit.SECONDS)
                    }
                } finally {
                    writers.each { bePoint(it, blockPoint, false) }
                }
                awaitCondition("cancelled writers release slots and credit", idle)
                awaitCondition("cancelled write leaves only the baseline files") {
                    keys("t_be_failure", "bucket-0") == savedFiles
                }
                assertEquals(savedSnapshots, keys("t_be_failure", "snapshot"))
                assertEquals(sessionId, sql("SELECT connection_id()")[0][0])
                verifyVisible("SELECT id,payload FROM t_be_failure", [[-1L,"baseline"]])
            }
            // Retry at the same limit. Raising it first could conceal a leaked slot.
            sql append
            verifyCommit("Rust FFI")
            awaitCondition("retried writers release slots and credit", idle)
        }
        assertEquals(savedSnapshots.size() + 1, keys("t_be_failure", "snapshot").size())
        verifyVisible("""SELECT count(*),count(distinct id),min(id),max(id) FROM t_be_failure""",
                [[10001L,10001L,-1L,9999L]])

        formats.each { fmt, option ->
            String name = "race_${fmt}"
            String table = "${db}.${name}"
            spark_paimon_multi """
                DROP TABLE IF EXISTS ${table};
                CREATE TABLE ${table} (id INT, seq INT, payload STRING, region STRING)
                USING paimon PARTITIONED BY (region)
                TBLPROPERTIES ('primary-key'='id,region', 'bucket'='1', 'sequence.field'='seq',
                    'metadata.stats-mode'='none', 'orc.create.index'='false', 'write-only'='true',
                    'file.format'='${fmt}', ${option});
            """
            sql "REFRESH DATABASE test_paimon_rust_distributed_catalog.test_paimon_rust_distributed_db"
            String projection = "SELECT id,seq,payload,region FROM"
            def rows = { String version = "" -> "${projection} ${name} ${version} ORDER BY region,id" }
            def snapshots = { sql("SELECT snapshot_id FROM ${name}\$snapshots ORDER BY snapshot_id").flatten() }
            def overlap = { List statements, Closure concurrent ->
                awaitCondition("prior writers closed", idle)
                def jobs = []
                try {
                    backends.each { bePoint(it, blockPoint, true) }
                    statements.eachWithIndex { statement, i ->
                        jobs << extraThread("paimon-overlap-${fmt}-${i}") {
                            sql "SWITCH test_paimon_rust_distributed_catalog"
                            sql "USE test_paimon_rust_distributed_db"
                            sql "SET enable_profile=true"
                            sql "SET enable_paimon_rust_writer=true"
                            sql "SET parallel_pipeline_task_num=1"
                            sql statement
                            verifyCommit("Rust FFI")
                        }
                    }
                    awaitCondition("${name} concurrent writers hold credit") {
                        backends.sum { backend -> usage(backend)[0] } >= statements.size()
                    }
                    concurrent()
                    assertTrue(jobs.every { !it.isDone() })
                } finally {
                    backends.each { bePoint(it, blockPoint, false) }
                    try {
                        jobs.each { it.get(120, java.util.concurrent.TimeUnit.SECONDS) }
                    } finally {
                        jobs.findAll { !it.isDone() }.each { it.cancel(true) }
                    }
                }
                sql "REFRESH TABLE ${name}"
                awaitCondition("${name} releases all writers", idle)
            }
            sql """INSERT INTO ${name} SELECT 0,10,'old','east' UNION ALL SELECT 0,10,'keep','west'"""
            verifyCommit("Rust FFI")
            def baseline = snapshots()
            def original = [[0,10,"old","east"],[0,10,"keep","west"]]
            def replaced = [[1,30,"winner","east"],[0,10,"keep","west"]]
            def append = { seq, key -> """INSERT INTO ${name} SELECT 1,${seq},'update','east'
                    UNION ALL SELECT ${key},${seq},'added','east'""" }
            // Commit a higher sequence via JNI while the lower sequence is still in flight.
            overlap([append(20,2)]) {
                verifyVisible(rows(), original)
                sql "SET enable_paimon_rust_writer=false"
                try {
                    sql "INSERT OVERWRITE TABLE ${name} PARTITION(region='east') SELECT 1,30,'winner'"
                    verifyCommit("Java JNI")
                } finally {
                    sql "SET enable_paimon_rust_writer=true"
                }
                verifyVisible(rows(), replaced)
            }
            def versions = snapshots()
            assertEquals(baseline.size() + 2, versions.size())
            verifyVisible(rows("FOR VERSION AS OF ${baseline.last()}"), original)
            verifyVisible(rows("FOR VERSION AS OF ${versions[-2]}"), replaced)
            def committed = [[1,30,"winner","east"],[2,20,"added","east"],[0,10,"keep","west"]]
            verifyVisible(rows(), committed)
            String reference = sparkRef(name, fmt == "row")
            def compareSpark = { expected ->
                assertEquals(expected, spark_paimon("${projection} ${reference} ORDER BY region,id"))
            }
            compareSpark(committed)

            // The side keys expose a lost commit even if the highest sequence survives.
            overlap([append(40,3), append(50,4)]) {
                verifyVisible(rows(), committed)
                assertEquals(versions, snapshots())
            }
            assertEquals(versions.size() + 2, snapshots().size())
            def merged = [[1,50,"update","east"],[2,20,"added","east"],[3,40,"added","east"],
                          [4,50,"added","east"],[0,10,"keep","west"]]
            verifyVisible(rows(), merged)
            compareSpark(merged)

            // A commit from another engine must survive the subsequent Rust commit.
            overlap([append(55,5)]) {
                spark_paimon "INSERT INTO ${table} VALUES (1,60,'external','east'),(6,60,'spark','west')"
                sql "REFRESH TABLE ${name}"
                verifyVisible("SELECT seq,payload FROM ${name} WHERE id=1", [[60,"external"]])
            }
            def external = [[1,60,"external","east"],[2,20,"added","east"],[3,40,"added","east"],
                            [4,50,"added","east"],[5,55,"added","east"],[0,10,"keep","west"],[6,60,"spark","west"]]
            verifyVisible(rows(), external)
            compareSpark(external)

            overlap(["INSERT OVERWRITE TABLE ${name} PARTITION(region='east') SELECT 7,70,'left'",
                     "INSERT OVERWRITE TABLE ${name} PARTITION(region='west') SELECT 8,80,'right'"]) {
                verifyVisible(rows(), external)
            }
            def finalRows = [[7,70,"left","east"],[8,80,"right","west"]]
            verifyVisible(rows(), finalRows)
            compareSpark(finalRows)
            verifyVisible(rows("FOR VERSION AS OF ${versions.last()}"), committed)
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.before")
        GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.after")
        GetDebugPoint().disableDebugPointForAllFEs("PaimonTransaction.commit.unknown")
        bePoint(healthy, blockPoint, false)
        bePoint(failing, blockPoint, false)
        bePoint(failing, failPoint, false)
        sql "SET enable_profile=${originalProfile[0][0]}"
        sql "SET enable_paimon_rust_writer=${originalRust[0][0]}"
        sql "SET enable_paimon_rust_reader=${savedReader}"
        sql "SET force_jni_scanner=${originalScanner[0][0]}"
        sql "SET parallel_pipeline_task_num=${originalParallelism[0][0]}"
        bePoint(healthy, "FragmentMgr::coordinator_callback.report_delay", false)
        client.shutdown()
    }
}
