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

package org.apache.doris.cdcclient.itcase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.service.PipelineCoordinator;
import org.apache.doris.cdcclient.source.reader.mysql.MySqlSourceReader;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.FetchEndOffsetRequest;
import org.apache.doris.job.cdc.request.WriteRecordRequest;
import org.apache.doris.job.cdc.split.BinlogSplit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.BinlogSplitReader;
import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies the {@code latest} startup mode for MySQL: the job skips the snapshot entirely and reads
 * only binlog changes that happen after it starts. Pre-existing rows must never be stream-loaded.
 */
@Testcontainers
class MySqlStartupLatestITCase {

    private static final String ROOT_USER = "root";
    private static final String ROOT_PASSWORD = "123456";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final AtomicLong JOB_ID_SEQ = new AtomicLong(960_000);

    @Container
    static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("cdc_test")
                    .withUsername("cdc")
                    .withPassword("123456")
                    .withEnv("MYSQL_ROOT_PASSWORD", ROOT_PASSWORD);

    private String jobId;
    private String database;

    @BeforeEach
    void setUp() throws Exception {
        jobId = String.valueOf(JOB_ID_SEQ.incrementAndGet());
        database = "latest_db_" + jobId;
        try (Connection conn = rootConnection("");
                Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE " + database);
            st.execute("USE " + database);
            st.execute("CREATE TABLE t_user (id INT PRIMARY KEY, name VARCHAR(50))");
            // pre-existing rows that latest mode must NOT read
            st.execute("INSERT INTO t_user VALUES (1,'alice'), (2,'bob')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        Env.getCurrentEnv().close(jobId);
        try (Connection conn = rootConnection("");
                Statement st = conn.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + database);
        }
    }

    @Test
    void latestSkipsSnapshotAndReadsOnlyNewChanges() throws Exception {
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness = latestHarness(mock)) {

            // Resolve the latest binlog position now; rows 1 and 2 are already behind it.
            harness.enterBinlogFromStartupMode();

            insert("INSERT INTO t_user VALUES (3,'carol')");
            List<Integer> first = ids(harness.continueBinlog(1, Duration.ofSeconds(90)));
            assertThat(first).containsExactly(3);

            insert("INSERT INTO t_user VALUES (4,'dave')");
            List<Integer> second = ids(harness.continueBinlog(1, Duration.ofSeconds(90)));
            assertThat(second).containsExactly(4);

            // The whole run must never have touched the pre-existing snapshot rows.
            List<Integer> all = ids(harness.loadedRecords());
            assertThat(all).doesNotContain(1, 2);
            assertThat(all).containsExactlyInAnyOrder(3, 4);
        }
    }

    @Test
    void parallelUpdatesStayOrderedAcrossExcludedRowsAndDdl() throws Exception {
        insert("CREATE TABLE noise (id INT PRIMARY KEY, payload JSON)");
        insert("ALTER TABLE t_user ADD payload JSON");
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness = latestHarness(mock).withBinlogOptions(4, 2, true)) {
            harness.enterBinlogFromStartupMode();
            assertLiveReader(4, 2, true);

            try (Connection conn = rootConnection(database);
                    Statement st = conn.createStatement()) {
                st.execute("UPDATE t_user SET payload=JSON_OBJECT('v', id) ORDER BY id");
                for (int version = 3; version <= 12; version++) {
                    if (version == 8) {
                        st.execute("INSERT INTO noise VALUES (99, JSON_ARRAY(1, 2, 3))");
                        st.execute("ALTER TABLE t_user ADD city VARCHAR(50)");
                    }
                    st.execute("UPDATE t_user SET payload=JSON_OBJECT('v', " + version + ")"
                            + (version >= 8 ? ", city='shanghai'" : "") + " WHERE id=2");
                }
            }

            List<String> records = harness.continueBinlog(12, Duration.ofSeconds(90));
            assertThat(records).hasSize(12);
            for (int version = 1; version <= records.size(); version++) {
                JsonNode row = MAPPER.readTree(records.get(version - 1));
                assertThat(row.get("id").asInt()).isEqualTo(version == 1 ? 1 : 2);
                JsonNode payload = row.get("payload");
                if (payload.isTextual()) {
                    payload = MAPPER.readTree(payload.asText());
                }
                assertThat(payload.get("v").asInt()).isEqualTo(version);
                if (version >= 8) {
                    assertThat(row.get("city").asText()).isEqualTo("shanghai");
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void releaseDuringRebuildPreventsLateSplitStartup(boolean snapshot) throws Exception {
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness = latestHarness(mock).withBinlogOptions(4, 32, false)) {
            Env env = Env.getCurrentEnv();
            Map<String, Object> meta = snapshot
                    ? Map.of("splits", List.of(Map.of("splitId", "t_user:0",
                            "tableId", database + ".t_user", "splitKey", List.of("id"))))
                    : Map.of("splitId", BinlogSplit.BINLOG_SPLIT_ID);
            WriteRecordRequest request = harness.buildRequest(meta);
            var previous = env.getReaderAndClaim(request, "previous");
            request.setRebuildReader(true);
            PipelineCoordinator coordinator = new PipelineCoordinator(1);
            FutureTask<Void> write = new FutureTask<>(() -> {
                coordinator.writeRecords(request);
                return null;
            });
            MySqlSourceReader released;
            // Pause after the replacement is claimed, while the writer is closing its predecessor.
            synchronized (previous) {
                new Thread(write).start();
                await().atMost(Duration.ofSeconds(10)).until(() -> env.isOwner(jobId, request.getTaskId()));
                released = (MySqlSourceReader) env.detachReaderIfOwner(jobId, request.getTaskId());
                released.release(request);
            }
            try {
                write.get(30, TimeUnit.SECONDS);
                assertThat(released.getBinlogReader()).isNull();
                assertThat(released.getSnapshotReaderContexts()).isEmpty();
                assertThat(released.getSnapshotPollExecutor()).isNull();
                assertThat(mock.committedOffset()).isNull();
            } finally {
                released.release(request);
                coordinator.closeJobStreamLoad(jobId);
            }

            harness.enterBinlogFromStartupMode();
            assertLiveReader(4, 32, false);
            insert("INSERT INTO t_user VALUES (3,'carol')");
            assertThat(ids(harness.continueBinlog(1, Duration.ofSeconds(30)))).containsExactly(3);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void releaseAfterSplitStartSkipsCommit(boolean afterFirstRow) throws Exception {
        PipelineCoordinator coordinator = new PipelineCoordinator(1);
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness = latestHarness(mock).withBinlogOptions(4, 32, false)) {
            WriteRecordRequest request = harness.buildRequest(Map.of());
            request.setMaxInterval(60);
            Map<String, String> start = new MySqlSourceReader()
                    .fetchEndOffset(endOffsetRequest(request))
                    .getEndOffset();
            request.setMeta(Map.of("splitId", BinlogSplit.BINLOG_SPLIT_ID, "startingOffset", start));
            insert("INSERT INTO t_user VALUES (3,'carol')");
            FutureTask<Void> write = new FutureTask<>(() -> {
                coordinator.writeRecords(request);
                return null;
            });
            Thread writer = new Thread(write);
            String taskId = request.getTaskId();
            Env env = Env.getCurrentEnv();
            if (afterFirstRow) {
                writer.start();
                await().atMost(Duration.ofSeconds(30))
                        .until(() -> coordinator.getTaskStatus(taskId).getScannedRows() > 0);
                env.detachReaderIfOwner(jobId, taskId).release(request);
            } else {
                // Hold the sink lock until the old writer is queued, then give the job to a successor.
                synchronized (coordinator) {
                    writer.start();
                    await().atMost(Duration.ofSeconds(30)).until(() -> Arrays.stream(writer.getStackTrace())
                            .anyMatch(frame -> frame.getMethodName().equals("getOrCreateBatchStreamLoad")));
                    env.detachReaderIfOwner(jobId, taskId).release(request);
                    env.getReaderAndClaim(request, "successor");
                }
            }
            write.get(30, TimeUnit.SECONDS);
            if (!afterFirstRow) {
                assertThat(env.isOwner(jobId, "successor")).isTrue();
                Field sinks = PipelineCoordinator.class.getDeclaredField("batchStreamLoadMap");
                sinks.setAccessible(true);
                assertThat((Map<?, ?>) sinks.get(coordinator)).isEmpty();
            }
            assertThat(coordinator.getTaskStatus(taskId).getScannedRows()).isEqualTo(-1);
            assertThat(mock.committedOffset()).isNull();
            assertThat(mock.loadedRecords()).isEmpty();
        } finally {
            coordinator.closeJobStreamLoad(jobId);
        }
    }

    @Test
    void fetchEndOffsetOpensOneConnectionRegardlessOfStartupMode() throws Exception {
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness = latestHarness(mock);
                Connection observer = rootConnection(database);
                Statement st = observer.createStatement()) {
            WriteRecordRequest job = harness.buildRequest(Map.of());
            MySqlSourceReader reader = new MySqlSourceReader();
            for (String mode : List.of("latest", "earliest", "1700000000000", "initial")) {
                job.getConfig().put(DataSourceConfigKeys.OFFSET, mode);
                FetchEndOffsetRequest request = endOffsetRequest(job);
                long before = connectionCount(st);
                assertThat(reader.fetchEndOffset(request).getEndOffset()).containsKeys("file", "pos");
                assertThat(connectionCount(st) - before).as("connections for %s", mode).isEqualTo(1);
                assertThat(job.getConfig()).containsEntry(DataSourceConfigKeys.OFFSET, mode);
            }
        }
    }

    private FetchEndOffsetRequest endOffsetRequest(WriteRecordRequest job) {
        return new FetchEndOffsetRequest(jobId, job.getDataSource(), job.getConfig(), null, null);
    }

    private static long connectionCount(Statement st) throws Exception {
        // This class has a dedicated MySQL container. Reuse the observer across both samples.
        try (ResultSet rs = st.executeQuery("SHOW GLOBAL STATUS LIKE 'Connections'")) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(2);
        }
    }

    @Test
    void resumeAppliesNewBinlogOptionsAndStopsOldWorkers() throws Exception {
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness = latestHarness(mock)) {
            harness.enterBinlogFromStartupMode();
            assertLiveReader(1, 128, false);

            insert("INSERT INTO t_user VALUES (3,'carol')");
            harness.withBinlogOptions(4, 32, true).rebuildReaderOnNextWrite();
            assertThat(ids(harness.continueBinlog(1, Duration.ofSeconds(90)))).containsExactly(3);
            assertLiveReader(4, 32, true);

            insert("INSERT INTO t_user VALUES (4,'dave')");
            harness.withBinlogOptions(1, 256, false).rebuildReaderOnNextWrite();
            assertThat(ids(harness.continueBinlog(1, Duration.ofSeconds(90)))).containsExactly(4);
            assertLiveReader(1, 256, false);
        }
    }

    private CdcClientWriteHarness latestHarness(MockDorisServer mock) {
        return CdcClientWriteHarness.mysql(
                jobId,
                MYSQL.getHost(),
                MYSQL.getMappedPort(MySQLContainer.MYSQL_PORT),
                ROOT_USER,
                ROOT_PASSWORD,
                database,
                "t_user",
                "latest",
                "doris_target_db",
                mock);
    }

    private void assertLiveReader(int threads, int capacity, boolean filter) throws Exception {
        // Inspect the running split reader, since the request can change while a stale reader survives.
        MySqlSourceReader reader = (MySqlSourceReader) Env.getCurrentEnv().getReaderIfPresent(jobId);
        Field context = BinlogSplitReader.class.getDeclaredField("statefulTaskContext");
        context.setAccessible(true);
        StatefulTaskContext task = (StatefulTaskContext) context.get(reader.getBinlogReader());
        var config = task.getSourceConfig().getDbzConfiguration();
        assertThat(config.getInteger(DataSourceConfigKeys.EVENT_PARSER_THREADS)).isEqualTo(threads);
        assertThat(config.getInteger(DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY)).isEqualTo(capacity);
        assertThat(config.getBoolean(DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES)).isEqualTo(filter);

        String prefix = "binlog-reader-" + Math.abs(jobId.hashCode()) + "-";
        List<String> expected = new ArrayList<>();
        if (threads > 1) {
            expected.add("publish");
            for (int i = 0; i < threads; i++) {
                expected.add("convert-" + i);
            }
        }
        await("parser threads for job " + jobId).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(Thread.getAllStackTraces().keySet().stream()
                                .map(Thread::getName)
                                .filter(name -> name.startsWith(prefix))
                                .map(name -> name.substring(prefix.length()))
                                .toList())
                        .containsExactlyInAnyOrderElementsOf(expected));
    }

    private List<Integer> ids(List<String> records) throws Exception {
        List<Integer> result = new ArrayList<>();
        for (String record : records) {
            JsonNode node = MAPPER.readTree(record);
            result.add(node.get("id").asInt());
        }
        return result;
    }

    private void insert(String sql) throws Exception {
        try (Connection conn = rootConnection(database);
                Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private Connection rootConnection(String db) throws Exception {
        String url =
                "jdbc:mysql://"
                        + MYSQL.getHost()
                        + ":"
                        + MYSQL.getMappedPort(MySQLContainer.MYSQL_PORT)
                        + "/"
                        + db;
        return DriverManager.getConnection(url, ROOT_USER, ROOT_PASSWORD);
    }
}
