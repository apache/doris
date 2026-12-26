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
import org.apache.doris.cdcclient.source.reader.mysql.MySqlSourceReader;
import org.apache.doris.cdcclient.source.reader.mysql.debezium.MySqlParallelEventProcessor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import io.debezium.relational.StructGenerator;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.BinlogSplitReader;
import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MySQLContainer;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

class MySqlParallelReconnectITCase {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int ROW_COUNT = 500;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(120)
    void reconnectWhilePublishQueueIsFull(boolean gtid) throws Exception {
        try (MySQLContainer<?> mysql = mysqlContainer(gtid)) {
            mysql.start();
            BinaryLogClient client = new BinaryLogClient(
                    mysql.getHost(), mysql.getMappedPort(3306), "root", mysql.getPassword());
            try (Connection connection = DriverManager.getConnection(mysql.getJdbcUrl(), "root", mysql.getPassword());
                    Statement statement = connection.createStatement()) {
                prepareTable(statement, ROW_COUNT);
                try (ResultSet status = statement.executeQuery("SHOW MASTER STATUS")) {
                    assertThat(status.next()).isTrue();
                    if (gtid) {
                        String executed = status.getString("Executed_Gtid_Set");
                        assertThat(executed).isNotBlank();
                        client.setGtidSet(executed);
                    } else {
                        client.setBinlogFilename(status.getString("File"));
                        client.setBinlogPosition(status.getLong("Position"));
                    }
                }
                verifyReplay(client, statement);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(120)
    void reconnectThroughBinlogSplitReader(boolean gtid) throws Exception {
        String jobId = gtid ? "971001" : "971002";
        int rows = 10_000;
        try (MySQLContainer<?> mysql = mysqlContainer(gtid)) {
            mysql.start();
            try (Connection connection = DriverManager.getConnection(mysql.getJdbcUrl(), "root", mysql.getPassword());
                    Statement statement = connection.createStatement();
                    MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = CdcClientWriteHarness.mysql(
                            jobId, mysql.getHost(), mysql.getMappedPort(3306), "root", mysql.getPassword(),
                            mysql.getDatabaseName(), "t", "latest", "doris_target_db", mock)
                            .withBinlogOptions(4, 2, true)) {
                prepareTable(statement, rows);
                harness.enterBinlogFromStartupMode();
                StatefulTaskContext task = liveTask(jobId);
                BinaryLogClient client = task.getBinaryLogClient();
                long connectionId = client.getConnectionId();
                assertThat(client.isConnected()).isTrue();
                assertThat(client.getGtidSet() != null).isEqualTo(gtid);
                AtomicInteger firstConnectionRows = new AtomicInteger();
                client.registerEventListener(event -> {
                    if (client.getConnectionId() == connectionId
                            && event.getData() instanceof UpdateRowsEventData update) {
                        firstConnectionRows.addAndGet(update.getRows().size());
                    }
                });

                // Leave the live split between tasks. The publisher fills the real Debezium
                // queue and the two pending events then block the socket listener mid-transaction.
                statement.execute("UPDATE t SET v=id ORDER BY id");
                var queue = task.getQueue();
                await("full source queue").atMost(15, TimeUnit.SECONDS).until(() -> {
                    synchronized (queue) {
                        int queuedRows = queue.totalCapacity() - queue.remainingCapacity();
                        return firstConnectionRows.get() > queuedRows && (queue.remainingCapacity() == 0
                                || (queue.maxQueueSizeInBytes() > 0
                                        && queue.currentQueueSizeInBytes() >= queue.maxQueueSizeInBytes()));
                    }
                });
                // The initial 60s check can miss the stall, letting the idle-reader reaper
                // win before the second check. Wake only this client's timer to re-arm it.
                client.setKeepAliveInterval(2 * client.getHeartbeatInterval());
                String keepAlive = "blc-keepalive-" + mysql.getHost() + ":" + mysql.getMappedPort(3306);
                Thread.getAllStackTraces().keySet().stream()
                        .filter(thread -> thread.getName().equals(keepAlive))
                        .findFirst().orElseThrow().interrupt();
                await("keepalive disconnect").atMost(25, TimeUnit.SECONDS).until(() -> !client.isConnected());

                // A replay can satisfy a row count before the transaction has committed.
                await("committed offset caught up").pollInSameThread().atMost(30, TimeUnit.SECONDS).until(() -> {
                    harness.continueBinlog(1, Duration.ofSeconds(5));
                    return harness.sourceLogLagBytes() == 0;
                });
                await("same reader reconnected").atMost(15, TimeUnit.SECONDS)
                        .until(() -> client.isConnected() && client.getConnectionId() != connectionId);
                assertThat(liveTask(jobId)).isSameAs(task);
                assertThat(firstConnectionRows.get()).isBetween(1, rows - 1);

                // Only the prefix submitted on the old connection may be replayed.
                List<String> records = harness.loadedRecords();
                int prefix = records.size() - rows;
                assertThat(prefix).isIn(0, firstConnectionRows.get());
                for (int i = 0; i < records.size(); i++) {
                    int expectedId = i < prefix ? i + 1 : i - prefix + 1;
                    JsonNode row = MAPPER.readTree(records.get(i));
                    assertThat(row.get("id").asInt()).as("row %s", i).isEqualTo(expectedId);
                    assertThat(row.get("v").asInt()).isEqualTo(expectedId);
                }

                statement.execute("UPDATE t SET v=-1 WHERE id=1");
                assertSingleUpdate(harness.continueBinlog(1, Duration.ofSeconds(15)), -1);
                assertThat(harness.sourceLogLagBytes()).isZero();

                // A fresh reader must start from the submitted offset, including writes made
                // while the next task was not yet running.
                statement.execute("UPDATE t SET v=-2 WHERE id=1");
                harness.rebuildReaderOnNextWrite();
                assertSingleUpdate(harness.continueBinlog(1, Duration.ofSeconds(15)), -2);
                assertThat(liveTask(jobId)).isNotSameAs(task);
                assertThat(harness.sourceLogLagBytes()).isZero();
            }
        }
    }

    private static StatefulTaskContext liveTask(String jobId) throws Exception {
        MySqlSourceReader reader = (MySqlSourceReader) Env.getCurrentEnv().getReaderIfPresent(jobId);
        Field context = BinlogSplitReader.class.getDeclaredField("statefulTaskContext");
        context.setAccessible(true);
        return (StatefulTaskContext) context.get(reader.getBinlogReader());
    }

    private static void assertSingleUpdate(List<String> records, int expectedValue) throws Exception {
        assertThat(records).hasSize(1);
        JsonNode row = MAPPER.readTree(records.get(0));
        assertThat(row.get("id").asInt()).isEqualTo(1);
        assertThat(row.get("v").asInt()).isEqualTo(expectedValue);
    }

    private static MySQLContainer<?> mysqlContainer(boolean gtid) {
        return new MySQLContainer<>("mysql:8.0")
                .withPassword("123456")
                .withCommand("--gtid-mode=" + (gtid ? "ON" : "OFF"), "--enforce-gtid-consistency=ON");
    }

    private static void prepareTable(Statement statement, int rows) throws Exception {
        // Force several multi-row events in one transaction with full row images.
        statement.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, pad VARCHAR(128))");
        statement.execute("INSERT INTO t VALUES " + IntStream.rangeClosed(1, rows)
                .mapToObj(id -> "(" + id + ",0,REPEAT('x',128))")
                .collect(Collectors.joining(",")));
    }

    private void verifyReplay(BinaryLogClient client, Statement statement) throws Exception {
        client.setHeartbeatInterval(100);
        client.setKeepAliveInterval(1000);
        AtomicInteger connections = new AtomicInteger();
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient connected) {
                connections.incrementAndGet();
            }
        });

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("v", Schema.INT32_SCHEMA)
                .build();
        StructGenerator convert = row -> new Struct(schema).put("id", row[0]).put("v", row[1]);
        TableSchema table = new TableSchema(new TableId("test", null, "t"), schema, convert, null, schema, convert);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch fourthEvent = new CountDownLatch(4);
        Map<Integer, Integer> values = new ConcurrentHashMap<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (var processor = new MySqlParallelEventProcessor(4, 2,
                data -> data instanceof UpdateRowsEventData ? table : null, wrapper -> {
                    if (wrapper.getEvent().getData() instanceof UpdateRowsEventData update) {
                        try {
                            if (release.getCount() > 0) {
                                assertThat(update.getRows()).hasSizeGreaterThan(1);
                                release.await();
                            }
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                        for (int i = 0; i < update.getRows().size(); i++) {
                            Struct row = wrapper.getConvertedRow(i).newValue();
                            values.put(row.getInt32("id"), row.getInt32("v"));
                        }
                    }
                }, failure::set)) {
            processor.start();
            client.registerEventListener(event -> {
                if (event.getData() instanceof UpdateRowsEventData) {
                    fourthEvent.countDown();
                }
                processor.submitEvent(event);
            });
            try {
                client.connect(5000);
                statement.execute("UPDATE t SET v=id");
                // One event in the publisher, two queued, and the fourth stuck in submitEvent.
                assertThat(fourthEvent.await(10, TimeUnit.SECONDS)).isTrue();
                assertThat(processor.getPublishQueueSize()).isEqualTo(2);
                await("keepalive disconnect").atMost(10, TimeUnit.SECONDS).until(() -> !client.isConnected());
                release.countDown();
                await("keepalive reconnect").atMost(15, TimeUnit.SECONDS).until(() -> connections.get() >= 2);

                // A transaction prefix can replay. Verify every key before sending the next write.
                await("last row of the replay").atMost(15, TimeUnit.SECONDS)
                        .until(() -> values.containsKey(ROW_COUNT) || failure.get() != null);
                assertThat(failure.get()).isNull();
                assertThat(values).hasSize(ROW_COUNT);
                for (int id = 1; id <= ROW_COUNT; id++) {
                    assertThat(values.get(id)).as("id=%s", id).isEqualTo(id);
                }

                statement.execute("UPDATE t SET v=-1 WHERE id=1");
                await("next transaction").atMost(15, TimeUnit.SECONDS)
                        .until(() -> values.get(1) == -1 || failure.get() != null);
                assertThat(failure.get()).isNull();
            } finally {
                release.countDown();
                client.disconnect();
            }
        }
    }
}
