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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.doris.cdcclient.common.Constants;
import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.job.cdc.request.TaskFailureRequest;
import org.apache.doris.job.cdc.split.SnapshotSplit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies the from-to {@code writeRecords} path for PostgreSQL with the default REPLICA IDENTITY
 * (primary key only): update/delete WAL events carry only the key in their old image, yet must still
 * stream-load the new value for an update and the correct delete sign keyed by the primary key.
 */
@Testcontainers
class PostgresReplicaIdentityDefaultITCase {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final AtomicLong JOB_ID_SEQ = new AtomicLong(550_000);

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:14"))
                    .withCommand("postgres", "-c", "wal_level=logical");

    private String jobId;

    @BeforeEach
    void setUp() throws Exception {
        jobId = String.valueOf(JOB_ID_SEQ.incrementAndGet());
        try (Connection conn = connect();
                Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS t_user");
            // No REPLICA IDENTITY FULL: PostgreSQL defaults to the primary key for the old image.
            st.execute("CREATE TABLE t_user (id INT PRIMARY KEY, name VARCHAR(50))");
            st.execute("INSERT INTO t_user VALUES (1,'alice'), (2,'bob')");
        }
    }

    @AfterEach
    void tearDown() {
        Env.getCurrentEnv().close(jobId);
    }

    @Test
    void updateDeleteWithDefaultIdentityStreamLoadCorrectly() throws Exception {
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness =
                        CdcClientWriteHarness.postgres(
                                jobId,
                                POSTGRES.getHost(),
                                POSTGRES.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT),
                                POSTGRES.getUsername(),
                                POSTGRES.getPassword(),
                                POSTGRES.getDatabaseName(),
                                "public",
                                "t_user",
                                "initial",
                                "doris_target_db",
                                mock)) {

            List<SnapshotSplit> splits = harness.fetchAllSnapshotSplits("t_user");
            harness.writeSnapshot(splits);

            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("UPDATE t_user SET name = 'alice2' WHERE id = 1");
                st.execute("DELETE FROM t_user WHERE id = 2");
            }

            List<String> binlog = harness.writeBinlogUntil(splits, 2, Duration.ofSeconds(90));

            Map<Integer, JsonNode> byId = indexById(binlog);
            assertThat(byId).containsKeys(1, 2);
            // update carries the new value despite the key-only old image
            assertThat(byId.get(1).get("name").asText()).isEqualTo("alice2");
            assertThat(byId.get(1).get(Constants.DORIS_DELETE_SIGN).asInt()).isZero();
            // delete keyed by primary key, marked deleted
            assertThat(byId.get(2).get(Constants.DORIS_DELETE_SIGN).asInt()).isEqualTo(1);
        }
    }

    @Test
    void updateKeepingToastValueFailsInsteadOfWritingPlaceholder() throws Exception {
        try (Connection conn = connect();
                Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS t_toast");
            st.execute("CREATE TABLE t_toast (id INT PRIMARY KEY, name VARCHAR(50), doc JSONB)");
            st.execute("ALTER TABLE t_toast ALTER COLUMN doc SET STORAGE EXTERNAL");
            st.execute(
                    "INSERT INTO t_toast SELECT 1, 'a', jsonb_build_object('k', repeat('x', 10000))");
        }
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness =
                        CdcClientWriteHarness.postgres(
                                jobId,
                                POSTGRES.getHost(),
                                POSTGRES.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT),
                                POSTGRES.getUsername(),
                                POSTGRES.getPassword(),
                                POSTGRES.getDatabaseName(),
                                "public",
                                "t_toast",
                                "initial",
                                "doris_target_db",
                                mock)) {

            List<SnapshotSplit> splits = harness.fetchAllSnapshotSplits("t_toast");
            harness.writeSnapshot(splits);

            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("UPDATE t_toast SET name = 'b' WHERE id = 1");
            }

            assertThatThrownBy(() -> harness.writeBinlogUntil(splits, 1, Duration.ofSeconds(90)))
                    .hasStackTraceContaining(TaskFailureRequest.SOURCE_VALUE_UNAVAILABLE)
                    .hasStackTraceContaining("column 'doc' in table public.t_toast");
        }
    }

    private Map<Integer, JsonNode> indexById(List<String> records) throws Exception {
        Map<Integer, JsonNode> result = new HashMap<>();
        for (String record : records) {
            JsonNode node = MAPPER.readTree(record);
            result.put(node.get("id").asInt(), node);
        }
        return result;
    }

    private Connection connect() throws Exception {
        return DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
