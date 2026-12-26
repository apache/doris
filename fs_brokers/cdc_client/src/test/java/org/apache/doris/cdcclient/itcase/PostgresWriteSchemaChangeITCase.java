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
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Exercises the from-to {@code writeRecords} path's schema-change handling for PostgreSQL: an ADD
 * COLUMN after the snapshot is detected from the WAL, the generated DDL is executed against the
 * (mock) FE, and the row carrying the new column is stream-loaded. This is behavior the TVF path
 * does not cover.
 */
@Testcontainers
class PostgresWriteSchemaChangeITCase {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final AtomicLong JOB_ID_SEQ = new AtomicLong(500_000);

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
            st.execute("CREATE TABLE t_user (id INT PRIMARY KEY, name VARCHAR(50))");
            st.execute("INSERT INTO t_user VALUES (1,'alice'), (2,'bob')");
        }
    }

    @AfterEach
    void tearDown() {
        Env.getCurrentEnv().close(jobId);
    }

    @Test
    void addColumnIsDetectedExecutedAndDataStreamLoaded() throws Exception {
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
            // establish the pre-ALTER schema baseline before changing the table
            harness.enterBinlog(splits);

            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ADD COLUMN age INT, ADD COLUMN scores INT[]");
                st.execute("INSERT INTO t_user (id, name, age, scores) VALUES (3, 'carol', 30, ARRAY[1,NULL,3])");
            }

            List<String> binlog = harness.continueBinlog(1, Duration.ofSeconds(90));

            // the ADD COLUMN DDL was generated and executed against the (mock) FE
            assertThat(harness.loadedRecords()).isNotEmpty();
            assertThat(harness.executedDdls())
                    .anySatisfy(
                            ddl -> {
                                String upper = ddl.toUpperCase();
                                assertThat(upper).contains("ADD COLUMN");
                                assertThat(upper).contains("AGE");
                            });

            // the row carrying the new column was stream-loaded
            assertThat(binlog).isNotEmpty();
            JsonNode row = MAPPER.readTree(binlog.get(binlog.size() - 1));
            assertThat(row.get("id").asInt()).isEqualTo(3);
            assertThat(row.get("age").asInt()).isEqualTo(30);
            assertThat(row.get("scores")).isEqualTo(MAPPER.readTree("[1,null,3]"));
            assertThat(harness.executedDdls()).anyMatch(ddl -> ddl.endsWith("`scores` ARRAY<INT>"));

            String offset = harness.committedOffset();
            String baseline = harness.committedTableSchemas();
            List<String> ddls = harness.executedDdls();
            try (Connection conn = connect(); Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ADD COLUMN extra INT, ADD COLUMN matrix INT[][]");
                // The declared dimension must be checked even if the new row has no array value.
                st.execute("INSERT INTO t_user (id, name) VALUES (4, 'dave')");
            }
            assertThatThrownBy(() -> harness.continueBinlog(1, Duration.ofSeconds(90)))
                    .hasMessageContaining(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED)
                    .hasMessageContaining("matrix");
            assertThat(harness.executedDdls()).isEqualTo(ddls);
            assertThat(harness.committedOffset()).isEqualTo(offset);
            assertThat(harness.committedTableSchemas()).isEqualTo(baseline);
        }
    }

    @Test
    void droppedArrayRequiresAcceptanceBeforeOffsetAdvances() throws Exception {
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
            harness.enterBinlog(splits);
            String offset = harness.committedOffset();
            String baseline = harness.committedTableSchemas();

            // Replay the ADD after the column has already disappeared from pg_attribute.
            try (Connection conn = connect(); Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ADD COLUMN items INT[]");
                st.execute("INSERT INTO t_user (id, name) VALUES (3, 'carol')");
                st.execute("ALTER TABLE t_user DROP COLUMN items");
            }
            harness.rebuildReaderOnNextWrite();
            assertThatThrownBy(() -> harness.continueBinlog(1, Duration.ofSeconds(90)))
                    .hasMessageContaining(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED)
                    .hasMessageContaining("public.t_user.items");
            assertThat(harness.executedDdls()).isEmpty();
            assertThat(harness.committedOffset()).isEqualTo(offset);
            assertThat(harness.committedTableSchemas()).isEqualTo(baseline);

            mock.setSchemaColumns("id", "name", "items");
            harness.acceptUnsupportedSchemaChanges();
            List<String> rows = harness.continueBinlog(1, Duration.ofSeconds(90));
            assertThat(MAPPER.readTree(rows.get(0)).get("id").asInt()).isEqualTo(3);
            assertThat(harness.committedOffset()).isNotEqualTo(offset);
            assertThat(harness.executedDdls()).isEmpty();
        }
    }

    @Test
    void modifyColumnTypeRequiresAcceptanceBeforeCommittingBaseline() throws Exception {
        try (Connection conn = connect();
                Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE t_user ADD COLUMN value_col INT");
            st.execute("UPDATE t_user SET value_col = id");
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
                                "t_user",
                                "initial",
                                "doris_target_db",
                                mock)) {

            List<SnapshotSplit> splits = harness.fetchAllSnapshotSplits("t_user");
            harness.writeSnapshot(splits);
            harness.enterBinlog(splits);
            String tableSchemasBeforeModify = harness.committedTableSchemas();
            String offsetBeforeModify = harness.committedOffset();
            assertThat(tableSchemasBeforeModify).contains("value_col").contains("int4");
            mock.setSchemaColumns("id", "name", "value_col");

            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ALTER COLUMN value_col TYPE BIGINT");
                st.execute(
                        "INSERT INTO t_user (id, name, value_col)"
                                + " VALUES (3, 'carol', 3000000000)");
            }

            // Matching target names do not bypass the first unsupported-change failure.
            assertThatThrownBy(() -> harness.continueBinlog(1, Duration.ofSeconds(90)))
                    .hasMessageContaining(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED);
            assertThat(mock.schemaRequestCount()).isZero();
            assertThat(mock.executedDdls()).isEmpty();
            assertThat(harness.committedOffset()).isEqualTo(offsetBeforeModify);
            assertThat(harness.committedTableSchemas()).isEqualTo(tableSchemasBeforeModify);

            // Acceptance still cannot bypass a missing target column.
            mock.setSchemaColumns("id", "name");
            harness.acceptUnsupportedSchemaChanges();
            assertThatThrownBy(() -> harness.continueBinlog(1, Duration.ofSeconds(90)))
                    .hasMessageContaining(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED)
                    .hasMessageContaining("missing columns [value_col]");
            assertThat(harness.committedOffset()).isEqualTo(offsetBeforeModify);
            assertThat(harness.committedTableSchemas()).isEqualTo(tableSchemasBeforeModify);

            mock.setSchemaColumns("id", "name", "value_col");
            harness.rebuildReaderOnNextWrite();
            List<String> modifiedRecords = harness.continueBinlog(1, Duration.ofSeconds(90));

            assertThat(modifiedRecords).isNotEmpty();
            JsonNode modifiedRow = MAPPER.readTree(modifiedRecords.get(modifiedRecords.size() - 1));
            assertThat(modifiedRow.get("id").asInt()).isEqualTo(3);
            assertThat(modifiedRow.get("value_col").asLong()).isEqualTo(3_000_000_000L);
            assertThat(mock.executedDdls()).isEmpty();

            String tableSchemasAfterModify = harness.committedTableSchemas();
            assertThat(tableSchemasAfterModify)
                    .isNotEqualTo(tableSchemasBeforeModify)
                    .contains("value_col")
                    .contains("int8");

            harness.rebuildReaderOnNextWrite();
            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ADD COLUMN note VARCHAR(50)");
                st.execute(
                        "INSERT INTO t_user (id, name, value_col, note)"
                                + " VALUES (4, 'dave', 4000000000, 'after_reload')");
            }

            List<String> addedRecords = harness.continueBinlog(1, Duration.ofSeconds(90));

            assertThat(mock.executedDdls())
                    .anySatisfy(
                            ddl -> {
                                String upper = ddl.toUpperCase();
                                assertThat(upper).contains("ADD COLUMN");
                                assertThat(upper).contains("NOTE");
                            });
            assertThat(addedRecords).isNotEmpty();
            JsonNode addedRow = MAPPER.readTree(addedRecords.get(addedRecords.size() - 1));
            assertThat(addedRow.get("id").asInt()).isEqualTo(4);
            assertThat(addedRow.get("value_col").asLong()).isEqualTo(4_000_000_000L);
            assertThat(addedRow.get("note").asText()).isEqualTo("after_reload");
        }
    }

    @Test
    void schemaSerializationFailureDoesNotCommitOffset() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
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
            harness.enterBinlog(splits);
            String committedOffsetBeforeSchemaChange = harness.committedOffset();

            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ADD COLUMN age INT");
                st.execute("INSERT INTO t_user (id, name, age) VALUES (3, 'carol', 30)");
            }

            mock.blockNextDdlResponse();
            Future<List<String>> write =
                    executor.submit(() -> harness.continueBinlog(1, Duration.ofSeconds(90)));
            assertThat(mock.awaitBlockedDdlRequest(Duration.ofSeconds(30))).isTrue();
            harness.injectUnserializableTableSchema();
            mock.releaseBlockedDdlResponse();

            assertThatThrownBy(() -> write.get(90, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThat(harness.executedDdls())
                    .anySatisfy(ddl -> assertThat(ddl.toUpperCase()).contains("ADD COLUMN"));
            assertThat(harness.committedOffset()).isEqualTo(committedOffsetBeforeSchemaChange);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void partialDdlFailureRetriesWithMessageAndSchemaIdempotencyBeforeCommit() throws Exception {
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
            harness.enterBinlog(splits);
            String committedOffsetBeforeSchemaChange = harness.committedOffset();
            mock.enablePartialDdlRetryScenario();

            try (Connection conn = connect();
                    Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE t_user ADD COLUMN age INT");
                st.execute("ALTER TABLE t_user ADD COLUMN city VARCHAR(50)");
                st.execute(
                        "INSERT INTO t_user (id, name, age, city)"
                                + " VALUES (3, 'carol', 30, 'beijing')");
            }

            assertThatThrownBy(() -> harness.continueBinlog(1, Duration.ofSeconds(90)))
                    .hasMessageContaining("injected second DDL failure")
                    .satisfies(error -> assertThat(error.getMessage())
                            .doesNotContain(TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED));
            assertThat(harness.committedOffset()).isEqualTo(committedOffsetBeforeSchemaChange);
            assertThat(mock.executedDdls()).hasSize(2);

            harness.rebuildReaderOnNextWrite();
            List<String> retriedRecords =
                    harness.continueBinlog(1, Duration.ofSeconds(90));

            assertThat(mock.executedDdls()).hasSize(4);
            // The first schema query rejects the genuinely failed second DDL. On retry, the first
            // DDL uses the known error text and the second uses Doris schema verification.
            assertThat(mock.schemaRequestCount()).isEqualTo(2);
            assertThat(retriedRecords).isNotEmpty();
            JsonNode row = MAPPER.readTree(retriedRecords.get(retriedRecords.size() - 1));
            assertThat(row.get("age").asInt()).isEqualTo(30);
            assertThat(row.get("city").asText()).isEqualTo("beijing");
            assertThat(harness.committedOffset()).isNotEqualTo(committedOffsetBeforeSchemaChange);
            JsonNode commit = MAPPER.readTree(harness.committedOffset());
            String tableSchemas = commit.get("tableSchemas").asText();
            assertThat(tableSchemas).contains("age").contains("city");
        }
    }

    private Connection connect() throws Exception {
        return DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
