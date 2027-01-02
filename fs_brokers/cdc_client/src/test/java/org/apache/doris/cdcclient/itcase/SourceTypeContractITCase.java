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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.source.deserialize.DeserializeResult;
import org.apache.doris.cdcclient.source.deserialize.SourceRecordDeserializer;
import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.reader.AbstractCdcSourceReader;
import org.apache.doris.cdcclient.utils.CdcTypeMapper;
import org.apache.doris.cdcclient.utils.SchemaChangeHelper;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** Opt-in Reader contracts. Unique source tables and replication resources are retained. */
@EnabledIfSystemProperty(named = "contract.output", matches = ".+")
@Timeout(value = 180, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SourceTypeContractITCase {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(
                            com.fasterxml.jackson.databind.DeserializationFeature
                                    .USE_BIG_DECIMAL_FOR_FLOATS);

    static {
        MAPPER.getFactory()
                .setStreamReadConstraints(
                        com.fasterxml.jackson.core.StreamReadConstraints.builder()
                                .maxNumberLength(10000)
                                .build());
    }

    private static final AtomicLong IDS = new AtomicLong(System.currentTimeMillis());
    private static final String MYSQL_COLUMNS =
            "id INT NOT NULL, pk2 INT NOT NULL, j JSON, med MEDIUMINT UNSIGNED,"
                    + " big BIGINT UNSIGNED, b BOOL, tiny TINYINT(1), d38 DECIMAL(38,6),"
                    + " d65 DECIMAL(65,6), c85 CHAR(85), c86 CHAR(86), v21844 VARCHAR(21844),"
                    + " v21845 VARCHAR(21845), bin VARBINARY(8), dt0 DATETIME(0),"
                    + " dt3 DATETIME(3), dt6 DATETIME(6), PRIMARY KEY(pk2,id)";
    private static final String MYSQL_VALUES =
            "1,2,'{\"n\":9007199254740993,\"a\":[1,null]}',16777215,"
                    + "18446744073709551615,1,1,12345678901234567890123456789012.123456,"
                    + "12345678901234567890123456789012345678901234567890123456789.123456,"
                    + "'x','y',NULL,NULL,X'00FF80','2026-11-30 12:34:56',"
                    + "'2026-11-30 12:34:56.123','2026-11-30 12:34:56.123456'";

    @Test
    void mysqlSnapshotAndAlter() throws Exception {
        String name = "mysql_scalar";
        String database = "contract_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        try (Connection connection = mysqlConnection("contract.mysql", "");
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database + " CHARACTER SET utf8mb4");
            statement.execute("USE " + database);
            // Keep both length boundaries below MySQL's per-table row-size budget.
            statement.execute(
                    "CREATE TABLE t ("
                            + MYSQL_COLUMNS.replace(
                                    "v21844 VARCHAR(21844), v21845 VARCHAR(21845)",
                                    "v21844 VARCHAR(21844) CHARACTER SET latin1,"
                                            + " v21845 VARCHAR(21845) CHARACTER SET latin1")
                            + ")");
            statement.execute("INSERT INTO t VALUES (" + MYSQL_VALUES + ")");
            evidence.set("before", metadata(connection, database, null, "t"));
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness =
                            mysqlHarness("contract.mysql", jobId, database, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                evidence.set("snapshotRows", MAPPER.valueToTree(harness.loadedRecords()));
                harness.enterBinlog(splits);
                statement.execute(
                        "ALTER TABLE t ADD COLUMN added JSON COMMENT 'json after snapshot'");
                statement.execute(
                        "INSERT INTO t SELECT"
                            + " 2,pk2,j,med,big,b,tiny,d38,d65,c85,c86,v21844,v21845,bin,dt0,dt3,dt6,'[1,true,null]'"
                            + " FROM t WHERE id=1");
                var rows = harness.continueBinlog(1, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(rows));
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                evidence.put("history", harness.committedTableSchemas());
                save(name, evidence);
                assertThat(rows).hasSize(1);
                assertThat(harness.loadedRecords()).hasSize(2);
                JsonNode snapshot = MAPPER.readTree(harness.loadedRecords().get(0));
                assertThat(snapshot.get("id").asInt()).isEqualTo(1);
                JsonNode row = MAPPER.readTree(rows.get(0));
                assertThat(row.get("med").asLong()).isEqualTo(16777215);
                assertThat(row.get("big").asText()).isEqualTo("18446744073709551615");
                assertThat(row.get("bin").asText()).isEqualTo("AP+A");
                assertThat(snapshot.get("med")).isEqualTo(row.get("med"));
                assertThat(snapshot.get("big")).isEqualTo(row.get("big"));
                assertThat(snapshot.get("dt6")).isEqualTo(row.get("dt6"));
                assertThat(MAPPER.readTree(row.get("added").asText()))
                        .isEqualTo(MAPPER.readTree("[1,true,null]"));
                assertThat(row.get("dt6").asText()).isEqualTo("2026-11-30 12:34:56.123456");
                assertThat(evidence.path("before").path("primaryKeys").get(0).asText())
                        .isEqualTo("pk2");
            }
        } finally {
            save(name, evidence);
        }
    }

    @Test
    void mysqlVectorSnapshotAndAlter() throws Exception {
        assumeTrue(System.getProperty("contract.vector.port") != null, "VECTOR instance required");
        String database = "contract_vector_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        try (Connection connection = mysqlConnection("contract.vector", "");
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
            statement.execute("USE " + database);
            statement.execute("CREATE TABLE t (id INT PRIMARY KEY, v VECTOR(4), tail VARCHAR(8))");
            statement.execute("INSERT INTO t VALUES (1,TO_VECTOR('[1.25,-2.5,0,4]'),'tail')");
            evidence.set("before", metadata(connection, database, null, "t"));
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness =
                            mysqlHarness("contract.vector", jobId, database, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                evidence.set("snapshotRows", MAPPER.valueToTree(harness.loadedRecords()));
                harness.enterBinlog(splits);
                statement.execute("ALTER TABLE t ADD COLUMN v2 VECTOR(4)");
                statement.execute(
                        "INSERT INTO t VALUES (2,TO_VECTOR('[5,6.25,-7,8]'),'tail',"
                                + "TO_VECTOR('[9,10,11,12]'))");
                var rows = harness.continueBinlog(1, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(rows));
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                evidence.put("history", harness.committedTableSchemas());
                evidence.set("after", metadata(connection, database, null, "t"));
                save("vector", evidence);
                assertThat(rows).hasSize(1);
                assertThat(MAPPER.readTree(rows.get(0)).get("v2"))
                        .isEqualTo(MAPPER.readTree("[9.0,10.0,11.0,12.0]"));
            }
        } finally {
            save("vector", evidence);
        }
    }

    @Test
    void postgresScalarMetadataSnapshotAndAlter() throws Exception {
        String schema = "contract_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        try (Connection connection = pgConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("SET search_path TO " + schema);
            statement.execute(
                    "CREATE TABLE t (id INT NOT NULL, pk2 INT NOT NULL, u UUID, j JSONB,"
                            + " n NUMERIC(38,6), hi NUMERIC(65,6), ts TIMESTAMP, t0 TIMESTAMP(0),"
                            + " t3 TIMESTAMP(3), t6 TIMESTAMP(6), PRIMARY KEY(pk2,id))");
            statement.execute(
                    "INSERT INTO t VALUES (1,2,'123e4567-e89b-12d3-a456-426614174000',"
                            + "'{\"n\":9007199254740993,\"a\":[1,null]}',"
                            + "12345678901234567890123456789012.123456,"
                            + "12345678901234567890123456789012345678901234567890123456789.123456,"
                            + "'2026-11-30 12:34:56.123456','2026-11-30 12:34:56',"
                            + "'2026-11-30 12:34:56.123','2026-11-30 12:34:56.123456')");
            evidence.set("before", metadata(connection, null, schema, "t"));
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(jobId, schema, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                evidence.set("snapshotRows", MAPPER.valueToTree(harness.loadedRecords()));
                harness.enterBinlog(splits);
                statement.execute("ALTER TABLE t ADD COLUMN added JSONB");
                statement.execute(
                        "INSERT INTO t SELECT 2,pk2,u,j,n,hi,ts,t0,t3,t6,'[1,true,null]'"
                                + " FROM t WHERE id=1");
                var rows = harness.continueBinlog(1, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(rows));
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                evidence.put("history", harness.committedTableSchemas());
                evidence.set("after", metadata(connection, null, schema, "t"));
                save("pg_scalar", evidence);
                assertThat(rows).hasSize(1);
                JsonNode row = MAPPER.readTree(rows.get(0));
                assertThat(row.get("u").asText()).isEqualTo("123e4567-e89b-12d3-a456-426614174000");
                assertThat(row.get("n").asText())
                        .isEqualTo("12345678901234567890123456789012.123456");
                assertThat(row.get("t6").asText()).isEqualTo("2026-11-30 12:34:56.123456");
                assertThat(evidence.path("before").path("primaryKeys").get(0).asText())
                        .isEqualTo("pk2");
            }
        } finally {
            save("pg_scalar", evidence);
        }
    }

    @Test
    void postgresUnboundedNumericPreservesValue() throws Exception {
        String schema = "contract_numeric_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        try (Connection connection = pgConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("SET search_path TO " + schema);
            statement.execute("CREATE TABLE t (id INT, k NUMERIC, n NUMERIC, tiny NUMERIC,"
                    + " PRIMARY KEY (id,k))");
            statement.execute("INSERT INTO t VALUES (1,1.20,1.234567890123,0.00000010)");
            evidence.set("before", metadata(connection, null, schema, "t"));
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(jobId, schema, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                evidence.set("snapshotRows", MAPPER.valueToTree(harness.loadedRecords()));
                harness.enterBinlog(splits);
                statement.execute(
                        "INSERT INTO t VALUES"
                                + " (2,2.30,123456789012345678901234567890123456789.123456789,-0.00000010)");
                var rows = harness.continueBinlog(1, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(rows));
                save("pg_numeric", evidence);
                JsonNode snapshot = MAPPER.readTree(harness.loadedRecords().get(0));
                JsonNode incremental = MAPPER.readTree(rows.get(0));
                assertThat(snapshot.get("n").textValue()).isEqualTo("1.234567890123");
                assertThat(incremental.get("n").textValue())
                        .isEqualTo("123456789012345678901234567890123456789.123456789");
                assertThat(snapshot.get("tiny").textValue()).isEqualTo("0.0000001");
                assertThat(incremental.get("tiny").textValue()).isEqualTo("-0.0000001");
                assertThat(snapshot.get("k").textValue()).isEqualTo("1.2");
                assertThat(incremental.get("k").textValue()).isEqualTo("2.3");
                statement.execute("UPDATE t SET n = 1.200 WHERE id = 1");
                statement.execute("DELETE FROM t WHERE id = 1");
                var changes = harness.continueBinlog(2, Duration.ofSeconds(60));
                assertThat(changes).hasSize(2);
                for (String change : changes) {
                    assertThat(MAPPER.readTree(change).get("k").textValue()).isEqualTo("1.2");
                }
            }
        } finally {
            save("pg_numeric", evidence);
        }
    }

    @Test
    void postgresEmptyTableProducesNoSnapshotRows() throws Exception {
        String schema = "contract_empty_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        try (Connection connection = pgConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute(
                    "CREATE TABLE "
                            + schema
                            + ".t (id INT PRIMARY KEY, a INT[], u UUID[], j JSONB[], n NUMERIC[])");
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(jobId, schema, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                assertThat(harness.loadedRecords()).isEmpty();
            }
        }
    }

    @Test
    void mysqlDecimalAndCharacterBoundaries() throws Exception {
        String database = "contract_boundary_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        SoftAssertions checks = new SoftAssertions();
        try (Connection connection = mysqlConnection("contract.mysql", "");
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database + " CHARACTER SET utf8mb4");
            statement.execute("USE " + database);
            statement.execute(
                    "CREATE TABLE t (id INT PRIMARY KEY,d37 DECIMAL(37,6),"
                            + "d38 DECIMAL(38,6),d65 DECIMAL(65,6),u37 DECIMAL(37,6) UNSIGNED,"
                            + "u38 DECIMAL(38,6) UNSIGNED,u65 DECIMAL(65,6) UNSIGNED,"
                            + "c85 CHAR(85),c86 CHAR(86),v44 VARCHAR(21844) CHARACTER SET latin1,"
                            + "v45 VARCHAR(21845) CHARACTER SET latin1)");
            String max37 = "9".repeat(31) + ".999999";
            String max38 = "9".repeat(32) + ".999999";
            String max65 = "9".repeat(59) + ".999999";
            statement.execute(
                    "INSERT INTO t VALUES (1,0,0,0,0,0,0,'','','',''),"
                            + "(2,"
                            + max37
                            + ","
                            + max38
                            + ","
                            + max65
                            + ","
                            + max37
                            + ","
                            + max38
                            + ","
                            + max65
                            + ",NULL,NULL,NULL,NULL),"
                            + "(3,-"
                            + max37
                            + ",-"
                            + max38
                            + ",-"
                            + max65
                            + ",NULL,NULL,NULL,NULL,NULL,NULL,NULL),"
                            + "(4,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),"
                            + "(5,NULL,NULL,NULL,NULL,NULL,NULL,REPEAT('中',85),REPEAT('中',86),NULL,NULL),"
                            + "(6,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,REPEAT('x',21844),NULL),"
                            + "(7,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,REPEAT('y',21845))");
            evidence.set("metadataBefore", metadata(connection, database, null, "t"));
            String sourceSql =
                    "SELECT id,CAST(d37 AS CHAR) d37,CAST(d38 AS CHAR) d38,"
                            + "CAST(d65 AS CHAR) d65,CAST(u37 AS CHAR) u37,CAST(u38 AS CHAR) u38,"
                            + "CAST(u65 AS CHAR) u65 FROM t ORDER BY id";
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness =
                            mysqlHarness("contract.mysql", jobId, database, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                List<String> snapshot = List.copyOf(harness.loadedRecords());
                evidence.set("snapshotRows", MAPPER.valueToTree(snapshot));
                evidence.set("sourceSnapshot", sourceRows(statement, sourceSql));
                harness.enterBinlog(splits);
                statement.execute(
                        "ALTER TABLE t ADD COLUMN u_added DECIMAL(38,6) UNSIGNED,"
                                + "ADD COLUMN s_added DECIMAL(39,6)");
                statement.execute(
                        "INSERT INTO t SELECT id+100,d37,d38,d65,u37,u38,u65,c85,c86,"
                                + "v44,v45,"
                                + max38
                                + ","
                                + "9".repeat(33)
                                + ".999999 FROM t WHERE id<100");
                List<String> incremental = harness.continueBinlog(7, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(incremental));
                evidence.set(
                        "sourceIncremental",
                        sourceRows(
                                statement,
                                sourceSql
                                        .replace(
                                                "u65 FROM",
                                                "u65,CAST(u_added AS CHAR) u_added,CAST(s_added AS"
                                                        + " CHAR) s_added FROM")
                                        .replace("FROM t ORDER", "FROM t WHERE id>100 ORDER")));
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                evidence.put("history", harness.committedTableSchemas());
                evidence.set("metadataAfter", metadata(connection, database, null, "t"));
                ObjectNode runtimeTypes = evidence.putObject("runtimeTypesFromActualHistory");
                AbstractCdcSourceReader reader =
                        (AbstractCdcSourceReader) Env.getCurrentEnv().getReaderIfPresent(jobId);
                reader.getTableSchemas()
                        .values()
                        .forEach(
                                change ->
                                        change.getTable()
                                                .columns()
                                                .forEach(
                                                        column ->
                                                                runtimeTypes.put(
                                                                        column.name(),
                                                                        CdcTypeMapper.forSource(
                                                                                        DataSource
                                                                                                .MYSQL)
                                                                                .map(
                                                                                        SchemaChangeHelper
                                                                                                .sourceColumn(
                                                                                                        DataSource
                                                                                                                .MYSQL,
                                                                                                        column),
                                                                                        false))));
                checks.assertThat(runtimeTypes.path("u37").asText()).isEqualTo("DECIMAL(38,6)");
                checks.assertThat(runtimeTypes.path("u38").asText()).isEqualTo("STRING");
                checks.assertThat(runtimeTypes.path("u65").asText()).isEqualTo("STRING");
                save("mysql_boundaries", evidence);
                checkNumericRows(checks, snapshot, evidence.path("sourceSnapshot"), "snapshot");
                checkNumericRows(
                        checks, incremental, evidence.path("sourceIncremental"), "incremental");
                for (String stage : List.of("snapshot", "incremental")) {
                    List<String> rows = stage.equals("snapshot") ? snapshot : incremental;
                    Map<Integer, JsonNode> indexed = indexRows(rows);
                    int offset = stage.equals("snapshot") ? 0 : 100;
                    checks.assertThat(indexed.get(5 + offset).get("c85").asText())
                            .isEqualTo("中".repeat(85));
                    checks.assertThat(indexed.get(5 + offset).get("c86").asText())
                            .isEqualTo("中".repeat(86));
                    checks.assertThat(indexed.get(6 + offset).get("v44").asText())
                            .isEqualTo("x".repeat(21844));
                    checks.assertThat(indexed.get(7 + offset).get("v45").asText())
                            .isEqualTo("y".repeat(21845));
                }
                checks.assertAll();
            }
        } finally {
            save("mysql_boundaries", evidence);
        }
    }

    @Test
    void postgresNumericBoundarySnapshotAndIncremental() throws Exception {
        String schema = "contract_numeric_boundaries_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        SoftAssertions checks = new SoftAssertions();
        try (Connection connection = pgConnection();
                Statement statement = connection.createStatement()) {
            assumeTrue(connection.getMetaData().getDatabaseMajorVersion() >= 15, "PG15+ required");
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("SET search_path TO " + schema);
            statement.execute(
                    "CREATE TABLE t (id INT PRIMARY KEY,n NUMERIC,d38 NUMERIC(38,6),d39"
                            + " NUMERIC(39,6),d65 NUMERIC(65,6),scale_over NUMERIC(2,10),neg"
                            + " NUMERIC(4,-2))");
            String max38 = "9".repeat(32) + ".999999";
            String max39 = "9".repeat(33) + ".999999";
            String max65 = "9".repeat(59) + ".999999";
            statement.execute(
                    "INSERT INTO t VALUES (1,0,0,0,0,0,0),"
                            + "(2,"
                            + "9".repeat(200)
                            + ".123456789,"
                            + max38
                            + ","
                            + max39
                            + ","
                            + max65
                            + ",0.0000000099,12350),"
                            + "(3,-0.0000000000000000000000000001,-"
                            + max38
                            + ",-"
                            + max39
                            + ",-"
                            + max65
                            + ",-0.0000000099,-12350),"
                            + "(4,NULL,NULL,NULL,NULL,NULL,NULL),"
                            + "(5,1.234567890123,NULL,NULL,NULL,NULL,149),"
                            + "(6,-1.234567890123,NULL,NULL,NULL,NULL,150),"
                            + "(7,1,NULL,NULL,NULL,NULL,151),(8,-1,NULL,NULL,NULL,NULL,-149),"
                            + "(9,0,NULL,NULL,NULL,NULL,-150),(10,0,NULL,NULL,NULL,NULL,-151)");
            String query =
                    "SELECT id,n::text n,d38::text d38,d39::text d39,d65::text d65,"
                            + "scale_over::text scale_over,neg::text neg FROM t ORDER BY id";
            evidence.set("metadataBefore", metadata(connection, null, schema, "t"));
            evidence.set("sourceSnapshot", sourceRows(statement, query));
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(jobId, schema, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                List<String> snapshot = List.copyOf(harness.loadedRecords());
                evidence.set("snapshotRows", MAPPER.valueToTree(snapshot));
                harness.enterBinlog(splits);
                statement.execute(
                        "ALTER TABLE t ADD COLUMN neg_added NUMERIC(4,-2),"
                                + "ADD COLUMN scale_over_added NUMERIC(2,10)");
                statement.execute(
                        "INSERT INTO t SELECT id+100,n,d38,d39,d65,scale_over,neg,neg,scale_over"
                                + " FROM t WHERE id<100");
                List<String> incremental = harness.continueBinlog(10, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(incremental));
                evidence.set(
                        "sourceIncremental",
                        sourceRows(
                                statement,
                                query.replace(
                                                "neg::text neg FROM",
                                                "neg::text neg,neg_added::text"
                                                        + " neg_added,scale_over_added::text"
                                                        + " scale_over_added FROM")
                                        .replace("FROM t ORDER", "FROM t WHERE id>100 ORDER")));
                evidence.set("metadataAfter", metadata(connection, null, schema, "t"));
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                evidence.put("history", harness.committedTableSchemas());
                save("pg_numeric_boundaries", evidence);
                // Numeric comparisons alone also accept exponent notation in STRING targets.
                checks.assertThat(snapshot).anyMatch(row -> row.contains("\"scale_over\":0.0000000099"));
                checks.assertThat(incremental)
                        .anyMatch(row -> row.contains("\"scale_over\":-0.0000000099")
                                && row.contains("\"scale_over_added\":-0.0000000099"));
                checkNumericRows(checks, snapshot, evidence.path("sourceSnapshot"), "snapshot");
                checkNumericRows(
                        checks, incremental, evidence.path("sourceIncremental"), "incremental");
                statement.execute(
                        "INSERT INTO t(id,n) VALUES"
                                + " (201,'NaN'),(202,'Infinity'),(203,'-Infinity')");
                evidence.set(
                        "sourceSpecialIncremental",
                        sourceRows(
                                statement, "SELECT id,n::text n FROM t WHERE id>200 ORDER BY id"));
                save("pg_numeric_boundaries", evidence);
                List<String> special = harness.continueBinlog(3, Duration.ofSeconds(60));
                evidence.set("specialIncrementalRows", MAPPER.valueToTree(special));
                checkNumericRows(
                        checks, special, evidence.path("sourceSpecialIncremental"), "special");
                save("pg_numeric_boundaries", evidence);
                checks.assertAll();
            }
        } finally {
            save("pg_numeric_boundaries", evidence);
        }
    }

    @Test
    void postgresOneDimensionalArrayBoundaries() throws Exception {
        String schema = "contract_array_boundaries_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        ObjectNode evidence = MAPPER.createObjectNode();
        SoftAssertions checks = new SoftAssertions();
        try (Connection connection = pgConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("SET search_path TO " + schema);
            statement.execute(
                    "CREATE TABLE t (id INT PRIMARY KEY,a INT[],u UUID[],j JSONB[],n NUMERIC[])");
            statement.execute(
                    "INSERT INTO t VALUES (1,ARRAY[]::int[],ARRAY[]::uuid[],"
                        + "ARRAY[]::jsonb[],ARRAY[]::numeric[]),(2,NULL,NULL,NULL,NULL),"
                        + "(3,ARRAY[NULL,NULL]::int[],ARRAY[NULL,NULL]::uuid[],"
                        + "ARRAY[NULL,NULL]::jsonb[],ARRAY[NULL,NULL]::numeric[]),"
                        + "(4,ARRAY[1,NULL,-3],ARRAY['123e4567-e89b-12d3-a456-426614174000'::uuid,NULL],"
                        + "ARRAY['{\"a\":1}'::jsonb,'null'::jsonb,NULL],"
                        + "ARRAY[0,-1.234567890123,123456789012345678901234567890123456789.123456789,NULL]::numeric[])");
            evidence.set("metadataBefore", metadata(connection, null, schema, "t"));
            String query =
                    "SELECT id,to_json(a)::text a,to_json(u)::text u,to_json(j)::text j,"
                            + "to_json(n)::text n FROM t ORDER BY id";
            evidence.set("sourceSnapshot", sourceRows(statement, query));
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(jobId, schema, "t", mock)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                harness.writeSnapshot(splits);
                List<String> snapshot = List.copyOf(harness.loadedRecords());
                evidence.set("snapshotRows", MAPPER.valueToTree(snapshot));
                harness.enterBinlog(splits);
                statement.execute("ALTER TABLE t ADD COLUMN added NUMERIC[]");
                statement.execute("INSERT INTO t SELECT id+100,a,u,j,n,n FROM t WHERE id<100");
                List<String> incremental = harness.continueBinlog(4, Duration.ofSeconds(60));
                evidence.set("incrementalRows", MAPPER.valueToTree(incremental));
                evidence.set(
                        "sourceIncremental",
                        sourceRows(
                                statement,
                                query.replace(
                                                "to_json(n)::text n FROM",
                                                "to_json(n)::text n,to_json(added)::text added"
                                                        + " FROM")
                                        .replace("FROM t ORDER", "FROM t WHERE id>100 ORDER")));
                evidence.set("metadataAfter", metadata(connection, null, schema, "t"));
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                evidence.put("history", harness.committedTableSchemas());
                save("pg_array_boundaries", evidence);
                for (String stage : List.of("snapshot", "incremental")) {
                    List<String> rows = stage.equals("snapshot") ? snapshot : incremental;
                    Map<Integer, JsonNode> indexed = indexRows(rows);
                    JsonNode sourceRows =
                            evidence.path(
                                    stage.equals("snapshot")
                                            ? "sourceSnapshot"
                                            : "sourceIncremental");
                    checks.assertThat(rows.size())
                            .as(stage + " row count")
                            .isEqualTo(sourceRows.size());
                    checks.assertThat(indexed.size())
                            .as(stage + " unique id count")
                            .isEqualTo(sourceRows.size());
                    for (JsonNode source : sourceRows) {
                        JsonNode row = indexed.get(source.get("id").asInt());
                        checks.assertThat(row).as(stage + " id=" + source.get("id")).isNotNull();
                        if (row == null) {
                            continue;
                        }
                        for (String column :
                                stage.equals("snapshot")
                                        ? List.of("a", "u", "j", "n")
                                        : List.of("a", "u", "j", "n", "added")) {
                            JsonNode expected =
                                    source.get(column).isNull()
                                            ? MAPPER.nullNode()
                                            : MAPPER.readTree(source.get(column).asText());
                            JsonNode actual = row.get(column);
                            if (column.equals("j") && actual.isArray()) {
                                ArrayNode normalized = MAPPER.createArrayNode();
                                for (JsonNode item : actual) {
                                    normalized.add(
                                            item.isNull() ? item : MAPPER.readTree(item.asText()));
                                }
                                actual = normalized;
                            }
                            String label = stage + " id=" + source.get("id") + " " + column;
                            if ((column.equals("n") || column.equals("added"))
                                    && expected.isArray()) {
                                checks.assertThat(actual.isArray()).as(label + " array").isTrue();
                                checks.assertThat(actual.size())
                                        .as(label + " length")
                                        .isEqualTo(expected.size());
                                for (int i = 0; i < Math.min(actual.size(), expected.size()); i++) {
                                    if (expected.get(i).isNull()) {
                                        checks.assertThat(actual.get(i))
                                                .as(label + " element " + i)
                                                .isEqualTo(MAPPER.nullNode());
                                    } else {
                                        try {
                                            checks.assertThat(
                                                            new BigDecimal(actual.get(i).asText()))
                                                    .as(label + " element " + i)
                                                    .isEqualByComparingTo(
                                                            expected.get(i).decimalValue());
                                        } catch (NumberFormatException exception) {
                                            checks.assertThat(false)
                                                    .as(
                                                            label
                                                                    + " element "
                                                                    + i
                                                                    + " is not decimal text: "
                                                                    + actual.get(i))
                                                    .isTrue();
                                        }
                                    }
                                }
                            } else {
                                checks.assertThat(actual).as(label).isEqualTo(expected);
                            }
                        }
                    }
                }
                for (String stage : List.of("snapshot", "incremental")) {
                    JsonNode row =
                            indexRows(stage.equals("snapshot") ? snapshot : incremental)
                                    .get(stage.equals("snapshot") ? 4 : 104);
                    checks.assertThat(row.get("j").get(1).asText())
                            .as(stage + " JSON null text")
                            .isEqualTo("null");
                    checks.assertThat(row.get("j").get(2).isNull())
                            .as(stage + " SQL NULL element")
                            .isTrue();
                }
                checks.assertAll();
            }
        } finally {
            save("pg_array_boundaries", evidence);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"NaN", "Infinity", "-Infinity"})
    void postgresScalarSpecialValuesBecomeNull(String special) throws Exception {
        verifyPgSpecialNullContract(special, false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"NaN", "Infinity", "-Infinity"})
    void postgresArraySpecialElementsBecomeNull(String special) throws Exception {
        verifyPgSpecialNullContract(special, true);
    }

    private static void verifyPgSpecialNullContract(String special, boolean array)
            throws Exception {
        String name =
                "pg_null_" + (array ? "array_" : "scalar_") + special.replace("-", "negative_");
        String schema = "contract_special_null_" + IDS.incrementAndGet();
        String specialSql =
                array
                        ? "ARRAY[1.234567890123,'" + special + "',NULL,-2.5]::numeric[]"
                        : "'" + special + "'::numeric";
        String normalSql = array ? "ARRAY[1.234567890123,NULL,-2.5]::numeric[]" : "1.234567890123";
        JsonNode expectedSpecial =
                array ? MAPPER.readTree("[1.234567890123,null,null,-2.5]") : MAPPER.nullNode();
        JsonNode expectedNormal =
                array
                        ? MAPPER.readTree("[1.234567890123,null,-2.5]")
                        : MAPPER.readTree("1.234567890123");
        ObjectNode evidence = MAPPER.createObjectNode();
        SoftAssertions checks = new SoftAssertions();
        try (Connection connection = pgConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("SET search_path TO " + schema);
            for (String table : List.of("sn", "inc")) {
                statement.execute(
                        "CREATE TABLE "
                                + table
                                + " (id INT PRIMARY KEY,n "
                                + (array ? "NUMERIC[]" : "NUMERIC")
                                + " NOT NULL,marker INT)");
            }
            statement.execute(
                    "INSERT INTO sn VALUES(1,"
                            + specialSql
                            + ",10),(2,"
                            + normalSql
                            + ",20),(3," + specialSql + ",30)");
            statement.execute("INSERT INTO inc VALUES(1," + normalSql + ",10)");
            evidence.set(
                    "snapshotSource",
                    sourceRows(statement, "SELECT id,n::text n,marker FROM sn ORDER BY id"));
            // Snapshot and stream use independent Readers so a snapshot failure cannot hide WAL
            // behavior.
            String snapshotJob = String.valueOf(IDS.incrementAndGet());
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(snapshotJob, schema, "sn", mock)) {
                try {
                    var splits = harness.fetchAllSnapshotSplits("sn");
                    harness.writeSnapshot(splits);
                    evidence.set("snapshotRows", MAPPER.valueToTree(harness.loadedRecords()));
                    checkSpecialRows(
                            checks,
                            harness.loadedRecords(),
                            Map.of(1, expectedSpecial, 2, expectedNormal, 3, expectedSpecial),
                            "snapshot");
                } catch (Exception failure) {
                    recordContractFailure(evidence, checks, "snapshot", failure);
                }
            }
            String streamJob = String.valueOf(IDS.incrementAndGet());
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness = pgHarness(streamJob, schema, "inc", mock)) {
                var splits = harness.fetchAllSnapshotSplits("inc");
                harness.writeSnapshot(splits);
                harness.enterBinlog(splits);
                statement.execute("INSERT INTO inc VALUES(2," + specialSql + ",20)");
                evidence.set(
                        "incrementalSource",
                        sourceRows(statement, "SELECT id,n::text n,marker FROM inc WHERE id=2"));
                String before = harness.committedOffset();
                try {
                    List<String> rows = harness.continueBinlog(1, Duration.ofSeconds(45));
                    evidence.set("incrementalRows", MAPPER.valueToTree(rows));
                    checkSpecialRows(
                            checks, rows, Map.of(2, expectedSpecial), "incremental special");
                } catch (Exception failure) {
                    recordContractFailure(evidence, checks, "incremental", failure);
                    evidence.put(
                            "specialFailureOffsetUnchanged",
                            before.equals(harness.committedOffset()));
                }
                statement.execute("INSERT INTO inc VALUES(3," + normalSql + ",30)");
                evidence.set(
                        "normalAfterSpecialSource",
                        sourceRows(statement, "SELECT id,n::text n,marker FROM inc WHERE id=3"));
                try {
                    List<String> rows = harness.continueBinlog(1, Duration.ofSeconds(45));
                    evidence.set("normalAfterSpecialRows", MAPPER.valueToTree(rows));
                    checkSpecialRows(
                            checks, rows, Map.of(3, expectedNormal), "normal after special");
                } catch (Exception failure) {
                    recordContractFailure(evidence, checks, "normalAfterSpecialBlocked", failure);
                }
            }
            save(name, evidence);
            checks.assertAll();
        } finally {
            save(name, evidence);
        }
    }

    private static void recordContractFailure(
            ObjectNode evidence, SoftAssertions checks, String stage, Exception failure) {
        ArrayNode causes = evidence.putArray(stage + "Failure");
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            causes.add(cause.getClass().getName() + ": " + cause.getMessage());
        }
        checks.assertThat(false)
                .as(stage + " must produce contracted values and continue: " + failure)
                .isTrue();
    }

    private static void checkSpecialRows(
            SoftAssertions checks, List<String> rows, Map<Integer, JsonNode> expected, String stage)
            throws Exception {
        Map<Integer, JsonNode> indexed = indexRows(rows);
        checks.assertThat(rows.size()).as(stage + " count").isEqualTo(expected.size());
        checks.assertThat(indexed.size()).as(stage + " unique ids").isEqualTo(expected.size());
        for (Map.Entry<Integer, JsonNode> entry : expected.entrySet()) {
            JsonNode row = indexed.get(entry.getKey());
            checks.assertThat(row).as(stage + " id=" + entry.getKey()).isNotNull();
            if (row == null) {
                continue;
            }
            JsonNode got = row.get("n");
            JsonNode want = entry.getValue();
            if (want.isNull()) {
                checks.assertThat(got).as(stage + " numeric NULL").isEqualTo(want);
            } else if (want.isArray()) {
                checks.assertThat(got.isArray()).as(stage + " numeric array").isTrue();
                checks.assertThat(got.size()).as(stage + " array positions").isEqualTo(want.size());
                for (int i = 0; i < Math.min(want.size(), got.size()); i++) {
                    checkSpecialNumeric(checks, got.get(i), want.get(i), stage + " element " + i);
                }
            } else {
                checkSpecialNumeric(checks, got, want, stage);
            }
        }
    }

    private static void checkSpecialNumeric(
            SoftAssertions checks, JsonNode got, JsonNode want, String label) {
        if (want.isNull()) {
            checks.assertThat(got).as(label + " numeric NULL").isEqualTo(want);
        } else {
            try {
                checks.assertThat(new BigDecimal(got.asText()))
                        .as(label)
                        .isEqualByComparingTo(want.decimalValue());
            } catch (NumberFormatException failure) {
                checks.assertThat(false)
                        .as(label + " expected exact finite decimal, got " + got)
                        .isTrue();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void mysqlReaderTinyIntOptionSnapshotAndIncremental(boolean enabled) throws Exception {
        String database = "contract_tiny_" + IDS.incrementAndGet();
        String jobId = String.valueOf(IDS.incrementAndGet());
        String name = "mysql_reader_tiny_" + enabled;
        ObjectNode evidence = MAPPER.createObjectNode();
        SoftAssertions configChecks = new SoftAssertions();
        try (Connection connection = mysqlConnection("contract.mysql", "");
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
            statement.execute("USE " + database);
            statement.execute("CREATE TABLE t (id INT PRIMARY KEY,b BOOL,tiny TINYINT(1))");
            statement.execute("INSERT INTO t VALUES(1,0,0),(2,1,1),(3,NULL,NULL)");
            try (Connection metadataConnection =
                    mysqlConnection(
                            "contract.mysql",
                            database
                                    + "?tinyInt1isBit="
                                    + enabled
                                    + "&yearIsDateType=false&useInformationSchema=true")) {
                evidence.set("metadata", metadata(metadataConnection, database, null, "t"));
            }
            try (MockDorisServer mock = new MockDorisServer();
                    CdcClientWriteHarness harness =
                            mysqlHarness("contract.mysql", jobId, database, "t", mock)
                                    .withTinyInt1isBit(enabled)) {
                var splits = harness.fetchAllSnapshotSplits("t");
                capture(jobId, name, evidence);
                harness.writeSnapshot(splits);
                List<String> snapshot = List.copyOf(harness.loadedRecords());
                evidence.set("snapshotRows", MAPPER.valueToTree(snapshot));
                harness.enterBinlog(splits);
                var reader =
                        (org.apache.doris.cdcclient.source.reader.mysql.MySqlSourceReader)
                                Env.getCurrentEnv().getReaderIfPresent(jobId);
                var field =
                        reader.getBinlogReader().getClass().getDeclaredField("statefulTaskContext");
                field.setAccessible(true);
                var context =
                        (org.apache.flink.cdc.connectors.mysql.debezium.task.context
                                        .StatefulTaskContext)
                                field.get(reader.getBinlogReader());
                var config = context.getSourceConfig();
                ObjectNode options = evidence.putObject("effectiveReaderJdbcProperties");
                for (String key :
                        List.of("tinyInt1isBit", "yearIsDateType", "transformedBitIsBoolean")) {
                    options.put(key, config.getJdbcProperties().getProperty(key));
                }
                evidence.put("readerTreatTinyInt1AsBoolean", config.isTreatTinyInt1AsBoolean());
                statement.execute("ALTER TABLE t ADD COLUMN added_tiny TINYINT(1)");
                statement.execute("INSERT INTO t SELECT id+100,b,tiny,tiny FROM t WHERE id<100");
                List<String> incremental = harness.continueBinlog(3, Duration.ofSeconds(45));
                evidence.set("incrementalRows", MAPPER.valueToTree(incremental));
                evidence.put("requestedTinyInt1isBit", enabled);
                evidence.set("ddls", MAPPER.valueToTree(harness.executedDdls()));
                save(name, evidence);
                assertThat(harness.executedDdls()).singleElement().asString()
                        .endsWith("ADD COLUMN `added_tiny` " + (enabled ? "BOOLEAN" : "TINYINT"));
                configChecks
                        .assertThat(options.path("tinyInt1isBit").asText())
                        .as("effective JDBC tinyInt1isBit")
                        .isEqualTo(String.valueOf(enabled));
                configChecks
                        .assertThat(options.path("yearIsDateType").asText())
                        .as("effective JDBC yearIsDateType")
                        .isEqualTo("false");
                configChecks
                        .assertThat(config.isTreatTinyInt1AsBoolean())
                        .as("existing Flink boolean flag stays at its independent true default")
                        .isTrue();
                java.util.List<String> seenMetadata = new java.util.ArrayList<>();
                java.util.Set<String> seenSchemas = new java.util.HashSet<>();
                for (JsonNode column : evidence.path("metadata").path("columns")) {
                    if (List.of("b", "tiny").contains(column.path("COLUMN_NAME").asText())) {
                        seenMetadata.add(column.path("COLUMN_NAME").asText());
                        configChecks
                                .assertThat(column.path("DATA_TYPE").asInt())
                                .as("JDBC metadata boolean option")
                                .isEqualTo(enabled ? java.sql.Types.BIT : java.sql.Types.TINYINT);
                    }
                }
                for (JsonNode record : evidence.path(name + "SourceRecords")) {
                    String operation = record.path("payload").path("op").asText();
                    if (operation.equals("r") || operation.equals("c")) {
                        for (JsonNode envelopeField : record.path("schema").path("fields")) {
                            if (envelopeField.path("field").asText().equals("after")) {
                                for (JsonNode column : envelopeField.path("fields")) {
                                    if (List.of("b", "tiny")
                                            .contains(column.path("field").asText())) {
                                        seenSchemas.add(
                                                operation + ":" + column.path("field").asText());
                                        configChecks
                                                .assertThat(column.path("type").asText())
                                                .as(operation + " Connect tiny schema")
                                                .isEqualTo("int16");
                                    }
                                }
                            }
                        }
                    }
                }
                configChecks
                        .assertThat(seenMetadata)
                        .as("both metadata columns present once")
                        .containsExactlyInAnyOrder("b", "tiny");
                configChecks
                        .assertThat(seenSchemas)
                        .as("both columns have snapshot and incremental schemas")
                        .containsExactlyInAnyOrder("r:b", "r:tiny", "c:b", "c:tiny");
                Map<Integer, JsonNode> initial = indexRows(snapshot);
                Map<Integer, JsonNode> subsequent = indexRows(incremental);
                for (JsonNode row : subsequent.values()) {
                    assertThat(row.get("added_tiny")).isEqualTo(row.get("tiny"));
                }
                for (String column : List.of("b", "tiny")) {
                    for (int id = 1; id <= 3; id++) {
                        assertThat(subsequent.get(id + 100).get(column).getNodeType())
                                .as(column + " snapshot/incremental JSON carrier")
                                .isEqualTo(initial.get(id).get(column).getNodeType());
                    }
                }
                for (String stage : List.of("snapshot", "incremental")) {
                    List<String> rows = stage.equals("snapshot") ? snapshot : incremental;
                    assertThat(rows).hasSize(3);
                    Map<Integer, JsonNode> indexed = indexRows(rows);
                    int offset = stage.equals("snapshot") ? 0 : 100;
                    for (String column : List.of("b", "tiny")) {
                        for (int id = 1; id <= 2; id++) {
                            JsonNode value = indexed.get(id + offset).get(column);
                            assertThat(value.isIntegralNumber())
                                    .as(stage + " " + column + " integral carrier")
                                    .isTrue();
                            int actual = value.asInt();
                            assertThat(actual)
                                    .as(stage + " " + column + " id=" + id)
                                    .isEqualTo(id - 1);
                        }
                        assertThat(indexed.get(3 + offset).get(column).isNull()).isTrue();
                    }
                }
                configChecks.assertAll();
            }
        } finally {
            save(name, evidence);
        }
    }

    private static ArrayNode sourceRows(Statement statement, String sql) throws Exception {
        ArrayNode result = MAPPER.createArrayNode();
        try (ResultSet rs = statement.executeQuery(sql)) {
            var metadata = rs.getMetaData();
            while (rs.next()) {
                ObjectNode row = result.addObject();
                for (int i = 1; i <= metadata.getColumnCount(); i++) {
                    row.put(metadata.getColumnLabel(i), rs.getString(i));
                }
            }
        }
        return result;
    }

    private static Map<Integer, JsonNode> indexRows(List<String> rows) throws Exception {
        Map<Integer, JsonNode> result = new HashMap<>();
        for (String row : rows) {
            JsonNode value = MAPPER.readTree(row);
            result.put(value.get("id").asInt(), value);
        }
        return result;
    }

    private static void checkNumericRows(
            SoftAssertions checks, List<String> rows, JsonNode expectedRows, String stage)
            throws Exception {
        Map<Integer, JsonNode> indexed = indexRows(rows);
        checks.assertThat(rows.size()).as(stage + " row count").isEqualTo(expectedRows.size());
        checks.assertThat(indexed.size())
                .as(stage + " unique id count")
                .isEqualTo(expectedRows.size());
        for (JsonNode source : expectedRows) {
            int id = source.get("id").asInt();
            JsonNode actual = indexed.get(id);
            checks.assertThat(actual).as(stage + " id=" + id).isNotNull();
            if (actual == null) {
                continue;
            }
            source.fields()
                    .forEachRemaining(
                            field -> {
                                String column = field.getKey();
                                if (column.equals("id")) {
                                    return;
                                }
                                JsonNode want = field.getValue();
                                JsonNode got = actual.get(column);
                                String label = stage + " id=" + id + " " + column;
                                if (want.isNull()) {
                                    checks.assertThat(got).as(label).isEqualTo(MAPPER.nullNode());
                                } else if (List.of("NaN", "Infinity", "-Infinity")
                                        .contains(want.asText())) {
                                    checks.assertThat(got)
                                            .as(label + " special numeric becomes SQL NULL")
                                            .isEqualTo(MAPPER.nullNode());
                                } else {
                                    try {
                                        checks.assertThat(new BigDecimal(got.asText()))
                                                .as(label)
                                                .isEqualByComparingTo(
                                                        new BigDecimal(want.asText()));
                                    } catch (NumberFormatException exception) {
                                        checks.assertThat(false)
                                                .as(label + " is not decimal text: " + got.asText())
                                                .isTrue();
                                    }
                                }
                            });
        }
    }

    private static Connection mysqlConnection(String prefix, String database) throws Exception {
        String suffix = database.contains("?") ? "&" : "?";
        return DriverManager.getConnection(
                "jdbc:mysql://"
                        + required(prefix + ".host")
                        + ":"
                        + required(prefix + ".port")
                        + "/"
                        + database
                        + suffix
                        + "useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC",
                System.getProperty(prefix + ".user", "root"),
                required(prefix + ".password"));
    }

    private static Connection pgConnection() throws Exception {
        return DriverManager.getConnection(
                required("contract.pg.url"),
                System.getProperty("contract.pg.user", "postgres"),
                required("contract.pg.password"));
    }

    private static CdcClientWriteHarness mysqlHarness(
            String prefix, String jobId, String database, String table, MockDorisServer mock) {
        return CdcClientWriteHarness.mysql(
                jobId,
                required(prefix + ".host"),
                Integer.parseInt(required(prefix + ".port")),
                System.getProperty(prefix + ".user", "root"),
                required(prefix + ".password"),
                database,
                table,
                "initial",
                "contract_target",
                mock);
    }

    private static CdcClientWriteHarness pgHarness(
            String jobId, String schema, String table, MockDorisServer mock) throws Exception {
        try (Connection connection = pgConnection()) {
            var metadata = connection.getMetaData();
            java.net.URI uri = java.net.URI.create(metadata.getURL().substring("jdbc:".length()));
            return CdcClientWriteHarness.postgres(
                    jobId,
                    uri.getHost(),
                    uri.getPort(),
                    System.getProperty("contract.pg.user", "postgres"),
                    required("contract.pg.password"),
                    connection.getCatalog(),
                    schema,
                    table,
                    "initial",
                    "contract_target",
                    mock);
        }
    }

    private static String required(String property) {
        String variable = property.toUpperCase(java.util.Locale.ROOT).replace('.', '_');
        return java.util.Objects.requireNonNull(
                System.getProperty(property, System.getenv(variable)), property);
    }

    private static ObjectNode metadata(
            Connection connection, String catalog, String schema, String table) throws Exception {
        DatabaseMetaData metadata = connection.getMetaData();
        ObjectNode result = MAPPER.createObjectNode();
        result.put("serverVersion", metadata.getDatabaseProductVersion());
        result.put("driverVersion", metadata.getDriverVersion());
        ArrayNode columns = result.putArray("columns");
        try (ResultSet rs = metadata.getColumns(catalog, schema, table, null)) {
            while (rs.next()) {
                ObjectNode column = columns.addObject();
                for (String key :
                        List.of(
                                "COLUMN_NAME",
                                "TYPE_NAME",
                                "COLUMN_SIZE",
                                "DECIMAL_DIGITS",
                                "DATA_TYPE",
                                "NULLABLE",
                                "ORDINAL_POSITION",
                                "REMARKS")) {
                    column.put(key, rs.getString(key));
                }
            }
        }
        java.util.SortedMap<Integer, String> keys = new java.util.TreeMap<>();
        try (ResultSet rs = metadata.getPrimaryKeys(catalog, schema, table)) {
            while (rs.next()) {
                keys.put(rs.getInt("KEY_SEQ"), rs.getString("COLUMN_NAME"));
            }
        }
        result.set("primaryKeys", MAPPER.valueToTree(keys.values()));
        return result;
    }

    private static void capture(String jobId, String name, ObjectNode evidence) {
        AbstractCdcSourceReader reader =
                (AbstractCdcSourceReader) Env.getCurrentEnv().getReaderIfPresent(jobId);
        SourceRecordDeserializer<SourceRecord, DeserializeResult> delegate = reader.getSerializer();
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", true), false);
        ArrayNode records = evidence.putArray(name + "SourceRecords");
        reader.setSerializer(
                new SourceRecordDeserializer<SourceRecord, DeserializeResult>() {
                    @Override
                    public void init(Map<String, String> properties) {
                        delegate.init(properties);
                    }

                    @Override
                    public void setTableSchemas(Map<TableId, TableChanges.TableChange> schemas) {
                        delegate.setTableSchemas(schemas);
                    }

                    @Override
                    public DeserializeResult deserialize(
                            Map<String, String> context, SourceRecord record) throws IOException {
                        if (record.value() != null) {
                            records.add(
                                    MAPPER.readTree(
                                            converter.fromConnectData(
                                                    "contract",
                                                    record.valueSchema(),
                                                    record.value())));
                        }
                        return delegate.deserialize(context, record);
                    }
                });
    }

    private static void save(String name, ObjectNode evidence) throws IOException {
        Path output = Path.of(required("contract.output"));
        Files.createDirectories(output);
        MAPPER.writerWithDefaultPrettyPrinter()
                .writeValue(output.resolve(name + ".json").toFile(), evidence);
    }
}
