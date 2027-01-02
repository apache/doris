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

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.service.TableSchemaService;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;
import org.apache.doris.cdcclient.utils.CdcTypeMapper.UnsupportedTypeException;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;

import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** Exercises the actual schema service with drivers and source databases, without a Reader. */
@Testcontainers
class GetTableSchemasITCase {
    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("cdc_schema").withUsername("cdc").withPassword("123456");

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
            .withCommand("postgres", "-c", "wal_level=logical");

    private static final AtomicLong IDS = new AtomicLong(910000);
    private final TableSchemaService service = new TableSchemaService();

    @Test
    void mysqlMetadataMatchesExactNamesAndDriverOptions() throws Exception {
        try (Connection connection = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE `t_%` (a INT, z INT, u BIGINT UNSIGNED, d DECIMAL(20,6), dt0"
                        + " DATETIME(0), dt3 DATETIME(3), dt6 DATETIME(6), j JSON, i1 INT1, i1u"
                        + " INT1 UNSIGNED, middle MIDDLEINT, middle_u MIDDLEINT UNSIGNED,"
                        + " fixed_chars CHARACTER(10), varying_chars CHARACTER VARYING(10),"
                        + " national_chars NCHAR VARYING(10), long_text LONG VARCHAR, long_binary"
                        + " LONG VARBINARY, PRIMARY KEY(z,a))");
            statement.execute("CREATE TABLE t_other (wrong_column INT)");
            statement.execute("CREATE VIEW v_hidden AS SELECT a FROM `t_%`");
        }
        for (boolean informationSchema : List.of(false, true)) {
            for (String databaseTerm : List.of("CATALOG", "SCHEMA")) {
                String url = MYSQL.getJdbcUrl() + (MYSQL.getJdbcUrl().contains("?") ? "&" : "?") + "useInformationSchema=" + informationSchema
                        + "&databaseTerm=" + databaseTerm + "&tinyInt1isBit=false";
                GetTableSchemasRequest request = request("MYSQL", url, MYSQL.getUsername(), MYSQL.getPassword(),
                        MYSQL.getDatabaseName(), null, "t_%");
                CdcTableSchema table = service.getTableSchemas(request).getTables().get(0);
                assertEquals(MYSQL.getDatabaseName(), table.getDatabaseName());
                assertNull(table.getSchemaName());
                assertEquals("t_%", table.getTableName());
                assertEquals(List.of("z", "a"), table.getPrimaryKeys());
                assertEquals(
                        List.of(
                                "a",
                                "z",
                                "u",
                                "d",
                                "dt0",
                                "dt3",
                                "dt6",
                                "j",
                                "i1",
                                "i1u",
                                "middle",
                                "middle_u",
                                "fixed_chars",
                                "varying_chars",
                                "national_chars",
                                "long_text",
                                "long_binary"),
                        table.getColumns().stream()
                                .map(c -> c.getName())
                                .collect(Collectors.toList()));
                assertEquals(
                        List.of(
                                "INT",
                                "INT",
                                "LARGEINT",
                                "DECIMAL(20,6)",
                                "DATETIME(0)",
                                "DATETIME(3)",
                                "DATETIME(6)",
                                "JSON",
                                "TINYINT",
                                "SMALLINT",
                                "INT",
                                "INT",
                                "CHAR(30)",
                                "VARCHAR(30)",
                                "VARCHAR(30)",
                                "STRING",
                                "STRING"),
                        table.getColumns().stream()
                                .map(c -> c.getDorisType())
                                .collect(Collectors.toList()));
                request.getConfig().remove(DataSourceConfigKeys.TABLE);
                assertEquals(List.of("t_%", "t_other"), service.getTableSchemas(request).getTables().stream()
                        .map(CdcTableSchema::getTableName).sorted().collect(Collectors.toList()));
                assertNull(Env.getCurrentEnv().getReaderIfPresent(request.getJobId()));
            }
        }
    }

    @Test
    void postgresArrayLookupRejectsDroppedColumn() throws Exception {
        String schema = "array_change_" + IDS.incrementAndGet();
        var config = postgresRequest(schema, "t").getConfig();
        var column = CdcSourceColumn.builder().name("items").nativeType("_int4").build();
        try (Connection connection = postgresConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE TABLE " + schema + ".t (id INT PRIMARY KEY, items INT[])");
            statement.execute("ALTER TABLE " + schema + ".t DROP COLUMN items");
            var error = assertThrows(UnsupportedTypeException.class,
                    () -> TableSchemaService.resolvePostgresArrayDimensions(config, schema, "t", List.of(column)));
            assertEquals("Source column disappeared while reading array dimensions: " + schema + ".t.items",
                    error.getMessage());
            assertNull(column.getArrayDimensions());
        }
    }

    @Test
    void postgresAliasesReturnCanonicalTypes() throws Exception {
        String schema = "aliases_" + IDS.incrementAndGet();
        try (Connection connection = postgresConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute(
                    "CREATE TABLE "
                            + schema
                            + ".t (id INTEGER PRIMARY KEY, small SMALLINT, large BIGINT, flag"
                            + " BOOLEAN, amount DECIMAL(10,2), chars CHARACTER(10), varying"
                            + " CHARACTER VARYING(10), single REAL, dbl DOUBLE PRECISION, ts"
                            + " TIMESTAMP WITHOUT TIME ZONE, tz TIMESTAMP WITH TIME ZONE,"
                            + " values_array INTEGER[])");
            CdcTableSchema table =
                    service.getTableSchemas(postgresRequest(schema, "t")).getTables().get(0);
            assertTrue(table.getMappingErrors().isEmpty());
            assertEquals(
                    List.of(
                            "int4",
                            "int2",
                            "int8",
                            "bool",
                            "numeric",
                            "bpchar",
                            "varchar",
                            "float4",
                            "float8",
                            "timestamp",
                            "timestamptz",
                            "_int4"),
                    table.getColumns().stream()
                            .map(c -> c.getSourceType())
                            .collect(Collectors.toList()));
            assertEquals(
                    List.of(
                            "INT",
                            "SMALLINT",
                            "BIGINT",
                            "BOOLEAN",
                            "DECIMAL(10,2)",
                            "CHAR(30)",
                            "STRING",
                            "FLOAT",
                            "DOUBLE",
                            "DATETIME(6)",
                            "DATETIME(6)",
                            "ARRAY<INT>"),
                    table.getColumns().stream()
                            .map(c -> c.getDorisType())
                            .collect(Collectors.toList()));
        }
    }

    @Test
    void postgresEmptyTablesKeepSchemaIdentityAndDeclaredArrayDimensions() throws Exception {
        String schema = "schema_" + IDS.incrementAndGet();
        try (Connection connection = postgresConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE SCHEMA " + schema + "_other");
            statement.execute("CREATE TABLE " + schema + ".same_name (a INT, z INT, amounts NUMERIC(20,6)[],"
                    + " documents JSONB[], matrix INT[][], PRIMARY KEY(z,a))");
            statement.execute("CREATE TABLE " + schema + "_other.same_name (wrong_column TEXT)");
            statement.execute("CREATE VIEW " + schema + ".hidden AS SELECT a FROM " + schema + ".same_name");
            GetTableSchemasRequest request = postgresRequest(schema, "same_name");
            long slots = count(connection, "pg_replication_slots");
            long publications = count(connection, "pg_publication");
            for (boolean create : List.of(false, true)) {
                request.setCreateJob(create);
                CdcTableSchema table = service.getTableSchemas(request).getTables().get(0);
                assertEquals(POSTGRES.getDatabaseName(), table.getDatabaseName());
                assertEquals(schema, table.getSchemaName());
                assertEquals(List.of("z", "a"), table.getPrimaryKeys());
                assertEquals("ARRAY<DECIMAL(20,6)>", table.getColumns().get(2).getDorisType());
                assertEquals("ARRAY<STRING>", table.getColumns().get(3).getDorisType());
                assertTrue(table.getMappingErrors().containsKey("matrix"));
                assertEquals(5, table.getColumns().size());
                assertNull(Env.getCurrentEnv().getReaderIfPresent(request.getJobId()));
            }
            request.getConfig().remove(DataSourceConfigKeys.TABLE);
            assertEquals(1, service.getTableSchemas(request).getTables().size());
            assertEquals(slots, count(connection, "pg_replication_slots"));
            assertEquals(publications, count(connection, "pg_publication"));
        }
    }

    @Test
    void postgresJdbcMetadataPreservesTypesAndExactNamesOnEmptyTables() throws Exception {
        long id = IDS.incrementAndGet();
        String schema = "metadata_%" + id;
        String quotedSchema = "\"" + schema + "\"";
        try (Connection connection = postgresConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + quotedSchema);
            statement.execute("CREATE SCHEMA metadata_other" + id);
            statement.execute("CREATE TABLE " + quotedSchema + ".\"t_%\" (id SERIAL PRIMARY KEY,"
                    + " ts0 TIMESTAMP(0) NOT NULL, ts3 TIMESTAMP(3), ts6 TIMESTAMP,"
                    + " tz TIMESTAMPTZ(3) NOT NULL, chars CHAR(4), flag BIT(1),"
                    + " negative NUMERIC(8,-2), tiny NUMERIC(3,6), unbounded NUMERIC,"
                    + " amounts NUMERIC(20,6)[], instants TIMESTAMP(3)[], flags BIT(1)[], matrix INT[][], removed TEXT)");
            statement.execute("ALTER TABLE " + quotedSchema + ".\"t_%\" DROP COLUMN removed");
            statement.execute("CREATE TABLE " + quotedSchema + ".t_other (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE metadata_other" + id + ".\"t_%\" (wrong_column TEXT)");
            statement.execute("CREATE TABLE " + quotedSchema + ".partitioned (id INT PRIMARY KEY) PARTITION BY RANGE(id)");
            statement.execute("CREATE VIEW " + quotedSchema + ".hidden AS SELECT id FROM " + quotedSchema + ".\"t_%\"");

            GetTableSchemasRequest request = postgresRequest(schema, "t_%");
            CdcTableSchema table = service.getTableSchemas(request).getTables().get(0);
            assertEquals(schema, table.getSchemaName());
            assertEquals(List.of("id"), table.getPrimaryKeys());
            assertEquals(List.of("id", "ts0", "ts3", "ts6", "tz", "chars", "flag", "negative", "tiny",
                            "unbounded", "amounts", "instants", "flags", "matrix"),
                    table.getColumns().stream().map(c -> c.getName()).collect(Collectors.toList()));
            assertEquals(List.of("INT", "DATETIME(0)", "DATETIME(3)", "DATETIME(6)", "DATETIME(3)",
                            "CHAR(12)", "BOOLEAN", "STRING", "STRING", "STRING", "ARRAY<DECIMAL(20,6)>",
                            "ARRAY<DATETIME(3)>"),
                    table.getColumns().subList(0, 12).stream().map(c -> c.getDorisType()).collect(Collectors.toList()));
            assertEquals(Set.of("flags", "matrix"), table.getMappingErrors().keySet());
            assertFalse(table.getColumns().get(1).isNullable());
            assertTrue(table.getColumns().get(4).isNullable());
            request.getConfig().remove(DataSourceConfigKeys.TABLE);
            assertEquals(List.of("partitioned", "t_%", "t_other"), service.getTableSchemas(request).getTables().stream()
                    .map(CdcTableSchema::getTableName).sorted().collect(Collectors.toList()));
            assertNull(Env.getCurrentEnv().getReaderIfPresent(request.getJobId()));
        }
    }

    @Test
    void postgresResourcesAreReadOnlyExceptExplicitTableChanges() throws Exception {
        String schema = "resources_" + IDS.incrementAndGet();
        GetTableSchemasRequest request = postgresRequest(schema, "t");
        String slot = DataSourceConfigKeys.defaultSlotName(request.getJobId());
        String publication = DataSourceConfigKeys.defaultPublicationName(request.getJobId());
        try (Connection connection = postgresConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE TABLE " + schema + ".t (id INT PRIMARY KEY)");
            statement.execute("CREATE TABLE " + schema + ".other (id INT PRIMARY KEY)");
            for (boolean create : List.of(false, true)) {
                request.setCreateJob(create);
                request.getConfig().put(DataSourceConfigKeys.PUBLICATION_NAME, "missing_publication");
                assertThrows(IllegalArgumentException.class, () -> service.getTableSchemas(request));
                request.getConfig().remove(DataSourceConfigKeys.PUBLICATION_NAME);
                request.getConfig().put(DataSourceConfigKeys.SLOT_NAME, "missing_slot");
                assertThrows(IllegalArgumentException.class, () -> service.getTableSchemas(request));
                request.getConfig().remove(DataSourceConfigKeys.SLOT_NAME);
            }
            statement.execute("CREATE PUBLICATION " + publication + " FOR TABLE " + schema + ".other");
            assertThrows(IllegalArgumentException.class, () -> service.getTableSchemas(request));
            request.getConfig().put(DataSourceConfigKeys.PUBLICATION_NAME, publication);
            request.setCreateJob(false);
            request.setAlterTables(true);
            statement.execute("CREATE TABLE " + schema + ".without_key (value INT)");
            statement.execute("INSERT INTO " + schema + ".without_key VALUES (1)");
            request.getConfig().put(DataSourceConfigKeys.TABLE, "without_key");
            assertThrows(IllegalArgumentException.class, () -> service.getTableSchemas(request));
            assertEquals(1, statement.executeUpdate("UPDATE " + schema + ".without_key SET value=2"));
            try (ResultSet members = statement.executeQuery("SELECT count(*) FROM pg_publication_tables WHERE pubname='"
                    + publication + "' AND tablename='without_key' AND schemaname='" + schema + "'")) {
                members.next();
                assertEquals(0, members.getInt(1));
            }
            request.getConfig().put(DataSourceConfigKeys.TABLE, "t");
            assertEquals(1, service.getTableSchemas(request).getTables().size());
            assertEquals(1, service.getTableSchemas(request).getTables().size());
            try (ResultSet members = statement.executeQuery("SELECT count(*) FROM pg_publication_tables WHERE pubname='"
                    + publication + "' AND schemaname='" + schema + "'")) {
                members.next();
                assertEquals(2, members.getInt(1));
            }
            request.setAlterTables(false);
            statement.execute("SELECT pg_create_logical_replication_slot('" + slot + "', 'pgoutput')");
            long slots = count(connection, "pg_replication_slots");
            long publications = count(connection, "pg_publication");
            String url = POSTGRES.getJdbcUrl() + (POSTGRES.getJdbcUrl().contains("?") ? "&" : "?") + "replication=database&preferQueryMode=simple&assumeMinServerVersion=9.4";
            try (Connection replication = DriverManager.getConnection(url, POSTGRES.getUsername(), POSTGRES.getPassword())) {
                var stream = replication.unwrap(PGConnection.class).getReplicationAPI().replicationStream()
                        .logical().withSlotName(slot).withSlotOption("proto_version", 1)
                        .withSlotOption("publication_names", publication).start();
                try {
                    request.setCreateJob(false);
                    assertEquals(1, service.getTableSchemas(request).getTables().size());
                    request.setCreateJob(true);
                    assertThrows(IllegalArgumentException.class, () -> service.getTableSchemas(request));
                } finally {
                    stream.close();
                }
            }
            assertEquals(slots, count(connection, "pg_replication_slots"));
            assertEquals(publications, count(connection, "pg_publication"));
            assertNull(Env.getCurrentEnv().getReaderIfPresent(request.getJobId()));
        }
    }

    private GetTableSchemasRequest postgresRequest(String schema, String table) {
        return request("POSTGRES", POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword(),
                POSTGRES.getDatabaseName(), schema, table);
    }

    private static GetTableSchemasRequest request(String source, String url, String user, String password,
            String database, String schema, String table) {
        GetTableSchemasRequest request = new GetTableSchemasRequest();
        request.setJobId(String.valueOf(IDS.incrementAndGet()));
        request.setDataSource(source);
        Map<String, String> config = new HashMap<>(Map.of(DataSourceConfigKeys.JDBC_URL, url,
                DataSourceConfigKeys.USER, user, DataSourceConfigKeys.PASSWORD, password,
                DataSourceConfigKeys.DATABASE, database, DataSourceConfigKeys.TABLE, table));
        if (schema != null) {
            config.put(DataSourceConfigKeys.SCHEMA, schema);
        }
        request.setConfig(config);
        return request;
    }

    private Connection postgresConnection() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private long count(Connection connection, String table) throws Exception {
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT count(*) FROM " + table)) {
            result.next();
            return result.getLong(1);
        }
    }
}
