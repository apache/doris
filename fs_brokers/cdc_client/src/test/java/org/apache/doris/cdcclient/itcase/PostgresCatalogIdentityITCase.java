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

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresValueConverter;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class PostgresCatalogIdentityITCase {
    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:14"));

    @Test
    void tableDiscoveryAndSchemaReadsKeepCatalogIndependentIdentity() throws Exception {
        try (Connection connection =
                        DriverManager.getConnection(
                                POSTGRES.getJdbcUrl(),
                                POSTGRES.getUsername(),
                                POSTGRES.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA cdc_catalog_scope");
            statement.execute(
                    "CREATE TABLE public.catalog_identity (id INT PRIMARY KEY, public_value TEXT)");
            statement.execute(
                    "CREATE TABLE cdc_catalog_scope.catalog_identity "
                            + "(id INT PRIMARY KEY, scoped_value TEXT)");
            try (ResultSet tables =
                            connection.getMetaData()
                                    .getTables(null, "public", "catalog_identity", new String[] {"TABLE"});
                    ResultSet columns =
                            connection.getMetaData()
                                    .getColumns(null, "public", "catalog_identity", "id")) {
                assertThat(tables.next()).isTrue();
                assertThat(tables.getString("TABLE_CAT")).isEqualTo(POSTGRES.getDatabaseName());
                assertThat(columns.next()).isTrue();
                assertThat(columns.getString("TABLE_CAT")).isEqualTo(POSTGRES.getDatabaseName());
            }
        }
        PostgresConnectorConfig config =
                new PostgresConnectorConfig(
                        Configuration.create()
                                .with("database.hostname", POSTGRES.getHost())
                                .with("database.port", POSTGRES.getMappedPort(5432))
                                .with("database.user", POSTGRES.getUsername())
                                .with("database.password", POSTGRES.getPassword())
                                .with("database.dbname", POSTGRES.getDatabaseName())
                                .with("database.server.name", "catalog_identity")
                                .build());
        TableId publicId = new TableId(null, "public", "catalog_identity");
        TableId scopedId = new TableId(null, "cdc_catalog_scope", "catalog_identity");
        try (PostgresConnection connection =
                new PostgresConnection(
                        config.getJdbcConfig(),
                        registry ->
                                PostgresValueConverter.of(config, StandardCharsets.UTF_8, registry),
                        PostgresConnection.CONNECTION_GENERAL)) {
            for (String catalog : new String[] {null, POSTGRES.getDatabaseName(), "cdc_database_alias"}) {
                assertThat(
                                connection.readTableNames(
                                        catalog, "public", "catalog_identity", new String[] {"TABLE"}))
                        .containsExactly(publicId);
                Set<TableId> allTables = connection.getAllTableIds(catalog);
                assertThat(allTables).contains(publicId, scopedId);
                assertThat(allTables).allSatisfy(id -> assertThat(id.catalog()).isNull());
                Tables tables = new Tables();
                connection.readSchema(
                        tables, catalog, null, id -> id.table().equals("catalog_identity"), null, false);
                assertThat(tables.tableIds()).containsExactlyInAnyOrder(publicId, scopedId);
                assertThat(tables.forTable(publicId).columnWithName("public_value")).isNotNull();
                assertThat(tables.forTable(publicId).columnWithName("scoped_value")).isNull();
                assertThat(tables.forTable(scopedId).columnWithName("scoped_value")).isNotNull();
                assertThat(tables.forTable(scopedId).columnWithName("public_value")).isNull();
            }
        }
    }
}
