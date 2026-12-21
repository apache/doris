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

package org.apache.doris.cdcclient.service;

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;
import org.apache.doris.cdcclient.utils.CdcTypeMapper;
import org.apache.doris.cdcclient.utils.ConfigUtil;
import org.apache.doris.cdcclient.utils.PostgresNumericUtils;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;
import org.apache.doris.job.cdc.response.GetTableSchemasResult;

import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Collectors;

import com.mysql.cj.conf.ConnectionUrl;
import org.springframework.stereotype.Service;

/** Stateless source inspection and table-change preparation, without reader registration. */
@Service
public class TableSchemaService {
    private static final Duration DEFAULT_JDBC_TIMEOUT = Duration.ofMinutes(1);

    public GetTableSchemasResult getTableSchemas(GetTableSchemasRequest request)
            throws SQLException {
        DataSource source = DataSource.valueOf(request.getDataSource().toUpperCase(Locale.ROOT));
        Map<String, String> config = request.getConfig();
        if (request.getFrontendAddress() != null) {
            Env.getCurrentEnv().setFeMasterAddress(request.getFrontendAddress());
        }
        String schema =
                config.get(
                        source == DataSource.POSTGRES
                                ? DataSourceConfigKeys.SCHEMA
                                : DataSourceConfigKeys.DATABASE);
        if (schema == null || schema.isEmpty()) {
            throw new IllegalArgumentException("Source database/schema is required");
        }
        try (Connection connection = openConnection(source, config)) {
            if (source == DataSource.MYSQL
                    && StringUtils.isNotBlank(config.get(DataSourceConfigKeys.TABLE))
                    && connection.getMetaData().storesLowerCaseIdentifiers()) {
                // Match MySQL lower_case_table_names=1 without rewriting the TVF reader config.
                config = new LinkedHashMap<>(config);
                schema = schema.toLowerCase(Locale.ROOT);
                config.put(
                        DataSourceConfigKeys.TABLE,
                        config.get(DataSourceConfigKeys.TABLE).toLowerCase(Locale.ROOT));
            }
            if (source == DataSource.OCEANBASE) {
                validateOceanBase(connection);
            }
            List<String> tables =
                    selectTables(
                            discoverTables(
                                    connection,
                                    source,
                                    schema,
                                    config.get(DataSourceConfigKeys.TABLE)),
                            config);
            if (source == DataSource.POSTGRES && !request.isAlterTables()) {
                PostgresSourceValidator.validate(
                        connection,
                        config,
                        request.getJobId(),
                        schema,
                        tables,
                        request.isCreateJob());
            }
            List<CdcTableSchema> schemas = new ArrayList<>();
            for (String table : tables) {
                List<String> keys = primaryKeys(connection, source, schema, table);
                // Reject keyless job tables before changing the source publication.
                if (request.isAlterTables() && keys.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Source table requires a primary key: " + schema + "." + table);
                }
                List<CdcSourceColumn> columns = readColumns(connection, source, schema, table);
                if (columns.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Source schema is empty or inaccessible: " + schema + "." + table);
                }
                schemas.add(
                        mapTable(
                                source,
                                source == DataSource.POSTGRES ? connection.getCatalog() : schema,
                                source == DataSource.POSTGRES ? schema : null,
                                table,
                                columns,
                                keys));
            }
            if (source == DataSource.POSTGRES && request.isAlterTables()) {
                PostgresSourceValidator.ensurePublicationCoversTables(
                        connection, config, request.getJobId(), schema, tables);
            }
            GetTableSchemasResult result = new GetTableSchemasResult();
            result.setTables(schemas);
            return result;
        } catch (SQLException e) {
            // Driver messages may contain URL credentials; expose stage and SQL state instead.
            throw new SQLException(
                    "Failed to inspect source schema "
                            + schema
                            + " (SQL state "
                            + e.getSQLState()
                            + ")",
                    e.getSQLState(),
                    e);
        }
    }

    static List<String> selectTables(List<String> tables, Map<String, String> config) {
        String selected = config.get(DataSourceConfigKeys.INCLUDE_TABLES);
        if (selected == null || selected.trim().isEmpty()) {
            selected = config.get(DataSourceConfigKeys.TABLE);
        }
        List<String> include = names(selected);
        List<String> exclude = names(config.get(DataSourceConfigKeys.EXCLUDE_TABLES));
        for (String name : include) {
            if (!tables.contains(name)) {
                throw new IllegalArgumentException(
                        "Source table does not exist or is inaccessible: " + name);
            }
        }
        List<String> result =
                tables.stream()
                        .filter(
                                t ->
                                        !include.isEmpty()
                                                ? include.contains(t)
                                                : !exclude.contains(t))
                        .collect(Collectors.toList());
        if (result.isEmpty()) {
            throw new IllegalArgumentException("No matching source tables found");
        }
        return result;
    }

    private static List<String> names(String value) {
        return value == null || value.trim().isEmpty()
                ? Collections.emptyList()
                : Arrays.stream(value.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toList());
    }

    static List<String> discoverTables(
            Connection connection, DataSource source, String schema, String table)
            throws SQLException {
        boolean postgres = source == DataSource.POSTGRES;
        String catalog = postgres ? connection.getCatalog() : schema;
        String[] tableTypes =
                postgres ? new String[] {"TABLE", "PARTITIONED TABLE"} : new String[] {"TABLE"};
        DatabaseMetaData metadata = connection.getMetaData();
        String schemaPattern = schema;
        if (postgres) {
            String escape = metadata.getSearchStringEscape();
            schemaPattern = schema.replace(escape, escape + escape);
        }
        String tablePattern = table;
        if (table != null) {
            String escape = metadata.getSearchStringEscape();
            tablePattern =
                    table.replace(escape, escape + escape)
                            .replace("%", escape + "%")
                            .replace("_", escape + "_");
        }
        List<String> tables = new ArrayList<>();
        // Connector/J uses either catalog or schema according to databaseTerm.
        try (ResultSet rs = metadata.getTables(catalog, schemaPattern, tablePattern, tableTypes)) {
            while (rs.next()) {
                if (schema.equals(rs.getString("TABLE_SCHEM"))
                        || (!postgres && schema.equals(rs.getString("TABLE_CAT")))) {
                    String name = rs.getString("TABLE_NAME");
                    if (table == null || table.equals(name)) {
                        tables.add(name);
                    }
                }
            }
        }
        return tables;
    }

    static List<String> primaryKeys(
            Connection connection, DataSource source, String schema, String table)
            throws SQLException {
        Map<Integer, String> keys = new TreeMap<>();
        try (ResultSet rs =
                connection
                        .getMetaData()
                        .getPrimaryKeys(
                                source == DataSource.POSTGRES ? connection.getCatalog() : schema,
                                schema,
                                table)) {
            while (rs.next()) {
                keys.put(rs.getInt("KEY_SEQ"), rs.getString("COLUMN_NAME"));
            }
        }
        return new ArrayList<>(keys.values());
    }

    private static List<CdcSourceColumn> readColumns(
            Connection connection, DataSource source, String schema, String table)
            throws SQLException {
        return source == DataSource.POSTGRES
                ? readPostgresColumns(connection, schema, table)
                : readMysqlColumns(connection, schema, table);
    }

    static List<CdcSourceColumn> readPostgresColumns(
            Connection connection, String schema, String table) throws SQLException {
        List<CdcSourceColumn> columns = new ArrayList<>();
        DatabaseMetaData metadata = connection.getMetaData();
        String escape = metadata.getSearchStringEscape();
        try (ResultSet rs =
                metadata.getColumns(
                        connection.getCatalog(),
                        schema.replace(escape, escape + escape),
                        table.replace(escape, escape + escape),
                        null)) {
            while (rs.next()) {
                // JDBC schema/table arguments are patterns, so retain only the exact source table.
                if (!schema.equals(rs.getString("TABLE_SCHEM"))
                        || !table.equals(rs.getString("TABLE_NAME"))) {
                    continue;
                }
                String type = rs.getString("TYPE_NAME");
                Integer scale = integer(rs, "DECIMAL_DIGITS");
                if (scale != null && (type.equals("numeric") || type.equals("_numeric"))) {
                    scale = PostgresNumericUtils.normalizeScale(scale);
                }
                Integer size = integer(rs, "COLUMN_SIZE");
                CdcSourceColumn column =
                        CdcSourceColumn.builder()
                                .name(rs.getString("COLUMN_NAME"))
                                .nativeType(type)
                                .length(size)
                                .precision(size)
                                .scale(scale)
                                .nullable("YES".equals(rs.getString("IS_NULLABLE")))
                                .comment(rs.getString("REMARKS"))
                                .build();
                if (rs.getInt("DATA_TYPE") == Types.ARRAY) {
                    column.setArrayDimensions(
                            readPostgresArrayDimensions(
                                    connection, schema, table, column.getName()));
                }
                columns.add(column);
            }
        }
        return columns;
    }

    public static void resolvePostgresArrayDimensions(
            Map<String, String> config, String schema, String table, List<CdcSourceColumn> added)
            throws SQLException {
        // pgoutput reports the same type (e.g. _int4) for every declared array dimension.
        List<CdcSourceColumn> arrays =
                added.stream()
                        .filter(column -> StringUtils.startsWith(column.getNativeType(), "_"))
                        .collect(Collectors.toList());
        if (arrays.isEmpty()) {
            return;
        }
        try (Connection connection = openConnection(DataSource.POSTGRES, config)) {
            for (CdcSourceColumn column : arrays) {
                column.setArrayDimensions(
                        readPostgresArrayDimensions(connection, schema, table, column.getName()));
            }
        }
    }

    private static int readPostgresArrayDimensions(
            Connection connection, String schema, String table, String column) throws SQLException {
        // JDBC exposes element precision/scale, but not the declared array dimensions.
        String query =
                "SELECT a.attndims FROM pg_catalog.pg_attribute a "
                        + "JOIN pg_catalog.pg_class c ON c.oid=a.attrelid "
                        + "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                        + "WHERE n.nspname=? AND c.relname=? AND a.attname=? AND NOT a.attisdropped";
        try (PreparedStatement stmt = connection.prepareStatement(query)) {
            stmt.setString(1, schema);
            stmt.setString(2, table);
            stmt.setString(3, column);
            try (ResultSet rs = stmt.executeQuery()) {
                if (!rs.next()) {
                    throw new CdcTypeMapper.UnsupportedTypeException(
                            "Source column disappeared while reading array dimensions: "
                                    + schema
                                    + "."
                                    + table
                                    + "."
                                    + column);
                }
                return Math.max(1, rs.getInt("attndims"));
            }
        }
    }

    static List<CdcSourceColumn> readMysqlColumns(
            Connection connection, String schema, String table) throws SQLException {
        List<CdcSourceColumn> columns = new ArrayList<>();
        try (ResultSet rs = connection.getMetaData().getColumns(schema, schema, table, null)) {
            while (rs.next()) {
                // JDBC treats '_' and '%' in table/schema names as pattern wildcards.
                if (!table.equals(rs.getString("TABLE_NAME"))
                        || !(schema.equals(rs.getString("TABLE_CAT"))
                                || schema.equals(rs.getString("TABLE_SCHEM")))) {
                    continue;
                }
                String type = rs.getString("TYPE_NAME").toUpperCase(Locale.ROOT);
                Integer size = integer(rs, "COLUMN_SIZE");
                CdcSourceColumn column =
                        CdcSourceColumn.builder()
                                .name(rs.getString("COLUMN_NAME"))
                                .nativeType(type)
                                .length(size)
                                .precision(size)
                                .scale(integer(rs, "DECIMAL_DIGITS"))
                                .unsigned(type.contains("UNSIGNED"))
                                .nullable("YES".equals(rs.getString("IS_NULLABLE")))
                                .comment(rs.getString("REMARKS"))
                                .build();
                if (type.equals("DATETIME") || type.equals("TIMESTAMP")) {
                    // Connector/J reports 19 characters, then '.' and fractional digits.
                    column.setScale(Math.max(0, size - 20));
                }
                columns.add(column);
            }
        }
        return columns;
    }

    private static Integer integer(ResultSet rs, String column) throws SQLException {
        int value = rs.getInt(column);
        return rs.wasNull() ? null : value;
    }

    static CdcTableSchema mapTable(
            DataSource source,
            String database,
            String schema,
            String table,
            List<CdcSourceColumn> columns,
            List<String> keys) {
        CdcTableSchema result = new CdcTableSchema();
        result.setDatabaseName(database);
        result.setSchemaName(schema);
        result.setTableName(table);
        result.setPrimaryKeys(keys);
        result.setMappingErrors(new LinkedHashMap<>());
        List<CdcColumn> mapped = new ArrayList<>();
        CdcTypeMapper mapper = CdcTypeMapper.forSource(source);
        for (CdcSourceColumn column : columns) {
            CdcColumn target =
                    new CdcColumn(
                            column.getName(),
                            column.getNativeType(),
                            null,
                            isTargetNullable(source, column, keys.contains(column.getName())),
                            column.getComment());
            try {
                target.setDorisType(mapper.map(column, keys.contains(column.getName())));
            } catch (CdcTypeMapper.UnsupportedTypeException e) {
                result.getMappingErrors().put(column.getName(), e.getMessage());
            }
            mapped.add(target);
        }
        result.setColumns(mapped);
        return result;
    }

    private static boolean isTargetNullable(
            DataSource source, CdcSourceColumn column, boolean primaryKey) {
        // Preserve the existing target policy without changing the source metadata.
        if (column.isNullable()) {
            return true;
        }
        String type = column.getNativeType();
        if (source == DataSource.POSTGRES) {
            // Numeric special values are serialized as NULL, even for a source NOT NULL column.
            return "timestamptz".equals(type) || (!primaryKey && "numeric".equalsIgnoreCase(type));
        }
        return "DATE".equals(type) || "DATETIME".equals(type) || "TIMESTAMP".equals(type);
    }

    static void validateOceanBase(Connection connection) throws SQLException {
        try (var stmt = connection.createStatement();
                var rs = stmt.executeQuery("SHOW VARIABLES LIKE 'ob_compatibility_mode'")) {
            if (!rs.next()) {
                throw new IllegalArgumentException(
                        "Failed to determine OceanBase compatibility mode");
            }
            if (!"MYSQL".equalsIgnoreCase(rs.getString(2))) {
                throw new IllegalArgumentException(
                        "OceanBase Oracle or unknown compatibility mode is not supported");
            }
        }
    }

    static Properties jdbcProperties(DataSource source, Map<String, String> config) {
        String url = config.get(DataSourceConfigKeys.JDBC_URL);
        if (url == null) {
            throw new IllegalArgumentException("jdbc_url is required");
        }
        Properties props;
        if (source == DataSource.POSTGRES) {
            props = org.postgresql.Driver.parseURL(url, null);
            if (props == null) {
                throw new IllegalArgumentException("Invalid PostgreSQL JDBC URL");
            }
        } else {
            props = new Properties();
            props.putAll(ConnectionUrl.getConnectionUrlInstance(url, null).getOriginalProperties());
        }
        ConfigUtil.applySslProperties(source, config, props);
        if (source == DataSource.MYSQL) {
            props.putIfAbsent("useInformationSchema", "true");
        }
        return props;
    }

    private static Connection openConnection(DataSource source, Map<String, String> config)
            throws SQLException {
        Properties props = jdbcProperties(source, config);
        props.setProperty(
                "user",
                java.util.Objects.requireNonNull(
                        config.get(DataSourceConfigKeys.USER), "user is required"));
        props.setProperty(
                "password",
                java.util.Objects.requireNonNull(
                        config.get(DataSourceConfigKeys.PASSWORD), "password is required"));
        String database = config.get(DataSourceConfigKeys.DATABASE);
        String url;
        if (source == DataSource.POSTGRES) {
            if (StringUtils.isEmpty(database)) {
                database = props.getProperty("PGDBNAME");
            }
            props.putIfAbsent("connectTimeout", Long.toString(DEFAULT_JDBC_TIMEOUT.getSeconds()));
            props.putIfAbsent("socketTimeout", Long.toString(DEFAULT_JDBC_TIMEOUT.getSeconds()));
            url =
                    "jdbc:postgresql://"
                            + props.getProperty("PGHOST")
                            + ":"
                            + props.getProperty("PGPORT")
                            + "/"
                            + database;
        } else {
            var host =
                    ConnectionUrl.getConnectionUrlInstance(
                                    config.get(DataSourceConfigKeys.JDBC_URL), null)
                            .getMainHost();
            props.putIfAbsent("connectTimeout", Long.toString(DEFAULT_JDBC_TIMEOUT.toMillis()));
            props.putIfAbsent("socketTimeout", Long.toString(DEFAULT_JDBC_TIMEOUT.toMillis()));
            url = "jdbc:mysql://" + host.getHost() + ":" + host.getPort() + "/" + database;
        }
        return DriverManager.getConnection(url, props);
    }
}
