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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;

import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.namespace.model.AddColumnsEntry;
import org.lance.namespace.model.AlterColumnsEntry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Namespace mutations; engine journaling and invalidation remain in the generic connector bridge. */
final class LanceDdl {
    private final LanceCatalogClient client;

    LanceDdl(LanceCatalogClient client) {
        this.client = client;
    }

    void createDatabase(String name, Map<String, String> properties) {
        rejectRootDatabase(name);
        client.createDatabase(name, properties);
    }

    void dropDatabase(String name, boolean ifExists, boolean force) {
        rejectRootDatabase(name);
        if (!client.isRest() && force) {
            throw new DorisConnectorException("Lance filesystem catalogs do not support DROP DATABASE FORCE");
        }
        client.dropDatabase(name, ifExists, force);
    }

    void createTable(ConnectorCreateTableRequest request) {
        if (!client.isRest() && request.getTableName().contains("$")) {
            throw new DorisConnectorException(
                    "Lance filesystem table names must not contain the manifest delimiter '$'");
        }
        if (request.getPartitionSpec() != null || request.getBucketSpec() != null
                || !request.getSortOrder().isEmpty()) {
            throw new DorisConnectorException("Lance CREATE TABLE does not support partition, bucket or sort clauses");
        }
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (ConnectorColumn column : request.getColumns()) {
            if (!names.add(column.getName())) {
                throw new DorisConnectorException("Duplicate Lance column: " + column.getName());
            }
        }
        Map<String, String> properties = new HashMap<>(request.getProperties());
        if (request.getComment() != null && !request.getComment().isEmpty()) {
            properties.put("comment", request.getComment());
        }
        Schema schema = LanceWriteSchema.schema(request.getColumns());
        if (!client.isRest()) {
            // DirectoryNamespace 12.0.0 ignores CreateTableRequest.properties. Persist them in
            // the initial Arrow schema so CREATE remains atomic and SHOW CREATE can recover them.
            Map<String, String> metadata = new HashMap<>();
            properties.forEach((key, value) -> metadata.put(LanceWriteSchema.TABLE_PROPERTY_PREFIX + key, value));
            schema = new Schema(schema.getFields(), metadata);
        }
        client.createTable(request.getDbName(), request.getTableName(), schema, properties);
    }

    void dropTable(LanceTableHandle table) {
        client.dropTable(table.getDbName(), table.getTableName());
    }

    void renameTable(LanceTableHandle table, String name) {
        if (!client.isRest()) {
            throw new DorisConnectorException("RENAME TABLE is not supported for Lance filesystem catalogs");
        }
        client.renameTable(table.getDbName(), table.getTableName(), name);
    }

    void addColumns(ConnectorSession session, LanceTableHandle table, List<ConnectorColumn> columns,
            ConnectorColumnPosition position) {
        if (position != null) {
            throw new DorisConnectorException("Lance ADD COLUMN does not support column positions");
        }
        if (columns.isEmpty()) {
            return;
        }
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (ConnectorColumn column : columns(session, table)) {
            names.add(column.getName());
        }
        List<AddColumnsEntry> entries = new ArrayList<>();
        for (ConnectorColumn column : columns) {
            validateMutationColumn(column);
            if (!column.isNullable()) {
                throw new DorisConnectorException("Lance ADD COLUMN only supports nullable columns");
            }
            if (!names.add(column.getName())) {
                throw new DorisConnectorException(
                        "Column conflicts with an existing Lance column: " + column.getName());
            }
            entries.add(LanceDdlRequests.added(column.getName(),
                    LanceWriteSchema.nullExpression(column.getType())));
        }
        client.addColumns(table.getDbName(), table.getTableName(), entries);
    }

    void dropColumn(ConnectorSession session, LanceTableHandle table, String name) {
        ConnectorColumn column = requireColumn(columns(session, table), name);
        client.dropColumns(table.getDbName(), table.getTableName(), Collections.singletonList(column.getName()));
    }

    void renameColumn(ConnectorSession session, LanceTableHandle table, String oldName, String newName) {
        List<ConnectorColumn> columns = columns(session, table);
        ConnectorColumn column = requireColumn(columns, oldName);
        for (ConnectorColumn other : columns) {
            if (other != column && other.getName().equalsIgnoreCase(newName)) {
                throw new DorisConnectorException("Column conflicts with an existing Lance column: " + newName);
            }
        }
        if (!column.getName().equals(newName)) {
            client.alterColumns(table.getDbName(), table.getTableName(), Collections.singletonList(
                    LanceDdlRequests.altered(column.getName()).rename(newName)));
        }
    }

    void modifyColumn(ConnectorSession session, LanceTableHandle table, ConnectorColumn column,
            ConnectorColumnPosition position) {
        validateMutationColumn(column);
        if (position != null) {
            throw new DorisConnectorException("Lance MODIFY COLUMN does not support column positions");
        }
        ConnectorColumn current = requireColumn(columns(session, table), column.getName());
        boolean typeChanged = !LanceWriteSchema.sameType(current.getType(), column.getType());
        boolean nullabilityChanged = column.isNullableSpecified() && column.isNullable() != current.isNullable();
        if (typeChanged && (current.getType().getTypeName().equals("JSONB")
                || current.getType().getTypeName().equals("UUID"))) {
            // Physical casts retain extension metadata and would mislabel the replacement storage.
            throw new DorisConnectorException("Lance MODIFY COLUMN cannot change a "
                    + current.getType().getTypeName() + " extension type");
        }
        if (typeChanged && nullabilityChanged) {
            // The SDK commits these operations separately. Refuse the combination instead of leaving a
            // partially applied ALTER when the second operation fails.
            throw new DorisConnectorException("Lance MODIFY COLUMN cannot change type and nullability atomically");
        }
        if (typeChanged && current.getComment() != null && !current.getComment().isEmpty()) {
            throw new DorisConnectorException("Lance MODIFY COLUMN cannot change the type of a column with a comment");
        }
        AlterColumnsEntry entry = LanceDdlRequests.altered(current.getName());
        if (typeChanged) {
            entry.dataType(LanceWriteSchema.alterType(column.getType()));
        } else if (nullabilityChanged) {
            entry.nullable(column.isNullable());
        } else {
            return;
        }
        client.alterColumns(table.getDbName(), table.getTableName(), Collections.singletonList(entry));
    }

    private List<ConnectorColumn> columns(ConnectorSession session, LanceTableHandle table) {
        Schema schema = client.loadTableMetadata(table.getDbName(), table.getTableName(), LanceRefSelector.latest(),
                LanceMetadataMetrics.forTable(session, table.getDbName(), table.getTableName())).getSchema();
        return LanceTypeMapping.toColumns(schema);
    }

    static ConnectorColumn requireColumn(List<ConnectorColumn> columns, String name) {
        ConnectorColumn match = null;
        for (ConnectorColumn column : columns) {
            if (column.getName().equalsIgnoreCase(name)) {
                // External schemas may contain case variants that Doris resolves to the same name.
                // A mutation must never choose one of those fields by manifest order.
                if (match != null) {
                    throw new DorisConnectorException("Ambiguous Lance column: " + name);
                }
                match = column;
            }
        }
        if (match != null) {
            return match;
        }
        throw new DorisConnectorException("Column does not exist in Lance table: " + name);
    }

    private static void validateMutationColumn(ConnectorColumn column) {
        if (column.isKey() || column.isAutoInc() || column.isAggregated()) {
            throw new DorisConnectorException("Lance column evolution does not support keys, AUTO_INCREMENT"
                    + " or aggregate columns");
        }
        if (column.getDefaultValue() != null || column.getDefaultValueSql() != null) {
            throw new DorisConnectorException("Lance column evolution does not support default values");
        }
        if (column.isCommentSpecified()) {
            throw new DorisConnectorException("Lance column evolution does not support column comments");
        }
    }

    private void rejectRootDatabase(String name) {
        if (client.isRootDatabase(name)) {
            throw new DorisConnectorException("Cannot create or drop the configured Lance root database");
        }
    }
}
