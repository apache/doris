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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;

import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Top-level Delta schema changes, applied to the current schema on each transaction attempt. */
final class DeltaLakeAlterTable {
    private DeltaLakeAlterTable() {
    }

    static void addColumns(Engine engine, String path, String tableId, List<ConnectorColumn> columns,
            ConnectorColumnPosition position) {
        addColumns(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), columns, position);
    }

    static void addColumns(DeltaKernelCompat.AlterTarget target, List<ConnectorColumn> columns,
            ConnectorColumnPosition position) {
        DeltaKernelCompat.updateSchema(target, snapshot -> {
            StructType schema = snapshot.getSchema();
            if (columns.isEmpty()) {
                throw new DorisConnectorException("Delta Lake ADD COLUMNS requires at least one column");
            }
            Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            names.addAll(schema.fieldNames());
            List<StructField> added = new ArrayList<>(columns.size());
            for (ConnectorColumn column : columns) {
                if (!column.isNullable()) {
                    throw new DorisConnectorException("Delta Lake ADD COLUMN requires a nullable column: "
                            + column.getName());
                }
                if (!names.add(column.getName())) {
                    throw new DorisConnectorException("Duplicate Delta Lake column name: " + column.getName());
                }
                added.add(DeltaLakeDdl.toField(column));
            }
            int index = schema.length();
            if (position != null) {
                index = position.isFirst() ? 0 : columnIndex(schema, position.getAfterColumn()) + 1;
            }
            List<StructField> fields = new ArrayList<>(schema.fields());
            fields.addAll(index, added);
            return new StructType(fields);
        });
    }

    static void renameColumn(Engine engine, String path, String tableId, String oldName, String newName) {
        renameColumn(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), oldName, newName);
    }

    static void renameColumn(DeltaKernelCompat.AlterTarget target, String oldName, String newName) {
        DeltaKernelCompat.updateSchema(target, snapshot -> {
            if (!DeltaLakeSchemaBuilder.hasColumnMapping(snapshot)) {
                throw new DorisConnectorException("Delta Lake RENAME COLUMN requires delta.columnMapping.mode "
                        + "to be 'name' or 'id'");
            }
            StructType schema = snapshot.getSchema();
            int index = columnIndex(schema, oldName);
            if (snapshot.getPartitionColumnNames().stream().anyMatch(oldName::equalsIgnoreCase)) {
                throw new DorisConnectorException("Cannot rename Delta Lake partition column " + oldName);
            }
            if (newName.isEmpty() || schema.fieldNames().stream().anyMatch(newName::equalsIgnoreCase)) {
                throw new DorisConnectorException("Delta Lake RENAME COLUMN requires a new, non-empty name: "
                        + newName);
            }
            StructField old = schema.at(index);
            StructField renamed = new StructField(newName, old.getDataType(), old.isNullable(), old.getMetadata())
                    .withTypeChanges(old.getTypeChanges());
            List<StructField> fields = new ArrayList<>(schema.fields());
            fields.set(index, renamed);
            return new StructType(fields);
        });
    }

    static void modifyColumnComment(Engine engine, String path, String tableId, ConnectorColumnPath column,
            String comment) {
        modifyColumnComment(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), column, comment);
    }

    static void modifyColumnComment(DeltaKernelCompat.AlterTarget target, ConnectorColumnPath column,
            String comment) {
        DeltaKernelCompat.updateSchema(target, snapshot -> {
            if (column.isNested()) {
                throw new DorisConnectorException("Nested column MODIFY COLUMN COMMENT is not supported "
                        + "for Delta Lake yet");
            }
            StructType schema = snapshot.getSchema();
            int index = columnIndex(schema, column.getTopLevelName());
            StructField old = schema.at(index);
            FieldMetadata.Builder metadata = FieldMetadata.builder().fromMetadata(old.getMetadata());
            if (comment == null || comment.isEmpty()) {
                metadata.remove("comment");
            } else {
                metadata.putString("comment", comment);
            }
            List<StructField> fields = new ArrayList<>(schema.fields());
            fields.set(index, old.withNewMetadata(metadata.build()));
            return new StructType(fields);
        });
    }

    static void setTableProperties(Engine engine, String path, String tableId, Map<String, String> properties) {
        setTableProperties(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), properties);
    }

    static void setTableProperties(DeltaKernelCompat.AlterTarget target, Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            throw new DorisConnectorException("Delta Lake SET PROPERTIES requires at least one property");
        }
        DeltaKernelCompat.updateProperties(target, DeltaLakeDdl.validatedProperties(properties));
    }

    private static int columnIndex(StructType schema, String name) {
        for (int i = 0; i < schema.length(); i++) {
            if (schema.at(i).getName().equalsIgnoreCase(name)) {
                return i;
            }
        }
        throw new DorisConnectorException("Delta Lake column does not exist: " + name);
    }
}
