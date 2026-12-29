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

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

/** Re-resolve logical paths on each commit attempt. A quoted dot is part of a name, never a separator. */
final class DeltaLakeAlterTable {
    private DeltaLakeAlterTable() {
    }

    static void addColumns(Engine engine, String path, String tableId, List<ConnectorColumn> columns,
            ConnectorColumnPosition position) {
        addColumns(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), columns, position);
    }

    static void addColumns(DeltaKernelCompat.AlterTarget target, List<ConnectorColumn> columns,
            ConnectorColumnPosition position) {
        DeltaKernelCompat.updateSchema(target, snapshot -> add(snapshot.getSchema(), columns, position));
    }

    static void addNestedColumn(DeltaKernelCompat.AlterTarget target, ConnectorColumnPath path,
            ConnectorColumn column, ConnectorColumnPosition position) {
        if (!path.getLeafName().equalsIgnoreCase(column.getName())) {
            throw new DorisConnectorException("Delta Lake column name does not match path " + path);
        }
        DeltaKernelCompat.editExistingSchema(target, snapshot -> editParent(snapshot, path,
                parent -> add(parent, List.of(column), position)));
    }

    private static StructType add(StructType schema, List<ConnectorColumn> columns,
            ConnectorColumnPosition position) {
        if (columns.isEmpty()) {
            throw new DorisConnectorException("Delta Lake ADD COLUMNS requires at least one column");
        }
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        names.addAll(schema.fieldNames());
        List<StructField> added = new ArrayList<>(columns.size());
        for (ConnectorColumn column : columns) {
            if (column.getDefaultValue() != null || column.getDefaultValueSql() != null) {
                throw new DorisConnectorException("Delta Lake ADD COLUMN cannot set DEFAULT. "
                        + "Add the column first, then use MODIFY COLUMN " + column.getName());
            }
            if (!column.isNullable()) {
                throw new DorisConnectorException("Delta Lake ADD COLUMN requires a nullable column: "
                        + column.getName());
            }
            if (!names.add(column.getName())) {
                throw new DorisConnectorException("Duplicate Delta Lake column name: " + column.getName());
            }
            added.add(DeltaLakeDdl.toField(column));
        }
        List<StructField> fields = new ArrayList<>(schema.fields());
        fields.addAll(position == null ? fields.size() : insertionPoint(schema, position), added);
        return new StructType(fields);
    }

    static void renameColumn(Engine engine, String path, String tableId, String oldName, String newName) {
        renameColumn(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), oldName, newName);
    }

    static void renameColumn(DeltaKernelCompat.AlterTarget target, String oldName, String newName) {
        renameColumn(target, ConnectorColumnPath.of(oldName), newName);
    }

    static void renameColumn(DeltaKernelCompat.AlterTarget target, ConnectorColumnPath path, String newName) {
        DeltaKernelCompat.editExistingSchema(target, snapshot -> {
            requireMappedDataColumn(snapshot, path, "RENAME");
            return editParent(snapshot, path, parent -> {
                int index = columnIndex(parent, path.getLeafName());
                if (newName.isEmpty() || parent.fieldNames().stream().anyMatch(newName::equalsIgnoreCase)) {
                    throw new DorisConnectorException("Delta Lake RENAME COLUMN requires a new, non-empty name: "
                            + newName);
                }
                StructField old = parent.at(index);
                StructField renamed = new StructField(newName, old.getDataType(), old.isNullable(), old.getMetadata())
                        .withTypeChanges(old.getTypeChanges());
                return replace(parent, index, renamed);
            });
        });
    }

    static void dropColumn(DeltaKernelCompat.AlterTarget target, ConnectorColumnPath path) {
        DeltaKernelCompat.editExistingSchema(target, snapshot -> {
            requireMappedDataColumn(snapshot, path, "DROP");
            if (!path.isNested() && snapshot.getSchema().length() <= snapshot.getPartitionColumnNames().size() + 1) {
                throw new DorisConnectorException("Cannot drop the last Delta Lake data column");
            }
            return edit(snapshot, path, parent -> {
                int index = columnIndex(parent, path.getLeafName());
                if (parent.length() == 1) {
                    throw new DorisConnectorException("Cannot drop the last field of a Delta Lake struct: " + path);
                }
                List<StructField> fields = new ArrayList<>(parent.fields());
                fields.remove(index);
                return new StructType(fields);
            }, null, true);
        });
    }

    private static void requireMappedDataColumn(Snapshot snapshot, ConnectorColumnPath path, String op) {
        if (!DeltaLakeSchemaBuilder.hasColumnMapping(snapshot)) {
            throw new DorisConnectorException("Delta Lake " + op + " COLUMN requires delta.columnMapping.mode "
                    + "to be 'name' or 'id'");
        }
        if (snapshot.getPartitionColumnNames().stream().anyMatch(path.getTopLevelName()::equalsIgnoreCase)) {
            throw new DorisConnectorException("Cannot " + op + " Delta Lake partition column " + path);
        }
    }

    static void reorderColumns(DeltaKernelCompat.AlterTarget target, List<String> order) {
        DeltaKernelCompat.editExistingSchema(target, snapshot -> {
            Map<String, StructField> remaining = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            snapshot.getSchema().fields().forEach(field -> remaining.put(field.getName(), field));
            List<StructField> fields = new ArrayList<>(order.size());
            for (String name : order) {
                StructField field = remaining.remove(name);
                if (field == null) {
                    throw new DorisConnectorException("Unknown or repeated Delta Lake column: " + name);
                }
                fields.add(field);
            }
            if (!remaining.isEmpty()) {
                throw new DorisConnectorException("Missing Delta Lake columns in ORDER BY: " + remaining.keySet());
            }
            return new StructType(fields);
        });
    }

    static void modifyColumn(DeltaKernelCompat.AlterTarget target, ConnectorColumnPath path, ConnectorColumn column,
            ConnectorColumnPosition position) {
        DeltaKernelCompat.editExistingSchema(target, snapshot -> {
            StructField requested = DeltaLakeDdl.toField(column);
            return edit(snapshot, path, parent -> {
                int index = columnIndex(parent, path.getLeafName());
                StructField old = parent.at(index);
                StructField updated = modifyField(snapshot, path, column, old, requested);
                if (position == null) {
                    return replace(parent, index, updated);
                }
                List<StructField> fields = new ArrayList<>(parent.fields());
                fields.remove(index);
                fields.add(insertionPoint(new StructType(fields), position), updated);
                return new StructType(fields);
            }, element -> {
                if (position != null || column.isCommentSpecified()) {
                    throw new DorisConnectorException("Cannot reorder or comment a Delta collection element: " + path);
                }
                return modifyField(snapshot, path, column, element, requested);
            }, false);
        });
    }

    private static StructField modifyField(Snapshot snapshot, ConnectorColumnPath path, ConnectorColumn column,
            StructField old, StructField requested) {
        boolean nullable = column.isNullableSpecified() ? column.isNullable() : old.isNullable();
        if (!nullable && old.isNullable()) {
            throw new DorisConnectorException("Cannot tighten Delta Lake nullability for " + path);
        }
        DataType current = old.getDataType();
        DataType type = requested.getDataType();
        if (current.isNested() && sameShape(current, type)) {
            // Keep child identities, comments and type history when moving a complex column.
            type = current;
        } else if (!current.equals(type)) {
            DeltaKernelCompat.validateWidening(snapshot, path.getFullPath(), current, type);
        }
        StructField field = new StructField(old.getName(), type, nullable, old.getMetadata())
                .withTypeChanges(old.getTypeChanges());
        if (column.getDefaultValue() != null || column.getDefaultValueSql() != null) {
            if (path.isNested()) {
                throw new DorisConnectorException("Delta Lake DEFAULT requires a top-level column: " + path);
            }
            field = column.getDefaultValue() == null
                    ? field.withNewMetadata(FieldMetadata.builder().fromMetadata(field.getMetadata())
                            .remove(DeltaLakeColumnDefaults.KEY).build())
                    : DeltaLakeColumnDefaults.set(field, column.getDefaultValue());
        }
        return column.isCommentSpecified() ? withComment(field, column.getComment()) : field;
    }

    private static boolean sameShape(DataType left, DataType right) {
        if (left instanceof StructType a && right instanceof StructType b && a.length() == b.length()) {
            for (int i = 0; i < a.length(); i++) {
                if (!a.at(i).getName().equalsIgnoreCase(b.at(i).getName())
                        || a.at(i).isNullable() != b.at(i).isNullable()
                        || !sameShape(a.at(i).getDataType(), b.at(i).getDataType())) {
                    return false;
                }
            }
            return true;
        }
        if (left instanceof ArrayType a && right instanceof ArrayType b) {
            return a.containsNull() == b.containsNull() && sameShape(a.getElementType(), b.getElementType());
        }
        if (left instanceof MapType a && right instanceof MapType b) {
            return a.isValueContainsNull() == b.isValueContainsNull()
                    && sameShape(a.getKeyType(), b.getKeyType()) && sameShape(a.getValueType(), b.getValueType());
        }
        return left.equals(right);
    }

    static void modifyColumnComment(Engine engine, String path, String tableId, ConnectorColumnPath column,
            String comment) {
        modifyColumnComment(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), column, comment);
    }

    static void modifyColumnComment(DeltaKernelCompat.AlterTarget target, ConnectorColumnPath path, String comment) {
        DeltaKernelCompat.editExistingSchema(target, snapshot -> editParent(snapshot, path, parent -> {
            int index = columnIndex(parent, path.getLeafName());
            return replace(parent, index, withComment(parent.at(index), comment));
        }));
    }

    private static StructField withComment(StructField old, String comment) {
        FieldMetadata.Builder metadata = FieldMetadata.builder().fromMetadata(old.getMetadata());
        if (comment == null || comment.isEmpty()) {
            metadata.remove("comment");
        } else {
            metadata.putString("comment", comment);
        }
        return old.withNewMetadata(metadata.build());
    }

    private static StructType editParent(Snapshot snapshot, ConnectorColumnPath path,
            UnaryOperator<StructType> edit) {
        return edit(snapshot, path, edit, null, false);
    }

    private static StructType edit(Snapshot snapshot, ConnectorColumnPath path, UnaryOperator<StructType> edit,
            UnaryOperator<StructField> editElement, boolean dropping) {
        return (StructType) descend(snapshot.getSchema(), path, 0, edit, editElement, dropping);
    }

    // Only rebuild the path to the leaf. In particular, array/map children may carry their own type changes.
    private static DataType descend(DataType type, ConnectorColumnPath path, int depth,
            UnaryOperator<StructType> edit, UnaryOperator<StructField> editElement, boolean dropping) {
        String name = path.getParts().get(depth);
        boolean leaf = depth == path.getParts().size() - 1;
        if (type instanceof StructType struct) {
            if (leaf) {
                return edit.apply(struct);
            }
            int index = columnIndex(struct, name);
            StructField field = struct.at(index);
            return replace(struct, index,
                    field.withDataType(descend(field.getDataType(), path, depth + 1, edit, editElement, dropping)));
        }
        if (leaf && editElement == null) {
            throw new DorisConnectorException("Expected a Delta Lake struct field at " + path);
        }
        UnaryOperator<StructField> child = field -> leaf ? editElement.apply(field)
                : field.withDataType(descend(field.getDataType(), path, depth + 1, edit, editElement, dropping));
        if (type instanceof ArrayType array && "element".equalsIgnoreCase(name)) {
            return new ArrayType(child.apply(array.getElementField()));
        }
        if (type instanceof MapType map) {
            if ("value".equalsIgnoreCase(name)) {
                return new MapType(map.getKeyField(), child.apply(map.getValueField()));
            }
            if ("key".equalsIgnoreCase(name)) {
                if (dropping) {
                    // Two distinct keys could become equal in historical files.
                    throw new DorisConnectorException("Cannot drop a field from a Delta Lake MAP key: " + path);
                }
                StructField key = child.apply(map.getKeyField());
                if (key.isNullable()) {
                    throw new DorisConnectorException("Delta Lake MAP key cannot be nullable: " + path);
                }
                DeltaLakeTypeMapping.validateMapKey(key.getDataType());
                return new MapType(key, map.getValueField());
            }
        }
        throw new DorisConnectorException("Invalid Delta Lake column path " + path + " at " + name);
    }

    private static StructType replace(StructType parent, int index, StructField field) {
        List<StructField> fields = new ArrayList<>(parent.fields());
        fields.set(index, field);
        return new StructType(fields);
    }

    private static int insertionPoint(StructType schema, ConnectorColumnPosition position) {
        return position.isFirst() ? 0 : columnIndex(schema, position.getAfterColumn()) + 1;
    }

    static void setTableProperties(Engine engine, String path, String tableId, Map<String, String> properties) {
        setTableProperties(DeltaKernelCompat.AlterTarget.filesystem(engine, path, tableId), properties);
    }

    static void setTableProperties(DeltaKernelCompat.AlterTarget target, Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            throw new DorisConnectorException("Delta Lake SET PROPERTIES requires at least one property");
        }
        // Clustering is a domain action, not a table configuration key. Resolve names after each OCC reload.
        Map<String, String> values = new LinkedHashMap<>(properties);
        String clustering = null;
        for (var entry : properties.entrySet()) {
            if (DeltaLakeDdl.CLUSTERING_COLUMNS.equalsIgnoreCase(entry.getKey())) {
                if (clustering != null || entry.getValue() == null) {
                    throw new DorisConnectorException("Invalid or repeated " + DeltaLakeDdl.CLUSTERING_COLUMNS);
                }
                clustering = values.remove(entry.getKey());
            }
        }
        List<String> keys = clustering == null ? null : clustering.isBlank() ? List.of()
                : DeltaLakeDdl.clusteringNames(clustering);
        DeltaKernelCompat.updateProperties(target, DeltaLakeDdl.validatedProperties(values), keys);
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
