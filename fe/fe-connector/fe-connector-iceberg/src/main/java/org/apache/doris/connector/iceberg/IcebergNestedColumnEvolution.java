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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * Executes #65329 NESTED (dotted-path) column schema evolution on an iceberg {@link Table}: resolving a neutral
 * {@link ConnectorColumnPath} down a struct / list-element / map-value chain, then staging the matching
 * {@link UpdateSchema} operations and committing them.
 *
 * <p>A faithful, iron-law-clean port of the legacy fe-core {@code IcebergMetadataOps} nested-schema methods
 * (path resolver, nested struct-field validation, position application, identifier-field fixup, collection
 * pseudo-field comment rejection). The legacy code diffed iceberg-old vs Doris-new types; here the requested
 * type is pre-built into an iceberg {@link Type} by {@link IcebergSchemaBuilder#buildColumnType} (carried on the
 * {@link IcebergColumnChange}), so this class only ever touches iceberg + neutral SPI types — never a Doris type.
 * Every failure is raised as a {@link DorisConnectorException} (the caller maps it to a {@code DdlException}).</p>
 *
 * <p><b>No partial commit:</b> every entry point validates before its single metadata commit, so any
 * validation/resolution throw aborts the whole change before anything is committed (legacy parity).</p>
 *
 * <p>The TOP-LEVEL (flat) column ops stay on {@link IcebergCatalogOps}, but they share this class's name
 * resolution and validators — iceberg matches field names case-SENSITIVELY while Doris column names are
 * case-insensitive, so both arms must agree. See {@link #validateNoCaseInsensitiveSiblingCollision},
 * {@link #validateNoCaseInsensitiveTopLevelCollisions} and {@link #renameTopLevelColumn}.</p>
 */
public final class IcebergNestedColumnEvolution {

    private static final String REST_DROP_FENCE_PREFIX = "_doris_schema_drop_fence_";

    private IcebergNestedColumnEvolution() {
    }

    /**
     * Adds a nested field at {@code path} (its parent struct plus the new leaf name). The parent must resolve to a
     * struct; the new leaf must not case-insensitively collide with an existing sibling. {@code position} places
     * the new field within its parent struct ({@code null} appends at the end).
     */
    public static void addColumn(Table table, ConnectorColumnPath path, IcebergColumnChange column,
            ConnectorColumnPosition position) {
        Schema schema = table.schema();
        ResolvedColumnPath parentPath = resolveColumnPath(schema, path.getParentPath(), "add");
        if (!parentPath.getType().isStructType()) {
            throw new DorisConnectorException("Parent column path '" + path.getParentPath().getFullPath()
                    + "' is not a struct in Iceberg table: " + table.name());
        }
        validateNoCaseInsensitiveSiblingCollision(parentPath.getType().asStructType(),
                parentPath.getFullPath(), path.getLeafName(), null, "add");

        UpdateSchema updateSchema = table.updateSchema();
        updateSchema.addColumn(parentPath.getFullPath(), path.getLeafName(), column.getType(), column.getComment());
        if (position != null) {
            applyPosition(updateSchema, position, childPath(parentPath.getColumnPath(), path.getLeafName()),
                    schema, "add");
        }
        updateSchema.commit();
    }

    /** Drops the nested field at {@code path}; its parent must resolve to a struct that contains the leaf. */
    public static void dropColumn(Table table, ConnectorColumnPath path) {
        dropColumnSafely(table, path, true);
    }

    static void dropTopLevelColumn(Table table, String columnName) {
        dropColumnSafely(table, ConnectorColumnPath.of(columnName), false);
    }

    private static void dropColumnSafely(
            Table table, ConnectorColumnPath path, boolean nested) {
        TableOperations operations = ((HasTableOperations) table).operations();
        TableMetadata loaded = operations.current();
        if (loaded == null) {
            throw new DorisConnectorException("Cannot drop column from an unloaded Iceberg table: " + table.name());
        }
        ResolvedColumnPath loadedPath = resolveDropPath(loaded.schema(), path, nested);
        Set<Integer> loadedSubtreeIds = fieldSubtreeIds(loadedPath);

        TableMetadata base = operations.refresh();
        ResolvedColumnPath resolvedPath = validatePinnedDropIdentity(
                table.name(), path, nested, loaded, loadedSubtreeIds, base);
        validateNotUsedByRetainedPartitionSpec(base, resolvedPath);

        if (isRestTableOperations(operations)) {
            commitRestDropWithSpecFence(operations, table.name(), base, resolvedPath);
            return;
        }

        // A shared handle can advance after refresh. Stage the SDK's property and schema changes
        // against exactly the field IDs and partition history that we just validated.
        CapturingTableOperations capture = new CapturingTableOperations(operations, base);
        new BaseTable(capture, table.name()).updateSchema().deleteColumn(resolvedPath.getFullPath()).commit();
        TableOperations raw = operations;
        while (raw instanceof IcebergAuthenticatedTableOperations) {
            raw = ((IcebergAuthenticatedTableOperations) raw).delegate();
        }
        if (raw instanceof HadoopTableOperations && base.uuid() == null) {
            throw concurrentDropTargetChange(table.name(), path);
        }
        // Doris checks the persisted generation under its publication lock. A stock Hadoop
        // handle has no such lock, so check its full metadata here before calling the SDK.
        if (!(raw instanceof DorisHadoopCatalog.DorisTableOperations)) {
            TableMetadata persisted = TableMetadataParser.read(operations.io(), base.metadataFileLocation());
            if (!Objects.equals(base.uuid(), persisted.uuid())
                    || (raw instanceof HadoopTableOperations && !DorisHadoopCatalog.sameGeneration(base, persisted))) {
                throw concurrentDropTargetChange(table.name(), path);
            }
            if (base.metadataFileLocation().matches(".*/metadata/v[0-9]+[.](gz[.])?metadata[.]json([.]gz)?")
                    && operations.refresh() != base) {
                throw new CommitFailedException("Hadoop metadata advanced for %s", table.name());
            }
        }
        operations.commit(base, capture.committed());
    }

    private static void commitRestDropWithSpecFence(
            TableOperations operations, String tableName, TableMetadata base, ResolvedColumnPath resolvedPath) {
        if (base.formatVersion() < 2) {
            throw new DorisConnectorException(
                    "Cannot safely drop a column from a format-v1 Iceberg REST table: " + tableName);
        }

        Set<Integer> droppedFieldIds = fieldSubtreeIds(resolvedPath);
        String fenceSource = findRestFenceSource(base, droppedFieldIds);
        if (fenceSource == null) {
            throw new DorisConnectorException(
                    "Cannot safely fence a column drop in Iceberg REST table: " + tableName);
        }
        String fenceName = newRestFenceName(base);

        // Validation proved that no retained spec references the drop target, so any concurrent new reference
        // must allocate a partition field ID. Adding a distinct void field makes REST assert that ID counter.
        CapturingTableOperations schemaCapture = new CapturingTableOperations(operations, base);
        new BaseTable(schemaCapture, tableName).updateSchema()
                .deleteColumn(resolvedPath.getFullPath()).commit();

        CapturingTableOperations fenceCapture = new CapturingTableOperations(operations, base);
        new BaseTable(fenceCapture, tableName).updateSpec()
                .addField(fenceName, Expressions.transform(fenceSource, Transforms.alwaysNull()))
                .addNonDefaultSpec().commit();

        TableMetadata.Builder combined = TableMetadata.buildFrom(base);
        schemaCapture.committed().changes().forEach(update -> update.applyTo(combined));
        fenceCapture.committed().changes().forEach(update -> update.applyTo(combined));
        // The durable fence must stay in metadata: removing its client-predicted spec ID could delete a
        // concurrently added spec after REST renumbers the fence during server-side rebase.
        operations.commit(base, combined.build());
    }

    private static String findRestFenceSource(TableMetadata metadata, Set<Integer> droppedFieldIds) {
        LinkedHashSet<Integer> candidates = new LinkedHashSet<>();
        metadata.specs().forEach(spec -> spec.fields().forEach(field -> candidates.add(field.sourceId())));
        candidates.addAll(metadata.schema().identifierFieldIds());
        collectStructPrimitiveFieldIds(metadata.schema().asStruct(), droppedFieldIds, candidates);

        return candidates.stream()
                .filter(id -> !droppedFieldIds.contains(id))
                .filter(id -> metadata.schema().findField(id) != null)
                .filter(id -> metadata.spec().fields().stream()
                        .noneMatch(field -> field.sourceId() == id && field.transform().isVoid()))
                .map(metadata.schema()::findColumnName)
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(null);
    }

    private static void collectStructPrimitiveFieldIds(
            Types.StructType struct, Set<Integer> droppedFieldIds, Set<Integer> candidates) {
        for (NestedField field : struct.fields()) {
            if (droppedFieldIds.contains(field.fieldId())) {
                continue;
            }
            if (field.type().isPrimitiveType()) {
                candidates.add(field.fieldId());
            } else if (field.type().isStructType()) {
                collectStructPrimitiveFieldIds(field.type().asStructType(), droppedFieldIds, candidates);
            }
        }
    }

    private static String newRestFenceName(TableMetadata metadata) {
        int suffix = metadata.lastAssignedPartitionId() + 1;
        String candidate = REST_DROP_FENCE_PREFIX + suffix;
        while (hasFieldOrPartitionName(metadata, candidate)) {
            candidate = REST_DROP_FENCE_PREFIX + ++suffix;
        }
        return candidate;
    }

    private static boolean hasFieldOrPartitionName(TableMetadata metadata, String candidate) {
        boolean fieldNameExists = TypeUtil.indexById(metadata.schema().asStruct()).values().stream()
                .anyMatch(field -> field.name().equalsIgnoreCase(candidate));
        return fieldNameExists || metadata.specs().stream().flatMap(spec -> spec.fields().stream())
                .anyMatch(field -> field.name().equalsIgnoreCase(candidate));
    }

    private static ResolvedColumnPath validatePinnedDropIdentity(
            String tableName, ConnectorColumnPath path, boolean nested, TableMetadata loaded,
            Set<Integer> loadedSubtreeIds, TableMetadata refreshed) {
        if (!Objects.equals(loaded.uuid(), refreshed.uuid())
                || (loaded.uuid() == null && loaded != refreshed)) {
            // UUID-less legacy metadata has no generation identity, so only the exact refreshed object can be
            // trusted; accepting a different object could retarget the DROP to a recreated table.
            throw concurrentDropTargetChange(tableName, path);
        }
        try {
            ResolvedColumnPath refreshedPath = resolveDropPath(refreshed.schema(), path, nested);
            // A parent DROP pins every descendant ID as well as the parent ID, preventing a same-path subtree
            // replacement from turning an old request into deletion of a newly created object.
            if (!loadedSubtreeIds.equals(fieldSubtreeIds(refreshedPath))) {
                throw concurrentDropTargetChange(tableName, path);
            }
            return refreshedPath;
        } catch (DorisConnectorException e) {
            throw concurrentDropTargetChange(tableName, path);
        }
    }

    private static ResolvedColumnPath resolveDropPath(
            Schema schema, ConnectorColumnPath path, boolean nested) {
        return nested
                ? validateNestedStructFieldPath(schema, path, "drop")
                : resolveColumnPath(schema, path, "drop");
    }

    private static Set<Integer> fieldSubtreeIds(ResolvedColumnPath path) {
        return new TreeSet<>(TypeUtil.indexById(Types.StructType.of(path.getField())).keySet());
    }

    private static DorisConnectorException concurrentDropTargetChange(
            String tableName, ConnectorColumnPath path) {
        return new DorisConnectorException("Iceberg table or drop target changed concurrently: "
                + tableName + "." + path.getFullPath());
    }

    private static boolean isRestTableOperations(TableOperations operations) {
        return "RESTTableOperations".equalsIgnoreCase(operations.getClass().getSimpleName());
    }

    private static void validateNotUsedByRetainedPartitionSpec(
            TableMetadata metadata, ResolvedColumnPath columnPath) {
        Set<Integer> droppedFieldIds = TypeUtil.indexById(
                Types.StructType.of(columnPath.getField())).keySet();
        // Every retained spec resolves partition types by source field ID against the current schema. Checking
        // the current spec too establishes that a later REST fence can detect any newly introduced reference.
        boolean usedByRetainedSpec = metadata.specs().stream()
                .anyMatch(spec -> spec.fields().stream().anyMatch(field ->
                        droppedFieldIds.contains(field.sourceId())));
        if (usedByRetainedSpec) {
            throw new DorisConnectorException(
                    "Cannot drop column which is used by an old partition spec or current retained partition spec: "
                            + columnPath.getFullPath());
        }
    }

    private static final class CapturingTableOperations implements TableOperations {
        private final TableOperations delegate;
        private TableMetadata current;
        private TableMetadata committed;

        private CapturingTableOperations(TableOperations delegate, TableMetadata base) {
            this.delegate = delegate;
            this.current = base;
        }

        private TableMetadata committed() {
            if (committed == null) {
                throw new IllegalStateException("Iceberg metadata update did not commit to the capture");
            }
            return committed;
        }

        @Override
        public TableMetadata current() {
            return current;
        }

        @Override
        public TableMetadata refresh() {
            return current;
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            if (base != current) {
                throw new IllegalStateException("Iceberg metadata capture committed from an unexpected base");
            }
            current = metadata;
            committed = metadata;
        }

        @Override
        public FileIO io() {
            return delegate.io();
        }

        @Override
        public EncryptionManager encryption() {
            return delegate.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName) {
            return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
            return delegate.locationProvider();
        }
    }

    /**
     * Renames the nested field at {@code path} to {@code newName} (a leaf name). Rejects a case-insensitive
     * collision with an existing sibling and preserves iceberg identifier-field paths across the rename.
     */
    public static void renameColumn(Table table, ConnectorColumnPath path, String newName) {
        Schema schema = table.schema();
        ResolvedColumnPath resolvedPath = validateNestedStructFieldPath(schema, path, "rename");
        ResolvedColumnPath parentPath = resolveColumnPath(schema, path.getParentPath(), "rename");
        validateNoCaseInsensitiveSiblingCollision(parentPath.getType().asStructType(),
                parentPath.getFullPath(), newName, resolvedPath.getField(), "rename");

        UpdateSchema updateSchema = table.updateSchema();
        applyRenameColumn(schema, updateSchema, resolvedPath, newName);
        updateSchema.commit();
    }

    /**
     * Modifies the nested field at {@code path} (type / comment / nullability), optionally repositioning it.
     * A primitive change is restricted to an iceberg-representable promotion; a complex change is diffed
     * field-by-field by {@link IcebergComplexTypeDiff}. {@code nullableSpecified} / {@code commentSpecified}
     * carry the #65329 "omit-preserves-metadata" semantics: an omitted nullability never widens the field, and
     * an omitted comment keeps the field's current doc.
     */
    public static void modifyColumn(Table table, ConnectorColumnPath path, IcebergColumnChange column,
            boolean nullableSpecified, boolean commentSpecified, ConnectorColumnPosition position) {
        Schema schema = table.schema();
        ResolvedColumnPath resolvedPath = resolveColumnPath(schema, path, "modify");
        NestedField currentCol = resolvedPath.getField();
        validateCollectionPseudoFieldComment(schema, resolvedPath, column.getComment(), commentSpecified);
        if (position != null) {
            validatePositionTarget(schema, resolvedPath.getColumnPath(), "modify");
        }

        String columnPath = resolvedPath.getFullPath();
        String targetComment = commentSpecified ? column.getComment() : currentCol.doc();
        UpdateSchema updateSchema = table.updateSchema();
        Type newType = column.getType();
        if (newType.isPrimitiveType()) {
            if (!currentCol.type().isPrimitiveType()) {
                throw new DorisConnectorException(
                        "Modify column type from complex to primitive is not supported: " + columnPath);
            }
            if (currentCol.isOptional() && !column.isNullable()) {
                throw new DorisConnectorException(
                        "Can not change nullable column " + columnPath + " to not null");
            }
            Type.PrimitiveType targetType = newType.asPrimitiveType();
            Type.PrimitiveType currentType = currentCol.type().asPrimitiveType();
            if (!currentType.equals(targetType) && !TypeUtil.isPromotionAllowed(currentType, targetType)) {
                throw new DorisConnectorException("Cannot change column type: " + columnPath + ": "
                        + currentType + " -> " + targetType);
            }
            if (!currentType.equals(targetType)) {
                updateSchema.updateColumn(columnPath, targetType, targetComment);
            } else if (!Objects.equals(currentCol.doc(), targetComment)) {
                updateSchema.updateColumnDoc(columnPath, targetComment);
            }
        } else {
            if (currentCol.type().isPrimitiveType()) {
                throw new DorisConnectorException(
                        "Modify column type from non-complex to complex is not supported: " + columnPath);
            }
            if (currentCol.isOptional() && !column.isNullable()) {
                throw new DorisConnectorException(
                        "Cannot change nullable column " + columnPath + " to not null");
            }
            IcebergComplexTypeDiff.apply(updateSchema, columnPath, currentCol.type(), newType,
                    column.getSourceType());
            if (!Objects.equals(currentCol.doc(), targetComment)) {
                updateSchema.updateColumnDoc(columnPath, targetComment);
            }
        }
        // #65329 omit-preserves: only widen NOT NULL -> nullable when nullability was explicitly specified.
        if (nullableSpecified && column.isNullable()) {
            updateSchema.makeColumnOptional(columnPath);
        }
        if (position != null) {
            applyPosition(updateSchema, position, resolvedPath.getColumnPath(), schema, "modify");
        }
        updateSchema.commit();
    }

    /**
     * Sets (or clears, with {@code null}/{@code ""}) the comment/doc of the field at {@code path}. Handles BOTH a
     * flat (single-part) and a nested path — this is the sole entry point for {@code MODIFY COLUMN ... COMMENT},
     * which has no flat SPI equivalent. A comment on a list-element or map-value pseudo-field is rejected.
     */
    public static void modifyColumnComment(Table table, ConnectorColumnPath path, String comment) {
        Schema schema = table.schema();
        ResolvedColumnPath resolvedPath = resolveColumnPath(schema, path, "modify comment");
        validateCollectionPseudoFieldComment(schema, resolvedPath, comment, true);

        UpdateSchema updateSchema = table.updateSchema();
        updateSchema.updateColumnDoc(resolvedPath.getFullPath(), comment == null ? "" : comment);
        updateSchema.commit();
    }

    // ------------------------------------------------------------------------------------------------------
    // Path resolution + validation (ported verbatim from legacy IcebergMetadataOps, ColumnPath -> the neutral
    // ConnectorColumnPath, UserException -> DorisConnectorException).
    // ------------------------------------------------------------------------------------------------------

    /**
     * Resolves {@code columnPath} against {@code schema}, descending struct fields (case-insensitive), list
     * elements (the {@code element} pseudo-field) and map values (the {@code value} pseudo-field; a map KEY
     * pseudo-field is rejected). Returns the canonical (case-preserved) dotted path, the resolved iceberg type
     * and the resolved {@link NestedField}. A missing part, a part under a primitive, or a mismatched
     * collection pseudo-field fails loud.
     */
    private static ResolvedColumnPath resolveColumnPath(Schema schema, ConnectorColumnPath columnPath,
            String operation) {
        Type currentType = schema.asStruct();
        NestedField currentField = null;
        String currentPath = "";
        List<String> canonicalParts = new ArrayList<>();
        for (String part : columnPath.getParts()) {
            if (!currentPath.isEmpty()) {
                currentPath += ".";
            }
            currentPath += part;

            if (currentType.isStructType()) {
                NestedField field = currentType.asStructType().caseInsensitiveField(part);
                if (field == null) {
                    throw new DorisConnectorException("Column path does not exist in Iceberg schema: "
                            + columnPath.getFullPath());
                }
                canonicalParts.add(field.name());
                currentField = field;
                currentType = field.type();
            } else if (currentType.isListType()) {
                Types.ListType listType = currentType.asListType();
                NestedField elementField = listType.field(listType.elementId());
                if (!elementField.name().equalsIgnoreCase(part)) {
                    throw new DorisConnectorException("Expected array element path at '" + currentPath
                            + "' for Iceberg column path: " + columnPath.getFullPath());
                }
                canonicalParts.add(elementField.name());
                currentField = elementField;
                currentType = listType.elementType();
            } else if (currentType.isMapType()) {
                Types.MapType mapType = currentType.asMapType();
                NestedField keyField = mapType.field(mapType.keyId());
                if (keyField.name().equalsIgnoreCase(part)) {
                    throw new DorisConnectorException("Cannot " + operation + " MAP key nested column: "
                            + columnPath.getFullPath());
                }
                NestedField valueField = mapType.field(mapType.valueId());
                if (!valueField.name().equalsIgnoreCase(part)) {
                    throw new DorisConnectorException("Expected map value path at '" + currentPath
                            + "' for Iceberg column path: " + columnPath.getFullPath());
                }
                canonicalParts.add(valueField.name());
                currentField = valueField;
                currentType = mapType.valueType();
            } else {
                throw new DorisConnectorException("Cannot resolve nested field under primitive column path: "
                        + columnPath.getFullPath());
            }
        }
        return new ResolvedColumnPath(ConnectorColumnPath.of(canonicalParts), currentType, currentField);
    }

    static NestedField findTopLevelField(Schema schema, String columnName) {
        return schema.asStruct().caseInsensitiveField(columnName);
    }

    static NestedField findModifyTarget(Schema schema, ConnectorColumnPath columnPath) {
        try {
            return resolveColumnPath(schema, columnPath, "modify").getField();
        } catch (DorisConnectorException ignored) {
            // Building a modify against the current type is best-effort and must not replace the original
            // type-build failure.
            return null;
        }
    }

    /**
     * Resolves {@code columnPath}'s parent (which must be a struct) and its leaf within that struct
     * (case-insensitive). Used by nested DROP / RENAME, which target an existing struct field.
     */
    private static ResolvedColumnPath validateNestedStructFieldPath(Schema schema, ConnectorColumnPath columnPath,
            String operation) {
        ResolvedColumnPath parentPath = resolveColumnPath(schema, columnPath.getParentPath(), operation);
        Type parentType = parentPath.getType();
        if (!parentType.isStructType()) {
            throw new DorisConnectorException("Parent column path '" + columnPath.getParentPath().getFullPath()
                    + "' is not a struct for Iceberg nested " + operation + ": " + columnPath.getFullPath());
        }
        NestedField field = parentType.asStructType().caseInsensitiveField(columnPath.getLeafName());
        if (field == null) {
            throw new DorisConnectorException(
                    "Column path does not exist in Iceberg schema: " + columnPath.getFullPath());
        }
        return new ResolvedColumnPath(childPath(parentPath.getColumnPath(), field.name()), field.type(), field);
    }

    private static ConnectorColumnPath childPath(ConnectorColumnPath parentPath, String childName) {
        List<String> parts = new ArrayList<>(parentPath.getParts());
        parts.add(childName);
        return ConnectorColumnPath.of(parts);
    }

    /**
     * Renames the TOP-LEVEL column {@code oldName} to {@code newName}. {@code oldName} is resolved
     * case-insensitively (iceberg's own {@code renameColumn} is case-sensitive and would report the column as
     * missing when the user types a different case than the iceberg field), then {@code newName} is checked
     * against the other top-level fields. Mirrors the legacy flat {@code IcebergMetadataOps.renameColumn}.
     */
    static void renameTopLevelColumn(Table table, String oldName, String newName) {
        Schema schema = table.schema();
        ResolvedColumnPath oldPath = resolveColumnPath(schema, ConnectorColumnPath.of(oldName), "rename");
        validateNoCaseInsensitiveSiblingCollision(schema.asStruct(), "", newName, oldPath.getField(), "rename");

        UpdateSchema updateSchema = table.updateSchema();
        applyRenameColumn(schema, updateSchema, oldPath, newName);
        updateSchema.commit();
    }

    /**
     * Rejects a batch of TOP-LEVEL columns that collides case-insensitively with an existing field or with
     * another column of the same request. Validates the whole batch before the caller stages anything, so a
     * partly-valid request commits nothing. Mirrors the legacy
     * {@code IcebergMetadataOps.validateNoCaseInsensitiveTopLevelCollisions}.
     */
    static void validateNoCaseInsensitiveTopLevelCollisions(Schema schema, List<IcebergColumnChange> columns) {
        Set<String> requestedNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (IcebergColumnChange column : columns) {
            validateNoCaseInsensitiveSiblingCollision(schema.asStruct(), "", column.getName(), null, "add");
            if (!requestedNames.add(column.getName())) {
                throw new DorisConnectorException("Cannot add column '" + column.getName()
                        + "': conflicts with another requested column (case-insensitive)");
            }
        }
    }

    /**
     * Rejects {@code targetName} when it case-insensitively collides with a sibling of {@code parentType} that
     * is not {@code sourceField} itself (the identity escape lets a pure re-casing rename through). An empty
     * {@code parentPath} addresses the table's top-level columns.
     */
    static void validateNoCaseInsensitiveSiblingCollision(Types.StructType parentType, String parentPath,
            String targetName, NestedField sourceField, String operation) {
        NestedField conflictingField = parentType.caseInsensitiveField(targetName);
        if (conflictingField != null
                && (sourceField == null || conflictingField.fieldId() != sourceField.fieldId())) {
            String targetPath = parentPath.isEmpty() ? targetName : parentPath + "." + targetName;
            String conflictingPath = parentPath.isEmpty()
                    ? conflictingField.name() : parentPath + "." + conflictingField.name();
            String columnDescription = parentPath.isEmpty() ? "column" : "nested column";
            throw new DorisConnectorException("Cannot " + operation + " " + columnDescription + " '" + targetPath
                    + "': conflicts with existing Iceberg field '" + conflictingPath + "' (case-insensitive)");
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // Column position (FIRST / AFTER) resolution against the pre-update schema.
    // ------------------------------------------------------------------------------------------------------

    private static void applyPosition(UpdateSchema updateSchema, ConnectorColumnPosition position,
            ConnectorColumnPath columnPath, Schema schema, String operation) {
        String columnName = columnPath.getFullPath();
        if (position.isFirst()) {
            updateSchema.moveFirst(columnName);
        } else {
            updateSchema.moveAfter(columnName, getPositionReferencePath(schema, columnPath, position, operation));
        }
    }

    static void applyTopLevelPosition(UpdateSchema updateSchema, ConnectorColumnPosition position,
            String columnName, Schema schema, String operation) {
        if (position != null) {
            applyPosition(updateSchema, position, ConnectorColumnPath.of(columnName), schema, operation);
        }
    }

    private static String getPositionReferencePath(Schema schema, ConnectorColumnPath columnPath,
            ConnectorColumnPosition position, String operation) {
        if (position == null || position.isFirst()) {
            return null;
        }
        ConnectorColumnPath referencePath = columnPath.isNested()
                ? childPath(columnPath.getParentPath(), position.getAfterColumn())
                : ConnectorColumnPath.of(position.getAfterColumn());
        return resolveColumnPath(schema, referencePath, operation).getFullPath();
    }

    private static void validatePositionTarget(Schema schema, ConnectorColumnPath columnPath, String operation) {
        if (!columnPath.isNested()) {
            return;
        }
        ResolvedColumnPath parentPath = resolveColumnPath(schema, columnPath.getParentPath(), operation);
        if (!parentPath.getType().isStructType()) {
            throw new DorisConnectorException("Cannot apply column position to '" + columnPath.getFullPath()
                    + "': parent column path '" + parentPath.getFullPath() + "' is not a struct");
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // Rename with iceberg identifier-field path fixup.
    // ------------------------------------------------------------------------------------------------------

    private static void applyRenameColumn(Schema schema, UpdateSchema updateSchema,
            ResolvedColumnPath oldPath, String newName) {
        String oldFullPath = oldPath.getFullPath();
        ConnectorColumnPath renamedPath = oldPath.getColumnPath().isNested()
                ? childPath(oldPath.getColumnPath().getParentPath(), newName)
                : ConnectorColumnPath.of(newName);
        String renamedFullPath = renamedPath.getFullPath();
        boolean identifierFieldRenamed = false;
        Set<String> renamedIdentifierFields = new TreeSet<>();
        int renamedFieldId = oldPath.getField().fieldId();
        // Iceberg does not preserve full identifier paths when an identifier field or one of its ancestors is
        // renamed. Use field identity so dotted sibling names are not mistaken for descendants.
        for (int identifierFieldId : schema.identifierFieldIds()) {
            String identifierField = schema.findColumnName(identifierFieldId);
            boolean isRenamedField = identifierFieldId == renamedFieldId;
            boolean isDescendant = TypeUtil.ancestorFields(schema, identifierFieldId).stream()
                    .anyMatch(field -> field.fieldId() == renamedFieldId);
            if (isRenamedField || isDescendant) {
                renamedIdentifierFields.add(renamedFullPath + identifierField.substring(oldFullPath.length()));
                identifierFieldRenamed = true;
            } else {
                renamedIdentifierFields.add(identifierField);
            }
        }

        updateSchema.renameColumn(oldFullPath, newName);
        if (identifierFieldRenamed) {
            updateSchema.setIdentifierFields(renamedIdentifierFields);
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // Collection pseudo-field comment rejection.
    // ------------------------------------------------------------------------------------------------------

    private static void validateCollectionPseudoFieldComment(Schema schema, ResolvedColumnPath resolvedPath,
            String comment, boolean commentSpecified) {
        if (!resolvedPath.getColumnPath().isNested()
                || (!commentSpecified && (comment == null || comment.isEmpty()))) {
            return;
        }
        ResolvedColumnPath parentPath = resolveColumnPath(
                schema, resolvedPath.getColumnPath().getParentPath(), "modify comment");
        if (parentPath.getType().isListType() || parentPath.getType().isMapType()) {
            throw new DorisConnectorException(
                    "Iceberg does not support comments on collection element or value fields: "
                            + resolvedPath.getFullPath());
        }
    }

    /**
     * The canonical (case-preserved) dotted path, the resolved iceberg type and {@link NestedField} for a
     * resolved {@link ConnectorColumnPath}. Mirrors the legacy {@code IcebergMetadataOps.ResolvedColumnPath}.
     */
    private static final class ResolvedColumnPath {
        private final ConnectorColumnPath columnPath;
        private final Type type;
        private final NestedField field;

        private ResolvedColumnPath(ConnectorColumnPath columnPath, Type type, NestedField field) {
            this.columnPath = columnPath;
            this.type = type;
            this.field = field;
        }

        private ConnectorColumnPath getColumnPath() {
            return columnPath;
        }

        private String getFullPath() {
            return columnPath.getFullPath();
        }

        private Type getType() {
            return type;
        }

        private NestedField getField() {
            return field;
        }
    }
}
