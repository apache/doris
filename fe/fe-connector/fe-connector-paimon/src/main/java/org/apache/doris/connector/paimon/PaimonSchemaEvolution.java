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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.schema.external.TArrayField;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;
import org.apache.doris.thrift.schema.external.TMapField;
import org.apache.doris.thrift.schema.external.TNestedField;
import org.apache.doris.thrift.schema.external.TSchema;
import org.apache.doris.thrift.schema.external.TStructField;

import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/** Builds and serializes the schema dictionary for native file readers. */
final class PaimonSchemaEvolution {
    private PaimonSchemaEvolution() {
    }

    // Legacy parity: current_schema_id is the -1 sentinel ("latest"); the current/target schema is
    // also pushed into history_schema_info under this key (PaimonScanNode.doInitialize -> -1L).
    private static final long CURRENT_SCHEMA_ID = -1L;

    /**
     * FIX-SCHEMA-EVOLUTION (B-1a): builds the native-reader schema dictionary
     * ({@code current_schema_id} + {@code history_schema_info}) for {@code table} and serializes it for
     * transport via the scan-node props (see {@code paimon.schema_evolution}).
     *
     * <p>Returns empty for non-{@link FileStoreTable}s (paimon system tables such as {@code audit_log} /
     * {@code binlog} read via JNI and never consult {@code history_schema_info}). The carrier is a
     * throwaway {@link TFileScanRangeParams} (the exact thrift target), so
     * {@link #applySchemaEvolutionParam} only has to copy the two fields back.</p>
     *
     * <p>Parity with legacy {@code PaimonScanNode}: {@code current_schema_id = -1} and the current/target
     * schema is pushed under that sentinel. Crucially the -1 entry's top-level field set is built from the
     * REQUESTED {@code columns} — the authoritative Doris slot list fe-core also turns into BE's
     * {@code base_ctx->column_names} — NOT from an independent paimon-SDK schema read. This restores the
     * legacy invariant ({@code PaimonScanNode.doInitialize} -> {@code ExternalUtil.initSchemaInfo(-1,
     * getTargetTable().getColumns())}): the -1 entry's names == the scan-slot names BY CONSTRUCTION, so
     * BE's {@code by_table_field_id} / {@code children_column_exists} lookup
     * ({@code table_schema_change_helper.h:166}) can never miss when the FE-cached schema and the
     * scan-time paimon schema skew. (CI 969249: a column added after the last snapshot was present in the
     * FE slots but absent from the resolved {@code table.schema()} read, so the old "build the -1 entry
     * from {@code table.schema()}" tripped the BE DCHECK and aborted the whole BE.) Each column's field id
     * and nested type are matched BY NAME against the resolved (snapshot-pinned for time-travel, latest
     * for plain) schema, with the fresh latest schema as a fallback (see
     * {@link #resolveCurrentSchemaFields}). Per-schema historical entries are added for every committed
     * schema id ({@link SchemaManager#listAllIds()}) so any native file's {@code schema_id} is covered (BE
     * fails loud — {@code "miss table/file schema info"} — if a referenced id is absent). Schema reads
     * that throw are allowed to propagate (fail loud, mirroring legacy {@code putHistorySchemaInfo}).</p>
     */
    static Optional<String> buildSchemaEvolutionParam(PaimonSchemaAtMemo schemaAtMemo,
            PaimonTableHandle handle, Table table,
            List<ConnectorColumnHandle> columns) {
        if (!(table instanceof FileStoreTable)) {
            return Optional.empty();
        }
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        SchemaManager schemaManager = fileStoreTable.schemaManager();

        List<TSchema> history = new ArrayList<>();
        // Current/target schema under the -1 sentinel, keyed off the REQUESTED columns (see javadoc). Its
        // top-level names are case-preserved (paimon-cased): BE keys the table-side StructNode by these names
        // VERBATIM and the native reader looks them up by the case-preserved Doris slot name (#65094 read-path
        // alignment — the slots from getColumnHandles now keep their paimon case). Nested + historical names
        // stay paimon-cased (legacy PaimonUtil.getSchemaInfo). NOT memoized: it reads the LIVE
        // table.schema()/latest() and is keyed off the requested columns, not a committed schema id.
        history.add(buildSchemaInfo(CURRENT_SCHEMA_ID,
                resolveCurrentSchemaFields(fileStoreTable, schemaManager, columns, handle.getTopnLazyColumns()),
                false));
        // One entry per committed schema id so every native file's schema_id resolves. The EMISSION is
        // unchanged (still every listAllIds() id -> the dict always covers any file's schema_id -> no
        // BE-crash risk); only the per-id field READ is memoized (FIX-B-R2-be). A committed schemaId's
        // schema-<id> file is write-once, so the (handle, schemaId) cache value is immutable; the loader
        // keeps the DIRECT read (not catalogOps.schemaAt) and a read that throws propagates uncached
        // (fail-loud, mirroring legacy putHistorySchemaInfo).
        for (Long schemaId : schemaManager.listAllIds()) {
            List<DataField> fields = schemaAtMemo.getOrLoad(handle, schemaId, () -> {
                TableSchema ts = schemaManager.schema(schemaId);
                return new PaimonCatalogOps.PaimonSchemaSnapshot(
                        ts.fields(), ts.partitionKeys(), ts.primaryKeys());
            }).fields();
            history.add(buildSchemaInfo(schemaId, fields, false));
        }
        return Optional.of(encodeSchemaEvolution(CURRENT_SCHEMA_ID, history));
    }

    /**
     * Resolves the current/target (-1 entry) field list from the requested {@code columns}, matching each
     * to a paimon {@link DataField} BY NAME (case-insensitive). The resolved (snapshot-pinned) schema wins
     * on a name collision so a time-travel read keys the pinned column names (and a renamed column resolves
     * its pinned id before ever reaching the fallback); the fresh latest schema is consulted as a fallback
     * so a column added after the last snapshot — present in the FE slots but lagging the resolved table
     * instance (CI 969249) — is still carried with its real field id (an add-only column is then absent
     * from older files and BE fills it NULL, the correct result). Keying off the requested columns rather
     * than a paimon schema read is what guarantees the -1 entry's names equal BE's scan-slot names, the
     * legacy invariant the field-id matcher relies on. When {@code columns} is empty (e.g. a count-only
     * scan with no projected slots) there is nothing to mismatch, so it falls back to the resolved
     * schema's fields. Fails loud if a requested column is in neither schema (a genuine FE/connector
     * inconsistency) rather than silently dropping it.
     */
    private static List<DataField> resolveCurrentSchemaFields(FileStoreTable table,
            SchemaManager schemaManager, List<ConnectorColumnHandle> columns, List<String> lazyColumns) {
        List<String> columnNames = new ArrayList<>(columns == null ? 0 : columns.size());
        if (columns != null) {
            for (ConnectorColumnHandle handle : columns) {
                PaimonColumnHandle paimonColumn = (PaimonColumnHandle) handle;
                if (!paimonColumn.isMetadataColumn()) {
                    columnNames.add(paimonColumn.getName());
                }
            }
        }
        // RowIdFetcher reuses the scan schema dictionary for columns absent from the first read.
        columnNames.addAll(lazyColumns);
        List<DataField> latestFields = schemaManager.latest()
                .map(TableSchema::fields).orElse(Collections.emptyList());
        return selectCurrentSchemaFields(table.schema().fields(), latestFields, columnNames);
    }

    /**
     * Pure field-selection core of {@link #resolveCurrentSchemaFields} (package-private for unit testing).
     * Returns one {@link DataField} per requested {@code columnNames}, matched case-insensitively against
     * {@code resolvedFields} first (so the snapshot-pinned schema wins, keeping time-travel + rename
     * correct) then {@code latestFields} (so an add-column-after-snapshot column the resolved instance lags
     * is still carried with its real field id). Empty {@code columnNames} (count-only scan) -> the resolved
     * fields unchanged. Throws if a requested column is in neither schema (fail loud, not silent drop).
     */
    static List<DataField> selectCurrentSchemaFields(List<DataField> resolvedFields,
            List<DataField> latestFields, List<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            return resolvedFields;
        }
        Map<String, DataField> byName = new HashMap<>();
        // Latest first, resolved second so the resolved (snapshot-pinned) field wins on a name collision.
        for (DataField f : latestFields) {
            byName.put(f.name().toLowerCase(Locale.ROOT), f);
        }
        for (DataField f : resolvedFields) {
            byName.put(f.name().toLowerCase(Locale.ROOT), f);
        }
        List<DataField> currentFields = new ArrayList<>(columnNames.size());
        for (String name : columnNames) {
            DataField field = byName.get(name.toLowerCase(Locale.ROOT));
            if (field == null) {
                throw new RuntimeException("paimon schema-evolution: requested column '" + name
                        + "' not found in the resolved or latest schema");
            }
            currentFields.add(field);
        }
        return currentFields;
    }

    /**
     * Serializes the schema dictionary into a base64 TBinaryProtocol blob, carried by a throwaway
     * {@link TFileScanRangeParams} (the exact thrift target so {@link #applySchemaEvolutionParam} only
     * copies the two fields back). Package-private static for round-trip unit testing.
     */
    static String encodeSchemaEvolution(long currentSchemaId, List<TSchema> history) {
        TFileScanRangeParams carrier = new TFileScanRangeParams();
        carrier.setCurrentSchemaId(currentSchemaId);
        carrier.setHistorySchemaInfo(history);
        try {
            byte[] bytes = new TSerializer(new TBinaryProtocol.Factory()).serialize(carrier);
            return Base64.getEncoder().encodeToString(bytes);
        } catch (Exception | LinkageError e) {
            // Catch LinkageError (e.g. IncompatibleClassChangeError from a thrift classloader split) too:
            // wrapped as a RuntimeException it surfaces as a clean per-query failure instead of escaping
            // the connection handler as an uncaught Error and killing the whole mysql session.
            throw new RuntimeException("Failed to serialize paimon schema-evolution info", e);
        }
    }

    static void applySchemaEvolutionParam(TFileScanRangeParams params, String encoded) {
        try {
            byte[] bytes = Base64.getDecoder().decode(encoded);
            TFileScanRangeParams carrier = new TFileScanRangeParams();
            new TDeserializer(new TBinaryProtocol.Factory()).deserialize(carrier, bytes);
            if (carrier.isSetCurrentSchemaId()) {
                params.setCurrentSchemaId(carrier.getCurrentSchemaId());
            }
            if (carrier.isSetHistorySchemaInfo()) {
                params.setHistorySchemaInfo(carrier.getHistorySchemaInfo());
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to apply paimon schema-evolution info to scan params", e);
        }
    }

    /**
     * Builds one {@link TSchema} (schema id + root struct) from a paimon schema's top-level fields.
     * Port of legacy {@code PaimonUtil.getSchemaInfo(TableSchema)} that emits only what BE's field-id
     * matcher consumes ({@code TField.id} / {@code name} / a nested-vs-scalar {@code type.type} tag) —
     * no Doris {@code Type} / {@code toColumnTypeThrift} needed (verified against
     * {@code be/src/format/table/table_schema_change_helper.cpp}).
     *
     * <p>{@code lowercaseTopLevelNames} lowercases ONLY the top-level field names (not nested struct
     * fields) when set. Post-#65094 (read-path case alignment) both the current/target (-1) and historical
     * entries pass {@code false}: top-level names stay case-preserved (paimon-cased) to byte-match the
     * case-preserving Doris slot names BE keys by (the {@code getColumnHandles} slots + {@code parseSchema}
     * now keep their remote case), while nested struct field names are always paimon-cased
     * ({@code PaimonUtil.paimonTypeToDorisType} keeps them).</p>
     */
    static TSchema buildSchemaInfo(long schemaId, List<DataField> fields, boolean lowercaseTopLevelNames) {
        TSchema tSchema = new TSchema();
        tSchema.setSchemaId(schemaId);
        tSchema.setRootField(buildStructField(fields, lowercaseTopLevelNames));
        return tSchema;
    }

    private static TStructField buildStructField(List<DataField> fields, boolean lowercaseNames) {
        TStructField structField = new TStructField();
        for (DataField field : fields) {
            // Field id + name are the join keys BE uses to match file<->table columns (rename-safe).
            // Nested structs are always built paimon-cased (legacy parity) — only this level's names are
            // optionally lowercased.
            TField tField = buildField(field.type());
            // When lowercaseNames is set, lowercase the top-level name with the DEFAULT locale (NOT
            // Locale.ROOT — that would diverge from the slot names under a non-ROOT JVM default locale).
            // Post-#65094 production passes false, so the name is emitted case-preserved to byte-match the
            // Doris slot names BE looks up (same casing PaimonConnectorMetadata column mapping produces).
            tField.setName(lowercaseNames ? field.name().toLowerCase() : field.name());
            tField.setId(field.id());
            TFieldPtr fieldPtr = new TFieldPtr();
            fieldPtr.setFieldPtr(tField);
            structField.addToFields(fieldPtr);
        }
        return structField;
    }

    private static TField buildField(DataType dataType) {
        TField field = new TField();
        field.setIsOptional(dataType.isNullable());
        // Paimon uses the same unannotated INT96 encoding for high-precision TIMESTAMP and
        // TIMESTAMP_LTZ, so the table schema is the only reliable discriminator.
        switch (dataType.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                field.setTimestampIsAdjustedToUtc(false);
                break;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                field.setTimestampIsAdjustedToUtc(true);
                break;
            default:
                break;
        }
        TColumnType columnType = new TColumnType();
        TNestedField nestedField = new TNestedField();
        switch (dataType.getTypeRoot()) {
            case ARRAY: {
                columnType.setType(TPrimitiveType.ARRAY);
                TArrayField arrayField = new TArrayField();
                TFieldPtr itemPtr = new TFieldPtr();
                itemPtr.setFieldPtr(buildField(((ArrayType) dataType).getElementType()));
                arrayField.setItemField(itemPtr);
                nestedField.setArrayField(arrayField);
                field.setNestedField(nestedField);
                break;
            }
            case MAP: {
                columnType.setType(TPrimitiveType.MAP);
                MapType mapType = (MapType) dataType;
                TMapField mapField = new TMapField();
                TFieldPtr keyPtr = new TFieldPtr();
                keyPtr.setFieldPtr(buildField(mapType.getKeyType()));
                mapField.setKeyField(keyPtr);
                TFieldPtr valuePtr = new TFieldPtr();
                valuePtr.setFieldPtr(buildField(mapType.getValueType()));
                mapField.setValueField(valuePtr);
                nestedField.setMapField(mapField);
                field.setNestedField(nestedField);
                break;
            }
            case ROW: {
                columnType.setType(TPrimitiveType.STRUCT);
                // Nested struct field names stay paimon-cased (legacy PaimonUtil.paimonTypeToDorisType).
                nestedField.setStructField(buildStructField(((RowType) dataType).getFields(), false));
                field.setNestedField(nestedField);
                break;
            }
            default:
                // Scalar: BE reads type.type only as a nested-vs-scalar discriminator (it never inspects
                // the specific scalar tag in the field-id path), so a single placeholder is sufficient and
                // avoids replicating the full paimon->Doris primitive mapping.
                columnType.setType(TPrimitiveType.STRING);
                break;
        }
        field.setType(columnType);
        return field;
    }
}
