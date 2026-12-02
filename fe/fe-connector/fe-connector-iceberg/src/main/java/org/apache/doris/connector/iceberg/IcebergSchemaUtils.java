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

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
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
import java.util.Set;

/**
 * Builds the native-reader schema dictionary ({@code current_schema_id} + {@code history_schema_info}) so BE
 * matches file&harr;table columns BY FIELD ID across schema evolution (rename/reorder), instead of falling
 * back to NAME matching (which silently reads NULL/garbage for renamed columns) or DCHECK-aborting the whole
 * BE on a missing column. Self-contained iceberg&rarr;thrift port of legacy {@code IcebergScanNode.create
 * ScanRangeLocations} + {@code ExternalUtil.initSchemaInfoFor{All,Pruned}Column} + {@code extractNameMapping}
 * (mirrors {@code IcebergPartitionUtils}/{@code IcebergPredicateConverter}; zero fe-core import).
 *
 * <p><b>Iceberg vs paimon (the load-bearing divergence)</b>: iceberg emits exactly ONE schema entry
 * ({@code current_schema_id = -1}). BE reads the FILE field ids straight from the parquet/orc file metadata
 * ({@code iceberg_reader.cpp by_parquet_field_id} / {@code by_orc_field_id}) and matches them by equality to
 * this single table-side entry. Because iceberg field ids are permanent invariants, NO per-file
 * {@code schema_id} is looked up (legacy emits only the {@code -1} entry too) — unlike paimon/hudi
 * ({@code by_table_field_id}), which match the FE-supplied file schema and therefore need a per-committed-id
 * history. See {@code designs/P6-T06-iceberg-scan-fieldid-design.md} §0/§1.</p>
 *
 * <p>The {@code -1} entry is keyed off the REQUESTED columns (= the authoritative Doris scan slots), so its
 * top-level names == the BE scan-slot names BY CONSTRUCTION — the invariant BE's {@code StructNode}
 * {@code children_column_exists} DCHECK relies on (CI #969249). Per-field {@code name_mapping} (from the
 * table's {@code schema.name-mapping.default}) is carried for BE's old-file fallback
 * ({@code by_parquet_field_id_with_name_mapping}). Each {@code TField} carries only what BE's field-id path
 * consumes — {@code id} / {@code name} / the mapped Doris column type / {@code name_mapping} — and, faithful
 * to legacy {@code ExternalUtil}, an {@code id}/{@code name} at EVERY nesting level (array element, map
 * key/value, struct child), unlike paimon which omits them on collection elements. The scalar type is also
 * required when BE parses an Iceberg initial default or resolves a promoted equality-delete field. A
 * timestamptz field also carries {@code timestamp_is_adjusted_to_utc}, which BE needs to read INT96 as an
 * instant.</p>
 */
public final class IcebergSchemaUtils {

    private static final Logger LOG = LogManager.getLogger(IcebergSchemaUtils.class);

    // Legacy parity: current_schema_id is the -1 sentinel ("latest"); the current/target schema is also
    // pushed into history_schema_info under this id (IcebergScanNode.createScanRangeLocations -> -1L).
    static final long CURRENT_SCHEMA_ID = -1L;

    // Iceberg v3 row-lineage metadata columns (_row_id / _last_updated_sequence_number). Names + reserved field
    // ids MIRROR IcebergConnectorMetadata's constants (a fe-core contract test pins those to
    // IcebergUtils.ICEBERG_ROW_ID_COL / ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL + the reserved ids). They are
    // never in schema.columns(), yet are projected as GENERATED BE scan slots -> they must be appended to the
    // dict for a format-version >= 3 table so BE's StructNode children map carries them (else the ParquetReader,
    // which iterates column_names unconditionally, does children.at("_row_id") -> std::out_of_range and SIGABRTs
    // the whole BE). See appendRowLineageFields.
    static final String ICEBERG_ROW_ID_COL = "_row_id";
    static final String ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL = "_last_updated_sequence_number";
    static final int ICEBERG_ROW_ID_FIELD_ID = 2147483540;
    static final int ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2147483539;
    static final int ICEBERG_ROW_LINEAGE_MIN_VERSION = 3;

    private static final Base64.Encoder BASE64_ENCODER = Base64.getEncoder();

    private IcebergSchemaUtils() {
    }

    /**
     * Verifies that the physical schema can be exposed together with Iceberg's row-lineage metadata columns.
     * {@link MetadataColumns#schemaWithRowLineage(Schema)} is the authority for the combined schema, including
     * its requirement that field names are unique and field ids match.
     */
    static void validateRowLineageSchema(Schema schema) {
        try {
            MetadataColumns.schemaWithRowLineage(schema);
        } catch (ValidationException | IllegalArgumentException e) {
            throw new DorisConnectorException(
                    "Cannot expose Iceberg row lineage columns with the current table schema: " + e.getMessage(), e);
        }

        // Iceberg field names are case-sensitive, while Doris resolves identifiers case-insensitively.
        // Preserve Doris's stronger CREATE and ADD/RENAME contract at this connector boundary.
        for (Types.NestedField field : schema.columns()) {
            if (MetadataColumns.ROW_ID.name().equalsIgnoreCase(field.name())
                    || MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name().equalsIgnoreCase(field.name())) {
                throw new DorisConnectorException("Cannot expose Iceberg row lineage columns with the current table "
                        + "schema: column " + field.name() + " conflicts with reserved row lineage name");
            }
        }
    }

    /**
     * Orchestrator: build the schema dictionary for {@code table} keyed off the requested column names and
     * serialize it for transport via the scan-node props. {@code requestedColumnNames} is the pruned
     * scan-slot list ({@code PluginDrivenScanNode} hands the provider the requested columns); an empty list
     * (count-only scan / no column handles) falls back to all top-level schema columns.
     */
    static String encodeSchemaEvolutionProp(Table table, List<String> requestedColumnNames) {
        return encodeSchemaEvolutionProp(table, table.schema(), requestedColumnNames, false, false, false);
    }

    /**
     * Like {@link #encodeSchemaEvolutionProp(Table, List)} but builds the dictionary from an explicit
     * {@code dictSchema} (the latest schema for a normal read, or a historical schema for a time-travel read —
     * T07 Option A passes the PINNED schema with an empty {@code requestedColumnNames} so the dict covers every
     * BE scan slot). The name mapping is still read from {@code table} (it is table-level, not schema-versioned).
     *
     * <p>{@code appendRowLineage} (set by the caller when the table format-version &gt;= 3) appends the iceberg
     * v3 row-lineage columns ({@code _row_id} / {@code _last_updated_sequence_number}) to the dict root. They are
     * GENERATED BE scan slots (so they reach BE {@code column_names}) but are NOT in {@code schema.columns()}, so
     * without this the BE {@code StructNode} children map misses them and the ParquetReader's unconditional
     * {@code children.at("_row_id")} {@code std::out_of_range}-SIGABRTs the whole BE. See
     * {@link #appendRowLineageFields}.</p>
     */
    static String encodeSchemaEvolutionProp(Table table, Schema dictSchema, List<String> requestedColumnNames,
            boolean appendRowLineage) {
        // Thin overload: keep both optional type mappings disabled for callers that do not thread catalog
        // properties.
        return encodeSchemaEvolutionProp(
                table, dictSchema, requestedColumnNames, appendRowLineage, false, false);
    }

    /**
     * The real builder. {@code enableTimestampTz} (#65502) mirrors the catalog's
     * {@code enable.mapping.timestamp_tz} flag: it is threaded into {@link #buildCurrentSchema} so a
     * TIMESTAMPTZ column's iceberg initial default is serialized consistently with how BE will read the
     * column (keep the trailing offset when tz-mapping is on, drop it — DATETIMEV2 UTC wall time — when off).
     */
    static String encodeSchemaEvolutionProp(Table table, Schema dictSchema, List<String> requestedColumnNames,
            boolean appendRowLineage, boolean enableTimestampTz) {
        return encodeSchemaEvolutionProp(
                table, dictSchema, requestedColumnNames, appendRowLineage, false, enableTimestampTz);
    }

    /** Build and encode a schema dictionary with the catalog's Doris type-mapping options. */
    static String encodeSchemaEvolutionProp(Table table, Schema dictSchema, List<String> requestedColumnNames,
            boolean appendRowLineage, boolean enableVarbinary, boolean enableTimestampTz) {
        Optional<Map<Integer, List<String>>> nameMapping = extractNameMapping(table);
        // #65784: it is the PRESENCE of the table-level mapping (not its non-emptiness) that makes it
        // authoritative for BE, so thread isPresent() through as hasNameMapping.
        TSchema current = buildCurrentSchema(dictSchema, requestedColumnNames,
                nameMapping.orElse(Collections.emptyMap()), nameMapping.isPresent(), enableVarbinary,
                enableTimestampTz);
        if (appendRowLineage) {
            appendRowLineageFields(current.getRootField());
        }
        return encode(CURRENT_SCHEMA_ID, Collections.singletonList(current));
    }

    /**
     * Encodes the bounded equality-delete carrier without constructing an Iceberg {@link Schema}. Historical
     * drop/re-add operations may legitimately contribute two fields with the same name and different IDs;
     * Iceberg validates names when a Schema is constructed even though BE consumes this carrier strictly by ID.
     */
    static String encodeEqualitySchemaEvolutionProp(Table table, Schema scanSchema, List<Types.NestedField> fields,
            boolean appendRowLineage, boolean enableVarbinary, boolean enableTimestampTz) {
        Optional<Map<Integer, List<String>>> nameMapping = extractNameMapping(table);
        TSchema current = buildCurrentSchema(fields, nameMapping.orElse(Collections.emptyMap()),
                nameMapping.isPresent(), enableVarbinary, enableTimestampTz,
                TypeUtil.indexById(scanSchema.asStruct()).keySet());
        if (appendRowLineage) {
            appendRowLineageFields(current.getRootField());
        }
        return encode(CURRENT_SCHEMA_ID, Collections.singletonList(current));
    }

    /**
     * Decode the schema-evolution prop produced by {@link #encodeSchemaEvolutionProp} and copy
     * {@code current_schema_id} + {@code history_schema_info} onto the real scan params. Fail loud on a decode
     * error — this prop is produced by us, so a failure is a real bug, and silently dropping it would
     * re-introduce the silent wrong-rows BLOCKER on schema-evolved native reads.
     */
    static void applySchemaEvolution(TFileScanRangeParams params, String encoded) {
        if (encoded == null || encoded.isEmpty()) {
            return;
        }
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
            throw new RuntimeException("Failed to apply iceberg schema-evolution info to scan params", e);
        }
    }

    /**
     * Extract the iceberg name mapping ({@code schema.name-mapping.default}) as field-id &rarr; alternate
     * names, recursing into nested mappings. Returns {@link Optional#empty()} when the table has NO
     * name-mapping property, and a present (possibly empty) map when it does — the distinction #65784 relies on
     * to make a table-level mapping AUTHORITATIVE (an unmapped field then materializes its default/NULL instead
     * of silently matching a physical column by its current name; see {@link #buildField}). Port of legacy
     * {@code IcebergScanNode.extractNameMapping} + {@code IcebergUtils.getNameMapping} (#65784).
     *
     * <p>A property that is present but cannot be parsed is a metadata fault, not an absent mapping: Iceberg
     * readers refuse such tables (Spark parses {@code schema.name-mapping.default} while constructing the file
     * reader), so fail instead of degrading to current-schema aliases. Those aliases cannot resolve the old
     * physical columns of ID-less files after a rename — the scan would silently return NULL, or bind the wrong
     * physical column once a name has been reused.
     *
     * @throws DorisConnectorException if the property is present but cannot be parsed as a name mapping
     */
    static Optional<Map<Integer, List<String>>> extractNameMapping(Table table) {
        String nameMappingJson = table.properties().get(TableProperties.DEFAULT_NAME_MAPPING);
        if (nameMappingJson == null || nameMappingJson.isEmpty()) {
            return Optional.empty();
        }
        try {
            NameMapping mapping = NameMappingParser.fromJson(nameMappingJson);
            if (mapping == null) {
                return Optional.empty();
            }
            Map<Integer, List<String>> result = new HashMap<>();
            collectNameMappings(mapping.asMappedFields(), result);
            return Optional.of(result);
        } catch (Exception e) {
            LOG.warn("Failed to parse name mapping of table {}", table.name(), e);
            throw new DorisConnectorException(String.format(
                    "Invalid table property '%s' of Iceberg table %s: %s. "
                            + "The value must be an Iceberg name mapping JSON array; please fix or drop "
                            + "the property (for example with ALTER TABLE ... UNSET TBLPROPERTIES in "
                            + "Spark) and refresh the table.",
                    TableProperties.DEFAULT_NAME_MAPPING, table.name(),
                    ExceptionUtils.getRootCauseMessage(e)), e);
        }
    }

    private static void collectNameMappings(MappedFields fields, Map<Integer, List<String>> result) {
        if (fields == null) {
            return;
        }
        for (MappedField field : fields.fields()) {
            // Iceberg permits id-less wrapper entries; only their nested ID-bearing aliases can participate in
            // Doris field-id lookup (matches #65784 getNameMapping — a null id must not become a map key).
            if (field.id() != null) {
                result.put(field.id(), new ArrayList<>(field.names()));
            }
            collectNameMappings(field.nestedMapping(), result);
        }
    }

    /**
     * Build the single {@code TSchema} (schema_id = -1) keyed off the requested column names (the CI #969249
     * fix: the top-level names == the BE scan slots so the {@code StructNode} DCHECK can never miss). Each
     * requested name is matched case-insensitively to the iceberg schema; its top-level {@code TField} name is
     * the requested name VERBATIM (byte-matching the Doris slot name; case-preserved post-#65094). An
     * empty/{@code null} {@code requestedColumnNames} falls back to all top-level columns using the
     * authoritative Iceberg field names. Fail loud if a requested column is absent from the schema (a genuine
     * FE/connector inconsistency — not a silent drop).
     */
    static TSchema buildCurrentSchema(Schema schema, List<String> requestedColumnNames,
            Map<Integer, List<String>> nameMapping) {
        // Thin overload: default enableTimestampTz=false (pre-#65502 timestamp-default behaviour) and derive
        // hasNameMapping from the map (a non-empty map ⇒ the table carried a mapping — the #65784 default;
        // the production path threads the precise isPresent() instead).
        return buildCurrentSchema(schema, requestedColumnNames, nameMapping,
                nameMapping != null && !nameMapping.isEmpty(), false, false);
    }

    /**
     * The real builder; {@code enableTimestampTz} (#65502) is threaded into every {@link #buildField} call so a
     * TIMESTAMPTZ column's iceberg initial default is serialized to match BE's read of the column (see
     * {@link #serializeInitialDefault}). {@code hasNameMapping} (#65784) marks the table-level name mapping
     * AUTHORITATIVE, so every field carries an explicit (possibly empty) per-field mapping (see
     * {@link #buildField}).
     */
    static TSchema buildCurrentSchema(Schema schema, List<String> requestedColumnNames,
            Map<Integer, List<String>> nameMapping, boolean hasNameMapping, boolean enableTimestampTz) {
        return buildCurrentSchema(schema, requestedColumnNames, nameMapping, hasNameMapping, false,
                enableTimestampTz);
    }

    /** Build the dictionary using the same Doris scalar mappings as the connector's catalog columns. */
    static TSchema buildCurrentSchema(Schema schema, List<String> requestedColumnNames,
            Map<Integer, List<String>> nameMapping, boolean hasNameMapping, boolean enableVarbinary,
            boolean enableTimestampTz) {
        TSchema tSchema = new TSchema();
        tSchema.setSchemaId(CURRENT_SCHEMA_ID);
        TStructField root = new TStructField();
        if (requestedColumnNames == null || requestedColumnNames.isEmpty()) {
            for (Types.NestedField field : schema.columns()) {
                addField(root, buildField(field, field.name(), nameMapping,
                        hasNameMapping, enableVarbinary, enableTimestampTz));
            }
        } else {
            for (String name : requestedColumnNames) {
                Types.NestedField field = schema.caseInsensitiveFindField(name);
                if (field == null) {
                    throw new RuntimeException("iceberg schema-evolution: requested column '" + name
                            + "' not found in the table schema");
                }
                addField(root, buildField(
                        field, name, nameMapping, hasNameMapping, enableVarbinary, enableTimestampTz));
            }
        }
        tSchema.setRootField(root);
        return tSchema;
    }

    private static TSchema buildCurrentSchema(List<Types.NestedField> fields,
            Map<Integer, List<String>> nameMapping, boolean hasNameMapping, boolean enableVarbinary,
            boolean enableTimestampTz, Set<Integer> currentFieldIds) {
        TSchema tSchema = new TSchema();
        tSchema.setSchemaId(CURRENT_SCHEMA_ID);
        TStructField root = new TStructField();
        for (Types.NestedField field : fields) {
            addField(root, buildField(field, field.name(), nameMapping,
                    hasNameMapping, enableVarbinary, enableTimestampTz, currentFieldIds));
        }
        tSchema.setRootField(root);
        return tSchema;
    }

    /**
     * Recursively build a {@link TField} from an iceberg {@link Types.NestedField}. {@code nameOverride}
     * replaces the field name at the top level (the Doris slot name, case-preserved post-#65094);
     * {@code null} (every nested field) falls back to the iceberg field name LOWERCASED. Lowercasing is
     * load-bearing for nested struct
     * children: the Doris slot's {@code DataTypeStruct} child names are force-lowercased ({@code StructField}
     * ctor, via {@code ConnectorColumnConverter}), and BE's {@code StructNode} looks the child up by that
     * lowercase name — keeping the iceberg case (e.g. {@code DROP_AND_ADD}) makes BE's
     * {@code children.at("drop_and_add")} throw {@code std::out_of_range} and SIGABRT the whole struct read.
     * For array {@code element} / map {@code key}/{@code value} the lowercasing is a no-op (iceberg's canonical
     * names are already lowercase; BE matches collection nodes positionally anyway). Carries the iceberg field
     * id + name + nullability +
     * name-mapping at EVERY level (legacy {@code ExternalUtil} parity), including the mapped Doris scalar type
     * BE needs to parse initial defaults and promoted equality-delete fields.
     */
    private static TField buildField(Types.NestedField field, String nameOverride,
            Map<Integer, List<String>> nameMapping, boolean hasNameMapping, boolean enableVarbinary,
            boolean enableTimestampTz) {
        return buildField(field, nameOverride, nameMapping, hasNameMapping,
                enableVarbinary, enableTimestampTz, null);
    }

    private static TField buildField(Types.NestedField field, String nameOverride,
            Map<Integer, List<String>> nameMapping, boolean hasNameMapping, boolean enableVarbinary,
            boolean enableTimestampTz, Set<Integer> currentFieldIds) {
        TField tField = new TField();
        tField.setId(field.fieldId());
        tField.setName(nameOverride != null ? nameOverride : field.name().toLowerCase(Locale.ROOT));
        // Keep Iceberg nullability in this request-scoped carrier even though catalog Columns remain nullable.
        // Scan semantics v2 uses it to reject a required field that is absent from an old physical file and has
        // no initial default; exposing it through cached Columns would instead change DESCRIBE behavior.
        tField.setIsOptional(field.isOptional());
        if (hasNameMapping) {
            // #65784: a table-level name mapping is AUTHORITATIVE. Emit an explicit — possibly EMPTY — per-field
            // list (every field, not just the mapped ones) and flag it, so BE materializes an unmapped legacy
            // field (a file without embedded field ids) as its default/NULL instead of silently matching a
            // physical column by its current name. Absence of the flag keeps the legacy name fallback, which
            // preserves an old-FE plan's behavior on a new BE during a rolling upgrade.
            tField.setNameMapping(new ArrayList<>(
                    nameMapping.getOrDefault(field.fieldId(), Collections.emptyList())));
            tField.setNameMappingIsAuthoritative(true);
        }

        // #65502: carry each field's iceberg initial default so BE can materialize an equality-delete key
        // (or any column) that is absent from an old data file with its typed default instead of NULL.
        // Binary values (BINARY/FIXED) go through a lossless Base64 carrier flagged for BE, because
        // their Doris type (STRING/CHAR when varbinary-mapping is off) can't tell BE to decode bytes; other
        // values use the Doris FE string form (timestamp normalized to DATETIMEV2 spacing).
        if (isBinaryLike(field.type())) {
            // Complex defaults use Iceberg single-value JSON. Mark binary leaves even when the leaf itself has
            // no field-level default so BE decodes FIXED/BINARY values nested in the parent's JSON.
            tField.setInitialDefaultValueIsBase64(true);
        }
        if (field.initialDefault() != null) {
            if (isBinaryLike(field.type())) {
                tField.setInitialDefaultValue(serializeBinaryInitialDefault(field.type(), field.initialDefault()));
            } else {
                tField.setInitialDefaultValue(
                        serializeInitialDefault(field.type(), field.initialDefault(), enableTimestampTz));
            }
        }

        Type type = field.type();
        TColumnType columnType = new TColumnType();
        if (type.isPrimitiveType()) {
            TColumnType primitive = buildPrimitiveColumnType(type, enableVarbinary, enableTimestampTz);
            if (type.typeId() == TypeID.UNKNOWN && currentFieldIds != null
                    && !currentFieldIds.contains(field.fieldId())) {
                // A dropped equality key may retain only its old UNKNOWN schema after promotion
                // schemas expire. It is not a current unknown column: BE must still resolve the
                // physical key's concrete type, as it did with the unsupported STRING placeholder.
                primitive.setType(TPrimitiveType.STRING);
            }
            tField.setType(primitive);
            if (type.typeId() == TypeID.TIMESTAMP && ((Types.TimestampType) type).shouldAdjustToUTC()) {
                // Iceberg decodes a Parquet timestamp by the table type, not by the file annotation. Spark and Hive
                // write timestamptz as INT96, which has no annotation, so without this marker BE reads such a
                // column as a UTC wall clock and shifts it by the session offset. timestamp fields stay unmarked:
                // BE would then read an adjusted-UTC INT64 file as a UTC wall clock in its statistics but as a
                // session-local wall clock in its rows.
                tField.setTimestampIsAdjustedToUtc(true);
            }
            return tField;
        }
        if (type.isVariantType()) {
            // Variant object keys are data, not schema fields. BE resolves a Variant access path nested in a
            // STRUCT/ARRAY/MAP only when this leaf keeps its VARIANT type instead of a scalar placeholder.
            columnType.setType(TPrimitiveType.VARIANT);
            tField.setType(columnType);
            return tField;
        }

        TNestedField nestedField = new TNestedField();
        switch (type.typeId()) {
            case LIST: {
                columnType.setType(TPrimitiveType.ARRAY);
                Types.ListType listType = (Types.ListType) type;
                TArrayField arrayField = new TArrayField();
                arrayField.setItemField(fieldPtr(
                        buildField(listType.fields().get(0), null, nameMapping, hasNameMapping,
                                enableVarbinary, enableTimestampTz, currentFieldIds)));
                nestedField.setArrayField(arrayField);
                break;
            }
            case MAP: {
                columnType.setType(TPrimitiveType.MAP);
                Types.MapType mapType = (Types.MapType) type;
                List<Types.NestedField> kv = mapType.fields();
                TMapField mapField = new TMapField();
                mapField.setKeyField(fieldPtr(
                        buildField(kv.get(0), null, nameMapping, hasNameMapping, enableVarbinary,
                                enableTimestampTz, currentFieldIds)));
                mapField.setValueField(fieldPtr(
                        buildField(kv.get(1), null, nameMapping, hasNameMapping, enableVarbinary,
                                enableTimestampTz, currentFieldIds)));
                nestedField.setMapField(mapField);
                break;
            }
            case STRUCT: {
                columnType.setType(TPrimitiveType.STRUCT);
                Types.StructType structType = (Types.StructType) type;
                TStructField structField = new TStructField();
                for (Types.NestedField child : structType.fields()) {
                    addField(structField, buildField(child, null, nameMapping, hasNameMapping,
                            enableVarbinary, enableTimestampTz, currentFieldIds));
                }
                nestedField.setStructField(structField);
                break;
            }
            default:
                // Defensive: a non-primitive type id we don't model (e.g. a future iceberg nested type). Emit a
                // scalar placeholder so BE treats it as a leaf rather than descending into an unset nested field.
                columnType.setType(TPrimitiveType.STRING);
                tField.setType(columnType);
                return tField;
        }
        tField.setType(columnType);
        tField.setNestedField(nestedField);
        return tField;
    }

    /** Reject every data mutation, including writes that project only ordinary columns. */
    static void validateNoUnknownForWrite(Schema schema) {
        // Once unknown columns become queryable, projection-based write checks can miss a nested
        // unknown or an omitted target column. Validate the authoritative target schema instead.
        if (TypeUtil.indexById(schema.asStruct()).values().stream()
                .anyMatch(field -> field.type().typeId() == TypeID.UNKNOWN)) {
            throw new DorisConnectorException("Writing to Iceberg tables with unknown type columns is not supported");
        }
    }

    private static TColumnType buildPrimitiveColumnType(
            Type type, boolean enableVarbinary, boolean enableTimestampTz) {
        TColumnType columnType = new TColumnType();
        switch (type.typeId()) {
            case UNKNOWN:
                columnType.setType(TPrimitiveType.NULL_TYPE);
                break;
            case BOOLEAN:
                columnType.setType(TPrimitiveType.BOOLEAN);
                break;
            case INTEGER:
                columnType.setType(TPrimitiveType.INT);
                break;
            case LONG:
                columnType.setType(TPrimitiveType.BIGINT);
                break;
            case FLOAT:
                columnType.setType(TPrimitiveType.FLOAT);
                break;
            case DOUBLE:
                columnType.setType(TPrimitiveType.DOUBLE);
                break;
            case STRING:
                columnType.setType(TPrimitiveType.STRING);
                break;
            case GEOMETRY:
                columnType.setType(TPrimitiveType.GEOMETRY);
                columnType.setSpatialCrs(((Types.GeometryType) type).crs());
                break;
            case GEOGRAPHY:
                Types.GeographyType geography = (Types.GeographyType) type;
                columnType.setType(TPrimitiveType.GEOGRAPHY);
                columnType.setSpatialCrs(geography.crs());
                columnType.setSpatialAlgorithm(geography.algorithm().toString().toLowerCase(Locale.ROOT));
                break;
            case UUID:
                columnType.setType(TPrimitiveType.UUID);
                break;
            case BINARY:
                // Legacy ScalarType.toColumnTypeThrift omits len for VARBINARY, including
                // unbounded BINARY. Keep that carrier shape; BE only needs the primitive class here.
                columnType.setType(TPrimitiveType.VARBINARY);
                break;
            case FIXED:
                columnType.setType(TPrimitiveType.VARBINARY);
                break;
            case DECIMAL:
                Types.DecimalType decimal = (Types.DecimalType) type;
                if (decimal.precision() <= 9) {
                    columnType.setType(TPrimitiveType.DECIMAL32);
                } else if (decimal.precision() <= 18) {
                    columnType.setType(TPrimitiveType.DECIMAL64);
                } else {
                    columnType.setType(TPrimitiveType.DECIMAL128I);
                }
                columnType.setPrecision(decimal.precision());
                columnType.setScale(decimal.scale());
                break;
            case DATE:
                columnType.setType(TPrimitiveType.DATEV2);
                break;
            case TIMESTAMP_NANO:
                columnType.setType(((Types.TimestampNanoType) type).shouldAdjustToUTC()
                        ? TPrimitiveType.STRING : TPrimitiveType.TIMESTAMP_NS);
                break;
            case TIMESTAMP:
                boolean timestampTz = ((Types.TimestampType) type).shouldAdjustToUTC();
                columnType.setType(timestampTz ? TPrimitiveType.TIMESTAMPTZ : TPrimitiveType.DATETIMEV2);
                columnType.setPrecision(18);
                columnType.setScale(IcebergTypeMapping.ICEBERG_DATETIME_SCALE_MS);
                break;
            default:
                // BE's thrift_to_type intentionally has no UNSUPPORTED mapping. Keep unrepresentable Iceberg
                // primitives as scalar leaves without asking BE to instantiate an unsupported data type; the
                // connector's catalog column remains UNSUPPORTED and therefore unqueryable.
                columnType.setType(TPrimitiveType.STRING);
                break;
        }
        return columnType;
    }

    static String serializeInitialDefault(Type type, Object value, boolean enableTimestampTz) {
        if (type.typeId() == TypeID.VARIANT) {
            throw new DorisConnectorException("Iceberg VARIANT initial-default must be NULL");
        }
        if (type.isNestedType()) {
            return SingleValueParser.toJson(type, value);
        }
        String humanValue = Transforms.identity(type).toHumanString(type, value);
        if (type.typeId() == TypeID.TIMESTAMP || type.typeId() == TypeID.TIMESTAMP_NANO) {
            // Iceberg prints ISO-8601 (2024-01-01T00:00:00); Doris temporal literals need a space separator.
            String dorisValue = humanValue.replace('T', ' ');
            // Preserve the offset through the FE-to-BE transport independently of legacy flags.
            return dorisValue;
        }
        return humanValue;
    }

    private static boolean isBinaryLike(Type type) {
        return type.typeId() == TypeID.BINARY || type.typeId() == TypeID.FIXED;
    }

    /**
     * The Doris FE default-value string for a field's WRITE default (iceberg {@code writeDefault}, applied to
     * new rows), used to fill an INSERT-omitted column and to render the column default in DESCRIBE — or
     * {@code null} when there is nothing to surface. Only flat scalar defaults map to a Doris {@code Column}
     * default string, so complex types (STRUCT/LIST/MAP) and binary types (BINARY/FIXED) — whose
     * value can't be carried as a plain unquoted literal that DESCRIBE / INSERT re-parse — return null.
     * Non-binary scalars reuse the same human-string form as the read-side initial default (timestamp
     * normalized to DATETIMEV2 spacing, timestamptz offset handling honored) so a write default displays
     * exactly like a read default. This ONLY populates the FE {@link org.apache.doris.connector.spi.ConnectorColumn}
     * metadata; it is orthogonal to the initialDefault BE-dictionary path in {@link #buildField} (#65502).
     */
    static String writeDefaultToDorisString(Type type, Object writeDefault, boolean enableTimestampTz) {
        if (writeDefault == null || !type.isPrimitiveType() || isBinaryLike(type)) {
            return null;
        }
        return serializeInitialDefault(type, writeDefault, enableTimestampTz);
    }

    private static String serializeBinaryInitialDefault(Type type, Object value) {
        return Transforms.identity(type).toHumanString(type, value);
    }

    private static void addField(TStructField structField, TField child) {
        structField.addToFields(fieldPtr(child));
    }

    /**
     * Append the iceberg v3 row-lineage scalar fields ({@code _row_id} / {@code _last_updated_sequence_number})
     * to the dict root so BE's {@code StructNode} children map contains them. Idempotent (skips a name already
     * present — defensive against a data column literally named {@code _row_id}). Each field carries its reserved
     * iceberg field id: BE matches it against the FILE field ids ({@code by_parquet_field_id_with_name_mapping}),
     * registering it not-in-file for a v2 "null after upgrade" file (then backfilled by the iceberg
     * generated-column handler) or reading it when a v3 file materialized it — exactly the legacy slot-driven
     * behavior. A superset root (row-lineage appended even when a query does not project it) is harmless: BE only
     * looks up its own {@code column_names}, mirroring the full-schema dict the snapshot-pin / top-N branches
     * already emit.
     */
    private static void appendRowLineageFields(TStructField root) {
        appendScalarFieldIfAbsent(root, ICEBERG_ROW_ID_FIELD_ID, ICEBERG_ROW_ID_COL);
        appendScalarFieldIfAbsent(root, ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID,
                ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL);
    }

    private static void appendScalarFieldIfAbsent(TStructField root, int id, String lowerName) {
        if (root.isSetFields()) {
            for (TFieldPtr existing : root.getFields()) {
                if (existing.isSetFieldPtr() && lowerName.equals(existing.getFieldPtr().getName())) {
                    return;
                }
            }
        }
        TField tField = new TField();
        tField.setId(id);
        tField.setName(lowerName);
        // Row-lineage fields are Iceberg LONG values and use the same Doris BIGINT mapping as catalog columns.
        tField.setIsOptional(true);
        TColumnType columnType = new TColumnType();
        columnType.setType(TPrimitiveType.BIGINT);
        tField.setType(columnType);
        addField(root, tField);
    }

    private static TFieldPtr fieldPtr(TField field) {
        TFieldPtr ptr = new TFieldPtr();
        ptr.setFieldPtr(field);
        return ptr;
    }

    private static String encode(long currentSchemaId, List<TSchema> history) {
        TFileScanRangeParams carrier = new TFileScanRangeParams();
        carrier.setCurrentSchemaId(currentSchemaId);
        carrier.setHistorySchemaInfo(history);
        try {
            byte[] bytes = new TSerializer(new TBinaryProtocol.Factory()).serialize(carrier);
            return BASE64_ENCODER.encodeToString(bytes);
        } catch (Exception | LinkageError e) {
            // Catch LinkageError (e.g. IncompatibleClassChangeError from a thrift classloader split) too:
            // wrapped as a RuntimeException it surfaces as a clean per-query failure instead of escaping the
            // connection handler as an uncaught Error and killing the whole mysql session (mirrors paimon).
            throw new RuntimeException("Failed to serialize iceberg schema-evolution info", e);
        }
    }
}
