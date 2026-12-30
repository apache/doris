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

import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.types.Types.TimestampType;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.StructProjection;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * Self-contained port of the legacy fe-core {@code IcebergUtils} partition helpers used by the scan path
 * (P6.2-T03). The connector cannot import fe-core, so {@code getIdentityPartitionColumns} /
 * {@code getIdentityPartitionInfoMap} / {@code getPartitionValues} / {@code getPartitionDataJson} /
 * {@code serializePartitionValue} are reproduced byte-faithfully against the iceberg SDK with two
 * deliberate, documented deltas:
 *
 * <ul>
 *   <li>The timezone argument is a resolved {@link ZoneId} (instead of legacy's raw {@code String} +
 *       {@code ZoneId.of(tz)}), so a non-canonical Doris session {@code time_zone} (e.g. {@code "CST"})
 *       cannot crash partition-timestamp rendering — consistent with the T02 alias-map fix
 *       ({@code IcebergScanPlanProvider.resolveSessionZone}).</li>
 *   <li>{@code getPartitionDataJson} renders the JSON array via iceberg's bundled Jackson
 *       ({@link JsonUtil#mapper()}) rather than fe-core {@code GsonUtils.GSON}. BE re-parses the JSON
 *       array back to {@code List<String>}, so the value content is identical; only the serializer differs.</li>
 * </ul>
 */
final class IcebergPartitionUtils {

    private static final Logger LOG = LogManager.getLogger(IcebergPartitionUtils.class);

    private IcebergPartitionUtils() {
    }

    // The iceberg (>= 1.5) ValidationException message emitted by PartitionSpec.partitionType() for a partition
    // field whose SOURCE column was later DROPPED (partition evolution). Both the bind-time partition listing
    // (listPartitions) and the scan planning (IcebergScanPlanProvider) treat EXACTLY this failure as recoverable
    // — any OTHER ValidationException propagates. (Pre-1.5 iceberg threw a raw NullPointerException here instead;
    // the connector is pinned to a newer iceberg, so only the ValidationException form is handled.)
    private static final String DROPPED_SOURCE_COLUMN_SIGNATURE = "Cannot find source column for partition field";

    /**
     * Whether {@code e} is the iceberg partition-evolution failure raised when a partition field's source column
     * was dropped (see {@link #DROPPED_SOURCE_COLUMN_SIGNATURE}). Package-private so the scan provider shares the
     * single signature definition.
     */
    static boolean isDroppedPartitionSourceColumn(ValidationException e) {
        String message = e.getMessage();
        return message != null && message.contains(DROPPED_SOURCE_COLUMN_SIGNATURE);
    }

    /**
     * Ordered, case-preserved, de-duplicated list of the identity partition column names across <b>all</b>
     * partition specs of the table (mirrors legacy {@code IcebergUtils.getIdentityPartitionColumns}). Names
     * are resolved by field id against the query's authoritative {@code scanSchema}, so current and pinned
     * reads cannot mix schema generations. This is the {@code path_partition_keys} payload: it tells FE which
     * slots are partition columns so they are excluded from the file-decode set (the CI #968880 double-fill
     * guard). Non-identity transforms (bucket/truncate/year/month/...) are excluded.
     */
    static List<String> getIdentityPartitionColumns(Table table, Schema scanSchema) {
        LinkedHashSet<String> partitionColumns = new LinkedHashSet<>();
        for (PartitionSpec spec : table.specs().values()) {
            for (PartitionField partitionField : spec.fields()) {
                if (!partitionField.transform().isIdentity()) {
                    continue;
                }
                String columnName =
                        topLevelSourceColumnName(scanSchema, partitionField.sourceId());
                if (columnName != null) {
                    partitionColumns.add(columnName);
                }
            }
        }
        return new ArrayList<>(partitionColumns);
    }

    /**
     * Rewrites a static-partition spec ({@code INSERT [OVERWRITE] ... PARTITION (col = val)}) so every key is the
     * matching partition FIELD name, the identifier both downstream consumers address: the BE sink matches
     * {@code static_partition_values} against {@code PartitionField#name()}, and the commit row filter resolves
     * the field to its source column.
     *
     * <p>The engine's PARTITION clause names the identity partition's SOURCE column instead — the identifier Spark
     * resolves for a static partition clause ({@code Analyzer.partitionColumnNames} takes the identity transform's
     * field reference) and the one {@code SHOW CREATE TABLE} renders — so the two spellings must be bridged once,
     * here, before either consumer sees the spec. A key that matches no field of the current spec is kept verbatim
     * and left to the callers' fail-loud guards.</p>
     */
    static Map<String, String> toPartitionFieldKeys(Map<String, String> staticPartitions, Schema schema,
            PartitionSpec spec) {
        if (staticPartitions == null || staticPartitions.isEmpty() || spec == null) {
            return staticPartitions;
        }
        Map<String, String> canonical = new HashMap<>(staticPartitions.size());
        for (Map.Entry<String, String> entry : staticPartitions.entrySet()) {
            canonical.put(toPartitionFieldName(schema, spec, entry.getKey()), entry.getValue());
        }
        return canonical;
    }

    /**
     * The partition field a static-partition name addresses: the IDENTITY field over that top-level source column
     * first, then a field with that name. The source lookup must win — a field may carry a name that collides with
     * another column's name in a different case ({@code identity(other, "ID")} next to {@code identity(id,
     * "id_identity")} is legal, because {@code PartitionSpec.Builder} checks names case-SENSITIVELY), and the
     * engine's name is the source column it validated.
     */
    private static String toPartitionFieldName(Schema schema, PartitionSpec spec, String name) {
        PartitionField identity = identityPartitionBySourceColumn(schema, spec, name);
        if (identity != null) {
            return identity.name();
        }
        for (PartitionField field : spec.fields()) {
            if (field.name().equalsIgnoreCase(name)) {
                return field.name();
            }
        }
        return name;
    }

    /**
     * The top-level column a partition field's source resolves to, or {@code null} when the source is a nested
     * field. {@link NestedField#name()} is only the LEAF name, so a nested {@code payload.id} source must not be
     * mistaken for the top-level column {@code id}: the engine can only materialize a top-level column.
     */
    static String topLevelSourceColumnName(Schema schema, int sourceId) {
        NestedField column = schema.asStruct().field(sourceId);
        return column == null ? null : column.name();
    }

    /** The spec's <em>identity</em> partition over the top-level column {@code name}, or null. */
    static PartitionField identityPartitionBySourceColumn(Schema schema, PartitionSpec spec, String name) {
        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity()) {
                continue;
            }
            String source = topLevelSourceColumnName(schema, field.sourceId());
            if (source != null && source.equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    /** Any partition field over the top-level column {@code name}, or null (used to report a non-identity one). */
    static PartitionField partitionFieldBySourceColumn(Schema schema, PartitionSpec spec, String name) {
        for (PartitionField field : spec.fields()) {
            String source = topLevelSourceColumnName(schema, field.sourceId());
            if (source != null && source.equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    /** The top-level source columns of the spec's identity partitions, in field order. */
    static List<String> identityPartitionSourceColumns(Schema schema, PartitionSpec spec) {
        List<String> names = new ArrayList<>();
        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity()) {
                continue;
            }
            String source = topLevelSourceColumnName(schema, field.sourceId());
            if (source != null) {
                names.add(source);
            }
        }
        return names;
    }

    /**
     * Whether <b>any</b> partition spec of the table is partitioned. Scan planning must use this instead of
     * the current default spec: after evolving to an unpartitioned spec, data files written under an older
     * partitioned spec still carry their partition metadata (identity values, spec id, partition data).
     */
    static boolean hasPartitionedSpec(Table table) {
        for (PartitionSpec spec : table.specs().values()) {
            if (spec.isPartitioned()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Per-file map of identity partition column (case-preserved) to serialized value, skipping non-identity
     * transforms. Keys are resolved by field id
     * against {@code scanSchema}, matching {@code path_partition_keys}. Order-preserving (LinkedHashMap, spec
     * field order). Mirrors legacy {@code IcebergUtils.getIdentityPartitionInfoMap}.
     */
    static Map<String, String> getIdentityPartitionInfoMap(PartitionData partitionData,
            PartitionSpec partitionSpec, Schema scanSchema, ZoneId zone) {
        Map<String, String> partitionInfoMap = new LinkedHashMap<>();
        List<NestedField> fields = partitionData.getPartitionType().asNestedType().fields();
        List<PartitionField> partitionFields = partitionSpec.fields();
        Preconditions.checkArgument(fields.size() == partitionFields.size(),
                "PartitionData fields size does not match PartitionSpec fields size");

        for (int i = 0; i < fields.size(); i++) {
            NestedField field = fields.get(i);
            PartitionField partitionField = partitionFields.get(i);
            if (!partitionField.transform().isIdentity()) {
                continue;
            }
            String columnName =
                    topLevelSourceColumnName(scanSchema, partitionField.sourceId());
            if (columnName == null) {
                continue;
            }
            Object value = partitionData.get(i);
            try {
                // Hidden equality keys also need manifest-only BINARY/FIXED values. VARBINARY
                // scan slots decode the hex form without passing arbitrary bytes through UTF-8.
                String encoded = serializePartitionValue(field.type(), value, zone);
                partitionInfoMap.put(columnName, encoded);
            } catch (UnsupportedOperationException e) {
                LOG.warn("Failed to serialize Iceberg table partition value for field {}: {}", field.name(),
                        e.getMessage());
            }
        }
        return partitionInfoMap;
    }

    /**
     * The serialized value for <b>every</b> partition field (identity + transform), in spec order, used for
     * {@code partition_data_json}. Mirrors legacy {@code IcebergUtils.getPartitionValues}. A non-null value whose
     * type cannot be serialized (a historical field whose source column was dropped) throws
     * {@link UnsupportedOperationException}: these values also identify the partition of the delete files
     * BE writes for DML, so an unsupported value must never become a {@code null} entry. A null needs no type,
     * so the void field a v1 table keeps for a removed partition field stays {@code null} after its source
     * column is dropped.
     */
    static List<String> getPartitionValues(PartitionData partitionData, PartitionSpec partitionSpec, ZoneId zone) {
        List<NestedField> fields = partitionData.getPartitionType().asNestedType().fields();
        Preconditions.checkArgument(fields.size() == partitionSpec.fields().size(),
                "PartitionData fields size does not match PartitionSpec fields size");

        List<String> partitionValues = new ArrayList<>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            Object value = partitionData.get(i);
            partitionValues.add(value == null ? null : serializePartitionValue(fields.get(i).type(), value, zone));
        }
        return partitionValues;
    }

    /**
     * The {@code partition_data_json} string: a JSON array of the serialized partition values. Rendered via
     * iceberg's bundled Jackson (see class javadoc) instead of fe-core Gson — BE re-parses it, so the value
     * content is identical.
     */
    static String getPartitionDataJson(PartitionData partitionData, PartitionSpec partitionSpec, ZoneId zone) {
        return toJsonArray(getPartitionValues(partitionData, partitionSpec, zone));
    }

    /**
     * Identifies a partition tuple {@link #getPartitionValues} cannot serialize, for the scanned-partition count
     * only: a JSON array of the raw values in spec order (binary as hex), so each distinct tuple counts once, as
     * legacy {@code IcebergScanNode} keyed the count by the {@link PartitionData} itself.
     */
    static String getRawPartitionKey(PartitionData partitionData) {
        List<String> values = new ArrayList<>(partitionData.size());
        for (int i = 0; i < partitionData.size(); i++) {
            Object value = partitionData.get(i);
            if (value == null) {
                values.add(null);
            } else if (value instanceof java.nio.ByteBuffer) {
                values.add(binaryHex((java.nio.ByteBuffer) value));
            } else {
                values.add(value.toString());
            }
        }
        return toJsonArray(values);
    }

    private static String toJsonArray(List<String> values) {
        try {
            return JsonUtil.mapper().writeValueAsString(values);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize iceberg partition data to JSON, error message is:"
                    + e.getMessage(), e);
        }
    }

    /**
     * A private mapper copy whose node factory keeps {@link BigDecimal} scale EXACT. Stock Jackson's
     * {@code JsonNodeFactory} has {@code bigDecimalExact=false}, so {@code valueToTree(new BigDecimal("1.50"))}
     * renders {@code 1.5} and {@code valueToTree(new BigDecimal("10"))} renders {@code 1E+1} — the latter is a
     * JSON <i>syntax</i> change, not just lost scale. Legacy fe-core rendered these through Gson, which is
     * scale-exact, so without this the connector would diverge from master on DECIMAL-partitioned tables
     * (verified empirically against gson 2.10.1 / jackson 2.16.0).
     *
     * <p>MUST be a {@code copy()}: {@link JsonUtil#mapper()} is an iceberg-core process-wide static shared by
     * all iceberg REST/metadata serialization, and mutating its node factory would corrupt unrelated paths.
     * Hoisted to a constant because {@code copy()} allocates a mapper per call.
     */
    private static final ObjectMapper EXACT_DECIMAL_MAPPER =
            JsonUtil.mapper().copy().setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    /**
     * The {@code partition_data_json} for a {@code $position_deletes} scan range. Port of legacy
     * {@code IcebergScanNode.getPartitionDataObjectJson} (upstream #65135).
     *
     * <p>Unlike {@link #getPartitionDataJson} — which emits a JSON <b>array of strings</b> for the data path —
     * this emits a flat JSON <b>object</b> keyed by the {@code $position_deletes} metadata table's
     * {@code partition} struct field names, with <b>type-native</b> values (numbers/booleans unquoted). The two
     * shapes travel in the SAME thrift field ({@code TIcebergFileDesc.partition_data_json}) on different paths;
     * they are not interchangeable. BE does not parse this as JSON at all — it feeds it to Doris's STRUCT text
     * serde, which requires a leading '{', splits on ':'/',' and lower-cases keys before matching field names.
     * Critically, {@code DataTypeNullableSerDe::from_string} SWALLOWS any parse error into a NULL partition and
     * returns OK, so a wrong shape here is silent wrong data, never an error.
     *
     * <p>Values are resolved BY ICEBERG PARTITION FIELD ID, never by position: the metadata table reassigns
     * partition field ids and rebuilds each spec via {@code BaseMetadataTable.transformSpec}, so a delete
     * file's own spec is a subset of the output union type. Positional mapping would silently bind the wrong
     * value under partition evolution and survive a rename with a stale name. A field absent from the writing
     * spec is simply not put, and BE materializes the missing key as NULL.
     *
     * <p>Deliberate, documented divergence from legacy: Gson drops null members (so an absent value yields
     * {@code {}}), Jackson renders {@code {"p":null}}. BE reaches the same NULL either way — the literal 4-byte
     * {@code null} token and a missing key both hit {@code insert_default()}.
     *
     * @param outputPartitionFields the metadata table's {@code partition} struct fields, in output order
     * @param enableMappingVarbinary retained for callers with legacy catalog properties; bytes always use hex
     */
    static String getPartitionDataObjectJson(PartitionData partitionData, PartitionSpec partitionSpec,
            List<NestedField> outputPartitionFields, boolean enableMappingVarbinary, ZoneId zone) {
        List<NestedField> partitionTypes = partitionData.getPartitionType().asNestedType().fields();
        Map<Integer, Object> partitionValueByFieldId = new HashMap<>();
        List<PartitionField> fields = partitionSpec.fields();
        for (int i = 0; i < fields.size(); i++) {
            Type type = partitionTypes.get(i).type();
            Object value = partitionData.get(i);
            Object jsonValue = null;
            if (value != null) {
                if (type.typeId() == TypeID.BINARY || type.typeId() == TypeID.FIXED) {
                    // Typed hex keeps arbitrary partition bytes intact across the JSON boundary.
                    java.nio.ByteBuffer bytes =
                            org.apache.iceberg.types.Conversions.toByteBuffer(type, value).duplicate();
                    byte[] copy = new byte[bytes.remaining()];
                    bytes.get(copy);
                    jsonValue = "0x" + java.util.HexFormat.of().withUpperCase().formatHex(copy);
                } else {
                    jsonValue = getPartitionJsonValue(type, serializePartitionValue(type, value, zone));
                }
            }
            partitionValueByFieldId.put(fields.get(i).fieldId(), jsonValue);
        }
        ObjectNode partitionJson = EXACT_DECIMAL_MAPPER.createObjectNode();
        for (NestedField outputPartitionField : outputPartitionFields) {
            partitionJson.set(outputPartitionField.name(),
                    EXACT_DECIMAL_MAPPER.valueToTree(
                            partitionValueByFieldId.get(outputPartitionField.fieldId())));
        }
        try {
            return EXACT_DECIMAL_MAPPER.writeValueAsString(partitionJson);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new DorisConnectorException("Failed to serialize iceberg position_deletes partition data"
                    + " to JSON, error message is:" + e.getMessage(), e);
        }
    }

    /**
     * Re-type a serialized partition value for the {@code partition_data_json} object, so the emitted JSON
     * carries a native number/boolean rather than a quoted string. Port of legacy
     * {@code IcebergScanNode.getPartitionJsonValue}. BE's struct serde does strip quotes off values, so a
     * quoted number would often work by accident — but the default format options set
     * {@code converted_from_string=false}, so do not rely on it; match legacy and emit native types.
     *
     * <p>Binary fields are encoded directly as hex by {@link #getPartitionDataObjectJson}.
     */
    private static Object getPartitionJsonValue(Type type, String partitionValue) {
        if (partitionValue == null) {
            return null;
        }
        switch (type.typeId()) {
            case BOOLEAN:
                return Boolean.parseBoolean(partitionValue);
            case INTEGER:
                return Integer.parseInt(partitionValue);
            case LONG:
                return Long.parseLong(partitionValue);
            case FLOAT:
                return Float.parseFloat(partitionValue);
            case DOUBLE:
                return Double.parseDouble(partitionValue);
            case DECIMAL:
                return new BigDecimal(partitionValue);
            case STRING:
            case UUID:
            case DATE:
            case TIME:
            case TIMESTAMP:
                return partitionValue;
            default:
                return partitionValue;
        }
    }

    /**
     * Faithful port of legacy {@code IcebergUtils.serializePartitionValue}: render a single partition value
     * to its string form, dispatching on the iceberg {@link Type}. {@code null} values pass through as
     * {@code null}. BINARY and FIXED use hexadecimal text to preserve non-UTF8 bytes and empty values.
     */
    static String serializePartitionValue(Type type, Object value, ZoneId zone) {
        switch (type.typeId()) {
            case BOOLEAN:
            case INTEGER:
            case LONG:
            case STRING:
            case UUID:
            case DECIMAL:
                if (value == null) {
                    return null;
                }
                return value.toString();
            case FLOAT:
                if (value == null) {
                    return null;
                }
                return Float.toString((Float) value);
            case DOUBLE:
                if (value == null) {
                    return null;
                }
                return Double.toString((Double) value);
            case BINARY:
            case FIXED:
                if (value == null) {
                    return null;
                }
                return binaryHex((java.nio.ByteBuffer) value);
            case DATE:
                if (value == null) {
                    return null;
                }
                // Iceberg date is stored as days since epoch (1970-01-01).
                return LocalDate.ofEpochDay((Integer) value).format(DateTimeFormatter.ISO_LOCAL_DATE);
            case TIME:
                if (value == null) {
                    return null;
                }
                // Iceberg time is stored as microseconds since midnight.
                long micros = (Long) value;
                return LocalTime.ofNanoOfDay(micros * 1000).format(DateTimeFormatter.ISO_LOCAL_TIME);
            case TIMESTAMP_NANO:
                if (value == null) {
                    return null;
                }
                long nanos = (Long) value;
                LocalDateTime timestampNs = LocalDateTime.ofEpochSecond(
                        Math.floorDiv(nanos, 1_000_000_000L),
                        (int) Math.floorMod(nanos, 1_000_000_000L), ZoneOffset.UTC);
                if (((org.apache.iceberg.types.Types.TimestampNanoType) type).shouldAdjustToUTC()) {
                    return timestampNs.atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                }
                return timestampNs.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            case TIMESTAMP:
                if (value == null) {
                    return null;
                }
                // Iceberg timestamp is stored as microseconds since epoch (1970-01-01T00:00:00).
                long timestampMicros = (Long) value;
                LocalDateTime timestamp = LocalDateTime.ofEpochSecond(
                        Math.floorDiv(timestampMicros, 1_000_000),
                        (int) Math.floorMod(timestampMicros, 1_000_000) * 1000, ZoneOffset.UTC);
                // An explicit offset distinguishes both occurrences of a DST overlap at commit time.
                if (((TimestampType) type).shouldAdjustToUTC()) {
                    return timestamp.atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                }
                return timestamp.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            default:
                throw new UnsupportedOperationException("Unsupported type for serializePartitionValue: " + type);
        }
    }

    private static String binaryHex(java.nio.ByteBuffer value) {
        java.nio.ByteBuffer bytes = value.duplicate();
        byte[] copy = new byte[bytes.remaining()];
        bytes.get(copy);
        return "0x" + java.util.HexFormat.of().formatHex(copy);
    }

    // Canonical partition-timestamp format ("yyyy-MM-dd HH:mm:ss" with an optional micro/nano fraction),
    // the form BE renders human-readable partition values in. Legacy parsed via the nereids multi-format
    // DateLiteral.parseDateTime (connector-forbidden); the canonical form is the only one BE emits, so this
    // single formatter is equivalent in practice (DV-T04-c). Mirrors the scan-side IcebergTimeUtils tradeoff.
    private static final DateTimeFormatter TIMESTAMP_PARTITION_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .optionalEnd()
            .optionalStart().appendOffsetId().optionalEnd()
            .toFormatter();

    /**
     * Faithful port of legacy {@code IcebergUtils.parsePartitionValueFromString}: the write-direction inverse
     * of {@link #serializePartitionValue} — BE sends a human-readable partition string, this converts it to
     * the iceberg internal partition object (DATE -&gt; epoch-day Integer, TIMESTAMP -&gt; epoch-micros Long,
     * etc.) for {@link PartitionData}. {@code null} passes through as {@code null}.
     *
     * <p>Two documented deltas vs legacy (DV-T04-c/-f): the TIMESTAMP case parses the canonical format with an
     * explicit resolved {@code zone} (legacy used the multi-format nereids parser + a thread-local zone), and
     * FLOAT/DOUBLE normalize Doris's {@code nan}/{@code inf}/{@code infinity} spellings before parsing.</p>
     */
    static Object parsePartitionValueFromString(String valueStr, Type icebergType, ZoneId zone) {
        if (valueStr == null) {
            return null;
        }
        try {
            switch (icebergType.typeId()) {
                case STRING:
                    return valueStr;
                case UUID:
                    if (!valueStr.startsWith("0x")) {
                        return java.util.UUID.fromString(valueStr);
                    }
                    java.nio.ByteBuffer uuid = decodeBinaryPartitionValue(valueStr);
                    if (uuid.remaining() != 16) {
                        throw new IllegalArgumentException("UUID requires 16 bytes");
                    }
                    return new java.util.UUID(uuid.getLong(), uuid.getLong());
                case BINARY:
                case FIXED:
                    java.nio.ByteBuffer binary = decodeBinaryPartitionValue(valueStr);
                    if (icebergType.typeId() == TypeID.FIXED
                            && binary.remaining()
                                    != ((org.apache.iceberg.types.Types.FixedType) icebergType).length()) {
                        throw new IllegalArgumentException("Invalid fixed partition length");
                    }
                    return binary;
                case INTEGER:
                    return Integer.parseInt(valueStr);
                case LONG:
                    return Long.parseLong(valueStr);
                case FLOAT:
                    return Float.parseFloat(normalizeFloatingPointPartitionValue(valueStr));
                case DOUBLE:
                    return Double.parseDouble(normalizeFloatingPointPartitionValue(valueStr));
                case BOOLEAN:
                    return Boolean.parseBoolean(valueStr);
                case DATE:
                    // Iceberg date is days since epoch (1970-01-01).
                    return (int) LocalDate.parse(valueStr, DateTimeFormatter.ISO_LOCAL_DATE).toEpochDay();
                case TIME:
                    // Iceberg time is microseconds since midnight, the inverse of serializePartitionValue.
                    return LocalTime.parse(valueStr, DateTimeFormatter.ISO_LOCAL_TIME).toNanoOfDay() / 1000;
                case TIMESTAMP_NANO:
                    // Match the sink cast: a date-only static partition denotes midnight.
                    if (valueStr.length() == 10) {
                        return toEpochNanos(LocalDate.parse(valueStr, DateTimeFormatter.ISO_LOCAL_DATE).atStartOfDay());
                    }
                    java.time.temporal.TemporalAccessor parsedNs =
                            TIMESTAMP_PARTITION_FORMAT.parse(valueStr.replace('T', ' '));
                    LocalDateTime timestampNs = LocalDateTime.from(parsedNs);
                    ZoneOffset offset = parsedNs.query(java.time.temporal.TemporalQueries.offset());
                    if (offset != null) {
                        // The sink casts offset literals to session-local civil time before writing NTZ.
                        // Overwrite filters must target that same partition, not discard the input offset.
                        timestampNs = LocalDateTime.ofInstant(timestampNs.toInstant(offset), zone);
                    }
                    return toEpochNanos(timestampNs);
                case TIMESTAMP:
                    return parseTimestampToMicros(valueStr, (TimestampType) icebergType, zone);
                case DECIMAL:
                    return new BigDecimal(valueStr);
                default:
                    throw new IllegalArgumentException("Unsupported partition value type: " + icebergType);
            }
        } catch (Exception e) {
            throw new IllegalArgumentException(String.format(
                    "Failed to convert partition value '%s' to type %s", valueStr, icebergType), e);
        }
    }

    private static java.nio.ByteBuffer decodeBinaryPartitionValue(String value) {
        // The prefix separates arbitrary bytes from legacy text partition values.
        if (!value.startsWith("0x")) {
            throw new IllegalArgumentException("Binary partition values require a 0x prefix");
        }
        return java.nio.ByteBuffer.wrap(java.util.HexFormat.of().parseHex(value.substring(2)));
    }

    private static String normalizeFloatingPointPartitionValue(String valueStr) {
        if ("nan".equalsIgnoreCase(valueStr)) {
            return "NaN";
        }
        if ("inf".equalsIgnoreCase(valueStr) || "+inf".equalsIgnoreCase(valueStr)
                || "infinity".equalsIgnoreCase(valueStr) || "+infinity".equalsIgnoreCase(valueStr)) {
            return "Infinity";
        }
        if ("-inf".equalsIgnoreCase(valueStr) || "-infinity".equalsIgnoreCase(valueStr)) {
            return "-Infinity";
        }
        return valueStr;
    }

    private static long parseTimestampToMicros(String valueStr, TimestampType timestampType, ZoneId sessionZone) {
        java.time.temporal.TemporalAccessor parsed = TIMESTAMP_PARTITION_FORMAT.parse(valueStr.replace('T', ' '));
        LocalDateTime ldt = LocalDateTime.from(parsed);
        ZoneId explicitZone = parsed.query(java.time.temporal.TemporalQueries.zone());
        // Dynamic commits carry an offset; only unqualified static literals use the session zone.
        ZoneId zone = timestampType.shouldAdjustToUTC()
                ? (explicitZone != null ? explicitZone : sessionZone) : ZoneOffset.UTC;
        // Shift a local time in a gap forward by the gap length. Keep its fraction.
        // In New York, 2021-03-14 02:30:00.123456 becomes 03:30:00.123456-04:00.
        // The overwrite filter and the written rows must both use 07:30:00.123456 UTC.
        Instant instant = ldt.atZone(zone).toInstant();
        return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1000L;
    }

    /**
     * Faithful port of legacy {@code IcebergUtils.parsePartitionValuesFromJson}: parse a
     * {@code partition_data_json} array (the inverse of {@link #getPartitionDataJson}) back to its list of
     * serialized partition value strings. Rendered/parsed via iceberg's bundled Jackson rather than fe-core
     * Gson (DV-T04-d) — the JSON array of strings is byte-identical either way. A blank input or a parse
     * failure yields an empty list (legacy parity).
     */
    static List<String> parsePartitionValuesFromJson(String partitionDataJson) {
        if (partitionDataJson == null || partitionDataJson.trim().isEmpty()) {
            return new ArrayList<>();
        }
        try {
            return JsonUtil.mapper().readValue(partitionDataJson, new TypeReference<List<String>>() {});
        } catch (Exception e) {
            LOG.warn("Failed to parse partition data JSON: {}", partitionDataJson, e);
            return new ArrayList<>();
        }
    }

    // ─────────────────────────── B-2: MTMV partition enumeration (RANGE view) ───────────────────────────
    // Self-contained port of the legacy fe-core iceberg MTMV partition logic — the connector cannot import
    // fe-core, so it emits a NEUTRAL ConnectorMvccPartitionView (pre-rendered string bounds + resolved
    // snapshot-id freshness) and the generic PluginDrivenMvccExternalTable assembles the RangePartitionItems.
    // Source: master IcebergExternalTable.isValidRelatedTable / getPartitionSnapshot + IcebergUtils
    // .loadPartitionInfo / loadIcebergPartition / generateIcebergPartition / getPartitionRange /
    // mergeOverlapPartitions + IcebergPartitionInfo.getLatestSnapshotId.

    private static final String YEAR = "year";
    private static final String MONTH = "month";
    private static final String DAY = "day";
    private static final String HOUR = "hour";
    private static final Set<String> TIME_TRANSFORMS = Set.of(YEAR, MONTH, DAY, HOUR);

    // Master IcebergUtils.UNKNOWN_SNAPSHOT_ID: an empty table / a null last_updated_snapshot_id row.
    private static final long UNKNOWN_SNAPSHOT_ID = -1;

    private static final DateTimeFormatter RANGE_DATE_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd");
    private static final DateTimeFormatter RANGE_DATETIME_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    // Sort by partition-range LOW ascending; ties broken by HIGH descending (larger range first), so an
    // enclosing partition precedes the ones it encloses. Parity with master IcebergUtils.RangeComparator.
    private static final Comparator<RangeBuild> RANGE_COMPARATOR = (p1, p2) -> {
        int cmpLow = p1.lower.compareTo(p2.lower);
        return cmpLow == 0 ? p2.upper.compareTo(p1.upper) : cmpLow;
    };

    /**
     * Builds the connector-supplied {@link ConnectorMvccPartitionView} for an iceberg table acting as an MTMV
     * related (base) table. Port of master {@code IcebergExternalTable.getPartitionType} +
     * {@code IcebergUtils.loadPartitionInfo}: the eligibility gate decides RANGE vs UNPARTITIONED; the PARTITIONS
     * metadata table is enumerated at {@code pinnedSnapshotId} (or the table's CURRENT snapshot when it is
     * {@code < 0}); transform math yields each partition's {@code [lower, upper)} range; overlapping
     * (partition-evolution) ranges are merged; per-partition freshness is the resolved iceberg snapshot id. Must
     * be invoked inside {@code context.executeAuthenticated} (the PARTITIONS scan is a remote read).
     *
     * @param pinnedSnapshotId the query's pinned snapshot id (so the partition set + freshness stay consistent
     *        with the data-scan pin — the caller threads {@code beginQuerySnapshot}'s snapshot through the
     *        handle), or {@code < 0} to enumerate at the table's current (latest) snapshot.
     */
    static ConnectorMvccPartitionView buildMvccPartitionView(Table table, long pinnedSnapshotId) {
        return buildMvccPartitionView(table, pinnedSnapshotId, null, null);
    }

    /** Builds the style captured with the empty pin without consulting a later metadata generation. */
    static ConnectorMvccPartitionView buildResolvedEmptyMvccPartitionView(
            ConnectorMvccPartitionView.Style style) {
        if (style != ConnectorMvccPartitionView.Style.RANGE) {
            return ConnectorMvccPartitionView.unpartitioned();
        }
        return new ConnectorMvccPartitionView(ConnectorMvccPartitionView.Style.RANGE,
                ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID, Collections.emptyList(), 0L);
    }

    /**
     * Cache-aware overload (PERF-02): {@code id} + {@code cache} route the PARTITIONS scan through the
     * per-catalog {@link IcebergPartitionCache} for the selected snapshot and publication. {@code cache == null}
     * reads live (offline tests / no-cache catalog).
     */
    static ConnectorMvccPartitionView buildMvccPartitionView(Table table, long pinnedSnapshotId,
            TableIdentifier id, IcebergPartitionCache cache) {
        if (!isValidRelatedTable(table)) {
            return ConnectorMvccPartitionView.unpartitioned();
        }
        Snapshot snapshot = pinnedSnapshotId >= 0 ? table.snapshot(pinnedSnapshotId) : currentSnapshot(table);
        if (snapshot == null) {
            return pinnedSnapshotId >= 0 ? ConnectorMvccPartitionView.unpartitioned()
                    : buildResolvedEmptyMvccPartitionView(ConnectorMvccPartitionView.Style.RANGE);
        }

        int sourceId = table.spec().fields().get(0).sourceId();
        Type sourceType = table.schema().findType(sourceId);
        boolean checkLiveSpecs = table.specs().values().stream().anyMatch(spec -> !matchesTimeSpec(spec, sourceId));
        if (checkLiveSpecs && !hasOnlyTimeFiles(table, snapshot, sourceId)) {
            return ConnectorMvccPartitionView.unpartitioned();
        }

        long tableSnapshotId = snapshot.snapshotId();
        Snapshot floor = checkLiveSpecs ? refreshFloor(table, snapshot) : null;
        // Use the same selected snapshot object for the live-spec check and PARTITIONS, even
        // if loading a parent above replaced the REST catalog's snapshot objects.
        List<IcebergRawPartition> rows = loadRawPartitions(id, table, snapshot, cache);

        // Deduplicate by partition name (last-wins) BEFORE the merge, exactly like master, which keys both
        // nameToIcebergPartition and nameToPartitionItem by name (IcebergUtils.loadPartitionInfo).
        // Merging identical ranges under one name would make the name enclose itself and disappear.
        boolean evolved = table.specs().size() > 1 || table.spec().specId() != 0;
        Map<String, RangeBuild> allByName = new LinkedHashMap<>();
        boolean rowCountsHaveKnownRanges = pinnedSnapshotId >= 0 && supportsRangeRowCount(table);
        for (IcebergRawPartition raw : rows) {
            RangeBuild rb = buildRange(raw.name, raw.values.get(0), raw.transforms.get(0), sourceType,
                    raw.lastUpdateTime, raw.lastSnapshotId, raw.rowCount);
            // The DATE pruner can expand the NULL sentinel into a non-null day and
            // discard it for IS NULL. Ordinary ranges must avoid the sentinel year.
            boolean unsafeRange = raw.values.get(0) == null ? sourceType.typeId() == TypeID.DATE
                    : rb.lower.getYear() < 1 || rb.upper.getYear() > 9999;
            if (evolved && unsafeRange) {
                return ConnectorMvccPartitionView.unpartitioned();
            }
            // A renamed field can free its old name for another transform. After expiry the
            // same rendered name can then refer to different dates, so last-wins would lose rows.
            RangeBuild previous = allByName.put(rb.name, rb);
            if (raw.values.get(0) == null || previous != null) {
                rowCountsHaveKnownRanges = false;
            }
            if (evolved && previous != null
                    && (!previous.lower.equals(rb.lower) || !previous.upper.equals(rb.upper))) {
                return ConnectorMvccPartitionView.unpartitioned();
            }
        }

        Set<String> survivors = new LinkedHashSet<>(allByName.keySet());
        Map<String, Set<String>> mergeMap =
                mergeOverlapPartitions(new ArrayList<>(allByName.values()), survivors);

        List<ConnectorMvccPartition> partitions = new ArrayList<>(survivors.size());
        for (RangeBuild rb : allByName.values()) {
            if (!survivors.contains(rb.name)) {
                continue;   // enclosed by another partition -> merged away (master removes from originPartitions)
            }
            long latest = latestSnapshotId(rb.name, mergeMap, allByName);
            // Parity master getPartitionSnapshot: partition snapshot id <= 0 falls back to the table snapshot
            // id (always > 0 here — the empty-table case returned above), so no "table snapshot also invalid"
            // throw is reachable for a non-empty table.
            long freshness = latest > 0 ? latest : tableSnapshotId;
            if (floor != null) {
                Snapshot updated = table.snapshot(freshness);
                if (updated == null || updated.sequenceNumber() == 0) {
                    // V1 sequence numbers cannot order file changes relative to a removal.
                    freshness = tableSnapshotId;
                } else if (updated.sequenceNumber() < floor.sequenceNumber()) {
                    // An older file with a later clock can mask even an append after the removal.
                    freshness = updated.timestampMillis() < floor.timestampMillis()
                            ? floor.snapshotId() : tableSnapshotId;
                }
            }
            Set<String> merged = mergeMap.get(rb.name);
            // Multiple physical names can expose the same interval. Do not charge its total per name.
            long rowCount = rowCountsHaveKnownRanges && (!checkLiveSpecs || merged == null)
                    ? estimateRangeRows(rb, merged, allByName) : ConnectorPartitionInfo.UNKNOWN;
            if (checkLiveSpecs) {
                // Scans count physical names, while MTMV groups identical ranges. Keep each
                // name and distinguish these removal-aware versions across cleanup or rollback.
                for (String name : mergeMap.getOrDefault(rb.name, Collections.singleton(rb.name))) {
                    partitions.add(new ConnectorMvccPartition(name + "@time",
                            rb.lowerBound, rb.upperBound, freshness, rowCount));
                }
            } else {
                partitions.add(new ConnectorMvccPartition(rb.name, rb.lowerBound, rb.upperBound, freshness, rowCount));
            }
        }
        // Deterministic order (the generic model re-keys by name; sorting only stabilizes tests/diagnostics).
        partitions.sort(Comparator.comparing(ConnectorMvccPartition::getName));
        // The table's newest data-update time = max(lastUpdateTime) over the FULL deduped partition set
        // (allByName, NOT just survivors — master uses getNameToIcebergPartition() which keeps enclosed
        // partitions too). Byte-parity with master getNewestUpdateVersionOrTime: max(...).orElse(0).
        // Keep the previous zero marker for newly eligible histories. A surviving file's
        // timestamp cannot safely activate legacy SQL caching across a file removal.
        long newestUpdateMonotonicMarker = checkLiveSpecs ? 0L : allByName.values().stream()
                .mapToLong(rb -> rb.lastUpdateTime).max().orElse(0L);
        // The SqlCache quiet-window gate needs a genuine wall-clock epoch-millis value; last_updated_at is an
        // iceberg timestamp in MICROSECONDS, so normalize to millis here (the connector owns its unit). The
        // monotonic marker above stays micros for the version-token path (master parity).
        long newestUpdateWallClockMillis = newestUpdateMonotonicMarker / 1000;
        return new ConnectorMvccPartitionView(ConnectorMvccPartitionView.Style.RANGE,
                ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID, partitions,
                newestUpdateMonotonicMarker, newestUpdateWallClockMillis);
    }

    /**
     * The raw iceberg partition display names ({@code "f1=v1/f2=v2"}) of {@code table} at its CURRENT snapshot,
     * for SHOW PARTITIONS (single-column form). Unlike {@link #buildMvccPartitionView} this is NOT gated on the
     * MTMV eligibility rules — it lists the physical partitions of ANY partitioned iceberg table. An
     * unpartitioned or empty table yields an empty list. Must run inside {@code context.executeAuthenticated}.
     */
    static List<String> listPartitionNames(Table table) {
        return listPartitionNames(table, null, null);
    }

    /** Cache-aware overload (PERF-02): see {@link #buildMvccPartitionView(Table, long, TableIdentifier,
     * IcebergPartitionCache)}. Keyed by the table's CURRENT snapshot id. */
    static List<String> listPartitionNames(Table table, TableIdentifier id, IcebergPartitionCache cache) {
        if (table.spec().isUnpartitioned()) {
            return Collections.emptyList();
        }
        Snapshot current = currentSnapshot(table);
        if (current == null) {
            return Collections.emptyList();
        }
        List<IcebergRawPartition> raws = loadRawPartitions(id, table, current, cache);
        List<String> names = new ArrayList<>(raws.size());
        for (IcebergRawPartition raw : raws) {
            names.add(raw.name);
        }
        return names;
    }

    /**
     * The physical iceberg partitions of {@code table} at its CURRENT snapshot with per-partition metadata,
     * for the generic {@code ConnectorMetadata.listPartitions} SPI hook. Each {@link ConnectorPartitionInfo}
     * carries the display name ({@code "f1=v1/f2=v2"}) and a value map keyed by the partition-field SOURCE
     * column name (case-preserved) so {@code PluginDrivenExternalTable.getNameToPartitionItems} can index it by
     * the generic partition-column remote name. Unlike the MTMV {@link #buildMvccPartitionView} this is NOT gated on
     * the MTMV eligibility rules — it enumerates ANY partitioned iceberg table so the generic node can report a
     * real {@code selectedPartitionNum} (EXPLAIN {@code partition=N/M} + SQL-block-rule {@code partition_num}
     * enforcement). An unpartitioned or empty table yields an empty list. Must run inside
     * {@code context.executeAuthenticated}.
     */
    static List<ConnectorPartitionInfo> listPartitions(Table table) {
        return listPartitions(table, null, null);
    }

    /** Cache-aware overload (PERF-02): see {@link #buildMvccPartitionView(Table, long, TableIdentifier,
     * IcebergPartitionCache)}. Keyed by the table's CURRENT snapshot id. */
    static List<ConnectorPartitionInfo> listPartitions(Table table, TableIdentifier id, IcebergPartitionCache cache) {
        return listPartitions(table, -1L, id, cache);
    }

    static List<ConnectorPartitionInfo> listPartitions(Table table, long pinnedSnapshotId,
            TableIdentifier id, IcebergPartitionCache cache) {
        if (table.spec().isUnpartitioned()) {
            return Collections.emptyList();
        }
        Snapshot current = pinnedSnapshotId >= 0 ? table.snapshot(pinnedSnapshotId) : currentSnapshot(table);
        if (current == null) {
            return Collections.emptyList();
        }
        List<IcebergRawPartition> raws;
        try {
            raws = loadRawPartitions(id, table, current, cache);
        } catch (ValidationException e) {
            if (!isDroppedPartitionSourceColumn(e)) {
                // A different iceberg validation error (not the dropped-partition-source-column case) — fail loud.
                throw e;
            }
            // Partition evolution can leave a HISTORICAL spec referencing a source column that was later
            // DROPPED. Building the PARTITIONS metadata table unifies the partition type across ALL specs, and
            // iceberg PartitionSpec.partitionType() throws ValidationException ("Cannot find source column for
            // partition field: ...") for the orphaned field. This list is DISPLAY/enforcement metadata only
            // (selectedPartitionNum + partition_num block-rule), never the read set — a full-table scan must not
            // fail just because the partition display cannot be computed. Degrade to UNPARTITIONED display (empty
            // list); the data scan is unaffected. Only this specific class is swallowed: an auth/IO failure is a
            // different exception type and still propagates from loadRawPartitions.
            LOG.warn("Cannot list partitions for iceberg table {}: a partition field's source column was dropped "
                    + "(partition evolution); reporting UNPARTITIONED. Cause: {}", table.name(), e.getMessage());
            return Collections.emptyList();
        }
        List<ConnectorPartitionInfo> partitions = new ArrayList<>(raws.size());
        for (IcebergRawPartition raw : raws) {
            // Keyed by the partition field's SOURCE column name; a source column feeding two spec fields
            // (bucket(8, c) + truncate(10, c)) collapses to ONE entry, last field wins — the map has always
            // behaved this way, and the FE partition-column CSV is deduped the same way
            // (IcebergConnectorMetadata.buildTableSchema).
            Map<String, String> values = new LinkedHashMap<>();
            Map<String, ConnectorType> valueTypes = new LinkedHashMap<>();
            for (int i = 0; i < raw.columnNames.size(); ++i) {
                String value = raw.values.get(i);
                // Keep the physical DAY ordinal for SHOW and RANGE. A SQL DATE needs its calendar value.
                if (raw.recoveredDayOnDate && value != null) {
                    LocalDate day = LocalDate.ofEpochDay(Long.parseLong(value));
                    // The SQL date parser accepts extended years that DATEV2 cannot represent. Keep
                    // the original ordinal outside the supported yyyy-MM-dd range, as before recovery.
                    if (day.getYear() >= 1 && day.getYear() <= 9999) {
                        value = day.toString();
                    }
                }
                values.put(raw.columnNames.get(i), value);
                valueTypes.put(raw.columnNames.get(i), raw.types.get(i));
            }
            // Ordered values, one per DISTINCT source column in first-occurrence order; supplied so fe-core
            // skips the name parse. Derived from the deduped map rather than from raw.columnNames so the
            // tuple arity always equals the deduped partition-column count fe-core declares — fe-core zips
            // the two positionally (PluginDrivenExternalTable.toListPartitionItem's load-bearing
            // checkState), so emitting one value per spec FIELD against one column per DISTINCT source
            // column would skip every partition and silently disable pruning.
            // Typed NULLs must not be parsed as bytes (or confused with a STRING value "null").
            List<String> orderedValues = new ArrayList<>(values.size());
            List<Boolean> nullFlags = new ArrayList<>(values.size());
            for (String value : values.values()) {
                orderedValues.add(String.valueOf(value));
                nullFlags.add(value == null);
            }
            partitions.add(new ConnectorPartitionInfo(raw.name, values, Collections.emptyMap(),
                    ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN,
                    ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN,
                    orderedValues, nullFlags, new ArrayList<>(valueTypes.values())));
        }
        return partitions;
    }

    static Snapshot currentSnapshot(Table table) {
        Snapshot current = table.currentSnapshot();
        // A concurrent REST history load can fail after the statement acquired its lease.
        // Never publish an empty pin or empty partitions for a response that had a current snapshot.
        if (current == null && table instanceof BaseTable
                && IcebergPartitionCache.hadCurrentSnapshot(((BaseTable) table).operations().current())) {
            throw new IllegalStateException("REST response lost its current snapshot for " + table.name());
        }
        return current;
    }

    // PARTITIONS sees only surviving files. Removing an older file can leave the newest file
    // unchanged, so no partition version can precede the last non-append commit.
    private static Snapshot refreshFloor(Table table, Snapshot snapshot) {
        Snapshot floor = snapshot;
        while (DataOperations.APPEND.equals(floor.operation()) && floor.parentId() != null) {
            // A RowDelta that adds data can be labeled APPEND even when removing a
            // delete file restores rows in a different partition.
            if (floor.summary() == null || floor.summary().containsKey(SnapshotSummary.REMOVED_DELETE_FILES_PROP)) {
                break;
            }
            Snapshot parent = table.snapshot(floor.parentId());
            if (parent == null) {
                break;
            }
            // PARTITIONS selects by timestamp and cannot reliably order ties or clock regressions.
            if (parent.timestampMillis() >= floor.timestampMillis()) {
                return snapshot;
            }
            floor = parent;
        }
        return floor;
    }

    // The current spec defines the FE partition column, including for a resolved empty snapshot.
    // Historical specs are checked against the actual scan snapshot in buildMvccPartitionView.
    static boolean isValidRelatedTable(Table table) {
        PartitionSpec current = table.spec();
        if (current.fields().size() != 1) {
            return false;
        }
        int sourceId = current.fields().get(0).sourceId();
        NestedField source = table.schema().asStruct().field(sourceId);
        // The FE binds partition columns through a comma-separated list of trimmed top-level names.
        return source != null && !source.name().isEmpty() && !source.name().contains(",")
                && source.name().equals(source.name().trim())
                && matchesTimeSpec(current, sourceId);
    }

    private static boolean matchesTimeSpec(PartitionSpec spec, int sourceId) {
        if (spec == null || spec.fields().size() != 1) {
            return false;
        }
        PartitionField field = spec.fields().get(0);
        Type type = spec.schema().findType(sourceId);
        // Calendar boundaries and the NULL sentinel can exceed TIMESTAMP_NS's domain.
        return field.sourceId() == sourceId && type != null && type.typeId() != TypeID.TIMESTAMP_NANO
                && TIME_TRANSFORMS.contains(field.transform().toString());
    }

    private static boolean hasOnlyTimeFiles(Table table, Snapshot snapshot, int sourceId) {
        // PARTITIONS merges equal tuples across specs. Check both data and delete manifests
        // before interpreting the tuples. Iceberg treats unknown file counts as possibly live.
        for (ManifestFile manifest : snapshot.allManifests(table.io())) {
            if ((manifest.hasAddedFiles() || manifest.hasExistingFiles())
                    && !matchesTimeSpec(table.specs().get(manifest.partitionSpecId()), sourceId)) {
                return false;
            }
        }
        return true;
    }

    private static PartitionSpec recoverTimeSpec(Table table, StructProjection data, Map<Integer, Integer> ordinals,
            PartitionSpec nullSpec) {
        // Expiry can leave spec ID zero. Only the original transform's field is populated.
        int sourceId = table.spec().fields().get(0).sourceId();
        for (PartitionSpec spec : table.specs().values()) {
            if (matchesTimeSpec(spec, sourceId)) {
                Integer ordinal = ordinals.get(spec.fields().get(0).fieldId());
                if (ordinal != null && data.get(ordinal, Integer.class) != null) {
                    return spec;
                }
            }
        }
        if (nullSpec != null) {
            return nullSpec;
        }
        // All time transforms give NULL the same range. Preserve the SDK display fallback
        // when the summaries cannot identify a unique field.
        PartitionSpec initial = table.specs().get(0);
        return matchesTimeSpec(initial, sourceId) ? initial : table.spec();
    }

    /**
     * Port of master {@code IcebergUtils.loadIcebergPartition} + {@code generateIcebergPartition}: scan the
     * PARTITIONS metadata table at {@code snapshotId} and reduce each row to an {@link IcebergRawPartition}.
     * {@code last_updated_at} (row 9) / {@code last_updated_snapshot_id} (row 10) are optional, so a missing
     * value (NPE on the typed getter) degrades to {@code 0} / {@code UNKNOWN_SNAPSHOT_ID}, exactly like master.
     */
    /**
     * The cross-query PARTITIONS-scan de-duplication seam (PERF-02): when {@code cache} is non-null the raw
     * partition list is served from / populated into the per-catalog {@link IcebergPartitionCache} keyed by
     * {@code (id, snapshotId, schemaId, specId, metadataVersion)}. Expiry or spec evolution can change
     * the projection and per-partition versions without creating a snapshot.
     * A {@code null} cache (offline unit tests / the no-cache catalog) reads live every call. The cached list is
     * unmodifiable so a shared entry cannot be mutated by a concurrent reader; loader exceptions propagate
     * verbatim so callers keep their own degradation, and a failed scan is not cached.
     */
    private static List<IcebergRawPartition> loadRawPartitions(TableIdentifier id, Table table, Snapshot snapshot,
            IcebergPartitionCache cache) {
        long snapshotId = snapshot.snapshotId();
        if (cache == null) {
            return loadRawPartitionsUncached(table, snapshot);
        }
        int schemaId = table.schema().schemaId();
        Optional<String> version = IcebergPartitionCache.metadataVersion(table, snapshotId, schemaId);
        if (version.isEmpty()) {
            return loadRawPartitionsUncached(table, snapshot);
        }
        return cache.getOrLoad(new IcebergPartitionCache.Key(
                        id, snapshotId, schemaId, table.spec().specId(), version.get()),
                () -> Collections.unmodifiableList(loadRawPartitionsUncached(table, snapshot)));
    }

    private static List<IcebergRawPartition> loadRawPartitionsUncached(Table table, Snapshot snapshot) {
        long snapshotId = snapshot.snapshotId();
        StructType unifiedPartitionType = Partitioning.partitionType(table);
        Map<Integer, Integer> partitionFieldOrdinals = new HashMap<>();
        for (int i = 0; i < unifiedPartitionType.fields().size(); i++) {
            partitionFieldOrdinals.put(unifiedPartitionType.fields().get(i).fieldId(), i);
        }
        FileOrigins origins = new FileOrigins();
        Table partitionsTable = partitionsTableWithPinnedSnapshot(table, snapshot, origins);
        List<IcebergRawPartition> partitions = new ArrayList<>();
        var timeOnly = Suppliers.memoize(() -> isValidRelatedTable(table)
                && hasOnlyTimeFiles(table, snapshot, table.spec().fields().get(0).sourceId()));
        try (CloseableIterable<FileScanTask> tasks = partitionsTable.newScan().useSnapshot(snapshotId).planFiles()) {
            // PARTITIONS already loaded this list. Its summaries require no further manifest reads.
            ActiveFields fields = snapshot.manifestListLocation() == null ? ActiveFields.NONE
                    : activeFields(table.specs(), snapshot.allManifests(partitionsTable.io()), partitionFieldOrdinals);
            for (FileScanTask task : tasks) {
                CloseableIterable<StructLike> rows = task.asDataTask().rows();
                boolean uncertainOrigins = origins.isUncertain(snapshot, rows);
                for (StructLike row : rows) {
                    int specId = row.get(1, Integer.class);
                    PartitionSpec liveSpec = table.specs().get(specId);
                    // With an expired creator Iceberg reports spec zero, even if that spec
                    // still exists but its files have disappeared. Check manifests once per scan.
                    boolean missingSpec = specId == 0 && (liveSpec == null
                            || (table.specs().size() > 1 && row.get(10, Long.class) == null));
                    if (missingSpec && timeOnly.get()) {
                        liveSpec = recoverTimeSpec(table, row.get(0, StructProjection.class), partitionFieldOrdinals,
                                fields.uniqueNullSpec());
                    } else if (missingSpec) {
                        // Spec zero can still exist but belong to a different live field. Use
                        // the projected field when unambiguous, otherwise keep the SDK fallback.
                        StructLike data = row.get(0, StructLike.class);
                        PartitionSpec inferred = fields.byField.isEmpty()
                                ? recoverProjectedSpec(table.specs(), data, partitionFieldOrdinals)
                                : fields.recoverSingleField(data, partitionFieldOrdinals);
                        if (inferred != null) {
                            liveSpec = inferred;
                        }
                    }
                    Preconditions.checkState(liveSpec != null, "Unknown Iceberg partition spec %s", specId);
                    boolean hasUnrepresentableField = liveSpec.fields().stream()
                            .anyMatch(field -> !partitionFieldOrdinals.containsKey(field.fieldId()));
                    if (hasUnrepresentableField) {
                        // Only specs represented by live partition rows affect this snapshot. Rejecting an
                        // orphaned but file-free historical spec would hide otherwise valid current partitions.
                        LOG.warn("Cannot represent a live historical partition spec for iceberg table {}; "
                                + "reporting an empty partition display.", table.name());
                        return Collections.emptyList();
                    }
                    long rowsInPartition = fields.byField.isEmpty()
                            ? ConnectorPartitionInfo.UNKNOWN : estimateRows(row);
                    boolean recoveredDayOnDate = missingSpec && liveSpec.specId() != specId
                            && DAY.equals(liveSpec.fields().get(0).transform().toString())
                            && table.schema().findType(liveSpec.fields().get(0).sourceId()).typeId() == TypeID.DATE;
                    partitions.add(generateRawPartition(table, row, liveSpec, partitionFieldOrdinals,
                            rowsInPartition, recoveredDayOnDate, uncertainOrigins));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to get Iceberg table " + table.name() + " partition info", e);
        }
        return partitions;
    }

    static boolean supportsRangeRowCount(Table table) {
        int formatVersion = IcebergWriterHelper.getFormatVersion(table);
        // V4 root manifests can use additional entry statuses with different accounting.
        return formatVersion >= 2 && formatVersion <= 3;
    }

    private static final class ActiveFields {
        private static final ActiveFields NONE =
                new ActiveFields(Collections.emptyMap(), Collections.emptySet());

        private final Map<Integer, PartitionSpec> byField;
        private final Set<Integer> nullCandidates;

        private ActiveFields(Map<Integer, PartitionSpec> byField, Set<Integer> nullCandidates) {
            this.byField = byField;
            this.nullCandidates = nullCandidates;
        }

        private PartitionSpec uniqueNullSpec() {
            return nullCandidates.size() == 1 ? byField.get(nullCandidates.iterator().next()) : null;
        }

        private PartitionSpec recoverSingleField(StructLike data, Map<Integer, Integer> ordinals) {
            for (Map.Entry<Integer, PartitionSpec> entry : byField.entrySet()) {
                if (data.get(ordinals.get(entry.getKey()), Object.class) != null) {
                    return entry.getValue();
                }
            }
            return uniqueNullSpec();
        }
    }

    // A multi-field spec prevents range estimates but does not erase values in the unified tuple.
    // An absent field projects to NULL, so only populated fields can rule out a candidate spec.
    private static PartitionSpec recoverProjectedSpec(Map<Integer, PartitionSpec> specs, StructLike data,
            Map<Integer, Integer> ordinals) {
        Set<Integer> populated = new HashSet<>();
        ordinals.forEach((fieldId, ordinal) -> {
            if (data.get(ordinal, Object.class) != null) {
                populated.add(fieldId);
            }
        });
        if (populated.isEmpty()) {
            return null;
        }
        PartitionSpec match = null;
        for (PartitionSpec spec : specs.values()) {
            long matches = spec.fields().stream().filter(field -> populated.contains(field.fieldId())).count();
            if (matches == populated.size()) {
                if (match != null) {
                    return null;
                }
                match = spec;
            }
        }
        return match;
    }

    private static ActiveFields activeFields(Map<Integer, PartitionSpec> specs, List<ManifestFile> manifests,
            Map<Integer, Integer> ordinals) {
        Map<Integer, PartitionSpec> byField = new LinkedHashMap<>();
        Set<Integer> nullCandidates = new HashSet<>();
        Set<String> names = new HashSet<>();
        for (ManifestFile manifest : manifests) {
            // A v1 manifest carried into v2 can have a synthetic spec ID.
            if (manifest.sequenceNumber() <= 0) {
                return ActiveFields.NONE;
            }
            if (!manifest.hasAddedFiles() && !manifest.hasExistingFiles()) {
                continue;
            }
            PartitionSpec spec = specs.get(manifest.partitionSpecId());
            if (spec.fields().size() != 1) {
                return ActiveFields.NONE;
            }
            PartitionField field = spec.fields().get(0);
            PartitionSpec previous = byField.putIfAbsent(field.fieldId(), spec);
            // Iceberg groups by unified field ID. Aliases or reused names can make the displayed range
            // depend on which file supplied the row's last update.
            if (previous != null && !previous.fields().get(0).name().equals(field.name())) {
                return ActiveFields.NONE;
            }
            if (previous == null && !names.add(field.name())) {
                return ActiveFields.NONE;
            }
            // Dropping a source column projects even its non-null values to an all-null row.
            if (!ordinals.containsKey(field.fieldId())) {
                return ActiveFields.NONE;
            }
            // Summaries include deleted entries. Only a negative summary can rule out a candidate.
            List<ManifestFile.PartitionFieldSummary> summaries = manifest.partitions();
            if (summaries == null || summaries.isEmpty() || summaries.get(0).containsNull()) {
                nullCandidates.add(field.fieldId());
            }
        }
        return new ActiveFields(byField, nullCandidates);
    }

    private static long fileCount(StructLike row) {
        return row.get(3, Integer.class).longValue() + row.get(6, Integer.class) + row.get(8, Integer.class);
    }

    private static long estimateRows(StructLike row) {
        // PARTITIONS.record_count sums live data files before position/equality deletes. The SDK uses
        // unchecked addition, so reject visible anomalies but never treat this estimate as a guarantee.
        long records = row.get(2, Long.class);
        int files = row.get(3, Integer.class);
        return records < 0 || (records == 0 && files > 0) ? ConnectorPartitionInfo.UNKNOWN : records;
    }

    // PARTITIONS visits live entries before returning grouped rows. It ignores missing origins
    // and chooses by wall time, so equal timestamps can make the winner depend on manifest order.
    private static final class FileOrigins {
        private final TreeMap<Long, Snapshot> byTime = new TreeMap<>();
        private Snapshot last;
        private long nonPinnedFiles;
        private boolean uncertain;

        private boolean isUncertain(Snapshot pin, Iterable<StructLike> rows) {
            if (uncertain) {
                return true;
            }
            observe(pin);
            if (!uncertain) {
                return false;
            }
            // Planning also calls snapshot(pin). Only if the pin would make ordering ambiguous,
            // check whether it actually contributed a file. PARTITIONS resolves one origin per
            // live entry and materializes one in-memory task, including both delete file counts.
            long files = 0;
            for (StructLike row : rows) {
                files += fileCount(row);
            }
            return files != nonPinnedFiles;
        }

        private void observe(Snapshot origin) {
            if (uncertain) {
                return;
            }
            if (origin == null) {
                uncertain = true;
                return;
            }
            // Adjacent entries from the same append normally share one snapshot object.
            if (origin == last) {
                return;
            }
            last = origin;
            long time = origin.timestampMillis();
            Snapshot previous = byTime.putIfAbsent(time, origin);
            if (previous != null) {
                uncertain = previous.snapshotId() != origin.snapshotId();
                return;
            }
            // Positive sequence numbers must agree with the SDK's timestamp ordering.
            var earlier = byTime.lowerEntry(time);
            var later = byTime.higherEntry(time);
            uncertain = (earlier != null && outOfOrder(earlier.getValue(), origin))
                    || (later != null && outOfOrder(origin, later.getValue()));
        }

        private static boolean outOfOrder(Snapshot earlier, Snapshot later) {
            return later.sequenceNumber() > 0 && earlier.sequenceNumber() > later.sequenceNumber();
        }
    }

    private static Table partitionsTableWithPinnedSnapshot(Table table, Snapshot snapshot, FileOrigins origins) {
        Preconditions.checkArgument(table instanceof HasTableOperations,
                "Cannot create metadata table for non-data table: %s", table);
        BaseTable base = table instanceof BaseTable ? (BaseTable) table
                : new BaseTable(((HasTableOperations) table).operations(), table.name());
        long snapshotId = snapshot.snapshotId();
        // REST REFS can replace the snapshot objects when PARTITIONS resolves file origins.
        // Keep the planned snapshot object fixed while leaving the origin lookups on the original table.
        BaseTable pinned = new BaseTable(base.operations(), base.name(), base.reporter(), base.labels()) {
            @Override
            public Snapshot snapshot(long id) {
                if (id == snapshotId) {
                    return snapshot;
                }
                Snapshot origin = base.snapshot(id);
                origins.nonPinnedFiles++;
                origins.observe(origin);
                return origin;
            }

            @Override
            public FileIO io() {
                return base.io();
            }
        };
        return MetadataTableUtils.createMetadataTableInstance(pinned, MetadataTableType.PARTITIONS);
    }

    private static IcebergRawPartition generateRawPartition(
            Table table, StructLike row, PartitionSpec partitionSpec, Map<Integer, Integer> partitionFieldOrdinals,
            long rowCount, boolean recoveredDayOnDate, boolean uncertainOrigins) {
        // PARTITIONS row layout: 0 partitionData, 1 spec_id, 9 last_updated_at, 10 last_updated_snapshot_id.
        Preconditions.checkState(!table.spec().fields().isEmpty(), table.name() + " is not a partition table.");
        StructProjection partitionData = row.get(0, StructProjection.class);
        StringBuilder sb = new StringBuilder();
        List<String> partitionColumnNames = new ArrayList<>();
        List<String> partitionValues = new ArrayList<>();
        List<String> transforms = new ArrayList<>();
        List<ConnectorType> valueTypes = new ArrayList<>();
        for (int i = 0; i < partitionSpec.fields().size(); ++i) {
            PartitionField partitionField = partitionSpec.fields().get(i);
            Class<?> fieldClass = partitionSpec.javaClasses()[i];
            // Iceberg 1.11 projects every metadata row into the table-wide unified partition struct; a spec-local
            // position can therefore point at a different evolved field, so resolve the ordinal by field ID.
            int ordinal = partitionFieldOrdinals.get(partitionField.fieldId());
            Object o = partitionData.get(ordinal, fieldClass);
            String fieldValue = o == null ? null : o.toString();
            Type fieldType = partitionSpec.partitionType().fields().get(i).type();
            valueTypes.add(IcebergTypeMapping.fromIcebergType(fieldType, true, true));
            // ByteBuffer.toString() describes its bounds, not the partition bytes. Use the
            // transformed type so bucket(binary) remains an integer while identity/truncate keep bytes.
            if (fieldType.typeId() == Type.TypeID.BINARY || fieldType.typeId() == Type.TypeID.FIXED) {
                fieldValue = serializePartitionValue(fieldType, o, ZoneOffset.UTC);
            } else if (fieldType.typeId() == Type.TypeID.UUID && o != null) {
                // FE parses this typed value as UUID; binary hex would silently drop the partition.
                fieldValue = serializePartitionValue(fieldType, o, ZoneOffset.UTC);
            }
            sb.append(partitionField.name()).append("=").append(fieldValue).append("/");
            // Resolve the partition field's SOURCE column name (case-preserved), matching the generic
            // "partition_columns" contract in IcebergConnectorMetadata.buildTableSchema; fall back to the
            // field name for a source-less field (e.g. void transform). #65094: these are the
            // ConnectorPartitionInfo value-map keys (listPartitions) that getNameToPartitionItems looks up by
            // the case-preserved partition_columns remote name, so they MUST carry the same case (else a
            // mixed-case partition column's value is dropped).
            NestedField source = table.schema().findField(partitionField.sourceId());
            partitionColumnNames.add(source != null ? source.name() : partitionField.name());
            partitionValues.add(fieldValue);
            transforms.add(partitionField.transform().toString());
        }
        if (sb.length() > 0) {
            sb.delete(sb.length() - 1, sb.length());
        }
        long lastUpdateTime;
        try {
            lastUpdateTime = row.get(9, Long.class);
        } catch (NullPointerException e) {
            lastUpdateTime = 0;
        }
        Long reported = row.get(10, Long.class);
        // A known single file cannot hide another origin. For a multi-file group Iceberg can
        // report an older surviving id even when a newer file still contributes rows. Include
        // position and equality deletes, which also participate in last_updated_snapshot_id.
        boolean uncertain = uncertainOrigins && fileCount(row) > 1;
        long lastSnapshotId = reported == null || uncertain ? UNKNOWN_SNAPSHOT_ID : reported;
        return new IcebergRawPartition(sb.toString(), partitionColumnNames, partitionValues, transforms,
                valueTypes, lastUpdateTime, lastSnapshotId, rowCount, recoveredDayOnDate);
    }

    /**
     * Port of master {@code IcebergUtils.getPartitionRange}, but emits PRE-RENDERED string bounds (fe-core owns
     * {@code PartitionKey}). The {@code [lower, upper)} {@link LocalDateTime} interval is kept for the overlap
     * merge; the string bounds are rendered with the partition source column's date/datetime form. A NULL
     * partition value yields lower {@code "0000-01-01"} and an EMPTY upper bound — the signal for the generic
     * model to derive the exclusive upper as {@code lowerKey.successor()} (which is column-type/scale aware and
     * lives in fe-core), matching master's {@code nullLowKey.successor()}.
     */
    static RangeBuild buildRange(String name, String value, String transform, Type sourceType,
            long lastUpdateTime, long lastSnapshotId) {
        return buildRange(name, value, transform, sourceType, lastUpdateTime, lastSnapshotId,
                ConnectorPartitionInfo.UNKNOWN);
    }

    private static RangeBuild buildRange(String name, String value, String transform, Type sourceType,
            long lastUpdateTime, long lastSnapshotId, long rowCount) {
        if (value == null) {
            LocalDateTime nullLower = LocalDateTime.of(0, 1, 1, 0, 0, 0);
            return new RangeBuild(name, nullLower, nullLower.plusDays(1),
                    Collections.singletonList("0000-01-01"), Collections.emptyList(),
                    lastUpdateTime, lastSnapshotId, rowCount);
        }
        LocalDateTime epoch = Instant.EPOCH.atZone(ZoneId.of("UTC")).toLocalDateTime();
        long longValue = Long.parseLong(value);
        LocalDateTime target;
        LocalDateTime lower;
        LocalDateTime upper;
        switch (transform) {
            case HOUR:
                target = epoch.plusHours(longValue);
                lower = LocalDateTime.of(target.getYear(), target.getMonth(), target.getDayOfMonth(),
                        target.getHour(), 0, 0);
                upper = lower.plusHours(1);
                break;
            case DAY:
                target = epoch.plusDays(longValue);
                lower = LocalDateTime.of(target.getYear(), target.getMonth(), target.getDayOfMonth(), 0, 0, 0);
                upper = lower.plusDays(1);
                break;
            case MONTH:
                target = epoch.plusMonths(longValue);
                lower = LocalDateTime.of(target.getYear(), target.getMonth(), 1, 0, 0, 0);
                upper = lower.plusMonths(1);
                break;
            case YEAR:
                target = epoch.plusYears(longValue);
                lower = LocalDateTime.of(target.getYear(), Month.JANUARY, 1, 0, 0, 0);
                upper = lower.plusYears(1);
                break;
            default:
                throw new RuntimeException("Unsupported transform " + transform);
        }
        // Master renders the bound with the Doris partition-column type (the source column): iceberg DATE ->
        // "yyyy-MM-dd", iceberg TIMESTAMP/TIMESTAMPTZ -> "yyyy-MM-dd HH:mm:ss" (HOUR's source is always a
        // timestamp). Equivalent to master's c.getType().isDate()||isDateV2() formatter switch.
        DateTimeFormatter formatter = sourceType.typeId() == TypeID.DATE ? RANGE_DATE_FORMAT : RANGE_DATETIME_FORMAT;
        return new RangeBuild(name, lower, upper,
                Collections.singletonList(lower.format(formatter) + rangeOffset(sourceType)),
                Collections.singletonList(upper.format(formatter) + rangeOffset(sourceType)),
                lastUpdateTime, lastSnapshotId, rowCount);
    }

    private static String rangeOffset(Type type) {
        // Transform bounds are UTC instants; an explicit offset prevents session-zone reinterpretation.
        return type.typeId() == TypeID.TIMESTAMP && ((TimestampType) type).shouldAdjustToUTC() ? "+00:00" : "";
    }

    /**
     * Port of master {@code IcebergUtils.mergeOverlapPartitions}: merge an enclosed partition's range into the
     * enclosing one (a partition-evolution DAY range inside a MONTH range becomes one Doris partition). Removes
     * the enclosed names from {@code survivors} (mutated in place, mirroring master's {@code originPartitions
     * .remove}) and returns the enclosing-name -> {enclosing + enclosed names} map used to resolve the merged
     * partition's freshness. The merge is on aligned time {@link LocalDateTime} intervals, equivalent to
     * master's {@code Range<PartitionKey>.encloses} (year/month/day/hour ranges never partially intersect).
     */
    static Map<String, Set<String>> mergeOverlapPartitions(List<RangeBuild> builds, Set<String> survivors) {
        List<RangeBuild> entries = new ArrayList<>(builds);
        entries.sort(RANGE_COMPARATOR);
        Map<String, Set<String>> map = new HashMap<>();
        for (int i = 0; i < entries.size() - 1; i++) {
            RangeBuild first = entries.get(i);
            String firstKey = first.name;
            RangeBuild second = entries.get(i + 1);
            String secondKey = second.name;
            while (i < entries.size() && encloses(first, second)) {
                survivors.remove(secondKey);
                map.putIfAbsent(firstKey, new HashSet<>(Collections.singleton(firstKey)));
                final String finalSecondKey = secondKey;
                map.computeIfPresent(firstKey, (key, value) -> {
                    value.add(finalSecondKey);
                    return value;
                });
                i++;
                if (i >= entries.size() - 1) {
                    break;
                }
                second = entries.get(i + 1);
                secondKey = second.name;
            }
        }
        return map;
    }

    /** Closed-open {@code a} encloses {@code b} iff {@code a.lower <= b.lower && b.upper <= a.upper}. */
    private static boolean encloses(RangeBuild a, RangeBuild b) {
        return !a.lower.isAfter(b.lower) && !b.upper.isAfter(a.upper);
    }

    private static long estimateRangeRows(RangeBuild range, Set<String> mergedNames,
            Map<String, RangeBuild> allByName) {
        if (mergedNames == null) {
            return range.rowCount;
        }
        // The existing merge set includes the enclosing partition itself exactly once.
        long total = 0;
        for (String name : mergedNames) {
            long rows = allByName.get(name).rowCount;
            if (rows == ConnectorPartitionInfo.UNKNOWN || rows > Long.MAX_VALUE - total) {
                return ConnectorPartitionInfo.UNKNOWN;
            }
            total += rows;
        }
        return total;
    }

    /**
     * Port of master {@code IcebergPartitionInfo.getLatestSnapshotId}: for a merged (enclosing) partition, the
     * snapshot id of the most-recently-updated iceberg partition if all member origins are known.
     * For a standalone partition, use its own last snapshot id. The lookup uses {@code allByName} (the FULL
     * set), NOT the survivor set — master keeps {@code nameToIcebergPartition} complete and only prunes the item
     * map, so an enclosed partition's snapshot id is still resolvable here.
     */
    static long latestSnapshotId(String name, Map<String, Set<String>> mergeMap,
            Map<String, RangeBuild> allByName) {
        Set<String> mergedNames = mergeMap.get(name);
        if (mergedNames == null) {
            return allByName.get(name).lastSnapshotId;
        }
        long latestSnapshotId = -1;
        long latestUpdateTime = -1;
        for (String mergedName : mergedNames) {
            RangeBuild partition = allByName.get(mergedName);
            // A missing origin may be newer than every known member. Fall back to the enumeration pin.
            if (partition.lastSnapshotId <= 0) {
                return UNKNOWN_SNAPSHOT_ID;
            }
            long lastUpdateTime = partition.lastUpdateTime;
            // Skip partitions with invalid update time (<= 0 means unknown/invalid).
            if (lastUpdateTime <= 0) {
                continue;
            }
            if (latestUpdateTime < lastUpdateTime) {
                latestUpdateTime = lastUpdateTime;
                latestSnapshotId = partition.lastSnapshotId;
            } else if (latestUpdateTime == lastUpdateTime && latestSnapshotId != partition.lastSnapshotId) {
                latestSnapshotId = UNKNOWN_SNAPSHOT_ID;
            }
        }
        return latestSnapshotId;
    }

    /** One PARTITIONS-metadata-table row reduced to what the MTMV partition view needs (port of IcebergPartition). */
    static final class IcebergRawPartition {
        private final String name;
        // Partition-field SOURCE column names (lowercased), parallel to {@link #values}, so listPartitions can
        // build a value map keyed by the generic partition-column remote name (see IcebergConnectorMetadata
        // buildTableSchema's "partition_columns" derivation).
        private final List<String> columnNames;
        private final List<String> values;
        private final List<String> transforms;
        private final List<ConnectorType> types;
        private final long lastUpdateTime;
        private final long lastSnapshotId;
        private final long rowCount;
        private final boolean recoveredDayOnDate;

        IcebergRawPartition(String name, List<String> columnNames, List<String> values, List<String> transforms,
                long lastUpdateTime, long lastSnapshotId) {
            this(name, columnNames, values, transforms, Collections.emptyList(), lastUpdateTime, lastSnapshotId);
        }

        IcebergRawPartition(String name, List<String> columnNames, List<String> values, List<String> transforms,
                List<ConnectorType> types, long lastUpdateTime, long lastSnapshotId) {
            this(name, columnNames, values, transforms, types, lastUpdateTime, lastSnapshotId,
                    ConnectorPartitionInfo.UNKNOWN, false);
        }

        private IcebergRawPartition(String name, List<String> columnNames, List<String> values, List<String> transforms,
                List<ConnectorType> types, long lastUpdateTime, long lastSnapshotId, long rowCount,
                boolean recoveredDayOnDate) {
            this.recoveredDayOnDate = recoveredDayOnDate;
            this.types = types;
            this.name = name;
            this.columnNames = columnNames;
            this.values = values;
            this.transforms = transforms;
            this.lastUpdateTime = lastUpdateTime;
            this.lastSnapshotId = lastSnapshotId;
            this.rowCount = rowCount;
        }

        String nameForWeight() {
            return name;
        }

        List<String> columnNamesForWeight() {
            return columnNames;
        }

        List<String> valuesForWeight() {
            return values;
        }

        List<String> transformsForWeight() {
            return transforms;
        }
    }

    /** A single physical partition's computed range: time interval (for the overlap merge) + pre-rendered bounds. */
    static final class RangeBuild {
        private final String name;
        private final LocalDateTime lower;
        private final LocalDateTime upper;
        private final List<String> lowerBound;
        private final List<String> upperBound;   // empty => NULL-min partition; fe-core derives lower.successor()
        private final long lastUpdateTime;
        private final long lastSnapshotId;
        private final long rowCount;

        RangeBuild(String name, LocalDateTime lower, LocalDateTime upper, List<String> lowerBound,
                List<String> upperBound, long lastUpdateTime, long lastSnapshotId, long rowCount) {
            this.name = name;
            this.lower = lower;
            this.upper = upper;
            this.lowerBound = lowerBound;
            this.upperBound = upperBound;
            this.lastUpdateTime = lastUpdateTime;
            this.lastSnapshotId = lastSnapshotId;
            this.rowCount = rowCount;
        }

        List<String> getLowerBound() {
            return lowerBound;
        }

        List<String> getUpperBound() {
            return upperBound;
        }
    }

    static long toEpochNanos(LocalDateTime timestamp) {
        // Widen before combining: the minimum nanosecond timestamp's whole second overflows long.
        return BigDecimal.valueOf(timestamp.toEpochSecond(ZoneOffset.UTC))
                .multiply(BigDecimal.valueOf(1_000_000_000L))
                .add(BigDecimal.valueOf(timestamp.getNano())).longValueExact();
    }

}
