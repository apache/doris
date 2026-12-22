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

package org.apache.doris.cdcclient.source.deserialize;

import org.apache.doris.cdcclient.utils.ConfigUtil;
import org.apache.doris.job.cdc.DataSourceConfigKeys;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.debezium.utils.TemporalConversions;
import org.apache.flink.table.data.TimestampData;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static io.debezium.connector.AbstractSourceInfo.TABLE_NAME_KEY;
import static org.apache.doris.cdcclient.common.Constants.DORIS_DELETE_SIGN;

import com.esri.core.geometry.ogc.OGCGeometry;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.data.Bits;
import io.debezium.data.Envelope;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.data.geometry.Geography;
import io.debezium.data.geometry.Geometry;
import io.debezium.data.geometry.Point;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import io.debezium.time.MicroTime;
import io.debezium.time.MicroTimestamp;
import io.debezium.time.NanoTime;
import io.debezium.time.NanoTimestamp;
import io.debezium.time.Time;
import io.debezium.time.Timestamp;
import io.debezium.time.ZonedTime;
import io.debezium.time.ZonedTimestamp;
import lombok.Getter;
import lombok.Setter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** SourceRecord ==> DeserializeResult */
public class DebeziumJsonDeserializer
        implements SourceRecordDeserializer<SourceRecord, DeserializeResult> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DebeziumJsonDeserializer.class);
    private static ObjectMapper objectMapper = new ObjectMapper();
    @Setter private ZoneId serverTimeZone = ZoneId.systemDefault();
    @Getter @Setter protected Map<TableId, TableChanges.TableChange> tableSchemas;
    // Parsed source->target table name mappings, populated once in init() from config
    protected Map<String, String> targetTableMappingsCache = new HashMap<>();
    // Parsed exclude-column sets per table, populated once in init() from config
    protected Map<String, Set<String>> excludeColumnsCache = new HashMap<>();

    @Setter private transient Function<String, Set<String>> targetKeyProvider;
    private final Set<String> warnedMissingKeyTables = new HashSet<>();

    public DebeziumJsonDeserializer() {}

    @Override
    public void init(Map<String, String> props) {
        this.serverTimeZone =
                ConfigUtil.getServerTimeZoneFromJdbcUrl(props.get(DataSourceConfigKeys.JDBC_URL));
        targetTableMappingsCache = ConfigUtil.parseAllTargetTableMappings(props);
        excludeColumnsCache = ConfigUtil.parseAllExcludeColumns(props);
    }

    /**
     * Resolve the Doris target table name for a given upstream (PG) source table name. Returns the
     * mapped name if configured, otherwise returns the source name unchanged.
     */
    protected String resolveTargetTable(String srcTable) {
        return targetTableMappingsCache.getOrDefault(srcTable, srcTable);
    }

    protected boolean isSchemaChangeEnabled(Map<String, String> context) {
        return Boolean.parseBoolean(
                context.getOrDefault(DataSourceConfigKeys.SCHEMA_CHANGE_ENABLED, "true"));
    }

    protected boolean isSchemaChangeIgnored(Map<String, String> context) {
        return "ignore"
                .equalsIgnoreCase(
                        context.getOrDefault(
                                DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR,
                                DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR_DEFAULT));
    }

    @Override
    public DeserializeResult deserialize(Map<String, String> context, SourceRecord record)
            throws IOException {
        if (RecordUtils.isDataChangeRecord(record)) {
            LOG.trace("Process data change record: {}", record);
            List<String> rows = deserializeDataChangeRecord(record);
            return DeserializeResult.dml(rows);
        } else {
            return DeserializeResult.empty();
        }
    }

    private List<String> deserializeDataChangeRecord(SourceRecord record) throws IOException {
        List<String> rows = new ArrayList<>(2);
        String tableName = extractTableName(record);
        Set<String> excludeColumns =
                excludeColumnsCache.getOrDefault(tableName, Collections.emptySet());
        Envelope.Operation op = Envelope.operationFor(record);
        Struct value = (Struct) record.value();
        Schema valueSchema = record.valueSchema();
        if (Envelope.Operation.DELETE.equals(op)
                || (Envelope.Operation.UPDATE.equals(op)
                        && shouldDeleteOnUpdate(
                                value, record.keySchema(), tableName, excludeColumns))) {
            String deleteRow = extractBeforeRow(value, valueSchema, excludeColumns);
            if (StringUtils.isNotEmpty(deleteRow)) {
                rows.add(deleteRow);
            }
        }
        if (Envelope.Operation.READ.equals(op)
                || Envelope.Operation.CREATE.equals(op)
                || Envelope.Operation.UPDATE.equals(op)) {
            String insertRow = extractAfterRow(value, valueSchema, excludeColumns);
            if (StringUtils.isNotEmpty(insertRow)) {
                rows.add(insertRow);
            }
        }
        return rows;
    }

    private boolean shouldDeleteOnUpdate(
            Struct value, Schema sourceKey, String table, Set<String> excludeColumns) {
        if (targetKeyProvider == null || sourceKey == null || sourceKey.fields().isEmpty()) {
            return false;
        }
        Struct before = value.getStruct(Envelope.FieldName.BEFORE);
        Struct after = value.getStruct(Envelope.FieldName.AFTER);
        if (before == null || after == null) {
            return false;
        }

        Set<String> keys = targetKeyProvider.apply(resolveTargetTable(table));
        // Without the full source key, deleting the old Doris key could remove another row.
        for (Field field : sourceKey.fields()) {
            if (!keys.contains(field.name())) {
                return false;
            }
        }
        boolean changed = false;
        for (String key : keys) {
            if (excludeColumns.contains(key)) {
                return false;
            }
            if (before.schema().field(key) == null || after.schema().field(key) == null) {
                if (warnedMissingKeyTables.add(table)) {
                    LOG.warn(
                            "Missing target key {} in {}, writing only the after image",
                            key,
                            table);
                }
                return false;
            }
            if (!Objects.deepEquals(before.getWithoutDefault(key), after.getWithoutDefault(key))) {
                changed = true;
            }
        }
        return changed;
    }

    private String extractTableName(SourceRecord record) {
        Struct value = (Struct) record.value();
        return value.getStruct(Envelope.FieldName.SOURCE).getString(TABLE_NAME_KEY);
    }

    private String extractAfterRow(Struct value, Schema valueSchema, Set<String> excludeColumns)
            throws JsonProcessingException {
        Map<String, Object> record = new HashMap<>();
        Struct after = value.getStruct(Envelope.FieldName.AFTER);
        if (after == null) {
            return null;
        }
        Schema afterSchema = valueSchema.field(Envelope.FieldName.AFTER).schema();
        afterSchema
                .fields()
                .forEach(
                        field -> {
                            if (!excludeColumns.contains(field.name())) {
                                Object valueConverted =
                                        convert(
                                                field.name(),
                                                field.schema(),
                                                after.getWithoutDefault(field.name()));
                                record.put(field.name(), valueConverted);
                            }
                        });
        record.put(DORIS_DELETE_SIGN, 0);
        return objectMapper.writeValueAsString(record);
    }

    private String extractBeforeRow(Struct value, Schema valueSchema, Set<String> excludeColumns)
            throws JsonProcessingException {
        Map<String, Object> record = new HashMap<>();
        Struct before = value.getStruct(Envelope.FieldName.BEFORE);
        if (before == null) {
            return null;
        }
        Schema beforeSchema = valueSchema.field(Envelope.FieldName.BEFORE).schema();
        beforeSchema
                .fields()
                .forEach(
                        field -> {
                            if (!excludeColumns.contains(field.name())) {
                                Object valueConverted =
                                        convert(
                                                field.name(),
                                                field.schema(),
                                                before.getWithoutDefault(field.name()));
                                record.put(field.name(), valueConverted);
                            }
                        });
        record.put(DORIS_DELETE_SIGN, 1);
        return objectMapper.writeValueAsString(record);
    }

    private Object convert(String fieldName, Schema fieldSchema, Object dbzObj) {
        try {
            return convertInternal(fieldSchema, dbzObj);
        } catch (Exception e) {
            String msg =
                    String.format(
                            "Failed to convert column '%s' value=%s: %s",
                            fieldName, dbzObj, ExceptionUtils.getMessage(e));
            LOG.error(msg, e);
            throw new RuntimeException(msg);
        }
    }

    private Object convertInternal(Schema fieldSchema, Object dbzObj) {
        if (dbzObj == null) {
            return null;
        }
        String name = fieldSchema.name();
        Schema.Type type = fieldSchema.type();
        if (StringUtils.isEmpty(name)) {
            switch (type) {
                case INT8:
                case INT16:
                case INT32:
                case INT64:
                    if (dbzObj instanceof Long) {
                        return dbzObj;
                    }
                    if (dbzObj instanceof Integer
                            || dbzObj instanceof Short
                            || dbzObj instanceof Byte) {
                        return ((Number) dbzObj).longValue();
                    }
                    return Long.parseLong(dbzObj.toString());
                case FLOAT32:
                    if (dbzObj instanceof Float) {
                        return dbzObj;
                    }
                    return Float.parseFloat(dbzObj.toString());
                case FLOAT64:
                    if (dbzObj instanceof Double) {
                        return dbzObj;
                    }
                    return Double.parseDouble(dbzObj.toString());
                case BOOLEAN:
                    return Boolean.parseBoolean(dbzObj.toString());
                case STRING:
                case MAP:
                case STRUCT:
                    return dbzObj.toString();
                case ARRAY:
                    return convertToArray(fieldSchema, dbzObj);
                case BYTES:
                    return convertToBinary(dbzObj, fieldSchema);
                default:
                    LOG.debug("Unsupported type: {}, transform value to string", type);
                    return dbzObj.toString();
            }
        } else {
            switch (name) {
                case "io.debezium.data.FloatVector":
                    return convertToArray(fieldSchema, dbzObj);
                case Time.SCHEMA_NAME:
                case MicroTime.SCHEMA_NAME:
                case NanoTime.SCHEMA_NAME:
                    return convertToTime(dbzObj, fieldSchema);
                case io.debezium.time.Date.SCHEMA_NAME:
                    return TemporalConversions.toLocalDate(dbzObj).toString();
                case Timestamp.SCHEMA_NAME:
                case MicroTimestamp.SCHEMA_NAME:
                case NanoTimestamp.SCHEMA_NAME:
                    return convertTimestamp(name, dbzObj);
                case ZonedTimestamp.SCHEMA_NAME:
                    return convertZoneTimestamp(dbzObj);
                case ZonedTime.SCHEMA_NAME:
                    return convertZoneTime(dbzObj);
                case Decimal.LOGICAL_NAME:
                    return convertDecimal(dbzObj, fieldSchema);
                case Bits.LOGICAL_NAME:
                    return dbzObj;
                case Point.LOGICAL_NAME:
                case Geometry.LOGICAL_NAME:
                case Geography.LOGICAL_NAME:
                    return convertPoint(dbzObj);
                default:
                    LOG.debug(
                            "Unsupported type: {} with name {}, transform value to string",
                            type,
                            name);
                    return dbzObj.toString();
            }
        }
    }

    private Object convertPoint(Object dbzObj) {
        // the Geometry datatype in PostgreSQL will be converted to
        // a String with Json format
        try {
            Struct geometryStruct = (Struct) dbzObj;
            byte[] wkb = geometryStruct.getBytes("wkb");

            String geoJson = OGCGeometry.fromBinary(ByteBuffer.wrap(wkb)).asGeoJson();
            JsonNode originGeoNode = objectMapper.readTree(geoJson);

            Optional<Integer> srid = Optional.ofNullable(geometryStruct.getInt32("srid"));
            Map<String, Object> geometryInfo = new HashMap<>();
            String geometryType = originGeoNode.get("type").asText();

            geometryInfo.put("type", geometryType);
            if ("GeometryCollection".equals(geometryType)) {
                geometryInfo.put("geometries", originGeoNode.get("geometries"));
            } else {
                geometryInfo.put("coordinates", originGeoNode.get("coordinates"));
            }

            geometryInfo.put("srid", srid.orElse(0));
            return objectMapper.writeValueAsString(geometryInfo);
        } catch (Exception e) {
            LOG.debug(
                    "Failed to parse Geometry datatype, converting the value to string {}",
                    dbzObj.toString());
            return dbzObj.toString();
        }
    }

    private Object convertZoneTimestamp(Object dbzObj) {
        if (dbzObj instanceof String) {
            String str = (String) dbzObj;
            // TIMESTAMP_LTZ type is encoded in string type
            Instant instant = Instant.parse(str);
            return TimestampData.fromLocalDateTime(LocalDateTime.ofInstant(instant, serverTimeZone))
                    .toTimestamp()
                    .toString();
        }
        LOG.warn("Unable to convert to zone timestamp, default {}", dbzObj);
        return dbzObj.toString();
    }

    private Object convertZoneTime(Object dbzObj) {
        // timetz has no date, so a named zone's DST offset cannot be resolved. Following
        // Debezium/PostgreSQL semantics, keep Debezium's UTC-normalized ZonedTime string as-is
        // (offset preserved) rather than shifting it into serverTimeZone, which would drop the
        // offset and mishandle DST.
        if (dbzObj instanceof String) {
            return dbzObj;
        }
        LOG.warn("Unable to convert to zone time, default {}", dbzObj);
        return dbzObj.toString();
    }

    private Object convertTimestamp(String typeName, Object dbzObj) {
        if (dbzObj instanceof Long) {
            switch (typeName) {
                case Timestamp.SCHEMA_NAME:
                    return TimestampData.fromEpochMillis((Long) dbzObj).toTimestamp().toString();
                case MicroTimestamp.SCHEMA_NAME:
                    {
                        // floorDiv/floorMod keep nanoOfMillisecond non-negative for pre-1970
                        // values.
                        long micro = (long) dbzObj;
                        long millis = Math.floorDiv(micro, 1000L);
                        int nanos = (int) Math.floorMod(micro, 1000L) * 1000;
                        return TimestampData.fromEpochMillis(millis, nanos)
                                .toTimestamp()
                                .toString();
                    }
                case NanoTimestamp.SCHEMA_NAME:
                    {
                        long nano = (long) dbzObj;
                        long millis = Math.floorDiv(nano, 1_000_000L);
                        int nanos = (int) Math.floorMod(nano, 1_000_000L);
                        return TimestampData.fromEpochMillis(millis, nanos)
                                .toTimestamp()
                                .toString();
                    }
            }
        }
        LocalDateTime localDateTime = TemporalConversions.toLocalDateTime(dbzObj, serverTimeZone);
        return java.sql.Timestamp.valueOf(localDateTime);
    }

    protected Object convertToBinary(Object dbzObj, Schema schema) {
        if (dbzObj instanceof byte[]) {
            return dbzObj;
        } else if (dbzObj instanceof ByteBuffer) {
            ByteBuffer byteBuffer = (ByteBuffer) dbzObj;
            byte[] bytes = new byte[byteBuffer.remaining()];
            byteBuffer.get(bytes);
            return bytes;
        } else {
            LOG.warn("Unable to convert to binary, default {}", dbzObj);
            return dbzObj.toString();
        }
    }

    private Object convertDecimal(Object dbzObj, Schema schema) {
        if (dbzObj instanceof BigDecimal) {
            return dbzObj;
        }
        BigDecimal bigDecimal;
        if (dbzObj instanceof byte[]) {
            // decimal.handling.mode=precise
            bigDecimal = Decimal.toLogical(schema, (byte[]) dbzObj);
        } else if (dbzObj instanceof String) {
            // decimal.handling.mode=string
            bigDecimal = new BigDecimal((String) dbzObj);
        } else if (dbzObj instanceof Double) {
            // decimal.handling.mode=double
            bigDecimal = BigDecimal.valueOf((Double) dbzObj);
        } else {
            if (VariableScaleDecimal.LOGICAL_NAME.equals(schema.name())) {
                SpecialValueDecimal decimal = VariableScaleDecimal.toLogical((Struct) dbzObj);
                bigDecimal = decimal.getDecimalValue().orElse(BigDecimal.ZERO);
            } else {
                // fallback to string
                bigDecimal = new BigDecimal(dbzObj.toString());
            }
        }
        return bigDecimal;
    }

    private Object convertToArray(Schema fieldSchema, Object dbzObj) {
        if (dbzObj instanceof List) {
            Schema elementSchema = fieldSchema.valueSchema();
            List<Object> result = new ArrayList<>(((List<?>) dbzObj).size());
            for (Object element : (List<?>) dbzObj) {
                result.add(element == null ? null : convertInternal(elementSchema, element));
            }
            return result;
        }
        return dbzObj.toString();
    }

    // Format a since-midnight time value given as total microseconds (may be negative or exceed
    // 24h) as MySQL TIME literal text: ±HH:MM:SS[.ffffff], with trailing fractional zeros removed.
    private static String formatTimeText(long microsTotal) {
        String sign = microsTotal < 0 ? "-" : "";
        Duration d = Duration.of(Math.abs(microsTotal), ChronoUnit.MICROS);
        StringBuilder sb = new StringBuilder(sign);
        // toHours may exceed two digits (e.g. 838); minute/second parts are always < 60.
        sb.append(
                String.format(
                        Locale.ROOT,
                        "%02d:%02d:%02d",
                        d.toHours(),
                        d.toMinutesPart(),
                        d.toSecondsPart()));
        long micros = d.toNanosPart() / 1000L;
        if (micros > 0) {
            // six-digit zero-padded micros, then drop trailing zeros (e.g. 500000 -> "5").
            sb.append('.')
                    .append(StringUtils.stripEnd(String.format(Locale.ROOT, "%06d", micros), "0"));
        }
        return sb.toString();
    }

    protected Object convertToTime(Object dbzObj, Schema schema) {
        try {
            if (dbzObj instanceof Long) {
                long v = (Long) dbzObj;
                switch (schema.name()) {
                    case MicroTime.SCHEMA_NAME:
                        // MySQL TIME spans [-838:59:59, 838:59:59]; out-of-range (negative or
                        // >=24h) cannot use LocalTime, format as ±HH:MM:SS instead. micro to nano.
                        if (v >= 0 && v < 86_400_000_000L) {
                            return LocalTime.ofNanoOfDay(v * 1000L).toString();
                        }
                        return formatTimeText(v);
                    case NanoTime.SCHEMA_NAME:
                        if (v >= 0 && v < 86_400_000_000_000L) {
                            return LocalTime.ofNanoOfDay(v).toString();
                        }
                        // out-of-range: nano to micro. MySQL/PG TIME carries at most microsecond
                        // precision, so dropping the sub-micro nanos here is lossless for them.
                        return formatTimeText(v / 1000L);
                }
            } else if (dbzObj instanceof Integer) {
                // millis to nano; out-of-range formats as ±HH:MM:SS.
                int v = (Integer) dbzObj;
                if (v >= 0 && v < 86_400_000) {
                    return LocalTime.ofNanoOfDay((long) v * 1_000_000L).toString();
                }
                return formatTimeText((long) v * 1000L);
            } else if (dbzObj instanceof java.util.Date) {
                long millisOfDay = ((Date) dbzObj).getTime() % (24 * 60 * 60 * 1000);
                // mills to nano
                return LocalTime.ofNanoOfDay(millisOfDay * 1_000_000L).toString();
            }
            // get number of milliseconds of the day
            return TemporalConversions.toLocalTime(dbzObj).toString();
        } catch (DateTimeException ex) {
            LOG.warn("Unable to convert to time, default {}", dbzObj);
            return dbzObj.toString();
        }
    }
}
