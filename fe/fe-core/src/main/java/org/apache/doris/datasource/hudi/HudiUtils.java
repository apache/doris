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

package org.apache.doris.datasource.hudi;

import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.TablePartitionValues;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveMetaStoreClientHelper;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.schema.external.TArrayField;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;
import org.apache.doris.thrift.schema.external.TMapField;
import org.apache.doris.thrift.schema.external.TNestedField;
import org.apache.doris.thrift.schema.external.TSchema;
import org.apache.doris.thrift.schema.external.TStructField;

import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.Schema.Field;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.internal.schema.InternalSchema;
import org.apache.hudi.internal.schema.Types;
import org.apache.hudi.internal.schema.convert.AvroInternalSchemaConverter;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class HudiUtils {
    public static String convertAvroToHiveType(Schema schema) {
        Schema.Type type = schema.getType();
        LogicalType logicalType = schema.getLogicalType();

        switch (type) {
            case BOOLEAN:
                return "boolean";
            case INT:
                if (logicalType instanceof LogicalTypes.Date) {
                    return "date";
                }
                if (logicalType instanceof LogicalTypes.TimeMillis) {
                    return handleUnsupportedType(schema);
                }
                return "int";
            case LONG:
                if (logicalType instanceof LogicalTypes.TimestampMillis
                        || logicalType instanceof LogicalTypes.TimestampMicros
                        || logicalType instanceof LogicalTypes.LocalTimestampMillis
                        || logicalType instanceof LogicalTypes.LocalTimestampMicros) {
                    return "timestamp";
                }
                if (logicalType instanceof LogicalTypes.TimeMicros) {
                    return handleUnsupportedType(schema);
                }
                return "bigint";
            case FLOAT:
                return "float";
            case DOUBLE:
                return "double";
            case STRING:
                return "string";
            case FIXED:
            case BYTES:
                // Keep normalized UUID bytes intact until the JNI scanner decodes their logical type.
                if (logicalType != null && "uuid".equals(logicalType.getName())) {
                    return "binary";
                }
                if (logicalType instanceof LogicalTypes.Decimal) {
                    LogicalTypes.Decimal decimalType = (LogicalTypes.Decimal) logicalType;
                    return String.format("decimal(%d,%d)", decimalType.getPrecision(), decimalType.getScale());
                }
                return "string";
            case ARRAY:
                String arrayElementType = convertAvroToHiveType(schema.getElementType());
                return String.format("array<%s>", arrayElementType);
            case RECORD:
                List<Field> recordFields = schema.getFields();
                if (recordFields.isEmpty()) {
                    throw new IllegalArgumentException("Record must have fields");
                }
                String structFields = recordFields.stream()
                        .map(field -> String.format("%s:%s", field.name(), convertAvroToHiveType(field.schema())))
                        .collect(Collectors.joining(","));
                return String.format("struct<%s>", structFields);
            case MAP:
                Schema mapValueType = schema.getValueType();
                String mapValueTypeString = convertAvroToHiveType(mapValueType);
                return String.format("map<string,%s>", mapValueTypeString);
            case UNION:
                List<Schema> unionTypes = schema.getTypes().stream()
                        .filter(s -> s.getType() != Schema.Type.NULL)
                        .collect(Collectors.toList());
                if (unionTypes.size() == 1) {
                    return convertAvroToHiveType(unionTypes.get(0));
                }
                break;
            default:
                break;
        }

        throw new IllegalArgumentException(
                String.format("Unsupported type: %s for column: %s", type.getName(), schema.getName()));
    }

    private static String handleUnsupportedType(Schema schema) {
        throw new IllegalArgumentException(String.format("Unsupported logical type: %s", schema.getLogicalType()));
    }

    public static Column createHudiColumn(Field field, Types.Field internalField) {
        String name = field.name().toLowerCase(Locale.ROOT);
        // Readers need the declared nullability to reject NULLs in required fields from older files.
        // Hudi metadata can be absent when the writer disables metadata population.
        boolean nullable = internalField.isOptional() || HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.contains(name);
        Column column = new Column(name, fromAvroHudiTypeToDorisType(field.schema()),
                true, null, nullable, null, "", true, null, -1, null);
        updateHudiColumnUniqueId(column, internalField);
        return column;
    }

    public static void updateHudiColumnUniqueId(Column column, Types.Field hudiInternalfield) {
        column.setUniqueId(hudiInternalfield.fieldId());

        List<Types.Field> hudiInternalfields = new ArrayList<>();
        switch (hudiInternalfield.type().typeId()) {
            case ARRAY:
                hudiInternalfields = ((Types.ArrayType) hudiInternalfield.type()).fields();
                break;
            case MAP:
                hudiInternalfields = ((Types.MapType) hudiInternalfield.type()).fields();
                break;
            case RECORD:
                hudiInternalfields = ((Types.RecordType) hudiInternalfield.type()).fields();
                break;
            default:
                return;
        }

        if (column.getChildren() != null) {
            List<Column> childColumns = column.getChildren();
            for (int idx = 0; idx < childColumns.size(); idx++) {
                updateHudiColumnUniqueId(childColumns.get(idx), hudiInternalfields.get(idx));
            }
        }
    }

    public static Type fromAvroHudiTypeToDorisType(Schema avroSchema) {
        Schema.Type columnType = avroSchema.getType();
        LogicalType logicalType = avroSchema.getLogicalType();

        switch (columnType) {
            case BOOLEAN:
                return Type.BOOLEAN;
            case INT:
                return handleIntType(logicalType);
            case LONG:
                return handleLongType(logicalType);
            case FLOAT:
                return Type.FLOAT;
            case DOUBLE:
                return Type.DOUBLE;
            case STRING:
                // Avro UUID is logical metadata over STRING, not an ordinary text column.
                return logicalType != null && "uuid".equals(logicalType.getName()) ? Type.UUID : Type.STRING;
            case FIXED:
            case BYTES:
                return handleFixedOrBytesType(logicalType);
            case ARRAY:
                return handleArrayType(avroSchema);
            case RECORD:
                return handleRecordType(avroSchema);
            case MAP:
                return handleMapType(avroSchema);
            case UNION:
                return handleUnionType(avroSchema);
            default:
                return Type.UNSUPPORTED;
        }
    }

    private static Type handleIntType(LogicalType logicalType) {
        if (logicalType instanceof LogicalTypes.Date) {
            return ScalarType.createDateV2Type();
        }
        if (logicalType instanceof LogicalTypes.TimeMillis) {
            return ScalarType.createTimeV2Type(3);
        }
        return Type.INT;
    }

    private static Type handleLongType(LogicalType logicalType) {
        if (logicalType instanceof LogicalTypes.TimeMicros) {
            return ScalarType.createTimeV2Type(6);
        }
        if (logicalType instanceof LogicalTypes.TimestampMillis) {
            // Avro timestamp annotations represent instants, not session-local wall clocks.
            return ScalarType.createTimeStampTzType(3);
        }
        if (logicalType instanceof LogicalTypes.TimestampMicros) {
            return ScalarType.createTimeStampTzType(6);
        }
        // Local timestamp annotations encode wall-clock fields rather than an instant.
        if (logicalType instanceof LogicalTypes.LocalTimestampMillis) {
            return ScalarType.createDatetimeV2Type(3);
        }
        if (logicalType instanceof LogicalTypes.LocalTimestampMicros) {
            return ScalarType.createDatetimeV2Type(6);
        }
        return Type.BIGINT;
    }

    private static Type handleFixedOrBytesType(LogicalType logicalType) {
        // Hudi's InternalSchema round trip rewrites Avro STRING UUIDs as annotated FIXED(16).
        if (logicalType != null && "uuid".equals(logicalType.getName())) {
            return Type.UUID;
        }
        if (logicalType instanceof LogicalTypes.Decimal) {
            int precision = ((LogicalTypes.Decimal) logicalType).getPrecision();
            int scale = ((LogicalTypes.Decimal) logicalType).getScale();
            return ScalarType.createDecimalV3Type(precision, scale);
        }
        return Type.STRING;
    }

    private static Type handleArrayType(Schema avroSchema) {
        Type innerType = fromAvroHudiTypeToDorisType(avroSchema.getElementType());
        return ArrayType.create(innerType, true);
    }

    private static Type handleRecordType(Schema avroSchema) {
        ArrayList<StructField> fields = new ArrayList<>();
        avroSchema.getFields().forEach(
                f -> fields.add(new StructField(f.name(), fromAvroHudiTypeToDorisType(f.schema()))));
        return new StructType(fields);
    }

    private static Type handleMapType(Schema avroSchema) {
        return new MapType(Type.STRING, fromAvroHudiTypeToDorisType(avroSchema.getValueType()));
    }

    private static Type handleUnionType(Schema avroSchema) {
        List<Schema> nonNullMembers = avroSchema.getTypes().stream()
                .filter(schema -> !Schema.Type.NULL.equals(schema.getType()))
                .collect(Collectors.toList());
        if (nonNullMembers.size() == 1) {
            return fromAvroHudiTypeToDorisType(nonNullMembers.get(0));
        }
        return Type.UNSUPPORTED;
    }

    public static HudiMvccSnapshot getHudiMvccSnapshot(Optional<TableSnapshot> tableSnapshot,
            HMSExternalTable hmsTable) {
        long timestamp = 0L;
        if (tableSnapshot.isPresent()) {
            String queryInstant = tableSnapshot.get().getValue().replaceAll("[-: ]", "");
            timestamp = Long.parseLong(queryInstant);
        } else {
            timestamp = getLastTimeStamp(hmsTable);
        }

        return new HudiMvccSnapshot(getPartitionValuesAtInstant(tableSnapshot, hmsTable, timestamp), timestamp);
    }

    private static TablePartitionValues getPartitionValuesAtInstant(Optional<TableSnapshot> tableSnapshot,
            HMSExternalTable hmsTable, long timestamp) {
        if (timestamp <= 0 || tableSnapshot.filter(
                snapshot -> snapshot.getType() == TableSnapshot.VersionType.VERSION).isPresent()) {
            return new TablePartitionValues();
        }

        HudiExternalMetaCache hudiExternalMetaCache = Env.getCurrentEnv().getExtMetaCacheMgr()
                .hudi(hmsTable.getCatalog().getId());
        try {
            // Partition metadata must use the same instant captured above; a latest-cache lookup
            // could cross a refresh boundary and combine partitions from a newer generation.
            return hmsTable.getCatalog().getExecutionAuthenticator().execute(() ->
                    hudiExternalMetaCache.getSnapshotPartitionValues(
                            hmsTable, Long.toString(timestamp), hmsTable.useHiveSyncPartition()));
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Resolve the instant used for split and schema planning.
     */
    public static Optional<String> resolveQueryInstant(Optional<MvccSnapshot> relationSnapshot,
            Optional<TableSnapshot> tableSnapshot, HoodieTimeline timeline) {
        if (relationSnapshot.filter(HudiMvccSnapshot.class::isInstance).isPresent()) {
            long timestamp = ((HudiMvccSnapshot) relationSnapshot.get()).getTimestamp();
            // The pinned timestamp is authoritative even if the active timeline advances later.
            return timestamp > 0 ? Optional.of(Long.toString(timestamp)) : Optional.empty();
        }
        if (tableSnapshot.isPresent()) {
            return Optional.of(tableSnapshot.get().getValue().replaceAll("[-: ]", ""));
        }
        Option<HoodieInstant> snapshotInstant = timeline.lastInstant();
        return snapshotInstant.isPresent()
                ? Optional.of(snapshotInstant.get().requestedTime())
                : Optional.empty();
    }

    public static long getLastTimeStamp(HMSExternalTable hmsTable) {
        long startTime = System.currentTimeMillis();
        HoodieTableMetaClient hudiClient = hmsTable.getHudiClient();
        HoodieTimeline timeline = hudiClient.getCommitsAndCompactionTimeline().filterCompletedInstants();
        Option<HoodieInstant> snapshotInstant = timeline.lastInstant();
        SummaryProfile summaryProfile = SummaryProfile.getSummaryProfile(null);
        if (summaryProfile != null) {
            summaryProfile.addExternalTableGetTableMetaTime(System.currentTimeMillis() - startTime);
        }
        if (!snapshotInstant.isPresent()) {
            return 0L;
        }
        return Long.parseLong(snapshotInstant.get().requestedTime());
    }

    public static TablePartitionValues getPartitionValues(Optional<TableSnapshot> tableSnapshot,
            HMSExternalTable hmsTable) {
        long startTime = System.currentTimeMillis();
        try {
            TablePartitionValues partitionValues = new TablePartitionValues();

            HoodieTableMetaClient hudiClient = hmsTable.getHudiClient();
            HudiExternalMetaCache hudiExternalMetaCache =
                    Env.getCurrentEnv().getExtMetaCacheMgr()
                            .hudi(hmsTable.getCatalog().getId());
            boolean useHiveSyncPartition = hmsTable.useHiveSyncPartition();

            if (tableSnapshot.isPresent()) {
                if (tableSnapshot.get().getType() == TableSnapshot.VersionType.VERSION) {
                    // Hudi does not support `FOR VERSION AS OF`, please use `FOR TIME AS OF`";
                    return partitionValues;
                }
                String queryInstant = tableSnapshot.get().getValue().replaceAll("[-: ]", "");
                try {
                    partitionValues = hmsTable.getCatalog().getExecutionAuthenticator().execute(() ->
                            hudiExternalMetaCache.getSnapshotPartitionValues(
                                    hmsTable, queryInstant, useHiveSyncPartition));
                } catch (Exception e) {
                    throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
                }
            } else {
                HoodieTimeline timeline = hudiClient.getCommitsAndCompactionTimeline().filterCompletedInstants();
                Option<HoodieInstant> snapshotInstant = timeline.lastInstant();
                if (!snapshotInstant.isPresent()) {
                    return partitionValues;
                }
                try {
                    partitionValues = hmsTable.getCatalog().getExecutionAuthenticator().execute(()
                            -> hudiExternalMetaCache.getPartitionValues(hmsTable, useHiveSyncPartition));
                } catch (Exception e) {
                    throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
                }
            }
            return partitionValues;
        } finally {
            SummaryProfile summaryProfile = SummaryProfile.getSummaryProfile(null);
            if (summaryProfile != null) {
                summaryProfile.addExternalTableGetPartitionValuesTime(System.currentTimeMillis() - startTime);
            }
        }
    }

    public static HoodieTableMetaClient buildHudiTableMetaClient(String hudiBasePath, Configuration conf) {
        HadoopStorageConfiguration hadoopStorageConfiguration = new HadoopStorageConfiguration(conf);
        return HiveMetaStoreClientHelper.ugiDoAs(
            conf,
            () -> HoodieTableMetaClient.builder()
                .setConf(hadoopStorageConfiguration).setBasePath(hudiBasePath).build());
    }



    public static HudiSchemaCacheValue getSchemaCacheValue(HMSExternalTable hmsTable, String queryInstant) {
        Optional<SchemaCacheValue> schemaCacheValue = Env.getCurrentEnv().getExtMetaCacheMgr()
                .getSchemaCacheValue(hmsTable,
                        new HudiSchemaCacheKey(hmsTable.getOrBuildNameMapping(), Long.parseLong(queryInstant)));
        return (HudiSchemaCacheValue) schemaCacheValue.get();
    }

    public static TStructField getSchemaInfo(List<Types.Field> hudiFields) {
        TStructField structField = new TStructField();
        for (Types.Field field : hudiFields) {
            TFieldPtr fieldPtr = new TFieldPtr();
            fieldPtr.setFieldPtr(getSchemaInfo(field));
            structField.addToFields(fieldPtr);
        }
        return structField;
    }


    public static TField getSchemaInfo(Types.Field hudiInternalField) {
        TField root = new TField();
        root.setName(hudiInternalField.name());
        root.setId(hudiInternalField.fieldId());
        root.setIsOptional(hudiInternalField.isOptional());

        TNestedField nestedField = new TNestedField();
        switch (hudiInternalField.type().typeId()) {
            case ARRAY: {
                TColumnType tColumnType = new TColumnType();
                tColumnType.setType(TPrimitiveType.ARRAY);
                root.setType(tColumnType);

                TArrayField listField = new TArrayField();
                List<Types.Field> hudiFields = ((Types.ArrayType) hudiInternalField.type()).fields();
                TFieldPtr fieldPtr = new TFieldPtr();
                fieldPtr.setFieldPtr(getSchemaInfo(hudiFields.get(0)));
                listField.setItemField(fieldPtr);
                nestedField.setArrayField(listField);
                root.setNestedField(nestedField);
                break;
            } case MAP: {
                TColumnType tColumnType = new TColumnType();
                tColumnType.setType(TPrimitiveType.MAP);
                root.setType(tColumnType);

                TMapField mapField = new TMapField();
                List<Types.Field> hudiFields = ((Types.MapType) hudiInternalField.type()).fields();
                TFieldPtr keyPtr = new TFieldPtr();
                keyPtr.setFieldPtr(getSchemaInfo(hudiFields.get(0)));
                mapField.setKeyField(keyPtr);
                TFieldPtr valuePtr = new TFieldPtr();
                valuePtr.setFieldPtr(getSchemaInfo(hudiFields.get(1)));
                mapField.setValueField(valuePtr);
                nestedField.setMapField(mapField);
                root.setNestedField(nestedField);
                break;
            } case RECORD: {
                TColumnType tColumnType = new TColumnType();
                tColumnType.setType(TPrimitiveType.STRUCT);
                root.setType(tColumnType);

                List<Types.Field> hudiFields = ((Types.RecordType) hudiInternalField.type()).fields();
                nestedField.setStructField(getSchemaInfo(hudiFields));
                root.setNestedField(nestedField);
                break;
            } default: {
                root.setType(fromAvroHudiTypeToDorisType(AvroInternalSchemaConverter.convert(
                        hudiInternalField.type(), hudiInternalField.name())).toColumnTypeThrift());
                break;
            }
        }
        return root;
    }

    public static TSchema getSchemaInfo(InternalSchema hudiInternalSchema) {
        TSchema tschema = new TSchema();
        tschema.setSchemaId(hudiInternalSchema.schemaId());
        tschema.setRootField(getSchemaInfo(hudiInternalSchema.getRecord().fields()));
        return tschema;
    }

    public static Map<String, String> getPartitionInfoMap(HMSExternalTable table, HivePartition partition) {
        List<String> partitionColumnNames = table.getPartitionColumns().stream()
                .map(Column::getName)
                .collect(Collectors.toList());
        return getPartitionInfoMap(partitionColumnNames, partition);
    }

    public static Map<String, String> getPartitionInfoMap(
            List<String> partitionColumnNames, HivePartition partition) {
        Map<String, String> partitionInfoMap = new HashMap<>();
        for (int i = 0; i < partitionColumnNames.size(); i++) {
            String partitionName = partitionColumnNames.get(i);
            String partitionValue = partition.getPartitionValues().get(i);
            partitionInfoMap.put(partitionName, partitionValue);
        }
        return partitionInfoMap;
    }
}
