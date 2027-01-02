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

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.BytesWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieAvroIndexedRecord;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieDeltaWriteStat;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodiePartitionMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.AppendResult;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant.State;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.InstantGenerator;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.OrcUtils;
import org.apache.hudi.hadoop.HoodieParquetInputFormat;
import org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat;
import org.apache.hudi.hadoop.realtime.HoodieRealtimeFileSplit;
import org.apache.hudi.internal.schema.convert.AvroInternalSchemaConverter;
import org.apache.hudi.io.hadoop.HoodieAvroOrcWriter;
import org.apache.hudi.io.storage.HoodieOrcConfig;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.orc.CompressionKind;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.ParquetReader;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Creates logical UUID fixtures without Spark SQL losing the Avro logical type. */
public class CreateHudiUuidFixtures {
    private static final String FIRST = "20241201000000000";
    private static final String SECOND = "20241201000001000";
    private static final String FILE_ID = "uuid-file-0";
    private static final String NORMAL = "00112233-4455-6677-8899-aabbccddeeff";
    private static final String HIGH = "fedcba98-7654-3210-8123-456789abcdef";
    private static final String MAXIMUM = "ffffffff-ffff-ffff-ffff-ffffffffffff";
    private static final String ZERO = "00000000-0000-0000-0000-000000000000";
    private static final List<String> META = Arrays.asList("_hoodie_commit_time", "_hoodie_commit_seqno",
            "_hoodie_record_key", "_hoodie_partition_path", "_hoodie_file_name");

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("Expected warehouse URI, database, and register|local|cleanup");
        }
        Configuration conf = new Configuration();
        conf.setBoolean("parquet.avro.write-old-list-structure", false);
        String warehouse = "env".equals(args[0])
                ? "s3a://" + System.getenv("HUDI_BUCKET") + "/uuid_regression" : args[0];
        Path databasePath = new Path(warehouse, args[1]);
        FileSystem fs = databasePath.getFileSystem(conf);
        if ("cleanup".equals(args[2])) {
            HiveMetaStoreClient client = new HiveMetaStoreClient(new HiveConf(conf, CreateHudiUuidFixtures.class));
            try {
                client.dropDatabase(args[1], false, true, true);
            } finally {
                client.close();
            }
            fs.delete(databasePath, true);
            return;
        }
        // Each invocation owns a fresh database; never replace an existing test or user table.
        if (fs.exists(databasePath)) {
            throw new IllegalStateException("Fixture database already exists: " + args[1]);
        }
        for (boolean fixed : new boolean[] {false, true}) {
            for (boolean mor : new boolean[] {false, true}) {
                String name = "uuid_" + (fixed ? "fixed_" : "string_") + (mor ? "mor" : "cow");
                Schema schema = schema(name, fixed);
                Path tablePath = new Path(databasePath, name);
                createTable(conf, tablePath, name, schema, mor, false);
                verify(conf, tablePath, fixed, mor);
                if ("register".equals(args[2])) {
                    register(conf, args[1], databasePath, name, tablePath, fixed, mor, false);
                }
                System.out.println("HUDI_UUID_VERIFIED " + name + " " + (mor ? 4 : 3));
            }
            String name = "uuid_" + (fixed ? "fixed_" : "string_") + "orc_cow";
            Schema schema = schema(name, fixed);
            Path tablePath = new Path(databasePath, name);
            createTable(conf, tablePath, name, schema, false, true);
            HoodieTableMetaClient meta = HoodieTableMetaClient.builder()
                    .setConf(new HadoopStorageConfiguration(conf)).setBasePath(tablePath.toString()).build();
            String base = FSUtils.makeBaseFileName(FIRST, "0-0-0", FILE_ID, ".orc");
            List<GenericRecord> records = new OrcUtils().readAvroRecords(meta.getStorage(),
                    new StoragePath(new Path(tablePath, base).toString()), schema);
            Map<Integer, String> actual = new HashMap<>();
            for (GenericRecord record : records) {
                Object value = record.get("u");
                String text = value == null ? null : value.toString();
                if (value instanceof GenericData.Fixed) {
                    ByteBuffer bytes = ByteBuffer.wrap(((GenericData.Fixed) value).bytes());
                    text = new UUID(bytes.getLong(), bytes.getLong()).toString();
                } else if (value instanceof ByteBuffer) {
                    ByteBuffer bytes = ((ByteBuffer) value).duplicate();
                    if (bytes.remaining() != 16) {
                        throw new AssertionError("Invalid Hudi ORC UUID width: " + bytes.remaining());
                    }
                    text = new UUID(bytes.getLong(), bytes.getLong()).toString();
                }
                actual.put((Integer) record.get("id"), text);
            }
            Map<Integer, String> expected = new HashMap<>();
            expected.put(1, NORMAL);
            expected.put(2, HIGH);
            expected.put(3, null);
            if (!expected.equals(actual)) {
                throw new AssertionError("Hudi ORC snapshot differs: " + actual);
            }
            if ("register".equals(args[2])) {
                register(conf, args[1], databasePath, name, tablePath, fixed, false, true);
            }
            System.out.println("HUDI_UUID_VERIFIED " + name + " 3");
        }
        for (boolean nullableId : new boolean[] {false, true}) {
            String name = nullableId ? "uuid_required_null_cow" : "uuid_annotated_cow";
            Schema schema = schema(name, false);
            Path tablePath = new Path(databasePath, name);
            Configuration writerConf = new Configuration(conf);
            writerConf.setBoolean("parquet.avro.write-parquet-uuid", !nullableId);
            createTable(writerConf, tablePath, name, schema, false, false, nullableId);
            verify(writerConf, tablePath, false, false, nullableId);
            if ("register".equals(args[2])) {
                register(conf, args[1], databasePath, name, tablePath, false, false, false);
            }
            System.out.println("HUDI_UUID_VERIFIED " + name + " 3");
        }
        String textTable = "uuid_text_spellings_cow";
        Path textPath = new Path(databasePath, textTable);
        Configuration textConf = new Configuration(conf);
        textConf.setBoolean("parquet.avro.write-parquet-uuid", false);
        createTable(textConf, textPath, textTable, schema(textTable, false), false, false, null,
                HIGH.replace("-", ""), "1-1-1-1-1");
        if ("register".equals(args[2])) {
            register(conf, args[1], databasePath, textTable, textPath, false, false, false);
        }
        String name = "uuid_required_uuid_null_cow";
        Schema original = schema(name, true);
        Schema required = Schema.createRecord(name, null, null, false);
        List<Schema.Field> fields = new ArrayList<>();
        for (Schema.Field field : original.getFields()) {
            fields.add(new Schema.Field(field.name(), field.name().equals("u")
                    ? field.schema().getTypes().get(1) : field.schema()));
        }
        required.setFields(fields);
        Path tablePath = new Path(databasePath, name);
        // A required table UUID over an older optional physical field must reject its NULL row.
        createTable(conf, tablePath, name, required, false, false, "u");
        verify(conf, tablePath, true, false);
        if ("register".equals(args[2])) {
            register(conf, args[1], databasePath, name, tablePath, true, false, false);
        }
        System.out.println("HUDI_UUID_VERIFIED " + name + " 3");
        name = "uuid_partition_spellings_cow";
        tablePath = new Path(databasePath, name);
        createPartitionedTable(conf, tablePath, name);
        if ("register".equals(args[2])) {
            register(conf, args[1], databasePath, name, tablePath, true, false, false, true);
        }
        System.out.println("HUDI_UUID_VERIFIED " + name + " 3");
    }

    private static List<String> uuidPartitionPaths() {
        return Arrays.asList("u=" + NORMAL.toUpperCase(Locale.ROOT), "u=" + NORMAL.replace("-", ""), "u=" + HIGH);
    }

    private static void createPartitionedTable(Configuration conf, Path path, String name) throws Exception {
        Schema schema = schema(name, true);
        HoodieTableMetaClient meta = HoodieTableMetaClient.newTableBuilder()
                .setTableType(HoodieTableType.COPY_ON_WRITE).setTableName(name).setRecordKeyFields("id")
                .setPopulateMetaFields(true).setPartitionFields("u").setHiveStylePartitioningEnable(true)
                .setUrlEncodePartitioning(false).setRecordMergeMode(RecordMergeMode.COMMIT_TIME_ORDERING)
                .setTableCreateSchema(schema.toString()).setBaseFileFormat("PARQUET")
                .initTable(new HadoopStorageConfiguration(conf), path.toString());
        List<HoodieWriteStat> stats = new ArrayList<>();
        int id = 0;
        for (String partition : uuidPartitionPaths()) {
            Path directory = new Path(path, partition);
            String fileId = FILE_ID + "-" + ++id;
            String baseName = FSUtils.makeBaseFileName(FIRST, "0-0-0", fileId, ".parquet");
            GenericRecord record = row(schema, id, id == 3 ? HIGH : NORMAL, FIRST, baseName);
            record.put("_hoodie_partition_path", partition);
            try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(new Path(directory, baseName))
                    .withSchema(schema).withConf(conf).build()) {
                writer.write(record);
            }
            // Read the actual writer output independently of Doris, including the exact physical path.
            try (ParquetReader<GenericRecord> reader = AvroParquetReader.<GenericRecord>builder(new Path(directory, baseName))
                    .withConf(conf).build()) {
                GenericRecord actual = reader.read();
                String expectedUuid = id == 3 ? HIGH : NORMAL;
                if (!Integer.valueOf(id).equals(actual.get("id"))
                        || !partition.equals(actual.get("_hoodie_partition_path").toString())
                        || !uuidValue(actual.getSchema().getField("u").schema(), expectedUuid).equals(actual.get("u"))
                        || reader.read() != null) {
                    throw new AssertionError("Partition file differs: " + actual);
                }
            }
            new HoodiePartitionMetadata(meta.getStorage(), FIRST, meta.getBasePath(),
                    new StoragePath(directory.toString()), Option.empty()).trySave();
            HoodieWriteStat stat = new HoodieWriteStat();
            stat.setFileId(fileId);
            stat.setPartitionPath(partition);
            stat.setPath(partition + "/" + baseName);
            stats.add(stat);
        }
        complete(meta, schema, false, FIRST, stats);
    }

    private static Schema schema(String name, boolean fixed) {
        Schema uuid = LogicalTypes.uuid().addToSchema(Schema.create(Schema.Type.STRING));
        Schema nullable = Schema.createUnion(Schema.create(Schema.Type.NULL), uuid);
        Schema payload = Schema.createRecord("payload", null, null, false);
        payload.setFields(Collections.singletonList(new Schema.Field("u", nullable)));
        List<Schema.Field> fields = new ArrayList<>();
        for (String field : META) {
            fields.add(new Schema.Field(field, Schema.create(Schema.Type.STRING)));
        }
        fields.add(new Schema.Field("id", Schema.create(Schema.Type.INT)));
        fields.add(new Schema.Field("u", nullable));
        fields.add(new Schema.Field("ids", Schema.createArray(nullable)));
        fields.add(new Schema.Field("by_name", Schema.createMap(nullable)));
        fields.add(new Schema.Field("payload", Schema.createUnion(Schema.create(Schema.Type.NULL), payload)));
        fields.add(new Schema.Field("plain", Schema.create(Schema.Type.STRING)));
        fields.add(new Schema.Field("ts", Schema.create(Schema.Type.LONG)));
        Schema record = Schema.createRecord(name, null, null, false);
        record.setFields(fields);
        if (fixed) {
            // Use Hudi's actual normalization, which changes STRING UUID to FIXED(16).
            record = AvroInternalSchemaConverter.convert(AvroInternalSchemaConverter.convert(record), name);
            if (record.getField("u").schema().getTypes().get(1).getType() != Schema.Type.FIXED) {
                throw new IllegalStateException("Hudi did not normalize UUID to FIXED(16)");
            }
        }
        return record;
    }

    private static GenericRecord row(Schema schema, int id, String uuid, String instant, String file) {
        GenericRecord record = new GenericData.Record(schema);
        record.put(META.get(0), instant);
        record.put(META.get(1), instant + "_0_" + id);
        record.put(META.get(2), Integer.toString(id));
        record.put(META.get(3), "");
        record.put(META.get(4), file);
        record.put("id", id);
        record.put("u", uuidValue(schema.getField("u").schema(), uuid));
        Schema array = schema.getField("ids").schema();
        record.put("ids", new GenericData.Array<>(array,
                Arrays.asList(uuidValue(array.getElementType(), uuid), null)));
        Map<String, Object> byName = new HashMap<>();
        byName.put("present", uuidValue(schema.getField("by_name").schema().getValueType(), uuid));
        byName.put("absent", null);
        record.put("by_name", byName);
        Schema payloadSchema = schema.getField("payload").schema().getTypes().get(1);
        GenericRecord payload = new GenericData.Record(payloadSchema);
        payload.put("u", uuidValue(payloadSchema.getField("u").schema(), uuid));
        record.put("payload", uuid == null ? null : payload);
        record.put("plain", HIGH);
        record.put("ts", instant.equals(FIRST) ? 1L : 2L);
        return record;
    }

    private static Object uuidValue(Schema nullable, String text) {
        if (text == null) {
            return null;
        }
        Schema schema = nullable.getTypes().get(1);
        if (schema.getType() == Schema.Type.STRING) {
            return text;
        }
        UUID uuid = UUID.fromString(text);
        // Hudi gives each nested FIXED leaf its own name; Avro log unions match that exact schema.
        return new GenericData.Fixed(schema, ByteBuffer.allocate(16)
                .putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array());
    }

    private static void createTable(Configuration conf, Path path, String name, Schema schema, boolean mor, boolean orc)
            throws Exception {
        createTable(conf, path, name, schema, mor, orc, false);
    }

    private static void createTable(Configuration conf, Path path, String name, Schema schema, boolean mor, boolean orc,
            boolean nullableId) throws Exception {
        createTable(conf, path, name, schema, mor, orc, nullableId ? "id" : null);
    }

    private static void createTable(Configuration conf, Path path, String name, Schema schema, boolean mor, boolean orc,
            String nullableRoot) throws Exception {
        createTable(conf, path, name, schema, mor, orc, nullableRoot, NORMAL, HIGH);
    }

    private static void createTable(Configuration conf, Path path, String name, Schema schema, boolean mor, boolean orc,
            String nullableRoot, String firstUuid, String secondUuid) throws Exception {
        HoodieTableMetaClient meta = HoodieTableMetaClient.newTableBuilder()
                .setTableType(mor ? HoodieTableType.MERGE_ON_READ : HoodieTableType.COPY_ON_WRITE)
                .setTableName(name).setRecordKeyFields("id").setPopulateMetaFields(true).setPartitionFields("")
                .setRecordMergeMode(RecordMergeMode.COMMIT_TIME_ORDERING).setTableCreateSchema(schema.toString())
                .setBaseFileFormat(orc ? "ORC" : "PARQUET")
                .initTable(new HadoopStorageConfiguration(conf), path.toString());
        String baseName = FSUtils.makeBaseFileName(FIRST, "0-0-0", FILE_ID, orc ? ".orc" : ".parquet");
        if (orc) {
            HoodieOrcConfig config = new HoodieOrcConfig(new HadoopStorageConfiguration(conf),
                    CompressionKind.ZLIB, 64 * 1024 * 1024, 256 * 1024, 1L << 30, null);
            try (HoodieAvroOrcWriter writer = new HoodieAvroOrcWriter(FIRST,
                    new StoragePath(new Path(path, baseName).toString()), config, schema, null)) {
                writer.writeAvro("1", row(schema, 1, NORMAL, FIRST, baseName));
                writer.writeAvro("2", row(schema, 2, HIGH, FIRST, baseName));
                writer.writeAvro("3", row(schema, 3, null, FIRST, baseName));
            }
        } else {
            Schema fileSchema = schema;
            if (nullableRoot != null) {
                // Model an older optional file followed by a required table-schema evolution.
                fileSchema = Schema.createRecord(name, null, null, false);
                List<Schema.Field> fields = new ArrayList<>();
                for (Schema.Field field : schema.getFields()) {
                    fields.add(new Schema.Field(field.name(), field.name().equals(nullableRoot)
                            ? Schema.createUnion(Schema.create(Schema.Type.NULL), field.schema())
                            : field.schema()));
                }
                fileSchema.setFields(fields);
            }
            try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(new Path(path, baseName))
                    .withSchema(fileSchema).withConf(conf).build()) {
                writer.write(row(fileSchema, 1, firstUuid, FIRST, baseName));
                writer.write(row(fileSchema, 2, secondUuid, FIRST, baseName));
                GenericRecord last = row(fileSchema, 3, null, FIRST, baseName);
                if (nullableRoot != null) {
                    last.put(nullableRoot, null);
                }
                writer.write(last);
            }
        }
        HoodieWriteStat stat = new HoodieWriteStat();
        stat.setFileId(FILE_ID);
        stat.setPath(baseName);
        stat.setPartitionPath("");
        complete(meta, schema, mor, FIRST, stat);
        if (mor) {
            List<HoodieRecord> records = Arrays.asList(
                    new HoodieAvroIndexedRecord(row(schema, 1, MAXIMUM, SECOND, baseName)),
                    new HoodieAvroIndexedRecord(row(schema, 4, ZERO, SECOND, baseName)));
            Map<HeaderMetadataType, String> headers = new EnumMap<>(HeaderMetadataType.class);
            headers.put(HeaderMetadataType.INSTANT_TIME, SECOND);
            headers.put(HeaderMetadataType.SCHEMA, schema.toString());
            try (HoodieLogFormat.Writer writer = HoodieLogFormat.newWriterBuilder()
                    .withStorage(meta.getStorage()).onParentPath(new StoragePath(path.toString()))
                    .withFileId(FILE_ID).withInstantTime(SECOND).withFileExtension(HoodieLogFile.DELTA_EXTENSION)
                    .withLogVersion(1).withLogWriteToken("0-0-0")
                    .withTableVersion(meta.getTableConfig().getTableVersion()).build()) {
                AppendResult result = writer.appendBlock(new HoodieAvroDataBlock(records, headers,
                        "_hoodie_record_key"));
                HoodieDeltaWriteStat delta = new HoodieDeltaWriteStat();
                delta.setFileId(FILE_ID);
                delta.setPartitionPath("");
                delta.setPath(result.logFile().getFileName());
                delta.setPrevCommit(FIRST);
                delta.setBaseFile(baseName);
                delta.setLogVersion(result.logFile().getLogVersion());
                delta.setLogOffset(result.offset());
                delta.setTotalWriteBytes(result.size());
                delta.setLogFiles(Collections.singletonList(result.logFile().getFileName()));
                complete(meta, schema, true, SECOND, delta);
            }
        }
    }

    private static void complete(HoodieTableMetaClient meta, Schema schema, boolean mor, String time,
            HoodieWriteStat stat) {
        complete(meta, schema, mor, time, Collections.singletonList(stat));
    }

    private static void complete(HoodieTableMetaClient meta, Schema schema, boolean mor, String time,
            List<HoodieWriteStat> stats) {
        String action = mor ? HoodieTimeline.DELTA_COMMIT_ACTION : HoodieTimeline.COMMIT_ACTION;
        HoodieActiveTimeline timeline = meta.getActiveTimeline();
        InstantGenerator instants = meta.getInstantGenerator();
        timeline.createNewInstant(instants.createNewInstant(State.REQUESTED, action, time));
        timeline.transitionRequestedToInflight(instants.createNewInstant(State.REQUESTED, action, time), Option.empty());
        HoodieCommitMetadata metadata = new HoodieCommitMetadata();
        metadata.setOperationType(WriteOperationType.UPSERT);
        metadata.addMetadata(HoodieCommitMetadata.SCHEMA_KEY, schema.toString());
        for (HoodieWriteStat stat : stats) {
            metadata.addWriteStat(stat.getPartitionPath(), stat);
        }
        timeline.saveAsComplete(instants.createNewInstant(State.INFLIGHT, action, time), Option.of(metadata));
    }

    private static void verify(Configuration conf, Path path, boolean fixed, boolean mor) throws Exception {
        verify(conf, path, fixed, mor, false);
    }

    private static void verify(Configuration conf, Path path, boolean fixed, boolean mor, boolean nullableId)
            throws Exception {
        String baseName = FSUtils.makeBaseFileName(FIRST, "0-0-0", FILE_ID, ".parquet");
        Path base = new Path(path, baseName);
        FileSplit baseSplit = new FileSplit(base, 0, base.getFileSystem(conf).getFileStatus(base).getLen(),
                (String[]) null);
        JobConf job = new JobConf(conf);
        // Hudi 1.1's file group reader mis-projects UUID FIXED fields when the file and Hive
        // schemas give the same FIXED type different leaf names; the legacy reader verifies the
        // fixture snapshot without that rewrite.
        job.setBoolean("hoodie.file.group.reader.enabled", false);
        List<String> names = new ArrayList<>(META);
        names.addAll(Arrays.asList("id", "u", "ids", "by_name", "payload", "plain", "ts"));
        String carrier = fixed ? "binary" : "string";
        job.set("columns", String.join(",", names));
        job.set("columns.types", "string,string,string,string,string,int," + carrier + ",array<" + carrier
                + ">,map<string," + carrier + ">,struct<u:" + carrier + ">,string,bigint");
        job.set("hive.io.file.read.all.columns", "false");
        job.set("hive.io.file.readcolumn.ids", "0,1,2,3,4,5,6,7,8,9,10,11");
        job.set("hive.io.file.readcolumn.names", String.join(",", names));
        RecordReader<NullWritable, ArrayWritable> reader;
        if (mor) {
            List<HoodieLogFile> logs = new ArrayList<>();
            for (org.apache.hadoop.fs.FileStatus file : path.getFileSystem(conf).listStatus(path)) {
                if (file.getPath().getName().contains(".log.")) {
                    logs.add(new HoodieLogFile(new StoragePath(file.getPath().toString())));
                }
            }
            if (logs.size() != 1) {
                throw new AssertionError("Expected an uncompacted MOR log: " + logs);
            }
            HoodieParquetRealtimeInputFormat format = new HoodieParquetRealtimeInputFormat();
            format.setConf(job);
            reader = format.getRecordReader(new HoodieRealtimeFileSplit(baseSplit, path.toString(), logs,
                    SECOND, false, Option.empty()), job, Reporter.NULL);
        } else {
            HoodieParquetInputFormat format = new HoodieParquetInputFormat();
            format.setConf(job);
            reader = format.getRecordReader(baseSplit, job, Reporter.NULL);
        }
        Map<Integer, String> actual = new HashMap<>();
        try (RecordReader<NullWritable, ArrayWritable> closeable = reader) {
            ArrayWritable value = reader.createValue();
            while (reader.next(reader.createKey(), value)) {
                Writable[] fields = value.get();
                Integer id = fields[5] == null || fields[5] instanceof NullWritable
                        ? null : ((IntWritable) fields[5]).get();
                Writable uuid = fields[6];
                String text = null;
                if (uuid instanceof Text) {
                    text = uuid.toString();
                } else if (uuid instanceof BytesWritable) {
                    byte[] bytes = ((BytesWritable) uuid).copyBytes();
                    if (bytes.length == 16) {
                        ByteBuffer buffer = ByteBuffer.wrap(bytes);
                        text = new UUID(buffer.getLong(), buffer.getLong()).toString();
                    } else {
                        text = new String(bytes, StandardCharsets.UTF_8);
                    }
                } else if (uuid != null && !(uuid instanceof NullWritable)) {
                    throw new AssertionError("Unexpected UUID carrier " + uuid.getClass());
                }
                if (actual.containsKey(id)) {
                    throw new AssertionError("Duplicate snapshot key " + id);
                }
                actual.put(id, text);
            }
        }
        Map<Integer, String> expected = new HashMap<>();
        expected.put(1, mor ? MAXIMUM : NORMAL);
        expected.put(2, HIGH);
        expected.put(nullableId ? null : 3, null);
        if (mor) {
            expected.put(4, ZERO);
        }
        if (!expected.equals(actual)) {
            throw new AssertionError("Hudi snapshot differs: expected " + expected + " but got " + actual);
        }
    }

    private static void register(Configuration conf, String database, Path databasePath, String name,
            Path tablePath, boolean fixed, boolean mor, boolean orc) throws Exception {
        register(conf, database, databasePath, name, tablePath, fixed, mor, orc, false);
    }

    private static void register(Configuration conf, String database, Path databasePath, String name,
            Path tablePath, boolean fixed, boolean mor, boolean orc, boolean partitioned) throws Exception {
        HiveMetaStoreClient client = new HiveMetaStoreClient(new HiveConf(conf, CreateHudiUuidFixtures.class));
        try {
            if (!client.getAllDatabases().contains(database)) {
                client.createDatabase(new Database(database, "UUID regression fixtures", databasePath.toString(),
                        new HashMap<>()));
            }
            String carrier = fixed ? "binary" : "string";
            List<FieldSchema> columns = new ArrayList<>();
            for (String field : META) {
                columns.add(new FieldSchema(field, "string", ""));
            }
            columns.add(new FieldSchema("id", "int", ""));
            if (!partitioned) {
                columns.add(new FieldSchema("u", carrier, ""));
            }
            columns.add(new FieldSchema("ids", "array<" + carrier + ">", ""));
            columns.add(new FieldSchema("by_name", "map<string," + carrier + ">", ""));
            columns.add(new FieldSchema("payload", "struct<u:" + carrier + ">", ""));
            columns.add(new FieldSchema("plain", "string", ""));
            columns.add(new FieldSchema("ts", "bigint", ""));
            StorageDescriptor storage = new StorageDescriptor();
            storage.setCols(columns);
            storage.setLocation(tablePath.toString());
            storage.setInputFormat(orc ? "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"
                    : "org.apache.hudi.hadoop" + (mor ? ".realtime.HoodieParquetRealtimeInputFormat"
                    : ".HoodieParquetInputFormat"));
            storage.setOutputFormat(orc ? "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat"
                    : "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat");
            SerDeInfo serde = new SerDeInfo();
            serde.setSerializationLib(orc ? "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
                    : "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe");
            serde.setParameters(new HashMap<>());
            storage.setSerdeInfo(serde);
            storage.setParameters(new HashMap<>());
            Table table = new Table();
            table.setDbName(database);
            table.setTableName(name);
            table.setTableType("EXTERNAL_TABLE");
            table.setPartitionKeys(partitioned ? Collections.singletonList(new FieldSchema("u", "string", ""))
                    : Collections.emptyList());
            table.setSd(storage);
            Map<String, String> parameters = new HashMap<>();
            parameters.put("EXTERNAL", "TRUE");
            parameters.put("spark.sql.sources.provider", "hudi");
            if (orc) {
                // ORC uses Hive input formats, so retain the supported Hudi HMS routing marker.
                parameters.put("flink.connector", "hudi");
            }
            table.setParameters(parameters);
            client.createTable(table);
            if (partitioned) {
                for (String partPath : uuidPartitionPaths()) {
                    Partition partition = new Partition();
                    partition.setDbName(database);
                    partition.setTableName(name);
                    partition.setValues(Collections.singletonList(partPath.substring(2)));
                    StorageDescriptor partStorage = storage.deepCopy();
                    partStorage.setLocation(new Path(tablePath, partPath).toString());
                    partition.setSd(partStorage);
                    partition.setParameters(new HashMap<>());
                    client.add_partition(partition);
                }
            }
        } finally {
            client.close();
        }
    }
}
