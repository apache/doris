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

import org.apache.doris.thrift.TPaimonTableDesc;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class PaimonRustWriteSupportTest {
    private AppendOnlyFileStoreTable table(String location, DataField... fields) {
        Map<String, String> options = new HashMap<>();
        options.put("bucket", "-1");
        options.put("file.format", "parquet");
        TableSchema schema = new TableSchema(7, Arrays.asList(fields), fields.length - 1,
                Collections.emptyList(), Collections.emptyList(), options, null);
        return new AppendOnlyFileStoreTable(LocalFileIO.create(), new Path(location), schema,
                CatalogEnvironment.empty());
    }

    private static FileStoreTable writeTable(List<DataField> fields, List<String> partitions,
            List<String> primaryKeys, Map<String, String> options) {
        TableSchema schema = new TableSchema(1, fields, fields.size() - 1, partitions, primaryKeys, options, "");
        return FileStoreTableFactory.create(LocalFileIO.create(), new Path("file:/warehouse/events"), schema);
    }

    private static Optional<String> reason(FileStoreTable table) {
        return PaimonRustWriteSupport.unsupportedReason(table, table.schema().fieldNames(), Map.of());
    }

    @Test
    public void aggregateWritersCheckDuplicateReductionBeforeFlush() {
        for (String format : List.of("avro", "row", "parquet")) {
            Map<String, String> options = new HashMap<>(Map.of("file.format", format, "bucket", "1",
                    "write-only", "true", "metadata.stats-mode", "none", "merge-engine", "aggregation",
                    "sequence.field", "seq", "fields.v.aggregate-function", "sum"));
            List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                    DataTypes.FIELD(1, "seq", DataTypes.INT()), DataTypes.FIELD(2, "v", DataTypes.DECIMAL(3, 0)));
            Assertions.assertEquals(Optional.of("merge_semantics"),
                    reason(writeTable(fields, List.of(), List.of("id"), options)));
            options.remove("fields.v.aggregate-function");
            options.put("fields.default-aggregate-function", "sum");
            Assertions.assertEquals(Optional.of("merge_semantics"),
                    reason(writeTable(fields, List.of(), List.of("id"), options)));
            options.put("fields.v.aggregate-function", "last_value");
            options.remove("sequence.field");
            options.remove("fields.default-aggregate-function");
            Assertions.assertEquals(Optional.empty(), reason(writeTable(fields, List.of(), List.of("id"), options)));
        }
    }

    @Test
    public void stagedSumMustPreserveIntermediateResults() {
        for (String format : List.of("avro", "row", "parquet")) {
            for (DataType value : List.of(DataTypes.INT(), DataTypes.DECIMAL(19, 0), DataTypes.DOUBLE())) {
                List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                        DataTypes.FIELD(1, "v", value));
                Map<String, String> options = new HashMap<>(Map.of("bucket", "1", "file.format", format,
                        "write-only", "true", "metadata.stats-mode", "none", "merge-engine", "aggregation",
                        "fields.default-aggregate-function", "sum"));
                options.put("fields.v.sum.fail-on-overflow", "true");
                Assertions.assertEquals(Optional.of("merge_semantics"),
                        reason(writeTable(fields, List.of(), List.of("id"), options)));
                options.remove("fields.v.sum.fail-on-overflow");
                options.put("fields.v.aggregate-function", "sum");
                Assertions.assertEquals(value.equals(DataTypes.INT()),
                        reason(writeTable(fields, List.of(), List.of("id"), options)).isEmpty());
                options.put("fields.v.aggregate-function", "last_value");
                Assertions.assertEquals(Optional.empty(), reason(writeTable(fields, List.of(), List.of("id"), options)));
            }
        }
    }

    @Test
    public void sequenceRestoreCountsDecodedKeyBounds(@TempDir java.nio.file.Path warehouse) throws Exception {
        Path path = new Path(warehouse.toUri());
        LocalFileIO io = LocalFileIO.create();
        new FileSystemSchemaManager(io, path).createTable(Schema.newBuilder().column("k", DataTypes.STRING().notNull())
                .primaryKey("k").option("bucket", "1").option("file.format", "avro").option("write-only", "true")
                .option("metadata.stats-mode", "none").build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        Assertions.assertTrue(PaimonRustWriteSupport.canRestoreSequences(table));
        for (int length : List.of(10, 1100000)) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(BinaryString.fromString("x".repeat(length))));
                commit.commit(write.prepareCommit());
            }
            Assertions.assertEquals(length == 10, PaimonRustWriteSupport.canRestoreSequences(table));
        }
    }

    @Test
    public void sequenceMustResolveIdenticallyAcrossWriterStages() {
        Map<String, String> options = new HashMap<>(Map.of("file.format", "parquet", "bucket", "1",
                "write-only", "true", "metadata.stats-mode", "none", "changelog-producer", "input",
                "changelog-file.format", "row"));
        for (String space : List.of("\u00a0", "\u2007", "\u202f", "\u0085", "\u001f")) {
            for (String field : List.of("seq" + space, space + "seq")) {
                options.put("sequence.field", field);
                List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                        DataTypes.FIELD(1, "seq", DataTypes.INT()), DataTypes.FIELD(2, field, DataTypes.INT()));
                Assertions.assertEquals(Optional.of("merge_semantics"),
                        reason(writeTable(fields, List.of(), List.of("id"), options)));
            }
        }
        options.put("sequence.field", "seq");
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "seq", DataTypes.INT()), DataTypes.FIELD(2, "v", DataTypes.INT()));
        Assertions.assertEquals(Optional.empty(), reason(writeTable(fields, List.of(), List.of("id"), options)));
        for (String engine : List.of("aggregation", "partial-update")) {
            options.put("merge-engine", engine);
            Assertions.assertEquals(Optional.of("merge_semantics"),
                    reason(writeTable(fields, List.of(), List.of("id"), options)));
        }
    }

    @Test
    public void testRowAndAvroRoutes() {
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "v", DataTypes.DECIMAL(18, 2)));
        for (String format : List.of("avro", "row")) {
            FileStoreTable append = writeTable(fields, List.of(), List.of(),
                    Map.of("file.format", format, "bucket", "-1", "metadata.stats-mode", "none"));
            Assertions.assertEquals(Optional.empty(), reason(append));
            FileStoreTable pk = writeTable(fields, List.of(), List.of("id"),
                    Map.of("file.format", format, "bucket", "1", "write-only", "true", "metadata.stats-mode", "none"));
            Assertions.assertEquals(Optional.empty(), reason(pk));
            pk.options().put("write-only", "false");
            Assertions.assertEquals(Optional.of("automatic_compaction"), reason(pk));
            pk.options().put("write-only", "true");
            pk.options().put("changelog-producer", "input");
            Assertions.assertEquals(Optional.empty(), reason(pk));
            pk.options().put("changelog-file.format", "orc");
            pk.options().put("changelog-file.compression", "none");
            Assertions.assertEquals(Optional.of("column_type:DECIMAL"), reason(pk));
        }
    }

    @Test
    public void preserveFormatOptionsAndManifestStatistics() {
        for (String format : List.of("avro", "row", "orc")) {
            FileStoreTable table = table("file:/warehouse/events", DataTypes.FIELD(0, "v", DataTypes.INT()));
            Map<String, String> options = table.options();
            options.put("file.format", format);
            options.put("orc.compress", "NONE");
            Assertions.assertEquals(Optional.of("manifest_stats"), reason(table));
            for (String mode : List.of("counts", "full", "truncate(4)")) {
                options.put("metadata.stats-mode", mode);
                Assertions.assertEquals(Optional.of("manifest_stats"), reason(table));
            }
            options.put("metadata.stats-mode", "none");
            options.put("orc.create.index", "false");
            Assertions.assertEquals(Optional.empty(), reason(table));
            options.put("fields.v.stats-mode", "full");
            Assertions.assertEquals(Optional.of("manifest_stats"), reason(table));
        }
        FileStoreTable pk = writeTable(List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                List.of(), List.of("id"), Map.of("bucket", "1", "write-only", "true",
                        "changelog-producer", "input", "changelog-file.format", "avro"));
        Assertions.assertEquals(Optional.of("manifest_stats"), reason(pk));
        pk.options().put("changelog-file.stats-mode", "none");
        Assertions.assertEquals(Optional.empty(), reason(pk));
        pk.options().put("AVRO.codec", "bzip2");
        Assertions.assertEquals(Optional.of("table_option:AVRO.codec"), reason(pk));
        pk.options().remove("AVRO.codec");
        pk.options().put("changelog-file.format", "orc");
        pk.options().put("changelog-file.compression", "none");
        pk.options().put("ORC.compress", "ZLIB");
        Assertions.assertEquals(Optional.of("table_option:ORC.compress"), reason(pk));
    }

    @Test
    public void respectBlockSizeAndPostponedEncoding() {
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()));
        for (String format : List.of("row", "avro")) {
            FileStoreTable pending = writeTable(fields, List.of(), List.of("id"),
                    Map.of("bucket", "-2", "file.format", format, "metadata.stats-mode", "none"));
            Assertions.assertEquals(format.equals("avro"), reason(pending).isEmpty());
            for (String size : List.of("4 kb", "16 b", "2 gb")) {
                pending.options().put("file.block-size", size);
                Assertions.assertEquals(Optional.of("file_format"), reason(pending));
            }
        }
        FileStoreTable append = writeTable(fields, List.of(), List.of(),
                Map.of("file.format", "row", "bucket", "-1", "metadata.stats-mode", "none"));
        append.options().put("file.block-size", "4 kb");
        Assertions.assertEquals(Optional.of("file_format"), reason(append));
        append.options().put("file.block-size", "64 kb");
        Assertions.assertEquals(Optional.empty(), reason(append));
        FileStoreTable log = writeTable(fields, List.of(), List.of("id"), Map.of("bucket", "1", "write-only", "true",
                "changelog-producer", "input", "changelog-file.format", "row", "file.block-size", "4 kb"));
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"), reason(log));
    }

    @Test
    public void avroContainerAllocationRequiresJavaForDataAndInputLogs() {
        for (DataType type : List.of(DataTypes.ARRAY(DataTypes.INT()), DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()),
                DataTypes.ROW(DataTypes.FIELD(2, "a", DataTypes.INT())))) {
            List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                    DataTypes.FIELD(1, "v", type));
            FileStoreTable table = writeTable(fields, List.of(), List.of("id"),
                    Map.of("bucket", "1", "file.format", "row", "metadata.stats-mode", "none", "write-only", "true"));
            Assertions.assertEquals(Optional.empty(), reason(table));
            table.options().put("changelog-producer", "input");
            table.options().put("changelog-file.format", "avro");
            Assertions.assertEquals(Optional.of("column_type:" + type.getTypeRoot()), reason(table));
            table.options().put("file.format", "avro");
            Assertions.assertEquals(Optional.of("column_type:" + type.getTypeRoot()), reason(table));
        }
    }

    @Test
    public void checkMixedParquetSettingsAndEncoderWorkspace() {
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "p", DataTypes.INT()));
        for (boolean log : List.of(false, true)) {
            FileStoreTable table = writeTable(fields, List.of(), List.of("id"), Map.of("bucket", "1",
                    "write-only", "true", "metadata.stats-mode", "none", "changelog-producer", "input",
                    "file.format", log ? "avro" : "parquet", "changelog-file.format", log ? "parquet" : "avro",
                    "avro.codec", "snappy"));
            Map<String, String> options = table.options();
            Assertions.assertEquals(Optional.empty(), reason(table));
            for (String option : List.of("parquet.bloom.filter.enabled", "parquet.bloom.filter.enabled#id",
                    "parquet.enable.dictionary", "parquet.enable.bytestreamsplit")) {
                options.put(option, "true");
                Assertions.assertEquals(Optional.of("table_option:" + option), reason(table));
                options.remove(option);
            }
            String compression = log ? "changelog-file.compression" : "file.compression";
            String reason = log ? "table_option:changelog-producer" : "file_format";
            options.put(compression, "lz4");
            Assertions.assertEquals(Optional.of(reason), reason(table));
            options.put(compression, "zstd");
            options.put("file.compression.zstd-level", "-5");
            Assertions.assertEquals(Optional.of(reason), reason(table));
            options.remove("file.compression.zstd-level");
            options.put("file.block-size", "128 mb");
            Assertions.assertEquals(Optional.of(log ? "file_format" : "table_option:changelog-producer"), reason(table));
        }
        FileStoreTable append = writeTable(fields, List.of("p"), List.of(), Map.of("bucket", "-1",
                "metadata.stats-mode", "none", "file.format", "AVRO", "avro.codec", "null",
                "file-index.bloom-filter.columns", "id"));
        Assertions.assertEquals(Optional.of("table_option:file-index.bloom-filter.columns"), reason(append));
        append.options().remove("file-index.bloom-filter.columns");
        append.options().put("file.block-size", "16 b");
        Assertions.assertEquals(Optional.of("file_format"), reason(append));
        append.options().putAll(Map.of("row-tracking.enabled", "true", "data-evolution.enabled", "true",
                "data-evolution.row-sidecar.enabled", "true", "file.block-size", "4 kb"));
        Assertions.assertEquals(Optional.of("table_option:data-evolution.row-sidecar.enabled"), reason(append));
    }

    @Test
    public void testAvroAndOrcCompression() {
        FileStoreTable table = writeTable(List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                List.of(), List.of("id"), Map.of("bucket", "1", "write-only", "true"));
        Map<String, String> options = table.options();
        options.put("file.format", "avro");
        options.put("metadata.stats-mode", "none");
        for (String level : List.of("-5", "0", "22", "23")) {
            options.put("file.compression.zstd-level", level);
            Assertions.assertEquals(Optional.of("file_format"), reason(table));
        }
        options.put("file.compression.zstd-level", "5");
        for (String codec : List.of("zstd", "snappy", "deflate", "null")) {
            options.put("file.compression", codec);
            Assertions.assertEquals(Optional.empty(), reason(table), codec);
        }
        for (String codec : List.of("zstandard", "bzip2", "xz", "none", "uncompressed")) {
            options.put("file.compression", codec);
            Assertions.assertEquals(Optional.of("file_format"), reason(table), codec);
        }
        options.put("avro.codec", "snappy");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("avro.row-name-mapping", "v:nested");
        Assertions.assertEquals(Optional.of("table_option:avro.row-name-mapping"), reason(table));
        options.remove("avro.row-name-mapping");
        options.put("file.format", "parquet");
        options.put("changelog-producer", "input");
        options.put("changelog-file.format", "avro");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("avro.codec", "bzip2");
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"), reason(table));
        options.remove("avro.codec");
        options.put("changelog-file.compression", "deflate");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("changelog-file.format", "orc");
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"), reason(table));
        options.put("changelog-file.compression", "none");
        options.put("orc.create.index", "false");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("orc.compress", "ZLIB");
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"), reason(table));
    }

    @Test
    public void checkBothOutputsForAvroNamesOrcIndexesAndThinRows() {
        for (boolean log : List.of(false, true)) {
            Map<String, String> options = new HashMap<>(Map.of("bucket", "1", "write-only", "true",
                    "metadata.stats-mode", "none", "file.compression", "none"));
            if (log) {
                options.put("changelog-producer", "input");
            }
            String format = log ? "changelog-file.format" : "file.format";
            List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                    DataTypes.FIELD(1, "café", DataTypes.INT()));
            options.put(format, "avro");
            options.put("avro.codec", "snappy");
            Assertions.assertEquals(Optional.of("avro_field_name"),
                    reason(writeTable(fields, List.of(), List.of("id"), options)));
            options.remove("avro.codec");
            options.put(format, "row");
            options.put("data-file.thin-mode", "true");
            Assertions.assertEquals(Optional.of(log ? "table_option:changelog-producer" : "file_format"),
                    reason(writeTable(fields, List.of(), List.of("id"), options)));
            options.remove("data-file.thin-mode");
            options.put(format, "orc");
            FileStoreTable table = writeTable(fields, List.of(), List.of("id"), options);
            Assertions.assertEquals(Optional.of("orc_options"), reason(table));
            table.options().put("orc.create.index", "false");
            Assertions.assertEquals(Optional.empty(), reason(table));
            Map.of("orc.row.index.stride", "1000", "orc.bloom.filter.columns", "id",
                    "orc.stripe.size", "65536", "file.block-size", "4 kb").forEach((name, value) -> {
                        table.options().put(name, value);
                        Assertions.assertEquals(Optional.of("orc_options"), reason(table));
                        table.options().remove(name);
                    });
        }
    }

    @Test
    public void testFormatSpecificFallbacks() {
        for (String format : List.of("avro", "row")) {
            for (DataType type : List.of(DataTypes.VARIANT(), DataTypes.VECTOR(2, DataTypes.FLOAT()),
                    DataTypes.TIMESTAMP(9), DataTypes.ARRAY(DataTypes.CHAR(3)))) {
                FileStoreTable table = table("file:/warehouse/events", DataTypes.FIELD(0, "v", type));
                table.options().put("file.format", format);
                table.options().put("metadata.stats-mode", "none");
                Assertions.assertEquals(Optional.of(type instanceof org.apache.paimon.types.TimestampType
                        ? "timestamp_precision" : "column_type:" + type.getTypeRoot()), reason(table));
            }
        }
        FileStoreTable pending = writeTable(List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                List.of(), List.of("id"), Map.of("bucket", "-2", "file.format", "avro", "avro.codec", "snappy"));
        Assertions.assertEquals(Optional.of("file_format"), reason(pending));
    }

    @Test
    public void testInactiveCompactionSettings() {
        FileStoreTable table = writeTable(List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                List.of(), List.of("id"), Map.of("bucket", "1", "commit.force-compact", "false"));
        Assertions.assertEquals(Optional.of("automatic_compaction"), reason(table));
        Map<String, String> options = table.options();
        options.put("write-only", "true");
        options.put("compaction.min.file-num", "2");
        options.put("num-sorted-run.compaction-trigger", "4");
        options.put("file.format.per.level", "1:orc");
        options.put("file.compression.per.level.2", "zstd");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("commit.force-compact", "true");
        Assertions.assertEquals(Optional.of("table_option:commit.force-compact"), reason(table));
        options.remove("commit.force-compact");
        options.put("file.compression.per.level.0", "snappy");
        Assertions.assertEquals(Optional.of("table_option:file.compression.per.level"), reason(table));
        options.remove("file.compression.per.level.0");
        options.put("write-only", "false");
        Assertions.assertEquals(Optional.of("table_option:file.format.per.level"), reason(table));
    }

    @Test
    public void testDefaultedKeysAndUpdateEvents() {
        DataField id = DataTypes.FIELD(0, "id", DataTypes.INT().notNull());
        DataField seq = DataTypes.FIELD(1, "seq", DataTypes.INT().notNull()).newDefaultValue("42");
        Map<String, String> fixed = Map.of("bucket", "2", "bucket-key", "id", "write-only", "true");
        // Keep compaction out of the test and isolate primary keys from bucket keys.
        Assertions.assertEquals(Optional.of("schema_defaults"),
                reason(writeTable(List.of(id, seq), List.of(), List.of("id", "seq"), fixed)));
        Assertions.assertEquals(Optional.of("schema_defaults"),
                reason(writeTable(List.of(id.newDefaultValue("42")), List.of(), List.of(), fixed)));
        Assertions.assertEquals(Optional.empty(), reason(writeTable(List.of(id, seq), List.of(), List.of(), fixed)));

        List<DataField> events = List.of(id, DataTypes.FIELD(1, "seq", DataTypes.INT()).newDefaultValue("42"),
                DataTypes.FIELD(2, "op", DataTypes.STRING()));
        FileStoreTable table = writeTable(events, List.of(), List.of("id"), fixed);
        table.options().put("sequence.field", "seq");
        Assertions.assertEquals(Optional.empty(), reason(table));
        table.options().put("rowkind.field", "op");
        Assertions.assertEquals(Optional.of("schema_defaults"), reason(table));
    }

    @Test
    public void testFileOptionsAndChangelogInheritance() {
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "v", DataTypes.INT()));
        FileStoreTable table = writeTable(fields, List.of(), List.of("id"),
                Map.of("bucket", "1", "write-only", "true",
                        "changelog-producer", "input", "file.format", "parquet", "file.compression", "none"));
        Map<String, String> options = table.options();
        for (Map.Entry<String, String> override : Map.of("file.format.per.level", "0:orc",
                "file.compression.per.level", "0:zstd", "file.suffix.include.compression", "true",
                "parquet.compression", "zstd", "parquet.compression#v", "zstd").entrySet()) {
            options.put(override.getKey(), override.getValue());
            Assertions.assertEquals(Optional.of("table_option:" + override.getKey()), reason(table));
            options.remove(override.getKey());
        }
        // Paimon decodes dotted keys and serialized maps as the same level override.
        for (String key : List.of("file.format.per.level", "file.compression.per.level")) {
            options.put(key + ".0", key.equals("file.format.per.level") ? "orc" : "zstd");
            Assertions.assertEquals(Optional.of("table_option:" + key), reason(table));
            options.remove(key + ".0");
        }
        options.put("file.suffix.include.compression", "false");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("metadata.stats-mode", "none");
        options.put("orc.create.index", "false");
        options.put("file.format", "orc");
        options.put("file.compression", "uncompressed");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("changelog-file.compression", "zlib");
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"), reason(table));
        options.put("changelog-file.format", "parquet");
        options.put("changelog-file.compression", "snappy");
        Assertions.assertEquals(Optional.empty(), reason(table));
        options.put("file.format.per.level", "0:parquet");
        Assertions.assertEquals(Optional.of("table_option:file.format.per.level"), reason(table));
    }

    @Test
    public void testSharedMapValidatesInactiveChangelog() {
        FileStoreTable table = table("file:/warehouse/events",
                DataTypes.FIELD(0, "tags", DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.INT())));
        table.options().put("fields.tags.map.storage-layout", "shared-shredding");
        table.options().put("changelog-file.format", "parquet");
        Assertions.assertEquals(Optional.empty(), reason(table));
        table.options().put("write-only", "true");
        for (String option : List.of("file.format.per.level", "file.format.per.level.1")) {
            table.options().put(option, option.endsWith(".1") ? "orc" : "1:orc");
            Assertions.assertEquals(Optional.of("shared_map_format"), reason(table));
            table.options().remove(option);
        }
        table.options().put("changelog-file.format", "orc");
        Assertions.assertEquals(Optional.of("shared_map_format"), reason(table));
    }

    @Test
    public void parquetOnlyWritesPreserveExplicitOptions() {
        FileStoreTable table = writeTable(List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                List.of(), List.of("id"), Map.of("bucket", "1", "write-only", "true",
                        "commit.force-compact", "false", "file.format", "parquet"));
        for (String option : List.of("parquet.bloom.filter.enabled", "parquet.enable.dictionary")) {
            table.options().put(option, String.valueOf(option.contains("bloom")));
            Assertions.assertEquals(Optional.of("table_option:" + option), reason(table));
            table.options().remove(option);
        }
        table.options().put("file.compression", "lz4");
        Assertions.assertEquals(Optional.of("file_format"), reason(table));
        table.options().put("file.compression", "snappy");
        Assertions.assertEquals(Optional.empty(), reason(table));
    }

    @Test
    public void testUnbudgetedNativeState() {
        FileStoreTable large = table("file:/warehouse/events",
                DataTypes.FIELD(0, "v", DataTypes.STRING()).newDefaultValue("'" + "x".repeat(32768) + "'"));
        Assertions.assertEquals(Optional.of("schema_defaults"), reason(large));
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "pt", DataTypes.STRING().notNull()));
        Map<String, String> options = Map.of("bucket", "-1", "write-only", "true",
                "metadata.stats-mode", "none", "file.format", "orc", "file.compression", "none",
                "orc.create.index", "false");
        Assertions.assertEquals(Optional.of("cross_partition_index"),
                reason(writeTable(fields, List.of("pt"), List.of("id"), options)));
        for (String format : List.of("orc", "parquet", "avro", "row")) {
            Map<String, String> dynamic = new HashMap<>(options);
            dynamic.put("file.format", format);
            Assertions.assertEquals(Optional.of("dynamic_bucket_index"),
                    reason(writeTable(fields, List.of("pt"), List.of("id", "pt"), dynamic)));
            Assertions.assertEquals(Optional.of("dynamic_bucket_index"),
                    reason(writeTable(fields, List.of(), List.of("id"), dynamic)));
        }
    }

    @Test
    public void testLegacyAppendAndVectorBucketKeys() {
        DataField id = DataTypes.FIELD(0, "id", DataTypes.INT());
        TableSchema legacy = new TableSchema(1, 0L, List.of(id), 0, List.of(), List.of(),
                Map.of("bucket", "1", "write-only", "true", "file.format", "orc", "file.compression", "none"),
                "", 0L);
        Assertions.assertEquals(Optional.of("missing_bucket_key"), reason(new AppendOnlyFileStoreTable(
                LocalFileIO.create(), new Path("file:/warehouse/events"), legacy, CatalogEnvironment.empty())));
        List<DataField> fields = List.of(id, DataTypes.FIELD(1, "v", DataTypes.VECTOR(2, DataTypes.FLOAT())));
        for (String key : List.of("v", "id")) {
            FileStoreTable table = writeTable(fields, List.of(), List.of(),
                    Map.of("bucket", "2", "bucket-key", key, "write-only", "true"));
            Assertions.assertEquals(key.equals("v") ? Optional.of("vector_bucket_key") : Optional.empty(),
                    reason(table));
        }
    }

    @Test
    public void testS3EndpointResolution() {
        FileStoreTable table = table("s3a://bucket/warehouse/events", DataTypes.FIELD(0, "id", DataTypes.INT()));
        Map<String, String> storage = new HashMap<>(Map.of("AWS_ACCESS_KEY", "example",
                "AWS_SECRET_KEY", "example", "AWS_REGION", "example", "fs.s3a.connection.ssl.enabled", "false"));
        storage.put("AWS_ENDPOINT", "store.example.org:9000");
        Assertions.assertEquals(Optional.of("s3_endpoint"),
                PaimonRustWriteSupport.unsupportedReason(table, List.of("id"), storage));
        storage.put("fs.s3a.connection.ssl.enabled", " false ");
        Assertions.assertEquals(Optional.of("s3_endpoint"),
                PaimonRustWriteSupport.unsupportedReason(table, List.of("id"), storage));
        storage.put("AWS_ENDPOINT", "http://store.example.org:9000");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, List.of("id"), storage));
        storage.put("fs.s3a.endpoint", "https://store.example.org");
        storage.put("AWS_ENDPOINT", "https://region.example.org");
        Assertions.assertEquals(Optional.of("s3_endpoint"),
                PaimonRustWriteSupport.unsupportedReason(table, List.of("id"), storage));
        storage.put("AWS_ENDPOINT", storage.get("fs.s3a.endpoint"));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, List.of("id"), storage));
    }

    @Test
    public void testDefaultEnabledAndLocalAppend() {
        AppendOnlyFileStoreTable table = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()),
                DataTypes.FIELD(1, "value", DataTypes.STRING()));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table,
                Arrays.asList("id", "value"), Collections.emptyMap()));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table,
                Arrays.asList("value", "id"), Collections.emptyMap()));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table,
                Collections.singletonList("id"), Collections.emptyMap()));
    }

    @Test
    public void testDefaultTableOptionsUseSdkDefaults() {
        AppendOnlyFileStoreTable table = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        table.options().remove("bucket");
        table.options().remove("file.format");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table,
                Collections.singletonList("id"), Collections.emptyMap()));
    }

    @Test
    public void testPartitionedAndFixedBucketWritesUseRust() {
        AppendOnlyFileStoreTable base = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()),
                DataTypes.FIELD(1, "region", DataTypes.STRING()));
        Map<String, String> options = new HashMap<>(base.options());
        options.put("bucket", "4");
        options.put("bucket-key", "id");
        FileStoreTable partitioned = FileStoreTableFactory.create(base.fileIO(), base.location(),
                new TableSchema(7, base.schema().fields(), 1, Collections.singletonList("region"),
                        Collections.emptyList(), options, null));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(partitioned,
                Arrays.asList("id", "region"), Collections.emptyMap()));
        options.put("bucket", "-1");
        options.remove("bucket-key");
        FileStoreTable unaware = FileStoreTableFactory.create(base.fileIO(), base.location(),
                new TableSchema(7, base.schema().fields(), 1, Collections.singletonList("region"),
                        Collections.emptyList(), options, null));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(unaware,
                Arrays.asList("id", "region"), Collections.emptyMap()));
    }

    @Test
    public void testPrimaryKeyWritesUseRustForFixedAndDynamicBuckets() {
        List<DataField> fields = Arrays.asList(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "region", DataTypes.STRING().notNull()));
        // GATHER serializes cross-partition upserts but cannot bound the global index.
        for (String bucket : Arrays.asList("1", "4", "-1")) {
            for (String merge : Arrays.asList("deduplicate", "partial-update", "aggregation", "first-row")) {
                Map<String, String> options = new HashMap<>();
                options.put("bucket", bucket);
                options.put("file.format", "parquet");
                options.put("merge-engine", merge);
                FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(),
                        new Path("file:/tmp/rust-primary-key-test"), new TableSchema(0, fields, 1,
                                Collections.singletonList("region"), bucket.equals("-1")
                                        ? Collections.singletonList("id") : Arrays.asList("id", "region"), options, null));
                if (bucket.equals("-1")) {
                    Assertions.assertEquals(Optional.of("cross_partition_index"), reason(table));
                } else if (merge.equals("first-row")) {
                    Assertions.assertEquals("first_row_requires_compaction", PaimonRustWriteSupport.unsupportedReason(
                            table, Arrays.asList("id", "region"), Collections.emptyMap()).get());
                } else {
                    Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table,
                            Arrays.asList("id", "region"), Collections.emptyMap()), bucket + ":" + merge);
                }
                if (bucket.equals("-1")) {
                    table.options().put("cross-partition-upsert.index-ttl", "1 h");
                    Assertions.assertEquals("cross_partition_index_ttl", PaimonRustWriteSupport.unsupportedReason(
                            table, Arrays.asList("id", "region"), Collections.emptyMap()).get());
                }
            }
        }
    }

    @Test
    public void testOnlySupportedTableOptionsAndTypesUseRust() {
        AppendOnlyFileStoreTable table = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        List<String> columns = Collections.singletonList("id");
        table.options().put("file-index.bloom-filter.columns", "id");
        Assertions.assertEquals(Optional.of("table_option:file-index.bloom-filter.columns"), reason(table));
        table.options().remove("file-index.bloom-filter.columns");
        table.options().put("fields.id.ignore-delete", "true");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        table.options().remove("fields.id.ignore-delete");
        table.options().put("bucket", "-2");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        table.options().put("bucket", "-1");
        table.options().put("branch", "dev");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        table.options().remove("branch");
        table.options().put("file.format", "orc");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        AppendOnlyFileStoreTable nested = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.ARRAY(DataTypes.INT())));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(nested, columns, Collections.emptyMap()));
        AppendOnlyFileStoreTable vector = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull()));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(vector, columns, Collections.emptyMap()));
        AppendOnlyFileStoreTable nanos = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.TIMESTAMP(9)));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(nanos, columns, Collections.emptyMap()));
    }

    @Test
    public void testInsertDefaultsUseRust() {
        AppendOnlyFileStoreTable table = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()),
                DataTypes.FIELD(1, "value", DataTypes.INT()).newDefaultValue("42"));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table,
                Arrays.asList("id", "value"), Collections.emptyMap()));

        AppendOnlyFileStoreTable emptyDefault = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "value", DataTypes.STRING()).newDefaultValue("''"));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(emptyDefault,
                Collections.singletonList("value"), Collections.emptyMap()));
    }

    @Test
    public void testExternalPathsAndExplicitCompactionUseJni() {
        AppendOnlyFileStoreTable append = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT().notNull()));
        Map<String, String> options = new HashMap<>(append.options());
        options.put("bucket", "1");
        FileStoreTable primaryKey = FileStoreTableFactory.create(append.fileIO(), append.location(),
                new TableSchema(7, append.schema().fields(), 0, Collections.emptyList(),
                        Collections.singletonList("id"), options, null));
        Map<String, String> unsupported = new HashMap<>();
        unsupported.put("data-file.external-paths", "file:/tmp/external-data");
        unsupported.put("data-file.external-paths.strategy", "round-robin");
        unsupported.put("data-file.external-paths.weights", "1,1");
        unsupported.put("data-file.external-paths.specific-fs", "s3");
        unsupported.put("num-sorted-run.compaction-trigger", "2");
        unsupported.put("num-sorted-run.stop-trigger", "3");
        unsupported.put("compaction.min.file-num", "2");
        unsupported.put("compaction.max.file-num", "4");
        unsupported.put("commit.force-compact", "true");
        for (FileStoreTable base : Arrays.asList(append, primaryKey)) {
            for (Map.Entry<String, String> option : unsupported.entrySet()) {
                FileStoreTable configured = base.copy(Collections.singletonMap(option.getKey(), option.getValue()));
                Assertions.assertEquals("table_option:" + option.getKey(),
                        PaimonRustWriteSupport.unsupportedReason(configured,
                                Collections.singletonList("id"), Collections.emptyMap()).orElse("supported"));
            }
        }
    }

    @Test
    public void testWriteBufferAndTargetSizeStillUseRust() {
        AppendOnlyFileStoreTable table = table("file:/tmp/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        table.options().put("write-buffer-size", "256 kb");
        table.options().put("target-file-size", "1 mb");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table,
                Collections.singletonList("id"), Collections.emptyMap()));
    }

    @Test
    public void testGlobalIndexOptionsRequireJniWithoutChangingThePlainTable() {
        for (String key : Arrays.asList("global-index.enabled", "global-index.search-mode",
                "global-index.query-in-reader.enabled", "global-index.filter.refine-from-data")) {
            AppendOnlyFileStoreTable table = table("file:/tmp/rust-index-writer-test",
                    DataTypes.FIELD(0, "id", DataTypes.INT()));
            List<String> columns = Collections.singletonList("id");
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            table.options().put(key, key.endsWith("search-mode") ? "full" : "true");
            Assertions.assertEquals("table_option:" + key,
                    PaimonRustWriteSupport.unsupportedReason(table, columns, Collections.emptyMap()).orElse("supported"));
            table.options().remove(key);
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        }
    }

    @Test
    public void testAppendTrackingAndEvolutionDoNotEnableDeletionVectors() {
        for (String key : Arrays.asList("row-tracking.enabled", "data-evolution.enabled",
                "deletion-vectors.enabled")) {
            AppendOnlyFileStoreTable table = table("file:/tmp/rust-tracking-writer-test",
                    DataTypes.FIELD(0, "id", DataTypes.INT()));
            List<String> columns = Collections.singletonList("id");
            for (String enabled : Arrays.asList("true", "TRUE")) {
                table.options().put(key, enabled);
                boolean expected = key.equals("row-tracking.enabled");
                Assertions.assertEquals(expected, PaimonRustWriteSupport.isSupported(table, columns,
                        Collections.emptyMap()), key);
                if (key.equals("data-evolution.enabled")) {
                    table.options().put("row-tracking.enabled", enabled);
                    Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
                    table.options().remove("row-tracking.enabled");
                }
            }
            table.options().put(key, "false");
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()), key);
            table.options().remove(key);
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()), key);
        }
    }

    @Test
    public void wideParquetIndexUsesJava() {
        DataField[] fields = new DataField[256];
        for (int i = 0; i < fields.length; i++) {
            fields[i] = DataTypes.FIELD(i, "c" + i, DataTypes.INT());
        }
        FileStoreTable table = table("file:/warehouse/events", fields);
        table.options().put("write-only", "true");
        table.options().put("commit.force-compact", "false");
        table.options().put("file-index.bloom-filter.columns", String.join(",", table.schema().fieldNames()));
        Assertions.assertEquals(Optional.of("table_option:file-index.bloom-filter.columns"), reason(table));
    }

    @Test
    public void testIndexColumnsAndUnknownIndexOnBranch() {
        List<String> columns = Collections.singletonList("id");
        FileStoreTable table = table("file:/warehouse/events", DataTypes.FIELD(0, "id", DataTypes.INT()));
        for (String key : Arrays.asList("file-index.bloom-filter.columns", "file-index.bitmap.columns")) {
            table.options().put(key, "id");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            table.options().put(key, "id,missing");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            table.options().remove(key);
        }
        table = table.copy(Collections.singletonMap("branch", "audit"));
        TPaimonTableDesc descriptor = PaimonTableDescriptor.describe(table, table.schema(), "db", "events",
                Collections.emptyMap(), false);
        Assertions.assertEquals("audit", descriptor.getBranch());
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        table = writeTable(table.schema().fields(), List.of(), List.of(),
                Map.of("branch", "audit", "bucket", "1", "bucket-key", "id"));
        Assertions.assertEquals(Optional.of("automatic_compaction"),
                PaimonRustWriteSupport.unsupportedReason(table, columns, Collections.emptyMap()));
        table.options().put("write-only", "true");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        table.options().put("file-index.unknown.columns", "id");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
    }

    @Test
    public void testIndexedColumnsStayOnJavaAcrossTypes() {
        for (DataField field : List.of(DataTypes.FIELD(0, "v", DataTypes.BOOLEAN()),
                DataTypes.FIELD(0, "v", DataTypes.BYTES()), DataTypes.FIELD(0, "v", DataTypes.DATE()),
                DataTypes.FIELD(0, "v", DataTypes.DOUBLE()), DataTypes.FIELD(0, "v", DataTypes.TIMESTAMP(6)),
                DataTypes.FIELD(0, "v", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)),
                DataTypes.FIELD(0, "v", DataTypes.DECIMAL(9, 2)))) {
            for (String index : List.of("bitmap", "bloom-filter")) {
                FileStoreTable table = table("file:/warehouse/events", field);
                table.options().put("file-index." + index + ".columns", "v");
                Assertions.assertEquals(Optional.of("table_option:file-index." + index + ".columns"),
                        reason(table), index + " " + field.type());
            }
        }
    }

    @Test
    public void testLocalTimeZonePrecision() {
        List<String> columns = Collections.singletonList("id");
        for (int precision : Arrays.asList(3, 6, 9)) {
            FileStoreTable time = table("file:/warehouse/events",
                    DataTypes.FIELD(0, "id", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision)));
            Assertions.assertEquals(precision <= 6,
                    PaimonRustWriteSupport.isSupported(time, columns, Collections.emptyMap()));
        }
    }

    @Test
    public void testNestedTypesAndUnsupportedLeaves() {
        List<String> columns = Collections.singletonList("v");
        for (int precision : Arrays.asList(3, 6, 9)) {
            AppendOnlyFileStoreTable nested = table("file:/warehouse/example", DataTypes.FIELD(0, "v",
                    DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(
                            DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(precision)))))));
            Assertions.assertEquals(precision <= 6,
                    PaimonRustWriteSupport.isSupported(nested, columns, Collections.emptyMap()));
        }
        AppendOnlyFileStoreTable nestedChar = table("file:/warehouse/example",
                DataTypes.FIELD(0, "v", DataTypes.ARRAY(DataTypes.CHAR(4))));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(nestedChar, columns, Collections.emptyMap()));
    }

    @Test
    public void testOrcRequiresUncompressedPrimitiveColumns() {
        List<String> columns = Collections.singletonList("v");
        for (DataField field : Arrays.asList(DataTypes.FIELD(0, "v", DataTypes.INT()),
                DataTypes.FIELD(0, "v", DataTypes.DATE()), DataTypes.FIELD(0, "v", DataTypes.ARRAY(DataTypes.INT())))) {
            AppendOnlyFileStoreTable table = table("file:/warehouse/events", field);
            table.options().put("metadata.stats-mode", "none");
            table.options().put("orc.create.index", "false");
            table.options().put("file.format", "orc");
            for (String compression : Arrays.asList("zstd", "none", "snappy")) {
                table.options().put("file.compression", compression);
                Assertions.assertEquals(compression.equals("none") && field.type().equals(DataTypes.INT()),
                        PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()), compression);
            }
        }
    }

    @Test
    public void testOrcOverridesAndFixedBucketCompaction() {
        List<String> columns = Collections.singletonList("id");
        FileStoreTable table = table("file:/warehouse/events", DataTypes.FIELD(0, "id", DataTypes.INT()));
        Map<String, String> options = table.options();
        options.put("metadata.stats-mode", "none");
        options.put("orc.create.index", "false");
        options.put("file.format", "orc");
        options.put("file.compression", "none");
        options.put("file.compression.per.level", "0:zstd");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        options.remove("file.compression.per.level");
        options.put("orc.compress", "zlib");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        options.put("orc.compress", "NONE");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        Map<String, String> fixed = new HashMap<>(options);
        fixed.put("bucket", "1");
        fixed.put("bucket-key", "id");
        table = writeTable(table.schema().fields(), List.of(), List.of(), fixed);
        options = table.options();
        Assertions.assertEquals(Optional.of("automatic_compaction"),
                PaimonRustWriteSupport.unsupportedReason(table, columns, Collections.emptyMap()));
        options.put("write-only", "true");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
    }

    @Test
    public void testPrimaryKeyDataFileModes() {
        List<String> columns = List.of("id", "v", "op");
        List<DataField> fields = List.of(DataTypes.FIELD(0, "id", DataTypes.INT().notNull()),
                DataTypes.FIELD(1, "v", DataTypes.INT()), DataTypes.FIELD(2, "op", DataTypes.STRING()));
        for (String bucket : List.of("1", "-2")) {
            FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), new Path("file:/warehouse/events"),
                    new TableSchema(1, fields, 2, Collections.emptyList(), List.of("id"),
                            Map.of("bucket", bucket, "file.format", "parquet", "write-only", "true"), ""));
            Map<String, String> options = table.options();
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            if ("-2".equals(bucket)) {
                options.put("write-only", "false");
                Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
                continue;
            }
            options.put("rowkind.field", "op");
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            for (String invalid : List.of("id", "v", "missing")) {
                options.put("rowkind.field", invalid);
                Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            }
            options.remove("rowkind.field");
            options.put("metadata.stats-mode", "none");
            options.put("orc.create.index", "false");
            options.put("file.format", "orc");
            options.put("file.compression", "none");
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            options.put("file.compression", "zstd");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            options.put("file.format", "parquet");
            options.put("deletion-vectors.enabled", "true");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
            options.put("deletion-vectors.merge-on-read", "true");
            for (String engine : List.of("deduplicate", "aggregation", "partial-update")) {
                options.put("merge-engine", engine);
                Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()), engine);
            }
            options.put("write-only", "false");
            Assertions.assertEquals(Optional.of("automatic_compaction"),
                    PaimonRustWriteSupport.unsupportedReason(table, columns, Collections.emptyMap()));
        }
    }

    @Test
    public void testInlineVectorsExcludeDedicatedStoresAndIndexes() {
        VectorType vector = DataTypes.VECTOR(2, DataTypes.FLOAT());
        FileStoreTable table = table("file:/warehouse/events", DataTypes.FIELD(0, "v", vector));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, List.of("v"), Collections.emptyMap()));
        for (String option : List.of("vector.file.format", "pk-vector.index.columns")) {
            table.options().put(option, "v");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, List.of("v"), Collections.emptyMap()));
            table.options().remove(option);
        }
        FileStoreTable nested = table("file:/warehouse/events", DataTypes.FIELD(0, "v", DataTypes.ARRAY(vector)));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(nested, List.of("v"), Collections.emptyMap()));
    }

    @Test
    public void testVariantRequiresParquet() {
        FileStoreTable nested = table("file:/warehouse/events",
                DataTypes.FIELD(0, "v", DataTypes.ARRAY(DataTypes.VARIANT())));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(nested, List.of("v"), Collections.emptyMap()));
        FileStoreTable table = table("file:/warehouse/events", DataTypes.FIELD(0, "v", DataTypes.VARIANT()));
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, List.of("v"), Collections.emptyMap()));
        table.options().put("file.format", "orc");
        table.options().put("file.compression", "none");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, List.of("v"), Collections.emptyMap()));
    }

    @Test
    public void testBitmapRetainsKeysEvenWithWriteOnly() {
        List<String> columns = Collections.singletonList("id");
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), new Path("file:/warehouse/events"),
                new TableSchema(1, Collections.singletonList(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                        0, Collections.emptyList(), columns, Collections.singletonMap("bucket", "1"), ""));
        table.options().put("file-index.bitmap.columns", "id");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        table.options().put("write-only", "true");
        Assertions.assertEquals(Optional.of("table_option:file-index.bitmap.columns"), reason(table));
    }

    @Test
    public void testStorageCompatibility() {
        List<String> columns = Collections.singletonList("id");
        DataField id = DataTypes.FIELD(0, "id", DataTypes.INT());
        FileStoreTable hdfs = table("hdfs://namenode/warehouse/events", id);
        Assertions.assertEquals("unsupported_filesystem",
                PaimonRustWriteSupport.unsupportedReason(hdfs, columns, Collections.emptyMap()).orElse(null));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(hdfs, columns,
                Collections.singletonMap("hadoop.security.authentication", "kerberos")));
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(hdfs, columns,
                Collections.singletonMap("dfs.nameservices", "cluster")));
        for (String key : Arrays.asList("hadoop.username", "hadoop.user.name")) {
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(hdfs, columns,
                    Collections.singletonMap(key, "explicit-user")));
        }
        for (String scheme : Arrays.asList("s3", "s3a", "oss")) {
            FileStoreTable remote = table(scheme + "://bucket/warehouse/events", id);
            Map<String, String> storage = new HashMap<>();
            storage.put("AWS_ACCESS_KEY", "example");
            storage.put("AWS_SECRET_KEY", "example");
            storage.put("AWS_REGION", "example");
            storage.put("AWS_ENDPOINT", "https://example.org");
            Assertions.assertTrue(PaimonRustWriteSupport.isSupported(remote, columns, storage), scheme);
            if (scheme.equals("oss")) {
                FileStoreTable dls = table("oss://bucket.cn-shanghai.oss-dls.aliyuncs.com/warehouse/events", id);
                Assertions.assertEquals(Optional.of("oss_hdfs"),
                        PaimonRustWriteSupport.unsupportedReason(dls, columns, storage));
                for (String flag : Arrays.asList("fs.oss-hdfs.support", "oss.hdfs.enabled")) {
                    storage.put(flag, "true");
                    Assertions.assertEquals(Optional.of("oss_hdfs"),
                            PaimonRustWriteSupport.unsupportedReason(remote, columns, storage));
                    storage.remove(flag);
                }
            } else {
                storage.put("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
                storage.put("fs.s3a.bucket.other.endpoint", "https://other.example.org");
                Assertions.assertTrue(PaimonRustWriteSupport.isSupported(remote, columns, storage));
                for (String prefix : Arrays.asList("fs.s3a.", "s3a.", "s3.")) {
                    for (String suffix : Arrays.asList("bucket.bucket.endpoint", "anonymous", "session.token",
                            "session-token", "assumed.role.arn", "aws.credentials.provider")) {
                        Map<String, String> conflict = new HashMap<>(storage);
                        conflict.put(prefix + suffix, suffix.endsWith(".endpoint")
                                ? "https://bucket.example.org" : "true");
                        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(remote, columns, conflict),
                                scheme + " " + prefix + suffix);
                    }
                }
            }
            storage.put("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(remote, columns, storage), scheme);
            storage.remove("AWS_CREDENTIALS_PROVIDER_TYPE");
            storage.put("AWS_TOKEN", "temporary");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(remote, columns, storage), scheme);
            storage.remove("AWS_TOKEN");
            storage.put("AWS_ROLE_ARN", "role");
            Assertions.assertFalse(PaimonRustWriteSupport.isSupported(remote, columns, storage), scheme);
        }
    }

    @Test
    public void testS3RequiresExplicitCredentials() {
        AppendOnlyFileStoreTable table = table("s3://bucket/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        List<String> columns = Collections.singletonList("id");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, Collections.emptyMap()));
        Map<String, String> storage = new HashMap<>();
        storage.put("AWS_ACCESS_KEY", "test-access");
        storage.put("AWS_SECRET_KEY", "test-secret");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, storage));
        storage.put("AWS_REGION", "us-east-1");
        Assertions.assertTrue(PaimonRustWriteSupport.isSupported(table, columns, storage));
        storage.put("AWS_ROLE_ARN", "role");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, storage));
        storage.remove("AWS_ROLE_ARN");
        storage.put("AWS_ACCESS_KEY", "");
        Assertions.assertFalse(PaimonRustWriteSupport.isSupported(table, columns, storage));
    }

    @Test
    public void testRestDataTokensSelectJniEvenWithCapturedS3Credentials() {
        AppendOnlyFileStoreTable local = table("s3://bucket/rest-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        Options options = Options.fromMap(Collections.singletonMap(RESTTokenFileIO.DATA_TOKEN_ENABLED.key(), "true"));
        CatalogContext context = CatalogContext.create(options);
        CatalogEnvironment environment = new CatalogEnvironment(new Identifier("db", "t"), null,
                null, null, null, context, false, false);
        Map<String, String> storage = new HashMap<>();
        storage.put("s3.access-key", "current-access");
        storage.put("s3.secret-key", "current-secret");
        storage.put("s3.region", "us-east-1");
        // The effective catalog option also detects a cached/wrapped REST FileIO.
        for (org.apache.paimon.fs.FileIO fileIO : Arrays.asList(local.fileIO(),
                new RESTTokenFileIO(context, null, environment.identifier(), local.location()))) {
            AppendOnlyFileStoreTable rest = new AppendOnlyFileStoreTable(fileIO, local.location(),
                    local.schema(), environment);
            Assertions.assertEquals("rest_vended_credentials", PaimonRustWriteSupport.unsupportedReason(rest,
                    Collections.singletonList("id"), storage).get());
        }
    }

    @Test
    public void testDescriptorCarriesHadoopOverridesWithoutBuiltInDefaults() {
        AppendOnlyFileStoreTable table = table("file:/tmp/jni-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        Configuration configuration = new Configuration();
        configuration.set("fs.s3a.endpoint", "test-endpoint");
        configuration.set("io.file.buffer.size", "12345");
        CatalogEnvironment environment = new CatalogEnvironment(new Identifier("RemoteDB", "RemoteTable"), "uuid-7",
                null, null, null, CatalogContext.create(new Options(), configuration), false, false);
        table = new AppendOnlyFileStoreTable(LocalFileIO.create(), table.location(), table.schema(), environment);
        TPaimonTableDesc desc = PaimonTableDescriptor.describe(table, table.schema(), "db", "t",
                Collections.emptyMap(), false);
        Assertions.assertEquals("test-endpoint", desc.getCatalogContext().getHadoopConfig().get("fs.s3a.endpoint"));
        Assertions.assertEquals("12345", desc.getCatalogContext().getHadoopConfig().get("io.file.buffer.size"));
        Assertions.assertFalse(desc.getCatalogContext().getHadoopConfig()
                .containsKey("ipc.client.connect.max.retries"));
        Assertions.assertEquals("uuid-7", desc.getCatalogContext().getTableUuid());
        Assertions.assertEquals("RemoteDB", desc.getDatabaseName());
        Assertions.assertEquals("RemoteTable", desc.getTableName());
    }

    @Test
    public void testDescriptorPreservesSchemaDefaults() {
        AppendOnlyFileStoreTable table = table("file:/tmp/jni-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()).newDefaultValue("42"));
        TPaimonTableDesc desc = PaimonTableDescriptor.describe(table, table.schema(), "db", "t",
                Collections.emptyMap(), false);
        TableSchema schema = JsonSerdeUtil.fromJson(desc.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals(table.schema().options(), schema.options());
        Assertions.assertEquals(table.schema().fields(), schema.fields());
        Assertions.assertTrue(desc.isSetCatalogContext());
        Assertions.assertEquals("42", schema.fields().get(0).defaultValue());
    }

    @Test
    public void testDescriptorPreservesPinnedSchemaWithoutJavaSerialization() {
        AppendOnlyFileStoreTable table = table("s3://bucket/rust-writer-test",
                DataTypes.FIELD(0, "id", DataTypes.INT()));
        Map<String, String> storage = new HashMap<>();
        storage.put("AWS_ACCESS_KEY", "test-access");
        storage.put("AWS_SECRET_KEY", "test-secret");
        Map<String, String> writerOptions = new HashMap<>(table.schema().options());
        writerOptions.put("write.parquet-buffer-size", "8 mb");
        TPaimonTableDesc desc = PaimonTableDescriptor.describe(
                table, table.schema().copy(writerOptions), "db", "t", storage, false);
        TableSchema restored = JsonSerdeUtil.fromJson(desc.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals(7, restored.id());
        Assertions.assertEquals(table.schema().fields(), restored.fields());
        Assertions.assertEquals("8 mb", restored.options().get("write.parquet-buffer-size"));
        Assertions.assertFalse(table.options().containsKey("write.parquet-buffer-size"));
        Assertions.assertEquals("test-access", desc.getStorageOptions().get("s3.access-key"));
        Assertions.assertEquals("main", desc.getBranch());
        Assertions.assertEquals("db", desc.getDatabaseName());
        Assertions.assertEquals("t", desc.getTableName());
    }
}
