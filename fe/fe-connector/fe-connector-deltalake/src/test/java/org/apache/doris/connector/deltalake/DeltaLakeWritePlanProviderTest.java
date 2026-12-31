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

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorBrokerAddress;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.write.ConnectorRowChangeStyle;
import org.apache.doris.connector.spi.write.ConnectorWriteAssertion;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeTableSink;
import org.apache.doris.thrift.TDeltaLakeWriteMode;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TNetworkAddress;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampType;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TList;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.protocol.TType;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

class DeltaLakeWritePlanProviderTest {
    private static final Map<String, Object> LEGACY = Map.of("minReaderVersion", 1, "minWriterVersion", 2);
    private static final StructType SCHEMA = new StructType().add("ID", IntegerType.INTEGER, false)
            .add("P", StringType.STRING, true).add("payload", BinaryType.BINARY).add("at", TimestampType.TIMESTAMP);
    @TempDir
    Path warehouse;
    private Connector connector;
    private ConnectorMetadata metadata;
    private ConnectorTransaction transaction;
    private final TestingConnectorSession session = new TestingConnectorSession("a-b") {
        @Override
        public long allocateTransactionId() {
            return 42;
        }

        @Override
        public Optional<ConnectorTransaction> getCurrentTransaction() {
            return Optional.ofNullable(transaction);
        }
    };

    @BeforeEach
    void open() {
        connector = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext());
        metadata = connector.getMetadata(session);
        transaction = metadata.beginTransaction(session);
    }

    @AfterEach
    void close() throws Exception {
        transaction.close();
        metadata.close();
        connector.close();
    }

    private void version(long version, StructType schema, Map<String, Object> protocol,
            Map<String, String> properties) throws Exception {
        DeltaLakeTestTables.commit(warehouse.resolve("db/t"), version, "same-id", schema,
                List.of("P"), protocol, properties, null, null);
    }

    private record Request(ConnectorTableHandle table, List<ConnectorColumn> columns, String identity,
            Map<String, String> partitions, WriteOperation getWriteOperation, boolean overwrite,
            Optional<String> branch) implements ConnectorWriteHandle {
        @Override
        public ConnectorTableHandle getTableHandle() {
            return table;
        }

        @Override
        public List<ConnectorColumn> getColumns() {
            return columns;
        }

        @Override
        public String getBoundWriteMetadataIdentity() {
            return identity;
        }

        @Override
        public Map<String, String> getStaticPartitionSpec() {
            return partitions;
        }

        @Override
        public boolean isOverwrite() {
            return overwrite;
        }

        @Override
        public Optional<String> getBranchName() {
            return branch;
        }
    }

    private Request bind(Map<String, String> partitions) {
        ConnectorTableHandle handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
        ConnectorWritePlanProvider writes = connector.getWritePlanProvider(handle);
        return new Request(handle, writes.getWriteColumns(session, handle, Optional.empty()).orElseThrow(),
                writes.getWriteMetadataIdentity(session, handle), partitions, WriteOperation.INSERT, false,
                Optional.empty());
    }

    @ParameterizedTest
    @EnumSource(value = WriteOperation.class, names = {"UPDATE", "MERGE"})
    void changesRequireTheRightScanAndDistribution(WriteOperation operation) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        Request bound = bind(Map.of());
        var table = bound.table();
        var writes = connector.getWritePlanProvider(table);
        var update = new Request(table, bound.columns(), bound.identity(), Map.of(),
                operation, false, Optional.empty());
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, update));
        metadata.validateRowLevelDmlMode(session, table, operation);
        var partitioning = writes.getWritePartitioning(session, table);
        Assertions.assertNotNull(partitioning);
        Assertions.assertEquals(1, partitioning.getFields().size());
        var field = partitioning.getFields().get(0);
        Assertions.assertEquals("identity", field.getTransform());
        Assertions.assertEquals("P", field.getSourceColumnName());
        var columns = writes.getWriteColumns(session, table, Optional.empty()).orElseThrow();
        Assertions.assertNull(columns.get(0).getDefaultValueSql());
        Assertions.assertEquals(operation == WriteOperation.MERGE ? "NULL" : null,
                columns.get(1).getDefaultValueSql());
        connector.getScanPlanProvider(table).planScan(session, ConnectorScanRequest.builder(table,
                List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build());
        var delete = new Request(table, bound.columns(), bound.identity(), Map.of(),
                WriteOperation.DELETE, false, Optional.empty());
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, delete));
        var plan = writes.planWrite(session, update).getDataSink();
        var sink = plan.getDeltalakeTableSink();
        Assertions.assertEquals(TDeltaLakeWriteMode.MERGE_COW, sink.getWriteMode());
        Assertions.assertTrue(sink.isSetCowScanParams() && sink.isSetCowWriteSchema());
        Assertions.assertFalse(sink.isSetWriteSchema());
        Assertions.assertEquals(Map.of(), sink.getDeleteTargetFiles());
        var explain = new StringBuilder();
        writes.appendExplainInfo(explain, "", session, update);
        Assertions.assertTrue(explain.toString().contains("DELTA LAKE " + operation));
        Assertions.assertTrue(explain.toString().contains("rowMode=MERGE_COW"));
    }

    @Test
    void mergeUsesLogicalPartitionOrderAndLeavesUnpartitionedWritesRandom() throws Exception {
        for (var keys : List.of(List.of("P", "ID"), List.<String>of())) {
            String name = keys.isEmpty() ? "unpartitioned" : "partitioned";
            DeltaLakeTestTables.commit(warehouse.resolve("db/" + name), 0, name, SCHEMA, keys, LEGACY,
                    Map.of(), null, null);
            var table = metadata.getTableHandle(session, "db", name).orElseThrow();
            var spec = connector.getWritePlanProvider(table).getWritePartitioning(session, table);
            if (keys.isEmpty()) {
                Assertions.assertNull(spec);
            } else {
                Assertions.assertNotNull(spec);
                Assertions.assertEquals(keys, spec.getFields().stream().map(field -> field.getSourceColumnName())
                        .toList());
            }
        }
    }

    @Test
    void creationIdentityNormalizesLocationsAndIncludesEveryTargetCoordinate() {
        var writes = connector.getWritePlanProvider();
        var reference = new DeltaLakeTableReference("s3a://bucket/a//b/../table/", "registration", false);
        var receipt = new DeltaLakeCreatedTable("db", "t", reference, "uuid", "fingerprint", UUID.randomUUID());
        String identity = writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), receipt);
        var canonical = new DeltaLakeCreatedTable("db", "t",
                new DeltaLakeTableReference("s3://bucket/a/table", "registration", false), "uuid", "fingerprint", UUID.randomUUID());
        Assertions.assertEquals(identity, writes.getWriteMetadataIdentity(null, canonical));
        Assertions.assertTrue(identity.startsWith("uuid:0:fingerprint:"));
        var differentOwner = new DeltaLakeCreatedTable("db", "t", reference, "uuid", "fingerprint", UUID.randomUUID());
        Assertions.assertNotEquals(receipt.ownerToken(), differentOwner.ownerToken());
        Assertions.assertEquals(identity,
                writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), differentOwner));
        var missingOwner = Assertions.assertThrows(NullPointerException.class,
                () -> new DeltaLakeCreatedTable("db", "t", reference, "uuid", "fingerprint", null));
        Assertions.assertEquals("ownerToken", missingOwner.getMessage());
        for (var changed : List.of(
                new DeltaLakeCreatedTable("db", "t", reference, "replacement", "fingerprint", UUID.randomUUID()),
                new DeltaLakeCreatedTable("db", "t", reference, "uuid", "changed-fingerprint", UUID.randomUUID()),
                new DeltaLakeCreatedTable("db", "t",
                        new DeltaLakeTableReference("s3://bucket/elsewhere", "registration", false),
                        "uuid", "fingerprint", UUID.randomUUID()),
                new DeltaLakeCreatedTable("db", "t",
                        new DeltaLakeTableReference(reference.path, "replacement-registration", false),
                        "uuid", "fingerprint", UUID.randomUUID()),
                new DeltaLakeCreatedTable("db", "t",
                        new DeltaLakeTableReference(reference.path, "registration", true), "uuid", "fingerprint", UUID.randomUUID()))) {
            Assertions.assertNotEquals(identity, writes.getWriteMetadataIdentity(null, changed));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"snappy", "zstd", "gzip", "lz4", "none", "uncompressed"})
    void plansBlindAppendWithNativeColumnOrderAndStaticNull(String codec) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of("delta.parquet.compression.codec", codec, "delta.targetFileSize", "4096"));
        Request request = bind(Map.of("p", ""));
        ConnectorWritePlanProvider writes = connector.getWritePlanProvider();
        Assertions.assertEquals(Set.of(WriteOperation.INSERT, WriteOperation.OVERWRITE,
                WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE,
                WriteOperation.REWRITE),
                writes.supportedOperations());
        Assertions.assertEquals(ConnectorRowChangeStyle.POSITION_DELETE, writes.getRowChangeStyle());
        Assertions.assertTrue(writes.requiresParallelWrite() && writes.requiresPartitionHashWrite()
                && writes.requiresFullSchemaWriteOrder() && writes.requiresMaterializeStaticPartitionValues());
        Assertions.assertFalse(writes.supportsWriteBranch());
        Assertions.assertEquals(List.of("INT", "STRING", "VARBINARY", "TIMESTAMPTZ"),
                request.columns().stream().map(c -> c.getType().getTypeName()).toList());
        var data = writes.planWrite(session, request).getDataSink();
        Assertions.assertEquals(TDataSinkType.DELTALAKE_TABLE_SINK, data.getType());
        var sink = data.getDeltalakeTableSink();
        Map<String, TFileCompressType> expected = Map.of("snappy", TFileCompressType.SNAPPYBLOCK,
                "zstd", TFileCompressType.ZSTD, "gzip", TFileCompressType.GZ, "lz4", TFileCompressType.LZ4BLOCK,
                "none", TFileCompressType.PLAIN, "uncompressed", TFileCompressType.PLAIN);
        Assertions.assertEquals(expected.get(codec), sink.getCompressionType());
        Assertions.assertEquals(4096L, sink.getTargetFileSizeBytes());
        Assertions.assertEquals(TFileType.FILE_LOCAL, sink.getFileType());
        Assertions.assertEquals(sink.getOriginalOutputPath(), sink.getOutputPath());
        Assertions.assertEquals(List.of(1), sink.getPartitionColumnIndices());
        Assertions.assertEquals(List.of("P"), sink.getPartitionColumnLogicalNames());
        Assertions.assertEquals(Set.of("P"), sink.getStaticPartitionNullKeys());
        Assertions.assertTrue(sink.getStaticPartitionValues().isEmpty());
        Assertions.assertFalse(sink.isEnableVariantShredding());
        StringBuilder message = new StringBuilder();
        writes.appendExplainInfo(message, " ", session, request);
        Assertions.assertTrue(message.toString().contains("DELTA LAKE INSERT: db.t"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"true", "TrUe", "false"})
    void forwardsVariantShreddingProperty(String value) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of("DELTA.enablevariantshredding", value));
        var sink = connector.getWritePlanProvider().planWrite(session, bind(Map.of()))
                .getDataSink().getDeltalakeTableSink();
        Assertions.assertEquals(Boolean.parseBoolean(value), sink.isEnableVariantShredding());
    }

    @Test
    void thriftReplacesMalformedUtf8PartitionBytes() throws Exception {
        var memory = new TMemoryBuffer(64);
        var protocol = new TBinaryProtocol(memory);
        protocol.writeStructBegin(new TStruct("TDeltaLakeCommitData"));
        protocol.writeFieldBegin(new TField("partition_values", TType.LIST, (short) 5));
        protocol.writeListBegin(new TList(TType.STRING, 2));
        protocol.writeBinary(ByteBuffer.wrap(new byte[] {(byte) 0xFF}));
        protocol.writeString("�");
        protocol.writeListEnd();
        protocol.writeFieldEnd();
        protocol.writeFieldStop();
        protocol.writeStructEnd();
        var decoded = new TDeltaLakeCommitData();
        decoded.read(new TBinaryProtocol(memory));
        Assertions.assertEquals(List.of("�", "�"), decoded.getPartitionValues());
    }

    @ParameterizedTest
    @ValueSource(ints = {0xD800, 0xDC00, 0})
    void rejectsMalformedStaticStringPartitionsWithoutLeakingText(int surrogate) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        String malformed = surrogate == 0 ? new String(new char[] {(char) 0xDC00, (char) 0xD800})
                : Character.toString((char) surrogate);
        String value = "private-static-value-" + malformed;
        var writes = connector.getWritePlanProvider();
        var error = Assertions.assertThrows(DorisConnectorException.class,
                () -> writes.planWrite(session, bind(Map.of("p", value))));
        Assertions.assertTrue(error.getMessage().contains("UTF-8"));
        Assertions.assertTrue(error.getMessage().contains("P"));
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            Assertions.assertFalse(cause.toString().contains("private-static-value-"));
            for (char unit : malformed.toCharArray()) {
                Assertions.assertFalse(cause.toString().contains(Character.toString(unit)));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"😀", "中文", "�", ""})
    void preservesValidStaticStringPartitions(String value) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var sink = connector.getWritePlanProvider().planWrite(session, bind(Map.of("p", value)))
                .getDataSink().getDeltalakeTableSink();
        Assertions.assertEquals(value.isEmpty() ? Map.of() : Map.of("P", value), sink.getStaticPartitionValues());
        Assertions.assertEquals(value.isEmpty() ? Set.of("P") : Set.of(), sink.getStaticPartitionNullKeys());
    }

    @ParameterizedTest
    @CsvSource({"true,0x", "false,0x", "true,0xE4B8AD", "false,0xE4B8AD"})
    void decodesBinaryBeforeCheckingStaticPartitionNullability(boolean nullable, String hex) throws Exception {
        version(0, new StructType().add("ID", IntegerType.INTEGER).add("P", BinaryType.BINARY, nullable),
                LEGACY, Map.of());
        var writes = connector.getWritePlanProvider();
        if (!nullable && "0x".equals(hex)) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.planWrite(session, bind(Map.of("p", hex))));
            Assertions.assertTrue(failure.getMessage().contains("NULL static value"));
            return;
        }
        var sink = writes.planWrite(session, bind(Map.of("p", hex))).getDataSink().getDeltalakeTableSink();
        Assertions.assertEquals("0x".equals(hex) ? Set.of("P") : Set.of(), sink.getStaticPartitionNullKeys());
        Assertions.assertEquals("0x".equals(hex) ? Map.of() : Map.of("P", "中"), sink.getStaticPartitionValues());
    }

    @Test
    void defaultsAndStaticPartitionValidation() throws Exception {
        version(0, new StructType().add("ID", IntegerType.INTEGER).add("P", StringType.STRING, false),
                LEGACY, Map.of());
        var writes = connector.getWritePlanProvider();
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, bind(Map.of("P", ""))));
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, bind(Map.of("ID", "0"))));
        var sink = writes.planWrite(session, bind(Map.of("p", "x/y%"))).getDataSink().getDeltalakeTableSink();
        Assertions.assertEquals(Map.of("P", "x/y%"), sink.getStaticPartitionValues());
        Assertions.assertEquals(128L << 20, sink.getTargetFileSizeBytes());
        Assertions.assertEquals(TFileCompressType.SNAPPYBLOCK, sink.getCompressionType());
    }

    @Test
    void preservesBindingAcrossDataOnlyAppendBeforePlan() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        Request request = bind(Map.of("P", "x"));
        var writes = connector.getWritePlanProvider();
        // Only the AddFile changes; the bound schema and table UUID can safely be reused.
        Path nextVersion = warehouse.resolve("db/t/_delta_log/00000000000000000001.json");
        Files.writeString(nextVersion, "{\"add\":{\"path\":\"P=y/other.parquet\",\"partitionValues\":{\"P\":\"y\"},"
                + "\"size\":42,\"modificationTime\":1,\"dataChange\":true}}\n");
        Assertions.assertEquals(request.identity(), writes.getWriteMetadataIdentity(session, request.table()));
        var sink = writes.planWrite(session, request).getDataSink().getDeltalakeTableSink();
        Assertions.assertEquals(List.of("P"), sink.getPartitionColumnLogicalNames());
        Assertions.assertEquals(Map.of("P", "x"), sink.getStaticPartitionValues());
        var refreshed = (DeltaLakeTableHandle) metadata.getTableHandle(new TestingConnectorSession("after-append"),
                "db", "t").orElseThrow();
        Assertions.assertEquals(1, refreshed.getVersion());
    }

    @Test
    void sendsOriginalAndBackendPathsWithTheirStorageConfiguration() {
        String s3 = "s3a://bucket/db/t";
        String hdfs = "hdfs://nameservice/db/t";
        ConnectorStorageContext storage = new ConnectorStorageContext() {
            @Override
            public String normalizeStorageUri(String uri) {
                return uri.equals(s3) ? "s3://bucket/db/t" : uri;
            }
        };
        for (String location : List.of(s3, hdfs)) {
            var sink = new TDeltaLakeTableSink();
            boolean onS3 = location.equals(s3);
            Map<String, String> config = onS3 ? Map.of("AWS_REGION", "us-west-2")
                    : Map.of("dfs.nameservices", "nameservice");
            DeltaLakeWritePlanProvider.configureStorage(sink, location, storage, config);
            Assertions.assertEquals(location, sink.getOriginalOutputPath());
            Assertions.assertEquals(onS3 ? "s3://bucket/db/t" : hdfs, sink.getOutputPath());
            Assertions.assertEquals(onS3 ? TFileType.FILE_S3 : TFileType.FILE_HDFS, sink.getFileType());
            Assertions.assertEquals(config, sink.getHadoopConfig());
            Assertions.assertFalse(sink.isSetBrokerAddresses());
        }
    }

    @Test
    void usesResolvedBrokerAddressesAndRejectsAnEmptyBrokerPool() {
        String location = "hdfs://nameservice/db/t";
        class BrokerStorage implements ConnectorStorageContext {
            private List<ConnectorBrokerAddress> brokers = List.of(new ConnectorBrokerAddress("broker1", 8000),
                    new ConnectorBrokerAddress("broker2", 8001));

            @Override
            public String getBackendFileType(String uri, Map<String, String> vended) {
                Assertions.assertEquals(location, uri);
                Assertions.assertTrue(vended.isEmpty());
                return "FILE_BROKER";
            }

            @Override
            public List<ConnectorBrokerAddress> getBrokerAddresses() {
                return brokers;
            }
        }

        var storage = new BrokerStorage();
        var sink = new TDeltaLakeTableSink();
        var config = Map.of("dfs.nameservices", "nameservice");
        DeltaLakeWritePlanProvider.configureStorage(sink, location, storage, config);
        Assertions.assertEquals(TFileType.FILE_BROKER, sink.getFileType());
        Assertions.assertEquals(List.of(new TNetworkAddress("broker1", 8000), new TNetworkAddress("broker2", 8001)),
                sink.getBrokerAddresses());
        Assertions.assertEquals(location, sink.getOriginalOutputPath());
        Assertions.assertEquals(config, sink.getHadoopConfig());
        storage.brokers = List.of();
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeWritePlanProvider.configureStorage(
                new TDeltaLakeTableSink(), location, storage, config));
    }

    @ParameterizedTest
    @CsvSource({"schema,false", "schema,true", "protocol,false", "protocol,true"})
    void preservesBindingButRejectsConcurrentMetadataChange(String change, boolean readFirst) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        if (readFirst) {
            metadata.beginQuerySnapshot(session, metadata.getTableHandle(session, "db", "t").orElseThrow());
        }
        var request = bind(Map.of());
        var writes = connector.getWritePlanProvider();
        version(1, "schema".equals(change) ? SCHEMA.add("new_column", StringType.STRING) : SCHEMA,
                "protocol".equals(change) ? Map.of("minReaderVersion", 1, "minWriterVersion", 3) : LEGACY, Map.of());
        Assertions.assertEquals(request.identity(), writes.getWriteMetadataIdentity(session, request.table()));
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, request));
        var refreshed = (DeltaLakeTableHandle) metadata.getTableHandle(new TestingConnectorSession("after-change"),
                "db", "t").orElseThrow();
        Assertions.assertEquals(1, refreshed.getVersion());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void replacedTableInvalidatesCacheBeforeAndAfterBinding(boolean bound) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var cached = metadata.getTableHandle(session, "db", "t").orElseThrow();
        Request request = bound ? bind(Map.of()) : null;
        DeltaLakeTestTables.commit(warehouse.resolve("db/t"), 1, "replacement", SCHEMA,
                List.of("P"), LEGACY, Map.of(), null, null);
        var writes = connector.getWritePlanProvider();
        if (bound) {
            Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, request));
        } else {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.getWriteColumns(session, cached, Optional.empty()));
        }
        var refreshed = (DeltaLakeTableHandle) metadata.getTableHandle(new TestingConnectorSession("after-replace"),
                "db", "t").orElseThrow();
        Assertions.assertEquals("replacement", refreshed.getTableId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingWriteDirectoryInvalidatesCacheBeforeAndAfterBinding(boolean bound) throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var cached = metadata.getTableHandle(session, "db", "t").orElseThrow();
        Request request = bound ? bind(Map.of()) : null;
        // A plain read also fills the shared snapshot without checking write registration.
        metadata.beginQuerySnapshot(session, cached).orElseThrow();
        Path moved = warehouse.resolve("moved");
        Files.move(warehouse.resolve("db/t"), moved);
        try {
            var writes = connector.getWritePlanProvider();
            if (bound) {
                Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, request));
            } else {
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> writes.getWriteColumns(session, cached, Optional.empty()));
            }
        } finally {
            Files.move(moved, warehouse.resolve("db/t"));
        }
        version(1, SCHEMA, LEGACY, Map.of());
        var refreshed = (DeltaLakeTableHandle) metadata.getTableHandle(new TestingConnectorSession("after-move"),
                "db", "t").orElseThrow();
        Assertions.assertEquals(1, refreshed.getVersion());
    }

    @Test
    void readChosenSnapshotStillChecksWritePathAndInvalidatesCache() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var cached = (DeltaLakeTableHandle) metadata.getTableHandle(session, "db", "t").orElseThrow();
        metadata.beginQuerySnapshot(session, cached).orElseThrow();
        var wrongPath = new DeltaLakeTableHandle("db", "t",
                DeltaLakeTableReference.filesystem(warehouse.resolve("elsewhere").toString()),
                cached.snapshot(null, null));
        version(1, SCHEMA, LEGACY, Map.of());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> connector.getWritePlanProvider().getWriteColumns(session, wrongPath, Optional.empty()));
        Assertions.assertEquals(1, ((DeltaLakeTableHandle) metadata.getTableHandle(
                new TestingConnectorSession("after-path"), "db", "t").orElseThrow()).getVersion());
    }

    @Test
    void rowDeleteRequiresExplicitFileDistributionBeforeBinding() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var request = bind(Map.of());
        var delete = new Request(request.table(), request.columns(), request.identity(), Map.of(),
                WriteOperation.DELETE, false, Optional.empty());
        var writes = connector.getWritePlanProvider();
        for (var settings : List.of(session,
                new TestingConnectorSession("disabled", Map.of("enable_strict_consistency_dml", "false")))) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.planWrite(settings, delete));
            Assertions.assertTrue(failure.getMessage().contains("enable_strict_consistency_dml=true"),
                    failure::getMessage);
        }
    }

    @Test
    void rejectsBranchesSystemTablesAndUnboundDeletes() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var request = bind(Map.of());
        var writes = connector.getWritePlanProvider();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> writes.getWriteColumns(session, request.table(), Optional.of("branch")));
        var system = metadata.getSysTableHandle(session, request.table(), "detail").orElseThrow();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> writes.getWriteColumns(session, system, Optional.empty()));
        var delete = new Request(request.table(), request.columns(), request.identity(), Map.of(),
                WriteOperation.DELETE, false, Optional.empty());
        var strict = new TestingConnectorSession("strict", Map.of("enable_strict_consistency_dml", "true"));
        var failure = Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(strict, delete));
        Assertions.assertTrue(failure.getMessage().contains("DELETE target binding"), failure::getMessage);
        StringBuilder explain = new StringBuilder();
        writes.appendExplainInfo(explain, "", session, delete);
        Assertions.assertTrue(explain.toString().contains("DELTA LAKE DELETE"), explain::toString);
        Assertions.assertTrue(explain.toString().contains("rowMode=DELETE_COW"), explain::toString);
    }

    @ParameterizedTest
    @CsvSource({"true,static,false,WHOLE_TABLE", "true,dynamic,false,DYNAMIC_PARTITION",
            "true,dynamic,true,STATIC_PARTITION", "false,dynamic,false,WHOLE_TABLE"})
    void plansAndExplainsOverwriteScope(boolean partitioned, String mode, boolean explicit, String expected)
            throws Exception {
        List<String> partitionColumns = partitioned ? List.of("P", "ID") : List.of();
        DeltaLakeTestTables.commit(warehouse.resolve("db/t"), 0, "same-id", SCHEMA, partitionColumns, LEGACY,
                Map.of(), null, null);
        var request = bind(explicit ? Map.of("p", "") : Map.of());
        // Both the statement flag used by the physical sink and the explicit operation select OVERWRITE.
        var overwrite = new Request(request.table(), request.columns(), request.identity(), request.partitions(),
                explicit ? WriteOperation.INSERT : WriteOperation.OVERWRITE, explicit, Optional.empty());
        var writes = connector.getWritePlanProvider();
        var settings = new TestingConnectorSession("c-d", Map.of("deltalake_partition_overwrite_mode", mode)) {
            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.of(transaction);
            }
        };
        var sink = writes.planWrite(settings, overwrite).getDataSink().getDeltalakeTableSink();
        Assertions.assertEquals(explicit ? Set.of("P") : Set.of(), sink.getStaticPartitionNullKeys());
        var explain = new StringBuilder();
        writes.appendExplainInfo(explain, "", settings, overwrite);
        Assertions.assertTrue(explain.toString().contains("DELTA LAKE OVERWRITE " + expected), explain::toString);
    }

    @Test
    void allowsNullableStructExpressionsWhilePreservingPhysicalNotNullConstraints() throws Exception {
        var record = new StructType().add("required", IntegerType.INTEGER, false);
        version(0, SCHEMA.add("s", record).add("a", new ArrayType(record, false))
                .add("m", new MapType(StringType.STRING, record, false)), LEGACY, Map.of());
        var request = bind(Map.of());
        var columns = request.columns();
        Assertions.assertFalse(columns.get(0).isNullable());
        Assertions.assertTrue(columns.get(4).getType().isChildNullable(0));
        Assertions.assertTrue(columns.get(5).getType().getChildren().get(0).isChildNullable(0));
        Assertions.assertTrue(columns.get(6).getType().getChildren().get(1).isChildNullable(0));
        var sink = connector.getWritePlanProvider().planWrite(session, request).getDataSink().getDeltalakeTableSink();
        var fields = sink.getWriteSchema().getRootField().getFields();
        var structure = fields.get(4).getFieldPtr().getNestedField().getStructField();
        var element = fields.get(5).getFieldPtr().getNestedField().getArrayField().getItemField().getFieldPtr();
        var value = fields.get(6).getFieldPtr().getNestedField().getMapField().getValueField().getFieldPtr();
        Assertions.assertFalse(structure.getFields().get(0).getFieldPtr().isIsOptional());
        Assertions.assertFalse(element.isIsOptional());
        Assertions.assertFalse(element.getNestedField().getStructField().getFields().get(0).getFieldPtr()
                .isIsOptional());
        Assertions.assertFalse(value.isIsOptional());
        Assertions.assertFalse(value.getNestedField().getStructField().getFields().get(0).getFieldPtr()
                .isIsOptional());
    }

    @Test
    void rejectsInvalidPartitionOverwriteMode() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of());
        var request = bind(Map.of());
        var overwrite = new Request(request.table(), request.columns(), request.identity(), Map.of(),
                WriteOperation.INSERT, true, Optional.empty());
        var invalid = new TestingConnectorSession("c-d", Map.of("deltalake_partition_overwrite_mode", "all"));
        var error = Assertions.assertThrows(DorisConnectorException.class,
                () -> connector.getWritePlanProvider().planWrite(invalid, overwrite));
        Assertions.assertTrue(error.getMessage().contains("deltalake_partition_overwrite_mode"), error::getMessage);
    }

    @Test
    void appendOnlyRejectsOverwriteBeforeOpeningTheSinkAndAllowsAppend() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of("delta.appendOnly", "true"));
        var request = bind(Map.of());
        var overwrite = new Request(request.table(), request.columns(), request.identity(), Map.of(),
                WriteOperation.INSERT, true, Optional.empty());
        var writes = connector.getWritePlanProvider();
        var failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> writes.planWrite(session, overwrite));
        Assertions.assertTrue(failure.getMessage().contains("delta.appendOnly=true"));
        writes.planWrite(session, request);
        transaction.commit();
        Assertions.assertFalse(Files.exists(warehouse.resolve("db/t/_delta_log/00000000000000000001.json")));
    }

    @Test
    void checkWithoutGeneratedColumnsStillRequiresBindingOnEveryStatement() throws Exception {
        version(0, SCHEMA, Map.of("minReaderVersion", 1, "minWriterVersion", 3),
                Map.of("Delta.Constraints.Positive", "ID > 0"));
        Request bound = bind(Map.of());
        var writes = connector.getWritePlanProvider(bound.table());
        var rules = writes.getWriteRules(session, bound.table(), Optional.empty()).orElseThrow();
        Assertions.assertTrue(rules.getGeneratedColumns().isEmpty());
        Assertions.assertEquals(List.of(new ConnectorWriteAssertion("ID > 0", "Check constraint failed: Positive")),
                rules.getAssertions());
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, bound));
        rules.markBound();
        Assertions.assertDoesNotThrow(() -> writes.planWrite(session, bound));
        var other = new TestingConnectorSession("c-d");
        Assertions.assertFalse(writes.getWriteRules(other, bound.table(), Optional.empty()).orElseThrow().isBound());
    }

    @Test
    void unsupportedCheckDefersFailureUntilTheWriterNeedsNewRows() throws Exception {
        version(0, SCHEMA, Map.of("minReaderVersion", 1, "minWriterVersion", 3),
                Map.of("delta.constraints.p", "P LIKE 'a%'"));
        Request bound = bind(Map.of());
        var writes = connector.getWritePlanProvider(bound.table());
        var rules = writes.getWriteRules(session, bound.table(), Optional.empty()).orElseThrow();
        Assertions.assertTrue(rules.getGeneratedColumnNames().isEmpty());
        Assertions.assertThrows(DorisConnectorException.class, rules::getGeneratedColumns);
        Assertions.assertFalse(rules.isBound());
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, bound));
    }

    @Test
    void collectsLegacyAndTableChecksOnThePinnedVersion() throws Exception {
        FieldMetadata invariant = FieldMetadata.builder().putString("delta.invariants",
                "{\"expression\":{\"expression\":\"amount > 0\"}}").build();
        StructType schema = SCHEMA.add("amount", IntegerType.INTEGER, true, invariant);
        version(0, schema, Map.of("minReaderVersion", 1, "minWriterVersion", 3),
                Map.of("delta.constraints.positive_id", "ID > 0"));
        Request bound = bind(Map.of());
        var provider = connector.getWritePlanProvider(bound.table());
        var rules = provider.getWriteRules(session, bound.table(), Optional.empty()).orElseThrow();
        Assertions.assertEquals(List.of(
                new ConnectorWriteAssertion("ID > 0", "Check constraint failed: positive_id"),
                new ConnectorWriteAssertion("amount > 0",
                        "Check constraint failed: delta.invariants on column amount")),
                rules.getAssertions());
        Assertions.assertEquals(Map.of("P", "IF(LENGTH(`P`) = 0, NULL, `P`)"), rules.getInputProjections());
        Assertions.assertThrows(DorisConnectorException.class, () -> provider.planWrite(session, bound));
        rules.markBound();
        Assertions.assertDoesNotThrow(() -> provider.planWrite(session, bound));
    }

    @Test
    void generatedExpressionsRequireACompletedBindingForThisStatement() throws Exception {
        StructType schema = SCHEMA.add("extra", IntegerType.INTEGER, false,
                FieldMetadata.builder().putString("delta.generationExpression", "ID + 1").build());
        version(0, schema, Map.of("minReaderVersion", 1, "minWriterVersion", 4), Map.of());
        Request bound = bind(Map.of());
        var writes = connector.getWritePlanProvider(bound.table());
        Assertions.assertEquals("NULL", bound.columns().get(4).getDefaultValueSql());
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, bound));
        var rules = writes.getWriteRules(session, bound.table(), Optional.empty()).orElseThrow();
        Assertions.assertEquals(Map.of("extra", "ID + 1"), rules.getGeneratedColumns());
        Assertions.assertEquals(Map.of("P", "IF(LENGTH(`P`) = 0, NULL, `P`)"), rules.getInputProjections());
        Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, bound));
        rules.markBound();
        Assertions.assertDoesNotThrow(() -> writes.planWrite(session, bound));
        var other = new TestingConnectorSession("another-statement");
        Assertions.assertFalse(writes.getWriteRules(other, bound.table(), Optional.empty()).orElseThrow().isBound());
    }

    @Test
    void defaultValuesAreBoundOnlyForThePinnedWriteSchema() throws Exception {
        StructType schema = SCHEMA.add("extra", IntegerType.INTEGER, true,
                FieldMetadata.builder().putString("CURRENT_DEFAULT", "42").build());
        version(0, schema, Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                "writerFeatures", List.of("allowColumnDefaults")), Map.of());
        Request bound = bind(Map.of());
        Assertions.assertEquals("42", bound.columns().get(4).getDefaultValueSql());
        Assertions.assertNull(metadata.getTableSchema(session, bound.table()).getColumns().get(4).getDefaultValueSql());
        metadata.validateRowLevelDmlMode(session, bound.table(), WriteOperation.MERGE);
        var writes = connector.getWritePlanProvider(bound.table());
        var merge = writes.getWriteColumns(session, bound.table(), Optional.empty()).orElseThrow();
        Assertions.assertEquals("42", merge.get(4).getDefaultValueSql());
        Assertions.assertEquals("NULL", merge.get(1).getDefaultValueSql());
    }

    @Test
    void rejectsUnsafeLegacyAndExplicitWriterFeatures() throws Exception {
        FieldMetadata invariant = FieldMetadata.builder().putString("delta.invariants", "legacy").build();
        version(0, SCHEMA.add("constrained", IntegerType.INTEGER, true, invariant), LEGACY, Map.of());
        Assertions.assertThrows(DorisConnectorException.class, () -> bind(Map.of()));
        version(1, SCHEMA.add("extra", IntegerType.INTEGER, true,
                FieldMetadata.builder().putString("CURRENT_DEFAULT", "remote_udf()").build()),
                Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                        "writerFeatures", List.of("allowColumnDefaults")), Map.of());
        var fresh = new TestingConnectorSession("c-d");
        var handle = metadata.getTableHandle(null, "db", "t").orElseThrow();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> connector.getWritePlanProvider().getWriteColumns(fresh, handle, Optional.empty()));
    }

    @Test
    void rejectsInvalidFileProperties() throws Exception {
        version(0, SCHEMA, LEGACY, Map.of("delta.targetFileSize", "0"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> connector.getWritePlanProvider().planWrite(session, bind(Map.of())));
        version(1, SCHEMA, LEGACY, Map.of("delta.parquet.compression.codec", "unknown"));
        var fresh = new TestingConnectorSession("c-d");
        var handle = metadata.getTableHandle(null, "db", "t").orElseThrow();
        var writes = connector.getWritePlanProvider();
        Request request = new Request(handle, writes.getWriteColumns(fresh, handle, Optional.empty()).orElseThrow(),
                writes.getWriteMetadataIdentity(fresh, handle), Map.of(), WriteOperation.INSERT, false,
                Optional.empty());
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> writes.planWrite(fresh, request));
        Assertions.assertTrue(error.getMessage().contains("compression"));
    }

    @Test
    void glueSupportsWritesWithoutEagerCatalogAccess() throws Exception {
        Map<String, String> props = Map.of("deltalake.catalog.type", "glue", "glue.region", "us-west-2",
                "glue.access_key", "id", "glue.secret_key", "test", "glue.endpoint", "http://127.0.0.1:1");
        try (Connector remote = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                ConnectorMetadata md = remote.getMetadata(session);
                ConnectorTransaction tx = md.beginTransaction(session)) {
            Assertions.assertEquals(Set.of(WriteOperation.INSERT, WriteOperation.OVERWRITE,
                    WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE,
                    WriteOperation.REWRITE),
                    remote.getWritePlanProvider().supportedOperations());
            Assertions.assertNotNull(tx);
        }
    }
}
