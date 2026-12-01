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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.TIcebergColumnStats;
import org.apache.doris.thrift.TIcebergCommitData;
import org.apache.doris.thrift.TIcebergTableSink;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.types.Types;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Exercises procedure planning, transaction handoff, sink metadata and the committed file spec together. */
public class IcebergRewriteOutputSpecTest {
    private static final Map<String, String> CATALOG_PROPERTIES =
            Collections.singletonMap("iceberg.catalog.type", "hadoop");
    private static final TableIdentifier TABLE_ID = TableIdentifier.of("db", "rewrite_spec");
    private static final IcebergTableHandle HANDLE = new IcebergTableHandle("db", "rewrite_spec");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "event_time", Types.TimestampType.withoutZone()));

    @Test
    public void historicalDaySpecReachesEveryGroupAndCommittedFile() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.builderFor(SCHEMA).identity("id").build());
            table.updateSpec().removeField("id").addField(Expressions.day("event_time")).commit();
            int daySpecId = table.spec().specId();
            append(table, "old1", "event_time_day=2026-11-01");
            table.updateSpec().removeField("event_time_day").addField(Expressions.month("event_time")).commit();
            int currentSpecId = table.spec().specId();
            int month = (2026 - 1970) * 12 + 10;
            append(table, "old2", "event_time_month=" + month);

            Rewrite rewrite = plan(table, Integer.toString(daySpecId));
            Assertions.assertEquals(2, rewrite.groups.size());
            Assertions.assertNotSame(rewrite.outerSession.getStatementScope(),
                    rewrite.groupSession.getStatementScope());
            for (ConnectorRewriteGroup group : rewrite.groups) {
                Assertions.assertEquals(1, group.getDataFilePaths().size());
                TIcebergTableSink sink = rewrite.sink(new Session(rewrite.transaction));
                Assertions.assertEquals(daySpecId, sink.getPartitionSpecId());
                PartitionSpec output = PartitionSpecParser.fromJson(table.schema(),
                        sink.getPartitionSpecsJson().get(daySpecId));
                Assertions.assertEquals("day", output.fields().get(0).transform().toString());
            }
            rewrite.registerSources();
            Set<Integer> expectedDays = new HashSet<>();
            for (String date : Arrays.asList("2026-11-01", "2026-11-02")) {
                int day = Math.toIntExact(LocalDate.parse(date).toEpochDay());
                expectedDays.add(day);
                rewrite.report(date, Collections.singletonList(date));
            }
            rewrite.transaction.commit();

            Table committed = catalog.loadTable(TABLE_ID);
            Assertions.assertEquals(currentSpecId, committed.spec().specId());
            Set<Integer> actualDays = new HashSet<>();
            for (DataFile file : files(committed)) {
                Assertions.assertEquals(daySpecId, file.specId());
                actualDays.add(file.partition().get(0, Integer.class));
            }
            Assertions.assertEquals(expectedDays, actualDays);
            Assertions.assertEquals(2, rewrite.transaction.getRewriteAddedDataFilesCount());
        }
    }

    @Test
    public void explicitZeroUsesTheHistoricalUnpartitionedSpec() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            table.updateSpec().addField("id").commit();
            int currentSpecId = table.spec().specId();
            append(table, "old", "id=1");

            Rewrite rewrite = plan(table, "0");
            TIcebergTableSink sink = rewrite.sink();
            Assertions.assertEquals(0, sink.getPartitionSpecId());
            Assertions.assertTrue(sink.getPartitionSpecsJson().containsKey(0));
            rewrite.registerSources();
            rewrite.report("unpartitioned", Collections.emptyList());
            rewrite.transaction.commit();

            Table committed = catalog.loadTable(TABLE_ID);
            Assertions.assertEquals(currentSpecId, committed.spec().specId());
            List<DataFile> files = files(committed);
            Assertions.assertEquals(1, files.size());
            Assertions.assertEquals(0, files.get(0).specId());
            Assertions.assertEquals(0, files.get(0).partition().size());
        }
    }

    @Test
    public void nonzeroUnpartitionedSpecIsExplicitOnTheSink() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.builderFor(SCHEMA).identity("id").build());
            table.updateSpec().removeField("id").commit();
            int unpartitionedId = table.spec().specId();
            Assertions.assertTrue(unpartitionedId > 0);
            table.updateSpec().addField(Expressions.day("event_time")).commit();
            append(table, "old", "event_time_day=2026-11-01");

            Rewrite rewrite = plan(table, Integer.toString(unpartitionedId));
            TIcebergTableSink sink = rewrite.sink();
            Assertions.assertEquals(unpartitionedId, sink.getPartitionSpecId());
            Assertions.assertTrue(sink.getPartitionSpecsJson().containsKey(unpartitionedId));
            rewrite.registerSources();
            rewrite.report("unpartitioned", Collections.emptyList());
            rewrite.transaction.commit();
            Assertions.assertEquals(unpartitionedId, files(catalog.loadTable(TABLE_ID)).get(0).specId());
        }
    }

    @Test
    public void omittedSpecStaysPinnedWhenTheDefaultChanges() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            table.updateSpec().addField("id").commit();
            int plannedSpecId = table.spec().specId();
            append(table, "old", "id=1");
            Rewrite rewrite = plan(table, null);
            table.updateSpec().removeField("id").commit();

            Assertions.assertNotEquals(plannedSpecId, table.spec().specId());
            Assertions.assertEquals(plannedSpecId, rewrite.sink().getPartitionSpecId());
            rewrite.registerSources();
            rewrite.report("id", Collections.singletonList("1"));
            rewrite.transaction.commit();
            Assertions.assertEquals(plannedSpecId, files(catalog.loadTable(TABLE_ID)).get(0).specId());
        }
    }

    @Test
    public void emptyRewriteSkipsWriterOnlyMetadata() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            table.updateProperties().set("write.format.default", "avro").commit();
            Assertions.assertTrue(plan(table, "0").groups.isEmpty());
            Assertions.assertTrue(plan(table, null).groups.isEmpty());
            Assertions.assertThrows(DorisConnectorException.class, () -> plan(table, "77"));
        }
    }

    @Test
    public void historicalStringSpecPreservesLiteralAndSqlNullUnderPruning() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            table.updateSchema().addColumn("p", Types.StringType.get()).commit();
            table.updateSpec().addField("p").commit();
            int stringSpec = table.spec().specId();
            table.updateSpec().removeField("p").commit();
            for (int i = 0; i < 4; i++) {
                append(table, "old" + i, null);
            }
            Rewrite rewrite = plan(table, Integer.toString(stringSpec));
            rewrite.sink();
            rewrite.registerSources();
            rewrite.report("literal", List.of("null"), List.of(false), null);
            rewrite.report("sqlnull", List.of("null"), List.of(true), null);
            int sourceId = table.schema().findField("p").fieldId();
            rewrite.report("literal-legacy", List.of("null"), null, counts(sourceId, 0L));
            rewrite.report("sqlnull-legacy", List.of("null"), null, counts(sourceId, 1L));
            rewrite.transaction.commit();
            Table committed = catalog.loadTable(TABLE_ID);
            Assertions.assertEquals(Set.of("s3://bucket/rewrite/data/new-literal.parquet",
                    "s3://bucket/rewrite/data/new-literal-legacy.parquet"),
                    matchingFiles(committed, Expressions.equal("p", "null")));
            Assertions.assertEquals(Set.of("s3://bucket/rewrite/data/new-sqlnull.parquet",
                    "s3://bucket/rewrite/data/new-sqlnull-legacy.parquet"),
                    matchingFiles(committed, Expressions.isNull("p")));
        }
    }

    @Test
    public void legacyFragmentRejectionCleansAllReplacementFilesAndKeepsSources() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            table.updateSchema().addColumn("p", Types.StringType.get()).commit();
            table.updateSpec().addField("p").commit();
            int stringSpec = table.spec().specId();
            table.updateSpec().removeField("p").commit();
            append(table, "new-source.parquet", null);
            append(table, "second-source.parquet", null);
            long originalSnapshot = table.currentSnapshot().snapshotId();
            Rewrite rewrite = plan(table, Integer.toString(stringSpec));
            Assertions.assertEquals(2, rewrite.groups.size());
            for (ConnectorRewriteGroup group : rewrite.groups) {
                Assertions.assertEquals(1, group.getDataFilePaths().size());
                rewrite.sink(new Session(rewrite.transaction));
            }
            rewrite.registerSources();
            String prefix = "s3://bucket/rewrite/data/new-";
            for (String name : List.of("first", "ambiguous", "last", "source", "unreported")) {
                try (PositionOutputStream out = table.io().newOutputFile(prefix + name + ".parquet").create()) {
                    out.write(1);
                }
            }
            rewrite.report("first", List.of("a"));
            rewrite.report("ambiguous", List.of("null"));
            rewrite.report("last", List.of("z"));
            // The in-memory FileIO throws on deleting this missing file. The decode error must win.
            rewrite.report("already-removed", List.of("a"));
            // Even a report overlapping a registered input is never an owned replacement to delete.
            rewrite.report("source", List.of("a"));
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    rewrite.transaction::commit);
            Assertions.assertTrue(failure.getMessage().contains("Ambiguous partition value"));
            for (String name : List.of("first", "ambiguous", "last")) {
                Assertions.assertThrows(NotFoundException.class, () -> table.io().newInputFile(prefix + name
                        + ".parquet").exists());
            }
            Assertions.assertTrue(table.io().newInputFile(prefix + "source.parquet").exists());
            Assertions.assertTrue(table.io().newInputFile(prefix + "unreported.parquet").exists());
            Assertions.assertEquals(originalSnapshot, catalog.loadTable(TABLE_ID).currentSnapshot().snapshotId());
        }
    }

    private static TIcebergColumnStats counts(int sourceId, long nulls) {
        TIcebergColumnStats stats = new TIcebergColumnStats();
        stats.setValueCounts(Map.of(sourceId, 1L));
        stats.setNullValueCounts(Map.of(sourceId, nulls));
        return stats;
    }

    private static Set<String> matchingFiles(Table table, Expression filter) throws Exception {
        Set<String> paths = new HashSet<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().filter(filter).planFiles()) {
            for (FileScanTask task : tasks) {
                paths.add(task.file().location());
            }
        }
        return paths;
    }

    @Test
    public void unknownSpecFailsOnAnEmptyTable() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> plan(table, "9999"));
            Assertions.assertTrue(failure.getMessage().contains("Unknown output partition spec ID: 9999"));
            Assertions.assertNull(table.currentSnapshot());
        }
    }

    @Test
    public void historicalSpecWithADroppedSourceFailsBeforeWriting() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.builderFor(SCHEMA).identity("id").build());
            table.updateSpec().removeField("id").commit();
            append(table, "old", null);
            table.updateSchema().deleteColumn("id").commit();
            Assertions.assertTrue(table.specs().containsKey(0));
            Assertions.assertThrows(DorisConnectorException.class, () -> plan(table, "0"));
        }
    }

    @Test
    public void schemaEvolutionAfterPlanningFailsBeforeReturningASink() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            append(table, "old", null);
            Rewrite rewrite = plan(table, null);
            table.updateSchema().addColumn("new_column", Types.IntegerType.get()).commit();
            Assertions.assertThrows(DorisConnectorException.class, rewrite::sink);
            Assertions.assertTrue(rewrite.transaction.getCommitDataList().isEmpty());
        }
    }

    @Test
    public void schemaEvolutionAfterWritingCleansTheStagedReplacement() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            append(table, "schema-source.parquet", null);
            long snapshotId = table.currentSnapshot().snapshotId();
            Rewrite rewrite = plan(table, null);
            rewrite.sink();
            rewrite.registerSources();
            String source = "s3://bucket/rewrite/data/schema-source.parquet";
            String output = "s3://bucket/rewrite/data/new-schema-output.parquet";
            for (String path : List.of(source, output)) {
                try (PositionOutputStream out = table.io().newOutputFile(path).create()) {
                    out.write(1);
                }
            }
            rewrite.report("schema-output", List.of());
            catalog.loadTable(TABLE_ID).updateSchema().addColumn("optional_column", Types.IntegerType.get()).commit();

            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    rewrite.transaction::commit);
            Assertions.assertTrue(failure.getMessage().contains("schema changed during write planning"));
            Assertions.assertThrows(NotFoundException.class, () -> table.io().newInputFile(output).exists());
            Assertions.assertTrue(table.io().newInputFile(source).exists());
            Assertions.assertEquals(snapshotId, catalog.loadTable(TABLE_ID).currentSnapshot().snapshotId());
        }
    }

    @Test
    public void sortEvolutionAfterPlanningFailsBeforeReturningASink() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = createTable(catalog, PartitionSpec.unpartitioned());
            table.replaceSortOrder().asc("id").commit();
            append(table, "old", null);
            Rewrite rewrite = plan(table, null);
            table.replaceSortOrder().desc("id").commit();

            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, rewrite::sink);
            Assertions.assertTrue(failure.getMessage().contains("sort order changed during rewrite planning"));
            Assertions.assertTrue(rewrite.transaction.getCommitDataList().isEmpty());
        }
    }

    private static InMemoryCatalog catalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table createTable(InMemoryCatalog catalog, PartitionSpec spec) {
        Map<String, String> properties = new HashMap<>();
        properties.put("format-version", "2");
        properties.put("write.data.path", "s3://bucket/rewrite/data");
        return catalog.createTable(TABLE_ID, SCHEMA, spec, properties);
    }

    private static void append(Table table, String name, String partitionPath) {
        DataFiles.Builder file = DataFiles.builder(table.spec()).withPath("s3://bucket/rewrite/data/" + name)
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withRecordCount(1);
        if (partitionPath != null) {
            file.withPartitionPath(partitionPath);
        }
        table.newAppend().appendFile(file.build()).commit();
    }

    private static List<DataFile> files(Table table) throws Exception {
        List<DataFile> result = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                result.add(task.file());
            }
        }
        return result;
    }

    private static Rewrite plan(Table table, String outputSpecId) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        RecordingConnectorContext context = new RecordingConnectorContext();
        Session outer = new Session(null);
        Map<String, String> options = new HashMap<>();
        options.put("rewrite-all", "true");
        options.put("max-file-group-size-bytes", "100");
        if (outputSpecId != null) {
            options.put("output-spec-id", outputSpecId);
        }
        List<ConnectorRewriteGroup> groups = new IcebergProcedureOps(CATALOG_PROPERTIES, ops, context)
                .planRewrite(outer, HANDLE, "rewrite_data_files", options, null, Collections.emptyList());
        IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(
                ops, IcebergCatalogProperties.of(CATALOG_PROPERTIES), context);
        IcebergConnectorTransaction transaction =
                (IcebergConnectorTransaction) metadata.beginTransaction(outer, HANDLE);
        return new Rewrite(groups, outer, new Session(transaction), transaction,
                new IcebergWritePlanProvider(IcebergCatalogProperties.of(CATALOG_PROPERTIES), ops, context));
    }

    private static final class Rewrite {
        private final List<ConnectorRewriteGroup> groups;
        private final Session outerSession;
        private final Session groupSession;
        private final IcebergConnectorTransaction transaction;
        private final IcebergWritePlanProvider provider;

        private Rewrite(List<ConnectorRewriteGroup> groups, Session outerSession, Session groupSession,
                IcebergConnectorTransaction transaction, IcebergWritePlanProvider provider) {
            this.groups = groups;
            this.outerSession = outerSession;
            this.groupSession = groupSession;
            this.transaction = transaction;
            this.provider = provider;
        }

        private TIcebergTableSink sink() {
            return sink(groupSession);
        }

        private TIcebergTableSink sink(Session session) {
            return provider.planWrite(session, new WriteHandle()).getDataSink().getIcebergTableSink();
        }

        private void registerSources() {
            Set<String> sources = new HashSet<>();
            groups.forEach(group -> sources.addAll(group.getDataFilePaths()));
            transaction.registerRewriteSourceFiles(sources);
        }

        private void report(String name, List<String> partitions) throws Exception {
            report(name, partitions, null, null);
        }

        private void report(String name, List<String> partitions, List<Boolean> nulls, TIcebergColumnStats stats)
                throws Exception {
            TIcebergCommitData data = new TIcebergCommitData();
            data.setFilePath("s3://bucket/rewrite/data/new-" + name + ".parquet");
            data.setFileContent(TFileContent.DATA);
            data.setRowCount(1);
            data.setFileSize(100);
            data.setPartitionValues(partitions);
            if (nulls != null) {
                data.setPartitionValuesIsNull(nulls);
            }
            if (stats != null) {
                data.setColumnStats(stats);
            }
            transaction.addCommitData(new TSerializer(new TBinaryProtocol.Factory()).serialize(data));
        }
    }

    private static final class WriteHandle implements ConnectorWriteHandle {
        @Override
        public ConnectorTableHandle getTableHandle() {
            return HANDLE;
        }

        @Override
        public List<ConnectorColumn> getColumns() {
            return Collections.emptyList();
        }

        @Override
        public boolean isOverwrite() {
            return false;
        }

        @Override
        public Map<String, String> getStaticPartitionSpec() {
            return Collections.emptyMap();
        }

        @Override
        public WriteOperation getWriteOperation() {
            return WriteOperation.REWRITE;
        }
    }

    private static final class Session implements ConnectorSession {
        private final ConnectorTransaction transaction;
        private final ConnectorStatementScope scope = new TestStatementScope();

        private Session(ConnectorTransaction transaction) {
            this.transaction = transaction;
        }

        @Override
        public String getQueryId() {
            return "rewrite-query";
        }

        @Override
        public String getUser() {
            return "test";
        }

        @Override
        public String getTimeZone() {
            return "UTC";
        }

        @Override
        public String getLocale() {
            return "en_US";
        }

        @Override
        public long getCatalogId() {
            return 1;
        }

        @Override
        public String getCatalogName() {
            return "test";
        }

        @Override
        public <T> T getProperty(String name, Class<T> type) {
            return null;
        }

        @Override
        public Map<String, String> getCatalogProperties() {
            return CATALOG_PROPERTIES;
        }

        @Override
        public ConnectorStatementScope getStatementScope() {
            return scope;
        }

        @Override
        public Optional<ConnectorTransaction> getCurrentTransaction() {
            return Optional.ofNullable(transaction);
        }

        @Override
        public long allocateTransactionId() {
            return 42;
        }
    }
}
