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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import com.google.common.collect.Iterables;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Pins {@link IcebergConnectorMetadata#deleteUsingMetadata}: the whole-file {@code DELETE} fast path that
 * Spark / StarRocks / Trino use for whole-partition and whole-file predicates.
 *
 * <p>Mirrors the no-Mockito, real-{@link InMemoryCatalog} style of {@code IcebergConnectorTransactionTest}: the
 * delete is committed against a real iceberg table, but — unlike a row-level delete — it never reads a data
 * file, so the fixtures only need data-file metadata (path + record count), not real parquet files.</p>
 */
public class IcebergMetadataDeleteTest {

    private static final TableIdentifier TABLE_ID = TableIdentifier.of("db1", "t1");
    private static final ConnectorTableHandle HANDLE = new IcebergTableHandle("db1", "t1");
    private static final ConnectorSession SESSION = new FakeSession("UTC");

    @Test
    public void metadataDeleteRejectsUnknownEvenWithoutAColumnPredicate() {
        InMemoryCatalog catalog = freshCatalog();
        Schema schema = new Schema(Types.NestedField.optional(1, "u", Types.UnknownType.get()));
        catalog.createTable(TABLE_ID, schema, PartitionSpec.unpartitioned(), props("format-version", "3"));
        org.apache.doris.connector.spi.DorisConnectorException error = Assertions.assertThrows(
                org.apache.doris.connector.spi.DorisConnectorException.class,
                () -> metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), null, () -> false));
        Assertions.assertTrue(error.getMessage().contains("unknown type columns"));
        Assertions.assertNull(reload(catalog).currentSnapshot());
    }

    @Test
    public void wholePartitionDeleteDropsMatchingFilesOnly() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("region").build();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "2"));
        table.newAppend()
                .appendFile(partitionedDataFile(spec, "s3://b/db1/t1/region=us/a.parquet", 10L, "region=us"))
                .appendFile(partitionedDataFile(spec, "s3://b/db1/t1/region=us/b.parquet", 10L, "region=us"))
                .appendFile(partitionedDataFile(spec, "s3://b/db1/t1/region=eu/c.parquet", 20L, "region=eu"))
                .commit();

        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("region", ConnectorType.of("STRING")), ConnectorLiteral.ofString("us"))),
                null, () -> false);

        Assertions.assertEquals(OptionalLong.of(20L), deleted,
                "the two region=us files (10 records each) are the deleted rows");
        Assertions.assertEquals(Collections.singletonList("s3://b/db1/t1/region=eu/c.parquet"),
                dataFilePaths(reload(catalog)),
                "a whole-partition delete removes only the matching data files");
        Assertions.assertEquals(0, liveDeleteFileCount(reload(catalog)),
                "a metadata delete writes no delete files (no position deletes, no deletion vectors)");
    }

    @Test
    public void unfilteredDeleteRemovesEveryFile() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L))
                .appendFile(dataFile(spec, "s3://b/db1/t1/b.parquet", 5L))
                .commit();

        // The engine passes no predicate for "DELETE FROM t": every row of the table is deleted.
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), null, () -> false);

        Assertions.assertEquals(OptionalLong.of(15L), deleted);
        Assertions.assertTrue(dataFilePaths(reload(catalog)).isEmpty(),
                "an unfiltered metadata delete drops every file");
    }

    @Test
    public void partialMatchFallsBackWithoutCommitting() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "2"));
        // No column metrics on the file: nothing proves that ALL of its rows satisfy `id > 5`.
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
        long snapshotBefore = table.currentSnapshot().snapshotId();

        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.GT,
                        new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofLong(5L))),
                null, () -> false);

        Assertions.assertFalse(deleted.isPresent(),
                "a candidate file that is only partially matched must fall back to the row-level delete");
        Assertions.assertEquals(snapshotBefore, reload(catalog).currentSnapshot().snapshotId(),
                "the fallback must not commit anything");
    }

    @Test
    public void unpushablePredicateFallsBack() {
        InMemoryCatalog catalog = freshCatalog();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, PartitionSpec.unpartitioned(),
                props("format-version", "2"));
        table.newAppend().appendFile(dataFile(PartitionSpec.unpartitioned(), "s3://b/db1/t1/a.parquet", 10L))
                .commit();
        long snapshotBefore = table.currentSnapshot().snapshotId();

        // A column the table does not have: the strict matrix cannot lower it, and dropping it would delete
        // every row of every file.
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("no_such_column", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(1L))),
                null, () -> false);

        Assertions.assertFalse(deleted.isPresent(), "an unliftable predicate must not be treated as always-true");
        Assertions.assertEquals(snapshotBefore, reload(catalog).currentSnapshot().snapshotId());
    }

    @Test
    public void existingDeleteFilesFallBackToTheRowLevelPath() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("region").build();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "3"));
        DataFile dataFile = partitionedDataFile(spec, "s3://b/db1/t1/region=us/a.parquet", 10L, "region=us");
        table.newAppend().appendFile(dataFile).commit();
        // Three of the ten rows are already deleted by a deletion vector for that data file.
        table.newRowDelta().addDeletes(deletionVector(spec, "s3://b/db1/t1/dv.puffin", dataFile, 3L)).commit();
        Assertions.assertEquals(1, attachedDeleteFileCount(table, dataFile.path().toString()),
                "the deletion vector must be attached to its data file");
        long snapshotBefore = table.currentSnapshot().snapshotId();

        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("region", ConnectorType.of("STRING")), ConnectorLiteral.ofString("us"))),
                null, () -> false);

        Assertions.assertFalse(deleted.isPresent(),
                "the affected-row count cannot be derived exactly once the file is hidden by a delete file");
        Assertions.assertEquals(snapshotBefore, reload(catalog).currentSnapshot().snapshotId(),
                "the fallback must not commit");
        Assertions.assertEquals(Collections.singletonList(dataFile.path().toString()),
                dataFilePaths(reload(catalog)));
        Assertions.assertEquals(1, attachedDeleteFileCount(reload(catalog), dataFile.path().toString()));
    }

    @Test
    public void cancelledDeleteDoesNotCommit() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L))
                .appendFile(dataFile(spec, "s3://b/db1/t1/b.parquet", 5L))
                .commit();
        long snapshotBefore = table.currentSnapshot().snapshotId();

        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(
                SESSION, HANDLE, Optional.empty(), null, () -> true);

        Assertions.assertFalse(deleted.isPresent(), "a cancelled delete must not commit");
        Assertions.assertEquals(snapshotBefore, reload(catalog).currentSnapshot().snapshotId());
        Assertions.assertEquals(2, dataFilePaths(reload(catalog)).size());
    }

    @Test
    public void v1WholeFileDeleteAndPartialMatchBoundary() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "1"));
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
        long snapshotBefore = table.currentSnapshot().snapshotId();
        Assertions.assertDoesNotThrow(() -> metadata(catalog).validateRowLevelDmlMode(
                SESSION, HANDLE, WriteOperation.DELETE));

        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(
                SESSION, HANDLE, Optional.empty(), null, () -> false);

        Assertions.assertEquals(OptionalLong.of(10L), deleted);
        Assertions.assertTrue(dataFilePaths(reload(catalog)).isEmpty());
        Assertions.assertNotEquals(snapshotBefore, reload(catalog).currentSnapshot().snapshotId());
    }

    @Test
    public void v1ConcurrentSnapshotAfterDeletePreflightReportsRetry() {
        for (String version : List.of("1", "2")) {
            InMemoryCatalog catalog = freshCatalog();
            PartitionSpec spec = PartitionSpec.unpartitioned();
            Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", version));
            table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
            AtomicInteger checks = new AtomicInteger();
            // The fourth poll is after the delete snapshot is staged, immediately before the remote commit.
            java.util.function.BooleanSupplier concurrentAppend = () -> {
                if (checks.incrementAndGet() == 4) {
                    reload(catalog).newAppend()
                            .appendFile(dataFile(spec, "s3://b/db1/t1/b.parquet", 5L)).commit();
                }
                return false;
            };
            if ("1".equals(version)) {
                org.apache.doris.connector.spi.DorisConnectorException error = Assertions.assertThrows(
                        org.apache.doris.connector.spi.DorisConnectorException.class,
                        () -> metadata(catalog).deleteUsingMetadata(
                                SESSION, HANDLE, Optional.empty(), null, concurrentAppend));
                Assertions.assertTrue(error.getMessage().contains("retry the statement"), error.getMessage());
            } else {
                Assertions.assertFalse(metadata(catalog).deleteUsingMetadata(
                        SESSION, HANDLE, Optional.empty(), null, concurrentAppend).isPresent());
            }
            Assertions.assertEquals(4, checks.get());
            Assertions.assertEquals(List.of("s3://b/db1/t1/a.parquet", "s3://b/db1/t1/b.parquet"),
                    dataFilePaths(reload(catalog)));
        }
    }

    @Test
    public void v1ConcurrentSnapshotBeforeRefreshReportsRetry() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "1"));
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
        AtomicInteger checks = new AtomicInteger();
        // The second poll follows the initial whole-file proof and precedes the fresh metadata load.
        java.util.function.BooleanSupplier concurrentAppend = () -> {
            if (checks.incrementAndGet() == 2) {
                reload(catalog).newAppend()
                        .appendFile(dataFile(spec, "s3://b/db1/t1/b.parquet", 5L)).commit();
            }
            return false;
        };
        org.apache.doris.connector.spi.DorisConnectorException error = Assertions.assertThrows(
                org.apache.doris.connector.spi.DorisConnectorException.class,
                () -> metadata(catalog).deleteUsingMetadata(
                        SESSION, HANDLE, Optional.empty(), null, concurrentAppend));
        Assertions.assertTrue(error.getMessage().contains("retry the statement"), error.getMessage());
        Assertions.assertEquals(2, checks.get());
        Assertions.assertEquals(List.of("s3://b/db1/t1/a.parquet", "s3://b/db1/t1/b.parquet"),
                dataFilePaths(reload(catalog)));
    }

    @Test
    public void v1MetadataChangeAfterStagingIsCleanable() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "1"));
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
        long baseSnapshot = table.currentSnapshot().snapshotId();
        String boundIdentity = IcebergWritePlanProvider.writeMetadataIdentity(table);
        AtomicInteger checks = new AtomicInteger();
        java.util.function.BooleanSupplier changeMode = () -> {
            if (checks.incrementAndGet() == 4) {
                reload(catalog).updateProperties().set(TableProperties.UPDATE_MODE, "merge-on-read").commit();
            }
            return false;
        };

        org.apache.doris.connector.spi.DorisConnectorException error = Assertions.assertThrows(
                org.apache.doris.connector.spi.DorisConnectorException.class,
                () -> metadata(catalog).deleteUsingMetadata(
                        SESSION, HANDLE, Optional.empty(), boundIdentity, changeMode));
        Assertions.assertInstanceOf(org.apache.iceberg.exceptions.CleanableFailure.class, error);
        Assertions.assertTrue(error.getMessage().contains("retry the statement"), error.getMessage());
        Assertions.assertEquals(4, checks.get());
        Assertions.assertEquals(baseSnapshot, reload(catalog).currentSnapshot().snapshotId());
        Assertions.assertEquals(List.of("s3://b/db1/t1/a.parquet"), dataFilePaths(reload(catalog)));
    }

    @ParameterizedTest
    @CsvSource({"1", "2", "3"})
    public void v1RestRefreshFailureAfterStagingIsCleanable(int failAt) {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "1"));
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        String boundIdentity = IcebergWritePlanProvider.writeMetadataIdentity(table);
        TableOperations delegate = ((HasTableOperations) table).operations();
        String metadataFileLocation = delegate.current().metadataFileLocation();
        AtomicInteger polls = new AtomicInteger();
        AtomicInteger refreshes = new AtomicInteger();
        FileIO originalIo = delegate.io();
        FileIO failingIo = (FileIO) Proxy.newProxyInstance(FileIO.class.getClassLoader(),
                new Class<?>[] {FileIO.class}, (proxy, method, arguments) -> {
                    if (failAt == 3 && polls.get() >= 4 && method.getName().equals("newInputFile")
                            && metadataFileLocation.equals(arguments[0])) {
                        throw new NotFoundException("Metadata file expired");
                    }
                    try {
                        return method.invoke(originalIo, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
        TableOperations failingRefresh = (TableOperations) Proxy.newProxyInstance(
                TableOperations.class.getClassLoader(), new Class<?>[] {TableOperations.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("io")) {
                        return failingIo;
                    }
                    if (method.getName().equals("refresh") && polls.get() >= 4
                            && refreshes.incrementAndGet() == failAt) {
                        throw new IllegalStateException("Table UUID does not match");
                    }
                    try {
                        return method.invoke(delegate, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = new BaseTable(failingRefresh, "v1_refresh");
        IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "rest")),
                new RecordingConnectorContext());
        // The fourth poll is after manifests are staged and before the SDK's precommit refreshes.
        org.apache.doris.connector.spi.DorisConnectorException error = Assertions.assertThrows(
                org.apache.doris.connector.spi.DorisConnectorException.class,
                () -> metadata.deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), boundIdentity,
                        () -> {
                            polls.incrementAndGet();
                            return false;
                        }));
        Assertions.assertInstanceOf(org.apache.iceberg.exceptions.CleanableFailure.class, error);
        Class<?> expectedCause = failAt == 3 ? NotFoundException.class : IllegalStateException.class;
        Assertions.assertInstanceOf(expectedCause, error.getCause());
        Assertions.assertTrue(error.getMessage().contains("retry the statement"), error.getMessage());
        Assertions.assertEquals(failAt == 3 ? 2 : failAt, refreshes.get());
        Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
        Assertions.assertEquals(List.of("s3://b/db1/t1/a.parquet"), dataFilePaths(reload(catalog)));
    }

    @Test
    public void v1PartialFileDeleteReportsUnsupportedPredicateWithoutCommit() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "1"));
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/a.parquet", 10L)).commit();
        long snapshotBefore = table.currentSnapshot().snapshotId();

        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.GT,
                        new ConnectorColumnRef("id", ConnectorType.of("INT")),
                        ConnectorLiteral.ofLong(5L))), null, () -> false);

        Assertions.assertFalse(deleted.isPresent());
        Assertions.assertEquals(snapshotBefore, reload(catalog).currentSnapshot().snapshotId());
    }

    @ParameterizedTest
    @CsvSource({"LT,false", "LE,false", "LT,true"})
    public void v1RangeDeleteRespectsNullIdentityPartition(ConnectorComparison.Operator op, boolean includeNull)
            throws IOException {
        try (InMemoryCatalog catalog = freshCatalog()) {
            Schema schema = new Schema(Types.NestedField.optional(1, "p", Types.IntegerType.get()));
            PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
            Table table = catalog.createTable(TABLE_ID, schema, spec, props("format-version", "1"));
            String nullPath = "memory:///data/null.parquet";
            DataFile nullFile = DataFiles.builder(spec).withPath(nullPath).withFileSizeInBytes(1024)
                    .withPartition(new PartitionData(spec.partitionType())).withRecordCount(2)
                    .withFormat(FileFormat.PARQUET).build();
            // A shared manifest forces Iceberg to evaluate the predicate against the NULL partition too.
            table.newAppend().appendFile(nullFile)
                    .appendFile(partitionedDataFile(spec, "memory:///data/one.parquet", 1L, "p=1")).commit();
            Assertions.assertEquals(1, table.currentSnapshot().dataManifests(table.io()).size());
            ConnectorColumnRef column = new ConnectorColumnRef("p", ConnectorType.of("INT"));
            ConnectorExpression predicate = new ConnectorComparison(op, column, ConnectorLiteral.ofInt(2));
            if (includeNull) {
                predicate = new ConnectorOr(List.of(predicate, new ConnectorIsNull(column, false)));
            }
            OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(predicate),
                    null, () -> false);
            Assertions.assertEquals(OptionalLong.of(includeNull ? 3L : 1L), deleted);
            Assertions.assertEquals(includeNull ? List.of() : List.of(nullPath), dataFilePaths(reload(catalog)));
        }
    }

    @Test
    public void v1NumericTruncateCannotProveWholeFileAtSignedMinimum() {
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).truncate("id", 10).build();
        Table table = catalog.createTable(TABLE_ID, SCHEMA, spec, props("format-version", "1"));
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Transforms.<Integer>truncate(10).bind(Types.IntegerType.get())
                .apply(Integer.MIN_VALUE));
        DataFile file = DataFiles.builder(spec).withPath("s3://b/db1/t1/min.parquet")
                .withPartition(partition).withFileSizeInBytes(1024).withRecordCount(1)
                .withFormat(FileFormat.PARQUET).build();
        table.newAppend().appendFile(file).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        // The strict projection may select the signed-minimum partition for an impossible positive predicate.
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.GE,
                        new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(0))),
                null, () -> false);
        Assertions.assertFalse(deleted.isPresent());
        Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
    }

    @Test
    public void v1PreEpochDayCannotProveWholeFile() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.builderFor(schema).day("ts").build();
        Table table = catalog.createTable(TABLE_ID, schema, spec, props("format-version", "1"));
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Transforms.<Long>day().bind(Types.TimestampType.withoutZone())
                .apply(-129600000000L));
        DataFile file = DataFiles.builder(spec).withPath("s3://b/db1/t1/pre-epoch.parquet")
                .withPartition(partition).withFileSizeInBytes(1024).withRecordCount(2)
                .withFormat(FileFormat.PARQUET).build();
        table.newAppend().appendFile(file).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        // A pre-epoch day transform can place rows on both sides of a midnight predicate in one file.
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.LT,
                        new ConnectorColumnRef("ts", ConnectorType.of("DATETIMEV2", 0, 6)),
                        ConnectorLiteral.ofDatetime(LocalDateTime.of(1969, 12, 31, 0, 0)))),
                null, () -> false);
        Assertions.assertFalse(deleted.isPresent());
        Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
    }

    @Test
    public void v1LocalTimestampBoundsDoNotProveOrcRowsAcrossDstGap() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, schema, spec, props("format-version", "1"));
        long skippedLocalTime = LocalDateTime.of(2024, 3, 10, 2, 30).toEpochSecond(java.time.ZoneOffset.UTC)
                * 1_000_000L;
        Map<Integer, ByteBuffer> bounds = Map.of(2,
                Conversions.toByteBuffer(Types.TimestampType.withoutZone(), skippedLocalTime));
        DataFile file = DataFiles.builder(spec).withPath("s3://b/db1/t1/dst.orc")
                .withFileSizeInBytes(1024).withRecordCount(1).withFormat(FileFormat.ORC)
                .withMetrics(new Metrics(1L, null, Map.of(2, 1L), Map.of(2, 0L), null, bounds, bounds)).build();
        table.newAppend().appendFile(file).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        // ORC interprets local timestamps in the session zone, where this wall-clock hour never existed.
        ConnectorColumnRef ts = new ConnectorColumnRef("ts", ConnectorType.of("DATETIMEV2", 0, 6));
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(new FakeSession("America/New_York"),
                HANDLE, Optional.of(new ConnectorAnd(List.of(
                        new ConnectorComparison(ConnectorComparison.Operator.GE, ts,
                                ConnectorLiteral.ofDatetime(LocalDateTime.of(2024, 3, 10, 2, 0))),
                        new ConnectorComparison(ConnectorComparison.Operator.LT, ts,
                                ConnectorLiteral.ofDatetime(LocalDateTime.of(2024, 3, 10, 3, 0)))))),
                null, () -> false);
        Assertions.assertFalse(deleted.isPresent());
        Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
    }

    @ParameterizedTest
    @CsvSource({"DATEV2", "DATETIMEV2", "TIMESTAMPTZ"})
    public void v1TemporalBoundsCannotProveRowsOutsideDorisRange(String typeName) {
        boolean date = "DATEV2".equals(typeName);
        Type type = date ? Types.DateType.get() : "TIMESTAMPTZ".equals(typeName)
                ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone();
        Schema schema = new Schema(Types.NestedField.optional(1, "d", type));
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, schema, spec, props("format-version", "1"));
        // Physical values 2020-01-01 and 10000-01-01 have zero nulls, but Doris reads the latter as NULL.
        ByteBuffer lower = date ? Conversions.toByteBuffer(type, 18262)
                : Conversions.toByteBuffer(type, 1577836800000000L);
        ByteBuffer upper = date ? Conversions.toByteBuffer(type, 2932897)
                : Conversions.toByteBuffer(type, 253402300800000000L);
        DataFile file = DataFiles.builder(spec).withPath("s3://b/db1/t1/dates.parquet")
                .withFileSizeInBytes(1024).withRecordCount(2).withFormat(FileFormat.PARQUET)
                .withMetrics(new Metrics(2L, null, Map.of(1, 2L), Map.of(1, 0L), null,
                        Map.of(1, lower), Map.of(1, upper))).build();
        table.newAppend().appendFile(file).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        ConnectorType columnType = date ? ConnectorType.of(typeName) : ConnectorType.of(typeName, 0, 6);
        ConnectorLiteral cutoff = date ? ConnectorLiteral.ofDate(LocalDate.of(2000, 1, 1))
                : new ConnectorLiteral(columnType, LocalDateTime.of(2000, 1, 1, 0, 0));
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                new ConnectorComparison(ConnectorComparison.Operator.GE,
                        new ConnectorColumnRef("d", columnType), cutoff)), null, () -> false);
        Assertions.assertFalse(deleted.isPresent());
        Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
    }

    @Test
    public void v1RequiredDateIsNotNullCannotBeFoldedBeforeCheckingTheColumn() {
        Schema schema = new Schema(Types.NestedField.required(1, "d", Types.DateType.get()));
        InMemoryCatalog catalog = freshCatalog();
        PartitionSpec spec = PartitionSpec.unpartitioned();
        Table table = catalog.createTable(TABLE_ID, schema, spec, props("format-version", "1"));
        ConnectorColumnRef d = new ConnectorColumnRef("d", ConnectorType.of("DATEV2"));
        ConnectorNot predicate = new ConnectorNot(new ConnectorIsNull(d, false));
        Assertions.assertEquals(OptionalLong.of(0L), metadata(catalog).deleteUsingMetadata(
                SESSION, HANDLE, Optional.of(predicate), null, () -> false));
        table.newAppend().appendFile(dataFile(spec, "s3://b/db1/t1/required.parquet", 2L)).commit();
        long snapshot = table.currentSnapshot().snapshotId();
        OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE,
                Optional.of(predicate), null, () -> false);
        Assertions.assertFalse(deleted.isPresent());
        Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
        Assertions.assertEquals(OptionalLong.of(2L), metadata(catalog).deleteUsingMetadata(
                SESSION, HANDLE, Optional.empty(), null, () -> false));
    }

    @Test
    public void v1NullableMetricsRequireExplicitNullCount() {
        Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "b", Types.IntegerType.get()));
        for (boolean knownZeroNulls : List.of(false, true)) {
            InMemoryCatalog catalog = freshCatalog();
            PartitionSpec spec = PartitionSpec.unpartitioned();
            Table table = catalog.createTable(TABLE_ID, schema, spec, props("format-version", "1"));
            Map<Integer, Long> nullCounts = knownZeroNulls ? Map.of(1, 0L, 2, 0L) : Map.of(2, 0L);
            Map<Integer, ByteBuffer> bounds = Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 7));
            DataFile file = DataFiles.builder(spec).withPath("s3://b/db1/t1/nullable.parquet")
                    .withFileSizeInBytes(1024).withRecordCount(2).withFormat(FileFormat.PARQUET)
                    .withMetrics(new Metrics(2L, null, Map.of(1, 2L, 2, 2L), nullCounts, null, bounds, bounds))
                    .build();
            table.newAppend().appendFile(file).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            // An absent count for optional id leaves room for hidden NULL rows despite matching value bounds.
            OptionalLong deleted = metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.of(
                    new ConnectorComparison(ConnectorComparison.Operator.EQ,
                            new ConnectorColumnRef("id", ConnectorType.of("INT")), ConnectorLiteral.ofInt(7))),
                    null, () -> false);
            if (knownZeroNulls) {
                Assertions.assertEquals(OptionalLong.of(2L), deleted);
                Assertions.assertTrue(dataFilePaths(reload(catalog)).isEmpty());
            } else {
                Assertions.assertFalse(deleted.isPresent());
                Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
            }
        }
    }

    @Test
    public void emptyV1DeleteHonorsCancellationAfterValidation() {
        InMemoryCatalog catalog = freshCatalog();
        catalog.createTable(TABLE_ID, SCHEMA, PartitionSpec.unpartitioned(), props("format-version", "1"));
        Assertions.assertEquals(OptionalLong.of(0L), metadata(catalog).deleteUsingMetadata(
                SESSION, HANDLE, Optional.empty(), null, () -> false));

        AtomicInteger checks = new AtomicInteger();
        Assertions.assertFalse(metadata(catalog).deleteUsingMetadata(SESSION, HANDLE, Optional.empty(),
                null, () -> checks.incrementAndGet() >= 2).isPresent());
        Assertions.assertEquals(2, checks.get());
        Assertions.assertNull(reload(catalog).currentSnapshot());
    }

    @ParameterizedTest
    @CsvSource({"hadoop,1", "hadoop,2", "hms,1"})
    public void onlyHadoopV1RejectsWholeFileDelete(String flavor, String version) throws IOException {
        try (InMemoryCatalog catalog = freshCatalog()) {
            PartitionSpec spec = PartitionSpec.unpartitioned();
            Table table = catalog.createTable(TABLE_ID, SCHEMA, spec,
                    props("format-version", version, TableProperties.DELETE_MODE, "merge-on-read"));
            table.newAppend().appendFile(dataFile(spec, "memory:///data.parquet", 2L)).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops,
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", flavor)),
                    new RecordingConnectorContext());

            if ("hadoop".equals(flavor) && "1".equals(version)) {
                org.apache.doris.connector.spi.DorisConnectorException admission = Assertions.assertThrows(
                        org.apache.doris.connector.spi.DorisConnectorException.class,
                        () -> metadata.validateRowLevelDmlMode(SESSION, HANDLE, WriteOperation.DELETE));
                Assertions.assertTrue(admission.getMessage().contains("Hadoop catalog"), admission.getMessage());
                org.apache.doris.connector.spi.DorisConnectorException execution = Assertions.assertThrows(
                        org.apache.doris.connector.spi.DorisConnectorException.class,
                        () -> metadata.deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), null, () -> false));
                Assertions.assertTrue(execution.getMessage().contains("Hadoop catalog"), execution.getMessage());
                Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
            } else {
                metadata.validateRowLevelDmlMode(SESSION, HANDLE, WriteOperation.DELETE);
                Assertions.assertEquals(OptionalLong.of(2L), metadata.deleteUsingMetadata(
                        SESSION, HANDLE, Optional.empty(), null, () -> false));
                Assertions.assertTrue(dataFilePaths(reload(catalog)).isEmpty());
            }
        }
    }

    private static IcebergConnectorMetadata metadata(InMemoryCatalog catalog) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = reload(catalog);
        return new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()),
                new RecordingConnectorContext());
    }

    @ParameterizedTest
    @CsvSource({"2,false", "2,true", "3,false", "3,true"})
    void restMetadataDeletePreservesDefaultsAndFencesEnabledV3(int version, boolean encryptedReads) throws Exception {
        try (InMemoryCatalog catalog = freshCatalog()) {
            Table table = catalog.createTable(TABLE_ID, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", Integer.toString(version)));
            table.newAppend().appendFile(dataFile(table.spec(), "memory:///data.parquet", 10L)).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            RecordingConnectorContext context = new RecordingConnectorContext();
            context.connectorConfig = encryptedReads ? Map.of("enable_encryption_read", "true") : Map.of();
            IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops,
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "rest")), context);
            if (version == 3 && encryptedReads) {
                RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                        () -> metadata.deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), null, () -> false));
                Assertions.assertTrue(failure.getMessage().contains("REST_ENCRYPTION_FENCE_UNAVAILABLE"),
                        failure.getMessage());
                Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
            } else {
                Assertions.assertEquals(OptionalLong.of(10L),
                        metadata.deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), null, () -> false));
                Assertions.assertTrue(dataFilePaths(reload(catalog)).isEmpty());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"hms,false", "hms,true", "rest,false", "rest,true"})
    void encryptedMetadataDeleteRefusesBeforeIoInBothOperatorModes(String flavor, boolean encryptedReads)
            throws Exception {
        try (InMemoryCatalog catalog = freshCatalog()) {
            Table table = catalog.createTable(TABLE_ID, SCHEMA, PartitionSpec.unpartitioned(),
                    props("format-version", "3"));
            table.newAppend().appendFile(dataFile(table.spec(), "memory:///data.parquet", 10L)).commit();
            long snapshot = table.currentSnapshot().snapshotId();
            table.updateProperties().set(TableProperties.ENCRYPTION_TABLE_KEY, "fixture-master-key").commit();
            TableOperations delegate = ((HasTableOperations) table).operations();
            AtomicInteger ioCalls = new AtomicInteger();
            TableOperations noIo = (TableOperations) Proxy.newProxyInstance(TableOperations.class.getClassLoader(),
                    new Class<?>[] {TableOperations.class}, (proxy, method, arguments) -> {
                        if (method.getName().equals("io")) {
                            ioCalls.incrementAndGet();
                            throw new AssertionError("Encrypted metadata DELETE must be refused before IO");
                        }
                        try {
                            return method.invoke(delegate, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = new BaseTable(noIo, "encrypted");
            RecordingConnectorContext context = new RecordingConnectorContext();
            context.connectorConfig = encryptedReads ? Map.of("enable_encryption_read", "true") : Map.of();
            IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops,
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", flavor)), context);
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> metadata.deleteUsingMetadata(SESSION, HANDLE, Optional.empty(), null, () -> false));
            Assertions.assertTrue(failure.getMessage().contains("WRITE_UNAVAILABLE"), failure.getMessage());
            Assertions.assertEquals(0, ioCalls.get());
            Assertions.assertEquals(snapshot, reload(catalog).currentSnapshot().snapshotId());
        }
    }

    /** Re-reads the table so the assertions observe the snapshot the metadata delete committed. */
    private static Table reload(InMemoryCatalog catalog) {
        return catalog.loadTable(TABLE_ID);
    }

    private static List<String> dataFilePaths(Table table) {
        List<String> paths = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                paths.add(task.file().path().toString());
            }
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        Collections.sort(paths);
        return paths;
    }

    /** Live delete-file entries in the current snapshot (an emptied manifest may legitimately remain). */
    private static int liveDeleteFileCount(Table table) {
        Snapshot snapshot = table.currentSnapshot();
        if (snapshot == null) {
            return 0;
        }
        int live = 0;
        for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
            try (ManifestReader<DeleteFile> reader =
                    ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                live += Iterables.size(reader);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }
        return live;
    }

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()));

    private static InMemoryCatalog freshCatalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        return catalog;
    }

    private static Map<String, String> props(String... kv) {
        Map<String, String> properties = new HashMap<>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            properties.put(kv[i], kv[i + 1]);
        }
        return properties;
    }

    private static DataFile dataFile(PartitionSpec spec, String path, long records) {
        return DataFiles.builder(spec)
                .withPath(path)
                .withFileSizeInBytes(1024)
                .withRecordCount(records)
                .withFormat(FileFormat.PARQUET)
                .build();
    }

    private static DataFile partitionedDataFile(PartitionSpec spec, String path, long records,
            String partitionPath) {
        return DataFiles.builder(spec)
                .withPath(path)
                .withFileSizeInBytes(1024)
                .withRecordCount(records)
                .withFormat(FileFormat.PARQUET)
                .withPartitionPath(partitionPath)
                .build();
    }

    /** A v3 deletion vector for {@code referencedDataFile} that already hides {@code cardinality} rows. */
    private static DeleteFile deletionVector(PartitionSpec spec, String puffin, DataFile referencedDataFile,
            long cardinality) {
        return FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath(puffin)
                .withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(128L)
                .withRecordCount(cardinality)
                // The deletion vector must carry the data file's partition tuple; otherwise iceberg treats the
                // pair as corrupt metadata and a scan cannot attach the vector to its data file.
                .withPartition(referencedDataFile.partition())
                .withReferencedDataFile(referencedDataFile.path().toString())
                .withContentOffset(0L)
                .withContentSizeInBytes(64L)
                .build();
    }

    private static int attachedDeleteFileCount(Table table, String dataFilePath) {
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                if (task.file().path().toString().equals(dataFilePath)) {
                    return task.deletes().size();
                }
            }
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return -1;
    }

    /** Minimal {@link ConnectorSession} exposing a time zone (partition-timestamp parsing); no Mockito. */
    private static final class FakeSession implements ConnectorSession {
        private final String timeZone;

        FakeSession(String timeZone) {
            this.timeZone = timeZone;
        }

        @Override
        public String getQueryId() {
            return "q";
        }

        @Override
        public String getUser() {
            return "u";
        }

        @Override
        public String getTimeZone() {
            return timeZone;
        }

        @Override
        public String getLocale() {
            return "en_US";
        }

        @Override
        public <T> T getProperty(String name, Class<T> type) {
            return null;
        }

        @Override
        public long getCatalogId() {
            return 0;
        }

        @Override
        public String getCatalogName() {
            return "test";
        }

        @Override
        public Map<String, String> getCatalogProperties() {
            return Collections.emptyMap();
        }
    }
}
