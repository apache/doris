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

package org.apache.doris.connector.iceberg.rewrite;

import org.apache.doris.connector.iceberg.action.IcebergRewriteDataFilesAction;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorBetween;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Offline planning-half tests for {@link RewriteDataFilePlanner} (P6.4-T05). Uses a real
 * {@link InMemoryCatalog} (no Mockito) with multiple data files of controlled sizes/partitions, asserting the
 * SDK planning behaviour ported from fe-core: current-snapshot pin, partition grouping, bin-pack by group
 * size, the file-level and group-level rewrite filters, and the {@code WHERE} conversion through the shared
 * conflict-mode {@link org.apache.doris.connector.iceberg.IcebergPredicateConverter}. The execution half
 * (the distributed INSERT-SELECT) stays in fe-core and is out of scope here.
 */
public class RewriteDataFilePlannerTest {

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final PartitionSpec BY_ID = PartitionSpec.builderFor(SCHEMA).identity("id").build();

    // Default knobs: 512MB target, no min/max bounds (every file in range), rewrite-all OFF, huge group cap,
    // delete filters effectively disabled. Individual tests override what they exercise.
    private static final long TARGET = 536870912L;

    private InMemoryCatalog catalog;

    @BeforeEach
    public void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
    }

    // ---- fixtures -------------------------------------------------------------------------------------------

    private Table createUnpartitioned(String name) {
        return catalog.createTable(TableIdentifier.of("db1", name), SCHEMA, PartitionSpec.unpartitioned());
    }

    private Table createPartitioned(String name) {
        return catalog.createTable(TableIdentifier.of("db1", name), SCHEMA, BY_ID);
    }

    private Table createV2Unpartitioned(String name) {
        return catalog.createTable(TableIdentifier.of("db1", name), SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
    }

    private static DataFile unpartFile(String path, long size) {
        return dataFileWithRecords(path, size, 100);
    }

    private static DataFile dataFileWithRecords(String path, long size, long records) {
        return DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("s3://b/db1/" + path)
                .withFileSizeInBytes(size)
                .withRecordCount(records)
                .withFormat(FileFormat.PARQUET)
                .build();
    }

    private static DeleteFile equalityDelete(String path) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofEqualityDeletes(1)   // field id 1 = "id"
                .withPath("s3://b/db1/" + path)
                .withFileSizeInBytes(128L)
                .withRecordCount(4L)
                .withFormat(FileFormat.PARQUET)
                .build();
    }

    private static DeleteFile positionDelete(String path, String referencedDataFile, long records) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofPositionDeletes()
                .withPath("s3://b/db1/" + path)
                .withFileSizeInBytes(128L)
                .withRecordCount(records)
                .withReferencedDataFile(referencedDataFile)   // file-scoped -> counts toward the delete ratio
                .withFormat(FileFormat.PARQUET)
                .build();
    }

    private static DataFile partFile(String path, long size, int idValue) {
        return DataFiles.builder(BY_ID)
                .withPath("s3://b/db1/" + path)
                .withFileSizeInBytes(size)
                .withRecordCount(100)
                .withPartitionPath("id=" + idValue)
                .withFormat(FileFormat.PARQUET)
                .build();
    }

    private static void append(Table table, DataFile... files) {
        org.apache.iceberg.AppendFiles append = table.newAppend();
        for (DataFile f : files) {
            append.appendFile(f);
        }
        append.commit();
    }

    private static RewriteDataFilePlanner.Parameters params(long minFileSize, long maxFileSize, int minInputFiles,
            boolean rewriteAll, long maxGroupSize, ConnectorPredicate where) {
        return paramsFull(minFileSize, maxFileSize, minInputFiles, rewriteAll, maxGroupSize,
                Integer.MAX_VALUE, 0.3, where);
    }

    private static RewriteDataFilePlanner.Parameters paramsFull(long minFileSize, long maxFileSize,
            int minInputFiles, boolean rewriteAll, long maxGroupSize, int deleteFileThreshold,
            double deleteRatioThreshold, ConnectorPredicate where) {
        return new RewriteDataFilePlanner.Parameters(TARGET, minFileSize, maxFileSize, minInputFiles, rewriteAll,
                maxGroupSize, deleteFileThreshold, deleteRatioThreshold, /* outputSpecId (dead) */ 2L, where);
    }

    private static RewriteDataFilePlanner.Parameters rewriteAll(long maxGroupSize, ConnectorPredicate where) {
        return params(0L, Long.MAX_VALUE, 5, true, maxGroupSize, where);
    }

    private static RewriteDataFilePlanner.Parameters sizeBasedParams(long maxGroupSize, int minInputFiles) {
        IcebergRewriteDataFilesAction action = new IcebergRewriteDataFilesAction(Map.of(
                "target-file-size-bytes", "512", "min-file-size-bytes", "384", "max-file-size-bytes", "900",
                "max-file-group-size-bytes", Long.toString(maxGroupSize),
                "min-input-files", Integer.toString(minInputFiles)), Collections.emptyList(), null);
        action.validate();
        return action.buildRewriteParameters();
    }

    private static List<RewriteDataGroup> plan(Table table, RewriteDataFilePlanner.Parameters p) {
        return new RewriteDataFilePlanner(p, ZoneOffset.UTC).planAndOrganizeTasks(table, null, table.schema());
    }

    private static int totalFiles(List<RewriteDataGroup> groups) {
        return groups.stream().mapToInt(RewriteDataGroup::getTaskCount).sum();
    }

    private static Set<Integer> partitionIds(List<RewriteDataGroup> groups) {
        Set<Integer> ids = new HashSet<>();
        for (RewriteDataGroup g : groups) {
            for (DataFile f : g.getDataFiles()) {
                ids.add(f.partition().get(0, Integer.class));
            }
        }
        return ids;
    }

    private static ConnectorPredicate where(ConnectorExpression expr) {
        return new ConnectorPredicate(expr);
    }

    private static ConnectorComparison idEq(int value) {
        return new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), (long) value));
    }

    // ---- planning / grouping --------------------------------------------------------------------------------

    @Test
    public void operationSnapshotKeepsBothFilesAndTheirDeletesAtTheReadVersion() throws Exception {
        Table table = createV2Unpartitioned("pinned");
        DataFile original = unpartFile("original.parquet", 1024L);
        append(table, original);
        long snapshot = table.currentSnapshot().snapshotId();
        Schema schema = table.schema();
        table.newRowDelta().addDeletes(positionDelete("new-delete.parquet", original.path().toString(), 1L))
                .addRows(unpartFile("later.parquet", 1024L)).commit();
        RewriteDataFilePlanner planner = new RewriteDataFilePlanner(rewriteAll(Long.MAX_VALUE, null), ZoneOffset.UTC);

        try (CloseableIterable<FileScanTask> tasks = planner.planFileScanTasks(table, snapshot, schema)) {
            Iterator<FileScanTask> iterator = tasks.iterator();
            FileScanTask task = iterator.next();
            Assertions.assertEquals(original.path().toString(), task.file().path().toString());
            Assertions.assertTrue(task.deletes().isEmpty(), "a delete committed after the pin must not enter the read");
            Assertions.assertFalse(iterator.hasNext(), "a later append must not enter the rewrite file set");
        }
        try (CloseableIterable<FileScanTask> tasks = planner.planFileScanTasks(table, null, table.schema())) {
            int files = 0;
            int deletes = 0;
            for (FileScanTask task : tasks) {
                files++;
                deletes += task.deletes().size();
            }
            Assertions.assertEquals(2, files);
            Assertions.assertEquals(1, deletes);
        }
    }

    @Test
    public void rewriteAllGroupsEveryFile() {
        Table t = createUnpartitioned("t1");
        append(t, unpartFile("a", 100), unpartFile("b", 100), unpartFile("c", 100));

        // maxGroupSize 250 -> bin-pack packs [a,b]=200 then [c]=100 (a 3rd 100 would overflow 250).
        List<RewriteDataGroup> groups = plan(t, rewriteAll(250L, null));

        Assertions.assertEquals(2, groups.size());
        Assertions.assertEquals(3, totalFiles(groups));
        Assertions.assertTrue(groups.stream().allMatch(g -> g.getTotalSize() <= 250L));
    }

    @Test
    public void binPackNeverExceedsMaxGroupSize() {
        Table t = createUnpartitioned("t2");
        append(t, unpartFile("a", 100), unpartFile("b", 100), unpartFile("c", 100), unpartFile("d", 100));

        List<RewriteDataGroup> groups = plan(t, rewriteAll(250L, null));

        Assertions.assertEquals(2, groups.size());
        Assertions.assertEquals(4, totalFiles(groups));
        Assertions.assertTrue(groups.stream().allMatch(g -> g.getTotalSize() == 200L));
    }

    @Test
    public void groupsAreNeverMixedAcrossPartitions() {
        Table t = createPartitioned("t3");
        append(t, partFile("a", 100, 1), partFile("b", 100, 1), partFile("c", 100, 2));

        // Big cap -> each partition collapses into a single bin: id=1 -> 2 files, id=2 -> 1 file.
        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, null));

        Assertions.assertEquals(2, groups.size());
        Assertions.assertEquals(3, totalFiles(groups));
        Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 2)), partitionIds(groups));
        // Each group is single-partition.
        for (RewriteDataGroup g : groups) {
            Set<Integer> ids = new HashSet<>();
            g.getDataFiles().forEach(f -> ids.add(f.partition().get(0, Integer.class)));
            Assertions.assertEquals(1, ids.size(), "a rewrite group must not span partitions");
        }
    }

    @Test
    public void usesCurrentSnapshotFileSet() {
        Table t = createUnpartitioned("t4");
        append(t, unpartFile("a", 100));   // snapshot 1
        append(t, unpartFile("b", 100));   // snapshot 2 -> current sees both a and b

        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, null));

        Assertions.assertEquals(2, totalFiles(groups));
    }

    @Test
    public void emptyTableYieldsNoGroups() {
        Table t = createUnpartitioned("t5");
        // No append -> no current snapshot. The planner must not NPE on the null snapshot.
        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, null));

        Assertions.assertTrue(groups.isEmpty());
    }

    @Test
    public void closesPlannedFilesAfterSuccessfulConsumption() {
        AtomicBoolean closed = new AtomicBoolean();
        RewriteDataFilePlanner planner = plannerWithTasks(
                CloseableIterable.combine(Collections.emptyList(), () -> closed.set(true)));

        Assertions.assertTrue(planner.planAndOrganizeTasks(null, null, null).isEmpty());
        Assertions.assertTrue(closed.get(), "the Iceberg planning iterable must be closed after success");
    }

    @Test
    public void closesPlannedFilesWhenConsumptionFails() {
        AtomicBoolean closed = new AtomicBoolean();
        Iterable<FileScanTask> failingTasks = () -> new Iterator<FileScanTask>() {
            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public FileScanTask next() {
                throw new NoSuchElementException("injected planning failure");
            }
        };
        RewriteDataFilePlanner planner = plannerWithTasks(
                CloseableIterable.combine(failingTasks, () -> closed.set(true)));

        Assertions.assertThrows(DorisConnectorException.class, () -> planner.planAndOrganizeTasks(null, null, null));
        Assertions.assertTrue(closed.get(), "the Iceberg planning iterable must be closed after failure");
    }

    private static RewriteDataFilePlanner plannerWithTasks(CloseableIterable<FileScanTask> tasks) {
        return new RewriteDataFilePlanner(rewriteAll(1_000_000L, null), ZoneOffset.UTC) {
            @Override
            CloseableIterable<FileScanTask> planFileScanTasks(Table ignored, Long snapshotId, Schema schema) {
                return tasks;
            }
        };
    }

    // ---- file-level and group-level filters (rewriteAll = false) --------------------------------------------

    @Test
    public void fileFilterSelectsOutOfRangeFiles() {
        Table t = createUnpartitioned("t6");
        append(t, unpartFile("a", 100), unpartFile("b", 100), unpartFile("c", 100));

        // min-file-size 200 makes every 100-byte file "too small" -> selected; minInputFiles 2 keeps the
        // 3-file group via hasEnoughInputFiles.
        List<RewriteDataGroup> groups = plan(t, params(200L, 1000L, 2, false, 1_000_000L, null));

        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(3, totalFiles(groups));
    }

    @Test
    public void fileFilterSkipsInRangeFiles() {
        Table t = createUnpartitioned("t7");
        append(t, unpartFile("a", 100), unpartFile("b", 100), unpartFile("c", 100));

        // 100 is within [50, 200] and there are no deletes -> nothing qualifies for rewrite.
        List<RewriteDataGroup> groups = plan(t, params(50L, 200L, 2, false, 1_000_000L, null));

        Assertions.assertTrue(groups.isEmpty());
    }

    @Test
    public void groupFilterDropsGroupBelowThresholds() {
        Table t = createUnpartitioned("t8");
        append(t, unpartFile("a", 100), unpartFile("b", 100));

        // Files are selected (100 < min 200) but the 2-file group fails every group predicate:
        // minInputFiles 5 (count 2 < 5), content 200 <= target 512MB, 200 <= group cap, no deletes.
        List<RewriteDataGroup> groups = plan(t, params(200L, 1000L, 5, false, 1_000_000L, null));

        Assertions.assertTrue(groups.isEmpty());
    }

    @Test
    public void groupFilterKeepsGroupWithEnoughInputFiles() {
        Table t = createUnpartitioned("t9");
        append(t, unpartFile("a", 100), unpartFile("b", 100));

        // Same as above but minInputFiles 2 -> hasEnoughInputFiles (2 > 1 && 2 >= 2) keeps the group.
        List<RewriteDataGroup> groups = plan(t, params(200L, 1000L, 2, false, 1_000_000L, null));

        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(2, totalFiles(groups));
    }

    // ---- WHERE conversion (REWRITE-mode IcebergPredicateConverter, precise-or-error) ------------------------

    @Test
    public void whereOnPartitionColumnPrunesToMatchingPartition() {
        Table t = createPartitioned("t10");
        append(t, partFile("a", 100, 1), partFile("b", 100, 2));

        // WHERE id = 1 -> a convertible single-column comparison -> only the id=1 file survives planning.
        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, where(idEq(1))));

        Assertions.assertEquals(1, totalFiles(groups));
        Assertions.assertEquals(new HashSet<>(Collections.singletonList(1)), partitionIds(groups));
    }

    @Test
    public void whereCrossColumnOrPlans() {
        // User decision (2026-06-29「精确下推否则报错」): a cross-column OR is precisely file-prunable, so it must
        // be pushed (the live code pushed it) rather than rejected. REWRITE mode lowers `id = 1 OR name = 'x'` to
        // a real iceberg OR -- no longer the conflict-matrix rejection that THREW. Both files survive here (the
        // id=1 file matches the id arm; the id=2 file cannot be excluded by name='x' without name column stats),
        // but the point is that planning SUCCEEDS. The exact OR shape is pinned in
        // IcebergPredicateConverterRewriteModeTest#crossColumnOrPushed.
        Table t = createPartitioned("t11");
        append(t, partFile("a", 100, 1), partFile("b", 100, 2));

        ConnectorExpression crossColumnOr = new ConnectorOr(Arrays.asList(
                idEq(1),
                new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("name", ConnectorType.of("STRING")),
                        new ConnectorLiteral(ConnectorType.of("STRING"), "x"))));

        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, where(crossColumnOr)));
        Assertions.assertEquals(2, totalFiles(groups));
    }

    @Test
    public void whereNotComparisonPrunesToMatchingPartition() {
        // NOT(comparison) is rejected by the conflict matrix (NOT only over IS NULL) but pushed by REWRITE mode.
        // NOT(id > 1) -> not(id > 1): the id=2 partition is excluded (2 > 1), only id=1 survives. If NOT were
        // dropped or the matrix narrowed, both partitions would survive (totalFiles == 2) -> red.
        Table t = createPartitioned("t20");
        append(t, partFile("a", 100, 1), partFile("b", 100, 2));

        ConnectorExpression notGt = new ConnectorNot(new ConnectorComparison(ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), 1L)));

        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, where(notGt)));

        Assertions.assertEquals(1, totalFiles(groups));
        Assertions.assertEquals(new HashSet<>(Collections.singletonList(1)), partitionIds(groups));
    }

    @Test
    public void partiallyPushableWhereThrows() {
        // A top-level AND with one pushable conjunct (id=1) and one un-pushable one. Keeping only the pushable
        // arm would widen the rewrite past the user's WHERE, so the planner fails when ANY top-level conjunct
        // cannot be pushed -- not only when nothing pushes. The un-pushable arm is `id = 'abc'`: an INT column
        // compared to a non-numeric string literal cannot bind to file pruning, so it drops and the size-vs-count
        // guard fires. (Cross-column OR no longer qualifies -- REWRITE mode pushes it precisely.)
        Table t = createPartitioned("t19");
        append(t, partFile("a", 100, 1), partFile("b", 100, 2));

        ConnectorExpression unbindable = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "abc"));
        ConnectorExpression partial = new ConnectorAnd(Arrays.asList(idEq(1), unbindable));

        DorisConnectorException e = Assertions.assertThrows(DorisConnectorException.class,
                () -> plan(t, rewriteAll(1_000_000L, where(partial))));
        Assertions.assertTrue(e.getMessage().contains("cannot be pushed down"));
    }

    @Test
    public void nanosecondWhereRewritesOnlyTheMatchingPartition() {
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "ns"), schema, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        long expected = 1704164645123456789L;
        for (long nanos : new long[] {expected, expected + 1}) {
            PartitionData partition = new PartitionData(spec.partitionType());
            partition.set(0, nanos);
            append(table, DataFiles.builder(spec).withPath("s3://bucket/" + nanos + ".parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).withPartition(partition)
                    .withFormat(FileFormat.PARQUET).build());
        }
        ConnectorExpression predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("ts", ConnectorType.of("TIMESTAMP_NS")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-02 03:04:05.123456789"));
        List<RewriteDataGroup> groups = plan(table, rewriteAll(1_000_000L, where(predicate)));
        Assertions.assertEquals(1, totalFiles(groups));
        Assertions.assertEquals(expected, groups.get(0).getTasks().get(0).file().partition().get(0, Long.class));
    }

    @Test
    public void whereBetweenPrunesToMatchingPartition() {
        // BETWEEN is a node the rewrite-side neutral converter emits directly; REWRITE mode pushes it
        // (-> id>=1 AND id<=1) just as the live code did. Scan mode has no BETWEEN node case and would drop it,
        // leaving BOTH partitions (totalFiles == 2) -- so this also pins that the planner uses REWRITE mode.
        Table t = createPartitioned("t12");
        append(t, partFile("a", 100, 1), partFile("b", 100, 2));

        ConnectorExpression between = new ConnectorBetween(
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), 1L),
                new ConnectorLiteral(ConnectorType.of("INT"), 1L));

        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, where(between)));

        Assertions.assertEquals(1, totalFiles(groups));
        Assertions.assertEquals(new HashSet<>(Collections.singletonList(1)), partitionIds(groups));
    }

    @Test
    public void whereTopLevelAndAppliesEveryConjunct() {
        // A top-level multi-conjunct ConnectorAnd (id>=1 AND id<=1) is flattened by the planner's
        // per-conjunct scan.filter loop: IcebergPredicateConverter.convert returns both convertible arms and
        // each is applied as a separate iceberg filter (iceberg ANDs them). Only the intersecting partition
        // id=1 survives. If the AND-flatten loop broke or dropped the lower-bound arm, the scan would widen to
        // both partitions (totalFiles == 2) -> red. Distinct from whereBetweenPrunesToMatchingPartition, which
        // exercises a single ConnectorBetween node rather than the multi-filter flatten loop.
        Table t = createPartitioned("t18");
        append(t, partFile("a", 100, 1), partFile("b", 100, 2));

        ConnectorColumnRef idRef = new ConnectorColumnRef("id", ConnectorType.of("INT"));
        ConnectorExpression and = new ConnectorAnd(Arrays.asList(
                new ConnectorComparison(ConnectorComparison.Operator.GE, idRef,
                        new ConnectorLiteral(ConnectorType.of("INT"), 1L)),
                new ConnectorComparison(ConnectorComparison.Operator.LE, idRef,
                        new ConnectorLiteral(ConnectorType.of("INT"), 1L))));

        List<RewriteDataGroup> groups = plan(t, rewriteAll(1_000_000L, where(and)));

        Assertions.assertEquals(1, totalFiles(groups));
        Assertions.assertEquals(new HashSet<>(Collections.singletonList(1)), partitionIds(groups));
    }

    // ---- group-predicate OR-arms in isolation (rewriteAll = false) ------------------------------------------

    @Test
    public void groupFilterKeepsViaEnoughContent() {
        Table t = createUnpartitioned("t13");
        append(t, unpartFile("a", 100), unpartFile("b", 100));

        // Files selected (100 < min 200). Group: count 2, size 200. minInputFiles 100 disables hasEnoughInputFiles;
        // hasEnoughContent fires alone (count > 1 && size 200 > target 150); size 200 <= max file size.
        List<RewriteDataGroup> groups = new RewriteDataFilePlanner(
                new RewriteDataFilePlanner.Parameters(150L, 200L, 1000L, 100, false, 1_000_000L,
                        Integer.MAX_VALUE, 0.3, 2L, null), ZoneOffset.UTC).planAndOrganizeTasks(t, null, t.schema());

        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(2, totalFiles(groups));
    }

    @ParameterizedTest
    @CsvSource({"100000, 5", "200000, 5", "100000, 1", "200000, 1", "1024, 5", "900, 5"})
    public void groupFilterKeepsOneOversizedFile(long maxGroupSize, int minInputFiles) {
        Table t = createUnpartitioned("t14");
        DataFile file = unpartFile("oversized.parquet", 1024);
        append(t, file);

        // A single oversized file must survive both filters, independently of the group cap or file-count limit.
        List<RewriteDataGroup> groups = plan(t, sizeBasedParams(maxGroupSize, minInputFiles));

        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(1, totalFiles(groups));
        Assertions.assertEquals(1024L, groups.get(0).getTotalSize());
        Assertions.assertEquals(file.path().toString(), groups.get(0).getDataFiles().get(0).path().toString());
    }

    @ParameterizedTest
    @CsvSource({"1, 100000", "383, 100000", "384, 100000", "512, 100000", "900, 100000", "383, 100"})
    public void groupFilterSkipsOneFileAtOrBelowMaxSize(long fileSize, long maxGroupSize) {
        Table t = createUnpartitioned("single_file");
        append(t, unpartFile("a", fileSize));

        Assertions.assertTrue(plan(t, sizeBasedParams(maxGroupSize, 5)).isEmpty());
    }

    @Test
    public void groupFilterKeepsOversizedFileWithDefaultOptions() {
        Table t = createUnpartitioned("default_options");
        append(t, unpartFile("a", 1024L * 1024 * 1024));
        IcebergRewriteDataFilesAction action = new IcebergRewriteDataFilesAction(
                Collections.emptyMap(), Collections.emptyList(), null);
        action.validate();

        List<RewriteDataGroup> groups = plan(t, action.buildRewriteParameters());

        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(1, totalFiles(groups));
    }

    @Test
    public void groupFilterKeepsSmallFilesAtMinInputCount() {
        Table t = createUnpartitioned("small_files");
        append(t, unpartFile("a", 100), unpartFile("b", 100), unpartFile("c", 100),
                unpartFile("d", 100), unpartFile("e", 100));

        List<RewriteDataGroup> groups = plan(t, sizeBasedParams(100000L, 5));

        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(5, totalFiles(groups));
        Assertions.assertEquals(500L, groups.get(0).getTotalSize());
    }

    @Test
    public void oversizedFilesStillUseGroupSizeForPacking() {
        Table t = createUnpartitioned("oversized_groups");
        append(t, unpartFile("a", 1024), unpartFile("b", 1024), unpartFile("c", 1024));

        List<RewriteDataGroup> groups = plan(t, sizeBasedParams(2500L, 5));

        Assertions.assertEquals(2, groups.size());
        Assertions.assertEquals(3, totalFiles(groups));
        Assertions.assertEquals(new HashSet<>(Arrays.asList(1024L, 2048L)),
                new HashSet<>(Arrays.asList(groups.get(0).getTotalSize(), groups.get(1).getTotalSize())));
    }

    @Test
    public void fileAtSizeBoundariesIsInRange() {
        Table t = createUnpartitioned("t15");
        append(t, unpartFile("a", 200), unpartFile("b", 1000));

        // outsideDesiredFileSizeRange is strict (< min || > max). A file exactly at min or max is IN range, so
        // with no deletes nothing qualifies. A port using <= / >= would wrongly select both -> red.
        List<RewriteDataGroup> groups = plan(t, params(200L, 1000L, 2, false, 1_000_000L, null));

        Assertions.assertTrue(groups.isEmpty());
    }

    // ---- delete-file filters (restores the legacy testDeleteFileThreshold / testDeleteRatioThreshold parity) -

    @Test
    public void deleteFileThresholdGatesSelection() {
        Table t = createV2Unpartitioned("t16");
        append(t, unpartFile("a", 100));                      // f1 (data sequence 1), size in [50,200] -> never size-selected
        t.newRowDelta()
                .addDeletes(equalityDelete("d1.parquet"))
                .addDeletes(equalityDelete("d2.parquet"))
                .commit();                                     // 2 equality deletes (sequence 2) apply to f1

        // threshold 2 -> 2 >= 2 -> f1 selected via tooManyDeletes; group kept via hasDeleteIssues.
        Assertions.assertEquals(1, plan(t, paramsFull(50L, 200L, 5, false, 1_000_000L, 2, 0.3, null)).size());
        // threshold 3 -> 2 >= 3 false; equality deletes are not file-scoped so the ratio is 0 -> nothing selected.
        Assertions.assertTrue(plan(t, paramsFull(50L, 200L, 5, false, 1_000_000L, 3, 0.3, null)).isEmpty());
    }

    @Test
    public void deleteRatioGatesSelection() {
        Table t = createV2Unpartitioned("t17");
        DataFile f1 = dataFileWithRecords("a", 100, 10);
        t.newAppend().appendFile(f1).commit();                // f1: 10 records
        t.newRowDelta()
                .addDeletes(positionDelete("pos.parquet", f1.path().toString(), 4L))
                .commit();                                     // file-scoped position delete: 4 deleted records -> ratio 0.4

        // ratio threshold 0.3 -> 0.4 >= 0.3 -> f1 selected via tooHighDeleteRatio; threshold disables tooManyDeletes.
        Assertions.assertEquals(1,
                plan(t, paramsFull(50L, 200L, 5, false, 1_000_000L, Integer.MAX_VALUE, 0.3, null)).size());
        // ratio threshold 0.5 -> 0.4 >= 0.5 false -> nothing selected.
        Assertions.assertTrue(
                plan(t, paramsFull(50L, 200L, 5, false, 1_000_000L, Integer.MAX_VALUE, 0.5, null)).isEmpty());
    }
}
