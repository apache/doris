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

package org.apache.doris.datasource.hive.source;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.blockrule.SqlBlockRuleMgr;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.FairTaskExecutor;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.FederationBackendPolicy;
import org.apache.doris.datasource.FileSplit;
import org.apache.doris.datasource.FileSplitter;
import org.apache.doris.datasource.SplitAssignment;
import org.apache.doris.datasource.SplitProducer;
import org.apache.doris.datasource.SplitSource;
import org.apache.doris.datasource.SplitSourceManager;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalDatabase;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveExternalMetaCache;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class HiveStreamingSplitTest {
    @Test
    void realModeGateAndDispatchPreservePartitionOverlapAndEveryRange() throws Exception {
        try (Fixture f = new Fixture(8, 2)) {
            // Both gates qualify: partition routing must win and preserve parallel listing.
            Mockito.when(f.cache.getCachedFileCount(Mockito.anyList())).thenReturn(10000L);
            Assertions.assertTrue(f.node.isBatchMode());
            Mockito.verify(f.cache, Mockito.never()).getCachedFileCount(Mockito.anyList());
            f.node.startSplit(1);
            Assertions.assertTrue(f.entered.await(10, TimeUnit.SECONDS),
                    "Two actual partition listings must overlap through startSplit");
            Assertions.assertEquals(2, f.listings.get());
            f.release.countDown();
            List<Long> actual = f.drain();
            Set<Long> expected = expectedRanges(8);
            Assertions.assertEquals(expected.size(), actual.size());
            Assertions.assertEquals(expected, new HashSet<>(actual));
        }
    }

    @Test
    void partitionEstimateAccumulatesAcrossSmallProducerBatches() throws Exception {
        try (Fixture f = new Fixture(1, 1, 1)) {
            Assertions.assertTrue(f.node.isBatchMode());
            f.node.startSplit(1);
            f.release.countDown();
            Assertions.assertEquals(17, f.drain().size());
            Assertions.assertEquals(17, f.node.numApproximateSplits());
        }
    }

    @Test
    void partitionEstimateDoesNotCountSeveralPartitionsAsOne() throws Exception {
        try (Fixture f = new Fixture(3, 1, 64)) {
            f.fileLengths[0] = 17;
            f.fileLengths[1] = 4;
            f.fileLengths[2] = 8;
            Assertions.assertTrue(f.node.isBatchMode());
            f.release.countDown();
            SplitProducer.BatchSource source = f.node.createSplitBatchSource(f.cache, new AtomicInteger(), "", 1);
            try {
                Assertions.assertEquals(29, source.getNextBatch().size());
                Assertions.assertTrue(source.getNextBatch().isEmpty());
                Assertions.assertEquals(51, f.node.numApproximateSplits());
            } finally {
                source.close();
            }
        }
    }

    @Test
    void countPushdownUsesOneScanWideDecisionWithoutRelisting() throws Exception {
        long fileCacheLimit = Config.max_external_file_cache_num;
        try {
            Config.max_external_file_cache_num = 0;
            for (TFileFormatType format : new TFileFormatType[] {
                    TFileFormatType.FORMAT_PARQUET, TFileFormatType.FORMAT_ORC}) {
                for (boolean scannerV2 : new boolean[] {false, true}) {
                    assertCountUsesOneScanWideDecision(format, scannerV2);
                }
            }
        } finally {
            Config.max_external_file_cache_num = fileCacheLimit;
        }
    }

    private void assertCountUsesOneScanWideDecision(TFileFormatType format, boolean scannerV2) throws Exception {
        try (Fixture f = new Fixture(100, 1)) {
            Arrays.fill(f.fileLengths, 32);
            f.variables.setFileSplitSize(4);
            f.variables.parallelPipelineTaskNum = 32;
            f.variables.enableFileScannerV2 = scannerV2;
            Mockito.when(f.table.getFileFormatType(Mockito.any())).thenReturn(format);
            f.node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
            Assertions.assertTrue(f.node.isBatchMode());
            f.release.countDown();
            f.node.startSplit(1);
            Assertions.assertEquals(100, f.drain().size(), "one metadata range per selected file");
            int prefetched = f.listedAtFirstAssignment.get();
            Assertions.assertTrue(prefetched >= 32 && prefetched <= 33,
                    "stop at the parallelism threshold, allowing one other in-flight partition: " + prefetched);
            Assertions.assertEquals(100, f.listedPartitions.get(),
                    "reuse looked-ahead metadata even with the global file cache disabled");
        }
    }

    @Test
    void countPushdownStillSplitsWhenTheWholeScanHasTooFewFiles() throws Exception {
        try (Fixture f = new Fixture(2, 1)) {
            Arrays.fill(f.fileLengths, 32);
            f.variables.setFileSplitSize(4);
            f.variables.parallelPipelineTaskNum = 32;
            f.node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
            Assertions.assertTrue(f.node.isBatchMode());
            f.release.countDown();
            f.node.startSplit(1);
            Assertions.assertEquals(16, f.drain().size());
            Assertions.assertEquals(2, f.listedPartitions.get());
        }
    }

    @Test
    void maximumBatchSettingAllocatesOnlyForActualSplits() throws Exception {
        try (Fixture f = new Fixture(1, 1, Integer.MAX_VALUE)) {
            f.fileLengths[0] = 257;
            Assertions.assertTrue(f.node.isBatchMode());
            f.release.countDown();
            try (SplitProducer.BatchSource source = f.node.createSplitBatchSource(
                    f.cache, new AtomicInteger(), "", 1)) {
                Assertions.assertEquals(257, source.getNextBatch().size(),
                        "the initial capacity must not cap the configured batch maximum");
                Assertions.assertTrue(source.getNextBatch().isEmpty());
            }
        }
    }

    @Test
    void countLookaheadFailurePreservesItsCauseAndFinishesPlanning() throws Exception {
        try (Fixture f = new Fixture(100, 1)) {
            f.variables.parallelPipelineTaskNum = 32;
            f.node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
            UserException missing = new UserException("Partition location does not exist: hdfs://test/missing");
            CacheException failure = new CacheException("failed to list count files", missing);
            Mockito.doThrow(failure).when(f.cache).getFilesByPartitions(Mockito.anyList(),
                    Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(f.table));
            UserException error = Assertions.assertThrows(UserException.class, f.node::createScanRangeLocations);
            Assertions.assertTrue(error.getMessage().contains("hdfs://test/missing"));
            Assertions.assertSame(failure, error.getCause());
        }
    }

    @Test
    void cancellingCountLookaheadStopsAtTheNextListingBoundaryAndStartsNoRangeProducers() throws Exception {
        try (Fixture f = new Fixture(100, 1)) {
            f.variables.parallelPipelineTaskNum = 32;
            f.node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
            Assertions.assertTrue(f.node.isBatchMode());
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch reachedNextBoundary = new CountDownLatch(1);
            Mockito.doAnswer(call -> {
                entered.countDown();
                Assertions.assertTrue(f.release.await(5, TimeUnit.SECONDS));
                Runnable checkCancelled = call.getArgument(5);
                try {
                    checkCancelled.run();
                    throw new AssertionError("listing must stop before issuing the next request");
                } catch (CancellationException e) {
                    reachedNextBoundary.countDown();
                    throw e;
                }
            }).when(f.cache).getFilesByPartitions(Mockito.anyList(), Mockito.anyBoolean(), Mockito.anyBoolean(),
                    Mockito.isNull(), Mockito.eq(f.table), Mockito.any());
            f.node.startSplit(1);
            Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
            f.node.stop();
            f.release.countDown();
            Assertions.assertTrue(reachedNextBoundary.await(5, TimeUnit.SECONDS));
            f.executor.shutdown();
            Assertions.assertTrue(f.executor.awaitTermination(5, TimeUnit.SECONDS));
            Assertions.assertEquals(-1, f.listedAtFirstAssignment.get());
            Mockito.verify(f.cache, Mockito.atMost(2)).getFilesByPartitions(Mockito.anyList(),
                    Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(f.table), Mockito.any());
        }
    }

    @Test
    void fileCountGateUsesOneProducerAndHonorsSmallConsumerBatch() throws Exception {
        try (Fixture f = new Fixture(2, 1024)) {
            Mockito.when(f.cache.getCachedFileCount(Mockito.anyList())).thenReturn(10000L);
            Assertions.assertTrue(f.node.isBatchMode());
            f.node.startSplit(1);
            f.release.countDown();
            List<Long> actual = f.drain();
            Assertions.assertEquals(34, actual.size());
            Assertions.assertEquals(34, new HashSet<>(actual).size());
            Assertions.assertEquals(1, f.peak.get());
            Mockito.verify(f.cache).getCachedFileCount(Mockito.anyList());
        }
    }

    @Test
    void unknownFileCountKeepsParallelListingsWhenFileCacheIsDisabled() throws Exception {
        long previousFileCacheLimit = Config.max_external_file_cache_num;
        try (Fixture f = new Fixture(8, 1024)) {
            Config.max_external_file_cache_num = 0;
            Mockito.when(f.cache.getCachedFileCount(Mockito.anyList())).thenReturn(-1L);
            Assertions.assertTrue(f.node.isBatchMode());
            f.node.startSplit(1);
            Assertions.assertTrue(f.entered.await(10, TimeUnit.SECONDS),
                    "The file-only route must preserve concurrent uncached partition listings");
            Assertions.assertEquals(2, f.listings.get());
            Assertions.assertEquals(2, f.peak.get());
            f.release.countDown();
            List<Long> actual = f.drain();
            Set<Long> expected = expectedRanges(8);
            Assertions.assertEquals(expected.size(), actual.size());
            Assertions.assertEquals(expected, new HashSet<>(actual));
            Assertions.assertTrue(f.peak.get() <= 2);
            Mockito.verify(f.cache, Mockito.atLeastOnce()).getFilesByPartitions(Mockito.anyList(),
                    Mockito.eq(false), Mockito.eq(false), Mockito.isNull(), Mockito.eq(f.table));
        } finally {
            Config.max_external_file_cache_num = previousFileCacheLimit;
        }
    }

    @Test
    void coldSmallTableKeepsBatchRangesWhenRenderingVerboseExplain() throws Exception {
        try (Fixture f = new Fixture(1, 1024)) {
            Mockito.when(f.cache.getCachedFileCount(Mockito.anyList()))
                    .thenAnswer(call -> f.listings.get() == 0 ? -1L : 1L);
            f.release.countDown();
            f.node.createScanRangeLocations();
            Assertions.assertEquals(1, f.listings.get());
            Assertions.assertTrue(f.node.getNodeExplainString("", TExplainLevel.VERBOSE)
                    .contains("(approximate)inputSplitNum"));
            Assertions.assertEquals(17, f.drain().size());
            Mockito.verify(f.cache).getCachedFileCount(Mockito.anyList());
        }
    }

    @Test
    void synchronousModeStaysSelectedAfterFileCacheEviction() throws Exception {
        try (Fixture f = new Fixture(1, 1024)) {
            Mockito.when(f.cache.getCachedFileCount(Mockito.anyList())).thenReturn(1L, -1L);
            Assertions.assertFalse(f.node.isBatchMode());
            Assertions.assertFalse(f.node.isBatchMode());
            Mockito.verify(f.cache).getCachedFileCount(Mockito.anyList());
        }
    }

    @Test
    void statementCleanupStopsAbandonedPlanningWithoutListingAllPartitions() throws Exception {
        try (Fixture f = new Fixture(100, 2)) {
            f.context.setExecutor(Mockito.mock(StmtExecutor.class));
            Assertions.assertTrue(f.node.isBatchMode());
            f.node.startSplit(1);
            Assertions.assertTrue(f.entered.await(10, TimeUnit.SECONDS));
            SplitAssignment assignment = (SplitAssignment) f.getAssignment();
            SplitSource source = new SplitSource(f.backend, assignment, 10000);
            assignment.publishSource(source, f.manager);
            f.statement.close();
            Assertions.assertTrue(assignment.isStop());
            Assertions.assertNull(f.manager.getSplitSource(source.getUniqueId()));
            f.release.countDown();
            f.executor.shutdown();
            Assertions.assertTrue(f.executor.awaitTermination(10, TimeUnit.SECONDS));
            Assertions.assertEquals(2, f.listings.get());
        }
    }

    @Test
    void deferredFlightScanSurvivesStatementCleanupAndContinuesFetching() throws Exception {
        try (Fixture f = new Fixture(8, 2)) {
            StmtExecutor owner = Mockito.mock(StmtExecutor.class);
            f.context.setExecutor(owner);
            Assertions.assertTrue(f.node.isBatchMode());
            f.node.startSplit(1);
            Assertions.assertTrue(f.entered.await(10, TimeUnit.SECONDS));
            SplitAssignment assignment = (SplitAssignment) f.getAssignment();
            SplitSource source = new SplitSource(f.backend, assignment, 10000);
            assignment.publishSource(source, f.manager);
            // Deferral is decided after planning, before GetFlightInfo returns.
            Mockito.when(owner.isDeferredForArrowFlight()).thenReturn(true);
            f.statement.close();
            Assertions.assertFalse(assignment.isStop());
            Assertions.assertSame(source, f.manager.getSplitSource(source.getUniqueId()));
            f.release.countDown();
            List<Long> actual = f.drain(source);
            Set<Long> expected = expectedRanges(8);
            Assertions.assertEquals(expected.size(), actual.size());
            Assertions.assertEquals(expected, new HashSet<>(actual));
            f.node.stop();
            Assertions.assertNull(f.manager.getSplitSource(source.getUniqueId()));
        }
    }

    @Test
    void sampledTransactionalAndDisabledScansKeepSynchronousPlanning() throws Exception {
        try (Fixture f = new Fixture(2, 1)) {
            f.variables.enableExternalTableBatchMode = false;
            Assertions.assertFalse(f.node.isBatchMode());
            Mockito.verifyNoInteractions(f.cache);
        }
        try (Fixture f = new Fixture(2, 1)) {
            Mockito.when(f.table.isHiveTransactionalTable()).thenReturn(true);
            Assertions.assertFalse(f.node.isBatchMode());
            Mockito.verifyNoInteractions(f.cache);
        }
        try (Fixture f = new Fixture(2, 1)) {
            f.node.setTableSample(new org.apache.doris.analysis.TableSample(true, 10L, 0L));
            Assertions.assertFalse(f.node.isBatchMode());
            Mockito.verifyNoInteractions(f.cache);
        }
    }

    @Test
    void millionFilePartitionEnumeratesOnlyTheFirstConfiguredProducerBatch() throws Exception {
        try (Fixture f = new Fixture(1, 1)) {
            HiveExternalMetaCache.FileCacheValue files = Mockito.mock(HiveExternalMetaCache.FileCacheValue.class);
            HiveExternalMetaCache.HiveFileStatus file = Mockito.spy(f.file(0));
            Mockito.when(files.getFiles()).thenReturn(Collections.nCopies(1000000, file));
            Mockito.when(files.isSplittable()).thenReturn(false);
            Mockito.when(f.cache.getFilesByPartitions(Mockito.anyList(), Mockito.anyBoolean(), Mockito.anyBoolean(),
                    Mockito.isNull(), Mockito.eq(f.table))).thenReturn(Collections.singletonList(files));
            Assertions.assertTrue(f.node.isBatchMode());
            SplitProducer.BatchSource source = f.node.createSplitBatchSource(f.cache, new AtomicInteger(), "", 1);
            Assertions.assertEquals(7, source.getNextBatch().size());
            Mockito.verify(file, Mockito.times(7)).getPath();
            source.close();
        }
    }

    @Test
    void coldStreamingScanPreservesMissingPartitionCauseDuringInitialization() throws Exception {
        try (Fixture f = new Fixture(1, 1024)) {
            Mockito.when(f.table.getName()).thenReturn("missing_partition_table");
            Mockito.when(f.cache.getCachedFileCount(Mockito.anyList())).thenReturn(-1L);
            UserException missing = new UserException("Partition location does not exist: hdfs://test/missing");
            CacheException listingFailure = new CacheException("failed to get input splits", missing);
            Mockito.doThrow(listingFailure).when(f.cache).getFilesByPartitions(Mockito.anyList(),
                    Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(f.table));

            UserException error = Assertions.assertThrows(UserException.class, f.node::createScanRangeLocations);
            Assertions.assertTrue(error.getMessage().contains("Partition location does not exist: hdfs://test/missing"),
                    error.getMessage());
            Assertions.assertTrue(error.getMessage().contains("missing_partition_table"), error.getMessage());
            Assertions.assertSame(listingFailure, error.getCause());
        }
    }

    @Test
    void synchronousScanPreservesTheSameMissingPartitionCause() throws Exception {
        try (Fixture f = new Fixture(1, 1024)) {
            Mockito.when(f.table.getName()).thenReturn("missing_partition_table");
            UserException missing = new UserException("Partition location does not exist: hdfs://test/missing");
            CacheException listingFailure = new CacheException("failed to get input splits", missing);
            Mockito.doThrow(listingFailure).when(f.cache).getFilesByPartitions(Mockito.anyList(),
                    Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(f.table));

            UserException error = Assertions.assertThrows(UserException.class, () -> f.node.getSplits(1));
            Assertions.assertTrue(error.getMessage().contains("Partition location does not exist: hdfs://test/missing"),
                    error.getMessage());
            Assertions.assertTrue(error.getMessage().contains("missing_partition_table"), error.getMessage());
            Assertions.assertSame(listingFailure, error.getCause());
        }
    }

    private static Set<Long> expectedRanges(int partitions) {
        Set<Long> expected = new HashSet<>();
        for (int p = 0; p < partitions; p++) {
            for (int offset = 0; offset < 17; offset++) {
                expected.add(p * 100L + offset);
            }
        }
        return expected;
    }

    private static void field(Object target, String name, Object value) throws Exception {
        for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
            try {
                Field field = type.getDeclaredField(name);
                field.setAccessible(true);
                field.set(target, value);
                return;
            } catch (NoSuchFieldException e) {
                // This test initializes inherited scan-level environment fields, not mode-selection logic.
            }
        }
        throw new NoSuchFieldException(name);
    }

    private static class TestNode extends HiveScanNode {
        private final List<HivePartition> partitions;

        TestNode(HMSExternalTable table, SessionVariable variables, List<HivePartition> partitions) {
            super(new PlanNodeId(0), descriptor(table), false, variables, null, ScanContext.EMPTY);
            this.partitions = partitions;
            fileSplitter = new FileSplitter(8, 8, 0);
            params = new TFileScanRangeParams();
        }

        private static TupleDescriptor descriptor(HMSExternalTable table) {
            TupleDescriptor desc = new TupleDescriptor(new TupleId(0));
            desc.setTable(table);
            return desc;
        }

        @Override
        protected List<HivePartition> getPartitions() {
            return partitions;
        }

        @Override
        public List<String> getPathPartitionKeys() {
            return Collections.emptyList();
        }

        void initializeAssignment() {
            splitAssignment = createSplitAssignment(Collections.emptyMap(), Collections.emptyList(), true);
        }

        @Override
        protected TScanRangeLocations splitToScanRange(Backend backend, java.util.Map<String, String> properties,
                Split split, List<String> keys, boolean admission) {
            FileSplit file = (FileSplit) split;
            int partition = Integer.parseInt(file.getPathString().substring(file.getPathString().lastIndexOf('/') + 1));
            return new TScanRangeLocations().setLocations(Collections.singletonList(
                    new TScanRangeLocation().setBackendId(partition * 100L + split.getStart())));
        }
    }

    private static class Fixture implements AutoCloseable {
        final SessionVariable variables = new SessionVariable();
        final HMSExternalTable table = Mockito.mock(HMSExternalTable.class);
        final HiveExternalMetaCache cache = Mockito.mock(HiveExternalMetaCache.class);
        final SplitSourceManager manager = new SplitSourceManager();
        final Backend backend = new Backend(1, "localhost", 0);
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        final FairTaskExecutor scheduler =
                new FairTaskExecutor(2,
                        new ThreadFactoryBuilder().setDaemon(true).build());
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger listings = new AtomicInteger();
        final AtomicInteger listedPartitions = new AtomicInteger();
        final AtomicInteger listedAtFirstAssignment = new AtomicInteger(-1);
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        final int previousParallelism = Config.max_external_cache_loader_thread_pool_size;
        final ConnectContext previousContext = ConnectContext.get();
        final ConnectContext context = new ConnectContext();
        final StatementContext statement = new StatementContext(context, null);
        final MockedStatic<org.apache.doris.catalog.Env> mockedEnv;
        final TestNode node;
        final long[] fileLengths;

        Fixture(int partitionCount, int partitionThreshold) throws Exception {
            this(partitionCount, partitionThreshold, 7);
        }

        Fixture(int partitionCount, int partitionThreshold, int producerBatchSize) throws Exception {
            fileLengths = new long[partitionCount];
            Arrays.fill(fileLengths, 17);
            Config.max_external_cache_loader_thread_pool_size = 2;
            variables.numPartitionsInBatchMode = partitionThreshold;
            variables.numFilesInBatchMode = 1024;
            variables.splitBatchSize = producerBatchSize;
            variables.splitQueueCapacity = 1;
            variables.enableFileScannerV2 = false;
            variables.setFileSplitSize(1);
            context.setSessionVariable(variables);
            context.setStatementContext(statement);
            context.setThreadLocalInfo();
            HMSExternalCatalog catalog = Mockito.mock(HMSExternalCatalog.class);
            HMSExternalDatabase database = Mockito.mock(HMSExternalDatabase.class);
            Mockito.when(table.getCatalog()).thenReturn(catalog);
            // Mode selection resolves the statement snapshot before loading partition metadata.
            // Keep the mocked table's identity complete, as it is on a real analyzed scan.
            Mockito.doReturn(database).when(table).getDatabase();
            Mockito.doReturn(catalog).when(database).getCatalog();
            Mockito.when(catalog.getName()).thenReturn("hms");
            Mockito.when(database.getFullName()).thenReturn("db");
            Mockito.when(table.getName()).thenReturn("streaming_table");
            Mockito.when(catalog.bindBrokerName()).thenReturn("");
            Mockito.when(table.getFileFormatType(Mockito.any())).thenReturn(TFileFormatType.FORMAT_PARQUET);
            org.apache.doris.catalog.Env env = Mockito.mock(org.apache.doris.catalog.Env.class);
            ExternalMetaCacheMgr mgr = Mockito.mock(ExternalMetaCacheMgr.class);
            Mockito.when(env.getExtMetaCacheMgr()).thenReturn(mgr);
            Mockito.when(env.getSqlBlockRuleMgr()).thenReturn(Mockito.mock(SqlBlockRuleMgr.class));
            Mockito.when(env.getSplitSourceManager()).thenReturn(manager);
            Mockito.when(mgr.hive(Mockito.anyLong())).thenReturn(cache);
            Mockito.when(mgr.getScheduleExecutor()).thenReturn(executor);
            Mockito.when(mgr.getScanTaskExecutor(Mockito.anyBoolean())).thenReturn(scheduler);
            mockedEnv = Mockito.mockStatic(org.apache.doris.catalog.Env.class);
            mockedEnv.when(org.apache.doris.catalog.Env::getCurrentEnv).thenReturn(env);
            List<HivePartition> partitions = new ArrayList<>();
            for (int p = 0; p < partitionCount; p++) {
                partitions.add(new HivePartition(null, false, "parquet", "hdfs://test/" + p,
                        Collections.singletonList(Integer.toString(p)), Collections.emptyMap()));
            }
            node = new TestNode(table, variables, partitions);
            FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
            Mockito.when(policy.numBackends()).thenReturn(1);
            Mockito.when(policy.getBackends()).thenReturn(Collections.singletonList(backend));
            Mockito.when(policy.computeScanRangeAssignment(Mockito.anyList())).thenAnswer(call -> {
                listedAtFirstAssignment.compareAndSet(-1, listedPartitions.get());
                Multimap<Backend, Split> assigned = LinkedListMultimap.create();
                for (Split split : call.<List<Split>>getArgument(0)) {
                    assigned.put(backend, split);
                }
                return assigned;
            });
            field(node, "backendPolicy", policy);
            node.initializeAssignment();
            Mockito.when(cache.openFiles(Mockito.any(), Mockito.anyBoolean(), Mockito.isNull(),
                    Mockito.eq(table), Mockito.any())).thenAnswer(call -> {
                        List<HiveExternalMetaCache.FileCacheValue> values = cache.getFilesByPartitions(
                                Collections.singletonList(call.getArgument(0)), call.getArgument(1), false, null, table);
                        return org.apache.doris.datasource.hive.HiveFileIterator.of(values.get(0));
                    });
            Mockito.when(cache.getFilesByPartitions(Mockito.anyList(), Mockito.anyBoolean(), Mockito.anyBoolean(),
                    Mockito.isNull(), Mockito.eq(table))).thenAnswer(call -> {
                        int count = active.incrementAndGet();
                        peak.accumulateAndGet(count, Math::max);
                        listings.incrementAndGet();
                        entered.countDown();
                        try {
                            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                            List<HivePartition> selected = call.getArgument(0);
                            listedPartitions.addAndGet(selected.size());
                            List<HiveExternalMetaCache.FileCacheValue> loaded = new ArrayList<>();
                            for (HivePartition p : selected) {
                                int number = Integer.parseInt(p.getPath().substring(p.getPath().lastIndexOf('/') + 1));
                                HiveExternalMetaCache.FileCacheValue value = new HiveExternalMetaCache.FileCacheValue();
                                value.setSplittable(true);
                                value.setPartitionValues(p.getPartitionValues());
                                value.getFiles().add(file(number));
                                loaded.add(value);
                            }
                            return loaded;
                        } finally {
                            active.decrementAndGet();
                        }
                    });
            Mockito.when(cache.getFilesByPartitions(Mockito.anyList(), Mockito.anyBoolean(), Mockito.anyBoolean(),
                    Mockito.isNull(), Mockito.eq(table), Mockito.any())).thenAnswer(call ->
                            cache.getFilesByPartitions(call.getArgument(0), call.getArgument(1), call.getArgument(2),
                                    call.getArgument(3), call.getArgument(4)));
        }

        HiveExternalMetaCache.HiveFileStatus file(int partition) {
            HiveExternalMetaCache.HiveFileStatus status = new HiveExternalMetaCache.HiveFileStatus();
            status.setPath(LocationPath.of("hdfs://test/" + partition));
            status.setLength(fileLengths[partition]);
            return status;
        }

        List<Long> drain() throws Exception {
            SplitAssignment assignment = (SplitAssignment) getAssignment();
            return drain(new SplitSource(backend, assignment, 10000));
        }

        List<Long> drain(SplitSource source) throws Exception {
            List<Long> identities = new ArrayList<>();
            while (true) {
                List<TScanRangeLocations> batch = source.getNextBatch(3);
                Assertions.assertTrue(batch.size() <= 3);
                if (batch.isEmpty()) {
                    return identities;
                }
                for (TScanRangeLocations range : batch) {
                    identities.add(range.getLocations().get(0).getBackendId());
                }
            }
        }

        Object getAssignment() throws Exception {
            for (Class<?> type = node.getClass(); type != null; type = type.getSuperclass()) {
                try {
                    Field field = type.getDeclaredField("splitAssignment");
                    field.setAccessible(true);
                    return field.get(node);
                } catch (NoSuchFieldException e) {
                    // Continue to the owning superclass.
                }
            }
            throw new NoSuchFieldException("splitAssignment");
        }

        @Override
        public void close() throws Exception {
            node.stop();
            release.countDown();
            executor.shutdown();
            Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            try {
                statement.close();
            } finally {
                mockedEnv.close();
                Config.max_external_cache_loader_thread_pool_size = previousParallelism;
                ConnectContext.remove();
                if (previousContext != null) {
                    previousContext.setThreadLocalInfo();
                }
            }
        }
    }
}
