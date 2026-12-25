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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.ExternalScanTaskCacheKey;
import org.apache.doris.datasource.FileQueryScanNode;
import org.apache.doris.datasource.FileSplit;
import org.apache.doris.datasource.FileSplitter;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.SplitAssignment;
import org.apache.doris.datasource.SplitProducer;
import org.apache.doris.datasource.TableFormatType;
import org.apache.doris.datasource.hive.AcidInfo;
import org.apache.doris.datasource.hive.AcidInfo.DeleteDeltaInfo;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveExternalMetaCache;
import org.apache.doris.datasource.hive.HiveExternalMetaCache.FileCacheValue;
import org.apache.doris.datasource.hive.HiveFileIterator;
import org.apache.doris.datasource.hive.HiveMetaStoreClientHelper;
import org.apache.doris.datasource.hive.HivePartition;
import org.apache.doris.datasource.hive.HiveProperties;
import org.apache.doris.datasource.hive.HiveTransaction;
import org.apache.doris.datasource.hive.source.HiveSplit.HiveSplitCreator;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.fs.DirectoryLister;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.spi.Split;
import org.apache.doris.statistics.StatisticalType;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileTextScanRangeParams;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.TTransactionalHiveDeleteDeltaDesc;
import org.apache.doris.thrift.TTransactionalHiveDesc;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class HiveScanNode extends FileQueryScanNode {
    private static final Logger LOG = LogManager.getLogger(HiveScanNode.class);

    protected final HMSExternalTable hmsTable;
    private HiveTransaction hiveTransaction = null;

    // will only be set in Nereids, for lagency planner, it should be null
    protected SelectedPartitions selectedPartitions = null;

    private DirectoryLister directoryLister;

    private boolean partitionInit = false;
    private List<HivePartition> prunedPartitions;
    private HivePartitionBatchLoader partitionBatchLoader;
    private Boolean batchMode;
    private boolean fileCountBatch;
    private long estimatedFileCount;
    private final AtomicInteger numSplitsPerPartition = new AtomicInteger(NUM_SPLITS_PER_PARTITION);

    private boolean skipCheckingAcidVersionFile = false;

    /**
     * * External file scan node for Query Hive table
     * needCheckColumnPriv: Some of ExternalFileScanNode do not need to check column priv
     * eg: s3 tvf
     * These scan nodes do not have corresponding catalog/database/table info, so no need to do priv check
     */
    public HiveScanNode(PlanNodeId id, TupleDescriptor desc, boolean needCheckColumnPriv, SessionVariable sv,
            DirectoryLister directoryLister, ScanContext scanContext) {
        this(id, desc, "HIVE_SCAN_NODE", StatisticalType.HIVE_SCAN_NODE,
                needCheckColumnPriv, sv, directoryLister, scanContext);
    }

    public HiveScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName,
            StatisticalType statisticalType, boolean needCheckColumnPriv, SessionVariable sv,
            DirectoryLister directoryLister, ScanContext scanContext) {
        super(id, desc, planNodeName, statisticalType, scanContext, needCheckColumnPriv, sv);
        hmsTable = (HMSExternalTable) desc.getTable();
        brokerName = hmsTable.getCatalog().bindBrokerName();
        this.directoryLister = directoryLister;
    }

    public void setSelectedPartitions(SelectedPartitions selectedPartitions) {
        this.selectedPartitions = selectedPartitions;
        setHasPartitionPredicate(selectedPartitions != null && selectedPartitions.hasPartitionPredicate);
    }

    @Override
    protected void doInitialize() throws UserException {
        super.doInitialize();

        if (hmsTable.isHiveTransactionalTable()) {
            markTransactionalHiveScanParams(params);
            this.hiveTransaction = new HiveTransaction(DebugUtil.printId(ConnectContext.get().queryId()),
                    ConnectContext.get().getQualifiedUser(), hmsTable, hmsTable.isFullAcidTable());
            Env.getCurrentHiveTransactionMgr().register(hiveTransaction);
            skipCheckingAcidVersionFile = sessionVariable.skipCheckingAcidVersionFile;
        }
    }

    static void markTransactionalHiveScanParams(TFileScanRangeParams scanParams) {
        // BE selects the scanner before remote batch splits are fetched, so expose the table format
        // in scan-level params as well as in each range.
        TTableFormatFileDesc tableFormatParams = new TTableFormatFileDesc();
        tableFormatParams.setTableFormatType(TableFormatType.TRANSACTIONAL_HIVE.value());
        scanParams.setTableFormatParams(tableFormatParams);
    }

    protected List<HivePartition> getPartitions() throws AnalysisException {
        long startTime = System.currentTimeMillis();
        List<HivePartition> resPartitions = Lists.newArrayList();
        try {
            HiveExternalMetaCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                    .hive(hmsTable.getCatalog().getId());
            List<Type> partitionColumnTypes =
                    hmsTable.getPartitionColumnTypes(MvccUtil.getSnapshotFromContext(hmsTable));
            if (!partitionColumnTypes.isEmpty()) {
                // partitioned table
                Collection<PartitionItem> partitionItems;
                // partitions has benn pruned by Nereids, in PruneFileScanPartition,
                // so just use the selected partitions.
                this.totalPartitionNum = selectedPartitions.totalPartitionNum;
                partitionItems = selectedPartitions.selectedPartitions.values();
                Preconditions.checkNotNull(partitionItems);
                this.selectedPartitionNum = partitionItems.size();

                // get partitions from cache
                List<List<String>> partitionValuesList = Lists.newArrayListWithCapacity(partitionItems.size());
                for (PartitionItem item : partitionItems) {
                    partitionValuesList.add(
                            ((ListPartitionItem) item).getItems().get(0).getPartitionValuesAsStringListForHive());
                }
                resPartitions = cache.getAllPartitionsWithCache(hmsTable, partitionValuesList);
            } else {
                // non partitioned table, create a dummy partition to save location and inputformat,
                // so that we can unify the interface.
                HivePartition dummyPartition = new HivePartition(hmsTable.getOrBuildNameMapping(), true,
                        hmsTable.getRemoteTable().getSd().getInputFormat(),
                        hmsTable.getRemoteTable().getSd().getLocation(), null, Maps.newHashMap());
                this.totalPartitionNum = 1;
                this.selectedPartitionNum = 1;
                resPartitions.add(dummyPartition);
            }
            if (ConnectContext.get().getExecutor() != null) {
                getSummaryProfile().addExternalTableGetPartitionsTime(System.currentTimeMillis() - startTime);
                getSummaryProfile().setGetPartitionsFinishTime();
            }
            return resPartitions;
        } catch (RuntimeException e) {
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetPartitionsTime(System.currentTimeMillis() - startTime);
            }
            throw e;
        }
    }

    @Override
    public List<Split> getSplits(int numBackends) throws UserException {
        long start = System.currentTimeMillis();
        try {
            if (!partitionInit) {
                prunedPartitions = getPartitions();
                partitionInit = true;
            }
            HiveExternalMetaCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                    .hive(hmsTable.getCatalog().getId());
            String bindBrokerName = hmsTable.getCatalog().bindBrokerName();
            List<Split> allFiles = Lists.newArrayList();
            getFileSplitByPartitions(cache, prunedPartitions, allFiles, bindBrokerName, numBackends, false);
            if (ConnectContext.get().getExecutor() != null) {
                ConnectContext.get().getExecutor().getSummaryProfile().setGetPartitionFilesFinishTime();
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("get #{} files for table: {}.{}, cost: {} ms",
                        allFiles.size(), hmsTable.getDbName(), hmsTable.getName(),
                        (System.currentTimeMillis() - start));
            }
            return allFiles;
        } catch (Throwable t) {
            LOG.warn("get file split failed for table: {}", hmsTable.getName(), t);
            throw createSplitPlanningException(t);
        }
    }

    private UserException createSplitPlanningException(Throwable cause) {
        return new UserException("get file split failed for table: " + hmsTable.getName()
                + ", err: " + Util.getRootCauseMessage(cause), cause);
    }

    @Override
    protected SplitAssignment createSplitAssignment(Map<String, String> properties,
            List<String> partitionKeys, boolean admission) {
        return new SplitAssignment(backendPolicy, this, this::splitToScanRange, properties,
                partitionKeys, admission, sessionVariable.getSplitBatchSize(),
                sessionVariable.getSplitQueueCapacity());
    }

    @Override
    public void startSplit(int numBackends) throws UserException {
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        if (statement != null) {
            StmtExecutor executor = context.getExecutor();
            statement.getOrRegisterStatementResource(this, () -> (Closeable) () -> {
                // A deferred Flight query still fetches splits after statement handling ends.
                // Its coordinator owns cleanup; abandoned planning and EXPLAIN stop here.
                if (executor == null || !executor.isDeferredForArrowFlight()) {
                    stop();
                }
            });
        }
        int partitionCount = partitionInit ? prunedPartitions.size() : (int) selectedPartitionNum;
        splitAssignment.setTotalPartitions(partitionCount);
        if (partitionCount == 0) {
            splitAssignment.finishSchedule();
            return;
        }
        HiveExternalMetaCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                .hive(hmsTable.getCatalog().getId());
        Executor executor = getSplitTaskExecutor();
        HMSExternalCatalog catalog = (HMSExternalCatalog) hmsTable.getCatalog();
        String broker = catalog.bindBrokerName();
        // Without the file cache, the eager path listed partitions concurrently. Keep that overlap.
        boolean parallelListing = !fileCountBatch || Config.max_external_file_cache_num <= 0;
        int configuredProducers = sessionVariable.getSplitProducerParallelism();
        int producerLimit = configuredProducers > 0
                ? Math.min(configuredProducers, Config.max_external_cache_loader_thread_pool_size)
                : Config.max_external_cache_loader_thread_pool_size;
        int producers = parallelListing ? Math.min(partitionCount, producerLimit) : 1;
        // Listing concurrency is independent of the directory claim size. Small selections must leave
        // work for the other producers; larger scans still amortize claims up to the configured batch.
        int partitionsPerProducer = Math.min(sessionVariable.splitPartitionBatchSize,
                (partitionCount - 1) / producers + 1);
        if (!partitionInit) {
            NameMapping mapping = hmsTable.getOrBuildNameMapping();
            List<PartitionItem> items = new ArrayList<>(selectedPartitions.selectedPartitions.values());
            // Convert only a requested metadata batch, retaining the pruning view selected by this query.
            List<List<String>> values = new AbstractList<List<String>>() {
                @Override
                public List<String> get(int index) {
                    return ((ListPartitionItem) items.get(index)).getItems().get(0)
                            .getPartitionValuesAsStringListForHive();
                }

                @Override
                public int size() {
                    return items.size();
                }
            };
            SummaryProfile profile = getSummaryProfile();
            partitionBatchLoader = new HivePartitionBatchLoader(getMetadataTaskExecutor(),
                    splitAssignment::needMoreSplit, values,
                    catalog.getClient().getPartitionBatchSize(), producers,
                    batch -> cache.getCachedPartitions(mapping, batch), batch -> {
                        long start = System.currentTimeMillis();
                        try {
                            return cache.getExistingPartitionsWithCache(mapping, batch, this::checkSplitEnumeration);
                        } finally {
                            if (profile != null) {
                                profile.addExternalTableGetPartitionsTime(System.currentTimeMillis() - start);
                            }
                        }
                    });
            splitAssignment.addCloseable(partitionBatchLoader);
        }
        AtomicInteger nextPartition = new AtomicInteger();
        long started = System.currentTimeMillis();
        if (!usesCountFileSplitPolicy()) {
            startSplitProducers(cache, executor, broker, numBackends, producers,
                    partitionsPerProducer, nextPartition, null, started);
            return;
        }
        int parallelism = sessionVariable.getParallelExecInstanceNum(scanContext.getClusterName());
        CountSplitPlan countPlan = new CountSplitPlan();
        splitAssignment.addCloseable(countPlan);
        AtomicInteger remaining = new AtomicInteger(producers);
        // The count policy needs only a scan-wide lower bound. Reuse the same cancellable workers
        // and singleton partition loads, then publish one decision before starting range producers.
        for (int i = 0; i < producers; i++) {
            SplitProducer.BatchSource source = createCountPrefetchSource(
                    countPlan, cache, broker, parallelism, numBackends, nextPartition);
            new SplitProducer(splitAssignment, executor, source, failure -> {
                if (failure != null) {
                    closePartitionBatchLoader();
                }
                if (remaining.decrementAndGet() == 0) {
                    if (splitAssignment.needMoreSplit()) {
                        countPlan.needSplit = FileSplitter.needSplitForCountPushdown(
                                parallelism, numBackends, countPlan.fileCount.get());
                        startSplitProducers(cache, executor, broker, numBackends,
                                producers, partitionsPerProducer, nextPartition, countPlan, started);
                    } else {
                        closeCountSplitPlan(countPlan);
                        closePartitionBatchLoader();
                        splitAssignment.finishSchedule();
                    }
                }
            }, this::createSplitPlanningException).start();
        }
    }

    private SplitProducer.BatchSource createCountPrefetchSource(CountSplitPlan plan, HiveExternalMetaCache cache,
            String broker, int parallelism, int numBackends, AtomicInteger nextPartition) {
        return new SplitProducer.BatchSource() {
            private CompletableFuture<Void> blocked;
            private boolean finished;

            @Override
            public CompletableFuture<Void> isBlocked() {
                return finished ? null : blocked;
            }

            @Override
            public List<Split> getNextBatch() throws IOException, UserException {
                blocked = null;
                if (partitionBatchLoader == null) {
                    prefetchCountFiles(plan, cache, broker, parallelism, numBackends, nextPartition);
                } else {
                    while (splitAssignment.needMoreSplit() && FileSplitter.needSplitForCountPushdown(
                            parallelism, numBackends, plan.fileCount.get())) {
                        List<HivePartition> batch = partitionBatchLoader.take(1);
                        if (batch.isEmpty()) {
                            CompletableFuture<Void> dependency = partitionBatchLoader.isBlocked();
                            if (dependency != null) {
                                blocked = CompletableFuture.anyOf(dependency, plan.enoughFiles)
                                        .thenApply(unused -> null);
                                return Collections.emptyList();
                            }
                            if (partitionBatchLoader.isFinished()) {
                                break;
                            }
                            continue;
                        }
                        for (FileCacheValue value : getFileCachesByPartitions(cache, batch, broker, true)) {
                            if (value.getFiles() != null && !value.getFiles().isEmpty()) {
                                plan.prefetched.add(value);
                                plan.fileCount.addAndGet(value.getFiles().size());
                            }
                        }
                        if (!FileSplitter.needSplitForCountPushdown(parallelism, numBackends, plan.fileCount.get())) {
                            plan.enoughFiles.complete(null);
                        }
                    }
                }
                finished = true;
                return Collections.emptyList();
            }
        };
    }

    private void prefetchCountFiles(CountSplitPlan plan, HiveExternalMetaCache cache, String broker,
            int parallelism, int numBackends, AtomicInteger nextPartition)
            throws IOException, UserException {
        while (splitAssignment.needMoreSplit()
                && FileSplitter.needSplitForCountPushdown(parallelism, numBackends, plan.fileCount.get())) {
            int index = nextPartition.getAndIncrement();
            if (index >= prunedPartitions.size()) {
                return;
            }
            List<FileCacheValue> loaded = getFileCachesByPartitions(cache,
                    Collections.singletonList(prunedPartitions.get(index)), broker, true);
            for (FileCacheValue value : loaded) {
                if (value.getFiles() != null && !value.getFiles().isEmpty()) {
                    plan.prefetched.add(value);
                    plan.fileCount.addAndGet(value.getFiles().size());
                }
            }
        }
    }

    private static class CountSplitPlan implements Closeable {
        private final ConcurrentLinkedQueue<FileCacheValue> prefetched = new ConcurrentLinkedQueue<>();
        private final AtomicLong fileCount = new AtomicLong();
        private final CompletableFuture<Void> enoughFiles = new CompletableFuture<>();
        private boolean needSplit;

        @Override
        public void close() {
            prefetched.clear();
            enoughFiles.complete(null);
        }
    }

    private void closeCountSplitPlan(CountSplitPlan plan) {
        splitAssignment.removeCloseable(plan);
        plan.close();
    }

    private void closePartitionBatchLoader() {
        if (partitionBatchLoader != null) {
            splitAssignment.removeCloseable(partitionBatchLoader);
            partitionBatchLoader.close();
        }
    }

    private void startSplitProducers(HiveExternalMetaCache cache, Executor executor, String broker,
            int numBackends, int producers, int partitionsPerProducer,
            AtomicInteger nextPartition, CountSplitPlan countPlan, long started) {
        AtomicInteger remaining = new AtomicInteger(producers);
        for (int i = 0; i < producers; i++) {
            SplitProducer.BatchSource source = createSplitBatchSource(cache, nextPartition, broker, numBackends,
                    countPlan, partitionsPerProducer);
            new SplitProducer(splitAssignment, executor, source, failure -> {
                try {
                    if (failure != null) {
                        closePartitionBatchLoader();
                    }
                } finally {
                    if (remaining.decrementAndGet() == 0) {
                        if (countPlan != null) {
                            closeCountSplitPlan(countPlan);
                        }
                        closePartitionBatchLoader();
                        if (getSummaryProfile() != null) {
                            getSummaryProfile().addExternalTableGetPartitionFilesTime(
                                    System.currentTimeMillis() - started);
                        }
                        splitAssignment.finishSchedule();
                    }
                }
            }, this::createSplitPlanningException).start();
        }
    }

    SplitProducer.BatchSource createSplitBatchSource(HiveExternalMetaCache cache, AtomicInteger nextPartition,
            String broker, int numBackends) {
        return createSplitBatchSource(cache, nextPartition, broker, numBackends, null,
                sessionVariable.splitPartitionBatchSize);
    }

    private SplitProducer.BatchSource createSplitBatchSource(HiveExternalMetaCache cache, AtomicInteger nextPartition,
            String broker, int numBackends, CountSplitPlan countPlan, int partitionsPerProducer) {
        return new SplitProducer.BatchSource() {
            private Iterator<HivePartition> partitions = Collections.emptyIterator();
            private Iterator<FileCacheValue> fileCaches = Collections.emptyIterator();
            private HiveFileIterator files;
            private Iterator<Split> ranges = Collections.emptyIterator();
            private FileCacheValue currentCache;
            private long targetSize;
            private boolean needSplit;
            private long partitionSplitCount;
            private CompletableFuture<Void> blockedOnPartitions;

            @Override
            public CompletableFuture<Void> isBlocked() {
                if (partitionBatchLoader == null || ranges.hasNext() || files != null || fileCaches.hasNext()
                        || partitions.hasNext() || countPlan != null && !countPlan.prefetched.isEmpty()) {
                    return null;
                }
                return blockedOnPartitions != null ? blockedOnPartitions : partitionBatchLoader.isBlocked();
            }

            @Override
            public List<Split> getNextBatch() throws IOException, UserException {
                blockedOnPartitions = null;
                List<Split> batch = SplitProducer.newBatch(splitAssignment.getSplitBatchSize());
                while (batch.size() < splitAssignment.getSplitBatchSize() && splitAssignment.needMoreSplit()) {
                    if (ranges.hasNext()) {
                        batch.add(ranges.next());
                        partitionSplitCount++;
                        continue;
                    }
                    if (!loadNextFileRanges()) {
                        break;
                    }
                }
                updatePartitionSplitEstimate();
                return batch;
            }

            private void updatePartitionSplitEstimate() {
                numSplitsPerPartition.accumulateAndGet(
                        (int) Math.min(Integer.MAX_VALUE, partitionSplitCount), Math::max);
            }

            private boolean loadNextFileRanges() throws IOException, UserException {
                while (splitAssignment.needMoreSplit()) {
                    if (files != null && files.hasNext()) {
                        // A cold cursor initializes metadata on its first pull; reuse it for this partition.
                        if (currentCache == null) {
                            currentCache = files.metadata();
                        }
                        HiveExternalMetaCache.HiveFileStatus file = files.next();
                        if (countPlan == null) {
                            splitAssignment.recordFileEnumeration(0, 1);
                        }
                        ranges = fileSplitter.splitFileIterator(file.getPath(), targetSize,
                                file.getBlockLocations(), file.getLength(), file.getModificationTime(),
                                currentCache.isSplittable() && needSplit, currentCache.getPartitionValues(),
                                new HiveSplitCreator(currentCache.getAcidInfo()));
                        return true;
                    }
                    if (files != null && countPlan == null) {
                        splitAssignment.recordFileEnumeration(1, 0);
                    }
                    closeFiles();
                    if (fileCaches.hasNext()) {
                        currentCache = fileCaches.next();
                        files = HiveFileIterator.of(currentCache);
                        continue;
                    }
                    // One producer batch can span partitions, and one partition can span batches.
                    // Publish its accumulated count before moving to the next selected partition.
                    updatePartitionSplitEstimate();
                    partitionSplitCount = 0;
                    FileCacheValue prefetched = countPlan == null ? null : countPlan.prefetched.poll();
                    List<FileCacheValue> loaded;
                    if (prefetched != null) {
                        loaded = Collections.singletonList(prefetched);
                    } else {
                        HivePartition partition;
                        if (partitionBatchLoader != null) {
                            if (!partitions.hasNext()) {
                                partitions = partitionBatchLoader.take(partitionsPerProducer).iterator();
                                if (!partitions.hasNext()) {
                                    blockedOnPartitions = partitionBatchLoader.isBlocked();
                                    if (blockedOnPartitions == null && !partitionBatchLoader.isFinished()) {
                                        continue;
                                    }
                                    return false;
                                }
                            }
                            partition = partitions.next();
                        } else {
                            int index = nextPartition.getAndIncrement();
                            if (index >= prunedPartitions.size()) {
                                return false;
                            }
                            partition = prunedPartitions.get(index);
                        }
                        if (countPlan == null) {
                            files = cache.openFiles(partition, Config.max_external_file_cache_num > 0,
                                    directoryLister, hmsTable,
                                    () -> !splitAssignment.needMoreSplit() || Thread.currentThread().isInterrupted());
                            targetSize = determineTargetFileSplitSize(Collections.emptyList(), true);
                            needSplit = true;
                            continue;
                        }
                        loaded = getFileCachesByPartitions(cache,
                                Collections.singletonList(partition), broker, true);
                    }
                    targetSize = determineTargetFileSplitSize(loaded, true);
                    needSplit = countPlan == null ? needSplitFiles(loaded, numBackends) : countPlan.needSplit;
                    fileCaches = loaded.iterator();
                }
                return false;
            }

            private void closeFiles() throws IOException {
                HiveFileIterator currentFiles = files;
                files = null;
                currentCache = null;
                if (currentFiles != null) {
                    currentFiles.close();
                }
            }

            @Override
            public void close() throws IOException {
                partitions = Collections.emptyIterator();
                ranges = Collections.emptyIterator();
                try {
                    closeFiles();
                } finally {
                    fileCaches = Collections.emptyIterator();
                    if (partitionBatchLoader != null) {
                        partitionBatchLoader.readerClosed();
                    }
                }
            }
        };
    }

    @Override
    public boolean isBatchMode() {
        if (batchMode == null) {
            batchMode = selectBatchMode();
        }
        return batchMode;
    }

    private boolean selectBatchMode() {
        if (!isBatchModeEnabled()
                || hmsTable.isHiveTransactionalTable()) {
            return false;
        }
        if (!partitionInit) {
            try {
                if (!hmsTable.getPartitionColumnTypes(MvccUtil.getSnapshotFromContext(hmsTable)).isEmpty()) {
                    totalPartitionNum = selectedPartitions.totalPartitionNum;
                    selectedPartitionNum = selectedPartitions.selectedPartitions.size();
                    int threshold = sessionVariable.getNumPartitionsInBatchMode();
                    if (threshold >= 0 && selectedPartitionNum >= threshold) {
                        return true;
                    }
                }
                prunedPartitions = getPartitions();
            } catch (Exception e) {
                return false;
            }
            partitionInit = true;
        }
        int partitionThreshold = sessionVariable.getNumPartitionsInBatchMode();
        if (partitionThreshold >= 0 && prunedPartitions.size() >= partitionThreshold) {
            return true;
        }
        int fileThreshold = sessionVariable.getNumFilesInBatchMode();
        if (fileThreshold < 0) {
            return false;
        }
        HiveExternalMetaCache cache = Env.getCurrentEnv().getExtMetaCacheMgr()
                .hive(hmsTable.getCatalog().getId());
        estimatedFileCount = cache.getCachedFileCount(prunedPartitions);
        if (estimatedFileCount < 0 || estimatedFileCount >= fileThreshold) {
            fileCountBatch = true;
            estimatedFileCount = estimatedFileCount < 0 ? Math.max(1, fileThreshold) : estimatedFileCount;
            return true;
        }
        return false;
    }

    @Override
    public int numApproximateSplits() {
        long estimate = fileCountBatch ? estimatedFileCount
                : (long) numSplitsPerPartition.get() * (partitionInit ? prunedPartitions.size() : selectedPartitionNum);
        return (int) Math.min(Integer.MAX_VALUE, estimate);
    }

    private void updateNumSplitsPerPartition(List<Split> splits) {
        // Scheduling batches contain several partitions; extrapolate the largest single partition.
        Map<List<String>, Integer> partitionSplitCounts = Maps.newHashMap();
        int maxSplitCount = 0;
        for (Split split : splits) {
            int count = partitionSplitCounts.merge(((FileSplit) split).getPartitionValues(), 1, Integer::sum);
            maxSplitCount = Math.max(maxSplitCount, count);
        }
        numSplitsPerPartition.accumulateAndGet(maxSplitCount, Math::max);
    }

    private void getFileSplitByPartitions(HiveExternalMetaCache cache, List<HivePartition> partitions,
            List<Split> allFiles, String bindBrokerName, int numBackends,
            boolean isBatchMode) throws IOException, UserException {
        List<FileCacheValue> fileCaches = getFileCachesByPartitions(cache, partitions, bindBrokerName, isBatchMode);
        long targetFileSplitSize = determineTargetFileSplitSize(fileCaches, isBatchMode);
        if (tableSample != null) {
            List<HiveExternalMetaCache.HiveFileStatus> hiveFileStatuses = selectFiles(fileCaches);
            splitAllFiles(allFiles, hiveFileStatuses, targetFileSplitSize);
            return;
        }

        /**
         * If a table-level COUNT(*) is pushed down,
         * we don't need to split the file because for parquet/orc format, only metadata is read.
         * If we split the file, we will read metadata of a file multiple times, which is not efficient.
         *
         * - Hive Full Acid Transactional Table may need merge on read, so do not apply this optimization.
         * - If the file format is not parquet/orc, eg, text, we need to split the file to increase the parallelism.
         */
        boolean needSplit = needSplitFiles(fileCaches, numBackends);

        for (HiveExternalMetaCache.FileCacheValue fileCacheValue : fileCaches) {
            if (fileCacheValue.getFiles() == null) {
                continue;
            }
            boolean isSplittable = fileCacheValue.isSplittable();

            for (HiveExternalMetaCache.HiveFileStatus status : fileCacheValue.getFiles()) {
                allFiles.addAll(fileSplitter.splitFile(
                        status.getPath(),
                        targetFileSplitSize,
                        status.getBlockLocations(),
                        status.getLength(),
                        status.getModificationTime(),
                        isSplittable && needSplit,
                        fileCacheValue.getPartitionValues(),
                        new HiveSplitCreator(fileCacheValue.getAcidInfo())));
            }
        }
    }

    private void checkSplitEnumeration() {
        if (!splitAssignment.needMoreSplit()) {
            throw new CancellationException("Hive split enumeration stopped");
        }
    }

    private List<FileCacheValue> getFileCachesByPartitions(HiveExternalMetaCache cache,
            List<HivePartition> partitions, String bindBrokerName, boolean isBatchMode)
            throws IOException, UserException {
        List<FileCacheValue> fileCaches;
        long startTime = System.currentTimeMillis();
        if (hiveTransaction != null) {
            try {
                fileCaches = getFileSplitByTransaction(cache, partitions, bindBrokerName);
            } catch (Exception e) {
                // Release shared load (getValidWriteIds acquire Lock).
                // If no exception is throw, the lock will be released when `finalizeQuery()`.
                Env.getCurrentHiveTransactionMgr().deregister(hiveTransaction.getQueryId());
                throw e;
            }
        } else {
            boolean withCache = Config.max_external_file_cache_num > 0;
            if (isBatchMode || !withCache) {
                // Batch mode bounds FE memory by retaining only the partitions currently in flight.
                // Keeping every completed partition in the statement cache would materialize the
                // full scan again and defeat that bound. When the global file cache is disabled,
                // statement retention must not become an uncapped replacement for that memory fence.
                fileCaches = isBatchMode && splitAssignment != null
                        ? cache.getFilesByPartitions(partitions, withCache, false,
                                directoryLister, hmsTable, this::checkSplitEnumeration)
                        : cache.getFilesByPartitions(partitions, withCache, partitions.size() > 1,
                                directoryLister, hmsTable);
            } else {
                List<FileCacheValue> currentFileCaches = cache.getFilesByPartitions(partitions, true,
                        partitions.size() > 1, directoryLister, hmsTable);
                HiveFileScanTaskCacheKey cacheKey = new HiveFileScanTaskCacheKey(
                        hmsTable.getCatalog().getId(), hmsTable.getId(), partitions,
                        cache.getFileCacheInvalidationGeneration(hmsTable.getCatalog().getId()), currentFileCaches);
                try {
                    fileCaches = getOrLoadExternalScanTasks(cacheKey,
                            ignored -> currentFileCaches,
                            this::retainedHiveFileCount,
                            StatementContext.ExternalScanTaskCache.WeightBudget.TASK_COUNT,
                            maxRetainedExternalScanTasks, maxRetainedExternalScanTasks, false);
                } catch (IOException | UserException e) {
                    throw e;
                } catch (Exception e) {
                    throw new IOException("Failed to list Hive files", e);
                }
            }
        }
        if (isBatchMode && splitAssignment != null) {
            long files = fileCaches.stream().mapToLong(value -> value.getFiles() == null
                    ? 0 : value.getFiles().size()).sum();
            splitAssignment.recordFileEnumeration(partitions.size(), files);
        }
        if (!isBatchMode && getSummaryProfile() != null) {
            getSummaryProfile().addExternalTableGetPartitionFilesTime(System.currentTimeMillis() - startTime);
        }

        return fileCaches;
    }

    private boolean needSplitFiles(List<FileCacheValue> fileCaches, int numBackends) throws UserException {
        boolean needSplit = true;
        if (usesCountFileSplitPolicy()) {
            int totalFileNum = 0;
            for (FileCacheValue fileCacheValue : fileCaches) {
                if (fileCacheValue.getFiles() != null) {
                    totalFileNum += fileCacheValue.getFiles().size();
                }
            }
            int parallelNum = sessionVariable.getParallelExecInstanceNum(scanContext.getClusterName());
            needSplit = FileSplitter.needSplitForCountPushdown(parallelNum, numBackends, totalFileNum);
        }
        return needSplit;
    }

    private boolean usesCountFileSplitPolicy() throws UserException {
        return isTableLevelCountStarPushdown()
                && !(hmsTable.isHiveTransactionalTable() && hmsTable.isFullAcidTable());
    }

    private long retainedHiveFileCount(List<FileCacheValue> fileCaches) {
        long fileCount = fileCaches.size();
        for (FileCacheValue fileCache : fileCaches) {
            if (fileCache.getFiles() != null) {
                fileCount += fileCache.getFiles().size();
                if (fileCount > maxRetainedExternalScanTasks) {
                    return maxRetainedExternalScanTasks + 1;
                }
            }
        }
        return Math.max(1, fileCount);
    }

    private long determineTargetFileSplitSize(List<FileCacheValue> fileCaches,
            boolean isBatchMode) throws UserException {
        long fallbackSize;
        if (sessionVariable.getFileSplitSize() > 0) {
            fallbackSize = sessionVariable.getFileSplitSize();
        } else if (isBatchMode) {
            // Hive batch split mode returns 0 so FileSplitter determines the legacy split size.
            fallbackSize = 0;
        } else {
            long totalFileSize = 0;
            boolean exceedInitialThreshold = false;
            for (HiveExternalMetaCache.FileCacheValue fileCacheValue : fileCaches) {
                if (fileCacheValue.getFiles() == null) {
                    continue;
                }
                for (HiveExternalMetaCache.HiveFileStatus status : fileCacheValue.getFiles()) {
                    totalFileSize += status.getLength();
                    if (!exceedInitialThreshold
                            && totalFileSize >= sessionVariable.getMaxSplitSize()
                                    * sessionVariable.getMaxInitialSplitNum()) {
                        exceedInitialThreshold = true;
                    }
                }
            }
            fallbackSize = exceedInitialThreshold
                    ? sessionVariable.getMaxSplitSize() : sessionVariable.getMaxInitialSplitSize();
            fallbackSize = applyMaxFileSplitNumLimit(fallbackSize, totalFileSize);
        }
        boolean supportsBeSplit = !hmsTable.isHiveTransactionalTable() && !isTableLevelCountStarPushdown();
        return selectFeSplitSizeForBe(fallbackSize, getFileFormatType(), supportsBeSplit);
    }

    private void splitAllFiles(List<Split> allFiles,
                               List<HiveExternalMetaCache.HiveFileStatus> hiveFileStatuses,
            long realFileSplitSize) throws IOException {
        for (HiveExternalMetaCache.HiveFileStatus status : hiveFileStatuses) {
            allFiles.addAll(fileSplitter.splitFile(
                    status.getPath(),
                    realFileSplitSize,
                    status.getBlockLocations(),
                    status.getLength(),
                    status.getModificationTime(),
                    status.isSplittable(),
                    status.getPartitionValues(),
                    new HiveSplitCreator(status.getAcidInfo())));
        }
    }

    private List<HiveExternalMetaCache.HiveFileStatus> selectFiles(List<FileCacheValue> inputCacheValue) {
        List<Pair<HiveExternalMetaCache.HiveFileStatus, FileCacheValue>> filesWithCacheValue =
                Lists.newArrayList();
        long totalSize = 0;
        for (FileCacheValue value : inputCacheValue) {
            for (HiveExternalMetaCache.HiveFileStatus file : value.getFiles()) {
                filesWithCacheValue.add(Pair.of(file, value));
                totalSize += file.getLength();
            }
        }
        long sampleSize = 0;
        if (tableSample.isPercent()) {
            sampleSize = totalSize * tableSample.getSampleValue() / 100;
        } else {
            long estimatedRowSize = 0;
            for (Column column : hmsTable.getFullSchema()) {
                estimatedRowSize += column.getDataType().getSlotSize();
            }
            sampleSize = estimatedRowSize * tableSample.getSampleValue();
        }
        long selectedSize = 0;
        Collections.shuffle(filesWithCacheValue, new Random(tableSample.getSeek()));
        List<HiveExternalMetaCache.HiveFileStatus> selectedFiles = Lists.newArrayList();
        for (Pair<HiveExternalMetaCache.HiveFileStatus, FileCacheValue> fileWithCacheValue
                : filesWithCacheValue) {
            HiveExternalMetaCache.HiveFileStatus file = fileWithCacheValue.first;
            selectedFiles.add(copyFileStatus(file, fileWithCacheValue.second));
            selectedSize += file.getLength();
            if (selectedSize >= sampleSize) {
                break;
            }
        }
        return selectedFiles;
    }

    private HiveExternalMetaCache.HiveFileStatus copyFileStatus(
            HiveExternalMetaCache.HiveFileStatus file, FileCacheValue cacheValue) {
        HiveExternalMetaCache.HiveFileStatus copy = new HiveExternalMetaCache.HiveFileStatus();
        copy.setBlockLocations(file.getBlockLocations());
        copy.setPath(file.getPath());
        copy.setLength(file.getLength());
        copy.setBlockSize(file.getBlockSize());
        copy.setModificationTime(file.getModificationTime());
        copy.setSplittable(cacheValue.isSplittable());
        copy.setPartitionValues(cacheValue.getPartitionValues());
        copy.setAcidInfo(cacheValue.getAcidInfo());
        return copy;
    }

    private static final class HiveFileScanTaskCacheKey
            implements ExternalScanTaskCacheKey<FileCacheValue> {
        private final long catalogId;
        private final long tableId;
        private final List<HivePartitionCacheKey> partitions;
        private final long fileCacheInvalidationGeneration;
        private final List<Long> fileCacheValueGenerations;

        private HiveFileScanTaskCacheKey(long catalogId, long tableId, List<HivePartition> partitions,
                long fileCacheInvalidationGeneration, List<FileCacheValue> fileCaches) {
            this.catalogId = catalogId;
            this.tableId = tableId;
            this.partitions = partitions.stream()
                    .map(HivePartitionCacheKey::new)
                    .collect(Collectors.toList());
            this.fileCacheInvalidationGeneration = fileCacheInvalidationGeneration;
            this.fileCacheValueGenerations = fileCaches.stream()
                    .map(FileCacheValue::getCacheGeneration)
                    .collect(Collectors.toList());
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof HiveFileScanTaskCacheKey)) {
                return false;
            }
            HiveFileScanTaskCacheKey that = (HiveFileScanTaskCacheKey) object;
            return catalogId == that.catalogId
                    && tableId == that.tableId
                    && fileCacheInvalidationGeneration == that.fileCacheInvalidationGeneration
                    && fileCacheValueGenerations.equals(that.fileCacheValueGenerations)
                    && partitions.equals(that.partitions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(catalogId, tableId, partitions, fileCacheInvalidationGeneration,
                    fileCacheValueGenerations);
        }
    }

    private static final class HivePartitionCacheKey {
        private final String inputFormat;
        private final String path;
        private final List<String> partitionValues;

        private HivePartitionCacheKey(HivePartition partition) {
            this.inputFormat = partition.getInputFormat();
            this.path = partition.getPath();
            this.partitionValues = partition.getPartitionValues() == null
                    ? null : Collections.unmodifiableList(new ArrayList<>(partition.getPartitionValues()));
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof HivePartitionCacheKey)) {
                return false;
            }
            HivePartitionCacheKey that = (HivePartitionCacheKey) object;
            return Objects.equals(inputFormat, that.inputFormat)
                    && Objects.equals(path, that.path)
                    && Objects.equals(partitionValues, that.partitionValues);
        }

        @Override
        public int hashCode() {
            return Objects.hash(inputFormat, path, partitionValues);
        }
    }

    private List<FileCacheValue> getFileSplitByTransaction(HiveExternalMetaCache cache, List<HivePartition> partitions,
                                                           String bindBrokerName) {
        for (HivePartition partition : partitions) {
            if (partition.getPartitionValues() == null || partition.getPartitionValues().isEmpty()) {
                // this is unpartitioned table.
                continue;
            }
            hiveTransaction.addPartition(partition.getPartitionName(hmsTable.getPartitionColumns()));
        }
        Map<String, String> txnValidIds = hiveTransaction.getValidWriteIds(
                ((HMSExternalCatalog) hmsTable.getCatalog()).getClient());

        return cache.getFilesByTransaction(partitions, txnValidIds, hiveTransaction.isFullAcid(), bindBrokerName);
    }

    @Override
    public List<String> getPathPartitionKeys() {
        return hmsTable.getRemoteTable().getPartitionKeys().stream()
                .map(FieldSchema::getName).filter(partitionKey -> !"".equals(partitionKey))
                .map(String::toLowerCase).collect(Collectors.toList());
    }

    @Override
    public TableIf getTargetTable() {
        return hmsTable;
    }

    @Override
    public TFileFormatType getFileFormatType() throws UserException {
        return hmsTable.getFileFormatType(sessionVariable);
    }

    @Override
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
        if (split instanceof  HiveSplit) {
            HiveSplit hiveSplit = (HiveSplit) split;
            if (hiveSplit.isACID()) {
                hiveSplit.setTableFormatType(TableFormatType.TRANSACTIONAL_HIVE);
                TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
                tableFormatFileDesc.setTableFormatType(hiveSplit.getTableFormatType().value());
                AcidInfo acidInfo = (AcidInfo) hiveSplit.getInfo();
                TTransactionalHiveDesc transactionalHiveDesc = new TTransactionalHiveDesc();
                transactionalHiveDesc.setPartition(acidInfo.getPartitionLocation());
                List<TTransactionalHiveDeleteDeltaDesc> deleteDeltaDescs = new ArrayList<>();
                for (DeleteDeltaInfo deleteDeltaInfo : acidInfo.getDeleteDeltas()) {
                    TTransactionalHiveDeleteDeltaDesc deleteDeltaDesc = new TTransactionalHiveDeleteDeltaDesc();
                    deleteDeltaDesc.setDirectoryLocation(deleteDeltaInfo.getDirectoryLocation());
                    deleteDeltaDesc.setFileNames(deleteDeltaInfo.getFileNames());
                    deleteDeltaDescs.add(deleteDeltaDesc);
                }
                transactionalHiveDesc.setDeleteDeltas(deleteDeltaDescs);
                tableFormatFileDesc.setTransactionalHiveParams(transactionalHiveDesc);
                tableFormatFileDesc.setTableLevelRowCount(-1);
                rangeDesc.setTableFormatParams(tableFormatFileDesc);
            } else {
                TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
                tableFormatFileDesc.setTableFormatType(TableFormatType.HIVE.value());
                tableFormatFileDesc.setTableLevelRowCount(-1);
                rangeDesc.setTableFormatParams(tableFormatFileDesc);
            }
        }
    }

    @Override
    protected List<String> getDeleteFiles(TFileRangeDesc rangeDesc) {
        List<String> deleteFiles = new ArrayList<>();
        if (rangeDesc == null || !rangeDesc.isSetTableFormatParams()) {
            return deleteFiles;
        }
        TTableFormatFileDesc tableFormatParams = rangeDesc.getTableFormatParams();
        if (tableFormatParams == null || !tableFormatParams.isSetTransactionalHiveParams()) {
            return deleteFiles;
        }
        TTransactionalHiveDesc hiveParams = tableFormatParams.getTransactionalHiveParams();
        if (hiveParams == null || !hiveParams.isSetDeleteDeltas()) {
            return deleteFiles;
        }
        List<TTransactionalHiveDeleteDeltaDesc> deleteDeltas = hiveParams.getDeleteDeltas();
        if (deleteDeltas == null) {
            return deleteFiles;
        }
        // Format: {directory_location}/{file_name}
        for (TTransactionalHiveDeleteDeltaDesc deleteDelta : deleteDeltas) {
            if (deleteDelta != null && deleteDelta.isSetDirectoryLocation()
                    && deleteDelta.isSetFileNames() && deleteDelta.getFileNames() != null) {
                String directoryLocation = deleteDelta.getDirectoryLocation();
                for (String fileName : deleteDelta.getFileNames()) {
                    deleteFiles.add(directoryLocation + "/" + fileName);
                }
            }
        }
        return deleteFiles;
    }

    @Override
    protected Map<String, String> getLocationProperties() {
        return hmsTable.getBackendStorageProperties();
    }

    @Override
    protected TFileAttributes getFileAttributes() throws UserException {
        TFileAttributes fileAttributes = new TFileAttributes();
        Table table = hmsTable.getRemoteTable();
        // set skip header count
        // TODO: support skip footer count
        fileAttributes.setSkipLines(HiveProperties.getSkipHeaderCount(table));
        String serDeLib = table.getSd().getSerdeInfo().getSerializationLib();
        if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_TEXT_SERDE)
                || serDeLib.equals(HiveMetaStoreClientHelper.HIVE_MULTI_DELIMIT_SERDE)) {
            TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
            // set properties of LazySimpleSerDe and MultiDelimitSerDe
            // 1. set column separator (MultiDelimitSerDe supports multi-character delimiters)
            boolean supportMultiChar = serDeLib.equals(HiveMetaStoreClientHelper.HIVE_MULTI_DELIMIT_SERDE);
            textParams.setColumnSeparator(HiveProperties.getFieldDelimiter(table, supportMultiChar));
            // 2. set line delimiter
            textParams.setLineDelimiter(HiveProperties.getLineDelimiter(table));
            // 3. set mapkv delimiter
            textParams.setMapkvDelimiter(HiveProperties.getMapKvDelimiter(table));
            // 4. set collection delimiter
            textParams.setCollectionDelimiter(HiveProperties.getCollectionDelimiter(table));
            // 5. set escape delimiter
            HiveProperties.getEscapeDelimiter(table).ifPresent(d -> textParams.setEscape(d.getBytes()[0]));
            // 6. set null format
            textParams.setNullFormat(HiveProperties.getNullFormat(table));
            fileAttributes.setTextParams(textParams);
            fileAttributes.setHeaderType("");
            fileAttributes.setEnableTextValidateUtf8(
                    sessionVariable.enableTextValidateUtf8);
        } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_OPEN_CSV_SERDE)) {
            TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
            // set set properties of OpenCSVSerde
            // 1. set column separator
            textParams.setColumnSeparator(HiveProperties.getSeparatorChar(table));
            // 2. set line delimiter
            textParams.setLineDelimiter(HiveProperties.getLineDelimiter(table));
            // 3. set enclose char
            textParams.setEnclose(HiveProperties.getQuoteChar(table).getBytes()[0]);
            // 4. set escape char
            textParams.setEscape(HiveProperties.getEscapeChar(table).getBytes()[0]);
            // 5. set null format with empty string to make csv reader not use "\\N" to represent null
            textParams.setNullFormat("");
            fileAttributes.setTextParams(textParams);
            fileAttributes.setHeaderType("");
            if (shouldTrimDoubleQuotes(textParams)) {
                fileAttributes.setTrimDoubleQuotes(true);
            }
            fileAttributes.setEnableTextValidateUtf8(
                    sessionVariable.enableTextValidateUtf8);
        } else if (serDeLib.equals(HiveMetaStoreClientHelper.HIVE_JSON_SERDE)) {
            TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
            textParams.setColumnSeparator("\t");
            textParams.setLineDelimiter("\n");
            fileAttributes.setTextParams(textParams);

            fileAttributes.setJsonpaths("");
            fileAttributes.setJsonRoot("");
            fileAttributes.setNumAsString(true);
            fileAttributes.setFuzzyParse(false);
            fileAttributes.setReadJsonByLine(true);
            fileAttributes.setStripOuterArray(false);
            fileAttributes.setHeaderType("");
        } else if (serDeLib.equals(HiveMetaStoreClientHelper.OPENX_JSON_SERDE)) {
            if (!sessionVariable.isReadHiveJsonInOneColumn()) {
                TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
                textParams.setColumnSeparator("\t");
                textParams.setLineDelimiter("\n");
                fileAttributes.setTextParams(textParams);

                fileAttributes.setJsonpaths("");
                fileAttributes.setJsonRoot("");
                fileAttributes.setNumAsString(true);
                fileAttributes.setFuzzyParse(false);
                fileAttributes.setReadJsonByLine(true);
                fileAttributes.setStripOuterArray(false);
                fileAttributes.setHeaderType("");

                fileAttributes.setOpenxJsonIgnoreMalformed(
                        Boolean.parseBoolean(HiveProperties.getOpenxJsonIgnoreMalformed(table)));
            } else if (sessionVariable.isReadHiveJsonInOneColumn()
                    && hmsTable.firstColumnIsString()) {
                TFileTextScanRangeParams textParams = new TFileTextScanRangeParams();
                textParams.setLineDelimiter("\n");
                textParams.setColumnSeparator("\n");
                //First, perform row splitting according to `\n`. When performing column splitting,
                // since there is no `\n`, only one column of data will be generated.
                fileAttributes.setTextParams(textParams);
                fileAttributes.setHeaderType("");
            } else {
                throw new UserException("You set read_hive_json_in_one_column = true, but the first column of table "
                        + hmsTable.getName()
                        + " is not a string column.");
            }
        } else {
            throw new UserException(
                    "unsupported hive table serde: " + serDeLib);
        }

        return fileAttributes;
    }

    static boolean shouldTrimDoubleQuotes(TFileTextScanRangeParams textParams) {
        return textParams.isSetEnclose() && textParams.getEnclose() == (byte) '"';
    }

    @Override
    protected TFileCompressType getFileCompressType(FileSplit fileSplit) throws UserException {
        TFileCompressType compressType = super.getFileCompressType(fileSplit);
        // hadoop use lz4 blocked codec
        if (compressType == TFileCompressType.LZ4FRAME) {
            compressType = TFileCompressType.LZ4BLOCK;
        }
        return compressType;
    }
}
