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

package org.apache.doris.datasource;

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.TableSample;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.catalog.FunctionGenTable;
import org.apache.doris.catalog.HdfsResource;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.NotImplementedException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.BrokerUtil;
import org.apache.doris.common.util.FileFormatUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.hive.source.HiveSplit;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.spi.Split;
import org.apache.doris.statistics.StatisticalType;
import org.apache.doris.system.Backend;
import org.apache.doris.tablefunction.ExternalFileTableValuedFunction;
import org.apache.doris.tablefunction.TableValuedFunctionIf;
import org.apache.doris.thrift.TColumnCategory;
import org.apache.doris.thrift.TExternalScanRange;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileScanSlotInfo;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.THdfsParams;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TSplitSource;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.net.URI;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

/**
 * FileQueryScanNode for querying the file access type of catalog, now only support
 * hive, hudi, iceberg and TVF.
 */
public abstract class FileQueryScanNode extends FileScanNode {
    private static final Logger LOG = LogManager.getLogger(FileQueryScanNode.class);

    protected Map<String, SlotDescriptor> destSlotDescByName;
    protected TFileScanRangeParams params;
    private final StatementContext.ExternalScanTaskCache externalScanTaskCache;
    protected long maxRetainedExternalScanTasks =
            StatementContext.ExternalScanTaskCache.MAX_RETAINED_TASK_COUNT;

    @Getter
    protected TableSample tableSample;

    protected String brokerName;

    protected TableSnapshot tableSnapshot;
    // Save the reference of session variable, so that we don't need to get it from connection context.
    // connection context is a thread local variable, it is not available is running in other thread.
    protected SessionVariable sessionVariable;

    protected TableScanParams scanParams;
    private Optional<MvccSnapshot> relationSnapshot = Optional.empty();
    private boolean relationSnapshotInitialized = false;
    private Boolean batchModeEnabled;

    protected FileSplitter fileSplitter;
    protected SummaryProfile summaryProfile;
    private ScanTaskGroups.Lease scanTaskLease;

    // The data cache function only works for queries on Hive, Iceberg, Hudi(via HMS), and Paimon tables.
    // See: https://doris.incubator.apache.org/docs/dev/lakehouse/data-cache
    private static final Set<String> CACHEABLE_CATALOGS = new HashSet<>(
            Arrays.asList("hms", "iceberg", "paimon")
    );

    /**
     * External file scan node for Query hms table
     * needCheckColumnPriv: Some of ExternalFileScanNode do not need to check column priv
     * eg: s3 tvf
     * These scan nodes do not have corresponding catalog/database/table info, so no need to do priv check
     */
    public FileQueryScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName,
            ScanContext scanContext, boolean needCheckColumnPriv, SessionVariable sv) {
        this(id, desc, planNodeName, StatisticalType.DEFAULT, scanContext, needCheckColumnPriv, sv);
    }

    public FileQueryScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName,
            StatisticalType statisticalType, ScanContext scanContext, boolean needCheckColumnPriv, SessionVariable sv) {
        super(id, desc, planNodeName, statisticalType, scanContext, needCheckColumnPriv);
        this.sessionVariable = sv;
        ConnectContext context = ConnectContext.get();
        StatementContext statementContext = context == null ? null : context.getStatementContext();
        this.externalScanTaskCache = statementContext == null
                ? null : statementContext.getExternalScanTaskCache();
    }

    /** Freeze the planning mode before asynchronous split conversion loses the query thread context. */
    protected boolean isBatchModeEnabled() {
        if (batchModeEnabled == null) {
            // TABLESAMPLE selects files once across the table: independent partition batches
            // would reset the ROWS budget, percentage rounding and random selection.
            batchModeEnabled = sessionVariable.getEnableExternalTableBatchMode() && tableSample == null;
            ConnectContext context = ConnectContext.get();
            if (batchModeEnabled && context != null) {
                StatementContext statementContext = context.getStatementContext();
                StatementBase statement = statementContext == null ? null : statementContext.getParsedStatement();
                // EXPLAIN VERBOSE needs the full file/delete details. Scan-count rules run before execution
                // and must not compare their limits with the batch path's sample/approximate counts.
                batchModeEnabled = (statement == null || !statement.isVerbose())
                        && !Env.getCurrentEnv().getSqlBlockRuleMgr()
                                .hasScanCountLimitations(context.getQualifiedUser());
            }
        }
        return batchModeEnabled;
    }

    /** Whether statement-scoped scan-task reuse is active for this node. */
    protected boolean canReuseExternalScanTasks() {
        return sessionVariable.enableExternalScanTaskReuse && externalScanTaskCache != null;
    }

    /**
     * Run a weighted scan-task loader through the statement cache. When reuse is disabled or no
     * statement cache exists the loader still runs (callers that serialize tasks should check
     * {@link #canReuseExternalScanTasks()} first and consume native tasks directly, so an
     * opt-out never pays the feature's encode/decode cost).
     */
    protected <T> List<T> getOrLoadExternalScanTasks(
            ExternalScanTaskCacheKey<T> key,
            StatementContext.ExternalScanTaskCache.WeightedLoader<T> loader,
            ToLongFunction<List<T>> weigher,
            StatementContext.ExternalScanTaskCache.WeightBudget weightBudget,
            long maxEntryWeight, long maxRetainedWeight,
            boolean reserveBeforeLoad) throws Exception {
        if (!canReuseExternalScanTasks()) {
            return loader.load(maxEntryWeight);
        }
        return externalScanTaskCache.getOrLoad(
                key, loader, weigher, weightBudget, maxEntryWeight, maxRetainedWeight,
                reserveBeforeLoad);
    }

    protected static long externalScanTaskCount(List<?> tasks) {
        return Math.max(1, tasks.size());
    }

    /**
     * Init ExternalFileScanNode, ONLY used for Nereids. Should NOT use this function in anywhere else.
     */
    @Override
    public void init() throws UserException {
        super.init();
        if (ConnectContext.get().getExecutor() != null) {
            summaryProfile = ConnectContext.get().getExecutor().getSummaryProfile();
            summaryProfile.setInitScanNodeStartTime();
        }
        doInitialize();
        if (ConnectContext.get().getExecutor() != null) {
            summaryProfile.setInitScanNodeFinishTime();
        }
    }

    // Init scan provider and schema related params.
    protected void doInitialize() throws UserException {
        Preconditions.checkNotNull(desc);
        if (desc.getTable() instanceof ExternalTable) {
            ExternalTable table = (ExternalTable) desc.getTable();
            if (table.isView()) {
                throw new AnalysisException(
                        String.format("Querying external view '%s.%s' is not supported", table.getDbName(),
                                table.getName()));
            }
        }
        initBackendPolicy();
        initSchemaParams();
        fileSplitter = new FileSplitter(sessionVariable.maxInitialSplitSize, sessionVariable.maxSplitSize,
                sessionVariable.maxInitialSplitNum);
    }

    protected SummaryProfile getSummaryProfile() {
        if (summaryProfile == null) {
            summaryProfile = SummaryProfile.getSummaryProfile(ConnectContext.get());
        }
        return summaryProfile;
    }

    // Init schema (Tuple/Slot) related params.
    protected void initSchemaParams() throws UserException {
        destSlotDescByName = Maps.newHashMap();
        for (SlotDescriptor slot : desc.getSlots()) {
            destSlotDescByName.put(slot.getColumn().getName(), slot);
        }
        params = new TFileScanRangeParams();
        params.setDestTupleId(desc.getId().asInt());
        List<String> partitionKeys = getPathPartitionKeys();
        List<Column> columns = desc.getTable() instanceof ExternalTable
                ? ((ExternalTable) desc.getTable()).getBaseSchema(getRelationSnapshot(), false)
                : desc.getTable().getBaseSchema(false);
        params.setNumOfColumnsFromFile(columns.size() - partitionKeys.size());
        for (SlotDescriptor slot : desc.getSlots()) {
            TFileScanSlotInfo slotInfo = new TFileScanSlotInfo();
            slotInfo.setSlotId(slot.getId().asInt());
            TColumnCategory category = classifyColumn(slot, partitionKeys);
            slotInfo.setCategory(category);
            slotInfo.setIsFileSlot(isFileSlot(category));
            params.addToRequiredSlots(slotInfo);
        }
        // Defaults are field semantics, so resolve them from the same relation schema as the
        // tuple slots; matching a newer same-named field could attach the wrong default.
        List<Column> defaultValueColumns = desc.getTable() instanceof ExternalTable
                ? ((ExternalTable) desc.getTable()).getFullSchema(getRelationSnapshot())
                : desc.getTable().getFullSchema();
        setDefaultValueExprs(getTargetTable(), destSlotDescByName, null, params, false, defaultValueColumns);
        setColumnPositionMapping();
        // For query, set src tuple id to -1.
        params.setSrcTupleId(-1);
        params.setEnableMappingVarbinary(getEnableMappingVarbinary());
        params.setEnableMappingTimestampTz(getEnableMappingTimestampTz());
        // The marker makes an omitted timezone an explicit wall-clock choice while old FE plans
        // remain distinguishable during a BE-first rolling upgrade.
        params.setParquetTimestampSemanticsVersion(FileFormatUtils.PARQUET_TIMESTAMP_SEMANTICS_VERSION);
        String hiveParquetTimeZone = getHiveParquetTimeZone();
        if (hiveParquetTimeZone != null && !hiveParquetTimeZone.isEmpty()) {
            params.setHiveParquetTimeZone(hiveParquetTimeZone);
        }
    }

    private void updateRequiredSlots() throws UserException {
        Map<Integer, TFileScanSlotInfo> existingSlotInfoById = Maps.newHashMap();
        if (params.getRequiredSlots() != null) {
            for (TFileScanSlotInfo slotInfo : params.getRequiredSlots()) {
                existingSlotInfoById.put(slotInfo.getSlotId(), slotInfo);
            }
        }
        params.unsetRequiredSlots();
        List<String> partitionKeys = getPathPartitionKeys();
        for (SlotDescriptor slot : desc.getSlots()) {
            TFileScanSlotInfo slotInfo = existingSlotInfoById.get(slot.getId().asInt());
            if (slotInfo == null) {
                slotInfo = new TFileScanSlotInfo();
            }
            slotInfo.setSlotId(slot.getId().asInt());
            TColumnCategory category = classifyColumn(slot, partitionKeys);
            slotInfo.setCategory(category);
            slotInfo.setIsFileSlot(isFileSlot(category));
            params.addToRequiredSlots(slotInfo);
        }
        // Update required slots and column_idxs in scanRangeLocations.
        setColumnPositionMapping();
    }

    protected TColumnCategory classifyColumn(SlotDescriptor slot, List<String> partitionKeys) {
        return classifyColumn(slot.getColumn().getName(), partitionKeys);
    }

    /**
     * Classify projected and lazy columns with the same connector-specific rules.
     * Subclasses override this for format-specific classification.
     */
    protected TColumnCategory classifyColumn(String columnName, List<String> partitionKeys) {
        if (partitionKeys.contains(columnName)) {
            return TColumnCategory.PARTITION_KEY;
        }
        return TColumnCategory.REGULAR;
    }

    protected boolean isFileSlot(TColumnCategory category) {
        return category == TColumnCategory.REGULAR || category == TColumnCategory.GENERATED;
    }

    public void setTableSample(TableSample tSample) {
        this.tableSample = tSample;
    }

    @Override
    public void finalizeForNereids() throws UserException {
        doFinalize();
    }

    // Create scan range locations and the statistics.
    protected void doFinalize() throws UserException {
        beginFinalize();
        createScanRangeLocations();
        finishFinalize();
    }

    protected void beginFinalize() {
        if (ConnectContext.get().getExecutor() != null) {
            ConnectContext.get().getExecutor().getSummaryProfile().setFinalizeScanNodeStartTime();
        }
        convertPredicate();
    }

    protected void finishFinalize() throws UserException {
        updateRequiredSlots();
        if (ConnectContext.get().getExecutor() != null) {
            ConnectContext.get().getExecutor().getSummaryProfile().setFinalizeScanNodeFinishTime();
        }
    }

    /**
     * Used as a predicate to convert conjuncts into corresponding data sources.
     * All predicate conversions from different data sources should override this method.
     * and this method must be called in finalize,
     * because in nereids planner, conjuncts are only generated in the finalize stage.
     */
    protected void convertPredicate() {
    }

    private void setColumnPositionMapping()
            throws UserException {
        TableIf tbl = getTargetTable();
        List<Integer> columnIdxs = Lists.newArrayList();
        // avoid null pointer, it maybe has no slots when two tables are joined
        if (params.getRequiredSlots() == null) {
            params.setColumnIdxs(columnIdxs);
            return;
        }

        // Pre-index columns into a Map for O(1) lookup
        List<String> columnNames = getFileColumnNames();
        Map<String, Integer> columnNameMap = new HashMap<>(columnNames.size());
        for (int i = 0; i < columnNames.size(); i++) {
            columnNameMap.putIfAbsent(columnNames.get(i), i);
        }

        boolean needsRowIdFetch = desc.getSlots().stream()
                .anyMatch(slot -> slot.getColumn().getName().startsWith(Column.GLOBAL_ROWID_COL));
        if (needsRowIdFetch) {
            // Lazy slots are absent from the scan tuple. Use the relation's full schema so
            // metadata categories survive pruning without changing physical file positions.
            List<Column> columns = desc.getTable() instanceof ExternalTable
                    ? ((ExternalTable) desc.getTable()).getFullSchema(getRelationSnapshot())
                    : desc.getTable().getFullSchema();
            List<String> partitionKeys = getPathPartitionKeys();
            Map<String, TColumnCategory> columnCategories = new HashMap<>();
            for (Column column : columns) {
                TColumnCategory category = classifyColumn(column.getName(), partitionKeys);
                if (category != TColumnCategory.REGULAR) {
                    columnCategories.put(column.getName(), category);
                }
            }
            params.setColumnNameToCategory(columnCategories);
        }

        for (TFileScanSlotInfo slot : params.getRequiredSlots()) {
            if (!slot.isIsFileSlot()) {
                continue;
            }
            SlotDescriptor slotDesc = desc.getSlot(slot.getSlotId());
            String colName = slotDesc.getColumn().getName();
            if (colName.startsWith(Column.GLOBAL_ROWID_COL)) {
                continue;
            }

            Integer idx = columnNameMap.get(colName);
            if (idx == null) {
                throw new UserException("Column " + colName + " not found in table " + tbl.getName());
            }
            columnIdxs.add(idx);
        }
        params.setColumnIdxs(columnIdxs);
    }

    protected List<String> getFileColumnNames() {
        // Default positions must follow this relation's snapshot when one statement scans
        // multiple versions; format-specific subclasses may instead expose a processed schema.
        List<Column> columns = desc.getTable() instanceof ExternalTable
                ? ((ExternalTable) desc.getTable()).getFullSchema(getRelationSnapshot())
                : desc.getTable().getFullSchema();
        return columns.stream()
                .map(Column::getName)
                .collect(Collectors.toList());
    }

    public TFileScanRangeParams getFileScanRangeParams() {
        return params;
    }

    // Set some parameters of scan to support different types of file data sources
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
    }

    // Serialize the table to be scanned to BE's jni reader
    protected Optional<String> getSerializedTable() {
        return Optional.empty();
    }

    // Identify scanner instances that may share the deserialized JNI table.
    protected Optional<String> getSerializedTableCacheKey() {
        return Optional.empty();
    }

    @FunctionalInterface
    public interface ScanFinalizer {
        void finish() throws UserException;
    }

    @Override
    public void createScanRangeLocations() throws UserException {
        startScanRangeLocations(false).finish();
    }

    // Only the existing split producer runs in the background. Always call finish on the
    // planning thread before reading scan parameters or handing the node to the coordinator.
    protected ScanFinalizer startScanRangeLocations(boolean overlap) throws UserException {
        long start = System.currentTimeMillis();
        StmtExecutor executor = ConnectContext.get().getExecutor();
        if (!overlap && executor != null) {
            executor.getSummaryProfile().setGetSplitsStartTime();
        }
        TFileFormatType fileFormatType = getFileFormatType();
        if (fileFormatType == TFileFormatType.FORMAT_ORC) {
            genSlotToSchemaIdMapForOrc();
        }
        params.setFormatType(fileFormatType);
        boolean isCsvOrJson = Util.isCsvFormat(fileFormatType) || fileFormatType == TFileFormatType.FORMAT_JSON
                || fileFormatType == TFileFormatType.FORMAT_TEXT;
        boolean isWal = fileFormatType == TFileFormatType.FORMAT_WAL;
        if (isCsvOrJson || isWal) {
            params.setFileAttributes(getFileAttributes());
            if (isFileStreamType()) {
                params.setFileType(TFileType.FILE_STREAM);
                FunctionGenTable table = (FunctionGenTable) this.desc.getTable();
                ExternalFileTableValuedFunction tableValuedFunction = (ExternalFileTableValuedFunction) table.getTvf();
                params.setCompressType(tableValuedFunction.getTFileCompressType());

                TScanRangeLocations curLocations = newLocations();
                TFileRangeDesc rangeDesc = new TFileRangeDesc();
                rangeDesc.setLoadId(ConnectContext.get().queryId());
                rangeDesc.setSize(-1);
                rangeDesc.setFileSize(-1);
                curLocations.getScanRange().getExtScanRange().getFileScanRange().addToRanges(rangeDesc);
                curLocations.getScanRange().getExtScanRange().getFileScanRange().setParams(params);

                TScanRangeLocation location = new TScanRangeLocation();
                long backendId = ConnectContext.get().getBackendId();
                Backend backend = Env.getCurrentSystemInfo().getBackendsByCurrentCluster().get(backendId);
                location.setBackendId(backendId);
                location.setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));
                curLocations.addToLocations(location);
                scanRangeLocations.add(curLocations);
                scanBackendIds.add(backendId);
                return () -> { };
            }
        }

        Map<String, String> locationProperties = getLocationProperties();
        // for JNI, only need to set properties
        if (fileFormatType == TFileFormatType.FORMAT_JNI) {
            params.setProperties(locationProperties);
        }

        List<String> pathPartitionKeys = getPathPartitionKeys();

        boolean admissionResult = true;
        if (ConnectContext.get().getSessionVariable().isEnableFileCache()
                && Config.enable_file_cache_admission_control) {
            admissionResult = fileCacheAdmissionCheck();
        }

        boolean batch = sessionVariable.getEnableExternalTableBatchMode() && isBatchMode();
        long maxWaitTime = sessionVariable.getFetchSplitsMaxWaitTime();
        if (batch) {
            Preconditions.checkArgument(maxWaitTime > 0, "fetch_splits_max_wait_time_ms must be positive");
            // File splits are generated lazily, and fetched by backends while scanning.
            // Only provide the unique ID of split source to backend.
            getScanTaskLease();
            splitAssignment = createSplitAssignment(locationProperties, pathPartitionKeys, admissionResult);
            SplitAssignment assignment = splitAssignment;
            if (executor != null) {
                executor.registerSplitAssignment(assignment, this::stop);
            }
            long timeoutMillis = Math.min(sessionVariable.getFirstSplitWaitTimeoutMs(),
                    Math.max(1L, ConnectContext.get().getExecTimeoutS() * 1000L));
            if (overlap) {
                assignment.start();
                boolean admitted = admissionResult;
                return () -> {
                    if (executor != null) {
                        // Measure this scan's wait, excluding the work to finish earlier scans.
                        executor.getSummaryProfile().setGetSplitsStartTime();
                    }
                    assignment.awaitFirstSplit(timeoutMillis);
                    finishScanRangeLocations(executor, start, locationProperties, pathPartitionKeys,
                            admitted, true, maxWaitTime);
                };
            }
            assignment.init(timeoutMillis);
        }
        finishScanRangeLocations(executor, start, locationProperties, pathPartitionKeys,
                admissionResult, batch, maxWaitTime);
        return () -> { };
    }

    private void finishScanRangeLocations(StmtExecutor executor, long start, Map<String, String> locationProperties,
            List<String> pathPartitionKeys, boolean admissionResult, boolean batch, long maxWaitTime)
            throws UserException {
        int numBackends = backendPolicy.numBackends();
        if (batch) {
            if (executor != null) {
                executor.getSummaryProfile().setGetSplitsFinishTime();
            }
            if (splitAssignment.getSampleSplit() == null && !isFileStreamType()) {
                return;
            }
            FileSplit fileSplit = (FileSplit) splitAssignment.getSampleSplit();
            TFileType locationType = fileSplit.getLocationType();
            selectedSplitNum = numApproximateSplits();
            if (selectedSplitNum < 0) {
                throw new UserException("Approximate split number should not be negative");
            }
            totalFileSize = fileSplit.getLength() * selectedSplitNum;
            // Not accurate, only used to estimate concurrency.
            // Here, we must take the max of 1, because
            // in the case of multiple BEs, `numApproximateSplits() / backendPolicy.numBackends()` may be 0,
            // and finally numSplitsPerBE is 0, resulting in no data being queried.
            int numSplitsPerBE = Math.max(selectedSplitNum / backendPolicy.numBackends(), 1);
            for (Backend backend : backendPolicy.getBackends()) {
                SplitSource splitSource = new SplitSource(backend, splitAssignment, maxWaitTime,
                        sessionVariable.splitInitialBatchSize);
                splitSources.add(splitSource);
                splitAssignment.publishSource(splitSource, Env.getCurrentEnv().getSplitSourceManager());
                TScanRangeLocations curLocations = newLocations();
                TSplitSource tSource = new TSplitSource();
                tSource.setSplitSourceId(splitSource.getUniqueId());
                tSource.setNumSplits(numSplitsPerBE);
                tSource.setSupportsClose(true);
                curLocations.getScanRange().getExtScanRange().getFileScanRange().setSplitSource(tSource);
                TScanRangeLocation location = new TScanRangeLocation();
                location.setBackendId(backend.getId());
                location.setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));
                curLocations.addToLocations(location);
                // So there's only one scan range for each backend.
                // Each backend only starts up one ScanNode instance.
                // However, even one ScanNode instance can provide maximum scanning concurrency.
                scanRangeLocations.add(curLocations);
                setLocationPropertiesIfNecessary(backend, locationType, locationProperties);
                scanBackendIds.add(backend.getId());
            }
        } else {
            List<Split> inputSplits = getSplits(numBackends);
            if (ConnectContext.get().getExecutor() != null) {
                ConnectContext.get().getExecutor().getSummaryProfile().setGetSplitsFinishTime();
            }
            selectedSplitNum = inputSplits.size();
            if (inputSplits.isEmpty() && !isFileStreamType()) {
                return;
            }
            Set<String> distinctFilePaths = new HashSet<>();
            Multimap<Backend, Split> assignment =  backendPolicy.computeScanRangeAssignment(inputSplits);
            for (Backend backend : assignment.keySet()) {
                Collection<Split> splits = assignment.get(backend);
                for (Split split : splits) {
                    scanRangeLocations.add(splitToScanRange(backend, locationProperties, split, pathPartitionKeys,
                            admissionResult));
                    totalFileSize += split.getLength();
                    if (split instanceof FileSplit) {
                        distinctFilePaths.add(((FileSplit) split).getPathString());
                    }
                }
                scanBackendIds.add(backend.getId());
            }
            selectedFileNum = distinctFilePaths.size();
        }

        getSerializedTable().ifPresent(params::setSerializedTable);
        getSerializedTableCacheKey().ifPresent(params::setSerializedTableCacheKey);

        if (executor != null) {
            executor.getSummaryProfile().setCreateScanRangeFinishTime();
            if (sessionVariable.showSplitProfileInfo()) {
                executor.getSummaryProfile().setAssignedWeightPerBackend(backendPolicy.getAssignedWeightPerBackend());
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("create #{} ScanRangeLocations cost: {} ms",
                    scanRangeLocations.size(), (System.currentTimeMillis() - start));
        }
    }

    protected TScanRangeLocations splitToScanRange(
            Backend backend,
            Map<String, String> locationProperties,
            Split split,
            List<String> pathPartitionKeys,
            boolean admissionResult) throws UserException {
        FileSplit fileSplit = (FileSplit) split;
        TScanRangeLocations curLocations = newLocations();
        // If fileSplit has partition values, use the values collected from hive partitions.
        // Otherwise, use the values in file path.
        boolean isACID = false;
        if (fileSplit instanceof HiveSplit) {
            HiveSplit hiveSplit = (HiveSplit) fileSplit;
            isACID = hiveSplit.isACID();
        }
        BrokerUtil.ParsedColumnsFromPath partitionValues =
                fileSplit.getPartitionValues() == null
                        ? BrokerUtil.parseColumnsFromPathWithNullInfo(
                                fileSplit.getPathString(), pathPartitionKeys, false, isACID)
                        : BrokerUtil.normalizeColumnsFromPath(fileSplit.getPartitionValues());

        TFileRangeDesc rangeDesc = createFileRangeDesc(fileSplit, partitionValues.getValues(),
                pathPartitionKeys, partitionValues.getIsNull());
        TFileCompressType fileCompressType = getFileCompressType(fileSplit);
        rangeDesc.setCompressType(fileCompressType);
        // Seed connector-specific setup with the scan-level default. A connector may then
        // override it with the actual format carried by an individual split.
        rangeDesc.setFormatType(params.getFormatType());
        setScanParams(rangeDesc, fileSplit);
        setTargetSplitSize(rangeDesc, sessionVariable, !wouldRunSerialOnBe());
        rangeDesc.setFileCacheAdmission(admissionResult);

        curLocations.getScanRange().getExtScanRange().getFileScanRange().addToRanges(rangeDesc);
        TScanRangeLocation location = new TScanRangeLocation();
        setLocationPropertiesIfNecessary(backend, fileSplit.getLocationType(), locationProperties);
        location.setBackendId(backend.getId());
        location.setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));
        curLocations.addToLocations(location);
        return curLocations;
    }

    static void setTargetSplitSize(TFileRangeDesc rangeDesc, SessionVariable sessionVariable) {
        setTargetSplitSize(rangeDesc, sessionVariable, true);
    }

    private static void setTargetSplitSize(
            TFileRangeDesc rangeDesc, SessionVariable sessionVariable, boolean supportsBeSplit) {
        if (supportsBeSplit && canSplitOnBe(rangeDesc, sessionVariable)) {
            rangeDesc.setTargetSplitSize(sessionVariable.getFileSplitSizeOnBe());
        }
    }

    protected long selectFeSplitSizeForBe(
            long fallbackSize, TFileFormatType format, boolean supportsBeSplit) {
        // FE may enlarge a source range only when BE can refine it. Otherwise the larger range
        // would silently reduce the parallelism provided by the legacy split planner.
        if (!supportsBeSplit || !isBeSplitEnabled(sessionVariable) || wouldRunSerialOnBe()
                || !isColumnarFormat(format)) {
            return fallbackSize;
        }
        return sessionVariable.getFileSplitSizeOnFe();
    }

    private boolean wouldRunSerialOnBe() {
        // Mirror the external-scan branch of ScanLocalState::should_run_serial so FE does not
        // enlarge ranges when BE intentionally constructs only one scanner for a small LIMIT.
        return sessionVariable.enableAdaptivePipelineTaskSerialReadOnLimit
                && conjuncts.isEmpty()
                && getLimit() > 0
                && getLimit() <= sessionVariable.adaptivePipelineTaskSerialReadOnLimit;
    }

    static boolean canSplitOnBe(TFileRangeDesc rangeDesc, SessionVariable sessionVariable) {
        if (!isBeSplitEnabled(sessionVariable) || !rangeDesc.isSetFormatType()
                || !isColumnarFormat(rangeDesc.getFormatType())) {
            return false;
        }
        if (!rangeDesc.isSetTableFormatParams()) {
            return true;
        }
        if (rangeDesc.getTableFormatParams().isSetTableLevelRowCount()
                && rangeDesc.getTableFormatParams().getTableLevelRowCount() >= 0) {
            return false;
        }
        if (TableFormatType.TRANSACTIONAL_HIVE.value().equals(
                rangeDesc.getTableFormatParams().getTableFormatType())) {
            return false;
        }
        return !rangeDesc.getTableFormatParams().isSetIcebergParams()
                || !rangeDesc.getTableFormatParams().getIcebergParams().isSetDeleteFiles()
                || rangeDesc.getTableFormatParams().getIcebergParams().getDeleteFiles().isEmpty();
    }

    private static boolean isBeSplitEnabled(SessionVariable sessionVariable) {
        return sessionVariable.enableFileScannerV2
                && sessionVariable.maxFileScannersConcurrency != 1
                && sessionVariable.getFileSplitSizeOnFe() > 0
                && sessionVariable.getFileSplitSizeOnBe() > 0;
    }

    private static boolean isColumnarFormat(TFileFormatType format) {
        return format == TFileFormatType.FORMAT_PARQUET || format == TFileFormatType.FORMAT_ORC;
    }

    private void setLocationPropertiesIfNecessary(Backend selectedBackend, TFileType locationType,
            Map<String, String> locationProperties) throws UserException {
        if (locationType == TFileType.FILE_HDFS || locationType == TFileType.FILE_BROKER) {
            if (!params.isSetHdfsParams()) {
                THdfsParams tHdfsParams = HdfsResource.generateHdfsParam(locationProperties);
                // tHdfsParams.setFsName(getFsName(fileSplit));
                params.setHdfsParams(tHdfsParams);
            }

            if (locationType == TFileType.FILE_BROKER) {
                params.setProperties(locationProperties);

                if (!params.isSetBrokerAddresses()) {
                    List<FsBroker> brokers;
                    if (brokerName != null) {
                        brokers = Env.getCurrentEnv().getBrokerMgr().getBrokers(brokerName);
                    } else {
                        brokers = Env.getCurrentEnv().getBrokerMgr().getAllBrokers();
                    }
                    if (brokers == null || brokers.isEmpty()) {
                        throw new UserException("No alive broker.");
                    }
                    Collections.shuffle(brokers);
                    for (FsBroker broker : brokers) {
                        if (broker.isAlive) {
                            params.addToBrokerAddresses(new TNetworkAddress(broker.host, broker.port));
                        }
                    }
                    if (params.getBrokerAddresses().isEmpty()) {
                        throw new UserException("No alive broker.");
                    }
                }
            }
        } else if ((locationType == TFileType.FILE_S3 || locationType == TFileType.FILE_LOCAL
                || locationType == TFileType.FILE_HTTP)
                && !params.isSetProperties()) {
            params.setProperties(locationProperties);
        }

        if (!params.isSetFileType()) {
            params.setFileType(locationType);
        }
    }

    private TScanRangeLocations newLocations() {
        // Generate on file scan range
        TFileScanRange fileScanRange = new TFileScanRange();
        // Scan range
        TExternalScanRange externalScanRange = new TExternalScanRange();
        externalScanRange.setFileScanRange(fileScanRange);
        TScanRange scanRange = new TScanRange();
        scanRange.setExtScanRange(externalScanRange);

        // Locations
        TScanRangeLocations locations = new TScanRangeLocations();
        locations.setScanRange(scanRange);
        return locations;
    }

    private TFileRangeDesc createFileRangeDesc(FileSplit fileSplit, List<String> columnsFromPath,
                                               List<String> columnsFromPathKeys,
                                               List<Boolean> columnsFromPathIsNull) {
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        rangeDesc.setStartOffset(fileSplit.getStart());
        rangeDesc.setSize(fileSplit.getLength());
        // fileSize only be used when format is orc or parquet and TFileType is broker
        // When TFileType is other type, it is not necessary
        rangeDesc.setFileSize(fileSplit.getFileLength());
        if (!columnsFromPathKeys.isEmpty()) {
            rangeDesc.setColumnsFromPath(columnsFromPath);
            rangeDesc.setColumnsFromPathKeys(columnsFromPathKeys);
            rangeDesc.setColumnsFromPathIsNull(columnsFromPathIsNull);
        }

        rangeDesc.setFileType(fileSplit.getLocationType());
        rangeDesc.setPath(fileSplit.getPath().toStorageLocation().toString());
        if (fileSplit.getLocationType() == TFileType.FILE_HDFS) {
            URI fileUri = fileSplit.getPath().getPath().toUri();
            rangeDesc.setFsName(fileUri.getScheme() + "://" + fileUri.getAuthority());
        }
        rangeDesc.setModificationTime(fileSplit.getModificationTime());
        return rangeDesc;
    }

    // To Support Hive 1.x orc internal column name like (_col0, _col1, _col2...)
    // We need to save mapping from slot name to schema position
    protected void genSlotToSchemaIdMapForOrc() {
        Preconditions.checkNotNull(params);
        // ORC positions are relation-local for the same reason as the regular column mapping.
        List<Column> baseSchema = desc.getTable() instanceof ExternalTable
                ? ((ExternalTable) desc.getTable()).getBaseSchema(getRelationSnapshot(), false)
                : desc.getTable().getBaseSchema();
        Map<String, Integer> columnNameToPosition = Maps.newHashMap();
        for (SlotDescriptor slot : desc.getSlots()) {
            int idx = 0;
            for (Column col : baseSchema) {
                if (col.getName().equals(slot.getColumn().getName())) {
                    columnNameToPosition.put(col.getName(), idx);
                    break;
                }
                idx += 1;
            }
        }
        params.setSlotNameToSchemaPos(columnNameToPosition);
    }

    @Override
    public int getScanRangeNum() {
        Preconditions.checkNotNull(scanRangeLocations);
        int i = 0;
        for (TScanRangeLocations tScanRangeLocations : scanRangeLocations) {
            TScanRange tScanRange = tScanRangeLocations.getScanRange();
            TFileScanRange tFileScanRange = tScanRange.getExtScanRange().getFileScanRange();
            i += tFileScanRange.getRangesSize();
        }
        return i;
    }

    @Override
    public int getNumInstances() {
        if (sessionVariable.isIgnoreStorageDataDistribution()) {
            return sessionVariable.getParallelExecInstanceNum(scanContext.getClusterName());
        }
        return scanRangeLocations.size();
    }

    // Return true if this is a TFileType.FILE_STREAM type.
    // Currently, only TVFScanNode may be TFileType.FILE_STREAM type.
    protected boolean isFileStreamType() throws UserException {
        return false;
    }

    protected abstract TFileFormatType getFileFormatType() throws UserException;

    protected TFileCompressType getFileCompressType(FileSplit fileSplit) throws UserException {
        return Util.inferFileCompressTypeByPath(fileSplit.getPathString());
    }

    protected TFileAttributes getFileAttributes() throws UserException {
        throw new NotImplementedException("getFileAttributes is not implemented.");
    }

    protected boolean getEnableMappingVarbinary() {
        try {
            TableIf table = getTargetTable();
            // For External Catalog tables get from catalog properties
            if (table instanceof ExternalTable) {
                ExternalTable externalTable = (ExternalTable) table;
                CatalogIf<?> catalog = externalTable.getCatalog();
                if (catalog instanceof ExternalCatalog) {
                    return ((ExternalCatalog) catalog).getEnableMappingVarbinary();
                }
            }
            // For TVF read directly from fileFormatProperties
            if (table instanceof FunctionGenTable) {
                FunctionGenTable functionGenTable = (FunctionGenTable) table;
                ExternalFileTableValuedFunction tvf = (ExternalFileTableValuedFunction) functionGenTable.getTvf();
                return tvf.fileFormatProperties.enableMappingVarbinary;
            }
        } catch (Exception e) {
            LOG.info("Failed to get enable_mapping_varbinary from catalog, use default value false. Error: {}",
                    e.getMessage());
        }
        return false;
    }

    protected boolean getEnableMappingTimestampTz() {
        try {
            TableIf table = getTargetTable();
            // For External Catalog tables get from catalog properties
            if (table instanceof ExternalTable) {
                ExternalTable externalTable = (ExternalTable) table;
                CatalogIf<?> catalog = externalTable.getCatalog();
                if (catalog instanceof ExternalCatalog) {
                    return ((ExternalCatalog) catalog).getEnableMappingTimestampTz();
                }
            }
            // For TVF read directly from fileFormatProperties
            if (table instanceof FunctionGenTable) {
                FunctionGenTable functionGenTable = (FunctionGenTable) table;
                ExternalFileTableValuedFunction tvf = (ExternalFileTableValuedFunction) functionGenTable.getTvf();
                return tvf.fileFormatProperties.enableMappingTimestampTz;
            }
        } catch (Exception e) {
            LOG.info("Failed to get enable_mapping_timestamp_tz from catalog, use default value false. Error: {}",
                    e.getMessage());
        }
        return false;
    }

    protected String getHiveParquetTimeZone() throws UserException {
        TableIf table = getTargetTable();
        if (table instanceof ExternalTable) {
            return ((ExternalTable) table).getHiveParquetTimeZone();
        }
        if (table instanceof FunctionGenTable) {
            FunctionGenTable functionGenTable = (FunctionGenTable) table;
            TableValuedFunctionIf tvf = functionGenTable.getTvf();
            return tvf.getHiveParquetTimeZone();
        }
        return "";
    }

    protected abstract List<String> getPathPartitionKeys() throws UserException;

    protected abstract TableIf getTargetTable() throws UserException;

    // TODO: Rename this method when Metadata Service (MS) integration is complete.
    // The current name "getLocationProperties" is a placeholder and may not reflect
    // the new structure of storage parameters expected from MS.
    protected abstract Map<String, String> getLocationProperties() throws UserException;

    protected Executor getSplitTaskExecutor() {
        return scanTaskLease == null
                ? Env.getCurrentEnv().getExtMetaCacheMgr().getScheduleExecutor()
                : scanTaskLease.group(false);
    }

    protected Executor getMetadataTaskExecutor() {
        return scanTaskLease == null
                ? Env.getCurrentEnv().getExtMetaCacheMgr().getScheduleExecutor()
                : scanTaskLease.group(true);
    }

    protected boolean isScanTaskLeaseClosed() {
        return scanTaskLease != null && scanTaskLease.isClosed();
    }

    protected ScanTaskGroups.Lease getScanTaskLease() {
        if (scanTaskLease == null) {
            ConnectContext context = ConnectContext.get();
            if (context == null || context.getStatementContext() == null) {
                return null;
            }
            ScanTaskGroups groups = context.getStatementContext()
                    .getOrRegisterStatementResource(ScanTaskGroups.class, ScanTaskGroups::new);
            scanTaskLease = groups.acquire();
            context.getStatementContext().getOrRegisterStatementResource(this, () -> (Closeable) () -> {
                if (context.getExecutor() == null || !context.getExecutor().isDeferredForArrowFlight()) {
                    stop();
                }
            });
        }
        return scanTaskLease;
    }

    protected SplitAssignment createSplitAssignment(Map<String, String> properties,
            List<String> partitionKeys, boolean admission) {
        return new SplitAssignment(backendPolicy, this, this::splitToScanRange,
                properties, partitionKeys, admission, sessionVariable.getSplitBatchSize(),
                sessionVariable.getSplitQueueCapacity());
    }

    @Override
    public void stopSplitGeneration() {
        if (splitAssignment != null) {
            splitAssignment.stop();
        }
    }

    @Override
    public void stop() {
        try {
            stopSplitGeneration();
        } finally {
            if (scanTaskLease != null) {
                scanTaskLease.close();
            }
            if (splitAssignment != null) {
                splitAssignment.unregisterSources(Env.getCurrentEnv().getSplitSourceManager());
            }
        }
    }

    public void setQueryTableSnapshot(TableSnapshot tableSnapshot) {
        this.tableSnapshot = tableSnapshot;
    }

    public TableSnapshot getQueryTableSnapshot() {
        // Keep explicit snapshots available when a legacy or unit-built descriptor has no ref.
        TableSnapshot snapshot = desc.getRef() == null ? null : desc.getRef().getTableSnapShot();
        if (snapshot != null) {
            return snapshot;
        }
        return this.tableSnapshot;
    }

    public void setScanParams(TableScanParams scanParams) {
        this.scanParams = scanParams;
    }

    public TableScanParams getScanParams() {
        // Unit-built and legacy descriptors may not carry a relation reference; explicit scan
        // parameters must remain usable for those callers.
        TableScanParams scan = desc.getRef() == null ? null : desc.getRef().getScanParams();
        if (scan != null) {
            return scan;
        }
        return this.scanParams;
    }

    public void setRelationSnapshot(Optional<MvccSnapshot> relationSnapshot) {
        // The resolved snapshot is part of the bound relation; reloading a movable ref here
        // could make execution use different metadata from the schema used during analysis.
        this.relationSnapshot = relationSnapshot;
        this.relationSnapshotInitialized = true;
    }

    /**
     * Return metadata pinned for this scan relation.
     */
    protected Optional<MvccSnapshot> getRelationSnapshot() {
        if (relationSnapshotInitialized) {
            return relationSnapshot;
        }
        relationSnapshotInitialized = true;
        TableIf targetTable = desc.getTable();
        if (!(targetTable instanceof MvccTable)) {
            return Optional.empty();
        }
        if (tableSnapshot != null || scanParams != null) {
            // Legacy planner callers do not carry a bound snapshot, so resolve their qualifiers here.
            relationSnapshot = Optional.of(((MvccTable) targetTable).loadSnapshot(
                    Optional.ofNullable(tableSnapshot), Optional.ofNullable(scanParams)));
            return relationSnapshot;
        }
        relationSnapshot = MvccUtil.getSnapshotFromContext(targetTable);
        return relationSnapshot;
    }

    protected boolean fileCacheAdmissionCheck() throws UserException {
        boolean admissionResultAtTableLevel = true;
        TableIf tableIf = getTargetTable();
        String table = tableIf.getName();

        if (tableIf instanceof ExternalTable) {
            ExternalTable externalTableIf = (ExternalTable) tableIf;
            String database = tableIf.getDatabase().getFullName();
            String catalog = externalTableIf.getCatalog().getName();

            if (CACHEABLE_CATALOGS.contains(externalTableIf.getCatalog().getType())) {
                UserIdentity currentUser = ConnectContext.get().getCurrentUserIdentity();
                String userIdentity = currentUser.getQualifiedUser() + "@" + currentUser.getHost();

                AtomicReference<String> reason = new AtomicReference<>("");

                long startTime = System.nanoTime();

                admissionResultAtTableLevel = FileCacheAdmissionManager.getInstance().isAdmittedAtTableLevel(
                        userIdentity, catalog, database, table, reason);

                long endTime = System.nanoTime();
                double durationMs = (double) (endTime - startTime) / 1_000_000;

                if (LOG.isDebugEnabled()) {
                    LOG.debug("File cache admission control cost {} ms", String.format("%.6f", durationMs));
                }

                addFileCacheAdmissionLog(userIdentity, admissionResultAtTableLevel, reason.get(), durationMs);
            } else {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Skip file cache admission control for non-cacheable table: {}.{}.{}",
                            catalog, database, table);
                }
            }
        } else {
            if (LOG.isDebugEnabled()) {
                DatabaseIf databaseIf = tableIf.getDatabase();
                String database = databaseIf == null ? "null" : databaseIf.getFullName();
                String catalog = databaseIf == null || databaseIf.getCatalog() == null
                        ? "null" : databaseIf.getCatalog().getName();
                LOG.debug("Skip file cache admission control for non-external table: {}.{}.{}",
                        catalog, database, table);
            }
        }

        return admissionResultAtTableLevel;
    }

    protected long applyMaxFileSplitNumLimit(long targetSplitSize, long totalFileSize) {
        int maxFileSplitNum = sessionVariable.getMaxFileSplitNum();
        if (maxFileSplitNum <= 0 || totalFileSize <= 0) {
            return targetSplitSize;
        }
        long minSplitSizeForMaxNum = (totalFileSize + maxFileSplitNum - 1L) / (long) maxFileSplitNum;
        return Math.max(targetSplitSize, minSplitSizeForMaxNum);
    }
}
