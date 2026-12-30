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

package org.apache.doris.datasource.scan;

import org.apache.doris.analysis.SlotDescriptor;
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
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.FileFormatUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.split.FileSplit;
import org.apache.doris.datasource.split.FileSplitter;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.datasource.split.SplitSource;
import org.apache.doris.datasource.split.SplitSourceManager;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.spi.Split;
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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * FileQueryScanNode for querying the file access type of catalog, now only support
 * hive, hudi, iceberg and TVF.
 */
public abstract class FileQueryScanNode extends FileScanNode {
    private static final Logger LOG = LogManager.getLogger(FileQueryScanNode.class);

    protected Map<String, SlotDescriptor> destSlotDescByName;
    protected TFileScanRangeParams params;

    @Getter
    protected TableSample tableSample;

    protected String brokerName;

    protected TableSnapshot tableSnapshot;
    // Save the reference of session variable, so that we don't need to get it from connection context.
    // connection context is a thread local variable, it is not available is running in other thread.
    protected SessionVariable sessionVariable;

    protected TableScanParams scanParams;

    protected FileSplitter fileSplitter;
    protected SummaryProfile summaryProfile;

    /**
     * External file scan node for Query hms table
     * needCheckColumnPriv: Some of ExternalFileScanNode do not need to check column priv
     * eg: s3 tvf
     * These scan nodes do not have corresponding catalog/database/table info, so no need to do priv check
     */
    public FileQueryScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName,
            ScanContext scanContext, boolean needCheckColumnPriv, SessionVariable sv) {
        super(id, desc, planNodeName, scanContext, needCheckColumnPriv);
        this.sessionVariable = sv;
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
        List<Column> columns = getPinnedBaseSchema();
        params.setNumOfColumnsFromFile(columns.size() - partitionKeys.size());
        for (SlotDescriptor slot : desc.getSlots()) {
            TFileScanSlotInfo slotInfo = new TFileScanSlotInfo();
            slotInfo.setSlotId(slot.getId().asInt());
            TColumnCategory category = classifyColumn(slot, partitionKeys);
            slotInfo.setCategory(category);
            slotInfo.setIsFileSlot(isFileSlot(category));
            params.addToRequiredSlots(slotInfo);
        }
        setDefaultValueExprs(getTargetTable(), destSlotDescByName, null, params, false);
        setColumnPositionMapping();
        // For query, set src tuple id to -1.
        params.setSrcTupleId(-1);
        // Set enable_mapping_varbinary from catalog or TVF
        params.setEnableMappingVarbinary(getEnableMappingVarbinary());
        params.setEnableMappingTimestampTz(getEnableMappingTimestampTz());
        // Distinguish explicit wall-clock semantics from old FE plans during a BE-first upgrade.
        params.setParquetTimestampSemanticsVersion(FileFormatUtils.PARQUET_TIMESTAMP_SEMANTICS_VERSION);
        String hiveParquetTimeZone = getHiveParquetTimeZone();
        if (!hiveParquetTimeZone.isEmpty()) {
            params.setHiveParquetTimeZone(hiveParquetTimeZone);
        }
    }

    /**
     * Visible base schema used to size {@code numOfColumnsFromFile}. Version-BLIND by default (the
     * table's latest/ambient schema). The plugin-driven scan overrides this to resolve THIS scan
     * reference's own pinned time-travel snapshot, so an add/drop-column time-travel read counts file
     * columns as of the version it actually scans.
     */
    protected List<Column> getPinnedBaseSchema() throws UserException {
        return desc.getTable().getBaseSchema(false);
    }

    /**
     * Full schema used to position-map file columns in {@link #setColumnPositionMapping()}. Version-BLIND
     * by default; the plugin-driven scan overrides this to THIS reference's pinned snapshot schema so a
     * statement reading the same table at multiple versions (e.g. a self-join {@code FOR VERSION AS OF}
     * across a schema change) maps each side's columns against the schema it actually reads, instead of
     * the table's latest schema.
     */
    protected List<Column> getPinnedFullSchema() throws UserException {
        return desc.getTable().getFullSchema();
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
        beginFinalize(false);
        createScanRangeLocations();
        finishFinalize();
    }

    protected void beginFinalize(boolean grouped) throws UserException {
        if (!grouped && ConnectContext.get().getExecutor() != null) {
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
        List<Column> columns = getPinnedFullSchema();
        Map<String, Integer> columnNameMap = new HashMap<>(columns.size());
        boolean needsRowIdFetch = desc.getSlots().stream()
                .anyMatch(slot -> slot.getColumn().getName().startsWith(Column.GLOBAL_ROWID_COL));
        List<String> partitionKeys = needsRowIdFetch ? getPathPartitionKeys() : Collections.emptyList();
        Map<String, TColumnCategory> columnCategories = new HashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            String columnName = columns.get(i).getName();
            columnNameMap.putIfAbsent(columnName, i);
            if (needsRowIdFetch) {
                TColumnCategory category = classifyColumn(columnName, partitionKeys);
                if (category != TColumnCategory.REGULAR) {
                    columnCategories.put(columnName, category);
                }
            }
        }
        if (needsRowIdFetch) {
            // Lazy slots are already absent from the scan tuple. Preserve their categories from
            // the pinned full schema so phase two cannot mistake metadata for physical columns.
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

    public TFileScanRangeParams getFileScanRangeParams() {
        return params;
    }

    /** Finalizes connector bindings after query-wide FILE resource IDs have been assigned. */
    public void prepareBlobReadResources() {
    }

    // Set some parameters of scan to support different types of file data sources
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
    }

    protected void prepareScanRangeParams(Map<String, String> locationProperties) throws UserException {
    }

    @FunctionalInterface
    public interface ScanFinalizer {
        void finish() throws UserException;
    }

    @Override
    public void createScanRangeLocations() throws UserException {
        StmtExecutor executor = ConnectContext.get().getExecutor();
        if (executor != null) {
            executor.getSummaryProfile().setGetSplitsStartTime();
        }
        startScanRangeLocations(null).finish();
    }

    protected ScanFinalizer startScanRangeLocations(List<Runnable> starts) throws UserException {
        long start = System.currentTimeMillis();
        StmtExecutor executor = ConnectContext.get().getExecutor();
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

        // Connector metadata must be final before batch producers or eager split planning see it.
        prepareScanRangeParams(locationProperties);
        if (params.isSetProperties()) {
            setStoragePropertiesIfNecessary(locationProperties);
        }

        List<String> pathPartitionKeys = getPathPartitionKeys();

        boolean admissionResult = true;
        if (ConnectContext.get().getSessionVariable().isEnableFileCache()
                && Config.enable_file_cache_admission_control) {
            admissionResult = fileCacheAdmissionCheck();
        }

        boolean batch = isBatchMode();
        if (batch) {
            // File splits are generated lazily, and fetched by backends while scanning.
            // Only provide the unique ID of split source to backend.
            splitAssignment = new SplitAssignment(backendPolicy, this, this::splitToScanRange,
                    locationProperties, pathPartitionKeys, admissionResult,
                    sessionVariable.getSplitBatchSize(), sessionVariable.getSplitQueueCapacity());
            SplitAssignment assignment = splitAssignment;
            if (executor != null) {
                executor.registerSplitAssignment(assignment, () -> unregisterSplitSources(assignment));
                executor.registerQueryCancellationCallback(assignment::stop);
            }
            long timeoutMillis = Math.min(sessionVariable.getFirstSplitWaitTimeoutMs(),
                    ConnectContext.get().getExecTimeoutS() * 1000L);
            if (starts != null) {
                assignment.start(timeoutMillis, starts::add);
                boolean admitted = admissionResult;
                return () -> {
                    assignment.awaitFirstSplit(timeoutMillis);
                    finishScanRangeLocations(executor, start, locationProperties, pathPartitionKeys, admitted, true);
                };
            }
            assignment.init(timeoutMillis);
        }
        finishScanRangeLocations(executor, start, locationProperties, pathPartitionKeys, admissionResult, batch);
        return () -> { };
    }

    private void finishScanRangeLocations(StmtExecutor executor, long start, Map<String, String> locationProperties,
            List<String> pathPartitionKeys, boolean admissionResult, boolean batch) throws UserException {
        if (batch) {
            Status cancelReason = executor == null ? null : executor.getPendingCancelReason();
            if (cancelReason != null) {
                throw new UserException(cancelReason.getErrorMsg());
            }
            if (executor != null) {
                executor.getSummaryProfile().setGetSplitsFinishTime();
            }
            FileSplit fileSplit = (FileSplit) splitAssignment.getSampleSplit();
            if (fileSplit == null && !isFileStreamType()) {
                return;
            }
            TFileType locationType = fileSplit.getLocationType();
            selectedSplitNum = numApproximateSplits();
            if (selectedSplitNum < 0) {
                throw new UserException("Approximate split number should not be negative");
            }
            totalFileSize = fileSplit.getLength() * selectedSplitNum;
            long maxWaitTime = sessionVariable.getFetchSplitsMaxWaitTime();
            // Not accurate, only used to estimate concurrency.
            // Here, we must take the max of 1, because
            // in the case of multiple BEs, `numApproximateSplits() / backendPolicy.numBackends()` may be 0,
            // and finally numSplitsPerBE is 0, resulting in no data being queried.
            int numSplitsPerBE = Math.max(selectedSplitNum / backendPolicy.numBackends(), 1);
            for (Backend backend : backendPolicy.getBackends()) {
                SplitSource splitSource = new SplitSource(backend, splitAssignment, maxWaitTime,
                        sessionVariable.getSplitInitialBatchSize());
                splitSources.add(splitSource);
                splitAssignment.publishSource(splitSource, Env.getCurrentEnv().getSplitSourceManager());
                TScanRangeLocations curLocations = newLocations();
                TSplitSource tSource = new TSplitSource();
                tSource.setSplitSourceId(splitSource.getUniqueId());
                tSource.setNumSplits(numSplitsPerBE);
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
            int numBackends = backendPolicy.numBackends();
            List<Split> inputSplits = splitForBackendParallelism(getSplits(numBackends), numBackends);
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

    private TScanRangeLocations splitToScanRange(
            Backend backend,
            Map<String, String> locationProperties,
            Split split,
            List<String> pathPartitionKeys,
            boolean admissionResult) throws UserException {
        FileSplit fileSplit = (FileSplit) split;
        TScanRangeLocations curLocations = newLocations();
        // If fileSplit has partition values, use the values collected from hive partitions.
        // Otherwise, parse partition values from the file path.
        FilePartitionUtils.ParsedColumnsFromPath partitionValuesFromPath =
                fileSplit.getPartitionValues() == null
                        ? FilePartitionUtils.parseColumnsFromPathWithNullInfo(
                                fileSplit.getPathString(), pathPartitionKeys, false)
                        : FilePartitionUtils.normalizeColumnsFromPath(fileSplit.getPartitionValues());

        TFileRangeDesc rangeDesc = createFileRangeDesc(fileSplit, partitionValuesFromPath.getValues(),
                pathPartitionKeys, partitionValuesFromPath.getIsNull());
        TFileCompressType fileCompressType = getFileCompressType(fileSplit);
        rangeDesc.setCompressType(fileCompressType);
        // Seed connector-specific setup with the scan-level default. A connector may then
        // override it with the actual format carried by an individual split.
        rangeDesc.setFormatType(params.getFormatType());
        setScanParams(rangeDesc, fileSplit);
        if (rangeDesc.getFormatType() == TFileFormatType.FORMAT_AVRO && splitAssignment != null) {
            splitAssignment.requireNativeAvro();
        }
        setTargetSplitSize(rangeDesc, sessionVariable,
                !wouldRunSerialOnBe() && supportsBeSplitRefinement(fileSplit));
        rangeDesc.setFileCacheAdmission(admissionResult);

        curLocations.getScanRange().getExtScanRange().getFileScanRange().addToRanges(rangeDesc);
        TScanRangeLocation location = new TScanRangeLocation();
        setLocationPropertiesIfNecessary(backend, fileSplit.getLocationType(), locationProperties);
        location.setBackendId(backend.getId());
        location.setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));
        curLocations.addToLocations(location);
        return curLocations;
    }

    protected boolean supportsBeSplitRefinement(FileSplit split) {
        return true;
    }

    protected boolean supportsFeSplitRefinement(FileSplit split) {
        return isColumnarFormat(params.getFormatType()) && supportsBeSplitRefinement(split);
    }

    List<Split> splitForBackendParallelism(List<Split> splits, int numBackends) throws UserException {
        int desiredSplits = sessionVariable.getMaxFileSplitNum() > 0
                ? Math.min(numBackends, sessionVariable.getMaxFileSplitNum()) : numBackends;
        if (splits.size() >= desiredSplits || coarseSplitSizeForBeRefinement() <= 0
                || isTableLevelCountStarPushdown()) {
            return splits;
        }

        // BE physical children stay on their source BE. Retain a bounded number of FE ranges
        // for cross-BE placement without listing files again or making already ample plans finer.
        PriorityQueue<FileSplit> candidates = new PriorityQueue<>(
                Comparator.comparingLong(FileSplit::getLength).reversed());
        List<Split> result = new ArrayList<>();
        for (Split split : splits) {
            FileSplit fileSplit = (FileSplit) split;
            if (supportsFeSplitRefinement(fileSplit) && getFileCompressType(fileSplit) == TFileCompressType.PLAIN) {
                candidates.add(fileSplit);
            } else {
                result.add(split);
            }
        }
        while (!candidates.isEmpty() && result.size() + candidates.size() < desiredSplits) {
            FileSplit largest = candidates.poll();
            long half = largest.getLength() / 2;
            // Avoid replacing one coarse range with tiny FE tasks merely to reach every BE.
            if (half < sessionVariable.getFileSplitSizeOnBe()) {
                result.add(largest);
                break;
            }
            candidates.add(largest.withRange(largest.getStart(), half));
            candidates.add(largest.withRange(largest.getStart() + half, largest.getLength() - half));
        }
        result.addAll(candidates);
        return result;
    }

    protected long coarseSplitSizeForBeRefinement() {
        return isCoarseSplitPlanningEnabled(sessionVariable) && !wouldRunSerialOnBe()
                ? sessionVariable.getFileSplitSizeOnFe() : -1;
    }

    protected long selectFeSplitSizeForBe(long fallbackSize, TFileFormatType format, boolean supportsBeSplit) {
        long coarseSize = coarseSplitSizeForBeRefinement();
        return supportsBeSplit && isColumnarFormat(format) && coarseSize > 0 ? coarseSize : fallbackSize;
    }

    static void setTargetSplitSize(TFileRangeDesc rangeDesc, SessionVariable sessionVariable) {
        setTargetSplitSize(rangeDesc, sessionVariable, true);
    }

    private static void setTargetSplitSize(TFileRangeDesc rangeDesc, SessionVariable sessionVariable,
            boolean supportsBeSplit) {
        if (supportsBeSplit && canSetBeSplitTarget(rangeDesc, sessionVariable)) {
            rangeDesc.setTargetSplitSize(sessionVariable.getFileSplitSizeOnBe());
        }
    }

    private boolean wouldRunSerialOnBe() {
        // Match BE ScanLocalState's external small-LIMIT rule before enlarging FE ranges.
        return conjuncts.isEmpty() && hasSmallLimitForSerialRead();
    }

    protected boolean hasSmallLimitForSerialRead() {
        return getLimit() > 0 && sessionVariable.enableAdaptivePipelineTaskSerialReadOnLimit
                && getLimit() <= sessionVariable.adaptivePipelineTaskSerialReadOnLimit;
    }

    static boolean canSetBeSplitTarget(TFileRangeDesc rangeDesc, SessionVariable sessionVariable) {
        if (!isCoarseSplitPlanningEnabled(sessionVariable) || !rangeDesc.isSetFormatType()
                || !isColumnarFormat(rangeDesc.getFormatType())) {
            return false;
        }
        return !rangeDesc.isSetTableFormatParams() || !rangeDesc.getTableFormatParams().isSetTableLevelRowCount()
                || rangeDesc.getTableFormatParams().getTableLevelRowCount() < 0;
    }

    // These FE planning gates do not authorize BE refinement: an omitted target only disables coalescing.
    private static boolean isCoarseSplitPlanningEnabled(SessionVariable sessionVariable) {
        // enable_file_scanner_v2 is a deprecated compatibility variable; all file scans use V2.
        return sessionVariable.maxFileScannersConcurrency != 1 && sessionVariable.getFileSplitSizeOnFe() > 0
                && sessionVariable.getFileSplitSizeOnBe() > 0;
    }

    private static boolean isColumnarFormat(TFileFormatType format) {
        // Protected markers retain the physical row groups/stripes needed by BE coalescing.
        return format == TFileFormatType.FORMAT_PARQUET || format == TFileFormatType.FORMAT_PARQUET_PME
                || format == TFileFormatType.FORMAT_ORC || format == TFileFormatType.FORMAT_ORC_ENCRYPTED_DELETES;
    }

    protected void prepareNativeFileSystemParams(Map<String, String> locationProperties) {
        // Native connector tables can mix HDFS and object-store partitions. The scan params are
        // serialized once, before a later batch can reveal the other transport.
        // The connector flattens both transports into one map. HDFS forwards unknown keys
        // to Hadoop. Hive can also supply raw provider aliases alongside canonical AWS keys.
        // Keep native gs.* separate from Hadoop fs.gs.* and retain both OSS-HDFS namespaces.
        Map<String, String> hdfsProperties = new HashMap<>();
        locationProperties.forEach((key, value) -> {
            String name = key.toLowerCase(Locale.ROOT);
            if (!name.startsWith("aws_") && !name.startsWith("s3.") && !name.startsWith("fs.s3a.")
                    && !name.startsWith("s3a.") && !name.startsWith("cos.") && !name.startsWith("obs.")
                    && !name.startsWith("gs.")
                    && (!name.startsWith("oss.") || name.startsWith("oss.hdfs."))
                    && !name.startsWith("fs.s3.") && !name.startsWith("fs.s3n.")
                    && !name.equals("use_path_style") && !name.equals("provider")) {
                hdfsProperties.put(key, value);
            }
        });
        params.setHdfsParams(HdfsResource.generateHdfsParam(hdfsProperties));
        setStoragePropertiesIfNecessary(locationProperties);
    }

    private boolean storagePropertiesInitialized;

    private void setStoragePropertiesIfNecessary(Map<String, String> locationProperties) {
        synchronized (params) {
            if (!storagePropertiesInitialized) {
                // Producers may discover object-store ranges after HDFS ranges. Merge storage
                // settings once without replacing the connector metadata published before them.
                Map<String, String> properties = new HashMap<>(locationProperties);
                if (params.isSetProperties()) {
                    properties.putAll(params.getProperties());
                }
                params.setProperties(properties);
                storagePropertiesInitialized = true;
            }
        }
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
                setStoragePropertiesIfNecessary(locationProperties);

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
        } else if (locationType == TFileType.FILE_S3 || locationType == TFileType.FILE_LOCAL
                || locationType == TFileType.FILE_HTTP) {
            setStoragePropertiesIfNecessary(locationProperties);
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
            // LocationPath already parsed scheme and authority into fsIdentifier, in exactly this
            // "scheme://authority" shape; re-deriving it through hadoop's Path bought nothing. It also
            // emitted the literal "hdfs://null" when a location carried no authority, where
            // fsIdentifier yields "hdfs://".
            rangeDesc.setFsName(fileSplit.getPath().getFsIdentifier());
        }
        rangeDesc.setModificationTime(fileSplit.getModificationTime());
        return rangeDesc;
    }

    // To Support Hive 1.x orc internal column name like (_col0, _col1, _col2...)
    // We need to save mapping from slot name to schema position
    protected void genSlotToSchemaIdMapForOrc() {
        Preconditions.checkNotNull(params);
        List<Column> baseSchema = desc.getTable().getBaseSchema();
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

    /** LIMIT is successful EOF. Keep the lightweight sources reachable for already-issued BE requests. */
    @Override
    public void stopSplitGeneration() {
        if (splitAssignment != null) {
            splitAssignment.stop();
        }
    }

    @Override
    public void stop() {
        if (splitAssignment != null) {
            try {
                splitAssignment.stop();
            } finally {
                unregisterSplitSources(splitAssignment);
            }
        }
    }

    private static void unregisterSplitSources(SplitAssignment assignment) {
        SplitSourceManager manager = Env.getCurrentEnv().getSplitSourceManager();
        for (Long sourceId : assignment.getSources()) {
            manager.removeSplitSource(sourceId);
        }
    }

    public void setQueryTableSnapshot(TableSnapshot tableSnapshot) {
        this.tableSnapshot = tableSnapshot;
    }

    public TableSnapshot getQueryTableSnapshot() {
        return this.tableSnapshot;
    }

    public void setScanParams(TableScanParams scanParams) {
        this.scanParams = scanParams;
    }

    public TableScanParams getScanParams() {
        return this.scanParams;
    }

    /**
     * Whether BE's file cache applies to what this node scans, and therefore whether the engine's file-cache
     * admission governance is meaningful for it. The data this node reads must go through BE's native file
     * readers; JNI-read and remote-protocol scans never populate that cache, so evaluating an admission rule
     * for them only costs the lookup.
     *
     * <p>Defaults to false, which keeps the table-valued-function and remote-Doris scan nodes out of the
     * governance exactly as before. The plugin-driven node answers from the serving connector.</p>
     */
    protected boolean isFileCacheAdmissionApplicable() {
        return false;
    }

    protected boolean fileCacheAdmissionCheck() throws UserException {
        boolean admissionResultAtTableLevel = true;
        TableIf tableIf = getTargetTable();
        String table = tableIf.getName();

        if (tableIf instanceof ExternalTable) {
            ExternalTable externalTableIf = (ExternalTable) tableIf;
            String database = tableIf.getDatabase().getFullName();
            String catalog = externalTableIf.getCatalog().getName();

            if (isFileCacheAdmissionApplicable()) {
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
