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

package org.apache.doris.datasource.iceberg.source;

import org.apache.doris.analysis.AccessPathInfo;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.util.FairTaskExecutor;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.ExternalScanTaskCacheKey;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.ExternalUtil;
import org.apache.doris.datasource.FileQueryScanNode;
import org.apache.doris.datasource.ScanTaskGroups;
import org.apache.doris.datasource.SplitAssignment;
import org.apache.doris.datasource.SplitProducer;
import org.apache.doris.datasource.TableFormatType;
import org.apache.doris.datasource.credentials.CredentialUtils;
import org.apache.doris.datasource.credentials.VendedCredentialsFactory;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.iceberg.IcebergExternalCatalog;
import org.apache.doris.datasource.iceberg.IcebergExternalMetaCache;
import org.apache.doris.datasource.iceberg.IcebergExternalTable;
import org.apache.doris.datasource.iceberg.IcebergMvccSnapshot;
import org.apache.doris.datasource.iceberg.IcebergRuntimeContext;
import org.apache.doris.datasource.iceberg.IcebergSnapshot;
import org.apache.doris.datasource.iceberg.IcebergSnapshotCacheValue;
import org.apache.doris.datasource.iceberg.IcebergSysExternalTable;
import org.apache.doris.datasource.iceberg.IcebergTimestampUtils;
import org.apache.doris.datasource.iceberg.IcebergUtils;
import org.apache.doris.datasource.iceberg.cache.IcebergManifestCacheLoader;
import org.apache.doris.datasource.iceberg.cache.IcebergManifestLoader;
import org.apache.doris.datasource.iceberg.cache.ManifestCacheValue;
import org.apache.doris.datasource.iceberg.profile.IcebergMetricsReporter;
import org.apache.doris.datasource.iceberg.source.IcebergDeleteFileFilter.EqualityDelete;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.property.storage.StorageProperties;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Unhex;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.cache.SqlCacheVersion;
import org.apache.doris.qe.cache.SqlCacheVersionProvider;
import org.apache.doris.spi.Split;
import org.apache.doris.statistics.StatisticalType;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TAccessPathType;
import org.apache.doris.thrift.TColumnAccessPath;
import org.apache.doris.thrift.TColumnCategory;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TIcebergDeleteFileDesc;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TNestedField;
import org.apache.doris.thrift.schema.external.TSchema;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.FluentIterable;
import com.google.common.collect.Lists;
import com.google.common.io.BaseEncoding;
import com.google.gson.JsonObject;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BatchScan;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFileIndex;
import org.apache.iceberg.DorisDataTableScan;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.PositionDeletesScanTask;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SplittableScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.metrics.ScanMetricsUtil;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.ScanTaskUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Executor;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class IcebergScanNode extends FileQueryScanNode {
    private static final long MAX_RETAINED_SERIALIZED_TASK_BYTES = 16L * 1024 * 1024;
    private static final int MAX_UNCACHED_MANIFEST_WINDOW_FILES = 30_000;

    public static final int MIN_DELETE_FILE_SUPPORT_VERSION = 2;
    static final int ICEBERG_SCAN_SEMANTICS_VERSION = 2;
    private static final Logger LOG = LogManager.getLogger(IcebergScanNode.class);

    private IcebergSource source;
    private Table icebergTable;
    private List<String> pushdownIcebergPredicates = Lists.newArrayList();
    // If tableLevelPushDownCount is true, means we can do count push down opt at table level.
    // which means all splits have no position/equality delete files,
    // so for query like "select count(*) from ice_tbl", we can get count from snapshot row count info directly.
    // If tableLevelPushDownCount is false, means we can't do count push down opt at table level,
    // But for part of splits which have no position/equality delete files, we can still do count push down opt.
    // And for split level count push down opt, the flag is set in each split.
    private boolean tableLevelPushDownCount = false;
    private long countFromSnapshot;
    private static final long COUNT_WITH_PARALLEL_SPLITS = 10000;
    private long targetSplitSize = 0;
    private long maxRetainedSerializedTaskBytes = MAX_RETAINED_SERIALIZED_TASK_BYTES;
    // Used to avoid repeatedly calculating partition info map for the same
    // partition data and spec.
    private Map<Pair<Integer, PartitionData>, Map<String, String>> partitionMapInfos;
    private List<String> orderedPathPartitionKeys;
    private List<String> orderedPartitionMetadataKeys;
    private boolean enableMappingVarbinaryForPartitionMetadata;
    private boolean enableMappingTimestampTzForPartitionMetadata;
    // Whether the table's CURRENT default spec is partitioned. Display/accounting only: it gates what
    // counts as a scanned partition (selectedPartitionNum, numApproximateSplits), preserving the legacy
    // numbers for a table that evolved to an unpartitioned spec.
    private boolean isPartitionedTable;
    private Boolean requiresRowId;
    // Whether ANY spec of the table is partitioned. This is the READ gate: data files written under an
    // older partitioned spec still carry their identity values, and must keep sending them even after
    // the default spec evolved to unpartitioned.
    private boolean hasPartitionedSpec;
    private int formatVersion;
    private ExecutionAuthenticator preExecutionAuthenticator;
    private IcebergRuntimeContext runtimeContext;
    private Boolean frozenEnableMappingVarbinary;
    private Boolean frozenEnableMappingTimestampTz;
    // The exact generation behind the pinned frozen snapshot this node plans and scans, retained
    // so asynchronous split planning outlives a generation owned by another statement.
    private IcebergSnapshotCacheValue frozenGenerationSource;
    private TableScan icebergTableScan;
    private Schema querySchema;
    // Store PropertiesMap, including vended credentials or static credentials
    // get them in doInitialize() to ensure internal consistency of ScanNode
    private Map<StorageProperties.Type, StorageProperties> storagePropertiesMap;
    private Map<String, String> backendStorageProperties;
    private long manifestCacheHits;
    private long manifestCacheMisses;
    private long manifestCacheFailures;
    private boolean uniqueStatementScan;
    // The equality-delete preflight follows the real split path and hands its exact materialized
    // result to split dispatch instead of planning the same scan a second time.
    private List<FileScanTask> preplannedFileScanTasks;
    private Schema plannedScanSchema;
    private EqualitySchemaHistory equalityHistory;
    private Optional<Map<Integer, List<String>>> plannedNameMapping = Optional.empty();
    private final Map<Set<Integer>, TSchema> equalityDeleteSchemaCache = new HashMap<>();

    // Cached values for LocationPath creation optimization
    // These are lazily initialized on first use to avoid parsing overhead for each file
    private boolean locationPathCacheInitialized = false;
    private StorageProperties cachedStorageProperties;
    private String cachedSchema;
    private String cachedFsIdPrefix;
    // Cache for path prefix transformation to avoid repeated S3URI parsing
    // Maps original path prefix (e.g., "https://bucket.s3.amazonaws.com/") to normalized prefix (e.g., "s3://bucket/")
    private String cachedOriginalPathPrefix;
    private String cachedNormalizedPathPrefix;
    private String cachedFsIdentifier;

    private Boolean isBatchMode = null;
    private Boolean canUseSnapshotCount = null;
    private boolean isSystemTable = false;

    // ReferencedDataFile path -> List<DeleteFile> / List<TIcebergDeleteFileDesc> (exclude equal delete)
    public Map<String, List<DeleteFile>> deleteFilesByReferencedDataFile = new HashMap<>();
    public Map<String, List<TIcebergDeleteFileDesc>> deleteFilesDescByReferencedDataFile = new HashMap<>();

    @Override
    protected String getHiveParquetTimeZone() {
        // Iceberg timestamp annotations remain authoritative when the table is discovered through HMS.
        return "";
    }

    // for test
    @VisibleForTesting
    public IcebergScanNode(PlanNodeId id, TupleDescriptor desc, SessionVariable sv, ScanContext scanContext) {
        super(id, desc, "ICEBERG_SCAN_NODE", StatisticalType.ICEBERG_SCAN_NODE, scanContext, false, sv);
    }

    /**
     * External file scan node for Query iceberg table
     * needCheckColumnPriv: Some of ExternalFileScanNode do not need to check column priv
     * eg: s3 tvf
     * These scan nodes do not have corresponding catalog/database/table info, so no need to do priv check
     */
    public IcebergScanNode(PlanNodeId id, TupleDescriptor desc, boolean needCheckColumnPriv, SessionVariable sv,
            ScanContext scanContext) {
        super(id, desc, "ICEBERG_SCAN_NODE", StatisticalType.ICEBERG_SCAN_NODE,
                scanContext, needCheckColumnPriv, sv);

        ExternalTable table = (ExternalTable) desc.getTable();
        initIcebergSource(table);
    }

    public IcebergScanNode(PlanNodeId id, TupleDescriptor desc, IcebergSysExternalTable sysExternalTable,
            SessionVariable sv, ScanContext scanContext) {
        super(id, desc, "ICEBERG_SCAN_NODE", StatisticalType.ICEBERG_SCAN_NODE,
                scanContext, false, sv);
        isSystemTable = true;
        initIcebergSource(sysExternalTable);
    }

    private void initIcebergSource(ExternalTable table) {
        if (table instanceof HMSExternalTable) {
            source = new IcebergHMSSource((HMSExternalTable) table, desc);
        } else if (table instanceof IcebergExternalTable || table instanceof IcebergSysExternalTable) {
            if (table instanceof IcebergSysExternalTable) {
                isSystemTable = true;
            }
            String catalogType = table instanceof IcebergExternalTable
                    ? ((IcebergExternalTable) table).getIcebergCatalogType()
                    : ((IcebergSysExternalTable) table).getSourceTable().getIcebergCatalogType();
            switch (catalogType) {
                case IcebergExternalCatalog.ICEBERG_HMS:
                case IcebergExternalCatalog.ICEBERG_REST:
                case IcebergExternalCatalog.ICEBERG_DLF:
                case IcebergExternalCatalog.ICEBERG_GLUE:
                case IcebergExternalCatalog.ICEBERG_HADOOP:
                case IcebergExternalCatalog.ICEBERG_JDBC:
                case IcebergExternalCatalog.ICEBERG_S3_TABLES:
                    source = new IcebergApiSource(table, desc, columnNameToRange);
                    break;
                default:
                    Preconditions.checkState(false, "Unknown iceberg catalog type: " + catalogType);
                    break;
            }
        }
        Preconditions.checkNotNull(source);
    }

    @Override
    protected void doInitialize() throws UserException {
        long startTime = System.currentTimeMillis();
        try {
            getRelationSnapshot();
            icebergTable = source.getIcebergTable();
            icebergTable = useFrozenTableGeneration(icebergTable);
            partitionMapInfos = new HashMap<>();
            getQuerySchema();
            initializePartitionMetadata();
            isPartitionedTable = icebergTable.spec().isPartitioned();
            hasPartitionedSpec = IcebergUtils.hasPartitionedSpec(icebergTable);
            // Metadata tables (system tables) are not BaseTable instances, so we need to handle this case
            if (icebergTable instanceof BaseTable) {
                formatVersion = ((BaseTable) icebergTable).operations().current().formatVersion();
            } else {
                // For metadata tables (e.g., snapshots, history), use a default format version
                // These tables are always readable regardless of format version
                formatVersion = MIN_DELETE_FILE_SUPPORT_VERSION;
            }
            if (runtimeContext == null) {
                preExecutionAuthenticator = source.getCatalog().getExecutionAuthenticator();
                storagePropertiesMap = VendedCredentialsFactory.getStoragePropertiesMapWithVendedCredentials(
                        source.getCatalog().getCatalogProperty().getMetastoreProperties(),
                        source.getCatalog().getCatalogProperty().getStoragePropertiesMap(), icebergTable);
            } else {
                preExecutionAuthenticator = runtimeContext.getAuthenticator();
                storagePropertiesMap = VendedCredentialsFactory.getStoragePropertiesMapWithVendedCredentials(
                        runtimeContext.getMetastoreProperties(), runtimeContext.getStorageProperties(), icebergTable);
            }
            storagePropertiesMap = IcebergUtils.selectEffectiveStorageProperties(storagePropertiesMap);
            backendStorageProperties = CredentialUtils.getBackendPropertiesFromStorageMap(storagePropertiesMap);
        } finally {
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetTableMetaTime(System.currentTimeMillis() - startTime);
            }
        }
        super.doInitialize();
        // This gate must run during shared initialization: batch split assignment bypasses
        // doGetSplits(), but it must never assign a semantic Variant projection to an old BE.
        checkVariantBackendCompatibilityForCurrentScan(backendPolicy.getBackends());
    }

    void checkVariantBackendCompatibilityForCurrentScan(Iterable<Backend> backends)
            throws UserException {
        boolean metadataCountProven = false;
        if (isTableLevelCountStarPushdown()) {
            // COUNT(*) is metadata-only only after isBatchMode() has obtained a nonnegative snapshot
            // count. Missing summaries or delete semantics fall back to real Variant file reads.
            isBatchMode();
            metadataCountProven = tableLevelPushDownCount;
        }
        boolean projectsVariant = !metadataCountProven && projectsVariant(desc);
        checkVariantBackendCompatibility(projectsVariant, backends);
    }

    private Optional<Map<Integer, List<String>>> extractNameMapping() throws UserException {
        Optional<MvccSnapshot> snapshot = getPinnedRelationSnapshot();
        if (snapshot.isPresent() && snapshot.get() instanceof IcebergMvccSnapshot) {
            // The mapping must come from the same metadata generation as the pinned schema; a
            // property-only refresh can otherwise change alias semantics within one statement.
            return ((IcebergMvccSnapshot) snapshot.get()).getSnapshotCacheValue().getNameMapping();
        }
        return IcebergUtils.getNameMapping(icebergTable);
    }

    private Optional<MvccSnapshot> getPinnedRelationSnapshot() {
        Optional<MvccSnapshot> snapshot = getRelationSnapshot();
        // Legacy planner paths do not transport relation-local metadata, but their statement
        // context still owns the same fence; use it only when the scan itself has none.
        return snapshot.isPresent() ? snapshot : MvccUtil.getSnapshotFromContext(source.getTargetTable());
    }

    @Override
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
        if (split instanceof IcebergSplit) {
            setIcebergParams(rangeDesc, (IcebergSplit) split);
        }
    }

    private void setIcebergParams(TFileRangeDesc rangeDesc, IcebergSplit icebergSplit) {
        TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
        tableFormatFileDesc.setTableFormatType(icebergSplit.getTableFormatType().value());
        TIcebergFileDesc fileDesc = new TIcebergFileDesc();
        if (isSystemTable && icebergSplit.isPositionDeleteSystemTableSplit()) {
            setIcebergPositionDeleteSysTableParams(rangeDesc, icebergSplit, tableFormatFileDesc, fileDesc);
            return;
        }
        if (isSystemTable) {
            rangeDesc.setFormatType(TFileFormatType.FORMAT_JNI);
            tableFormatFileDesc.setTableLevelRowCount(-1);
            fileDesc.setSerializedSplit(icebergSplit.getSerializedSplit());
            tableFormatFileDesc.setIcebergParams(fileDesc);
            rangeDesc.setTableFormatParams(tableFormatFileDesc);
            rangeDesc.unsetColumnsFromPath();
            rangeDesc.unsetColumnsFromPathKeys();
            rangeDesc.unsetColumnsFromPathIsNull();
            return;
        }
        // update for every split file format
        rangeDesc.setFormatType(toTFileFormatType(icebergSplit.getSplitFileFormat()));
        if (tableLevelPushDownCount) {
            tableFormatFileDesc.setTableLevelRowCount(icebergSplit.getTableLevelRowCount());
        } else {
            // MUST explicitly set to -1, to be distinct from valid row count >= 0
            tableFormatFileDesc.setTableLevelRowCount(-1);
        }
        fileDesc.setFormatVersion(formatVersion);
        fileDesc.setOriginalFilePath(icebergSplit.getOriginalPath());
        if (icebergSplit.getEqualityDeleteSchema() != null) {
            fileDesc.setEqualityDeleteSchema(icebergSplit.getEqualityDeleteSchema());
        }
        if (icebergSplit.getPartitionSpecId() != null) {
            fileDesc.setPartitionSpecId(icebergSplit.getPartitionSpecId());
        }
        if (icebergSplit.getPartitionDataJson() != null) {
            fileDesc.setPartitionDataJson(icebergSplit.getPartitionDataJson());
        }
        if (formatVersion >= 3) {
            fileDesc.setFirstRowId(icebergSplit.getFirstRowId());
            fileDesc.setLastUpdatedSequenceNumber(icebergSplit.getLastUpdatedSequenceNumber());
        }
        if (formatVersion < MIN_DELETE_FILE_SUPPORT_VERSION) {
            fileDesc.setContent(FileContent.DATA.id());
        } else {
            fileDesc.setDeleteFiles(new ArrayList<>());
            for (IcebergDeleteFileFilter filter : icebergSplit.getDeleteFileFilters()) {
                TIcebergDeleteFileDesc deleteFileDesc = new TIcebergDeleteFileDesc();
                String deleteFilePath = filter.getDeleteFilePath();
                LocationPath locationPath = LocationPath.of(deleteFilePath, icebergSplit.getConfig());
                deleteFileDesc.setPath(locationPath.toStorageLocation().toString());
                deleteFileDesc.setFileSize(filter.getFilesize());
                setDeleteFileFormat(deleteFileDesc, filter.getFileformat());
                if (filter instanceof IcebergDeleteFileFilter.PositionDelete) {
                    IcebergDeleteFileFilter.PositionDelete positionDelete =
                            (IcebergDeleteFileFilter.PositionDelete) filter;
                    OptionalLong lowerBound = positionDelete.getPositionLowerBound();
                    OptionalLong upperBound = positionDelete.getPositionUpperBound();
                    if (lowerBound.isPresent()) {
                        deleteFileDesc.setPositionLowerBound(lowerBound.getAsLong());
                    }
                    if (upperBound.isPresent()) {
                        deleteFileDesc.setPositionUpperBound(upperBound.getAsLong());
                    }
                    deleteFileDesc.setContent(IcebergDeleteFileFilter.PositionDelete.type());

                    if (filter instanceof IcebergDeleteFileFilter.DeletionVector) {
                        IcebergDeleteFileFilter.DeletionVector dv = (IcebergDeleteFileFilter.DeletionVector) filter;
                        deleteFileDesc.setContentOffset(dv.getContentOffset());
                        deleteFileDesc.setContentSizeInBytes(dv.getContentLength());
                        deleteFileDesc.setContent(IcebergDeleteFileFilter.DeletionVector.type());
                    }
                } else {
                    IcebergDeleteFileFilter.EqualityDelete equalityDelete =
                            (IcebergDeleteFileFilter.EqualityDelete) filter;
                    deleteFileDesc.setFieldIds(equalityDelete.getFieldIds());
                    deleteFileDesc.setContent(EqualityDelete.type());
                }
                fileDesc.addToDeleteFiles(deleteFileDesc);
            }

            // Filter out equality delete files from deleteFilesByReferencedDataFile as well.
            List<DeleteFile> nonEqualityDeleteFiles = new ArrayList<>();
            for (DeleteFile df : icebergSplit.getDeleteFiles()) {
                if (df.content() != FileContent.EQUALITY_DELETES) {
                    nonEqualityDeleteFiles.add(df);
                }
            }
            deleteFilesByReferencedDataFile.put(icebergSplit.getOriginalPath(), nonEqualityDeleteFiles);
            List<TIcebergDeleteFileDesc> nonEqualityDeleteFileDesc = new ArrayList<>();
            for (TIcebergDeleteFileDesc df : fileDesc.getDeleteFiles()) {
                if (df.getContent() != EqualityDelete.type()) {
                    nonEqualityDeleteFileDesc.add(df);
                }
            }
            deleteFilesDescByReferencedDataFile.put(icebergSplit.getOriginalPath(), nonEqualityDeleteFileDesc);
        }
        tableFormatFileDesc.setIcebergParams(fileDesc);
        setPartitionValues(rangeDesc, icebergSplit.getIcebergPartitionValues());
        rangeDesc.setTableFormatParams(tableFormatFileDesc);
    }

    private List<String> getOrderedPathPartitionKeys() {
        if (orderedPathPartitionKeys == null) {
            initializePartitionMetadata();
        }
        return orderedPathPartitionKeys;
    }

    private List<String> getOrderedPartitionMetadataKeys() {
        if (orderedPartitionMetadataKeys == null) {
            initializePartitionMetadata();
        }
        return orderedPartitionMetadataKeys;
    }

    private void initializePartitionMetadata() {
        if (isSystemTable || icebergTable == null) {
            orderedPathPartitionKeys = Collections.emptyList();
            orderedPartitionMetadataKeys = Collections.emptyList();
            return;
        }
        Schema scanSchema = getPartitionMetadataScanSchema();
        enableMappingVarbinaryForPartitionMetadata = getEnableMappingVarbinary();
        enableMappingTimestampTzForPartitionMetadata = getEnableMappingTimestampTz();
        if (sessionVariable.enableFileScannerV2) {
            // Classify every identity column of EVERY spec as a partition key, like master does. A file
            // written under an older identity spec carries its value in the manifest only, and BE uses a
            // split partition value just for a column FE marked as a partition key, so the intersection
            // below would leave that value unused and the column read as NULL. Files that carry no value
            // for the column (a spec without it) are unaffected: the v2 column mapper falls back to the
            // physical field when the split has no partition value for a partition key.
            orderedPathPartitionKeys = Collections.unmodifiableList(
                    IcebergUtils.getIdentityPartitionColumns(icebergTable, scanSchema,
                            enableMappingVarbinaryForPartitionMetadata,
                            enableMappingTimestampTzForPartitionMetadata));
        } else {
            // v1 has no such per-file fallback: a partition key it cannot fill from the split is not read
            // from the file either. Keep the columns common to all specs so those files stay readable.
            orderedPathPartitionKeys = Collections.unmodifiableList(
                    IcebergUtils.getCommonIdentityPartitionColumns(icebergTable, scanSchema,
                            enableMappingVarbinaryForPartitionMetadata,
                            enableMappingTimestampTzForPartitionMetadata));
        }
        orderedPartitionMetadataKeys = orderedPathPartitionKeys;
    }

    private Schema getPartitionMetadataScanSchema() {
        if (plannedScanSchema != null) {
            return plannedScanSchema;
        }
        if (querySchema != null) {
            return querySchema;
        }
        return Preconditions.checkNotNull(
                icebergTable.schema(), "Schema for Iceberg scan is null");
    }

    @VisibleForTesting
    void setPartitionValues(TFileRangeDesc rangeDesc, Map<String, String> partitionValues) {
        rangeDesc.unsetColumnsFromPathKeys();
        rangeDesc.unsetColumnsFromPath();
        rangeDesc.unsetColumnsFromPathIsNull();

        List<String> orderedPartitionKeys = getOrderedPartitionMetadataKeys();
        if (orderedPartitionKeys.isEmpty() || partitionValues == null || partitionValues.isEmpty()) {
            return;
        }

        List<String> fromPathKeys = new ArrayList<>(orderedPartitionKeys.size());
        List<String> fromPathValues = new ArrayList<>(orderedPartitionKeys.size());
        List<Boolean> fromPathIsNull = new ArrayList<>(orderedPartitionKeys.size());
        for (String partitionKey : orderedPartitionKeys) {
            if (!partitionValues.containsKey(partitionKey)) {
                continue;
            }
            String partitionValue = partitionValues.get(partitionKey);
            fromPathKeys.add(partitionKey);
            fromPathValues.add(partitionValue == null ? "" : partitionValue);
            fromPathIsNull.add(partitionValue == null);
        }
        if (fromPathKeys.isEmpty()) {
            return;
        }
        rangeDesc.setColumnsFromPathKeys(fromPathKeys);
        rangeDesc.setColumnsFromPath(fromPathValues);
        rangeDesc.setColumnsFromPathIsNull(fromPathIsNull);
    }

    private void setIcebergPositionDeleteSysTableParams(TFileRangeDesc rangeDesc, IcebergSplit icebergSplit,
            TTableFormatFileDesc tableFormatFileDesc, TIcebergFileDesc fileDesc) {
        rangeDesc.setFormatType(icebergSplit.getPositionDeleteFileFormat());
        tableFormatFileDesc.setTableLevelRowCount(-1);
        fileDesc.setContent(icebergSplit.getPositionDeleteContent());

        if (icebergSplit.getPartitionSpecId() != null) {
            fileDesc.setPartitionSpecId(icebergSplit.getPartitionSpecId());
        }
        if (icebergSplit.getPartitionDataJson() != null) {
            fileDesc.setPartitionDataJson(icebergSplit.getPartitionDataJson());
        }

        TIcebergDeleteFileDesc deleteFileDesc = new TIcebergDeleteFileDesc();
        deleteFileDesc.setPath(rangeDesc.getPath());
        deleteFileDesc.setOriginalPath(icebergSplit.getPositionDeleteOriginalPath());
        deleteFileDesc.setFileFormat(icebergSplit.getPositionDeleteFileFormat());
        deleteFileDesc.setContent(icebergSplit.getPositionDeleteContent());
        if (rangeDesc.isSetFileSize()) {
            deleteFileDesc.setFileSize(rangeDesc.getFileSize());
        }
        if (icebergSplit.getPositionDeleteContentOffset() != null) {
            deleteFileDesc.setContentOffset(icebergSplit.getPositionDeleteContentOffset());
        }
        if (icebergSplit.getPositionDeleteContentSizeInBytes() != null) {
            deleteFileDesc.setContentSizeInBytes(icebergSplit.getPositionDeleteContentSizeInBytes());
        }
        if (icebergSplit.getPositionDeleteReferencedDataFilePath() != null) {
            deleteFileDesc.setReferencedDataFilePath(icebergSplit.getPositionDeleteReferencedDataFilePath());
        }
        fileDesc.setDeleteFiles(Lists.newArrayList(deleteFileDesc));
        tableFormatFileDesc.setIcebergParams(fileDesc);
        rangeDesc.setTableFormatParams(tableFormatFileDesc);
        rangeDesc.unsetColumnsFromPath();
        rangeDesc.unsetColumnsFromPathKeys();
        rangeDesc.unsetColumnsFromPathIsNull();
    }

    @Override
    protected List<String> getDeleteFiles(TFileRangeDesc rangeDesc) {
        List<String> deleteFiles = new ArrayList<>();
        if (rangeDesc == null || !rangeDesc.isSetTableFormatParams()) {
            return deleteFiles;
        }
        TTableFormatFileDesc tableFormatParams = rangeDesc.getTableFormatParams();
        if (tableFormatParams == null || !tableFormatParams.isSetIcebergParams()) {
            return deleteFiles;
        }
        TIcebergFileDesc icebergParams = tableFormatParams.getIcebergParams();
        if (icebergParams == null || !icebergParams.isSetDeleteFiles()) {
            return deleteFiles;
        }
        List<TIcebergDeleteFileDesc> icebergDeleteFiles = icebergParams.getDeleteFiles();
        if (icebergDeleteFiles == null) {
            return deleteFiles;
        }
        for (TIcebergDeleteFileDesc deleteFile : icebergDeleteFiles) {
            if (deleteFile != null && deleteFile.isSetPath()) {
                deleteFiles.add(deleteFile.getPath());
            }
        }
        return deleteFiles;
    }

    private void setDeleteFileFormat(TIcebergDeleteFileDesc deleteFileDesc, FileFormat fileFormat) {
        if (fileFormat == FileFormat.PARQUET) {
            deleteFileDesc.setFileFormat(TFileFormatType.FORMAT_PARQUET);
        } else if (fileFormat == FileFormat.ORC) {
            deleteFileDesc.setFileFormat(TFileFormatType.FORMAT_ORC);
        }
    }

    private TFileFormatType toTFileFormatType(FileFormat fileFormat) {
        if (fileFormat == FileFormat.PARQUET) {
            return TFileFormatType.FORMAT_PARQUET;
        } else if (fileFormat == FileFormat.ORC) {
            return TFileFormatType.FORMAT_ORC;
        }
        throw new UnsupportedOperationException("Unsupported Iceberg data file format: " + fileFormat);
    }

    private String getDeleteFileContentType(int content) {
        // Iceberg file type: 0: data, 1: position delete, 2: equality delete, 3: deletion vector
        switch (content) {
            case 1:
                return "position_delete";
            case 2:
                return "equality_delete";
            case 3:
                return "deletion_vector";
            default:
                return "unknown";
        }
    }

    public void createScanRangeLocations() throws UserException {
        Schema scanSchema = getQuerySchema();
        // Metadata (system) table scans never resolve physical data columns by name, so a malformed
        // name-mapping property must not fail them. Data scans are validated here instead: a
        // malformed schema.name-mapping.default is a metadata fault that Iceberg would reject too.
        Optional<Map<Integer, List<String>>> nameMapping =
                isSystemTable ? Optional.empty() : extractNameMapping();
        Set<Integer> equalityDeleteFieldIds = Collections.emptySet();
        if (!isSystemTable) {
            ConnectContext context = Preconditions.checkNotNull(ConnectContext.get(),
                    "Connect context is required for Iceberg scan planning");
            checkFileScannerV1BackendCompatibility(
                    context.getSessionVariable().enableFileScannerV2, backendPolicy.getBackends());
            boolean batchMode = isBatchMode();
            boolean batchMayHaveEqualityDeletes = shouldInspectBatchEqualityDeletes(
                    batchMode, backendPolicy.getBackends()) && mayHaveEqualityDeletes();
            if (shouldPlanExactTasksForCompatibility(
                    batchMode, batchMayHaveEqualityDeletes, backendPolicy.getBackends())) {
                // During a rolling upgrade, fall back to the exact non-batch task set. Snapshot
                // summaries are table-wide and cannot prove whether this query's filtered batch
                // tasks need the new equality-delete schema carrier.
                isBatchMode = false;
                batchMode = false;
            }
            equalityDeleteFieldIds = getEqualityDeleteFieldIdsForPlanning();
            boolean mayHaveEqualityDeletes = !equalityDeleteFieldIds.isEmpty()
                    || (batchMode && batchMayHaveEqualityDeletes);
            checkNameMappingBackendCompatibility(
                    scanSchema, desc.getSlots(), equalityDeleteFieldIds,
                    nameMapping, backendPolicy.getBackends());
            boolean requiresCurrentSemantics = requiresRecursiveInitialDefaultMaterialization(
                    scanSchema, desc.getSlots()) || mayHaveEqualityDeletes;
            if (!requiresCurrentSemantics
                    && hasSmoothUpgradeSourceBackend(backendPolicy.getBackends())) {
                requiresCurrentSemantics = requiresMissingRequiredFieldRejection(
                        scanSchema, desc.getSlots(), getRequiredFieldSchemaHistory(scanSchema));
            }
            if (requiresCurrentSemantics) {
                checkCurrentIcebergScanSemanticsBackendCompatibility(backendPolicy.getBackends());
            }
        }
        plannedScanSchema = scanSchema;
        plannedNameMapping = nameMapping;
        enableCurrentIcebergScanSemantics();
        super.createScanRangeLocations();

        initializeIcebergSchemaInfo(nameMapping, scanSchema, equalityDeleteFieldIds);
    }

    @VisibleForTesting
    void initializeIcebergSchemaInfo(Optional<Map<Integer, List<String>>> nameMapping,
            Schema scanSchema, Set<Integer> equalityDeleteFieldIds) throws UserException {
        List<NestedField> schemaFields = getSchemaFieldsForScan(
                scanSchema, equalityDeleteFieldIds);
        List<Column> scanColumns = getScanColumns(schemaFields);

        // Equality-delete keys are hidden scan dependencies and need not appear in the query
        // projection. The carrier also includes dropped primitive fields from schema history so a
        // still-applicable equality delete can resolve its field ID after a schema-only drop.
        // An identity partition column can also be a physical field in files written by an older
        // partition spec, so preserving the complete query schema is required for partition
        // evolution.
        params.setCurrentSchemaId(-1L);
        params.addToHistorySchemaInfo(buildIcebergSchema(scanColumns, schemaFields, nameMapping));
    }

    private TSchema buildIcebergSchema(List<Column> columns, List<NestedField> fields,
            Optional<Map<Integer, List<String>>> nameMapping) {
        TSchema schema = ExternalUtil.createSchemaInfoForAllColumn(-1L, columns,
                nameMapping.orElse(Collections.emptyMap()), nameMapping.isPresent(),
                IcebergUtils.getSerializedInitialDefaults(fields, getEnableMappingTimestampTz()),
                IcebergUtils.getBinaryLikeFieldIds(fields), IcebergUtils.getRequiredFieldIds(fields));
        // Parquet INT96 has no UTC annotation. Use the Iceberg field type for both scan and
        // split schemas so hidden equality keys and projected values represent the same instant.
        Map<Integer, NestedField> byId = TypeUtil.indexById(Types.StructType.of(fields));
        if (schema.getRootField().isSetFields()) {
            schema.getRootField().getFields().forEach(ptr -> markTimestampInstants(ptr.getFieldPtr(), byId));
        }
        return schema;
    }

    private static void markTimestampInstants(TField field, Map<Integer, NestedField> byId) {
        NestedField sourceField = byId.get(field.getId());
        if (sourceField != null && sourceField.type().typeId() == Type.TypeID.TIMESTAMP
                && ((Types.TimestampType) sourceField.type()).shouldAdjustToUTC()) {
            field.setTimestampIsAdjustedToUtc(true);
        }
        if (!field.isSetNestedField()) {
            return;
        }
        TNestedField nested = field.getNestedField();
        if (nested.isSetStructField() && nested.getStructField().isSetFields()) {
            nested.getStructField().getFields().forEach(ptr -> markTimestampInstants(ptr.getFieldPtr(), byId));
        } else if (nested.isSetArrayField()) {
            markTimestampInstants(nested.getArrayField().getItemField().getFieldPtr(), byId);
        } else if (nested.isSetMapField()) {
            markTimestampInstants(nested.getMapField().getKeyField().getFieldPtr(), byId);
            markTimestampInstants(nested.getMapField().getValueField().getFieldPtr(), byId);
        }
    }

    @VisibleForTesting
    List<Column> getScanColumns(Schema scanSchema) {
        return getScanColumns(scanSchema.columns());
    }

    private List<Column> getScanColumns(List<NestedField> schemaFields) {
        if (isSystemTable) {
            return source.getTargetTable().getColumns();
        }
        List<Column> scanColumns = new ArrayList<>();
        for (NestedField field : schemaFields) {
            scanColumns.add(IcebergUtils.parseField(
                    field, getEnableMappingVarbinary(), getEnableMappingTimestampTz()));
        }
        return IcebergUtils.appendRowLineageColumnsForV3(scanColumns, icebergTable);
    }

    @VisibleForTesting
    void enableCurrentIcebergScanSemantics() {
        // This explicit capability is the rollout boundary: old FE plans must keep legacy values
        // when fragments run on a mixture of old and new BEs.
        params.setIcebergScanSemanticsVersion(ICEBERG_SCAN_SEMANTICS_VERSION);
    }

    /**
     * Build the schema metadata carrier used by both scanners and equality-delete readers.
     *
     * <p>Non-batch scans preplan their exact tasks, so their equality field IDs can extend the
     * query-wide carrier here. Batch scans keep planning lazy and attach any required historical
     * fragments to the exact split instead. In both modes, unrelated dropped types stay outside the
     * serialized schema.
     */
    @VisibleForTesting
    List<NestedField> getSchemaFieldsForScan(
            Schema scanSchema, Set<Integer> equalityDeleteFieldIds) throws UserException {
        List<NestedField> fields = new ArrayList<>(scanSchema.columns());
        if (isSystemTable || equalityDeleteFieldIds.isEmpty()) {
            return fields;
        }

        Set<Integer> missingFieldIds = new HashSet<>(equalityDeleteFieldIds);
        missingFieldIds.removeAll(TypeUtil.indexById(scanSchema.asStruct()).keySet());
        if (missingFieldIds.isEmpty()) {
            return fields;
        }

        EqualitySchemaHistory history = equalitySchemaHistory(scanSchema);
        history.indexKeys(missingFieldIds);
        Map<Integer, Set<Integer>> selectedBySchema = new TreeMap<>();
        for (int fieldId : missingFieldIds) {
            Integer index = history.nearest.get(fieldId);
            Preconditions.checkState(index != null,
                    "Iceberg equality-delete fields are absent from schema history: %s", fieldId);
            selectedBySchema.computeIfAbsent(index, ignored -> new HashSet<>()).add(fieldId);
        }
        for (Map.Entry<Integer, Set<Integer>> selection : selectedBySchema.entrySet()) {
            Schema schema = history.candidates.get(selection.getKey());
            for (int fieldId : selection.getValue()) {
                Preconditions.checkState(schema.findField(fieldId).type().isPrimitiveType(),
                        "Iceberg equality-delete field %s must be primitive", fieldId);
            }
            Schema selected = TypeUtil.select(schema, selection.getValue());
            mergeHistoricalEqualityFields(fields, withRetainedRelaxations(selected.columns(), history));
        }
        return fields;
    }

    private TSchema getEqualityDeleteSchema(Set<Integer> equalityDeleteFieldIds)
            throws UserException {
        if (equalityDeleteFieldIds.isEmpty()) {
            return null;
        }
        Preconditions.checkState(plannedScanSchema != null,
                "Iceberg scan schema must be pinned before split planning");
        Set<Integer> missingFieldIds = new HashSet<>(equalityDeleteFieldIds);
        missingFieldIds.removeAll(TypeUtil.indexById(plannedScanSchema.asStruct()).keySet());
        if (missingFieldIds.isEmpty()) {
            return null;
        }
        Set<Integer> cacheKey = Collections.unmodifiableSet(new HashSet<>(missingFieldIds));
        TSchema cached = equalityDeleteSchemaCache.get(cacheKey);
        if (cached != null) {
            return cached;
        }

        Schema mergedSchema = new Schema(
                getSchemaFieldsForScan(plannedScanSchema, missingFieldIds));
        List<NestedField> selectedFields = TypeUtil.select(mergedSchema, missingFieldIds).columns();
        List<Column> selectedColumns = new ArrayList<>();
        for (NestedField field : selectedFields) {
            selectedColumns.add(IcebergUtils.parseField(
                    field, getEnableMappingVarbinary(), getEnableMappingTimestampTz()));
        }
        TSchema schema = buildIcebergSchema(selectedColumns, selectedFields, plannedNameMapping);
        equalityDeleteSchemaCache.put(cacheKey, schema);
        return schema;
    }

    // One scan pins one table generation. Split-specific key sets share its history, but
    // field names and defaults must come from the nearest definition on the selected branch.
    private static final class EqualitySchemaHistory {
        private final List<Schema> candidates = new ArrayList<>();
        private final Map<Integer, Integer> nearest = new HashMap<>();
        private final Map<Integer, List<NestedField>> lineage = new HashMap<>();
        private final Map<Integer, List<NestedField>> intermediate = new HashMap<>();
        private final Map<Integer, List<NestedField>> other = new HashMap<>();
        private final int lineageEnd;
        private final int intermediateEnd;
        private final boolean complete;

        private EqualitySchemaHistory(TableMetadata metadata, Schema scanSchema,
                List<Schema> ancestors, boolean complete) {
            this.complete = complete;
            List<Schema> retained = metadata.schemas();
            Set<Integer> seen = new HashSet<>();
            for (Schema schema : ancestors) {
                if (seen.add(schema.schemaId())) {
                    candidates.add(schema);
                }
            }
            lineageEnd = candidates.size();
            // QueryScopedTable.snapshots() copies every snapshot via JSON. Only the schema
            // IDs are needed here, so read them directly from the pinned metadata once.
            Set<Integer> referenced = new HashSet<>();
            for (Snapshot snapshot : metadata.snapshots()) {
                referenced.add(snapshot.schemaId());
            }
            for (Schema schema : retained) {
                if (schema.schemaId() < scanSchema.schemaId() && !referenced.contains(schema.schemaId())
                        && seen.add(schema.schemaId())) {
                    candidates.add(schema);
                }
            }
            intermediateEnd = candidates.size();
            // A reused schema ID or an expired parent can leave the only definition outside
            // the lineage. Look there last so a later rename cannot override a known name.
            for (int i = retained.size() - 1; i >= 0; i--) {
                Schema schema = retained.get(i);
                if (seen.add(schema.schemaId())) {
                    candidates.add(schema);
                }
            }
        }

        private boolean mayHaveRequiredKey(int id) {
            if (complete || lineage.containsKey(id)) {
                return false;
            }
            // After expiration an unused optional schema can precede the actual required
            // definition. Neither an unreferenced schema nor a retained tag proves ancestry.
            return intermediate.getOrDefault(id, Collections.emptyList()).stream().anyMatch(NestedField::isRequired)
                    || other.getOrDefault(id, Collections.emptyList()).stream().anyMatch(NestedField::isRequired);
        }

        // Split planning can discover new keys. Project just those paths so a single dropped
        // leaf does not retain every sibling in every schema version for the life of the scan.
        private void indexKeys(Set<Integer> ids) {
            Set<Integer> pending = new HashSet<>(ids);
            pending.removeAll(nearest.keySet());
            if (pending.isEmpty()) {
                return;
            }
            Map<Integer, Integer> found = new HashMap<>();
            for (int i = 0; i < candidates.size(); i++) {
                Map<Integer, List<NestedField>> definitions = i < lineageEnd ? lineage
                        : (i < intermediateEnd ? intermediate : other);
                Types.StructType selected = TypeUtil.select(candidates.get(i).asStruct(), pending);
                for (NestedField field : TypeUtil.indexById(selected).values()) {
                    int id = field.fieldId();
                    if (!nearest.containsKey(id)) {
                        found.putIfAbsent(id, i);
                        definitions.computeIfAbsent(id, ignored -> new ArrayList<>()).add(field);
                    }
                }
            }
            nearest.putAll(found);
        }
    }

    private EqualitySchemaHistory equalitySchemaHistory(Schema scanSchema) throws UserException {
        if (equalityHistory == null) {
            Preconditions.checkState(icebergTable instanceof HasTableOperations,
                    "Iceberg table does not expose metadata schema history: %s", icebergTable.name());
            List<Schema> lineage = new ArrayList<>();
            // A cherry-picked append contributes only its added files. Its source ancestors
            // cannot promote a dropped key on this branch. The BE widens actual file pairs.
            boolean complete = collectFieldSchemaHistory(scanSchema, lineage, false);
            TableMetadata metadata = ((HasTableOperations) icebergTable).operations().current();
            equalityHistory = new EqualitySchemaHistory(metadata, scanSchema, lineage, complete);
        }
        return equalityHistory;
    }

    private static Map<String, String> snapshotSummary(Snapshot snapshot) {
        // Iceberg v1 allowed snapshots without a summary, including ancestors of upgraded tables.
        Map<String, String> summary = snapshot.summary();
        return summary == null ? Collections.emptyMap() : summary;
    }

    /**
     * Return only schemas that can describe files visible from the selected target.
     *
     * <p>The query schema is included explicitly because a schema-only commit does not create a
     * snapshot. Other schemas are taken from the selected snapshot's parent lineage and from
     * cherry-picked source snapshots (including their ancestry), excluding later main-branch and
     * unrelated branch schemas from the rolling-upgrade fence. An empty optional means snapshot
     * expiration truncated any required lineage, so callers must conservatively require current
     * scan semantics.
     */
    @VisibleForTesting
    Optional<List<Schema>> getRequiredFieldSchemaHistory(Schema scanSchema) throws UserException {
        List<Schema> schemas = new ArrayList<>();
        return collectFieldSchemaHistory(scanSchema, schemas, true) ? Optional.of(schemas) : Optional.empty();
    }

    private boolean collectFieldSchemaHistory(Schema scanSchema, List<Schema> schemas,
            boolean includeCherryPickedSources) throws UserException {
        Set<Integer> schemaIds = new HashSet<>();
        schemas.add(scanSchema);
        schemaIds.add(scanSchema.schemaId());

        Snapshot selectedSnapshot = createTableScan().snapshot();
        Deque<Snapshot> snapshots = new ArrayDeque<>();
        if (selectedSnapshot != null) {
            snapshots.add(selectedSnapshot);
        }
        boolean complete = true;
        Set<Long> visitedSnapshotIds = new HashSet<>();
        while (!snapshots.isEmpty()) {
            Snapshot snapshot = snapshots.removeFirst();
            if (!visitedSnapshotIds.add(snapshot.snapshotId())) {
                continue;
            }
            Integer schemaId = snapshot.schemaId();
            if (schemaId != null && schemaIds.add(schemaId)) {
                Schema lineageSchema = icebergTable.schemas().get(schemaId);
                Preconditions.checkState(lineageSchema != null,
                        "Iceberg snapshot schema %s is absent from table metadata", schemaId);
                schemas.add(lineageSchema);
            }
            Long parentId = snapshot.parentId();
            if (parentId != null) {
                Snapshot parent = icebergTable.snapshot(parentId);
                if (parent == null) {
                    complete = false;
                } else {
                    // Visit the direct parent chain before any cherry-picked source branches.
                    snapshots.addFirst(parent);
                }
            }
            if (!includeCherryPickedSources) {
                continue;
            }
            String sourceSnapshotId =
                    snapshotSummary(snapshot).get(SnapshotSummary.SOURCE_SNAPSHOT_ID_PROP);
            if (sourceSnapshotId != null) {
                Snapshot sourceSnapshot =
                        icebergTable.snapshot(Long.parseLong(sourceSnapshotId));
                if (sourceSnapshot == null) {
                    complete = false;
                } else {
                    snapshots.addLast(sourceSnapshot);
                }
            }
        }
        return complete;
    }

    // A schema-only promotion or nullability change has no snapshot of its own.
    // Keep the lineage name and initial default when widening a dropped equality key.
    private static List<NestedField> withRetainedRelaxations(List<NestedField> fields, EqualitySchemaHistory history) {
        List<NestedField> relaxed = new ArrayList<>(fields.size());
        for (NestedField field : fields) {
            Type type = field.type();
            boolean optional = field.isOptional();
            List<Type.PrimitiveType> promotions = new ArrayList<>();
            // A direct ancestor may have only removed files under a temporary nanos schema.
            // Preserve a known DATE and its default. The BE widens the physical pair if needed.
            boolean allowPromotion = type.typeId() != Type.TypeID.DATE;
            optional |= collectRelaxations(field, history.lineage, promotions, allowPromotion);
            boolean unknownFallback = type.typeId() == Type.TypeID.UNKNOWN && promotions.isEmpty();
            optional |= collectRelaxations(field, history.intermediate, promotions,
                    allowPromotion && (type.typeId() != Type.TypeID.UNKNOWN || unknownFallback));
            boolean truncated = !history.complete && (unknownFallback
                    || !history.lineage.containsKey(field.fieldId()));
            if (truncated && type.isPrimitiveType()) {
                // A schema without a snapshot may be an unused promotion from UNKNOWN. A
                // conflicting tag must not impose instant semantics on wall-clock files.
                if (type.typeId() == Type.TypeID.UNKNOWN) {
                    optional |= collectRelaxations(field, history.other, promotions, true);
                } else {
                    collectConflictingTypes(field, history.intermediate, promotions);
                    collectConflictingTypes(field, history.other, promotions);
                }
            }
            // An old identity partition can be the only copy of a dropped required key.
            // Relaxing it without a default would silently turn a missing value into NULL.
            if (field.initialDefaultLiteral() == null
                    && (field.isRequired() || history.mayHaveRequiredKey(field.fieldId()))) {
                optional = false;
            }
            if (type.isPrimitiveType()) {
                type = widestPromotion(field, promotions, truncated);
            }
            if (type.isStructType()) {
                type = Types.StructType.of(withRetainedRelaxations(type.asStructType().fields(), history));
            }
            relaxed.add(type.equals(field.type()) && optional == field.isOptional()
                    ? field : Types.NestedField.from(field).ofType(type).isOptional(optional)
                            .withInitialDefault(field.initialDefaultLiteral())
                            .withWriteDefault((Literal<?>) null)
                            .build());
        }
        return relaxed;
    }

    private static void collectConflictingTypes(NestedField field, Map<Integer, List<NestedField>> definitions,
            List<Type.PrimitiveType> promotions) {
        Type.PrimitiveType key = field.type().asPrimitiveType();
        for (NestedField retained : definitions.getOrDefault(field.fieldId(), Collections.emptyList())) {
            if (retained.type().isPrimitiveType()) {
                Type.PrimitiveType candidate = retained.type().asPrimitiveType();
                if (!isWideningPromotion(candidate, key) && !isWideningPromotion(key, candidate)) {
                    promotions.add(candidate);
                }
            }
        }
    }

    private static boolean collectRelaxations(NestedField field, Map<Integer, List<NestedField>> definitions,
            List<Type.PrimitiveType> promotions, boolean allowPromotion) {
        boolean optional = false;
        for (NestedField retained : definitions.getOrDefault(field.fieldId(), Collections.emptyList())) {
            optional |= retained.isOptional();
            if (allowPromotion && field.type().isPrimitiveType() && retained.type().isPrimitiveType()
                    && !field.type().equals(retained.type())
                    && isWideningPromotion(field.type().asPrimitiveType(), retained.type().asPrimitiveType())) {
                promotions.add(retained.type().asPrimitiveType());
            }
        }
        return optional;
    }

    private static Type.PrimitiveType widestPromotion(NestedField field, List<Type.PrimitiveType> promotions,
            boolean truncated) {
        Type.PrimitiveType widest = field.type().asPrimitiveType();
        for (Type.PrimitiveType promotion : promotions) {
            if (isWideningPromotion(widest, promotion)) {
                widest = promotion;
            }
        }
        for (Type.PrimitiveType promotion : promotions) {
            if (!isWideningPromotion(promotion, widest)) {
                // Incompatible tags cannot identify the expired parent. STRING carries only
                // identity so the BE compares the physical pair without a guessed UTC marker.
                if (truncated && field.isOptional() && field.initialDefaultLiteral() == null) {
                    return Types.StringType.get();
                }
                throw new IllegalStateException("Iceberg equality-delete field " + field.fieldId() + " ("
                        + field.name() + ") was promoted to both " + widest + " and " + promotion
                        + " in schema history");
            }
        }
        return widest;
    }

    private static boolean isWideningPromotion(Type.PrimitiveType from, Type.PrimitiveType to) {
        return from.typeId() == Type.TypeID.UNKNOWN || TypeUtil.isPromotionAllowed(from, to);
    }

    private static void mergeHistoricalEqualityFields(
            List<NestedField> fields, List<NestedField> historicalFields) {
        for (NestedField historicalField : historicalFields) {
            int currentIndex = -1;
            for (int index = 0; index < fields.size(); index++) {
                if (fields.get(index).fieldId() == historicalField.fieldId()) {
                    currentIndex = index;
                    break;
                }
            }
            if (currentIndex < 0) {
                fields.add(historicalField);
                continue;
            }

            NestedField currentField = fields.get(currentIndex);
            Type mergedType = mergeHistoricalEqualityType(
                    currentField.type(), historicalField.type());
            if (mergedType != currentField.type()) {
                fields.set(currentIndex, Types.NestedField.from(currentField)
                        .ofType(mergedType)
                        .build());
            }
        }
    }

    private static Type mergeHistoricalEqualityType(Type currentType, Type historicalType) {
        Preconditions.checkState(currentType.typeId() == historicalType.typeId(),
                "Iceberg equality-delete ancestor type changed from %s to %s",
                historicalType, currentType);
        switch (currentType.typeId()) {
            case STRUCT:
                List<NestedField> mergedFields =
                        new ArrayList<>(currentType.asStructType().fields());
                mergeHistoricalEqualityFields(
                        mergedFields, historicalType.asStructType().fields());
                if (mergedFields.equals(currentType.asStructType().fields())) {
                    return currentType;
                }
                return Types.StructType.of(mergedFields);
            case LIST:
                Types.ListType currentList = currentType.asListType();
                Types.ListType historicalList = historicalType.asListType();
                Preconditions.checkState(currentList.elementId() == historicalList.elementId(),
                        "Iceberg equality-delete list element id changed from %s to %s",
                        historicalList.elementId(), currentList.elementId());
                Type mergedElement = mergeHistoricalEqualityType(
                        currentList.elementType(), historicalList.elementType());
                if (mergedElement == currentList.elementType()) {
                    return currentType;
                }
                return currentList.isElementOptional()
                        ? Types.ListType.ofOptional(currentList.elementId(), mergedElement)
                        : Types.ListType.ofRequired(currentList.elementId(), mergedElement);
            case MAP:
                Types.MapType currentMap = currentType.asMapType();
                Types.MapType historicalMap = historicalType.asMapType();
                Preconditions.checkState(currentMap.keyId() == historicalMap.keyId()
                                && currentMap.valueId() == historicalMap.valueId(),
                        "Iceberg equality-delete map field ids changed from (%s, %s) to (%s, %s)",
                        historicalMap.keyId(), historicalMap.valueId(),
                        currentMap.keyId(), currentMap.valueId());
                Type mergedKey = mergeHistoricalEqualityType(
                        currentMap.keyType(), historicalMap.keyType());
                Type mergedValue = mergeHistoricalEqualityType(
                        currentMap.valueType(), historicalMap.valueType());
                if (mergedKey == currentMap.keyType()
                        && mergedValue == currentMap.valueType()) {
                    return currentType;
                }
                return currentMap.isValueOptional()
                        ? Types.MapType.ofOptional(
                                currentMap.keyId(), currentMap.valueId(),
                                mergedKey, mergedValue)
                        : Types.MapType.ofRequired(
                                currentMap.keyId(), currentMap.valueId(),
                                mergedKey, mergedValue);
            default:
                Preconditions.checkState(currentType.equals(historicalType),
                        "Iceberg equality-delete field type changed from %s to %s",
                        historicalType, currentType);
                return currentType;
        }
    }

    @VisibleForTesting
    static boolean requiresRecursiveInitialDefaultMaterialization(
            Schema scanSchema, List<SlotDescriptor> projectedSlots) {
        return requiresProjectedIcebergField(scanSchema, projectedSlots,
                (field, isTopLevel) -> field.initialDefault() != null
                        && (!isTopLevel || field.type().isNestedType()));
    }

    @VisibleForTesting
    static boolean requiresMissingRequiredFieldRejection(
            Schema scanSchema, List<SlotDescriptor> projectedSlots,
            Optional<List<Schema>> historicalSchemas) {
        return !historicalSchemas.isPresent()
                || requiresMissingRequiredFieldRejection(
                        scanSchema, projectedSlots, historicalSchemas.get());
    }

    @VisibleForTesting
    static boolean requiresMissingRequiredFieldRejection(
            Schema scanSchema, List<SlotDescriptor> projectedSlots,
            List<Schema> historicalSchemas) {
        Map<Integer, NestedField> fieldById = TypeUtil.indexById(scanSchema.asStruct());
        Map<Integer, Integer> parentById = TypeUtil.indexParents(scanSchema.asStruct());
        Set<Integer> collectionWrapperFieldIds = new HashSet<>();
        collectCollectionWrapperFieldIds(scanSchema.asStruct(), collectionWrapperFieldIds);
        Set<Integer> potentiallyMissingRequiredFieldIds = new HashSet<>();
        for (Schema historicalSchema : historicalSchemas) {
            Map<Integer, NestedField> historicalFieldById =
                    TypeUtil.indexById(historicalSchema.asStruct());
            for (NestedField field : fieldById.values()) {
                NestedField historicalField = historicalFieldById.get(field.fieldId());
                if (historicalField != null) {
                    if (field.isRequired() && historicalField.isOptional()) {
                        potentiallyMissingRequiredFieldIds.add(field.fieldId());
                    }
                    continue;
                }
                NestedField highestMissingField = field;
                Integer parentId = parentById.get(field.fieldId());
                while (parentId != null && !historicalFieldById.containsKey(parentId)) {
                    highestMissingField = Preconditions.checkNotNull(fieldById.get(parentId),
                            "Iceberg parent field %s is absent from scan schema", parentId);
                    parentId = parentById.get(parentId);
                }
                // If the highest missing ancestor is optional, the old physical subtree is NULL
                // and no required descendant is materialized. A non-null initial default is
                // already covered by requiresRecursiveInitialDefaultMaterialization().
                if (!collectionWrapperFieldIds.contains(highestMissingField.fieldId())
                        && highestMissingField.isRequired()
                        && highestMissingField.initialDefault() == null) {
                    potentiallyMissingRequiredFieldIds.add(highestMissingField.fieldId());
                }
            }
        }
        return requiresProjectedIcebergField(scanSchema, projectedSlots,
                (field, isTopLevel) -> potentiallyMissingRequiredFieldIds.contains(
                        field.fieldId()));
    }

    private static void collectCollectionWrapperFieldIds(
            Type type, Set<Integer> collectionWrapperFieldIds) {
        switch (type.typeId()) {
            case STRUCT:
                for (NestedField field : type.asStructType().fields()) {
                    collectCollectionWrapperFieldIds(field.type(), collectionWrapperFieldIds);
                }
                break;
            case LIST:
                Types.ListType listType = (Types.ListType) type;
                collectionWrapperFieldIds.add(listType.elementId());
                collectCollectionWrapperFieldIds(
                        listType.elementType(), collectionWrapperFieldIds);
                break;
            case MAP:
                Types.MapType mapType = (Types.MapType) type;
                collectionWrapperFieldIds.add(mapType.keyId());
                collectionWrapperFieldIds.add(mapType.valueId());
                collectCollectionWrapperFieldIds(mapType.keyType(), collectionWrapperFieldIds);
                collectCollectionWrapperFieldIds(mapType.valueType(), collectionWrapperFieldIds);
                break;
            default:
                break;
        }
    }

    private static boolean requiresProjectedIcebergField(
            Schema scanSchema, List<SlotDescriptor> projectedSlots,
            ProjectedFieldRequirement requirement) {
        Map<Integer, NestedField> fieldById = TypeUtil.indexById(scanSchema.asStruct());
        Set<Integer> topLevelFieldIds = new HashSet<>();
        for (NestedField field : scanSchema.columns()) {
            topLevelFieldIds.add(field.fieldId());
        }
        for (SlotDescriptor slot : projectedSlots) {
            Column column = slot.getColumn();
            List<TColumnAccessPath> accessPaths = slot.getAllAccessPaths();
            if (accessPaths != null && !accessPaths.isEmpty()) {
                for (TColumnAccessPath accessPath : accessPaths) {
                    List<String> path = accessPath.type == TAccessPathType.DATA
                            ? accessPath.data_access_path.path
                            : accessPath.meta_access_path.path;
                    Preconditions.checkState(!path.isEmpty(),
                            "Iceberg column access path must not be empty");
                    Preconditions.checkState(matchesAccessPathComponent(column, path.get(0)),
                            "Iceberg access path root %s does not match column %s", path.get(0),
                            column.getName());
                    if (requiresProjectedIcebergField(
                            column, path, 1, fieldById,
                            topLevelFieldIds.contains(column.getUniqueId()), requirement)) {
                        return true;
                    }
                }
            } else if (requiresProjectedIcebergField(
                    column, slot.getType(), fieldById,
                    topLevelFieldIds.contains(column.getUniqueId()), requirement)) {
                return true;
            }
        }
        return false;
    }

    private static boolean requiresProjectedIcebergField(
            Column column, org.apache.doris.catalog.Type projectedType,
            Map<Integer, NestedField> fieldById, boolean isTopLevel,
            ProjectedFieldRequirement requirement) {
        if (requiresIcebergField(column, fieldById, isTopLevel, requirement)) {
            return true;
        }
        if (column.getChildren() == null) {
            return false;
        }
        if (projectedType.isStructType()) {
            for (StructField projectedField : ((StructType) projectedType).getFields()) {
                Column child = findChildByName(column, projectedField.getName());
                Preconditions.checkState(child != null,
                        "Projected Iceberg child %s is absent from column %s",
                        projectedField.getName(), column.getName());
                if (requiresProjectedIcebergField(
                        child, projectedField.getType(), fieldById, false, requirement)) {
                    return true;
                }
            }
        } else if (projectedType.isArrayType()) {
            Preconditions.checkState(column.getChildren().size() == 1,
                    "Iceberg array column %s must have one child", column.getName());
            if (requiresProjectedIcebergField(
                    column.getChildren().get(0), ((ArrayType) projectedType).getItemType(),
                    fieldById, false, requirement)) {
                return true;
            }
        } else if (projectedType.isMapType()) {
            Preconditions.checkState(column.getChildren().size() == 2,
                    "Iceberg map column %s must have two children", column.getName());
            MapType mapType = (MapType) projectedType;
            if (requiresProjectedIcebergField(
                    column.getChildren().get(0), mapType.getKeyType(), fieldById, false,
                    requirement)
                    || requiresProjectedIcebergField(
                            column.getChildren().get(1), mapType.getValueType(), fieldById, false,
                            requirement)) {
                return true;
            }
        }
        return false;
    }

    private static boolean requiresProjectedIcebergField(
            Column column, List<String> path, int pathIndex,
            Map<Integer, NestedField> fieldById, boolean isTopLevel,
            ProjectedFieldRequirement requirement) {
        if (requiresIcebergField(column, fieldById, isTopLevel, requirement)) {
            return true;
        }
        if (column.getType().isVariantType()) {
            // VARIANT has no Iceberg schema children. Any remaining components are object keys or
            // array indexes inside the encoded value, not Iceberg field IDs or access tokens.
            return false;
        }
        if (pathIndex == path.size()) {
            return requiresProjectedIcebergField(column, fieldById, requirement);
        }

        String component = path.get(pathIndex);
        if (AccessPathInfo.ACCESS_NULL.equals(component)
                || AccessPathInfo.ACCESS_OFFSET.equals(component)) {
            return false;
        }
        Preconditions.checkState(column.getChildren() != null,
                "Iceberg access path continues below primitive column %s", column.getName());

        if (AccessPathInfo.ACCESS_ALL.equals(component)) {
            if (column.getType().isArrayType()) {
                Preconditions.checkState(column.getChildren().size() == 1,
                        "Iceberg array column %s must have one child", column.getName());
                return requiresProjectedIcebergField(
                        column.getChildren().get(0), path, pathIndex + 1, fieldById, false,
                        requirement);
            }
            Preconditions.checkState(column.getType().isMapType(),
                    "Unexpected Iceberg access-all path below column %s", column.getName());
            Preconditions.checkState(column.getChildren().size() == 2,
                    "Iceberg map column %s must have two children", column.getName());
            Column key = column.getChildren().get(0);
            // element_at(map, key) reads the complete key subtree, while any path after '*'
            // describes only the selected value subtree.
            if (requiresIcebergField(key, fieldById, false, requirement)
                    || requiresProjectedIcebergField(key, fieldById, requirement)) {
                return true;
            }
            return requiresProjectedIcebergField(
                    column.getChildren().get(1), path, pathIndex + 1, fieldById, false,
                    requirement);
        }
        if (column.getType().isMapType()) {
            Preconditions.checkState(column.getChildren().size() == 2,
                    "Iceberg map column %s must have two children", column.getName());
            int childIndex;
            if (AccessPathInfo.ACCESS_MAP_KEYS.equals(component)) {
                childIndex = 0;
            } else {
                Preconditions.checkState(AccessPathInfo.ACCESS_MAP_VALUES.equals(component),
                        "Unexpected Iceberg map access path component %s", component);
                childIndex = 1;
            }
            return requiresProjectedIcebergField(
                    column.getChildren().get(childIndex), path, pathIndex + 1, fieldById, false,
                    requirement);
        }

        Column child = findAccessPathChild(column, component);
        Preconditions.checkState(child != null,
                "Iceberg access path child %s is absent from column %s", component,
                column.getName());
        return requiresProjectedIcebergField(
                child, path, pathIndex + 1, fieldById, false, requirement);
    }

    private static boolean requiresProjectedIcebergField(
            Column column, Map<Integer, NestedField> fieldById,
            ProjectedFieldRequirement requirement) {
        if (column.getChildren() == null) {
            return false;
        }
        for (Column child : column.getChildren()) {
            if (requiresIcebergField(child, fieldById, false, requirement)
                    || requiresProjectedIcebergField(child, fieldById, requirement)) {
                return true;
            }
        }
        return false;
    }

    private static boolean requiresIcebergField(
            Column column, Map<Integer, NestedField> fieldById, boolean isTopLevel,
            ProjectedFieldRequirement requirement) {
        NestedField field = fieldById.get(column.getUniqueId());
        return field != null && requirement.requires(field, isTopLevel);
    }

    private interface ProjectedFieldRequirement {
        boolean requires(NestedField field, boolean isTopLevel);
    }

    /**
     * Detect a reused name that current BEs resolve before an older sibling's historical alias.
     *
     * <p>A smooth-upgrade source BE recognizes only the original semantics marker and performs one
     * ordered name/alias pass. If a sibling retains another sibling's current name as an alias, the
     * two BE generations can bind the same projected path to different field IDs and types.
     */
    @VisibleForTesting
    static boolean hasCurrentNameAliasCollision(
            Schema schema, Optional<Map<Integer, List<String>>> nameMapping) {
        return !getCurrentNameAliasCollisionFieldIds(schema, nameMapping).isEmpty();
    }

    @VisibleForTesting
    static void checkNameMappingBackendCompatibility(
            Schema schema,
            List<SlotDescriptor> projectedSlots,
            Set<Integer> equalityDeleteFieldIds,
            Optional<Map<Integer, List<String>>> nameMapping,
            Iterable<Backend> backends) throws UserException {
        if (!hasSmoothUpgradeSourceBackend(backends)) {
            return;
        }
        Set<Integer> collisionFieldIds =
                getCurrentNameAliasCollisionFieldIds(schema, nameMapping);
        if (collisionFieldIds.isEmpty()) {
            return;
        }
        boolean projectedCollision = requiresProjectedIcebergField(
                schema, projectedSlots,
                (field, isTopLevel) -> collisionFieldIds.contains(field.fieldId()));
        if (!projectedCollision && !equalityDeleteFieldIds.isEmpty()) {
            Map<Integer, Integer> parentById = TypeUtil.indexParents(schema.asStruct());
            for (Integer equalityDeleteFieldId : equalityDeleteFieldIds) {
                Integer fieldId = equalityDeleteFieldId;
                while (fieldId != null) {
                    if (collisionFieldIds.contains(fieldId)) {
                        projectedCollision = true;
                        break;
                    }
                    fieldId = parentById.get(fieldId);
                }
                if (projectedCollision) {
                    break;
                }
            }
        }
        if (projectedCollision) {
            checkCurrentIcebergScanSemanticsBackendCompatibility(backends);
        }
    }

    private static Set<Integer> getCurrentNameAliasCollisionFieldIds(
            Schema schema, Optional<Map<Integer, List<String>>> nameMapping) {
        Set<Integer> collisionFieldIds = new HashSet<>();
        if (nameMapping.isPresent()) {
            collectCurrentNameAliasCollisionFieldIds(
                    schema.asStruct(), nameMapping.get(), collisionFieldIds);
        }
        return collisionFieldIds;
    }

    private static void collectCurrentNameAliasCollisionFieldIds(
            Type type, Map<Integer, List<String>> nameMapping,
            Set<Integer> collisionFieldIds) {
        switch (type.typeId()) {
            case STRUCT:
                List<NestedField> fields = type.asStructType().fields();
                Map<String, Integer> currentFieldIdsByName = new HashMap<>();
                for (NestedField field : fields) {
                    currentFieldIdsByName.put(field.name().toLowerCase(Locale.ROOT), field.fieldId());
                }
                for (NestedField field : fields) {
                    List<String> aliases =
                            nameMapping.getOrDefault(field.fieldId(), Collections.emptyList());
                    for (String alias : aliases) {
                        Integer siblingFieldId = currentFieldIdsByName.get(alias.toLowerCase(Locale.ROOT));
                        if (siblingFieldId != null && siblingFieldId != field.fieldId()) {
                            collisionFieldIds.add(field.fieldId());
                            collisionFieldIds.add(siblingFieldId);
                        }
                    }
                    collectCurrentNameAliasCollisionFieldIds(
                            field.type(), nameMapping, collisionFieldIds);
                }
                return;
            case LIST:
                collectCurrentNameAliasCollisionFieldIds(
                        type.asListType().elementType(), nameMapping, collisionFieldIds);
                return;
            case MAP:
                collectCurrentNameAliasCollisionFieldIds(
                        type.asMapType().keyType(), nameMapping, collisionFieldIds);
                collectCurrentNameAliasCollisionFieldIds(
                        type.asMapType().valueType(), nameMapping, collisionFieldIds);
                return;
            default:
                return;
        }
    }

    private static boolean matchesAccessPathComponent(Column column, String component) {
        return Integer.toString(column.getUniqueId()).equals(component)
                || column.getName().equalsIgnoreCase(component);
    }

    private static Column findAccessPathChild(Column column, String component) {
        for (Column child : column.getChildren()) {
            if (matchesAccessPathComponent(child, component)) {
                return child;
            }
        }
        return null;
    }

    private static Column findChildByName(Column column, String childName) {
        for (Column child : column.getChildren()) {
            if (child.getName().equalsIgnoreCase(childName)) {
                return child;
            }
        }
        return null;
    }

    @VisibleForTesting
    Set<Integer> getEqualityDeleteFieldIdsForScan() throws UserException {
        TableScan scan = createTableScan();
        if (scan.snapshot() == null) {
            return Collections.emptySet();
        }
        try {
            return preExecutionAuthenticator.execute(
                    () -> loadEqualityDeleteFieldIds(scan));
        } catch (Exception e) {
            Optional<NotSupportedException> opt = checkNotSupportedException(e);
            if (opt.isPresent()) {
                throw opt.get();
            }
            throw new UserException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Skip exhaustive delete-file planning when the exact snapshot summary already proves that
     * metadata-only COUNT(*) is safe. A usable count requires the summary's equality-delete total
     * to be zero, so no equality field IDs can affect this scan.
     */
    @VisibleForTesting
    Set<Integer> getEqualityDeleteFieldIdsForPlanning() throws UserException {
        if (prepareTableLevelSnapshotCount()) {
            return Collections.emptySet();
        }
        if (isBatchMode()) {
            return Collections.emptySet();
        }
        return getEqualityDeleteFieldIdsForScan();
    }

    private boolean mayHaveEqualityDeletes() throws UserException {
        ConnectContext context = ConnectContext.get();
        Preconditions.checkNotNull(context);
        Preconditions.checkNotNull(context.getStatementContext());
        List<FileScanTask> rewriteTasks =
                context.getStatementContext().getIcebergRewriteFileScanTasks();
        if (rewriteTasks != null) {
            return !collectEqualityDeleteFieldIdsFromTasks(rewriteTasks).isEmpty();
        }
        TableScan scan = createTableScan();
        try {
            return preExecutionAuthenticator.execute(
                    () -> hasApplicableEqualityDeletes(scan));
        } catch (Exception e) {
            Optional<NotSupportedException> opt = checkNotSupportedException(e);
            if (opt.isPresent()) {
                throw opt.get();
            }
            throw new UserException(ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    @VisibleForTesting
    static boolean hasApplicableEqualityDeletes(TableScan scan) {
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null
                || "0".equals(snapshotSummary(snapshot).get(IcebergUtils.TOTAL_EQUALITY_DELETES))) {
            return false;
        }
        // Inspect the exact filtered whole-file tasks lazily. This avoids retaining byte-split
        // tasks and prevents table-wide snapshot counters from requiring current scan semantics
        // when none of the dispatched data files has an applicable equality delete.
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                for (DeleteFile deleteFile : task.deletes()) {
                    if (deleteFile.content() == FileContent.EQUALITY_DELETES) {
                        return true;
                    }
                }
            }
        } catch (IOException e) {
            throw new RuntimeException(
                    "Failed to inspect applicable Iceberg equality deletes: " + e.getMessage(), e);
        }
        return false;
    }

    @VisibleForTesting
    Set<Integer> loadEqualityDeleteFieldIds(TableScan scan) {
        ConnectContext context = ConnectContext.get();
        Preconditions.checkNotNull(context);
        Preconditions.checkNotNull(context.getStatementContext());
        List<FileScanTask> rewriteTasks =
                context.getStatementContext().getIcebergRewriteFileScanTasks();
        if (rewriteTasks != null) {
            return collectEqualityDeleteFieldIdsFromTasks(rewriteTasks);
        }
        long startTime = System.currentTimeMillis();
        try {
            List<FileScanTask> tasks = new ArrayList<>();
            try (CloseableIterable<FileScanTask> plannedTasks =
                         planFileScanTaskWithoutReuse(scan)) {
                for (FileScanTask task : plannedTasks) {
                    tasks.add(task);
                }
            } catch (IOException e) {
                throw new RuntimeException("Failed to close Iceberg file scan tasks", e);
            }
            preplannedFileScanTasks = tasks;
            return collectEqualityDeleteFieldIdsFromTasks(tasks);
        } finally {
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetFileScanTasksTime(
                        System.currentTimeMillis() - startTime);
            }
        }
    }

    @VisibleForTesting
    static Set<Integer> collectEqualityDeleteFieldIdsFromTasks(Iterable<FileScanTask> tasks) {
        Set<Integer> equalityDeleteFieldIds = new HashSet<>();
        for (FileScanTask task : tasks) {
            equalityDeleteFieldIds.addAll(collectEqualityDeleteFieldIds(task.deletes()));
        }
        return equalityDeleteFieldIds;
    }

    @VisibleForTesting
    static Set<Integer> collectEqualityDeleteFieldIds(Iterable<DeleteFile> deleteFiles) {
        Set<Integer> equalityDeleteFieldIds = new HashSet<>();
        for (DeleteFile deleteFile : deleteFiles) {
            if (deleteFile.content() != FileContent.EQUALITY_DELETES
                    || deleteFile.recordCount() == 0) {
                continue;
            }
            List<Integer> fieldIds = Preconditions.checkNotNull(deleteFile.equalityFieldIds(),
                    "Iceberg equality-delete file %s has no equality field IDs",
                    deleteFile.path());
            Preconditions.checkState(!fieldIds.isEmpty(),
                    "Iceberg equality-delete file %s has empty equality field IDs",
                    deleteFile.path());
            equalityDeleteFieldIds.addAll(fieldIds);
        }
        return equalityDeleteFieldIds;
    }

    @VisibleForTesting
    static boolean hasSmoothUpgradeSourceBackend(Iterable<Backend> backends) {
        for (Backend backend : backends) {
            if (backend.isSmoothUpgradeSrc()) {
                return true;
            }
        }
        return false;
    }

    @VisibleForTesting
    static boolean shouldPlanExactTasksForCompatibility(
            boolean batchMode, boolean mayHaveEqualityDeletes, Iterable<Backend> backends) {
        return batchMode && mayHaveEqualityDeletes && hasSmoothUpgradeSourceBackend(backends);
    }

    @VisibleForTesting
    static boolean shouldInspectBatchEqualityDeletes(
            boolean batchMode, Iterable<Backend> backends) {
        return batchMode && hasSmoothUpgradeSourceBackend(backends);
    }

    @VisibleForTesting
    static void checkCurrentIcebergScanSemanticsBackendCompatibility(Iterable<Backend> backends)
            throws UserException {
        for (Backend backend : backends) {
            if (backend.isSmoothUpgradeSrc()) {
                throw new UserException("Current Iceberg scan semantics are unavailable while backend "
                        + backend.getId() + " is a smooth upgrade source");
            }
        }
    }

    @VisibleForTesting
    static void checkFileScannerV1BackendCompatibility(
            boolean enableFileScannerV2, Iterable<Backend> backends) throws UserException {
        if (!enableFileScannerV2) {
            // The FE cannot inspect every data file's physical field-ID layout before dispatch.
            // Old V1 BEs and current V1 BEs resolve mixed-ID/name-mapping files differently, so a
            // forced-V1 scan must wait until all selected BEs implement the current semantics.
            checkCurrentIcebergScanSemanticsBackendCompatibility(backends);
        }
    }

    @VisibleForTesting
    Map<Integer, String> getBase64EncodedInitialDefaultsForScan() throws UserException {
        return IcebergUtils.getBase64EncodedInitialDefaults(getQuerySchema());
    }

    /**
     * Return the schema whose field defaults apply to this query.
     *
     * <p>An ordinary read uses the table's current schema even when the current snapshot was
     * written with an older schema. Explicit snapshot, branch, or tag reads instead use the schema
     * resolved by the time-travel request.
     */
    @VisibleForTesting
    Schema getQuerySchema() throws UserException {
        if (querySchema != null) {
            return querySchema;
        }
        if (isSystemTable) {
            querySchema = icebergTable.schema();
            return querySchema;
        }

        IcebergTableQueryInfo selectedSnapshot = getSpecifiedSnapshot();
        Optional<MvccSnapshot> snapshot = getPinnedRelationSnapshot();
        if (snapshot.isPresent() && snapshot.get() instanceof IcebergMvccSnapshot) {
            long schemaId = ((IcebergMvccSnapshot) snapshot.get())
                    .getSnapshotCacheValue().getSnapshot().getSchemaId();
            querySchema = icebergTable.schemas().get(Math.toIntExact(schemaId));
        } else {
            querySchema = selectedSnapshot == null
                    ? icebergTable.schema()
                    : icebergTable.schemas().get(selectedSnapshot.getSchemaId());
        }
        // A branch can expose a schema newer than its data snapshot. Use the statement-pinned
        // schema that produced target columns, defaults, and the name mapping for this scan.
        return Preconditions.checkNotNull(querySchema, "Schema for Iceberg scan is null");
    }

    @Override
    protected org.apache.doris.nereids.trees.expressions.Expression getDefaultValueExpression(
            Column column) throws UserException {
        NestedField field = getQuerySchema().findField(column.getUniqueId());
        Preconditions.checkNotNull(field, "Missing Iceberg field id %s in query schema", column.getUniqueId());
        Preconditions.checkNotNull(field.initialDefault(),
                "Missing Iceberg initial default for field id %s", column.getUniqueId());
        if (field.type().isNestedType()) {
            // V1 and V2 independently materialize complex defaults from the recursive Iceberg
            // schema metadata. Keep FE's generic missing-column expression well-typed without
            // asking Nereids to interpret Iceberg's field-id-keyed JSON as a SQL complex literal.
            return new NullLiteral(
                    org.apache.doris.nereids.types.DataType.fromCatalogType(column.getType()));
        }
        String serializedDefault = IcebergUtils.getSerializedInitialDefaultForDorisExpression(
                field, getEnableMappingTimestampTz());
        if (IcebergUtils.isBinaryLike(field.type())) {
            byte[] bytes = Base64.getDecoder().decode(serializedDefault);
            DataType targetType = DataType.fromCatalogType(column.getType());
            if (targetType.isVarBinaryType()) {
                return new VarBinaryLiteral(targetType, bytes);
            }
            // An old BE consumes this fallback expression instead of the recursive schema
            // metadata. UNHEX preserves the raw legacy STRING/CHAR carrier; casting VARBINARY to
            // STRING would turn the bytes into hexadecimal text during a rolling upgrade.
            return new Unhex(new StringLiteral(BaseEncoding.base16().encode(bytes)));
        }
        return new StringLiteral(serializedDefault);
    }

    @Override
    protected boolean hasDefaultValue(Column column) throws UserException {
        NestedField field = getQuerySchema().findField(column.getUniqueId());
        return field != null && field.initialDefault() != null;
    }

    @Override
    protected boolean isColumnAllowNull(Column column) throws UserException {
        NestedField field = getQuerySchema().findField(column.getUniqueId());
        return field == null ? column.isAllowNull() : field.isOptional();
    }

    @Override
    public List<Split> getSplits(int numBackends) throws UserException {

        try {
            return preExecutionAuthenticator.execute(() -> doGetSplits(numBackends));
        } catch (Exception e) {
            // Authentication can wrap user errors; keep their guidance instead of only the root cause.
            for (Throwable cause : ExceptionUtils.getThrowableList(e)) {
                if (cause instanceof UserException) {
                    throw (UserException) cause;
                }
            }
            Optional<NotSupportedException> opt = checkNotSupportedException(e);
            if (opt.isPresent()) {
                throw opt.get();
            } else {
                throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
            }
        }
    }

    /**
     * Get FileScanTasks from StatementContext for rewrite operations.
     * This allows setting file scan tasks before the plan is generated.
     */
    private List<FileScanTask> getFileScanTasksFromContext() {
        ConnectContext ctx = ConnectContext.get();
        Preconditions.checkNotNull(ctx);
        Preconditions.checkNotNull(ctx.getStatementContext());

        // Get the rewrite file scan tasks from statement context
        List<FileScanTask> tasks = ctx.getStatementContext().getAndClearIcebergRewriteFileScanTasks();
        if (tasks != null && !tasks.isEmpty()) {
            LOG.info("Retrieved {} file scan tasks from context for table {}",
                    tasks.size(), icebergTable.name());
            return new ArrayList<>(tasks);
        }
        return null;
    }

    @Override
    public void startSplit(int numBackends) throws UserException {
        try {
            preExecutionAuthenticator.execute(() -> {
                doStartSplit();
                return null;
            });
        } catch (Exception e) {
            throw new UserException(e.getMessage(), e);
        }
    }

    public void doStartSplit() throws UserException {
        TableScan scan = createTableScan();
        Executor executor = getSplitTaskExecutor();
        IcebergScanPlanningScope scope = DorisDataTableScan.supportsRequestScopedFileIO(scan)
                ? new IcebergScanPlanningScope(getPlanningExecutor()) : null;
        TableScan planningScan = scope == null ? scan : DorisDataTableScan.withFileIO(scan,
                io -> new IcebergScanFileIO(io, scope::checkCancelled), scope)
                .orElseThrow(() -> new IllegalStateException("Native Iceberg scan must support a scoped FileIO"));
        Closeable generationLease = IcebergUtils.retainTableGenerationForAsyncPlanning(
                source.getTargetTable(), frozenGenerationSource);
        Closeable stopPlanning = scope == null ? null : scope::shutdown;
        if (stopPlanning != null) {
            splitAssignment.addCloseable(stopPlanning);
        }
        long started = System.currentTimeMillis();
        SplitProducer.BatchSource batches = new SplitProducer.BatchSource() {
            private CloseableIterable<FileScanTask> tasks;
            private CloseableIterator<FileScanTask> iterator;
            private String lastFile;

            @Override
            public List<Split> getNextBatch() throws Exception {
                return preExecutionAuthenticator.execute(() -> {
                    if (tasks == null) {
                        tasks = planFileScanTask(planningScan);
                        iterator = tasks.iterator();
                    }
                    List<Split> batch = SplitProducer.newBatch(splitAssignment.getSplitBatchSize());
                    while (batch.size() < splitAssignment.getSplitBatchSize()
                            && splitAssignment.needMoreSplit() && iterator.hasNext()) {
                        FileScanTask task = iterator.next();
                        String file = task.file().path().toString();
                        if (!file.equals(lastFile)) {
                            splitAssignment.recordFileEnumeration(0, 1);
                            lastFile = file;
                        }
                        batch.add(createIcebergSplit(task));
                    }
                    return batch;
                });
            }

            @Override
            public void close() throws IOException {
                try (Closeable retainedGeneration = generationLease; CloseableIterable<FileScanTask> files = tasks) {
                    // A completed or cancelled SDK future can still have a live supplier.
                    if (scope != null) {
                        scope.close();
                    }
                } finally {
                    if (stopPlanning != null) {
                        splitAssignment.removeCloseable(stopPlanning);
                    }
                }
            }
        };
        new SplitProducer(splitAssignment, executor, batches, failure -> {
            if (failure == null) {
                splitAssignment.finishSchedule();
            }
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetFileScanTasksTime(System.currentTimeMillis() - started);
            }
            recordManifestCacheProfile();
        }, failure -> {
            Exception cause = failure instanceof Exception ? (Exception) failure : new RuntimeException(failure);
            Optional<NotSupportedException> unsupported = checkNotSupportedException(cause);
            return new UserException(unsupported.isPresent() ? unsupported.get().getMessage() : cause.getMessage(),
                    cause);
        }).start();
    }

    /** Owns the planner generation until the worker actually exits, including cancellation races. */
    @VisibleForTesting
    static final class AsyncPlanningTask implements Runnable, Closeable {
        private final Executor executor;
        private final SplitAssignment splitAssignment;
        private final Closeable generationLease;
        private final Runnable planning;
        private final Runnable termination;
        private final Runnable admissionAvailable = this::submit;
        private final FutureTask<Void> submission;
        private boolean submitted;
        private boolean started;
        private boolean closeRequested;
        private boolean finished;
        private Thread runner;

        AsyncPlanningTask(Executor executor, SplitAssignment splitAssignment,
                Closeable generationLease, Runnable planning) {
            this(executor, splitAssignment, generationLease, planning, () -> { });
        }

        AsyncPlanningTask(Executor executor, SplitAssignment splitAssignment,
                Closeable generationLease, Runnable planning, Runnable termination) {
            this.termination = termination;
            this.executor = Objects.requireNonNull(executor, "executor is null");
            this.splitAssignment = Objects.requireNonNull(splitAssignment, "splitAssignment is null");
            this.generationLease = Objects.requireNonNull(generationLease, "generationLease is null");
            this.planning = Objects.requireNonNull(planning, "planning is null");
            this.submission = new FutureTask<>(this, null);
        }

        void submit() {
            try {
                synchronized (this) {
                    if (finished) {
                        return;
                    }
                    submitted = true;
                }
                if (executor instanceof FairTaskExecutor.Group) {
                    ((FairTaskExecutor.Group) executor).tryExecute(
                            submission, failure -> close(), admissionAvailable);
                } else {
                    executor.execute(submission);
                }
                synchronized (this) {
                    if (finished && executor instanceof ThreadPoolExecutor) {
                        ((ThreadPoolExecutor) executor).remove(submission);
                    }
                }
            } catch (RuntimeException | Error e) {
                finish();
                throw e;
            }
        }

        @Override
        public void run() {
            boolean cancelled;
            synchronized (this) {
                if (finished) {
                    return;
                }
                started = true;
                runner = Thread.currentThread();
                cancelled = closeRequested;
            }
            try {
                if (!cancelled) {
                    planning.run();
                }
            } finally {
                finish();
            }
        }

        @Override
        public void close() {
            Thread threadToInterrupt = null;
            boolean finishBeforeStart = false;
            synchronized (this) {
                if (finished) {
                    return;
                }
                closeRequested = true;
                if (started) {
                    threadToInterrupt = runner;
                } else {
                    finishBeforeStart = true;
                    // Make cancellation visible to BlockedPolicy even if close() wins in the
                    // submitted-but-not-yet-enqueued window.
                    submission.cancel(false);
                    if (submitted && executor instanceof ThreadPoolExecutor) {
                        ((ThreadPoolExecutor) executor).remove(submission);
                    }
                }
            }
            if (threadToInterrupt != null) {
                threadToInterrupt.interrupt();
            }
            if (finishBeforeStart) {
                finish();
            }
        }

        private void finish() {
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
                runner = null;
            }
            if (executor instanceof FairTaskExecutor.Group) {
                ((FairTaskExecutor.Group) executor).removeSpaceListener(admissionAvailable);
            }
            splitAssignment.removeCloseable(this);
            try {
                generationLease.close();
            } catch (IOException e) {
                splitAssignment.setException(
                        new UserException("Failed to release Iceberg planning generation", e));
            } finally {
                termination.run();
            }
        }
    }

    @VisibleForTesting
    public TableScan createTableScan() throws UserException {
        if (icebergTableScan != null) {
            return icebergTableScan;
        }

        icebergTable = useFrozenTableGeneration(icebergTable);
        TableScan scan = icebergTable.newScan().metricsReporter(new IcebergMetricsReporter());

        // set snapshot
        IcebergTableQueryInfo info = getSpecifiedSnapshot();
        if (info != null) {
            if (info.getRef() != null) {
                scan = scan.useRef(info.getRef());
            } else {
                scan = scan.useSnapshot(info.getSnapshotId());
            }
            if (!isSystemTable) {
                Schema selectedSchema = icebergTable.schemas().get(info.getSchemaId());
                // The snapshot fences data, while this projection preserves the schema bound for a
                // branch instead of letting useSnapshot replace it with the snapshot's old schema.
                scan = scan.project(Preconditions.checkNotNull(
                        selectedSchema, "Schema %s for Iceberg scan is null", info.getSchemaId()));
            }
        }
        if (!isSystemTable) {
            // Iceberg 1.11 skips spec rebinding when only the schema changed, and its snapshot
            // schema can differ from the current schema deliberately projected for a branch.
            scan = DorisDataTableScan.wrap(scan);
        }
        Schema scanSchema = scan.schema();
        Set<Integer> unsafeNanosFields = IcebergTimestampUtils.unsafeNanosFields(icebergTable, scanSchema);

        // set filter
        List<Expression> expressions = new ArrayList<>();
        for (Expr conjunct : conjuncts) {
            // Ref/snapshot selection can change field IDs and names, so every pruning expression
            // must be bound against the schema selected by this scan rather than the current table.
            Expression expression = IcebergUtils.convertToIcebergExpr(conjunct, scanSchema, unsafeNanosFields);
            if (expression != null) {
                expressions.add(expression);
            }
        }
        for (Expression predicate : expressions) {
            scan = scan.filter(predicate);
            this.pushdownIcebergPredicates.add(predicate.toString());
        }

        icebergTableScan = scan.planWith(getPlanningExecutor());

        return icebergTableScan;
    }

    private Table useFrozenTableGeneration(Table currentTable) {
        frozenGenerationSource = null;
        Optional<MvccSnapshot> snapshot = getPinnedRelationSnapshot();
        if (snapshot.filter(IcebergMvccSnapshot.class::isInstance).isPresent()) {
            IcebergSnapshotCacheValue cacheValue =
                    ((IcebergMvccSnapshot) snapshot.get()).getSnapshotCacheValue();
            frozenEnableMappingVarbinary = cacheValue.isEnableMappingVarbinary();
            frozenEnableMappingTimestampTz = cacheValue.isEnableMappingTimestampTz();
            Optional<Table> frozenTable = cacheValue.getIcebergTable();
            if (frozenTable.isPresent()) {
                runtimeContext = cacheValue.getRuntimeContext();
                Table frozenBaseTable = frozenTable.get();
                if (isSystemTable && source.getTargetTable() instanceof IcebergSysExternalTable) {
                    IcebergSysExternalTable systemTable = (IcebergSysExternalTable) source.getTargetTable();
                    if (systemTable.supportsSnapshotSelection()) {
                        MetadataTableType tableType = MetadataTableType.from(systemTable.getSysTableType());
                        Preconditions.checkArgument(tableType != null,
                                "Unknown Iceberg system table type: %s", systemTable.getSysTableType());
                        // Snapshot-selectable metadata tables must derive their scans and schemas
                        // from the same frozen base generation as the relation's snapshot fence.
                        frozenGenerationSource = cacheValue;
                        return MetadataTableUtils.createMetadataTableInstance(frozenBaseTable, tableType);
                    }
                    if (systemTable.bindsToStatementGeneration()) {
                        // ALL_* metadata tables ignore a selected snapshot id but Iceberg derives
                        // their schema from the statement generation, so they must keep the frozen
                        // generation and its async-planning lease.
                        frozenGenerationSource = cacheValue;
                        return currentTable;
                    }
                    // Truly static metadata tables (SNAPSHOTS/HISTORY/REFS/...) read the current
                    // generation. Drop the pinned runtime, mapping policy and planning lease so a
                    // G2 table is never executed with G1 resources.
                    runtimeContext = null;
                    frozenEnableMappingVarbinary = null;
                    frozenEnableMappingTimestampTz = null;
                    return currentTable;
                }
                // Snapshot selection fences data files, but spec, properties, expiration state,
                // and schema lookup still come from Table; keep them on the bound generation too.
                frozenGenerationSource = cacheValue;
                return frozenBaseTable;
            }
        }
        return currentTable;
    }

    @Override
    protected boolean getEnableMappingVarbinary() {
        return frozenEnableMappingVarbinary == null
                ? super.getEnableMappingVarbinary() : frozenEnableMappingVarbinary;
    }

    @Override
    protected boolean getEnableMappingTimestampTz() {
        return frozenEnableMappingTimestampTz == null
                ? super.getEnableMappingTimestampTz() : frozenEnableMappingTimestampTz;
    }

    private java.util.concurrent.ExecutorService getPlanningExecutor() {
        return runtimeContext == null
                ? source.getCatalog().getThreadPoolWithPreAuth()
                : runtimeContext.getPlanningExecutor();
    }

    @VisibleForTesting
    Schema getSystemTableProjectedSchema(List<Expression> expressions, boolean caseSensitive)
            throws UserException {
        List<NestedField> projectedFields = new ArrayList<>();
        Set<Integer> projectedFieldIds = new HashSet<>();
        List<String> partitionKeys = getPathPartitionKeys();
        for (SlotDescriptor slot : desc.getSlots()) {
            Column column = slot.getColumn();
            String columnName = column.getName();
            if (!isFileSlot(classifyColumn(slot, partitionKeys))) {
                continue;
            }

            NestedField field = caseSensitive
                    ? icebergTable.schema().findField(columnName)
                    : icebergTable.schema().caseInsensitiveFindField(columnName);
            if (field == null) {
                throw new UserException("Column " + columnName + " not found in Iceberg system table schema");
            }
            if (projectedFieldIds.add(field.fieldId())) {
                projectedFields.add(field);
            }
        }

        Set<Integer> filterFieldIds = Binder.boundReferences(
                icebergTable.schema().asStruct(), expressions, caseSensitive);
        for (Integer fieldId : filterFieldIds) {
            NestedField field = getTopLevelSystemTableField(fieldId);
            if (field == null) {
                throw new UserException(
                        "Column with field id " + fieldId + " not found in Iceberg system table schema");
            }
            if (!projectedFieldIds.contains(field.fieldId())) {
                throw new UserException("Iceberg system table filter column " + field.name()
                        + " is not materialized by the planner");
            }
        }
        return new Schema(projectedFields);
    }

    private NestedField getTopLevelSystemTableField(int fieldId) {
        for (NestedField field : icebergTable.schema().columns()) {
            if (field.fieldId() == fieldId || TypeUtil.getProjectedIds(field.type()).contains(fieldId)) {
                return field;
            }
        }
        return null;
    }

    @VisibleForTesting
    CloseableIterable<FileScanTask> planFileScanTask(TableScan scan) {
        if (preplannedFileScanTasks != null) {
            List<FileScanTask> tasks = preplannedFileScanTasks;
            preplannedFileScanTasks = null;
            return CloseableIterable.withNoopClose(tasks);
        }
        return planFileScanTaskWithoutReuse(scan);
    }

    @VisibleForTesting
    CloseableIterable<FileScanTask> planFileScanTaskWithoutReuse(TableScan scan) {
        if (IcebergUtils.isManifestCacheEnabled(source.getCatalog())) {
            try {
                return planFileScanTaskWithManifestCache(scan);
            } catch (Exception e) {
                if (isScanTaskLeaseClosed() || Thread.currentThread().isInterrupted()
                        || (splitAssignment != null && splitAssignment.isStop())
                        || e instanceof CancellationException) {
                    throw new CancellationException("Iceberg scan planning was cancelled");
                }
                manifestCacheFailures++;
                LOG.warn("Plan with manifest cache failed, fallback to original scan: " + e.getMessage(), e);
                return splitFiles(scan);
            }
        }
        checkScanPlanningCancelled();
        if (canPlanManifestsWithoutCache(scan)) {
            targetSplitSize = sessionVariable.getFileSplitSize() > 0
                    ? sessionVariable.getFileSplitSize() : sessionVariable.getMaxSplitSize();
            Snapshot snapshot = scan.snapshot();
            return splitFiles(
                    DorisDataTableScan.planFilesWithLocalPlanner(scan, metrics -> {
                        try {
                            return streamFileScanTasks(scan, snapshot, false, metrics);
                        } catch (IOException e) {
                            throw new RuntimeException("Failed to plan Iceberg scan tasks", e);
                        }
                    }),
                    targetSplitSize);
        }
        return splitFiles(scan);
    }

    private void checkScanPlanningCancelled() {
        if (isScanTaskLeaseClosed() || Thread.currentThread().isInterrupted()
                || (splitAssignment != null && splitAssignment.isStop())) {
            throw new CancellationException("Iceberg scan planning was cancelled");
        }
    }

    private boolean canPlanManifestsWithoutCache(TableScan scan) {
        if (!isBatchMode() || tableLevelPushDownCount) {
            return false;
        }
        if (!DorisDataTableScan.supportsLocalManifestPlanning(scan)) {
            return false;
        }
        if (!(source.getTargetTable() instanceof ExternalTable)) {
            return false;
        }
        Snapshot snapshot = scan.snapshot();
        return snapshot != null && canBufferManifestFiles(snapshot.dataManifests(scan.table().io()),
                manifestReadConcurrency());
    }

    @VisibleForTesting
    static boolean canBufferManifestFiles(List<ManifestFile> manifests, int window) {
        // A single manifest already streams without ParallelIterable in the SDK. Preserve early delivery
        // within large manifests too: our prefetcher drains each manifest, whereas SDK consumers can take
        // the first file before its manifest finishes. Include deleted entries in the read-work bound:
        // ManifestReader traverses them even though they are not retained in the live-file result.
        if (manifests.size() <= 1) {
            return false;
        }
        int filesPerManifest = MAX_UNCACHED_MANIFEST_WINDOW_FILES / Math.max(1, window);
        for (ManifestFile manifest : manifests) {
            Integer added = manifest.addedFilesCount();
            Integer existing = manifest.existingFilesCount();
            Integer deleted = manifest.deletedFilesCount();
            if (added == null || existing == null || deleted == null
                    || (long) added + existing + deleted > filesPerManifest) {
                return false;
            }
        }
        return true;
    }

    private static int manifestReadConcurrency() {
        return Math.max(1, Config.external_scan_metadata_threads);
    }

    private CloseableIterable<FileScanTask> splitFiles(TableScan scan) {
        if (sessionVariable.getFileSplitSize() > 0) {
            targetSplitSize = sessionVariable.getFileSplitSize();
            return splitFiles(scan.planFiles(), targetSplitSize);
        }
        if (isBatchMode() || tableLevelPushDownCount) {
            // Currently iceberg batch split mode will use max split size.
            // TODO: dynamic split size in batch split mode need to customize iceberg splitter.
            // A metadata COUNT(*) also consumes only a bounded number of representative splits.
            // Keep planFiles lazy for that path instead of materializing and retaining the whole
            // table in the statement cache.
            targetSplitSize = sessionVariable.getMaxSplitSize();
            return splitFiles(scan.planFiles(), targetSplitSize);
        }

        // Non Batch Mode
        // Materialize planFiles() into a list to avoid iterating the CloseableIterable twice.
        // RISK: It will cost memory if the table is large.
        List<FileScanTask> fileScanTaskList = getOrPlanFileScanTasks(scan, () -> materializeFileScanTasks(scan));
        targetSplitSize = determineTargetFileSplitSize(fileScanTaskList);
        return splitFiles(CloseableIterable.withNoopClose(fileScanTaskList), targetSplitSize);
    }

    private CloseableIterable<FileScanTask> splitFiles(
            CloseableIterable<FileScanTask> tasks, long fallbackSize) {
        // Preserve per-task semantics: files with deletes or unsupported formats must retain the
        // legacy split size even when neighboring files can use coarse FE ranges.
        Iterable<FileScanTask> splitTasks = FluentIterable.from(tasks)
                .transformAndConcat(task -> splitFileTask(task, fallbackSize));
        return CloseableIterable.combine(splitTasks, tasks);
    }

    private Iterable<FileScanTask> splitFileTask(FileScanTask task, long fallbackSize) {
        long coarseSize = selectFeSplitSize(task, 0);
        if (coarseSize <= 0) {
            return task.split(fallbackSize);
        }
        // The BE keeps one encrypted Parquet reader, so preserve SDK split offsets.
        DataFile file = task.file();
        if (task.start() == 0 && task.length() == file.fileSizeInBytes()
                && task.length() <= coarseSize
                && (file.format() != FileFormat.PARQUET || file.keyMetadata() == null)) {
            // Iceberg ignores the target size when a file has recorded split offsets.
            // Keep the full range so the BE can coalesce adjacent physical granules.
            return Collections.singletonList(task);
        }
        return task.split(coarseSize);
    }

    @VisibleForTesting
    long selectFeSplitSize(FileScanTask task, long fallbackSize) {
        boolean supportsBeSplit = !tableLevelPushDownCount && task.deletes().isEmpty();
        // Unsupported semantic paths must remain lazy and retain their legacy split target.
        if (!supportsBeSplit) {
            return fallbackSize;
        }
        FileFormat format = task.file().format();
        if (format != FileFormat.PARQUET && format != FileFormat.ORC) {
            return fallbackSize;
        }
        return selectFeSplitSizeForBe(fallbackSize, toTFileFormatType(format), true);
    }

    private List<FileScanTask> materializeFileScanTasks(TableScan scan) {
        List<FileScanTask> fileScanTaskList = new ArrayList<>();
        try (CloseableIterable<FileScanTask> scanTasksIter = scan.planFiles()) {
            for (FileScanTask task : scanTasksIter) {
                fileScanTaskList.add(task);
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to materialize file scan tasks", e);
        }
        return fileScanTaskList;
    }

    @VisibleForTesting
    List<FileScanTask> getOrPlanFileScanTasks(TableScan scan, Supplier<List<FileScanTask>> planner) {
        try {
            return getOrPlanSerializedIcebergTasks(createFileScanTaskCacheKey(scan), planner::get);
        } catch (Exception e) {
            throw new RuntimeException("Failed to plan Iceberg file scan tasks", e);
        }
    }

    private IcebergScanTaskCacheKey<IcebergSerializedScanTask<FileScanTask>> createFileScanTaskCacheKey(
            TableScan scan) {
        Snapshot snapshot = scan.snapshot();
        return new IcebergScanTaskCacheKey<>(
                source.getCatalog().getId(),
                source.getTargetTable().getId(),
                snapshot == null ? null : snapshot.snapshotId(),
                scan.schema().schemaId(),
                scan.filter(),
                scan.isCaseSensitive(),
                FileScanTask.class.getName());
    }

    @VisibleForTesting
    List<PositionDeletesScanTask> getOrPlanPositionDeleteTasks(
            BatchScan scan, Callable<List<PositionDeletesScanTask>> planner) throws Exception {
        Snapshot snapshot = scan.snapshot();
        IcebergScanTaskCacheKey<IcebergSerializedScanTask<PositionDeletesScanTask>> cacheKey
                = new IcebergScanTaskCacheKey<>(
                source.getCatalog().getId(),
                source.getTargetTable().getId(),
                snapshot == null ? null : snapshot.snapshotId(),
                scan.schema().schemaId(),
                scan.filter(),
                scan.isCaseSensitive(),
                PositionDeletesScanTask.class.getName());
        return getOrPlanSerializedIcebergTasks(cacheKey, planner);
    }

    /**
     * Count actual scans before finalization. A table can have several aliases or predicates,
     * so repeated scans must still use the full cache key to decide whether tasks are shareable.
     */
    public static void prepareStatementScanTaskReuse(List<ScanNode> scanNodes) {
        Map<Pair<Long, Long>, IcebergScanNode> firstScanByTable = new HashMap<>();
        for (ScanNode node : scanNodes) {
            if (node instanceof IcebergScanNode && ((IcebergScanNode) node).canReuseExternalScanTasks()) {
                IcebergScanNode scan = (IcebergScanNode) node;
                Pair<Long, Long> table = Pair.of(scan.source.getCatalog().getId(),
                        scan.source.getTargetTable().getId());
                IcebergScanNode first = firstScanByTable.putIfAbsent(table, scan);
                scan.uniqueStatementScan = first == null;
                if (first != null) {
                    first.uniqueStatementScan = false;
                }
            }
        }
    }

    private <T> List<T> getOrPlanSerializedIcebergTasks(
            IcebergScanTaskCacheKey<IcebergSerializedScanTask<T>> cacheKey,
            Callable<List<T>> planner) throws Exception {
        if (uniqueStatementScan || !canReuseExternalScanTasks()) {
            // With one scan of this table, there is no other consumer of the serialized tasks.
            return planner.call();
        }
        try {
            List<IcebergSerializedScanTask<T>> serializedTasks = getOrLoadExternalScanTasks(
                    cacheKey,
                    remainingBytes -> serializeIcebergTasksWithinLimit(planner.call(), remainingBytes),
                    IcebergScanNode::serializedIcebergTaskBytes,
                    StatementContext.ExternalScanTaskCache.WeightBudget.ICEBERG_SERIALIZED_BYTES,
                    maxRetainedSerializedTaskBytes, maxRetainedSerializedTaskBytes, true);
            return serializedTasks.stream()
                    .map(IcebergSerializedScanTask::deserialize)
                    .collect(Collectors.toList());
        } catch (IcebergTaskCacheLimitException e) {
            List<T> plannedTasks = e.takePlannedTasks();
            return plannedTasks == null ? planner.call() : plannedTasks;
        }
    }

    private <T> List<IcebergSerializedScanTask<T>> serializeIcebergTasksWithinLimit(
            List<T> tasks, long maxSerializedBytes) {
        List<IcebergSerializedScanTask<T>> serializedTasks = new ArrayList<>();
        long serializedBytes = 0;
        for (T task : tasks) {
            Optional<byte[]> serializedTask = serializeIcebergTaskWithinLimit(
                    task, maxSerializedBytes - serializedBytes);
            if (!serializedTask.isPresent()) {
                throw new IcebergTaskCacheLimitException(tasks);
            }
            serializedTasks.add(new IcebergSerializedScanTask<>(serializedTask.get()));
            serializedBytes += serializedTask.get().length;
        }
        return serializedTasks;
    }

    @VisibleForTesting
    static Optional<byte[]> serializeIcebergTaskWithinLimit(Object task, long maxBytes) {
        LimitedByteArrayOutputStream output = new LimitedByteArrayOutputStream(maxBytes);
        try (ObjectOutputStream objectOutput = new ObjectOutputStream(output)) {
            objectOutput.writeObject(task);
            objectOutput.flush();
            return Optional.of(output.toByteArray());
        } catch (SerializationSizeLimitException e) {
            return Optional.empty();
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize Iceberg scan task", e);
        }
    }

    private static long serializedIcebergTaskBytes(List<? extends IcebergSerializedScanTask<?>> tasks) {
        return Math.max(1, tasks.stream().mapToLong(IcebergSerializedScanTask::serializedSize).sum());
    }

    @VisibleForTesting
    void setMaxRetainedSerializedTaskBytes(long maxRetainedSerializedTaskBytes) {
        this.maxRetainedSerializedTaskBytes = maxRetainedSerializedTaskBytes;
    }

    private long determineTargetFileSplitSize(Iterable<? extends ContentScanTask<?>> tasks) {
        long result = sessionVariable.getMaxInitialSplitSize();
        long accumulatedTotalFileSize = 0;
        boolean exceedInitialThreshold = false;
        for (ContentScanTask<?> task : tasks) {
            accumulatedTotalFileSize += ScanTaskUtil.contentSizeInBytes(task.file());
            if (!exceedInitialThreshold && accumulatedTotalFileSize
                    >= sessionVariable.getMaxSplitSize() * sessionVariable.getMaxInitialSplitNum()) {
                exceedInitialThreshold = true;
            }
        }
        result = exceedInitialThreshold ? sessionVariable.getMaxSplitSize() : result;
        if (!isBatchMode()) {
            result = applyMaxFileSplitNumLimit(result, accumulatedTotalFileSize);
        }
        return result;
    }

    private long determinePositionDeleteTargetSplitSize(Iterable<PositionDeletesScanTask> tasks) {
        if (sessionVariable.getFileSplitSize() > 0) {
            return sessionVariable.getFileSplitSize();
        }
        return determineTargetFileSplitSize(tasks);
    }

    private static final class IcebergScanTaskCacheKey<T>
            implements ExternalScanTaskCacheKey<T> {
        private final long catalogId;
        private final long tableId;
        private final Long snapshotId;
        private final int schemaId;
        private final byte[] serializedFilter;
        private final boolean caseSensitive;
        private final String taskType;

        private IcebergScanTaskCacheKey(
                long catalogId, long tableId, Long snapshotId, int schemaId,
                Expression filter, boolean caseSensitive, String taskType) {
            this.catalogId = catalogId;
            this.tableId = tableId;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.serializedFilter = filter == null ? null : SerializationUtil.serializeToBytes(filter);
            this.caseSensitive = caseSensitive;
            this.taskType = taskType;
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof IcebergScanTaskCacheKey)) {
                return false;
            }
            IcebergScanTaskCacheKey<?> that = (IcebergScanTaskCacheKey<?>) object;
            return catalogId == that.catalogId
                    && tableId == that.tableId
                    && schemaId == that.schemaId
                    && caseSensitive == that.caseSensitive
                    && Objects.equals(snapshotId, that.snapshotId)
                    && taskType.equals(that.taskType)
                    && Arrays.equals(serializedFilter, that.serializedFilter);
        }

        @Override
        public int hashCode() {
            return 31 * Objects.hash(catalogId, tableId, snapshotId, schemaId, caseSensitive, taskType)
                    + Arrays.hashCode(serializedFilter);
        }
    }

    private static final class IcebergSerializedScanTask<T> {
        private final byte[] serializedTask;

        private IcebergSerializedScanTask(byte[] serializedTask) {
            this.serializedTask = serializedTask;
        }

        private T deserialize() {
            return SerializationUtil.deserializeFromBytes(serializedTask);
        }

        private long serializedSize() {
            return serializedTask.length;
        }
    }

    private static final class IcebergTaskCacheLimitException extends RuntimeException {
        private List<?> plannedTasks;

        private IcebergTaskCacheLimitException(List<?> plannedTasks) {
            this.plannedTasks = plannedTasks;
        }

        @SuppressWarnings("unchecked")
        private synchronized <T> List<T> takePlannedTasks() {
            List<T> tasks = (List<T>) plannedTasks;
            plannedTasks = null;
            return tasks;
        }
    }

    private static final class LimitedByteArrayOutputStream extends OutputStream {
        private final ByteArrayOutputStream delegate = new ByteArrayOutputStream();
        private final long maxBytes;

        private LimitedByteArrayOutputStream(long maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public void write(int value) throws IOException {
            ensureCapacity(1);
            delegate.write(value);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            ensureCapacity(length);
            delegate.write(bytes, offset, length);
        }

        private void ensureCapacity(int additionalBytes) throws SerializationSizeLimitException {
            if (additionalBytes > maxBytes - delegate.size()) {
                throw new SerializationSizeLimitException();
            }
        }

        private byte[] toByteArray() {
            return delegate.toByteArray();
        }
    }

    private static final class SerializationSizeLimitException extends IOException {
    }

    private CloseableIterable<FileScanTask> planFileScanTaskWithManifestCache(TableScan scan) throws IOException {
        if (sessionVariable.getFileSplitSize() > 0) {
            return splitFiles(scan);
        }
        boolean batchMode = isBatchMode();
        if (tableLevelPushDownCount) {
            return splitFiles(scan);
        }
        // Get the snapshot from the scan; return empty if no snapshot exists
        Snapshot snapshot = scan.snapshot();
        if (snapshot == null) {
            return CloseableIterable.withNoopClose(Collections.emptyList());
        }
        if (batchMode) {
            targetSplitSize = sessionVariable.getMaxSplitSize();
            return splitFiles(streamFileScanTasksWithManifestCache(scan, snapshot), targetSplitSize);
        }
        List<FileScanTask> tasks;
        try {
            tasks = getOrPlanSerializedIcebergTasks(
                    createFileScanTaskCacheKey(scan),
                    () -> loadFileScanTasksWithManifestCache(scan, snapshot));
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to plan Iceberg scan tasks with manifest cache", e);
        }
        targetSplitSize = determineTargetFileSplitSize(tasks);
        return splitFiles(CloseableIterable.withNoopClose(tasks), targetSplitSize);
    }

    @VisibleForTesting
    protected List<FileScanTask> loadFileScanTasksWithManifestCache(
            TableScan scan, Snapshot snapshot) throws IOException {
        try (CloseableIterable<FileScanTask> tasks = streamFileScanTasksWithManifestCache(scan, snapshot)) {
            return Lists.newArrayList(tasks);
        }
    }

    @VisibleForTesting
    protected CloseableIterable<FileScanTask> streamFileScanTasksWithManifestCache(
            TableScan scan, Snapshot snapshot) throws IOException {
        return streamFileScanTasks(scan, snapshot, true, null);
    }

    private CloseableIterable<FileScanTask> streamFileScanTasks(
            TableScan scan, Snapshot snapshot, boolean cacheEnabled, ScanMetrics scanMetrics) throws IOException {
        checkScanPlanningCancelled();
        if (!(source.getTargetTable() instanceof ExternalTable)) {
            throw new RuntimeException("Iceberg scan target table is not an external table");
        }
        List<ManifestFile> dataManifestList = snapshot.dataManifests(scan.table().io());
        List<ManifestFile> deleteManifests = snapshot.deleteManifests(scan.table().io());
        if (scanMetrics != null) {
            scanMetrics.totalDataManifests().increment(dataManifestList.size());
            scanMetrics.totalDeleteManifests().increment(deleteManifests.size());
        }
        Schema scanSchema = scan.schema();
        Set<Integer> unsafeNanosFields = IcebergTimestampUtils.unsafeNanosFields(icebergTable, scanSchema);

        // Convert query conjuncts to Iceberg filter expression
        // This combines all predicates with AND logic for partition/file pruning
        Expression filterExpr = conjuncts.stream()
                .map(conjunct -> IcebergUtils.convertToIcebergExpr(conjunct, scanSchema, unsafeNanosFields))
                .filter(Objects::nonNull)
                .reduce(Expressions.alwaysTrue(), Expressions::and);

        // Get all partition specs by their IDs for later use
        Map<Integer, PartitionSpec> specsById = DorisDataTableScan.specsForScan(scan);
        boolean caseSensitive = true;

        // Create residual evaluators for each partition spec
        // Residual evaluators compute the remaining filter expression after partition pruning
        Map<Integer, ResidualEvaluator> residualEvaluators = new HashMap<>();
        specsById.forEach((id, spec) -> residualEvaluators.put(id,
                ResidualEvaluator.of(spec, filterExpr, caseSensitive)));

        // Create metrics evaluator for file-level pruning based on column statistics
        InclusiveMetricsEvaluator metricsEvaluator =
                new InclusiveMetricsEvaluator(scanSchema, filterExpr, caseSensitive);

        Function<ManifestFile, IcebergManifestLoader.ReadFilter> filters = manifest -> {
            PartitionSpec spec = specsById.get(manifest.partitionSpecId());
            // Evaluators and the lazy type adapter belong to one loading worker, never to a shared cache.
            InclusiveMetricsEvaluator metrics = new InclusiveMetricsEvaluator(scanSchema, filterExpr, caseSensitive);
            ResidualEvaluator residual = ResidualEvaluator.of(spec, filterExpr, caseSensitive);
            Predicate<ContentFile<?>> predicate = file -> matchesFileFilter(file, metrics, residual);
            return new IcebergManifestLoader.ReadFilter(spec, predicate, () -> {
                if (scanMetrics != null) {
                    if (manifest.content() == ManifestContent.DATA) {
                        scanMetrics.skippedDataFiles().increment();
                    } else {
                        scanMetrics.skippedDeleteFiles().increment();
                    }
                }
            });
        };

        // ========== Phase 1: Load delete files from delete manifests ==========
        List<DeleteFile> deleteFiles = new ArrayList<>();
        Set<Integer> equalityFields = new HashSet<>();
        if (!deleteManifests.isEmpty()) {
            Function<ManifestFile, ManifestCacheValue> deleteLoader = cacheEnabled ? null
                    : IcebergManifestLoader.uncachedLoader(
                            scan.table(), null, filters, this::checkScanPlanningCancelled);
            try (CloseableIterable<ManifestFile> matchingDeletes = getMatchingManifest(
                    deleteManifests, specsById, filterExpr, this::checkScanPlanningCancelled, scanMetrics, true);
                    NativeManifestPrefetcher prefetch = prefetchManifests(
                            matchingDeletes, cacheEnabled, true, deleteLoader)) {
                for (NativeManifestPrefetcher.Result result : prefetch) {
                    checkScanPlanningCancelled();
                    int specId = result.manifest.partitionSpecId();
                    ResidualEvaluator residual = residualEvaluators.get(specId);
                    // Manifest summaries only reject whole manifests. Match the SDK's per-file row and
                    // partition pruning before indexing, after type adaptation, without changing cached values.
                    for (DeleteFile file : result.value.forScan(specsById.get(specId)).getDeleteFiles()) {
                        checkScanPlanningCancelled();
                        if (!cacheEnabled || matchesFileFilter(file, metricsEvaluator, residual)) {
                            deleteFiles.add(cacheEnabled ? IcebergManifestLoader.copyDeleteForIndex(file) : file);
                            if (!cacheEnabled && file.content() == FileContent.EQUALITY_DELETES) {
                                equalityFields.addAll(file.equalityFieldIds());
                            }
                        } else if (scanMetrics != null) {
                            scanMetrics.skippedDeleteFiles().increment();
                        }
                    }
                }
            }
        }

        // Build delete file index for efficient lookup of deletes applicable to each data file
        DeleteFileIndex.Builder deleteIndexBuilder = DeleteFileIndex.builderFor(deleteFiles)
                .specsById(specsById)
                .caseSensitive(caseSensitive)
                .scanMetrics(scanMetrics == null ? ScanMetrics.noop() : scanMetrics);
        // Equality deletes may reference fields dropped from the current schema, so resolve their
        // field IDs against every historical schema. Other scans skip indexing the schema history.
        if (deleteFiles.stream().anyMatch(file -> file.content() == FileContent.EQUALITY_DELETES)) {
            deleteIndexBuilder.schemasById(icebergTable.schemas());
        }
        DeleteFileIndex deleteIndex = deleteIndexBuilder.build();

        // Read statistics for predicates, retain requested/equality-key statistics in the window, then
        // discard internal equality-key maps only after delete association. Shared cached values stay complete.
        Set<Integer> requiredStats = deleteIndex.hasEqualityDeletes() ? equalityFields : Collections.emptySet();
        boolean hasPredicate = filterExpr != Expressions.alwaysTrue();
        DorisDataTableScan.DataFileProjection dataProjection = cacheEnabled ? null
                : DorisDataTableScan.dataFileProjection(scan, requiredStats, hasPredicate);
        Function<ManifestFile, ManifestCacheValue> dataLoader = cacheEnabled ? null
                : IcebergManifestLoader.uncachedLoader(scan.table(), dataProjection.manifestColumns(), filters,
                        dataProjection::copyForManifest, this::checkScanPlanningCancelled);

        // A batch scan retains only the current manifest view and the bounded prefetch window.
        // Errors after delivery must fail the query; restarting a full SDK scan could duplicate rows.
        checkScanPlanningCancelled();
        CloseableIterable<ManifestFile> dataManifests = getMatchingManifest(
                dataManifestList, specsById, filterExpr, this::checkScanPlanningCancelled, scanMetrics, false);
        NativeManifestPrefetcher prefetch;
        try {
            prefetch = prefetchManifests(dataManifests, cacheEnabled, false, dataLoader);
        } catch (RuntimeException | Error e) {
            dataManifests.close();
            throw e;
        }
        String schemaJson = SchemaParser.toJson(scanSchema);
        Map<Integer, String> specJson = new HashMap<>();
        specsById.forEach((id, spec) -> specJson.put(id, PartitionSpecParser.toJson(spec)));
        Iterable<FileScanTask> tasks = () -> new com.google.common.collect.AbstractIterator<FileScanTask>() {
            private final java.util.Iterator<NativeManifestPrefetcher.Result> manifests = prefetch.iterator();
            private java.util.Iterator<org.apache.iceberg.DataFile> files = Collections.emptyIterator();
            private PartitionSpec spec;
            private ResidualEvaluator residual;

            @Override
            protected FileScanTask computeNext() {
                while (true) {
                    checkScanPlanningCancelled();
                    while (files.hasNext()) {
                        checkScanPlanningCancelled();
                        org.apache.iceberg.DataFile file = files.next();
                        if (cacheEnabled && !matchesFileFilter(file, metricsEvaluator, residual)) {
                            if (scanMetrics != null) {
                                scanMetrics.skippedDataFiles().increment();
                            }
                            continue;
                        }
                        DeleteFile[] deletes = deleteIndex.forDataFile(file.dataSequenceNumber(), file);
                        DataFile taskFile = dataProjection == null ? file : dataProjection.forTask(file);
                        if (scanMetrics != null) {
                            ScanMetricsUtil.fileTask(scanMetrics, taskFile, deletes);
                        }
                        return new BaseFileScanTask(taskFile, deletes, schemaJson, specJson.get(spec.specId()),
                                residual);
                    }
                    if (!manifests.hasNext()) {
                        return endOfData();
                    }
                    NativeManifestPrefetcher.Result result = manifests.next();
                    if (result.manifest.content() != ManifestContent.DATA) {
                        continue;
                    }
                    spec = specsById.get(result.manifest.partitionSpecId());
                    if (spec == null) {
                        continue;
                    }
                    residual = residualEvaluators.get(spec.specId());
                    files = result.value.forScan(spec).getDataFiles().iterator();
                }
            }
        };
        return CloseableIterable.combine(tasks, () -> {
            try {
                prefetch.close();
            } finally {
                dataManifests.close();
            }
        });
    }

    private static boolean matchesFileFilter(ContentFile<?> file, InclusiveMetricsEvaluator metrics,
            ResidualEvaluator residual) {
        return metrics.eval(file) && !residual.residualFor(file.partition()).equals(Expressions.alwaysFalse());
    }

    private static CloseableIterable<ManifestFile> getMatchingManifest(List<ManifestFile> manifests,
            Map<Integer, PartitionSpec> specsById, Expression dataFilter, Runnable checkCancelled,
            ScanMetrics scanMetrics, boolean deleteManifests) {
        ManifestContent expectedContent = deleteManifests ? ManifestContent.DELETES : ManifestContent.DATA;
        Map<Integer, ManifestEvaluator> evalCache = new HashMap<>();
        Counter skipped = scanMetrics == null ? null
                : deleteManifests ? scanMetrics.skippedDeleteManifests() : scanMetrics.skippedDataManifests();
        CloseableIterable<ManifestFile> matching = CloseableIterable.filter(
                CloseableIterable.withNoopClose(manifests),
                manifest -> {
                    checkCancelled.run();
                    if (manifest.content() != expectedContent) {
                        return false;
                    }
                    PartitionSpec spec = specsById.get(manifest.partitionSpecId());
                    if (spec == null) {
                        return false;
                    }
                    boolean matches = evalCache.computeIfAbsent(manifest.partitionSpecId(), specId ->
                            ManifestEvaluator.forPartitionFilter(
                                    Expressions.and(Expressions.alwaysTrue(),
                                            Projections.inclusive(spec, true).project(dataFilter)),
                                    spec, true)).eval(manifest);
                    if (!matches && skipped != null) {
                        skipped.increment();
                    }
                    return matches;
                });
        CloseableIterable<ManifestFile> live = CloseableIterable.filter(matching, manifest -> {
            boolean hasLiveFiles = manifest.hasAddedFiles() || manifest.hasExistingFiles();
            if (!hasLiveFiles && skipped != null) {
                skipped.increment();
            }
            return hasLiveFiles;
        });
        return scanMetrics == null ? live : CloseableIterable.count(deleteManifests
                ? scanMetrics.scannedDeleteManifests() : scanMetrics.scannedDataManifests(), live);
    }

    private NativeManifestPrefetcher prefetchManifests(Iterable<ManifestFile> manifests, boolean cacheEnabled,
            boolean deletes, Function<ManifestFile, ManifestCacheValue> uncachedLoader) {
        Executor metadata = getManifestReadExecutor();
        SplitAssignment assignment = splitAssignment == null
                ? new SplitAssignment(backendPolicy, this, this::splitToScanRange,
                        Collections.emptyMap(), Collections.emptyList(), true) : splitAssignment;
        if (splitAssignment == null && metadata instanceof FairTaskExecutor.Group) {
            ScanTaskGroups.Lease lease = getScanTaskLease();
            if (lease != null) {
                lease.onClose(assignment::stop);
            }
        }
        ExternalTable target = (ExternalTable) source.getTargetTable();
        IcebergExternalMetaCache cache = cacheEnabled
                ? Env.getCurrentEnv().getExtMetaCacheMgr().iceberg(source.getCatalog().getId()) : null;
        return new NativeManifestPrefetcher(manifests, metadata, assignment,
                metadata instanceof FairTaskExecutor.Group && getScanTaskLease() == null,
                manifestReadConcurrency(),
                () -> IcebergUtils.retainTableGenerationForAsyncPlanning(target, frozenGenerationSource),
                manifest -> {
                    try {
                        if (!cacheEnabled) {
                            return preExecutionAuthenticator.execute(() -> uncachedLoader.apply(manifest));
                        }
                        return preExecutionAuthenticator.execute(() -> deletes
                                ? IcebergManifestCacheLoader.loadDeleteFilesWithCache(cache, target, manifest,
                                        icebergTable, runtimeContext, this::recordManifestCacheAccess)
                                : IcebergManifestCacheLoader.loadDataFilesWithCache(cache, target, manifest,
                                        icebergTable, runtimeContext, this::recordManifestCacheAccess));
                    } catch (Exception e) {
                        if (e instanceof CancellationException) {
                            throw (CancellationException) e;
                        }
                        throw new RuntimeException(e);
                    }
                });
    }

    protected Executor getManifestReadExecutor() {
        ScanTaskGroups.Lease lease = getScanTaskLease();
        return lease == null
                ? Env.getCurrentEnv().getExtMetaCacheMgr().getScanTaskExecutor(true)
                        .newGroup(Config.external_scan_task_queue_capacity)
                : lease.group(true);
    }

    /**
     * Initialize cached values for LocationPath creation on first use.
     * This avoids repeated StorageProperties lookup, scheme parsing, and S3URI regex parsing for each file.
     */
    private void initLocationPathCache(String samplePath) {
        try {
            // Create a LocationPath using the full method to get all cached values
            LocationPath sampleLocationPath = LocationPath.of(samplePath, storagePropertiesMap);
            cachedStorageProperties = sampleLocationPath.getStorageProperties();
            cachedSchema = sampleLocationPath.getSchema();
            cachedFsIdentifier = sampleLocationPath.getFsIdentifier();

            // Extract fsIdPrefix like "s3://" from fsIdentifier like "s3://bucket"
            int schemeEnd = cachedFsIdentifier.indexOf("://");
            if (schemeEnd > 0) {
                cachedFsIdPrefix = cachedFsIdentifier.substring(0, schemeEnd + 3);
            }

            // Cache path prefix mapping for fast transformation
            // This allows subsequent files to skip S3URI regex parsing entirely
            String normalizedPath = sampleLocationPath.getNormalizedLocation();

            // Find the common prefix by looking for the last '/' before the filename
            int lastSlashInOriginal = samplePath.lastIndexOf('/');
            int lastSlashInNormalized = normalizedPath.lastIndexOf('/');

            if (lastSlashInOriginal > 0 && lastSlashInNormalized > 0) {
                cachedOriginalPathPrefix = samplePath.substring(0, lastSlashInOriginal + 1);
                cachedNormalizedPathPrefix = normalizedPath.substring(0, lastSlashInNormalized + 1);
            }

            locationPathCacheInitialized = true;
        } catch (Exception e) {
            // If caching fails, try to initialize again on next use
            LOG.warn("Failed to initialize LocationPath cache, will use full parsing", e);
        }
    }

    /**
     * Create a LocationPath with cached values for better performance.
     * Uses cached path prefix mapping to completely bypass S3URI regex parsing for most files.
     * Falls back to full parsing if cache is not available or path doesn't match cached prefix.
     */
    private LocationPath createLocationPathWithCache(String path) {
        // Initialize cache on first call
        if (!locationPathCacheInitialized) {
            initLocationPathCache(path);
        }

        // Fast path: if path starts with cached original prefix, directly transform without any parsing
        if (cachedOriginalPathPrefix != null && path.startsWith(cachedOriginalPathPrefix)) {
            // Transform: replace original prefix with normalized prefix
            String normalizedPath = cachedNormalizedPathPrefix + path.substring(cachedOriginalPathPrefix.length());
            return LocationPath.ofDirect(normalizedPath, cachedSchema, cachedFsIdentifier, cachedStorageProperties);
        }

        // Medium path: use cached StorageProperties but still need validateAndNormalizeUri
        if (cachedStorageProperties != null) {
            return LocationPath.ofWithCache(path, cachedStorageProperties, cachedSchema, cachedFsIdPrefix);
        }

        // Fallback to full parsing
        return LocationPath.of(path, storagePropertiesMap);
    }

    private boolean requiresRowId() {
        if (requiresRowId == null) {
            // Slots are finalized by split planning; inspect them once for all files in this scan.
            requiresRowId = desc.getSlots().stream().anyMatch(slot -> slot.getColumn() != null
                    && Column.ICEBERG_ROWID_COL.equalsIgnoreCase(slot.getColumn().getName()));
        }
        return requiresRowId;
    }

    private Split createIcebergSplit(FileScanTask fileScanTask) throws UserException {
        DataFile dataFile = fileScanTask.file();
        Schema scanSchema = getPartitionMetadataScanSchema();
        String originalPath = dataFile.path().toString();
        LocationPath locationPath = createLocationPathWithCache(originalPath);
        IcebergSplit split = new IcebergSplit(
                locationPath,
                fileScanTask.start(),
                fileScanTask.length(),
                dataFile.fileSizeInBytes(),
                new String[0],
                formatVersion,
                storagePropertiesMap,
                new ArrayList<>(),
                originalPath);
        split.setSplitFileFormat(dataFile.format());
        if (formatVersion >= 3) {
            // -1 means that this table was just upgraded from v2 to v3.
            // _row_id and _last_updated_sequence_number column is NULL.
            split.setFirstRowId(dataFile.firstRowId() != null ? dataFile.firstRowId() : -1);
            split.setLastUpdatedSequenceNumber(
                    dataFile.fileSequenceNumber() != null && dataFile.firstRowId() != null
                            ? dataFile.fileSequenceNumber() : -1);
        }
        List<DeleteFile> applicableDeleteFiles = getApplicableDeleteFiles(fileScanTask.deletes());
        if (!applicableDeleteFiles.isEmpty()) {
            split.setDeleteFileFilters(applicableDeleteFiles, getDeleteFileFilters(applicableDeleteFiles));
            if (isBatchMode()) {
                split.setEqualityDeleteSchema(
                        getEqualityDeleteSchema(collectEqualityDeleteFieldIds(applicableDeleteFiles)));
            }
        }
        split.setTableFormatType(TableFormatType.ICEBERG);
        split.setTargetSplitSize(selectFeSplitSize(fileScanTask, targetSplitSize));
        // REPLACE or partition evolution can leave an unpartitioned table with historical specs.
        // Row-level deletes must retain each file's spec instead of defaulting to historical spec 0.
        int specId = dataFile.specId();
        split.setPartitionSpecId(specId);
        PartitionData partitionData = (PartitionData) dataFile.partition();
        boolean includePartitionData = requiresRowId();
        // Gate identity values on the table's spec HISTORY, not on the current default spec: a file written
        // under an older identity spec keeps its partition values in the manifest, and they are the only
        // source for an identity partition column that the physical file does not store.
        if (partitionData != null && (includePartitionData || hasPartitionedSpec)) {
            PartitionSpec partitionSpec = icebergTable.specs().get(specId);
            Preconditions.checkNotNull(partitionSpec, "Partition spec with specId %s not found for table %s",
                    specId, icebergTable.name());
            // Only row-ID consumers need this JSON; ordinary reads still retain spec and pruning metadata.
            if (includePartitionData) {
                try {
                    split.setPartitionDataJson(IcebergUtils.getPartitionDataJson(
                            partitionData, partitionSpec, sessionVariable.getTimeZone()));
                } catch (UnsupportedOperationException e) {
                    // A dropped source column can leave UNKNOWN; DML must not substitute a NULL partition.
                    throw new UserException("Cannot produce Iceberg row IDs with unsupported partition types in spec "
                            + specId + ". Rewrite historical data files before DELETE or UPDATE.", e);
                }
            }
            // The cache doubles as the scanned-partition count only for a partitioned current spec. Otherwise
            // cache only specs with identity fields, or transformed-only old partitions would grow it uselessly.
            if (isPartitionedTable || partitionSpec.fields().stream()
                    .anyMatch(field -> field.transform().isIdentity())) {
                Map<String, String> partitionInfoMap = partitionMapInfos.computeIfAbsent(
                        Pair.of(specId, partitionData), k -> IcebergUtils.getIdentityPartitionInfoMap(
                                partitionData, partitionSpec, scanSchema, sessionVariable.getTimeZone(),
                                enableMappingVarbinaryForPartitionMetadata,
                                enableMappingTimestampTzForPartitionMetadata));
                // A spec may mix identity and transformed fields. Keep its identity values so a
                // runtime filter can prune that split without treating source columns as constants
                // for files written under another evolved spec.
                if (!partitionInfoMap.isEmpty()) {
                    split.setIcebergPartitionValues(partitionInfoMap);
                }
            }
        } else if (partitionData == null && isPartitionedTable) {
            partitionMapInfos.put(Pair.of(specId, null), Collections.emptyMap());
        }
        return split;
    }

    private Split createIcebergSysSplit(ScanTask scanTask) {
        long rowCount = Math.max(scanTask.estimatedRowsCount(), 1L);
        if (scanTask.isFileScanTask() && scanTask.asFileScanTask().file() != null) {
            rowCount = Math.max(scanTask.asFileScanTask().file().recordCount(), 1L);
        }
        IcebergSplit split = IcebergSplit.newSysTableSplit(
                SerializationUtil.serializeToBase64(scanTask), rowCount);
        split.setTableFormatType(TableFormatType.ICEBERG);
        return split;
    }

    private Split createIcebergPositionDeleteSysSplit(PositionDeletesScanTask task) throws UserException {
        DeleteFile deleteFile = task.file();
        String originalPath = deleteFile.path().toString();
        LocationPath locationPath = createLocationPathWithCache(originalPath);
        IcebergSplit split = IcebergSplit.newPositionDeleteSysTableSplit(
                locationPath, task.start(), task.length(), deleteFile.fileSizeInBytes(),
                storagePropertiesMap, originalPath);
        split.setTableFormatType(TableFormatType.ICEBERG);
        split.setPositionDeleteFileFormat(getNativePositionDeleteFileFormat(deleteFile.format()));
        split.setPositionDeleteOriginalPath(originalPath);
        if (deleteFile.format() == FileFormat.PUFFIN) {
            Long contentOffset = deleteFile.contentOffset();
            Long contentLength = deleteFile.contentSizeInBytes();
            IcebergDeleteFileFilter.validateDeletionVectorMetadata(
                    originalPath, deleteFile.fileSizeInBytes(), contentOffset, contentLength);
            split.setPositionDeleteContent(IcebergDeleteFileFilter.DeletionVector.type());
            split.setPositionDeleteReferencedDataFilePath(deleteFile.referencedDataFile());
            split.setPositionDeleteContentOffset(contentOffset);
            split.setPositionDeleteContentSizeInBytes(contentLength);
        } else {
            split.setPositionDeleteContent(IcebergDeleteFileFilter.PositionDelete.type());
        }

        split.setPartitionSpecId(deleteFile.specId());
        PartitionSpec partitionSpec = icebergTable.specs().get(deleteFile.specId());
        Preconditions.checkNotNull(partitionSpec, "Partition spec with specId %s not found for table %s",
                deleteFile.specId(), icebergTable.name());
        if (partitionSpec.isPartitioned() && deleteFile.partition() != null
                && isPositionDeletesPartitionColumnRequested()) {
            split.setPartitionDataJson(getPartitionDataObjectJson(
                    (PartitionData) deleteFile.partition(), partitionSpec,
                    getPositionDeletesOutputPartitionFields()));
        }
        return split;
    }

    @SuppressWarnings("unchecked")
    private Iterable<PositionDeletesScanTask> splitPositionDeleteScanTask(PositionDeletesScanTask task) {
        return ((SplittableScanTask<PositionDeletesScanTask>) task).split(targetSplitSize);
    }

    private TFileFormatType getNativePositionDeleteFileFormat(FileFormat fileFormat) {
        if (fileFormat == FileFormat.PARQUET || fileFormat == FileFormat.PUFFIN) {
            return TFileFormatType.FORMAT_PARQUET;
        } else if (fileFormat == FileFormat.ORC) {
            return TFileFormatType.FORMAT_ORC;
        }
        throw new UnsupportedOperationException(
                "Unsupported Iceberg position delete file format: " + fileFormat);
    }

    private List<NestedField> getPositionDeletesOutputPartitionFields() {
        NestedField partitionField = icebergTable.schema().findField("partition");
        Preconditions.checkNotNull(partitionField,
                "Partition field not found in Iceberg position_deletes metadata table schema");
        return partitionField.type().asNestedType().fields();
    }

    private boolean isPositionDeletesPartitionColumnRequested() {
        return desc.getSlots().stream()
                .anyMatch(slot -> "partition".equalsIgnoreCase(slot.getColumn().getName()));
    }

    private String getPartitionDataObjectJson(PartitionData partitionData, PartitionSpec partitionSpec,
            List<NestedField> outputPartitionFields) throws UserException {
        List<NestedField> partitionTypes = partitionData.getPartitionType().asNestedType().fields();
        Map<Integer, Object> partitionValueByFieldId = new HashMap<>();
        List<PartitionField> fields = partitionSpec.fields();
        for (int i = 0; i < fields.size(); i++) {
            Type type = partitionTypes.get(i).type();
            Object value = partitionData.get(i);
            Object jsonValue = null;
            if (value != null) {
                if (type.typeId() == Type.TypeID.BINARY || type.typeId() == Type.TypeID.FIXED
                        || type.typeId() == Type.TypeID.UUID) {
                    // JSON text must not transcode arbitrary bytes. Iceberg's conversion preserves
                    // UUID byte order; duplicate the buffer so metadata positions remain unchanged.
                    java.nio.ByteBuffer buffer = org.apache.iceberg.types.Conversions.toByteBuffer(type, value)
                            .duplicate();
                    byte[] bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                    jsonValue = "0x" + BaseEncoding.base16().encode(bytes);
                } else {
                    jsonValue = getPartitionJsonValue(type,
                            IcebergUtils.serializePartitionValue(type, value, sessionVariable.getTimeZone()));
                }
            }
            partitionValueByFieldId.put(fields.get(i).fieldId(), jsonValue);
        }
        JsonObject partitionJson = new JsonObject();
        for (NestedField outputPartitionField : outputPartitionFields) {
            partitionJson.add(outputPartitionField.name(),
                    GsonUtils.GSON.toJsonTree(partitionValueByFieldId.get(outputPartitionField.fieldId())));
        }
        return GsonUtils.GSON.toJson(partitionJson);
    }

    private static Object getPartitionJsonValue(Type type, String partitionValue) {
        if (partitionValue == null) {
            return null;
        }
        switch (type.typeId()) {
            case BOOLEAN:
                return Boolean.parseBoolean(partitionValue);
            case INTEGER:
                return Integer.parseInt(partitionValue);
            case LONG:
                return Long.parseLong(partitionValue);
            case FLOAT:
                return Float.parseFloat(partitionValue);
            case DOUBLE:
                return Double.parseDouble(partitionValue);
            case DECIMAL:
                return new BigDecimal(partitionValue);
            case STRING:
            case UUID:
            case DATE:
            case TIME:
            case TIMESTAMP_NANO:
            case TIMESTAMP:
                return partitionValue;
            default:
                return partitionValue;
        }
    }

    @Override
    protected TColumnCategory classifyColumn(String columnName, List<String> partitionKeys) {
        if (Column.ICEBERG_ROWID_COL.equalsIgnoreCase(columnName)) {
            return TColumnCategory.SYNTHESIZED;
        }
        if (columnName.startsWith(Column.GLOBAL_ROWID_COL)) {
            return TColumnCategory.SYNTHESIZED;
        }
        if (IcebergUtils.isIcebergRowLineageColumn(columnName)) {
            return TColumnCategory.GENERATED;
        }
        return super.classifyColumn(columnName, partitionKeys);
    }

    private List<Split> doGetSplits(int numBackends) throws UserException {
        if (isSystemTable) {
            return doGetSystemTableSplits();
        }

        List<Split> splits = new ArrayList<>();

        // Use custom file scan tasks if available (for rewrite operations)
        List<FileScanTask> customFileScanTasks = getFileScanTasksFromContext();
        if (customFileScanTasks != null) {
            for (FileScanTask task : customFileScanTasks) {
                splits.add(createIcebergSplit(task));
            }
            selectedPartitionNum = scannedPartitionNum();
            recordManifestCacheProfile();
            return splits;
        }

        // Normal table scan planning
        TableScan scan = createTableScan();

        long startTime = System.currentTimeMillis();
        try (CloseableIterable<FileScanTask> fileScanTasks = planFileScanTask(scan)) {
            if (tableLevelPushDownCount) {
                int needSplitCnt = countFromSnapshot < COUNT_WITH_PARALLEL_SPLITS
                        ? 1 : sessionVariable.getParallelExecInstanceNum(scanContext.getClusterName())
                                * numBackends;
                for (FileScanTask next : fileScanTasks) {
                    splits.add(createIcebergSplit(next));
                    if (splits.size() >= needSplitCnt) {
                        break;
                    }
                }
                setPushDownCount(countFromSnapshot);
                assignCountToSplits(splits, countFromSnapshot);
                recordManifestCacheProfile();
                return splits;
            } else {
                for (FileScanTask task : fileScanTasks) {
                    splits.add(createIcebergSplit(task));
                }
            }
        } catch (IOException e) {
            throw new UserException(e.getMessage(), e.getCause());
        } finally {
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetFileScanTasksTime(System.currentTimeMillis() - startTime);
            }
        }

        selectedPartitionNum = scannedPartitionNum();
        recordManifestCacheProfile();
        return splits;
    }

    private List<Split> doGetSystemTableSplits() throws UserException {
        if (isPositionDeletesSystemTable()) {
            return doGetPositionDeletesSystemTableSplits();
        }
        List<Split> splits = new ArrayList<>();
        TableScan scan = createTableScan();
        long startTime = System.currentTimeMillis();
        try {
            consumeSystemTableTasks(scan, task -> splits.add(createIcebergSysSplit(task)));
        } catch (IOException e) {
            throw new UserException(e.getMessage(), e);
        } finally {
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetFileScanTasksTime(System.currentTimeMillis() - startTime);
            }
        }
        selectedPartitionNum = 0;
        return splits;
    }

    @VisibleForTesting
    static void consumeSystemTableTasks(
            TableScan scan, Consumer<FileScanTask> consumer) throws IOException {
        try (CloseableIterable<FileScanTask> fileScanTasks = scan.planFiles()) {
            fileScanTasks.forEach(consumer);
        }
    }

    private boolean isPositionDeletesSystemTable() {
        TableIf targetTable = source.getTargetTable();
        return targetTable instanceof IcebergSysExternalTable
                && "position_deletes".equalsIgnoreCase(((IcebergSysExternalTable) targetTable).getSysTableType());
    }

    private List<Split> doGetPositionDeletesSystemTableSplits() throws UserException {
        checkPositionDeletesBackendCompatibility(backendPolicy.getBackends());
        List<Split> splits = new ArrayList<>();
        List<PositionDeletesScanTask> positionDeleteTasks = new ArrayList<>();
        BatchScan scan = icebergTable.newBatchScan().metricsReporter(new IcebergMetricsReporter());

        IcebergTableQueryInfo info = getSpecifiedSnapshot();
        if (info != null) {
            if (info.getRef() != null) {
                scan = scan.useRef(info.getRef());
            } else {
                scan = scan.useSnapshot(info.getSnapshotId());
            }
        }
        Schema scanSchema = scan.schema();
        Set<Integer> unsafeNanosFields = IcebergTimestampUtils.unsafeNanosFields(icebergTable, scanSchema);

        List<Expression> expressions = new ArrayList<>();
        for (Expr conjunct : conjuncts) {
            Expression expression = IcebergUtils.convertToIcebergExpr(conjunct, scanSchema, unsafeNanosFields);
            if (expression != null) {
                expressions.add(expression);
            }
        }
        for (Expression predicate : expressions) {
            scan = scan.filter(predicate);
            this.pushdownIcebergPredicates.add(predicate.toString());
        }

        long startTime = System.currentTimeMillis();
        scan = scan.planWith(getPlanningExecutor());
        BatchScan plannedScan = scan;
        try {
            positionDeleteTasks = getOrPlanPositionDeleteTasks(plannedScan, () -> {
                List<PositionDeletesScanTask> tasks = new ArrayList<>();
                try (CloseableIterable<ScanTask> scanTasks = plannedScan.planFiles()) {
                    for (ScanTask task : scanTasks) {
                        if (!(task instanceof PositionDeletesScanTask)) {
                            throw new UserException("Unexpected Iceberg position_deletes scan task: " + task);
                        }
                        tasks.add((PositionDeletesScanTask) task);
                    }
                }
                return tasks;
            });
        } catch (Exception e) {
            throw new UserException(e.getMessage(), e);
        } finally {
            if (getSummaryProfile() != null) {
                getSummaryProfile().addExternalTableGetFileScanTasksTime(System.currentTimeMillis() - startTime);
            }
        }
        targetSplitSize = determinePositionDeleteTargetSplitSize(positionDeleteTasks);
        for (PositionDeletesScanTask task : positionDeleteTasks) {
            for (PositionDeletesScanTask splitTask : splitPositionDeleteScanTask(task)) {
                splits.add(createIcebergPositionDeleteSysSplit(splitTask));
            }
        }
        selectedPartitionNum = 0;
        return splits;
    }

    @VisibleForTesting
    static void checkPositionDeletesBackendCompatibility(Iterable<Backend> backends) throws UserException {
        for (Backend backend : backends) {
            if (backend.isSmoothUpgradeSrc()) {
                throw new UserException("Iceberg position_deletes system table is unavailable while backend "
                        + backend.getId() + " is a smooth upgrade source");
            }
        }
    }

    @VisibleForTesting
    static boolean projectsVariant(TupleDescriptor tuple) {
        // SlotTypeReplacer updates the effective pruned slot type but intentionally retains the
        // original Column metadata; compatibility must follow what this scan actually projects.
        return tuple.getSlots().stream()
                .anyMatch(slot -> IcebergUtils.containsVariant(slot.getType()));
    }

    @VisibleForTesting
    static void checkVariantBackendCompatibility(boolean projectsVariant, Iterable<Backend> backends)
            throws UserException {
        if (!projectsVariant) {
            return;
        }
        for (Backend backend : backends) {
            if (backend.isSmoothUpgradeSrc()) {
                // Old backends cannot distinguish the logical Variant from its physical carrier,
                // so scheduling a semantic projection there could corrupt the result shape.
                throw new UserException("Iceberg Variant is unavailable while backend "
                        + backend.getId() + " is a smooth upgrade source");
            }
        }
    }

    @Override
    public boolean isBatchMode() {
        if (isSystemTable) {
            isBatchMode = false;
            return false;
        }
        Boolean cached = isBatchMode;
        if (cached != null) {
            return cached;
        }
        if (prepareTableLevelSnapshotCount()) {
            return false;
        }
        if (!isBatchModeEnabled()) {
            isBatchMode = false;
            return false;
        }

        ConnectContext context = ConnectContext.get();
        Preconditions.checkNotNull(context);
        Preconditions.checkNotNull(context.getStatementContext());
        if (context.getStatementContext().getIcebergRewriteFileScanTasks() != null) {
            // Rewrite groups must consume their statement-pinned task list through the existing
            // non-batch path; the async producer would otherwise plan an unrelated table scan.
            isBatchMode = false;
            return false;
        }

        try {
            if (createTableScan().snapshot() == null) {
                isBatchMode = false;
                return false;
            }
        } catch (UserException e) {
            throw new RuntimeException(e);
        }

        try {
            return preExecutionAuthenticator.execute(() -> {
                try (CloseableIterator<ManifestFile> matchingManifest =
                        IcebergUtils.getMatchingManifest(
                                createTableScan().snapshot().dataManifests(icebergTable.io()),
                                DorisDataTableScan.specsForScan(createTableScan()),
                                createTableScan().filter()).iterator()) {
                    int cnt = 0;
                    while (matchingManifest.hasNext()) {
                        ManifestFile next = matchingManifest.next();
                        cnt += next.addedFilesCount() + next.existingFilesCount();
                        if (cnt >= sessionVariable.getNumFilesInBatchMode()) {
                            isBatchMode = true;
                            return true;
                        }
                    }
                }
                isBatchMode = false;
                return false;
            });
        } catch (Exception e) {
            Optional<NotSupportedException> opt = checkNotSupportedException(e);
            if (opt.isPresent()) {
                throw opt.get();
            } else {
                throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
            }
        }
    }

    private boolean prepareTableLevelSnapshotCount() {
        Boolean cached = canUseSnapshotCount;
        if (cached != null) {
            return cached;
        }
        if (!isTableLevelCountStarPushdown()) {
            canUseSnapshotCount = false;
            return false;
        }
        try {
            countFromSnapshot = getCountFromSnapshot();
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
        canUseSnapshotCount = countFromSnapshot >= 0;
        if (canUseSnapshotCount) {
            tableLevelPushDownCount = true;
            isBatchMode = false;
        }
        return canUseSnapshotCount;
    }

    public IcebergTableQueryInfo getSpecifiedSnapshot() throws UserException {
        TableSnapshot tableSnapshot = getQueryTableSnapshot();
        TableScanParams scanParams = getScanParams();
        Optional<TableScanParams> params = Optional.ofNullable(scanParams);
        Optional<MvccSnapshot> snapshot = getPinnedRelationSnapshot();
        if (snapshot.isPresent() && snapshot.get() instanceof IcebergMvccSnapshot) {
            if (source.getTargetTable() instanceof IcebergSysExternalTable
                    && !((IcebergSysExternalTable) source.getTargetTable()).supportsSnapshotSelection()) {
                return null;
            }
            IcebergSnapshot pinnedSnapshot =
                    ((IcebergMvccSnapshot) snapshot.get()).getSnapshotCacheValue().getSnapshot();
            // Empty Iceberg tables use -1 as a cache sentinel; passing it to useSnapshot would
            // turn a valid empty scan (including metadata tables) into an unknown-snapshot error.
            if (pinnedSnapshot.getSnapshotId() < 0) {
                return null;
            }
            // Every bound relation, including latest and metadata tables, must keep the data fence
            // captured during analysis instead of consulting a newer current snapshot at execution.
            return new IcebergTableQueryInfo(
                    pinnedSnapshot.getSnapshotId(), null, Math.toIntExact(pinnedSnapshot.getSchemaId()));
        }
        if (tableSnapshot != null || IcebergUtils.isIcebergBranchOrTag(params)) {
            return IcebergUtils.getQuerySpecSnapshot(
                icebergTable,
                Optional.ofNullable(tableSnapshot),
                params);
        }
        return null;
    }

    @VisibleForTesting
    static List<DeleteFile> getApplicableDeleteFiles(List<DeleteFile> deleteFiles) {
        List<DeleteFile> applicableDeleteFiles = new ArrayList<>();
        for (DeleteFile deleteFile : deleteFiles) {
            if (deleteFile.content() != FileContent.EQUALITY_DELETES
                    || deleteFile.recordCount() > 0) {
                applicableDeleteFiles.add(deleteFile);
            }
        }
        return applicableDeleteFiles;
    }

    private List<IcebergDeleteFileFilter> getDeleteFileFilters(List<DeleteFile> deleteFiles) {
        List<IcebergDeleteFileFilter> filters = new ArrayList<>();
        for (DeleteFile delete : deleteFiles) {
            if (delete.content() == FileContent.POSITION_DELETES) {
                filters.add(IcebergDeleteFileFilter.createPositionDelete(delete));
            } else if (delete.content() == FileContent.EQUALITY_DELETES) {
                filters.add(IcebergDeleteFileFilter.createEqualityDelete(
                        delete.path().toString(), delete.equalityFieldIds(),
                        delete.fileSizeInBytes(), delete.format()));
            } else {
                throw new IllegalStateException("Unknown delete content: " + delete.content());
            }
        }
        return filters;
    }

    @Override
    public TFileFormatType getFileFormatType() throws UserException {
        if (isSystemTable) {
            return TFileFormatType.FORMAT_JNI;
        }
        // for table level file format
        return toTFileFormatType(IcebergUtils.getFileFormat(icebergTable));
    }

    @Override
    public List<String> getPathPartitionKeys() throws UserException {
        return getOrderedPathPartitionKeys();
    }

    private synchronized void recordManifestCacheAccess(boolean cacheHit) {
        if (cacheHit) {
            manifestCacheHits++;
        } else {
            manifestCacheMisses++;
        }
    }

    private void recordManifestCacheProfile() {
        if (!IcebergUtils.isManifestCacheEnabled(source.getCatalog())) {
            return;
        }
        if (manifestCacheHits == 0 && manifestCacheMisses == 0 && manifestCacheFailures == 0) {
            return;
        }
        SummaryProfile summaryProfile = SummaryProfile.getSummaryProfile(ConnectContext.get());
        if (summaryProfile == null || summaryProfile.getExecutionSummary() == null) {
            return;
        }
        summaryProfile.getExecutionSummary().addInfoString("Manifest Cache",
                String.format("hits=%d, misses=%d, failures=%d",
                        manifestCacheHits, manifestCacheMisses, manifestCacheFailures));
    }

    public Optional<SqlCacheVersion> getSqlCacheVersion() {
        TableIf table = getTargetTable();
        return table instanceof SqlCacheVersionProvider
                ? ((SqlCacheVersionProvider) table)
                        .getSqlCacheVersion(getPinnedRelationSnapshot()) : Optional.empty();
    }

    @Override
    public TableIf getTargetTable() {
        return source.getTargetTable();
    }

    @Override
    public Map<String, String> getLocationProperties() throws UserException {
        return backendStorageProperties;
    }

    @VisibleForTesting
    public long getCountFromSnapshot() throws UserException {
        IcebergTableQueryInfo info = getSpecifiedSnapshot();

        Snapshot snapshot = info == null
                ? icebergTable.currentSnapshot() : icebergTable.snapshot(info.getSnapshotId());

        // empty table
        if (snapshot == null) {
            return 0;
        }

        return IcebergUtils.getCountFromSummary(snapshotSummary(snapshot), sessionVariable.ignoreIcebergDanglingDelete);
    }

    @Override
    protected void toThrift(TPlanNode planNode) {
        super.toThrift(planNode);
    }

    @Override
    public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        String base = super.getNodeExplainString(prefix, detailLevel);
        StringBuilder builder = new StringBuilder(base);

        if (detailLevel == TExplainLevel.VERBOSE && IcebergUtils.isManifestCacheEnabled(source.getCatalog())) {
            builder.append(prefix).append("manifest cache: hits=").append(manifestCacheHits)
                    .append(", misses=").append(manifestCacheMisses)
                    .append(", failures=").append(manifestCacheFailures).append("\n");
        }

        if (!pushdownIcebergPredicates.isEmpty()) {
            StringBuilder sb = new StringBuilder();
            for (String predicate : pushdownIcebergPredicates) {
                sb.append(prefix).append(prefix).append(predicate).append("\n");
            }
            builder.append(String.format("%sicebergPredicatePushdown=\n%s\n", prefix, sb));
        }
        return builder.toString();
    }

    private void assignCountToSplits(List<Split> splits, long totalCount) {
        if (splits.isEmpty()) {
            return;
        }
        int size = splits.size();
        long countPerSplit = totalCount / size;
        for (int i = 0; i < size - 1; i++) {
            ((IcebergSplit) splits.get(i)).setTableLevelRowCount(countPerSplit);
        }
        ((IcebergSplit) splits.get(size - 1)).setTableLevelRowCount(countPerSplit + totalCount % size);
    }

    /**
     * The number of scanned partitions reported to EXPLAIN ({@code partition=N/M}), the
     * {@code sql_block_rule} {@code partition_num} guard and the batch-mode split estimate. A table whose
     * CURRENT spec is unpartitioned reports no partitions at all, so the partitions that files of an older
     * spec still carry must not start being counted — {@code partitionMapInfos} now collects them because
     * it doubles as the per-(spec, partition) identity-value cache for the read path.
     */
    private int scannedPartitionNum() {
        return isPartitionedTable ? partitionMapInfos.size() : 0;
    }

    @Override
    public int numApproximateSplits() {
        int partitions = scannedPartitionNum();
        return NUM_SPLITS_PER_PARTITION * partitions > 0 ? partitions : 1;
    }

    private Optional<NotSupportedException> checkNotSupportedException(Exception e) {
        if (e instanceof NullPointerException) {
            /*
        Caused by: java.lang.NullPointerException: Type cannot be null
            at org.apache.iceberg.relocated.com.google.common.base.Preconditions.checkNotNull
                (Preconditions.java:921) ~[iceberg-bundled-guava-1.4.3.jar:?]
            at org.apache.iceberg.types.Types$NestedField.<init>(Types.java:447) ~[iceberg-api-1.4.3.jar:?]
            at org.apache.iceberg.types.Types$NestedField.optional(Types.java:416) ~[iceberg-api-1.4.3.jar:?]
            at org.apache.iceberg.PartitionSpec.partitionType(PartitionSpec.java:132) ~[iceberg-api-1.4.3.jar:?]
            at org.apache.iceberg.DeleteFileIndex.lambda$new$0(DeleteFileIndex.java:97) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.relocated.com.google.common.collect.RegularImmutableMap.forEach
                (RegularImmutableMap.java:297) ~[iceberg-bundled-guava-1.4.3.jar:?]
            at org.apache.iceberg.DeleteFileIndex.<init>(DeleteFileIndex.java:97) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.DeleteFileIndex.<init>(DeleteFileIndex.java:71) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.DeleteFileIndex$Builder.build(DeleteFileIndex.java:578) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.ManifestGroup.plan(ManifestGroup.java:183) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.ManifestGroup.planFiles(ManifestGroup.java:170) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.DataTableScan.doPlanFiles(DataTableScan.java:89) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.iceberg.SnapshotScan.planFiles(SnapshotScan.java:139) ~[iceberg-core-1.4.3.jar:?]
            at org.apache.doris.datasource.iceberg.source.IcebergScanNode.doGetSplits
                (IcebergScanNode.java:209) ~[doris-fe.jar:1.2-SNAPSHOT]
        EXAMPLE:
             CREATE TABLE iceberg_tb(col1 INT,col2 STRING) USING ICEBERG PARTITIONED BY (bucket(10,col2));
             INSERT INTO iceberg_tb VALUES( ... );
             ALTER TABLE iceberg_tb DROP PARTITION FIELD bucket(10,col2);
             ALTER TABLE iceberg_tb DROP COLUMNS col2;
        Link: https://github.com/apache/iceberg/pull/10755
            */
            LOG.warn("Unable to plan for iceberg table {}", this.desc.getTable().getName(), e);
            return Optional.of(
                    new NotSupportedException("Unable to plan for this table. "
                            + "Maybe read Iceberg table with dropped old partition column. Cause: "
                            + Util.getRootCauseMessage(e)));
        }
        return Optional.empty();
    }
}
