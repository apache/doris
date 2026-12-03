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

package org.apache.doris.cloud.datasource;

import org.apache.doris.analysis.DataSortInfo;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ColumnToProtobuf;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.IndexToPbConvertor;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.MetaIdGenerator.IdGeneratorBuffer;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.RowTtlConfig;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletBinlogConfig;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.catalog.CloudReplica;
import org.apache.doris.cloud.catalog.CloudTablet;
import org.apache.doris.cloud.persist.UpdateCloudReplicaInfo;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.proto.Cloud.CopyJobPB;
import org.apache.doris.cloud.proto.Cloud.FinishCopyRequest.Action;
import org.apache.doris.cloud.proto.Cloud.MetaServiceCode;
import org.apache.doris.cloud.proto.Cloud.ObjectFilePB;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.util.ColumnsUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.filesystem.spi.RemoteObject;
import org.apache.doris.proto.OlapCommon;
import org.apache.doris.proto.OlapFile;
import org.apache.doris.proto.OlapFile.EncryptionAlgorithmPB;
import org.apache.doris.proto.Types;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TCompressionType;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TSortType;
import org.apache.doris.thrift.TStorageFormat;
import org.apache.doris.thrift.TTabletType;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import doris.segment_v2.SegmentV2;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

public class CloudInternalCatalog extends InternalCatalog {
    private static final Logger LOG = LogManager.getLogger(CloudInternalCatalog.class);

    public CloudInternalCatalog() {
        super();
    }

    @Override
    protected void setTableStreamProperties(BaseTableStream stream, Map<String, String> properties)
            throws AnalysisException {
        if (stream instanceof OlapTableStream) {
            ((OlapTableStream) stream).setPropertiesWithoutOffsetInitialization(properties);
            return;
        }
        super.setTableStreamProperties(stream, properties);
    }

    @Override
    protected void beforeCreateTableStream(Database streamDb, BaseTableStream stream, TableIf baseTable,
            List<Long> basePartitionIds)
            throws DdlException {
        if (!(stream instanceof OlapTableStream) || !(baseTable instanceof OlapTable)) {
            throw new DdlException("Cloud Table Stream requires an OLAP base table");
        }
        OlapTableStream olapStream = (OlapTableStream) stream;
        OlapTable olapBaseTable = (OlapTable) baseTable;
        Map<Long, PartitionStreamState> initialRowCounts = Maps.newHashMap();
        olapBaseTable.readLock();
        try {
            for (Long id : basePartitionIds) {
                if (olapBaseTable.getPartition(id) != null) {
                    initialRowCounts.put(id, PartitionStreamState.initial().withRowCounts(olapBaseTable, id));
                }
            }
        } finally {
            olapBaseTable.readUnlock();
        }
        List<Cloud.TableStreamOffsetPB> initialOffsets = captureTableStreamInitialOffsets(
                olapStream, olapBaseTable, basePartitionIds);
        initialOffsets = initialOffsets.stream().map(offset -> {
            PartitionStreamState sample = initialRowCounts.get(offset.getPartitionId());
            if (sample == null) {
                return offset;
            }
            return offset.toBuilder()
                    .setBaseRowCount(sample.getBaseRowCount())
                    .setChangelogRowCount(sample.getChangelogRowCount()).build();
        }).collect(Collectors.toList());
        Set<Long> basePartitionIdSet = new HashSet<>(basePartitionIds);
        Set<Long> offsetPartitionIds = initialOffsets.stream()
                .map(Cloud.TableStreamOffsetPB::getPartitionId)
                .collect(Collectors.toSet());
        if (initialOffsets.size() != offsetPartitionIds.size()
                || !basePartitionIdSet.equals(offsetPartitionIds)) {
            throw new DdlException("Cloud Table Stream initial offsets do not match base table partitions");
        }

        long baseDbId = olapStream.getBaseTableInfo().getDbId();
        prepareTableStream(baseDbId, olapBaseTable.getId(), streamDb.getId(), olapStream.getId());
        int batchSize = Config.cloud_table_stream_create_partition_batch_size;
        if (batchSize <= 0) {
            throw new DdlException("cloud_table_stream_create_partition_batch_size must be positive");
        }
        for (int start = 0; start < initialOffsets.size(); start += batchSize) {
            int end = Math.min(start + batchSize, initialOffsets.size());
            commitTableStreamPartitions(baseDbId, olapBaseTable.getId(), streamDb.getId(),
                    olapStream.getId(), initialOffsets.subList(start, end));
        }
    }

    @Override
    protected void afterCreateTableStream(Database streamDb, BaseTableStream stream, TableIf baseTable)
            throws DdlException {
        OlapTableStream olapStream = (OlapTableStream) stream;
        OlapTable olapBaseTable = (OlapTable) baseTable;
        long baseDbId = olapStream.getBaseTableInfo().getDbId();
        commitTableStream(baseDbId, olapBaseTable.getId(), streamDb.getId(), olapStream.getId());
    }

    /** Captures authoritative versions and commit TSOs for the recorded base partitions. */
    protected List<Cloud.TableStreamOffsetPB> captureTableStreamInitialOffsets(
            OlapTableStream stream, OlapTable baseTable, List<Long> basePartitionIds) throws DdlException {
        List<Cloud.TableStreamOffsetPB> offsets = new ArrayList<>(basePartitionIds.size());
        if (basePartitionIds.isEmpty()) {
            return offsets;
        }

        long baseDbId = stream.getBaseTableInfo().getDbId();
        Cloud.GetVersionRequest.Builder request = Cloud.GetVersionRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(-1)
                .setTableId(-1)
                .setPartitionId(-1)
                .setBatchMode(true)
                .setWaitForPendingTxn(true);
        for (long partitionId : basePartitionIds) {
            request.addDbIds(baseDbId)
                    .addTableIds(baseTable.getId())
                    .addPartitionIds(partitionId);
        }

        Cloud.GetVersionResponse response;
        try {
            response = VersionHelper.getVersionFromMeta(request.build());
        } catch (RpcException e) {
            throw new DdlException("Failed to capture Cloud Table Stream initial offsets", e);
        }
        if (response.getStatus().getCode() != MetaServiceCode.OK) {
            throw new DdlException("Failed to capture Cloud Table Stream initial offsets: "
                    + response.getStatus());
        }
        if (response.getVersionsCount() != basePartitionIds.size()
                || response.getCommitTsosCount() != basePartitionIds.size()) {
            throw new DdlException(
                    "Cloud Table Stream version response size does not match requested partitions");
        }

        for (int i = 0; i < basePartitionIds.size(); i++) {
            long partitionId = basePartitionIds.get(i);
            long version = response.getVersions(i);
            long commitTso = response.getCommitTsos(i);
            boolean emptyPartition = version == Partition.PARTITION_INIT_VERSION;
            if ((emptyPartition && commitTso != -1)
                    || (!emptyPartition
                    && (version <= Partition.PARTITION_INIT_VERSION || commitTso <= 0))) {
                throw new DdlException("Invalid version or commit TSO for base partition " + partitionId
                        + ": version=" + version + ", commit_tso=" + commitTso);
            }

            Cloud.TableStreamOffsetStatePB state = stream.isShowInitialRows() && !emptyPartition
                    ? Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING
                    : Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED;
            offsets.add(Cloud.TableStreamOffsetPB.newBuilder()
                    .setPartitionId(partitionId)
                    .setState(state)
                    .setOffsetTso(commitTso)
                    .build());
        }
        return offsets;
    }

    private void prepareTableStream(long baseDbId, long baseTableId, long streamDbId, long streamId)
            throws DdlException {
        Cloud.IndexRequest request = Cloud.IndexRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(baseDbId)
                .setTableId(baseTableId)
                .setStreamDbId(streamDbId)
                .addIndexIds(streamId)
                .setObjectType(Cloud.IndexObjectTypePB.TABLE_STREAM)
                .setExpiration(0)
                .build();
        executeMetaServiceRpc("prepare Cloud Table Stream",
                () -> MetaServiceProxy.getInstance().prepareIndex(request), Cloud.IndexResponse::getStatus);
    }

    private void commitTableStreamPartitions(long baseDbId, long baseTableId, long streamDbId,
            long streamId, List<Cloud.TableStreamOffsetPB> offsets) throws DdlException {
        Cloud.PartitionRequest request = Cloud.PartitionRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(baseDbId)
                .setTableId(baseTableId)
                .setStreamDbId(streamDbId)
                .addIndexIds(streamId)
                .setObjectType(Cloud.IndexObjectTypePB.TABLE_STREAM)
                .addAllPartitionIds(offsets.stream()
                        .map(Cloud.TableStreamOffsetPB::getPartitionId)
                        .collect(Collectors.toList()))
                .addAllTableStreamOffsets(offsets)
                .build();
        executeMetaServiceRpc("commit Cloud Table Stream partitions",
                () -> MetaServiceProxy.getInstance().commitPartition(request), Cloud.PartitionResponse::getStatus);
    }

    private void commitTableStream(long baseDbId, long baseTableId, long streamDbId, long streamId)
            throws DdlException {
        Cloud.IndexRequest request = Cloud.IndexRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(baseDbId)
                .setTableId(baseTableId)
                .setStreamDbId(streamDbId)
                .addIndexIds(streamId)
                .setObjectType(Cloud.IndexObjectTypePB.TABLE_STREAM)
                .build();
        executeMetaServiceRpc("commit Cloud Table Stream",
                () -> MetaServiceProxy.getInstance().commitIndex(request), Cloud.IndexResponse::getStatus);
    }

    @FunctionalInterface
    private interface MetaServiceRpc<T> {
        T call() throws RpcException;
    }

    private <T> T executeMetaServiceRpc(String operation, MetaServiceRpc<T> rpc,
            Function<T, Cloud.MetaServiceResponseStatus> getStatus) throws DdlException {
        T response = null;
        for (int attempt = 1; attempt <= Config.metaServiceRpcRetryTimes(); attempt++) {
            try {
                response = rpc.call();
                if (getStatus.apply(response).getCode() != Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("{} RPC failed, attempt={}", operation, attempt, e);
                if (attempt == Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage(), e);
                }
            }
            sleepSeveralMs();
        }
        if (response == null) {
            throw new DdlException(operation + " returned no response");
        }
        Cloud.MetaServiceResponseStatus status = getStatus.apply(response);
        if (status.getCode() != Cloud.MetaServiceCode.OK) {
            throw new DdlException(operation + " failed: " + status.getMsg());
        }
        return response;
    }

    // BEGIN CREATE TABLE
    @Override
    protected Partition createPartitionWithIndices(long dbId, OlapTable tbl, long partitionId,
                                                   String partitionName, Map<Long, MaterializedIndexMeta> indexIdToMeta,
                                                   DistributionInfo distributionInfo, DataProperty dataProperty,
                                                   ReplicaAllocation replicaAlloc,
                                                   Long versionInfo, Set<String> bfColumns, Set<Long> tabletIdSet,
                                                   boolean isInMemory,
                                                   TTabletType tabletType,
                                                   String storagePolicy,
                                                   IdGeneratorBuffer idGeneratorBuffer,
                                                   TabletBinlogConfig binlogConfig,
                                                   boolean isStorageMediumSpecified)
            throws DdlException {
        // create base index first.
        Preconditions.checkArgument(tbl.getBaseIndexId() != -1);

        if (((CloudEnv) Env.getCurrentEnv()).getEnableStorageVault()) {
            Preconditions.checkArgument(!Strings.isNullOrEmpty(tbl.getStorageVaultId()),
                    "Storage vault id is null or empty");
        }

        MaterializedIndex baseIndex = new MaterializedIndex(tbl.getBaseIndexId(), IndexState.NORMAL);
        TInvertedIndexFileStorageFormat partitionInvertedIndexFileStorageFormat =
                tbl.getPartitionInvertedIndexFileStorageFormat();

        LOG.info("begin create cloud partition");
        // create partition with base index
        Partition partition = new CloudPartition(partitionId, partitionName, baseIndex,
                distributionInfo, dbId, tbl.getId());

        // add to index map
        // Use LinkedHashMap so the base index is processed before the changelog companion index.
        Map<Long, MaterializedIndex> indexMap = Maps.newLinkedHashMap();
        indexMap.put(tbl.getBaseIndexId(), baseIndex);

        // create rollup index if has
        for (long indexId : indexIdToMeta.keySet()) {
            if (indexId == tbl.getBaseIndexId()) {
                continue;
            }

            MaterializedIndex rollup = new MaterializedIndex(indexId, IndexState.NORMAL);
            rollup.setIsChangelog(indexIdToMeta.get(indexId).isChangelogIndex());
            indexMap.put(indexId, rollup);
        }

        long version = partition.getVisibleVersion();

        // short totalReplicaNum = replicaAlloc.getTotalReplicaNum();
        for (Map.Entry<Long, MaterializedIndex> entry : indexMap.entrySet()) {
            long indexId = entry.getKey();
            MaterializedIndex index = entry.getValue();
            MaterializedIndexMeta indexMeta = indexIdToMeta.get(indexId);
            boolean isChangelogIndex = indexMeta.isChangelogIndex();

            // create tablets
            int schemaHash = indexMeta.getSchemaHash();
            TabletMeta tabletMeta = new TabletMeta(dbId, tbl.getId(), partitionId,
                    indexId, schemaHash, dataProperty.getStorageMedium(), isChangelogIndex);
            if (isChangelogIndex) {
                createCloudChangelogTablets(index, baseIndex, version, tabletMeta, tabletIdSet);
            } else {
                createCloudTablets(index, ReplicaState.NORMAL, distributionInfo, version, replicaAlloc,
                        tabletMeta, tabletIdSet);
            }

            short shortKeyColumnCount = indexMeta.getShortKeyColumnCount();
            // TStorageType storageType = indexMeta.getStorageType();
            List<Column> columns = indexMeta.getSchema();
            KeysType keysType = indexMeta.getKeysType();
            boolean enableUniqueKeyMergeOnWrite = !isChangelogIndex && tbl.getEnableUniqueKeyMergeOnWrite();

            List<Index> indexes;
            if (index.getId() == tbl.getBaseIndexId()) {
                indexes = tbl.getIndexes();
            } else {
                indexes = Lists.newArrayList();
            }
            OlapFile.TabletRolePB tabletRole = isChangelogIndex
                    ? OlapFile.TabletRolePB.TABLET_ROLE_CHANGELOG : OlapFile.TabletRolePB.TABLET_ROLE_DATA;
            List<Integer> clusterKeyUids = null;
            if (indexId == tbl.getBaseIndexId()) {
                // only base and shadow index need cluster key unique column ids
                clusterKeyUids = OlapTable.getClusterKeyUids(columns);
            }
            Cloud.CreateTabletsRequest.Builder requestBuilder = Cloud.CreateTabletsRequest.newBuilder();
            requestBuilder.setRequestIp(FrontendOptions.getLocalHostAddressCached());
            List<String> rowStoreColumns =
                    tbl.getTableProperty().getCopiedRowStoreColumns();
            for (Tablet tablet : index.getTablets()) {
                OlapFile.TabletMetaCloudPB.Builder builder = createTabletMetaBuilder(tbl.getId(), indexId,
                        partitionId, tablet, tabletType, schemaHash, keysType, shortKeyColumnCount,
                        bfColumns, tbl.getBfFpp(), indexes, columns, tbl.getDataSortInfo(),
                        tbl.getCompressionType(), tbl.getStorageFormat(), storagePolicy, isInMemory, false,
                        tbl.getName(), tbl.getTTLSeconds(),
                        tbl.getRowTtlConfig(), tbl.getRowTtlTimeZoneOffsetSeconds(),
                        enableUniqueKeyMergeOnWrite, tbl.storeRowColumn(), indexMeta.getSchemaVersion(),
                        binlogConfig, tbl.getCompactionPolicy(), tbl.getTimeSeriesCompactionGoalSizeMbytes(),
                        tbl.getTimeSeriesCompactionFileCountThreshold(),
                        tbl.getTimeSeriesCompactionTimeThresholdSeconds(),
                        tbl.getTimeSeriesCompactionEmptyRowsetsThreshold(),
                        tbl.getTimeSeriesCompactionLevelThreshold(),
                        tbl.disableAutoCompaction(),
                        tbl.getRowStoreColumnsUniqueIds(rowStoreColumns),
                        indexId == tbl.getBaseIndexId() ? partitionInvertedIndexFileStorageFormat : null,
                        tbl.rowStorePageSize(),
                        tbl.variantEnableFlattenNested(), tbl.getVariantEscapeDotsInKeys(), clusterKeyUids,
                        tbl.storagePageSize(), tbl.getTDEAlgorithmPB(),
                        tbl.storageDictPageSize(), true,
                        tbl.getColumnSeqMapping(),
                        tbl.getVerticalCompactionNumColumnsPerGroup(), tabletRole);
                requestBuilder.addTabletMetas(builder);
            }
            requestBuilder.setDbId(dbId);
            LOG.info("create tablets dbId: {} tableId: {} tableName: {} partitionId: {} partitionName: {} "
                    + "indexId: {} vaultId: {}",
                    dbId, tbl.getId(), tbl.getName(), partitionId, partitionName, indexId, tbl.getStorageVaultId());
            sendCreateTabletsRpc(requestBuilder);
            if (index.getId() != tbl.getBaseIndexId()) {
                // add rollup index to partition
                partition.createRollupIndex(index);
            }
        }

        LOG.info("succeed in creating partition[{}-{}], table : [{}-{}], vault {}", partitionId, partitionName,
                tbl.getId(), tbl.getName(), tbl.getStorageVaultName());

        return partition;
    }

    public OlapFile.TabletMetaCloudPB.Builder createTabletMetaBuilder(long tableId, long indexId,
            long partitionId, Tablet tablet, TTabletType tabletType, int schemaHash, KeysType keysType,
            short shortKeyColumnCount, Set<String> bfColumns, double bfFpp, List<Index> indexes,
            List<Column> schemaColumns, DataSortInfo dataSortInfo, TCompressionType compressionType,
            TStorageFormat storageFormat, String storagePolicy, boolean isInMemory, boolean isShadow,
            String tableName, long ttlSeconds, RowTtlConfig rowTtlConfig,
            int rowTtlTimeZoneOffsetSeconds,
            boolean enableUniqueKeyMergeOnWrite,
            boolean storeRowColumn, int schemaVersion, TabletBinlogConfig binlogConfig, String compactionPolicy,
            Long timeSeriesCompactionGoalSizeMbytes, Long timeSeriesCompactionFileCountThreshold,
            Long timeSeriesCompactionTimeThresholdSeconds, Long timeSeriesCompactionEmptyRowsetsThreshold,
            Long timeSeriesCompactionLevelThreshold, boolean disableAutoCompaction,
            List<Integer> rowStoreColumnUniqueIds,
            TInvertedIndexFileStorageFormat invertedIndexFileStorageFormat, long pageSize,
            boolean variantEnableFlattenNested, boolean variantEscapeDotsInKeys, List<Integer> clusterKeyUids,
            long storagePageSize, EncryptionAlgorithmPB encryptionAlgorithm, long storageDictPageSize,
            boolean createInitialRowset, Map<String, List<String>> columnSeqMapping,
            int verticalCompactionNumColumnsPerGroup, OlapFile.TabletRolePB tabletRole) throws DdlException {
        OlapFile.TabletMetaCloudPB.Builder builder = OlapFile.TabletMetaCloudPB.newBuilder();
        builder.setTableId(tableId);
        builder.setIndexId(indexId);
        builder.setPartitionId(partitionId);
        builder.setTabletId(tablet.getId());
        builder.setSchemaHash(schemaHash);
        builder.setTableName(tableName);
        builder.setCreationTime(System.currentTimeMillis() / 1000);
        builder.setCumulativeLayerPoint(-1);
        builder.setTabletState(isShadow ? OlapFile.TabletStatePB.PB_NOTREADY : OlapFile.TabletStatePB.PB_RUNNING);
        builder.setIsInMemory(isInMemory);
        builder.setTtlSeconds(ttlSeconds);
        builder.setSchemaVersion(schemaVersion);
        builder.setTabletRole(tabletRole);
        if (binlogConfig != null) {
            builder.setBinlogConfig(binlogConfig.toProtobuf());
        }

        UUID uuid = UUID.randomUUID();
        Types.PUniqueId tabletUid = Types.PUniqueId.newBuilder()
                .setHi(uuid.getMostSignificantBits())
                .setLo(uuid.getLeastSignificantBits())
                .build();
        builder.setTabletUid(tabletUid);

        builder.setPreferredRowsetType(OlapFile.RowsetTypePB.BETA_ROWSET);
        builder.setTabletType(tabletType == TTabletType.TABLET_TYPE_DISK
                ? OlapFile.TabletTypePB.TABLET_TYPE_DISK : OlapFile.TabletTypePB.TABLET_TYPE_MEMORY);

        builder.setReplicaId(tablet.getReplicas().get(0).getId());
        builder.setEnableUniqueKeyMergeOnWrite(enableUniqueKeyMergeOnWrite);

        builder.setCompactionPolicy(tabletRole == OlapFile.TabletRolePB.TABLET_ROLE_CHANGELOG
                ? PropertyAnalyzer.CHANGELOG_COMPACTION_POLICY : compactionPolicy);
        builder.setTimeSeriesCompactionGoalSizeMbytes(timeSeriesCompactionGoalSizeMbytes);
        builder.setTimeSeriesCompactionFileCountThreshold(timeSeriesCompactionFileCountThreshold);
        builder.setTimeSeriesCompactionTimeThresholdSeconds(timeSeriesCompactionTimeThresholdSeconds);
        builder.setTimeSeriesCompactionEmptyRowsetsThreshold(timeSeriesCompactionEmptyRowsetsThreshold);
        builder.setTimeSeriesCompactionLevelThreshold(timeSeriesCompactionLevelThreshold);
        builder.setVerticalCompactionNumColumnsPerGroup(verticalCompactionNumColumnsPerGroup);

        OlapFile.TabletSchemaCloudPB.Builder schemaBuilder = OlapFile.TabletSchemaCloudPB.newBuilder();
        schemaBuilder.setSchemaVersion(schemaVersion);

        if (keysType == KeysType.DUP_KEYS) {
            schemaBuilder.setKeysType(OlapFile.KeysType.DUP_KEYS);
        } else if (keysType == KeysType.UNIQUE_KEYS) {
            schemaBuilder.setKeysType(OlapFile.KeysType.UNIQUE_KEYS);
        } else if (keysType == KeysType.AGG_KEYS) {
            schemaBuilder.setKeysType(OlapFile.KeysType.AGG_KEYS);
        } else {
            throw new DdlException("invalid key types");
        }
        schemaBuilder.setNumShortKeyColumns(shortKeyColumnCount);
        schemaBuilder.setNumRowsPerRowBlock(1024);
        schemaBuilder.setCompressKind(OlapCommon.CompressKind.COMPRESS_LZ4);
        if (bfColumns != null && !bfColumns.isEmpty()) {
            schemaBuilder.setBfFpp(bfFpp);
        }

        int deleteSign = -1;
        int sequenceCol = -1;
        int commitTsoCol = -1;
        int rowLsnCol = -1;
        for (int i = 0; i < schemaColumns.size(); i++) {
            Column column = schemaColumns.get(i);
            if (column.isDeleteSignColumn()) {
                deleteSign = i;
            }
            if (column.isSequenceColumn()) {
                sequenceCol = i;
            }
            if (column.isCommitTsoColumn()) {
                commitTsoCol = i;
            }
            if (column.isRowLsnColumn()) {
                rowLsnCol = i;
            }
        }
        schemaBuilder.setDeleteSignIdx(deleteSign);
        schemaBuilder.setSequenceColIdx(sequenceCol);
        schemaBuilder.setCommitTsoColIdx(commitTsoCol);
        schemaBuilder.setRowLsnColIdx(rowLsnCol);
        schemaBuilder.setStoreRowColumn(storeRowColumn);
        if (rowTtlConfig.getDurationUs() >= 0 && schemaColumns.stream().anyMatch(Column::isTtlColumn)) {
            builder.setRowTtlConfig(rowTtlConfig.toPb());
        }
        setRowTtlSchemaFields(schemaBuilder, schemaColumns, rowTtlConfig.getDurationUs(),
                rowTtlTimeZoneOffsetSeconds);

        if (dataSortInfo.getSortType() == TSortType.LEXICAL) {
            schemaBuilder.setSortType(OlapFile.SortType.LEXICAL);
        } else if (dataSortInfo.getSortType() == TSortType.ZORDER) {
            schemaBuilder.setSortType(OlapFile.SortType.ZORDER);
        } else {
            LOG.warn("invalid sort types:{}", dataSortInfo.getSortType());
            throw new DdlException("invalid sort types");
        }

        switch (compressionType) {
            case NO_COMPRESSION:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.NO_COMPRESSION);
                break;
            case SNAPPY:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.SNAPPY);
                break;
            case LZ4:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.LZ4);
                break;
            case LZ4F:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.LZ4F);
                break;
            case LZ4HC:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.LZ4HC);
                break;
            case ZLIB:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.ZLIB);
                break;
            case ZSTD:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.ZSTD);
                break;
            default:
                schemaBuilder.setCompressionType(SegmentV2.CompressionTypePB.LZ4F);
                break;
        }

        // Persist the storage format directly on the schema so the BE doesn't have to
        // derive it from the three legacy flags below on the way back from MS. The flags
        // are still written for backward-compat with BEs that predate the storage_format
        // schema field; both representations agree on every V3 tablet.
        switch (storageFormat) {
            case V3:
                schemaBuilder.setStorageFormat(OlapFile.TabletStorageFormatPB.TABLET_STORAGE_FORMAT_V3);
                schemaBuilder.setIsExternalSegmentColumnMetaUsed(true);
                schemaBuilder.setIntegerTypeDefaultUsePlainEncoding(true);
                schemaBuilder.setBinaryPlainEncodingDefaultImpl(
                        OlapFile.BinaryPlainEncodingTypePB.BINARY_PLAIN_ENCODING_V2);
                break;
            default:
                schemaBuilder.setStorageFormat(OlapFile.TabletStorageFormatPB.TABLET_STORAGE_FORMAT_V2);
                break;
        }

        schemaBuilder.setSortColNum(dataSortInfo.getColNum());
        for (int i = 0; i < schemaColumns.size(); i++) {
            Column column = schemaColumns.get(i);
            schemaBuilder.addColumn(ColumnToProtobuf.toPb(column, bfColumns, indexes));
        }

        Map<Integer, Column> columnMap = Maps.newHashMap();
        for (Column column : schemaColumns) {
            columnMap.put(column.getUniqueId(), column);
        }
        if (indexes != null) {
            for (Index index : indexes) {
                schemaBuilder.addIndex(
                        IndexToPbConvertor.toPb(index, columnMap, index.getColumnUniqueIds(schemaColumns)));
            }
        }

        if (rowStoreColumnUniqueIds != null) {
            schemaBuilder.addAllRowStoreColumnUniqueIds(rowStoreColumnUniqueIds);
        }
        schemaBuilder.setDisableAutoCompaction(disableAutoCompaction);

        if (invertedIndexFileStorageFormat != null) {
            if (invertedIndexFileStorageFormat == TInvertedIndexFileStorageFormat.V1) {
                schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.V1);
            } else if (invertedIndexFileStorageFormat == TInvertedIndexFileStorageFormat.V2) {
                schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.V2);
            } else if (invertedIndexFileStorageFormat == TInvertedIndexFileStorageFormat.V3) {
                schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.V3);
            } else if (invertedIndexFileStorageFormat == TInvertedIndexFileStorageFormat.SNII) {
                schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.SNII);
            } else if (invertedIndexFileStorageFormat == TInvertedIndexFileStorageFormat.DEFAULT) {
                if (Config.inverted_index_storage_format.equalsIgnoreCase("V1")) {
                    schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.V1);
                } else if (Config.inverted_index_storage_format.equalsIgnoreCase("V2")) {
                    schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.V2);
                } else if (Config.inverted_index_storage_format.equalsIgnoreCase("SNII")) {
                    schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.SNII);
                } else {
                    schemaBuilder.setInvertedIndexStorageFormat(OlapFile.InvertedIndexStorageFormatPB.V3);
                }
            } else {
                throw new DdlException("invalid inverted index storage format");
            }
        }
        schemaBuilder.setRowStorePageSize(pageSize);
        schemaBuilder.setStoragePageSize(storagePageSize);
        schemaBuilder.setStorageDictPageSize(storageDictPageSize);
        schemaBuilder.setEnableVariantFlattenNested(variantEnableFlattenNested);
        schemaBuilder.setVariantEscapeDotsInKeys(variantEscapeDotsInKeys);
        if (!CollectionUtils.isEmpty(clusterKeyUids)) {
            schemaBuilder.addAllClusterKeyUids(clusterKeyUids);
        }
        OlapFile.ColumnGroupsPB.Builder columnGroupsBuilder = OlapFile.ColumnGroupsPB.newBuilder();
        if (columnSeqMapping != null && !columnSeqMapping.isEmpty()) {
            ColumnsUtil columnsUtil = new ColumnsUtil(schemaColumns);
            for (Map.Entry<String, List<String>> entry : columnSeqMapping.entrySet()) {
                int sequenceColumnId = columnsUtil.getColumnUniqueId(entry.getKey());
                List<Integer> columnId = columnsUtil.getColumnUniqueId(entry.getValue());
                OlapFile.ColumnGroupPB.Builder cgBuilder = columnGroupsBuilder.addCgBuilder();
                cgBuilder.setSequenceColumn(sequenceColumnId);
                cgBuilder.addAllColumnsInGroup(columnId);
            }
        }
        schemaBuilder.setSeqMap(columnGroupsBuilder.build());

        OlapFile.TabletSchemaCloudPB schema = schemaBuilder.build();
        builder.setSchema(schema);
        // schema KV is shared by (index_id, schema_version). Persist the physical tablet format
        // separately only after partition-level format rollout is enabled.
        if (Config.enable_partition_inverted_index_storage_format_rollout
                && schema.hasInvertedIndexStorageFormat()) {
            builder.setInvertedIndexStorageFormat(schema.getInvertedIndexStorageFormat());
        }
        if (createInitialRowset) {
            // rowset
            OlapFile.RowsetMetaCloudPB.Builder rowsetBuilder = createInitialRowset(tablet, partitionId,
                    schemaHash, schema);
            builder.addRsMetas(rowsetBuilder);
            builder.setEncryptionAlgorithm(encryptionAlgorithm);
        }
        return builder;
    }

    static void setRowTtlSchemaFields(OlapFile.TabletSchemaCloudPB.Builder schemaBuilder,
            List<Column> schemaColumns, long rowTtlDurationMicros,
            int rowTtlTimeZoneOffsetSeconds) {
        int ttlCol = -1;
        for (int i = 0; i < schemaColumns.size(); i++) {
            if (schemaColumns.get(i).isTtlColumn()) {
                Preconditions.checkState(ttlCol == -1, "multiple row TTL columns");
                ttlCol = i;
            }
        }
        if (ttlCol < 0) {
            return;
        }
        schemaBuilder.setTtlColIdx(ttlCol);
        schemaBuilder.setRowTtlDurationUs(rowTtlDurationMicros);
        schemaBuilder.setRowTtlTimeZoneOffsetSeconds(rowTtlTimeZoneOffsetSeconds);
    }

    private OlapFile.RowsetMetaCloudPB.Builder createInitialRowset(Tablet tablet, long partitionId,
            int schemaHash, OlapFile.TabletSchemaCloudPB schema) {
        OlapFile.RowsetMetaCloudPB.Builder rowsetBuilder = OlapFile.RowsetMetaCloudPB.newBuilder();
        rowsetBuilder.setRowsetId(0);
        rowsetBuilder.setPartitionId(partitionId);
        rowsetBuilder.setTabletId(tablet.getId());
        rowsetBuilder.setTabletSchemaHash(schemaHash);
        rowsetBuilder.setRowsetType(OlapFile.RowsetTypePB.BETA_ROWSET);
        rowsetBuilder.setRowsetState(OlapFile.RowsetStatePB.VISIBLE);
        rowsetBuilder.setStartVersion(0);
        rowsetBuilder.setEndVersion(1);
        rowsetBuilder.setNumRows(0);
        rowsetBuilder.setTotalDiskSize(0);
        rowsetBuilder.setDataDiskSize(0);
        rowsetBuilder.setIndexDiskSize(0);
        rowsetBuilder.setSegmentsOverlapPb(OlapFile.SegmentsOverlapPB.NONOVERLAPPING);
        rowsetBuilder.setNumSegments(0);
        rowsetBuilder.setEmpty(true);

        UUID uuid = UUID.randomUUID();
        String rowsetIdV2Str = String.format("%016X", 2L << 56)
                + String.format("%016X", uuid.getMostSignificantBits())
                + String.format("%016X", uuid.getLeastSignificantBits());
        rowsetBuilder.setRowsetIdV2(rowsetIdV2Str);

        rowsetBuilder.setTabletSchema(schema);
        if (Config.enable_partition_inverted_index_storage_format_rollout
                && schema.hasInvertedIndexStorageFormat()) {
            rowsetBuilder.setInvertedIndexStorageFormat(schema.getInvertedIndexStorageFormat());
        }
        return rowsetBuilder;
    }

    private void createCloudTablets(MaterializedIndex index, ReplicaState replicaState,
            DistributionInfo distributionInfo, long version, ReplicaAllocation replicaAlloc,
            TabletMeta tabletMeta, Set<Long> tabletIdSet) throws DdlException {
        // Collect bucket tablets locally and bulk-publish to the MaterializedIndex's
        // tablets list in a single copy-on-write after the loop (see
        // InternalCatalog.createTablets for rationale).
        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        List<Tablet> bucketTablets = new ArrayList<>(distributionInfo.getBucketNum());
        for (int i = 0; i < distributionInfo.getBucketNum(); ++i) {
            Tablet tablet = EnvFactory.getInstance().createTablet(Env.getCurrentEnv().getNextId());

            invertedIndex.addTablet(tablet.getId(), tabletMeta);
            bucketTablets.add(tablet);
            tabletIdSet.add(tablet.getId());

            long replicaId = Env.getCurrentEnv().getNextId();
            Replica replica = new CloudReplica(replicaId, null, replicaState, version,
                    tabletMeta.getOldSchemaHash(), tabletMeta.getDbId(), tabletMeta.getTableId(),
                    tabletMeta.getPartitionId(), tabletMeta.getIndexId(), i);
            tablet.addReplica(replica);
        }
        index.appendTablets(bucketTablets);
    }

    private void createCloudChangelogTablets(MaterializedIndex changelogIndex, MaterializedIndex baseIndex,
            long version, TabletMeta tabletMeta, Set<Long> tabletIdSet) {
        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        List<Tablet> baseTablets = baseIndex.getTablets();
        List<Tablet> changelogTablets = new ArrayList<>(baseTablets.size());
        for (int i = 0; i < baseTablets.size(); ++i) {
            Tablet baseTablet = baseTablets.get(i);
            Tablet changelogTablet = EnvFactory.getInstance().createTablet(Env.getCurrentEnv().getNextId());
            baseTablet.setChangelogTabletId(changelogTablet.getId());
            changelogTablet.setChangelogBaseTabletId(baseTablet.getId());
            invertedIndex.addTablet(changelogTablet.getId(), tabletMeta);
            changelogTablets.add(changelogTablet);
            tabletIdSet.add(changelogTablet.getId());

            long replicaId = Env.getCurrentEnv().getNextId();
            Replica replica = new CloudReplica(replicaId, null, ReplicaState.NORMAL, version,
                    tabletMeta.getOldSchemaHash(), tabletMeta.getDbId(), tabletMeta.getTableId(),
                    tabletMeta.getPartitionId(), tabletMeta.getIndexId(), i);
            changelogTablet.addReplica(replica);
        }
        changelogIndex.appendTablets(changelogTablets);
    }

    @Override
    public void beforeCreatePartitions(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
                                          boolean isCreateTable)
            throws DdlException {
        if (partitionIds == null) {
            prepareMaterializedIndex(tableId, indexIds, 0);
        } else {
            preparePartition(dbId, tableId, partitionIds, indexIds, null);
        }
    }

    /**
     * Commit partition creation to MetaService.
     *
     * @param partitionIds  Partition IDs to commit
     * @param indexIds      Index IDs to commit
     * @param isCreateTable Whether this is part of table creation
     * @param isBatchCommit If true, use commitMaterializedIndex (commit_index RPC)
     *                      to batch commit all partitions
     *                      and indexes in one MetaService call for better
     *                      performance;
     *                      If false, use commitPartition (commit_partition RPC) to
     *                      commit partitions separately
     * @throws DdlException If commit to MetaService fails
     */
    @Override
    public void afterCreatePartitions(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
            boolean isCreateTable, boolean isBatchCommit, OlapTable olapTable)
            throws DdlException {
        boolean enableTso = olapTable != null && olapTable.enableTso();
        if (isBatchCommit) {
            long tableVersion = commitMaterializedIndexInternal(
                    dbId, tableId, indexIds, partitionIds, isCreateTable, enableTso, false);
            if (olapTable != null && isCreateTable && tableVersion > 0) {
                olapTable.setCachedTableVersion(tableVersion);
                ((CloudEnv) Env.getCurrentEnv()).getCloudFEVersionSynchronizer()
                        .pushVersionAsync(dbId, olapTable, tableVersion);
            }
        } else {
            long tableVersion = commitPartition(dbId, tableId, partitionIds, indexIds, enableTso);
            if (olapTable != null && tableVersion > 0) {
                olapTable.setCachedTableVersion(tableVersion);
                ((CloudEnv) Env.getCurrentEnv()).getCloudFEVersionSynchronizer()
                        .pushVersionAsync(dbId, olapTable, tableVersion);
            }
        }
        if (!Config.check_create_table_recycle_key_remained) {
            return;
        }
        checkCreatePartitions(dbId, tableId, partitionIds, indexIds, isBatchCommit);
    }

    private void checkCreatePartitions(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
            boolean isBatchCommit)
            throws DdlException {
        if (isBatchCommit) {
            checkMaterializedIndex(dbId, tableId, indexIds);
        } else {
            checkPartition(dbId, tableId, partitionIds);
        }
    }

    public void preparePartition(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
                                 List<Long> partitionVersions)
            throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip prepare partition in checking compatibility mode");
            return;
        }

        Cloud.PartitionRequest.Builder partitionRequestBuilder = Cloud.PartitionRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        partitionRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        partitionRequestBuilder.setTableId(tableId);
        partitionRequestBuilder.addAllPartitionIds(partitionIds);
        partitionRequestBuilder.addAllIndexIds(indexIds);
        partitionRequestBuilder.setExpiration(0);
        if (partitionVersions != null) {
            Preconditions.checkState(partitionIds.size() == partitionVersions.size());
            partitionRequestBuilder.addAllPartitionVersions(partitionVersions);
        }
        if (dbId > 0) {
            partitionRequestBuilder.setDbId(dbId);
        }
        final Cloud.PartitionRequest partitionRequest = partitionRequestBuilder.build();

        Cloud.PartitionResponse response = null;
        int tryTimes = 0;
        while (tryTimes++ < Config.metaServiceRpcRetryTimes()) {
            try {
                response = MetaServiceProxy.getInstance().preparePartition(partitionRequest);
                if (response.getStatus().getCode() != Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("tryTimes:{}, preparePartition RpcException", tryTimes, e);
                if (tryTimes + 1 >= Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage());
                }
            }
            sleepSeveralMs();
        }

        if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            LOG.warn("preparePartition response: {} ", response);
            throw new DdlException(response.getStatus().getMsg());
        }
    }

    /**
     * @return table version if returned by MetaService, otherwise return 0
     */
    public long commitPartition(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds)
            throws DdlException {
        return commitPartition(dbId, tableId, partitionIds, indexIds, false);
    }

    private long commitPartition(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
            boolean enableTso) throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip committing partitions in check compatibility mode");
            return 0;
        }

        Cloud.PartitionRequest.Builder partitionRequestBuilder = Cloud.PartitionRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        partitionRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        partitionRequestBuilder.addAllIndexIds(indexIds);
        partitionRequestBuilder.setDbId(dbId);
        partitionRequestBuilder.setTableId(tableId);
        partitionRequestBuilder.setEnableTso(enableTso);
        if (partitionIds != null) {
            partitionRequestBuilder.addAllPartitionIds(partitionIds);
        }
        final Cloud.PartitionRequest partitionRequest = partitionRequestBuilder.build();

        Cloud.PartitionResponse response = executeMetaServiceRpc("commit partitions",
                () -> MetaServiceProxy.getInstance().commitPartition(partitionRequest),
                Cloud.PartitionResponse::getStatus);
        if (response.hasTableVersion()) {
            return response.getTableVersion();
        }
        return 0;
    }

    // if `expiration` = 0, recycler will delete uncommitted indexes in `retention_seconds`
    public void prepareMaterializedIndex(Long tableId, List<Long> indexIds, long expiration) throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip prepare materialized index in checking compatibility mode");
            return;
        }

        Cloud.IndexRequest.Builder indexRequestBuilder = Cloud.IndexRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        indexRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        indexRequestBuilder.addAllIndexIds(indexIds);
        indexRequestBuilder.setTableId(tableId);
        indexRequestBuilder.setExpiration(expiration);
        final Cloud.IndexRequest indexRequest = indexRequestBuilder.build();

        executeMetaServiceRpc("prepare materialized index",
                () -> MetaServiceProxy.getInstance().prepareIndex(indexRequest),
                Cloud.IndexResponse::getStatus);
    }

    /**
     * @return table version if returned by MetaService, otherwise return 0
     */
    public long commitMaterializedIndex(long dbId, long tableId, List<Long> indexIds, List<Long> partitionIds,
            boolean isCreateTable)
            throws DdlException {
        return commitMaterializedIndexInternal(dbId, tableId, indexIds, partitionIds, isCreateTable, false, false);
    }

    public long commitMaterializedIndex(long dbId, long tableId, List<Long> indexIds, List<Long> partitionIds,
            boolean isCreateTable, boolean needUpdateTableVersion)
            throws DdlException {
        return commitMaterializedIndexInternal(dbId, tableId, indexIds, partitionIds, isCreateTable, false,
                needUpdateTableVersion);
    }

    private long commitMaterializedIndexInternal(long dbId, long tableId, List<Long> indexIds, List<Long> partitionIds,
            boolean isCreateTable, boolean enableTso, boolean needUpdateTableVersion) throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip committing materialized index in checking compatibility mode");
            return 0;
        }

        Cloud.IndexRequest.Builder indexRequestBuilder = Cloud.IndexRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        indexRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        indexRequestBuilder.addAllIndexIds(indexIds);
        indexRequestBuilder.setDbId(dbId);
        indexRequestBuilder.setTableId(tableId);
        indexRequestBuilder.setIsNewTable(isCreateTable);
        indexRequestBuilder.setEnableTso(enableTso);
        indexRequestBuilder.setNeedUpdateTableVersion(needUpdateTableVersion);
        if (partitionIds != null) {
            indexRequestBuilder.addAllPartitionIds(partitionIds);
        }
        LOG.debug("committing materialized index for tableId: {}, partitionIds: {}, indexIds: {}",
                tableId, partitionIds, indexIds);
        final Cloud.IndexRequest indexRequest = indexRequestBuilder.build();

        Cloud.IndexResponse response = executeMetaServiceRpc("commit materialized index",
                () -> MetaServiceProxy.getInstance().commitIndex(indexRequest),
                Cloud.IndexResponse::getStatus);
        if ((isCreateTable || needUpdateTableVersion) && response.hasTableVersion()) {
            return response.getTableVersion();
        }
        return 0;
    }

    /**
     * Advance table_version in MetaService for one or more tables in a single FDB transaction
     * (call before writing EditLog for pure-FE DDL operations).
     *
     * <p>Retries on KV_TXN_CONFLICT; returns false without failing the DDL if an older MetaService
     * returns UNIMPLEMENTED during rolling upgrade.
     *
     * @return true if MetaService advanced the table version, false if skipped or UNIMPLEMENTED
     */
    public boolean updateCloudTableVersion(long dbId, OlapTable... tables) throws DdlException {
        if (tables == null || tables.length == 0 || Config.enable_check_compatibility_mode
                || FeConstants.runningUnitTest) {
            return false;
        }

        List<OlapTable> validTables = new ArrayList<>(tables.length);
        Cloud.UpdateTableVersionRequest.Builder requestBuilder = Cloud.UpdateTableVersionRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setDbId(dbId)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        for (OlapTable table : tables) {
            if (table != null) {
                validTables.add(table);
                requestBuilder.addTableIds(table.getId());
            }
        }
        if (validTables.isEmpty()) {
            return false;
        }
        final Cloud.UpdateTableVersionRequest request = requestBuilder.build();

        Cloud.UpdateTableVersionResponse response = null;
        for (int attempt = 1; attempt <= Config.metaServiceRpcRetryTimes(); attempt++) {
            try {
                response = MetaServiceProxy.getInstance().updateTableVersion(request);
                if (response.getStatus().getCode() != Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                if (e.getCause() instanceof StatusRuntimeException
                        && ((StatusRuntimeException) e.getCause()).getStatus().getCode() == Status.Code.UNIMPLEMENTED) {
                    LOG.warn("MetaService does not support update_table_version yet (rolling upgrade), "
                            + "skip updating table version for dbId={}, tableIds={}",
                            dbId, request.getTableIdsList());
                    return false;
                }
                LOG.warn("update table version RPC failed, attempt={}, dbId={}, tableIds={}",
                        attempt, dbId, request.getTableIdsList(), e);
                if (attempt == Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException("update table version failed: " + e.getMessage(), e);
                }
            }
            sleepSeveralMs();
        }

        if (response == null) {
            throw new DdlException("update table version returned no response");
        }
        Cloud.MetaServiceResponseStatus status = response.getStatus();
        if (status.getCode() != Cloud.MetaServiceCode.OK) {
            throw new DdlException("update table version failed: " + status.getMsg());
        }
        int versionCount = Math.min(validTables.size(), response.getTableVersionsCount());
        for (int i = 0; i < versionCount; i++) {
            long tableVersion = response.getTableVersions(i);
            if (tableVersion > 0) {
                OlapTable table = validTables.get(i);
                table.setCachedTableVersion(tableVersion);
                ((CloudEnv) Env.getCurrentEnv()).getCloudFEVersionSynchronizer()
                        .pushVersionAsync(dbId, table, tableVersion);
            }
        }
        return true;
    }

    private void checkPartition(long dbId, long tableId, List<Long> partitionIds)
            throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip checking partitions in checking compatibility mode");
            return;
        }

        Cloud.CheckKeyInfos.Builder checkKeyInfosBuilder = Cloud.CheckKeyInfos.newBuilder();
        checkKeyInfosBuilder.addAllPartitionIds(partitionIds);
        // for ms log
        checkKeyInfosBuilder.addDbIds(dbId);
        checkKeyInfosBuilder.addTableIds(tableId);

        Cloud.CheckKVRequest.Builder checkKvRequestBuilder = Cloud.CheckKVRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        checkKvRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        checkKvRequestBuilder.setCheckKeys(checkKeyInfosBuilder.build());
        checkKvRequestBuilder.setOp(Cloud.CheckKVRequest.Operation.CREATE_PARTITION_AFTER_FE_COMMIT);
        final Cloud.CheckKVRequest checkKVRequest = checkKvRequestBuilder.build();

        Cloud.CheckKVResponse response = null;
        int tryTimes = 0;
        while (tryTimes++ < Config.metaServiceRpcRetryTimes()) {
            try {
                response = MetaServiceProxy.getInstance().checkKv(checkKVRequest);
                break;
            } catch (RpcException e) {
                LOG.warn("tryTimes:{}, checkPartition RpcException", tryTimes, e);
                if (tryTimes + 1 >= Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage());
                }
            }
            sleepSeveralMs();
        }

        if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            LOG.warn("checkPartition response: {} ", response);
            throw new DdlException(response.getStatus().getMsg());
        }
    }

    public void checkMaterializedIndex(long dbId, long tableId, List<Long> indexIds)
            throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip checking materialized index in checking compatibility mode");
            return;
        }

        Cloud.CheckKeyInfos.Builder checkKeyInfosBuilder = Cloud.CheckKeyInfos.newBuilder();
        checkKeyInfosBuilder.addAllIndexIds(indexIds);
        // for ms log
        checkKeyInfosBuilder.addDbIds(dbId);
        checkKeyInfosBuilder.addTableIds(tableId);

        Cloud.CheckKVRequest.Builder checkKvRequestBuilder = Cloud.CheckKVRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        checkKvRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        checkKvRequestBuilder.setCheckKeys(checkKeyInfosBuilder.build());
        checkKvRequestBuilder.setOp(Cloud.CheckKVRequest.Operation.CREATE_INDEX_AFTER_FE_COMMIT);
        final Cloud.CheckKVRequest checkKVRequest = checkKvRequestBuilder.build();

        Cloud.CheckKVResponse response = null;
        int tryTimes = 0;
        while (tryTimes++ < Config.metaServiceRpcRetryTimes()) {
            try {
                response = MetaServiceProxy.getInstance().checkKv(checkKVRequest);
                break;
            } catch (RpcException e) {
                LOG.warn("tryTimes:{}, checkIndex RpcException", tryTimes, e);
                if (tryTimes + 1 >= Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage());
                }
            }
            sleepSeveralMs();
        }

        if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            LOG.warn("checkIndex response: {} ", response);
            throw new DdlException(response.getStatus().getMsg());
        }
    }

    public Cloud.CreateTabletsResponse
            sendCreateTabletsRpc(Cloud.CreateTabletsRequest.Builder requestBuilder) throws DdlException  {
        requestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        Cloud.CreateTabletsRequest createTabletsReq = requestBuilder.build();
        Preconditions.checkState(createTabletsReq.hasDbId(), "createTabletsReq must set dbId");
        if (LOG.isDebugEnabled()) {
            LOG.debug("send create tablets rpc, createTabletsReq: {}", createTabletsReq);
        }
        Cloud.CreateTabletsResponse response = null;
        int tryTimes = 0;
        while (tryTimes++ < Config.metaServiceRpcRetryTimes()) {
            try {
                response = MetaServiceProxy.getInstance().createTablets(createTabletsReq);
                if (response.getStatus().getCode() != Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("tryTimes:{}, create tablets RpcException", tryTimes, e);
                if (tryTimes + 1 >= Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage());
                }
            }
            sleepSeveralMs();
        }
        LOG.info("create tablets response: {}", response);

        if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            throw new DdlException(response.getStatus().getMsg());
        }
        return response;
    }

    // END CREATE TABLE

    // BEGIN DROP TABLE

    @Override
    public void beforeEraseTable(long dbId, Table table, boolean isReplay) throws DdlException {
        if (isReplay || !(table instanceof BaseTableStream)) {
            return;
        }
        BaseTableStream stream = (BaseTableStream) table;
        Cloud.IndexRequest request = Cloud.IndexRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(stream.getBaseTableInfo().getDbId())
                .setTableId(stream.getBaseTableInfo().getTableId())
                .setStreamDbId(dbId)
                .addIndexIds(stream.getId())
                .setObjectType(Cloud.IndexObjectTypePB.TABLE_STREAM)
                .build();
        executeMetaServiceRpc("drop Cloud Table Stream",
                () -> MetaServiceProxy.getInstance().dropIndex(request), Cloud.IndexResponse::getStatus);
    }

    @Override
    public void eraseTableDropBackendReplicas(long dbId, OlapTable olapTable, boolean isReplay) {
        if (!Env.getCurrentEnv().isMaster()) {
            return;
        }

        List<Long> indexs = Lists.newArrayList();
        for (Partition partition : olapTable.getAllPartitions()) {
            List<MaterializedIndex> allIndices = partition.getMaterializedIndices(IndexExtState.ALL, true);
            for (MaterializedIndex materializedIndex : allIndices) {
                long indexId = materializedIndex.getId();
                indexs.add(indexId);
            }
        }

        int tryCnt = 0;
        while (true) {
            if (tryCnt++ > Config.drop_rpc_retry_num) {
                LOG.warn("failed to drop index {} of table {}, try cnt {} reaches maximum retry count",
                            indexs, olapTable.getId(), tryCnt);
                break;
            }

            try {
                if (indexs.isEmpty()) {
                    break;
                }
                dropMaterializedIndex(dbId, olapTable.getId(), indexs, true);
            } catch (Exception e) {
                LOG.warn("failed to drop index {} of table {}, try cnt {}, execption {}",
                        indexs, olapTable.getId(), tryCnt, e);
                try {
                    Thread.sleep(3000);
                } catch (InterruptedException ie) {
                    LOG.warn("Thread sleep is interrupted");
                }
                continue;
            }
            break;
        }
    }

    @Override
    public void erasePartitionDropBackendReplicas(List<Partition> partitions) {
        if (!Env.getCurrentEnv().isMaster() || partitions.isEmpty()) {
            return;
        }

        long tableId = -1;
        List<Long> partitionIds = Lists.newArrayList();
        Set<Long> indexIds = new HashSet<>();
        boolean needUpdateTableVersion = false;
        for (Partition partition : partitions) {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.ALL, true)) {
                indexIds.add(index.getId());
                if (tableId == -1) {
                    tableId = ((CloudTablet) index.getTablets().get(0)).getCloudReplica().getTableId();
                }
            }
            partitionIds.add(partition.getId());
            if (partition.hasData()) {
                // Update table version only when deleting non-empty partitions
                needUpdateTableVersion = true;
            }
        }

        CloudPartition partition0 = (CloudPartition) partitions.get(0);

        int tryCnt = 0;
        while (true) {
            if (tryCnt++ > Config.drop_rpc_retry_num) {
                LOG.warn("failed to drop partition {} of table {}, try cnt {} reaches maximum retry count",
                        partitionIds, tableId, tryCnt);
                break;
            }
            try {
                dropCloudPartition(partition0.getDbId(), tableId, partitionIds,
                        indexIds.stream().collect(Collectors.toList()), needUpdateTableVersion);
            } catch (Exception e) {
                LOG.warn("failed to drop partition {} of table {}, try cnt {}, execption {}",
                        partitionIds, tableId, tryCnt, e);
                try {
                    Thread.sleep(3000);
                } catch (InterruptedException ie) {
                    LOG.warn("Thread sleep is interrupted");
                }
                continue;
            }
            break;
        }
    }

    public void dropCloudPartition(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
                                    boolean needUpdateTableVersion) throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip dropping cloud partitions in checking compatibility mode");
            return;
        }

        Cloud.PartitionRequest.Builder partitionRequestBuilder =
                Cloud.PartitionRequest.newBuilder().setRequestIp(FrontendOptions.getLocalHostAddressCached());
        partitionRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        partitionRequestBuilder.setTableId(tableId);
        partitionRequestBuilder.addAllPartitionIds(partitionIds);
        partitionRequestBuilder.addAllIndexIds(indexIds);
        partitionRequestBuilder.addAllTableStreams(
                Env.getCurrentEnv().getTableStreamManager()
                        .getCloudTableStreamsForBaseTable(dbId, tableId));
        partitionRequestBuilder.setNeedUpdateTableVersion(needUpdateTableVersion);
        if (dbId > 0) {
            partitionRequestBuilder.setDbId(dbId);
        }
        final Cloud.PartitionRequest partitionRequest = partitionRequestBuilder.build();

        Cloud.PartitionResponse response = null;
        int tryTimes = 0;
        while (tryTimes++ < Config.metaServiceRpcRetryTimes()) {
            try {
                response = MetaServiceProxy.getInstance().dropPartition(partitionRequest);
                if (response.getStatus().getCode() != Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("tryTimes:{}, dropPartition RpcException", tryTimes, e);
                if (tryTimes + 1 >= Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage());
                }
            }
            sleepSeveralMs();
        }

        if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            LOG.warn("dropPartition response: {} ", response);
            throw new DdlException(response.getStatus().getMsg());
        } else if (needUpdateTableVersion && response.hasTableVersion() && response.getTableVersion() > 0) {
            Database db = Env.getCurrentInternalCatalog().getDbNullable(dbId);
            if (db == null) {
                return;
            }
            Table table = db.getTableNullable(tableId);
            if (table != null && table instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) table;
                long tableVersion = response.getTableVersion();
                olapTable.setCachedTableVersion(tableVersion);
                ((CloudEnv) Env.getCurrentEnv()).getCloudFEVersionSynchronizer()
                        .pushVersionAsync(dbId, olapTable, tableVersion);
            }
        }
    }

    public void removeSchemaChangeJob(long jobId, long dbId, long tableId, long indexId, long newIndexId,
            long partitionId, long tabletId, long newTabletId)
            throws DdlException {
        Cloud.FinishTabletJobRequest.Builder finishTabletJobRequestBuilder =
                Cloud.FinishTabletJobRequest.newBuilder().setRequestIp(FrontendOptions.getLocalHostAddressCached());
        finishTabletJobRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        finishTabletJobRequestBuilder.setAction(Cloud.FinishTabletJobRequest.Action.ABORT);
        Cloud.TabletJobInfoPB.Builder tabletJobInfoPBBuilder = Cloud.TabletJobInfoPB.newBuilder();

        // set origin tablet
        Cloud.TabletIndexPB.Builder tabletIndexPBBuilder = Cloud.TabletIndexPB.newBuilder();
        tabletIndexPBBuilder.setDbId(dbId);
        tabletIndexPBBuilder.setTableId(tableId);
        tabletIndexPBBuilder.setIndexId(indexId);
        tabletIndexPBBuilder.setPartitionId(partitionId);
        tabletIndexPBBuilder.setTabletId(tabletId);
        final Cloud.TabletIndexPB tabletIndex = tabletIndexPBBuilder.build();
        tabletJobInfoPBBuilder.setIdx(tabletIndex);

        // set new tablet
        Cloud.TabletSchemaChangeJobPB.Builder schemaChangeJobPBBuilder =
                Cloud.TabletSchemaChangeJobPB.newBuilder();
        Cloud.TabletIndexPB.Builder newtabletIndexPBBuilder = Cloud.TabletIndexPB.newBuilder();
        newtabletIndexPBBuilder.setDbId(dbId);
        newtabletIndexPBBuilder.setTableId(tableId);
        newtabletIndexPBBuilder.setIndexId(newIndexId);
        newtabletIndexPBBuilder.setPartitionId(partitionId);
        newtabletIndexPBBuilder.setTabletId(newTabletId);
        final Cloud.TabletIndexPB newtabletIndex = newtabletIndexPBBuilder.build();
        schemaChangeJobPBBuilder.setNewTabletIdx(newtabletIndex);
        schemaChangeJobPBBuilder.setId(String.valueOf(jobId));
        final Cloud.TabletSchemaChangeJobPB tabletSchemaChangeJobPb =
                schemaChangeJobPBBuilder.build();

        tabletJobInfoPBBuilder.setSchemaChange(tabletSchemaChangeJobPb);

        final Cloud.TabletJobInfoPB tabletJobInfoPB = tabletJobInfoPBBuilder.build();
        finishTabletJobRequestBuilder.setJob(tabletJobInfoPB);

        final Cloud.FinishTabletJobRequest request = finishTabletJobRequestBuilder.build();

        Cloud.FinishTabletJobResponse response = null;
        int tryTimes = 0;
        while (tryTimes++ < Config.metaServiceRpcRetryTimes()) {
            try {
                response = MetaServiceProxy.getInstance().finishTabletJob(request);
                if (response.getStatus().getCode() != Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("tryTimes:{}, finishTabletJob RpcException", tryTimes, e);
                if (tryTimes + 1 >= Config.metaServiceRpcRetryTimes()) {
                    throw new DdlException(e.getMessage());
                }
            }
            sleepSeveralMs();
        }

        if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            LOG.warn("finishTabletJob response: {} ", response);
        }
    }

    @Override
    public void onCreateTableConflict(long dbId, OlapTable table) throws DdlException {
        dropMaterializedIndex(dbId, table.getId(), table.getIndexIdList(true), true);
    }

    public void dropMaterializedIndex(long dbId, long tableId, List<Long> indexIds, boolean dropTable)
            throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip dropping materialized index in compatibility checking mode");
            return;
        }

        Cloud.IndexRequest.Builder indexRequestBuilder = Cloud.IndexRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        indexRequestBuilder.setCloudUniqueId(Config.cloud_unique_id);
        indexRequestBuilder.addAllIndexIds(indexIds);
        indexRequestBuilder.setTableId(tableId);
        indexRequestBuilder.setDbId(dbId);
        final Cloud.IndexRequest indexRequest = indexRequestBuilder.build();

        executeMetaServiceRpc("drop materialized index",
                () -> MetaServiceProxy.getInstance().dropIndex(indexRequest),
                Cloud.IndexResponse::getStatus);
    }

    /**
     * for cloud mode, drop rollup/materializedIndex in kv meta store
     * @param tableId
     * @param indexIdList
     */
    public void eraseDroppedIndex(long dbId, long tableId, List<Long> indexIdList) {
        if (indexIdList == null || indexIdList.size() == 0) {
            LOG.warn("indexIdList is empty");
            return;
        }
        long tryCnt = 0;
        while (true) {
            if (tryCnt++ > Config.drop_rpc_retry_num) {
                LOG.warn("failed to drop index {} of table {}, try cnt {} reaches maximum retry count",
                            indexIdList, tableId, tryCnt);
                break;
            }

            try {
                dropMaterializedIndex(dbId, tableId, indexIdList, false);
                break;
            } catch (Exception e) {
                LOG.warn("tryCnt:{}, eraseDroppedIndex exception:", tryCnt, e);
            }
            sleepSeveralMs();
        }

        LOG.info("eraseDroppedIndex finished, tableId:{}, indexIdList:{}",
                tableId, indexIdList);
    }

    // END DROP TABLE

    @Override
    public void checkAvailableCapacity(Database db) throws DdlException {
    }

    private void sleepSeveralMs() {
        // sleep random millis [20, 200] ms, avoid txn conflict
        int randomMillis = 20 + (int) (Math.random() * (200 - 20));
        if (LOG.isDebugEnabled()) {
            LOG.debug("randomMillis:{}", randomMillis);
        }
        try {
            Thread.sleep(randomMillis);
        } catch (InterruptedException e) {
            LOG.info("ignore InterruptedException: ", e);
        }
    }

    public void replayUpdateCloudReplica(UpdateCloudReplicaInfo info) throws MetaNotFoundException {
        Database db = getDbNullable(info.getDbId());
        if (db == null) {
            LOG.warn("replay update cloud replica, unknown database {}", info.toString());
            return;
        }
        OlapTable olapTable = (OlapTable) db.getTableNullable(info.getTableId());
        if (olapTable == null) {
            LOG.warn("replay update cloud replica, unknown table {}", info.toString());
            return;
        }
        LOG.debug("replay update a cloud replica {}", info);

        try {
            unprotectUpdateCloudReplica(olapTable, info);
        } catch (Exception e) {
            LOG.warn("unexpected exception", e);
        }
    }

    // The three private helpers below are each independently callable (one per catalog level), so this
    // guard is checked in every one of them rather than once at the top -- a config flip mid-sweep then
    // takes effect at the next db/table/partition boundary instead of only on the next whole-catalog call.
    private static boolean routeCleanupDisabled() {
        return Config.isNotCloudMode() || !Config.enable_cloud_replica_stale_route_clean
                || FeConstants.runningUnitTest;
    }

    /**
     * @param systemInfo the backend set to judge staleness against. Must come from the same Env this
     *                    catalog belongs to (the serving Env during replay/rebalancing, or the checkpoint's
     *                    private Env while generating an image) -- never resolved internally via
     *                    Env.getCurrentSystemInfo(), so a caller cannot accidentally sweep this catalog's
     *                    replicas against a different Env's backend set.
     */
    public long removeInvalidCloudReplicaRoutes(SystemInfoService systemInfo) {
        if (routeCleanupDisabled()) {
            return 0;
        }
        long start = System.currentTimeMillis();
        long removed = 0;
        for (Long dbId : getDbIds()) {
            Database db = getDbNullable(dbId);
            if (db == null) {
                continue; // The database can be dropped concurrently on the serving Env.
            }
            removed += removeInvalidCloudReplicaRoutes(db, systemInfo);
        }
        LOG.info("swept stale cloud routes, entries dropped {}, cost {} ms",
                removed, System.currentTimeMillis() - start);
        return removed;
    }

    private static long removeInvalidCloudReplicaRoutes(Database db, SystemInfoService systemInfo) {
        if (routeCleanupDisabled()) {
            return 0;
        }
        long removed = 0;
        for (Table table : db.getTables()) {
            removed += removeInvalidCloudReplicaRoutes(table, systemInfo);
        }
        return removed;
    }

    private static long removeInvalidCloudReplicaRoutes(Table table, SystemInfoService systemInfo) {
        if (routeCleanupDisabled() || !table.isManagedTable()) {
            return 0;
        }
        long removed = 0;
        table.readLock();
        try {
            for (Partition partition : ((OlapTable) table).getAllPartitions()) {
                removed += removeInvalidCloudReplicaRoutes(partition, systemInfo);
            }
        } finally {
            table.readUnlock();
        }
        return removed;
    }

    private static long removeInvalidCloudReplicaRoutes(Partition partition, SystemInfoService systemInfo) {
        if (routeCleanupDisabled()) {
            return 0;
        }
        long removed = 0;
        for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.ALL, true)) {
            for (Tablet tablet : index.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    if (replica instanceof CloudReplica) {
                        removed += ((CloudReplica) replica).removeInvalidRoutes(systemInfo);
                    }
                }
            }
        }
        return removed;
    }

    private void unprotectUpdateCloudReplica(OlapTable olapTable, UpdateCloudReplicaInfo info) {
        Partition partition = olapTable.getPartition(info.getPartitionId());
        if (partition == null) {
            LOG.warn("replay update cloud replica, unknown partition {}, may be dropped", info.toString());
            return;
        }

        MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
        if (materializedIndex == null) {
            LOG.warn("replay update cloud replica, unknown index {}, may be dropped", info.toString());
            return;
        }

        try {
            if (info.getTabletId() != -1) {
                Tablet tablet = materializedIndex.getTablet(info.getTabletId());
                Replica replica = tablet.getReplicaById(info.getReplicaId());
                Preconditions.checkNotNull(replica, info);

                CloudSystemInfoService systemInfo = (CloudSystemInfoService) Env.getCurrentSystemInfo();
                String clusterId = info.getClusterId();
                String realClusterId = systemInfo.getCloudClusterIdByName(clusterId);
                LOG.debug("cluster Id {}, real cluster Id {}", clusterId, realClusterId);
                if (!Strings.isNullOrEmpty(realClusterId)) {
                    clusterId = realClusterId;
                }

                ((CloudReplica) replica).replayUpdateClusterToPrimaryBe(clusterId, info.getBeId(), systemInfo);

                LOG.debug("update single cloud replica cluster {} replica {} be {}", info.getClusterId(),
                        replica.getId(), info.getBeId());
            } else {
                List<Long> tabletIds = info.getTabletIds();
                for (int i = 0; i < tabletIds.size(); ++i) {
                    Tablet tablet = materializedIndex.getTablet(tabletIds.get(i));
                    Replica replica;
                    if (info.getReplicaIds().isEmpty()) {
                        replica = ((CloudTablet) tablet).getCloudReplica();
                    } else {
                        replica = tablet.getReplicaById(info.getReplicaIds().get(i));
                    }
                    Preconditions.checkNotNull(replica, info);

                    CloudSystemInfoService systemInfo = (CloudSystemInfoService) Env.getCurrentSystemInfo();
                    String clusterId = info.getClusterId();
                    String realClusterId = systemInfo.getCloudClusterIdByName(clusterId);
                    LOG.debug("cluster Id {}, real cluster Id {}", clusterId, realClusterId);
                    if (!Strings.isNullOrEmpty(realClusterId)) {
                        clusterId = realClusterId;
                    }

                    LOG.debug("update cloud replica cluster {} replica {} be {}", info.getClusterId(),
                            replica.getId(), info.getBeIds().get(i));
                    ((CloudReplica) replica).replayUpdateClusterToPrimaryBe(clusterId, info.getBeIds().get(i),
                            systemInfo);
                }
            }
        } catch (Exception e) {
            LOG.warn("unexpected exception", e);
        }
    }

    public void createStage(Cloud.StagePB stagePB, boolean ifNotExists) throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip creating stage in checking compatibility mode");
            return;
        }

        Cloud.CreateStageRequest createStageRequest = Cloud.CreateStageRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setStage(stagePB)
                .build();
        Cloud.CreateStageResponse response = null;
        int retryTime = 0;
        while (retryTime++ < 3) {
            try {
                response = MetaServiceProxy.getInstance().createStage(createStageRequest);
                LOG.debug("create stage, stage: {}, {}, response: {}", stagePB, ifNotExists, response);
                if (ifNotExists && response.getStatus().getCode() == MetaServiceCode.ALREADY_EXISTED) {
                    LOG.info("stage already exists, stage_name: {}", stagePB.getName());
                    return;
                }
                if (response.getStatus().getCode() != MetaServiceCode.KV_TXN_CONFLICT
                        && response.getStatus().getCode() != MetaServiceCode.KV_TXN_COMMIT_ERR) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("createStage response: {} ", response);
            }
            // sleep random millis [20, 200] ms, avoid txn conflict
            int randomMillis = 20 + (int) (Math.random() * (200 - 20));
            LOG.debug("randomMillis:{}", randomMillis);
            try {
                Thread.sleep(randomMillis);
            } catch (InterruptedException e) {
                LOG.info("InterruptedException: ", e);
            }
        }

        if (response == null) {
            LOG.warn("createStage failed.");
            throw new DdlException("createStage failed");
        }

        if (response.getStatus().getCode() != MetaServiceCode.OK) {
            LOG.warn("createStage response: {} ", response);
            throw new DdlException(response.getStatus().getMsg());
        }
    }

    public List<Cloud.StagePB> getStage(Cloud.StagePB.StageType stageType, String userName,
                                  String stageName, String userId) throws DdlException {
        Cloud.GetStageResponse response = getStageRpc(stageType, userName, stageName, userId);
        if (response.getStatus().getCode() == MetaServiceCode.OK) {
            return response.getStageList();
        }

        if (stageType == Cloud.StagePB.StageType.EXTERNAL) {
            if (response.getStatus().getCode() == MetaServiceCode.STAGE_NOT_FOUND) {
                LOG.info("Stage does not exist: {}", stageName);
                throw new DdlException("Stage does not exist: " + stageName);
            }
            LOG.warn("internal error, try later");
            throw new DdlException("internal error, try later");
        }

        if (response.getStatus().getCode() == MetaServiceCode.STATE_ALREADY_EXISTED_FOR_USER
                || response.getStatus().getCode() == MetaServiceCode.STAGE_NOT_FOUND) {
            Cloud.StagePB.Builder createStageBuilder = Cloud.StagePB.newBuilder();
            createStageBuilder.addMysqlUserName(ConnectContext.get().getCurrentUserIdentity().getQualifiedUser())
                .setStageId(UUID.randomUUID().toString())
                .setType(Cloud.StagePB.StageType.INTERNAL).addMysqlUserId(userId);

            boolean isAba = false;
            if (response.getStatus().getCode() == MetaServiceCode.STATE_ALREADY_EXISTED_FOR_USER) {
                List<Cloud.StagePB> stages = response.getStageList();
                if (stages.isEmpty() || stages.get(0).getMysqlUserIdCount() == 0) {
                    LOG.warn("impossible here, internal stage this err code must have one stage.");
                    throw new DdlException("internal error, try later");
                }
                String toDropMysqlUserId = stages.get(0).getMysqlUserId(0);
                // ABA user
                // 1. drop user
                isAba = true;
                String reason = String.format("get stage deal with err user [%s:%s] %s, step %s msg %s now userid [%s]",
                        userName, userId, "aba user", "1", "drop old stage", toDropMysqlUserId);
                LOG.info(reason);
                dropStage(Cloud.StagePB.StageType.INTERNAL, userName, toDropMysqlUserId, null, reason, true);
            }
            // stage not found just create and get
            // 2. create a new internal stage
            LOG.info("get stage deal with err user [{}:{}] {}, step {} msg {}", userName, userId,
                    isAba ? "aba user" : "not found", isAba ? "2" : "1",  "create a new internal stage");
            createStage(createStageBuilder.build(), true);
            // 3. get again
            // sleep random millis [20, 200] ms, avoid multiple call get stage.
            int randomMillis = 20 + (int) (Math.random() * (200 - 20));
            LOG.debug("randomMillis:{}", randomMillis);
            try {
                Thread.sleep(randomMillis);
            } catch (InterruptedException e) {
                LOG.info("InterruptedException: ", e);
            }
            LOG.info("get stage deal with err user [{}:{}] {}, step {} msg {}", userName, userId,
                    isAba ? "aba user" : "not found", isAba ? "3" : "2",  "get stage");
            response = getStageRpc(stageType, userName, stageName, userId);
            if (response.getStatus().getCode() == MetaServiceCode.OK) {
                return response.getStageList();
            }
        }
        return null;
    }

    private Cloud.GetStageResponse getStageRpc(Cloud.StagePB.StageType stageType, String userName,
                                                      String stageName, String userId) throws DdlException {
        Cloud.GetStageRequest.Builder builder = Cloud.GetStageRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setType(stageType);
        if (userName != null) {
            builder.setMysqlUserName(userName);
        }
        if (stageName != null) {
            builder.setStageName(stageName);
        }
        if (userId != null) {
            builder.setMysqlUserId(userId);
        }
        Cloud.GetStageResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().getStage(builder.build());
            LOG.debug("get stage, stageType={}, userName={}, userId= {}, stageName:{}, response: {}",
                    stageType, userName, userId, stageName, response);
        } catch (RpcException e) {
            LOG.warn("getStage rpc exception: {} ", e.getMessage(), e);
            throw new DdlException("internal error, try later");
        }

        return response;
    }

    public void dropStage(Cloud.StagePB.StageType stageType, String userName, String userId,
                          String stageName, String reason, boolean ifExists)
            throws DdlException {
        if (Config.enable_check_compatibility_mode) {
            LOG.info("skip dropping stage in checking compatibility mode");
            return;
        }

        Cloud.DropStageRequest.Builder builder = Cloud.DropStageRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setType(stageType);
        if (userName != null) {
            builder.setMysqlUserName(userName);
        }
        if (userId != null) {
            builder.setMysqlUserId(userId);
        }
        if (stageName != null) {
            builder.setStageName(stageName);
        }
        if (reason != null) {
            builder.setReason(reason);
        }
        Cloud.DropStageResponse response = null;
        int retryTime = 0;
        while (retryTime++ < 3) {
            try {
                response = MetaServiceProxy.getInstance().dropStage(builder.build());
                LOG.info("drop stage, stageType:{}, userName:{}, userId:{}, stageName:{}, reason:{}, "
                        + "retry:{}, response: {}", stageType, userName, userId, stageName, reason, retryTime,
                        response);
                // just retry kv conflict
                if (response.getStatus().getCode() != MetaServiceCode.KV_TXN_CONFLICT) {
                    break;
                }
            } catch (RpcException e) {
                LOG.warn("dropStage response: {} ", response);
            }
            // sleep random millis [20, 200] ms, avoid txn conflict
            int randomMillis = 20 + (int) (Math.random() * (200 - 20));
            LOG.debug("randomMillis:{}", randomMillis);
            try {
                Thread.sleep(randomMillis);
            } catch (InterruptedException e) {
                LOG.info("InterruptedException: ", e);
            }
        }

        if (response == null || !response.hasStatus()) {
            throw new DdlException("metaService exception");
        }

        if (response.getStatus().getCode() != MetaServiceCode.OK) {
            LOG.warn("dropStage response: {} ", response);
            if (response.getStatus().getCode() == MetaServiceCode.STAGE_NOT_FOUND) {
                if (ifExists) {
                    return;
                } else {
                    throw new DdlException("Stage does not exists: " + stageName);
                }
            }
            throw new DdlException("internal error, try later");
        }
    }

    public List<ObjectFilePB> beginCopy(String stageId, Cloud.StagePB.StageType stageType, long tableId,
                                        String copyJobId, int groupId, long startTime, long timeoutTime,
                                        List<ObjectFilePB> objectFiles,
                                        long sizeLimit, int fileNumLimit, int fileMetaSizeLimit) throws DdlException {
        Cloud.BeginCopyRequest request = Cloud.BeginCopyRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id).setStageId(stageId).setStageType(stageType)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setTableId(tableId).setCopyId(copyJobId).setGroupId(groupId).setStartTimeMs(startTime)
                .setTimeoutTimeMs(timeoutTime).addAllObjectFiles(objectFiles).setFileNumLimit(fileNumLimit)
                .setFileSizeLimit(sizeLimit).setFileMetaSizeLimit(fileMetaSizeLimit).build();
        Cloud.BeginCopyResponse response = null;
        try {
            int retry = 0;
            while (true) {
                response = MetaServiceProxy.getInstance().beginCopy(request);
                if (response.getStatus().getCode() == Cloud.MetaServiceCode.OK) {
                    return response.getFilteredObjectFilesList();
                }
                if (retry < Config.cloud_copy_txn_conflict_error_retry_num
                        && response.getStatus().getCode() == Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    LOG.warn("begin copy error with kv txn conflict, tableId={}, stageId={}, queryId={}, retry={}",
                            tableId, stageId, copyJobId, retry);
                    retry++;
                    continue;
                }
                LOG.warn("beginCopy response: {} ", response);
                throw new DdlException(response.getStatus().getMsg());
            }
        } catch (RpcException e) {
            LOG.warn("beginCopy response: {} ", response);
            throw new DdlException(e.getMessage());
        }
    }

    public Cloud.GetIamResponse getIam() throws DdlException {
        Cloud.GetIamRequest.Builder builder = Cloud.GetIamRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached());
        Cloud.GetIamResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().getIam(builder.build());
        } catch (RpcException e) {
            LOG.warn("getStage rpc exception: {} ", e.getMessage(), e);
            throw new DdlException("internal error, try later");
        }
        return response;
    }

    public void finishCopy(String stageId, Cloud.StagePB.StageType stageType, long tableId, String copyJobId,
                           int groupId, Action action) throws DdlException {
        Cloud.FinishCopyRequest request = Cloud.FinishCopyRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id).setStageId(stageId).setStageType(stageType)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setTableId(tableId).setCopyId(copyJobId).setGroupId(groupId)
                .setAction(action).setFinishTimeMs(System.currentTimeMillis()).build();
        Cloud.FinishCopyResponse response = null;
        try {
            int retry = 0;
            while (true) {
                response = MetaServiceProxy.getInstance().finishCopy(request);
                if (response.getStatus().getCode() == Cloud.MetaServiceCode.OK) {
                    return;
                }
                if (response.getStatus().getCode() == MetaServiceCode.COPY_JOB_NOT_FOUND) {
                    if (action == Action.COMMIT) {
                        LOG.warn("finish copy error with copy job not found, tableId={}, stageId={}, queryId={}",
                                tableId, stageId, copyJobId);
                        throw new DdlException(response.getStatus().getMsg());
                    } else {
                        return;
                    }
                }
                if (retry < Config.cloud_copy_txn_conflict_error_retry_num
                        && response.getStatus().getCode() == Cloud.MetaServiceCode.KV_TXN_CONFLICT) {
                    LOG.warn("finish copy error with kv txn conflict, tableId={}, stageId={}, queryId={}, retry={}",
                            tableId, stageId, copyJobId, retry);
                    retry++;
                    continue;
                }
                LOG.warn("finishCopy response: {} ", response);
                throw new DdlException(response.getStatus().getMsg());
            }
        } catch (RpcException e) {
            LOG.warn("finishCopy response: {} ", response);
            throw new DdlException(e.getMessage());
        }
    }

    public CopyJobPB getCopyJob(String stageId, long tableId, String copyJobId, int groupId) throws DdlException {
        Cloud.GetCopyJobRequest request = Cloud.GetCopyJobRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setStageId(stageId).setTableId(tableId).setCopyId(copyJobId)
                .setGroupId(groupId).build();
        Cloud.GetCopyJobResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().getCopyJob(request);
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("getCopyJob response: {} ", response);
                throw new DdlException(response.getStatus().getMsg());
            }
            return response.hasCopyJob() ? response.getCopyJob() : null;
        } catch (RpcException e) {
            LOG.warn("getCopyJob response: {} ", response);
            throw new DdlException(e.getMessage());
        }
    }

    public List<ObjectFilePB> getCopyFiles(String stageId, long tableId) throws DdlException {
        Cloud.GetCopyFilesRequest.Builder builder = Cloud.GetCopyFilesRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setStageId(stageId).setTableId(tableId);
        Cloud.GetCopyFilesResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().getCopyFiles(builder.build());
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("getCopyFiles response: {} ", response);
                throw new DdlException(response.getStatus().getMsg());
            }
            return response.getObjectFilesList();
        } catch (RpcException e) {
            LOG.warn("getCopyFiles response: {} ", response);
            throw new DdlException(e.getMessage());
        }
    }

    public List<ObjectFilePB> filterCopyFiles(String stageId, long tableId, List<RemoteObject> objectFiles)
            throws DdlException {
        Cloud.FilterCopyFilesRequest.Builder builder = Cloud.FilterCopyFilesRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setStageId(stageId).setTableId(tableId);
        for (RemoteObject objectFile : objectFiles) {
            builder.addObjectFiles(
                    ObjectFilePB.newBuilder().setRelativePath(objectFile.getRelativePath())
                            .setEtag(objectFile.getEtag()).setSize(objectFile.getSize()).build());
        }
        Cloud.FilterCopyFilesResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().filterCopyFiles(builder.build());
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("filterCopyFiles response: {} ", response);
                throw new DdlException(response.getStatus().getMsg());
            }
            return response.getObjectFilesList();
        } catch (RpcException e) {
            LOG.warn("filterCopyFiles response: {} ", response);
            throw new DdlException(e.getMessage());
        }
    }
}
