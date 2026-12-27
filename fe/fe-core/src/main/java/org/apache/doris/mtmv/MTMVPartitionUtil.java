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

package org.apache.doris.mtmv;

import org.apache.doris.analysis.AllPartitionDesc;
import org.apache.doris.analysis.PartitionKeyDesc;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshContext.PreparedPartitionSnapshots;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionOp;
import org.apache.doris.rpc.RpcException;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.hash.Hashing;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class MTMVPartitionUtil {
    private static final Logger LOG = LogManager.getLogger(MTMVPartitionUtil.class);
    private static final Pattern PARTITION_NAME_PATTERN = Pattern.compile("[^a-zA-Z0-9,]");
    private static final String PARTITION_NAME_PREFIX = "p_";
    // A genuine-NULL list value and a literal 'NULL' string both render to the text "NULL" once
    // PartitionKeyDesc quotes every value and PARTITION_NAME_PATTERN strips the quotes, so a column holding
    // both would generate two partitions named p_NULL and fail the uniqueness check. Null-bearing partitions
    // use this "pn_" prefix instead: string values always yield a "p_" name (second char '_'), so a "pn_"
    // name (second char 'n') can never collide, keeping the real-NULL and 'NULL'-string partitions distinct.
    private static final String PARTITION_NAME_NULL_PREFIX = "pn_";
    private static final int MAX_PARTITION_NAME_LENGTH = 50;
    private static final int PARTITION_HASH_LENGTH = 12;
    private static final Pattern DATE_OR_DATETIME_PATTERN =
            Pattern.compile("^\\d{4}-?\\d{2}-?\\d{2}([ T]\\d{2}:\\d{2}:\\d{2}(\\.\\d+)?)?$");

    private static final List<MTMVRelatedPartitionDescGeneratorService> partitionDescGenerators = ImmutableList
            .of(
                    // It is necessary to maintain this order,
                    // because some impl deal `PartitionItem`, and some impl deal `PartitionDesc`
                    // for example: if `MTMVRelatedPartitionDescOnePartitionColGenerator` not generate `PartitionDesc`,
                    // `MTMVRelatedPartitionDescRollUpGenerator` will not have parameter
                    new MTMVRelatedPartitionDescInitGenerator(),
                    new MTMVRelatedPartitionDescSyncLimitGenerator(),
                    new MTMVRelatedPartitionDescOnePartitionColGenerator(),
                    new MTMVRelatedPartitionDescRollUpGenerator(),
                    new MTMVRelatedPartitionDescTransferGenerator()
            );

    /**
     * Whether a partition_sync_limit is in effect, i.e. whether the windowed mapping leaves base partitions
     * out. Only that mapping is bounded by the window, so only there does its completeness depend on it.
     */
    public static boolean isPartitionSyncLimitActive(Map<String, String> mvProperties) {
        return MTMVRelatedPartitionDescSyncLimitGenerator
                .generateMTMVPartitionSyncConfigByProperties(mvProperties).getSyncLimit() > 0;
    }

    /**
     * Determine whether the partition is sync with retated partition and other baseTables
     *
     * @param refreshContext
     * @param partitionName
     * @param tables
     * @param excludedTriggerTables
     * @return
     * @throws AnalysisException
     */
    public static boolean isMTMVPartitionSync(MTMVRefreshContext refreshContext,
            PreparedPartitionSnapshots partitionSnapshots, String partitionName,
            Set<BaseTableInfo> tables,
            Set<TableNameInfo> excludedTriggerTables) throws AnalysisException {
        MTMV mtmv = refreshContext.getMtmv();
        Map<MTMVRelatedTableIf, Set<String>> partitionMappings = refreshContext.getByPartitionName(partitionName);
        Set<TableNameInfo> excludedTriggerTablesToCheck = Sets.newHashSet(excludedTriggerTables);
        if (mtmv.getMvPartitionInfo().getPartitionType() != MTMVPartitionType.SELF_MANAGE) {
            if (MapUtils.isEmpty(partitionMappings)) {
                LOG.warn("can not found pct partition, partitionName: {}, mtmvName: {}",
                        partitionName, mtmv.getName());
                return false;
            }
            Set<MTMVRelatedTableIf> pctTables = mtmv.getMvPartitionInfo().getPctTables();
            for (MTMVRelatedTableIf pctTable : pctTables) {
                Set<String> relatedPartitionNames = partitionMappings.getOrDefault(pctTable, Sets.newHashSet());
                // if follow base table, not need compare with related table, only should compare with related partition
                excludedTriggerTablesToCheck.add(TableNameInfoUtils.fromCatalogDb(
                        pctTable.getDatabase().getCatalog(),
                        pctTable.getDatabase(), pctTable));
                if (!isSyncWithPartitions(
                        refreshContext, partitionSnapshots, partitionName, relatedPartitionNames, pctTable)) {
                    return false;
                }
            }

        }
        return isSyncWithAllBaseTables(refreshContext, partitionName, tables,
                excludedTriggerTablesToCheck);

    }

    /**
     * Align the partitions of mtmv and related tables, delete more and add less
     *
     * @param mtmv
     * @throws DdlException
     * @throws AnalysisException
     */
    public static Pair<List<String>, List<PartitionKeyDesc>> alignMvPartition(MTMV mtmv) throws AnalysisException {
        return alignMvPartitionWithSnapshots(mtmv, null);
    }

    public static Pair<List<String>, List<PartitionKeyDesc>> alignMvPartition(MTMV mtmv,
            Map<MvccTableInfo, MvccSnapshot> pinnedSnapshots) throws AnalysisException {
        Map<MvccTableInfo, MvccSnapshot> snapshotCopy = new LinkedHashMap<>(pinnedSnapshots);
        return alignMvPartitionWithSnapshots(mtmv, snapshotCopy);
    }

    private static Pair<List<String>, List<PartitionKeyDesc>> alignMvPartitionWithSnapshots(MTMV mtmv,
            Map<MvccTableInfo, MvccSnapshot> pinnedSnapshots) throws AnalysisException {
        Map<String, PartitionKeyDesc> mtmvPartitionDescs = mtmv.generateMvPartitionDescs();
        Set<PartitionKeyDesc> relatedPartitionDescs = generateRelatedPartitionDescs(mtmv.getMvPartitionInfo(),
                mtmv.getMvProperties(), mtmv.getPartitionColumns(), Maps.newHashMap(), pinnedSnapshots).keySet();
        List<String> partitionsToDrop = new ArrayList<>();
        List<PartitionKeyDesc> partitionsToAdd = new ArrayList<>();
        // drop partition of mtmv
        for (Entry<String, PartitionKeyDesc> entry : mtmvPartitionDescs.entrySet()) {
            if (!relatedPartitionDescs.contains(entry.getValue())) {
                partitionsToDrop.add(entry.getKey());
            }
        }
        // add partition for mtmv
        HashSet<PartitionKeyDesc> mtmvPartitionDescsSet = Sets.newHashSet(mtmvPartitionDescs.values());
        for (PartitionKeyDesc desc : relatedPartitionDescs) {
            if (!mtmvPartitionDescsSet.contains(desc)) {
                partitionsToAdd.add(desc);
            }
        }
        if (partitionsToAdd.size() > 1) {
            partitionsToAdd = sortPartitionDescs(partitionsToAdd);
        }
        return Pair.of(partitionsToDrop, partitionsToAdd);
    }

    /**
     * Returns the partition names that should exist in {@code mtmv} after aligning with its related
     * base tables: surviving partitions keep their stored catalog names, and missing descriptors
     * reserve names using the same collision-free allocation rules as alignment.
     * Caller must hold read locks on {@code mtmv} and its related tables.
     */
    public static Set<String> getShouldExistPartitionNames(MTMV mtmv) throws AnalysisException {
        Map<String, PartitionKeyDesc> mtmvPartitionDescs = mtmv.generateMvPartitionDescs();
        Set<PartitionKeyDesc> relatedPartitionDescs = generateRelatedPartitionDescs(
                mtmv.getMvPartitionInfo(), mtmv.getMvProperties(), mtmv.getPartitionColumns(),
                Maps.newHashMap()).keySet();
        Set<String> shouldExistPartitionNames = Sets.newHashSetWithExpectedSize(relatedPartitionDescs.size());
        Set<PartitionKeyDesc> survivingDescs = Sets.newHashSetWithExpectedSize(mtmvPartitionDescs.size());
        for (Entry<String, PartitionKeyDesc> entry : mtmvPartitionDescs.entrySet()) {
            if (relatedPartitionDescs.contains(entry.getValue())) {
                shouldExistPartitionNames.add(entry.getKey());
                survivingDescs.add(entry.getValue());
            }
        }
        List<PartitionKeyDesc> missingDescs = Lists.newArrayList();
        for (PartitionKeyDesc desc : relatedPartitionDescs) {
            if (!survivingDescs.contains(desc)) {
                missingDescs.add(desc);
            }
        }
        if (missingDescs.size() > 1) {
            missingDescs = sortPartitionDescs(missingDescs);
        }
        for (PartitionKeyDesc desc : missingDescs) {
            String partitionName = generateUniquePartitionName(desc, shouldExistPartitionNames);
            shouldExistPartitionNames.add(partitionName);
        }
        return shouldExistPartitionNames;
    }

    /**
     * getPartitionDescsByRelatedTable when create MTMV
     *
     * @param tableProperties
     * @param mvPartitionInfo
     * @param partitionColumns
     * @return
     * @throws AnalysisException
     */
    public static List<AllPartitionDesc> getPartitionDescsByRelatedTable(
            Map<String, String> tableProperties, MTMVPartitionInfo mvPartitionInfo, Map<String, String> mvProperties,
            List<Column> partitionColumns)
            throws AnalysisException {
        List<AllPartitionDesc> res = Lists.newArrayList();
        HashMap<String, String> partitionProperties = Maps.newHashMap();
        List<PartitionKeyDesc> relatedPartitionDescs = sortPartitionDescs(
                generateRelatedPartitionDescs(mvPartitionInfo, mvProperties,
                        partitionColumns, Maps.newHashMap()).keySet());
        Set<String> usedPartitionNames = Sets.newHashSet();
        for (PartitionKeyDesc partitionKeyDesc : relatedPartitionDescs) {
            String partitionName = generateUniquePartitionName(partitionKeyDesc, usedPartitionNames);
            usedPartitionNames.add(partitionName);
            SinglePartitionDesc singlePartitionDesc = new SinglePartitionDesc(true,
                    partitionName,
                    partitionKeyDesc, partitionProperties);
            // mtmv can only has one partition col
            singlePartitionDesc.analyze(1, tableProperties);
            res.add(singlePartitionDesc);
        }
        return res;
    }

    /**
     * generateRelatedPartitionDescs
     *
     * @param mvPartitionInfo materialized view mvPartitionInfo
     * @param mvProperties materialized view mvProperties when created
     * @param partitionColumns materialized view partition columns
     * @param queryUsedPartitions partitions current query used
     * @return map of mv related table partition descs
     * @throws AnalysisException
     */
    public static Map<PartitionKeyDesc, Map<MTMVRelatedTableIf, Set<String>>> generateRelatedPartitionDescs(
            MTMVPartitionInfo mvPartitionInfo,
            Map<String, String> mvProperties, List<Column> partitionColumns,
            Map<List<String>, Set<String>> queryUsedPartitions) throws AnalysisException {
        return generateRelatedPartitionDescs(mvPartitionInfo, mvProperties, partitionColumns,
                queryUsedPartitions, null);
    }

    public static Map<PartitionKeyDesc, Map<MTMVRelatedTableIf, Set<String>>> generateRelatedPartitionDescs(
            MTMVPartitionInfo mvPartitionInfo,
            Map<String, String> mvProperties, List<Column> partitionColumns,
            Map<List<String>, Set<String>> queryUsedPartitions,
            Map<MvccTableInfo, MvccSnapshot> pinnedSnapshots) throws AnalysisException {
        long start = System.currentTimeMillis();
        RelatedPartitionDescResult result = new RelatedPartitionDescResult(pinnedSnapshots);
        for (MTMVRelatedPartitionDescGeneratorService service : partitionDescGenerators) {
            service.apply(mvPartitionInfo, mvProperties, result, partitionColumns, queryUsedPartitions);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("generateRelatedPartitionDescs use [{}] mills, mvPartitionInfo is [{}]",
                    System.currentTimeMillis() - start, mvPartitionInfo);
        }
        return result.getRes();
    }

    /**
     * Base partitions the MV's partition definition keeps, per base table partitioned by the MV's
     * partition column. This is the partition set the MV is aligned to, so it still contains a base
     * partition whose MV partition the next {@link #alignMvPartition} has yet to add, and no longer
     * contains one the partition properties filter out, such as an expired partition_sync_limit.
     *
     * <p>Empty when no restriction applies at all: without {@code partition_sync_limit} the MV
     * mirrors every base partition, so there is nothing to restrict. When present, the map holds an
     * entry for every base table the MV partition column comes from, each with the partitions that
     * table may be read from — an empty set meaning that table may not be read at all. Keeping the
     * empty set explicit is what separates "this table is restricted to nothing" from "this table
     * is not one of the MV partition column's sources".
     *
     * <p>Read without pinned snapshots, like {@link #alignMvPartition}. A base partition that
     * partition sync adds or drops at the same moment can therefore sit outside the returned set
     * for one refresh; the same refresh either recovers the partition by syncing again or leaves
     * its changelog pending for the next one.
     *
     * @return baseTableInfo ==> base partition ids, empty when no restriction applies
     */
    public static Optional<Map<BaseTableInfo, Set<Long>>> generateRelatedBasePartitionIds(MTMV mtmv)
            throws AnalysisException {
        MTMVPartitionInfo mvPartitionInfo = mtmv.getMvPartitionInfo();
        if (mvPartitionInfo == null
                || mvPartitionInfo.getPartitionType() == MTMVPartitionType.SELF_MANAGE
                || !MTMVPropertyUtil.hasPartitionSyncLimit(mtmv.getMvProperties())) {
            return Optional.empty();
        }
        Map<BaseTableInfo, Set<Long>> res = Maps.newHashMap();
        // Only olap tables are restricted: the delta rewrite reads them through their stream and
        // selects partitions by id, which an external table has no equivalent of. A connector
        // table therefore stays out of the scope and keeps its full read, so supporting one as an
        // IVM base table means giving the scope a partition identity it can express, not just
        // widening these types.
        for (MTMVRelatedTableIf pctTable : mvPartitionInfo.getPctTables()) {
            if (pctTable instanceof OlapTable) {
                res.put(new BaseTableInfo((OlapTable) pctTable), Sets.newHashSet());
            }
        }
        Map<PartitionKeyDesc, Map<MTMVRelatedTableIf, Set<String>>> relatedDescs = generateRelatedPartitionDescs(
                mvPartitionInfo, mtmv.getMvProperties(), mtmv.getPartitionColumns(), Maps.newHashMap());
        for (Map<MTMVRelatedTableIf, Set<String>> relatedPartitions : relatedDescs.values()) {
            for (Entry<MTMVRelatedTableIf, Set<String>> entry : relatedPartitions.entrySet()) {
                if (!(entry.getKey() instanceof OlapTable)) {
                    continue;
                }
                OlapTable baseTable = (OlapTable) entry.getKey();
                Set<Long> partitionIds = res.computeIfAbsent(
                        new BaseTableInfo(baseTable), key -> Sets.newHashSet());
                for (String partitionName : entry.getValue()) {
                    partitionIds.add(baseTable.getPartitionOrAnalysisException(partitionName).getId());
                }
            }
        }
        return Optional.of(res);
    }

    /**
     * Resolves the MV partition IDs that can be affected by the given base-table delta partitions
     * for a FOLLOW_BASE_TABLE partitioned MV, allowing static partition pruning on the aggregate
     * apply MV scan.
     *
     * <p>Returns {@link Optional#empty()} whenever static pruning is not provably safe:
     * unpartitioned or SELF_MANAGE MVs, single-partition MVs, any delta on a non-PCT base table,
     * any unmapped/unsynced base partition, or when all MV partitions are affected.
     */
    public static Optional<List<Long>> resolveAffectedMvPartitionIds(
            MTMV mtmv, Map<OlapTable, Set<Long>> deltaPartitionsByTable) {
        if (!canResolveAffectedMvPartitionIds(mtmv, deltaPartitionsByTable)) {
            return Optional.empty();
        }
        try {
            Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings =
                    mtmv.calculatePartitionMappings(Maps.newHashMap());
            return resolveAffectedMvPartitionIds(mtmv, deltaPartitionsByTable, partitionMappings);
        } catch (AnalysisException e) {
            LOG.debug("Skip static MV partition pruning for {}: {}", mtmv.getName(), e.getMessage());
            return Optional.empty();
        }
    }

    private static boolean canResolveAffectedMvPartitionIds(
            MTMV mtmv, Map<OlapTable, Set<Long>> deltaPartitionsByTable) {
        if (mtmv == null || deltaPartitionsByTable == null || deltaPartitionsByTable.isEmpty()) {
            return false;
        }
        MTMVPartitionInfo mvPartitionInfo = mtmv.getMvPartitionInfo();
        if (mvPartitionInfo == null
                || mvPartitionInfo.getPartitionType() != MTMVPartitionType.FOLLOW_BASE_TABLE
                || mtmv.getPartitionIds().size() <= 1) {
            return false;
        }
        List<BaseColInfo> pctInfos = mvPartitionInfo.getPctInfos();
        if (CollectionUtils.isEmpty(pctInfos)) {
            return false;
        }
        Set<BaseTableInfo> pctBaseInfos = Sets.newHashSetWithExpectedSize(pctInfos.size());
        for (BaseColInfo pctInfo : pctInfos) {
            if (pctInfo.getTableInfo() != null) {
                pctBaseInfos.add(pctInfo.getTableInfo());
            }
        }
        boolean hasAnyDeltaPartition = false;
        for (Entry<OlapTable, Set<Long>> entry : deltaPartitionsByTable.entrySet()) {
            if (CollectionUtils.isEmpty(entry.getValue())) {
                continue;
            }
            hasAnyDeltaPartition = true;
            OlapTable baseTable = entry.getKey();
            if (!pctBaseInfos.contains(new BaseTableInfo(baseTable))) {
                return false;
            }
            PartitionInfo basePartitionInfo = baseTable.getPartitionInfo();
            for (Long partId : entry.getValue()) {
                if (baseTable.getPartition(partId) == null) {
                    return false;
                }
                if (basePartitionInfo != null
                        && (basePartitionInfo.getType() == PartitionType.LIST
                                || basePartitionInfo.getType() == PartitionType.RANGE)) {
                    PartitionItem item = basePartitionInfo.getItem(partId);
                    if (item == null || item.isDefaultPartition()) {
                        return false;
                    }
                }
            }
        }
        return hasAnyDeltaPartition;
    }

    @VisibleForTesting
    public static Optional<List<Long>> resolveAffectedMvPartitionIds(
            MTMV mtmv, Map<OlapTable, Set<Long>> deltaPartitionsByTable,
            Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings) {
        if (partitionMappings == null || partitionMappings.isEmpty()
                || !canResolveAffectedMvPartitionIds(mtmv, deltaPartitionsByTable)) {
            return Optional.empty();
        }

        Set<Pair<BaseTableInfo, String>> changedBaseParts = Sets.newHashSet();
        for (Entry<OlapTable, Set<Long>> entry : deltaPartitionsByTable.entrySet()) {
            if (CollectionUtils.isEmpty(entry.getValue())) {
                continue;
            }
            OlapTable baseTable = entry.getKey();
            BaseTableInfo baseInfo = new BaseTableInfo(baseTable);
            for (Long partId : entry.getValue()) {
                Partition basePart = baseTable.getPartition(partId);
                if (basePart == null) {
                    return Optional.empty();
                }
                changedBaseParts.add(Pair.of(baseInfo, basePart.getName()));
            }
        }

        Set<Long> affectedMvPartIds = Sets.newLinkedHashSet();
        Set<Pair<BaseTableInfo, String>> matchedBaseParts = Sets.newHashSetWithExpectedSize(changedBaseParts.size());
        for (Entry<String, Map<MTMVRelatedTableIf, Set<String>>> mvEntry : partitionMappings.entrySet()) {
            Partition mvPartition = mtmv.getPartition(mvEntry.getKey());
            if (mvPartition == null) {
                continue;
            }
            for (Entry<MTMVRelatedTableIf, Set<String>> tableEntry : mvEntry.getValue().entrySet()) {
                BaseTableInfo baseInfo = new BaseTableInfo(tableEntry.getKey());
                for (String basePartName : tableEntry.getValue()) {
                    Pair<BaseTableInfo, String> key = Pair.of(baseInfo, basePartName);
                    if (changedBaseParts.contains(key)) {
                        affectedMvPartIds.add(mvPartition.getId());
                        matchedBaseParts.add(key);
                    }
                }
            }
        }
        if (matchedBaseParts.size() < changedBaseParts.size()
                || affectedMvPartIds.isEmpty()
                || affectedMvPartIds.size() >= mtmv.getPartitionIds().size()) {
            return Optional.empty();
        }
        List<Long> sorted = Lists.newArrayList(affectedMvPartIds);
        sorted.sort(Long::compareTo);
        return Optional.of(sorted);
    }

    /**
     * check if table is sync with all baseTables
     *
     * @param mtmv
     * @return
     */
    public static boolean isMTMVSync(MTMV mtmv) {
        MTMVRelation mtmvRelation = mtmv.getRelation();
        if (mtmvRelation == null) {
            return false;
        }
        try {
            return isMTMVSync(MTMVRefreshContext.buildContext(mtmv, Maps.newHashMap()),
                    mtmvRelation.getBaseTablesOneLevelAndFromView(), Sets.newHashSet());
        } catch (AnalysisException | RuntimeException e) {
            // A metadata listing can retain an MTMV while a concurrent DROP closes its external catalog.
            // Keep this status probe available and report that stale MTMV as unsynchronized.
            LOG.warn("isMTMVSync failed: ", e);
            return false;
        }
    }

    /**
     * Determine whether the mtmv is sync with tables
     *
     * @param context
     * @param tables
     * @param excludeTables
     * @return
     * @throws AnalysisException
     */
    public static boolean isMTMVSync(MTMVRefreshContext context, Set<BaseTableInfo> tables,
            Set<TableNameInfo> excludeTables)
            throws AnalysisException {
        MTMV mtmv = context.getMtmv();
        Set<String> partitionNames = mtmv.getPartitionNames();
        PreparedPartitionSnapshots partitionSnapshots =
                context.prepareComparablePartitionSnapshots(partitionNames);
        for (String partitionName : partitionNames) {
            if (!isMTMVPartitionSync(context, partitionSnapshots, partitionName, tables,
                    excludeTables)) {
                return false;
            }
        }
        return true;
    }

    /**
     * getPartitionsUnSyncTables
     *
     * @param mtmv
     * @return partitionName ==> UnSyncTableNames
     * @throws AnalysisException
     */
    public static Map<Long, List<String>> getPartitionsUnSyncTables(MTMV mtmv)
            throws AnalysisException {
        List<Long> partitionIds = mtmv.getPartitionIds();
        Map<Long, List<String>> res = Maps.newHashMap();
        MTMVRefreshContext context = MTMVRefreshContext.buildContext(mtmv, Maps.newHashMap());
        PreparedPartitionSnapshots partitionSnapshots =
                context.prepareComparablePartitionSnapshots(mtmv.getPartitionNames());
        for (Long partitionId : partitionIds) {
            String partitionName = mtmv.getPartitionOrAnalysisException(partitionId).getName();
            res.put(partitionId, getPartitionUnSyncTables(context, partitionSnapshots, partitionName));
        }
        return res;
    }

    private static List<String> getPartitionUnSyncTables(MTMVRefreshContext context,
            PreparedPartitionSnapshots partitionSnapshots, String partitionName)
            throws AnalysisException {
        MTMV mtmv = context.getMtmv();
        Map<MTMVRelatedTableIf, Set<String>> mappings = context.getByPartitionName(partitionName);
        Set<MTMVRelatedTableIf> pctTables = mtmv.getMvPartitionInfo().getPctTables();
        List<String> res = Lists.newArrayList();
        for (BaseTableInfo baseTableInfo : mtmv.getRelation().getBaseTablesOneLevelAndFromView()) {
            TableIf table = MTMVUtil.getTable(baseTableInfo);
            if (!(table instanceof MTMVRelatedTableIf)) {
                continue;
            }
            MTMVRelatedTableIf pctTable = (MTMVRelatedTableIf) table;
            if (!pctTable.needAutoRefresh()) {
                continue;
            }
            if (mtmv.getMvPartitionInfo().getPartitionType() != MTMVPartitionType.SELF_MANAGE && pctTables.contains(
                    pctTable)) {
                Set<String> pctPartitions = mappings.getOrDefault(pctTable, Sets.newHashSet());
                boolean isSyncWithPartition = isSyncWithPartitions(
                        context, partitionSnapshots, partitionName, pctPartitions, pctTable);
                if (!isSyncWithPartition) {
                    res.add(pctTable.getName());
                }
            } else {
                if (!isSyncWithBaseTable(context, partitionName, baseTableInfo)) {
                    res.add(table.getName());
                }
            }
        }
        return res;
    }

    /**
     * Get the partitions that need to be refreshed
     *
     * @param context
     * @param baseTables
     * @return
     */
    public static List<String> getMTMVNeedRefreshPartitions(MTMVRefreshContext context, Set<BaseTableInfo> baseTables) {
        MTMV mtmv = context.getMtmv();
        Set<String> partitionNames = mtmv.getPartitionNames();
        List<String> res = Lists.newArrayList();
        PreparedPartitionSnapshots partitionSnapshots;
        try {
            partitionSnapshots = context.prepareComparablePartitionSnapshots(partitionNames);
        } catch (AnalysisException e) {
            LOG.warn("preload partition snapshots failed", e);
            return Lists.newArrayList(partitionNames);
        }
        for (String partitionName : partitionNames) {
            try {
                if (!isMTMVPartitionSync(context, partitionSnapshots, partitionName, baseTables,
                        mtmv.getExcludedTriggerTables())) {
                    res.add(partitionName);
                }
            } catch (AnalysisException e) {
                res.add(partitionName);
                LOG.warn("check isMTMVPartitionSync failed", e);
            }
        }
        return res;
    }

    /**
     * Compare the current and last updated partition (or table) snapshot of the associated partition (or table)
     *
     * @param context
     * @param mtmvPartitionName
     * @param pctPartitionNames
     * @return
     * @throws AnalysisException
     */
    public static boolean isSyncWithPartitions(MTMVRefreshContext context,
            PreparedPartitionSnapshots partitionSnapshots, String mtmvPartitionName,
            Set<String> pctPartitionNames, MTMVRelatedTableIf pctTable) throws AnalysisException {
        MTMV mtmv = context.getMtmv();
        if (!pctTable.needAutoRefresh()) {
            return true;
        }
        // check if partitions of related table is changed
        BaseTableInfo pctTableInfo = new BaseTableInfo(pctTable);
        // check if partitions of related table is changed
        Set<String> snapshotPartitions = mtmv.getRefreshSnapshot()
                .getPctSnapshots(mtmvPartitionName, pctTableInfo);
        if (!Objects.equals(pctPartitionNames, snapshotPartitions)) {
            return false;
        }
        if (CollectionUtils.isEmpty(pctPartitionNames)) {
            return true;
        }
        for (String pctPartitionName : pctPartitionNames) {
            MTMVSnapshotIf pctCurrentSnapshot = partitionSnapshots.get(pctTable, pctPartitionName);
            if (LOG.isDebugEnabled()) {
                LOG.debug(String.format("isSyncWithPartitions mvName is %s\n, mtmvPartitionName is %s\n, "
                                + "mtmv refreshSnapshot is %s\n, pctPartitionName is %s\n, "
                                + "pctCurrentSnapshot is %s", mtmv.getName(), mtmvPartitionName,
                        mtmv.getRefreshSnapshot(), pctPartitionName, pctCurrentSnapshot));
            }
            if (!mtmv.getRefreshSnapshot()
                    .equalsWithPct(mtmvPartitionName, pctPartitionName,
                            pctCurrentSnapshot, pctTableInfo)) {
                return false;
            }
        }
        return true;
    }

    /**
     * like p_00000101_20170201
     *
     * @param desc
     * @return
     */
    public static String generatePartitionName(PartitionKeyDesc desc) {
        Matcher matcher = PARTITION_NAME_PATTERN.matcher(desc.toSql());
        String prefix = hasNullPartitionValue(desc) ? PARTITION_NAME_NULL_PREFIX : PARTITION_NAME_PREFIX;
        String baseName = prefix + matcher.replaceAll("").replaceAll("\\,", "_");
        if (needsDisambiguatedName(desc) || baseName.length() > MAX_PARTITION_NAME_LENGTH) {
            return appendDeterministicHash(baseName, desc);
        }
        return baseName;
    }

    /**
     * Generates a partition name that does not collide with {@code existingNames}.
     * Falls back to appending a deterministic digest (and numeric suffix if still needed) when two
     * distinct partition descriptors sanitize to the same readable name.
     */
    public static String generateUniquePartitionName(PartitionKeyDesc desc, Set<String> existingNames) {
        String candidate = generatePartitionName(desc);
        if (existingNames == null || !existingNames.contains(candidate)) {
            return candidate;
        }
        String hashed = appendDeterministicHash(candidate, desc);
        if (!existingNames.contains(hashed)) {
            return hashed;
        }
        int suffix = 1;
        while (true) {
            String suffixStr = "_" + suffix++;
            int maxBaseLen = MAX_PARTITION_NAME_LENGTH - suffixStr.length();
            String next = (hashed.length() > maxBaseLen ? hashed.substring(0, maxBaseLen) : hashed) + suffixStr;
            if (!existingNames.contains(next)) {
                return next;
            }
        }
    }

    /**
     * Whether a list-partition desc contains values whose characters are stripped by
     * {@link #PARTITION_NAME_PATTERN} in a way that can collide across distinct partition keys
     * (such as empty strings, non-ASCII / Unicode text, or punctuation like {@code -}, {@code /}, {@code _}).
     */
    private static boolean needsDisambiguatedName(PartitionKeyDesc desc) {
        if (!desc.hasInValues()) {
            return false;
        }
        for (List<PartitionValue> values : desc.getInValues()) {
            for (PartitionValue value : values) {
                if (value.isNullPartition()) {
                    continue;
                }
                String str = value.getStringValue();
                if (StringUtils.isEmpty(str)) {
                    return true;
                }
                if (DATE_OR_DATETIME_PATTERN.matcher(str).matches()) {
                    continue;
                }
                for (int i = 0; i < str.length(); i++) {
                    char ch = str.charAt(i);
                    boolean isAsciiAlphaNum = (ch >= 'a' && ch <= 'z')
                            || (ch >= 'A' && ch <= 'Z')
                            || (ch >= '0' && ch <= '9');
                    if (!isAsciiAlphaNum) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static String appendDeterministicHash(String baseName, PartitionKeyDesc desc) {
        String hash = Hashing.sha256()
                .hashString(canonicalPartitionDescKey(desc), StandardCharsets.UTF_8)
                .toString()
                .substring(0, PARTITION_HASH_LENGTH);
        int maxPrefixLen = MAX_PARTITION_NAME_LENGTH - PARTITION_HASH_LENGTH - 2;
        String prefix = baseName.length() > maxPrefixLen ? baseName.substring(0, maxPrefixLen) : baseName;
        return prefix.endsWith("_") ? prefix + "_" + hash : prefix + "__" + hash;
    }

    private static List<PartitionKeyDesc> sortPartitionDescs(Collection<PartitionKeyDesc> descs) {
        List<Pair<String, PartitionKeyDesc>> keyed = Lists.newArrayListWithCapacity(descs.size());
        for (PartitionKeyDesc desc : descs) {
            keyed.add(Pair.of(canonicalPartitionDescKey(desc), desc));
        }
        keyed.sort(Comparator.comparing(p -> p.first));
        List<PartitionKeyDesc> sorted = Lists.newArrayListWithCapacity(keyed.size());
        for (Pair<String, PartitionKeyDesc> pair : keyed) {
            sorted.add(pair.second);
        }
        return sorted;
    }

    private static String canonicalPartitionDescKey(PartitionKeyDesc desc) {
        if (!desc.hasInValues()) {
            return "R:" + desc.toSql();
        }
        StringBuilder sb = new StringBuilder("L:");
        for (List<PartitionValue> tuple : desc.getInValues()) {
            sb.append('[');
            for (PartitionValue value : tuple) {
                if (value.isNullPartition()) {
                    sb.append("N;");
                } else {
                    String s = value.getStringValue();
                    sb.append('V').append(s.length()).append(':').append(s).append(';');
                }
            }
            sb.append(']');
        }
        return sb.toString();
    }

    /**
     * Whether the list-partition desc carries a genuine-NULL value ({@link PartitionValue#isNullPartition()}).
     * Such a partition must be named with {@link #PARTITION_NAME_NULL_PREFIX} so it never collides with a
     * literal 'NULL' string partition (both otherwise render to the same p_NULL name). Range/other descs have
     * no in-values and are never null-bearing here.
     */
    private static boolean hasNullPartitionValue(PartitionKeyDesc desc) {
        if (!desc.hasInValues()) {
            return false;
        }
        for (List<PartitionValue> values : desc.getInValues()) {
            for (PartitionValue value : values) {
                if (value.isNullPartition()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * drop partition of mtmv
     *
     * @param mtmv
     * @param partitionName
     */
    public static void dropPartition(MTMV mtmv, String partitionName) throws DdlException {
        if (!mtmv.writeLockIfExist()) {
            return;
        }
        try {
            DropPartitionOp dropPartitionOp = new DropPartitionOp(false, partitionName, false, false);
            Env.getCurrentEnv().dropPartition((Database) mtmv.getDatabase(), mtmv, dropPartitionOp);
        } finally {
            mtmv.writeUnlock();
        }

    }

    /**
     * Resolves a free partition name for {@code desc} against {@code mtmv}'s live partitions,
     * or returns {@code null} if {@code mtmv} already has a live partition with the same descriptor.
     * Caller must hold {@code mtmv.readLock()}.
     */
    static String resolvePartitionNameForAdd(MTMV mtmv, PartitionKeyDesc desc) {
        String candidate = generatePartitionName(desc);
        if (!mtmv.checkPartitionNameExist(candidate)) {
            return candidate;
        }
        if (isSameLivePartitionDesc(mtmv, candidate, desc)) {
            return null;
        }
        String hashed = appendDeterministicHash(candidate, desc);
        if (!mtmv.checkPartitionNameExist(hashed)) {
            return hashed;
        }
        if (isSameLivePartitionDesc(mtmv, hashed, desc)) {
            return null;
        }
        int suffix = 1;
        while (true) {
            String suffixStr = "_" + suffix++;
            int maxBaseLen = MAX_PARTITION_NAME_LENGTH - suffixStr.length();
            String next = (hashed.length() > maxBaseLen ? hashed.substring(0, maxBaseLen) : hashed) + suffixStr;
            if (!mtmv.checkPartitionNameExist(next)) {
                return next;
            }
            if (isSameLivePartitionDesc(mtmv, next, desc)) {
                return null;
            }
        }
    }

    private static boolean isSameLivePartitionDesc(MTMV mtmv, String partitionName, PartitionKeyDesc desc) {
        Partition partition = mtmv.getPartition(partitionName, false);
        if (partition == null) {
            // Occupied by a temp partition rather than a live normal partition.
            return false;
        }
        PartitionItem existingItem = mtmv.getPartitionInfo().getIdToItem(false).get(partition.getId());
        return existingItem != null && desc.equals(existingItem.toPartitionKeyDesc());
    }

    private static boolean hasLivePartitionDesc(MTMV mtmv, PartitionKeyDesc desc) {
        mtmv.readLock();
        try {
            return mtmv.generateMvPartitionDescs().containsValue(desc);
        } finally {
            mtmv.readUnlock();
        }
    }

    /**
     * add partition for mtmv like relatedPartitionId of relatedTable
     * `Env.getCurrentEnv().addPartition` has obtained the lock internally, but we do not obtain the lock here
     *
     * @param mtmv
     * @param oldPartitionKeyDesc
     * @throws DdlException
     */
    public static void addPartition(MTMV mtmv, PartitionKeyDesc oldPartitionKeyDesc)
            throws DdlException {
        Database db = (Database) mtmv.getDatabase();
        while (true) {
            if (db.getTableNullable(mtmv.getName()) != mtmv) {
                throw new DdlException("MTMV " + mtmv.getName() + " has been dropped or replaced");
            }
            String partitionName;
            mtmv.readLock();
            try {
                partitionName = resolvePartitionNameForAdd(mtmv, oldPartitionKeyDesc);
            } finally {
                mtmv.readUnlock();
            }
            if (partitionName == null) {
                return;
            }
            Map<String, String> partitionProperties = Maps.newHashMap();
            SinglePartitionDesc singlePartitionDesc = new SinglePartitionDesc(false,
                    partitionName, oldPartitionKeyDesc, partitionProperties);

            AddPartitionOp addPartitionClause = new AddPartitionOp(singlePartitionDesc.translateToPartitionDefinition(),
                    mtmv.getDefaultDistributionInfo().toDistributionDesc().toDistributionDescriptor(),
                    partitionProperties, false);
            try {
                Env.getCurrentEnv().addPartition(db, mtmv.getName(), addPartitionClause,
                        false, 0, true, null);
                return;
            } catch (DdlException e) {
                if (e.getMysqlErrorCode() == ErrorCode.ERR_SAME_NAME_PARTITION) {
                    if (db.getTableNullable(mtmv.getName()) != mtmv) {
                        throw e;
                    }
                    continue;
                }
                if (hasLivePartitionDesc(mtmv, oldPartitionKeyDesc)) {
                    return;
                }
                throw e;
            }
        }
    }

    /**
     * Determine is sync, ignoring excludedTriggerTables and non OlapTanle
     *
     * @param mtmvPartitionName
     * @param tables
     * @param excludedTriggerTables
     * @return
     */
    private static boolean isSyncWithAllBaseTables(MTMVRefreshContext context, String mtmvPartitionName,
            Set<BaseTableInfo> tables,
            Set<TableNameInfo> excludedTriggerTables) throws AnalysisException {
        for (BaseTableInfo baseTableInfo : tables) {
            TableIf table = null;
            try {
                table = MTMVUtil.getTable(baseTableInfo);
            } catch (AnalysisException e) {
                LOG.warn("get table failed, {}", baseTableInfo, e);
                return false;
            }
            if (isTableExcluded(excludedTriggerTables, TableNameInfoUtils.fromCatalogDb(
                    table.getDatabase().getCatalog(), table.getDatabase(),
                    table))) {
                continue;
            }
            boolean syncWithBaseTable = isSyncWithBaseTable(context, mtmvPartitionName, baseTableInfo);
            if (!syncWithBaseTable) {
                return false;
            }
        }
        return true;
    }

    public static boolean isTableExcluded(Set<TableNameInfo> excludedTriggerTables, TableNameInfo tableNameToCheck) {
        for (TableNameInfo tableName : excludedTriggerTables) {
            if (isTableNamelike(tableName, tableNameToCheck)) {
                return true;
            }
        }
        return false;
    }

    /**
     * if excludedTriggerTable.field is empty, we think they are like,otherwise they must equal to tableNameToCheck's
     *
     * @param excludedTriggerTable User-configured tables to excluded,
     *         where dbName and ctlName are not mandatory fields and may therefore be empty.
     * @param tableNameToCheck The table used to create an MTMV, must have non-empty tableName, dbName, and ctlName.
     * @return
     */
    public static boolean isTableNamelike(TableNameInfo excludedTriggerTable, TableNameInfo tableNameToCheck) {
        Objects.requireNonNull(excludedTriggerTable, "excludedTriggerTable can not be null");
        Objects.requireNonNull(tableNameToCheck, "tableNameToCheck can not be null");

        String excludedCtl = excludedTriggerTable.getCtl();
        String excludedDb = excludedTriggerTable.getDb();
        String excludedTbl = excludedTriggerTable.getTbl();
        String checkCtl = tableNameToCheck.getCtl();
        String checkDb = tableNameToCheck.getDb();
        String checkTbl = tableNameToCheck.getTbl();

        Objects.requireNonNull(excludedTbl, "excludedTbl can not be null");
        Objects.requireNonNull(checkCtl, "checkCtl can not be null");
        Objects.requireNonNull(checkDb, "checkDb can not be null");
        Objects.requireNonNull(checkTbl, "checkTbl can not be null");

        return (excludedTbl.equals(checkTbl))
                && (StringUtils.isEmpty(excludedDb) || excludedDb.equals(checkDb))
                && (StringUtils.isEmpty(excludedCtl) || excludedCtl.equals(checkCtl));
    }

    private static boolean isSyncWithBaseTable(MTMVRefreshContext context, String mtmvPartitionName,
            BaseTableInfo baseTableInfo)
            throws AnalysisException {
        MTMV mtmv = context.getMtmv();
        TableIf table = null;
        try {
            table = MTMVUtil.getTable(baseTableInfo);
        } catch (AnalysisException e) {
            LOG.warn("get table failed, {}", baseTableInfo, e);
            return false;
        }

        if (!(table instanceof MTMVRelatedTableIf)) {
            // if not MTMVRelatedTableIf, we can not get snapshot from it,
            // Currently, it is believed to be synchronous
            return true;
        }
        MTMVRelatedTableIf baseTable = (MTMVRelatedTableIf) table;
        if (!baseTable.needAutoRefresh()) {
            return true;
        }
        MTMVSnapshotIf baseTableCurrentSnapshot = getTableSnapshotFromContext(baseTable, context);
        return mtmv.getRefreshSnapshot()
                .equalsWithBaseTable(mtmvPartitionName, new BaseTableInfo(baseTable), baseTableCurrentSnapshot);
    }

    /**
     * Try context first, then load via getTableSnapshot and cache
     *
     * @param mtmvRelatedTableIf Base table of materialized views
     * @param context The context data persists for the duration of either a refresh task
     *         or a transparent rewrite operation
     * @return The snapshot information of the MTMV
     * @throws AnalysisException
     */
    public static MTMVSnapshotIf getTableSnapshotFromContext(MTMVRelatedTableIf mtmvRelatedTableIf,
            MTMVRefreshContext context)
            throws AnalysisException {
        BaseTableInfo baseTableInfo = new BaseTableInfo(mtmvRelatedTableIf);
        Map<BaseTableInfo, MTMVSnapshotIf> baseTableSnapshotCache = context.getBaseTableSnapshotCache();
        if (baseTableSnapshotCache.containsKey(baseTableInfo)) {
            return baseTableSnapshotCache.get(baseTableInfo);
        }
        MTMVSnapshotIf baseTableCurrentSnapshot = mtmvRelatedTableIf.getTableSnapshot(
                context, context.resolveSnapshot(mtmvRelatedTableIf));
        baseTableSnapshotCache.put(baseTableInfo, baseTableCurrentSnapshot);
        return baseTableCurrentSnapshot;
    }

    /**
     * Generate updated snapshots of partitions to determine if they are synchronized
     *
     * @param context
     * @param baseTables
     * @param partitionNames
     * @return
     * @throws AnalysisException
     */
    public static Map<String, MTMVRefreshPartitionSnapshot> generatePartitionSnapshots(MTMVRefreshContext context,
            Set<BaseTableInfo> baseTables, Set<String> partitionNames)
            throws AnalysisException {
        PreparedPartitionSnapshots preparedSnapshots = context.preparePartitionSnapshots(partitionNames);
        Map<String, MTMVRefreshPartitionSnapshot> res = Maps.newHashMap();
        for (String partitionName : partitionNames) {
            res.put(partitionName, generatePartitionSnapshot(context, preparedSnapshots, baseTables,
                    context.getPartitionMappings().get(partitionName)));
        }
        return res;
    }


    private static MTMVRefreshPartitionSnapshot generatePartitionSnapshot(MTMVRefreshContext context,
            PreparedPartitionSnapshots partitionSnapshots, Set<BaseTableInfo> baseTables,
            Map<MTMVRelatedTableIf, Set<String>> pctPartitionNames)
            throws AnalysisException {
        MTMV mtmv = context.getMtmv();
        MTMVRefreshPartitionSnapshot refreshPartitionSnapshot = new MTMVRefreshPartitionSnapshot();
        Set<MTMVRelatedTableIf> pctTables = mtmv.getMvPartitionInfo().getPctTables();
        if (mtmv.getMvPartitionInfo().getPartitionType() != MTMVPartitionType.SELF_MANAGE) {
            for (MTMVRelatedTableIf pctTable : pctTables) {
                Map<String, MTMVSnapshotIf> pctSnapshot = refreshPartitionSnapshot.getPctSnapshot(
                        new BaseTableInfo(pctTable));
                Set<String> oneTablePartitionNames = pctPartitionNames.get(pctTable);
                if (CollectionUtils.isEmpty(oneTablePartitionNames)) {
                    continue;
                }
                for (String pctPartitionName : oneTablePartitionNames) {
                    MTMVSnapshotIf partitionSnapshot = partitionSnapshots.get(pctTable, pctPartitionName);
                    pctSnapshot.put(pctPartitionName, partitionSnapshot);
                }
            }
            // compatible old version
            if (pctTables.size() == 1) {
                refreshPartitionSnapshot.getPartitions()
                        .putAll(refreshPartitionSnapshot.getPcts().entrySet().iterator().next().getValue());
            }
        }
        for (BaseTableInfo baseTableInfo : baseTables) {
            TableIf table = MTMVUtil.getTable(baseTableInfo);
            if (mtmv.getMvPartitionInfo().getPartitionType() != MTMVPartitionType.SELF_MANAGE && pctTables.contains(
                    table)) {
                continue;
            }
            if (!(table instanceof MTMVRelatedTableIf)) {
                continue;
            }
            refreshPartitionSnapshot.addTableSnapshot(baseTableInfo,
                    getTableSnapshotFromContext((MTMVRelatedTableIf) table, context));
        }
        return refreshPartitionSnapshot;
    }

    public static Type getPartitionColumnType(MTMVRelatedTableIf relatedTable, String col,
            Optional<MvccSnapshot> snapshot) throws AnalysisException {
        List<Column> partitionColumns = relatedTable.getPartitionColumns(snapshot);
        for (Column column : partitionColumns) {
            if (column.getName().equals(col)) {
                return column.getType();
            }
        }
        throw new AnalysisException("can not getPartitionColumnType by:" + col);
    }

    public static MTMVBaseVersions getBaseVersions(MTMV mtmv,
            Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings) throws AnalysisException {
        return new MTMVBaseVersions(getTableVersions(mtmv), getPartitionVersions(mtmv, partitionMappings));
    }

    private static Map<MTMVRelatedTableIf, Map<String, Long>> getPartitionVersions(MTMV mtmv,
            Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings) throws AnalysisException {
        Map<MTMVRelatedTableIf, Map<String, Long>> res = Maps.newHashMap();
        if (mtmv.getMvPartitionInfo().getPartitionType().equals(MTMVPartitionType.SELF_MANAGE)) {
            return res;
        }
        Map<MTMVRelatedTableIf, Set<String>> mappedPartitionNames = Maps.newHashMap();
        for (Map<MTMVRelatedTableIf, Set<String>> mapping : partitionMappings.values()) {
            for (Entry<MTMVRelatedTableIf, Set<String>> entry : mapping.entrySet()) {
                mappedPartitionNames.computeIfAbsent(entry.getKey(), key -> Sets.newHashSet())
                        .addAll(entry.getValue());
            }
        }
        Set<MTMVRelatedTableIf> pctTables = mtmv.getMvPartitionInfo().getPctTables();
        for (MTMVRelatedTableIf pctTable : pctTables) {
            if (!(pctTable instanceof OlapTable)) {
                continue;
            }
            Map<String, Long> onePctResult = Maps.newHashMap();
            List<Partition> partitions = Lists.newArrayList();
            for (String partitionName : mappedPartitionNames.getOrDefault(pctTable, Collections.emptySet())) {
                partitions.add(((OlapTable) pctTable).getPartitionOrAnalysisException(partitionName));
            }
            List<Long> versions = null;
            try {
                versions = Partition.getVisibleVersions(partitions);
            } catch (RpcException e) {
                throw new AnalysisException("getVisibleVersions failed.", e);
            }
            Preconditions.checkState(partitions.size() == versions.size());
            for (int i = 0; i < partitions.size(); i++) {
                onePctResult.put(partitions.get(i).getName(), versions.get(i));
            }
            res.put(pctTable, onePctResult);
        }
        return res;
    }

    private static Map<Long, Long> getTableVersions(MTMV mtmv) {
        Map<Long, Long> res = Maps.newHashMap();
        MTMVRelation relation = mtmv.getRelation();
        if (relation == null || relation.getBaseTablesOneLevelAndFromView() == null) {
            return res;
        }
        List<OlapTable> olapTables = Lists.newArrayList();
        for (BaseTableInfo baseTableInfo : relation.getBaseTablesOneLevelAndFromView()) {
            TableIf table = null;
            try {
                table = MTMVUtil.getTable(baseTableInfo);
            } catch (AnalysisException e) {
                LOG.info(e);
                continue;
            }
            if (table instanceof OlapTable) {
                olapTables.add((OlapTable) table);
            }
        }
        List<Long> versions = OlapTable.getVisibleVersionInBatch(olapTables);
        Preconditions.checkState(olapTables.size() == versions.size());
        for (int i = 0; i < olapTables.size(); i++) {
            res.put(olapTables.get(i).getId(), versions.get(i));
        }
        return res;
    }
}
