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

package org.apache.doris.alter;

import org.apache.doris.analysis.AnnIndexPropertiesChecker;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.InvertedIndexUtil;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ColumnToThrift;
import org.apache.doris.catalog.ColumnType;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.DistributionInfo.DistributionInfoType;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.GeneratedColumnInfo;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.MetaIdGenerator.IdGeneratorBuffer;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaContext;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.RowTtlConfig;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletBinlogConfig;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.info.ColumnPosition;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.BufferSizeUtil;
import org.apache.doris.common.util.DbUtil;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DynamicPartitionUtil;
import org.apache.doris.common.util.ListComparator;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.mtmv.MTMVRefreshEnum.BuildMode;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.trees.plans.commands.AlterCommand;
import org.apache.doris.nereids.trees.plans.commands.CancelAlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.CancelBuildIndexCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnsOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterOp;
import org.apache.doris.nereids.trees.plans.commands.info.BuildIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropIndexOp;
import org.apache.doris.nereids.trees.plans.commands.info.IndexDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReorderColumnsOp;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.persist.AlterLightSchemaChangeInfo;
import org.apache.doris.persist.RemoveAlterJobV2OperationLog;
import org.apache.doris.persist.TableAddOrDropColumnsInfo;
import org.apache.doris.persist.TableAddOrDropInvertedIndicesInfo;
import org.apache.doris.policy.Policy;
import org.apache.doris.policy.PolicyTypeEnum;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.ClearAlterTask;
import org.apache.doris.task.UpdateTabletMetaInfoTask;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStorageFormat;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTaskType;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;

public class SchemaChangeHandler extends AlterHandler {
    private static final Logger LOG = LogManager.getLogger(SchemaChangeHandler.class);

    // all shadow indexes should have this prefix in name
    public static final String SHADOW_NAME_PREFIX = Column.SHADOW_NAME_PREFIX;

    public static final int MAX_ACTIVE_SCHEMA_CHANGE_JOB_V2_SIZE = 10;

    public static final int CYCLE_COUNT_TO_CHECK_EXPIRE_SCHEMA_CHANGE_JOB = 20;

    public final ThreadPoolExecutor schemaChangeThreadPool = ThreadPoolManager.newDaemonCacheThreadPool(
            MAX_ACTIVE_SCHEMA_CHANGE_JOB_V2_SIZE, "schema-change-pool", true);

    public final Map<Long, AlterJobV2> activeSchemaChangeJobsV2 = Maps.newConcurrentMap();

    public final Map<Long, AlterJobV2> runnableSchemaChangeJobV2 = Maps.newConcurrentMap();

    // queue of inverted index job
    public ConcurrentMap<Long, IndexChangeJob> indexChangeJobs = Maps.newConcurrentMap();

    public final Map<Long, IndexChangeJob> activeIndexChangeJob = Maps.newConcurrentMap();

    public final Map<Long, IndexChangeJob> runnableIndexChangeJob = Maps.newConcurrentMap();

    // Tables, by id, whose pending BUILD IMMEDIATE builds the master still has to look at, with their db ids. Applying
    // the index metadata of a BUILD IMMEDIATE ADD INDEX, on the master or in replay, records the pending partitions on
    // the table (OlapTable.addPendingIndexBuilds) and adds the table here; a build job removes its partition when it
    // ends.
    private final Map<Long, Long> tablesWithPendingIndexBuilds = Maps.newConcurrentMap();
    // Whether this master has looked for pending builds in tables loaded from an image.
    private volatile boolean pendingIndexBuildsScanned = false;

    public int cycleCount = 0;

    // Storage policy changes in progress, by table id, see reserveStoragePolicyChange.
    private final Map<Long, Integer> storagePolicyChanges = Maps.newConcurrentMap();

    public SchemaChangeHandler() {
        super("schema change", Config.default_schema_change_scheduler_interval_millisecond);
    }

    /**
     * @param addColumnOp
     * @param olapTable
     * @param indexSchemaMap
     * @param colUniqueIdSupplierMap for multi add columns clause, we need stash middle state of maxColUniqueId
     * @return true: can light schema change, false: cannot light schema change
     * @throws DdlException
     */
    private boolean processAddColumn(AddColumnOp addColumnOp, OlapTable olapTable,
                                     Map<Long, LinkedList<Column>> indexSchemaMap,
                                     Map<Long, IntSupplier> colUniqueIdSupplierMap)
            throws DdlException {
        Column column = addColumnOp.getColumn();
        ColumnPosition columnPos = addColumnOp.getColPos();
        String targetIndexName = addColumnOp.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        long baseIndexId = olapTable.getBaseIndexId();
        long targetIndexId = -1L;
        if (targetIndexName != null) {
            targetIndexId = olapTable.getIndexIdByName(targetIndexName);
        }

        Set<String> newColNameSet = Sets.newHashSet(column.getName());

        boolean lightSchemaChange = addColumnInternal(olapTable, column, columnPos, targetIndexId, baseIndexId,
                indexSchemaMap, newColNameSet, false, colUniqueIdSupplierMap);

        // add column to changelog schema
        long changelogIndexId = olapTable.getBaseIndexMeta().getChangelogIndexId();
        if (changelogIndexId > 0) {
            if (!lightSchemaChange) {
                throw new DdlException("table with changelog only support light schema change," + "add column: "
                        + column);
            }
            Preconditions.checkState(indexSchemaMap.containsKey(changelogIndexId));

            LinkedList<Column> changelogSchema = indexSchemaMap.get(changelogIndexId);
            boolean needHistoricalValue = olapTable.getChangelogConfig().getNeedHistoricalValue();
            if (needHistoricalValue && !column.isKey()) {
                newColNameSet.add(Column.generateBeforeColName(column.getName()));
            }
            addColumnToChangelog(changelogSchema, column, columnPos, newColNameSet, needHistoricalValue,
                    colUniqueIdSupplierMap.get(changelogIndexId));
        }

        return lightSchemaChange;
    }

    private void processAddColumn(AddColumnOp addColumnOp, Table externalTable, List<Column> newSchema)
            throws DdlException {
        Column column = addColumnOp.getColumn();
        ColumnPosition columnPos = addColumnOp.getColPos();
        Set<String> newColNameSet = Sets.newHashSet(column.getName());

        addColumnInternal(column, columnPos, newSchema, newColNameSet);
    }

    private void processAddColumns(AddColumnsOp addColumnsOp, Table externalTable, List<Column> newSchema)
            throws DdlException {
        List<Column> columns = addColumnsOp.getColumns();
        Set<String> newColNameSet = Sets.newHashSet();
        for (Column column : addColumnsOp.getColumns()) {
            newColNameSet.add(column.getName());
        }

        for (Column newColumn : columns) {
            addColumnInternal(newColumn, null, newSchema, newColNameSet);
        }
    }

    /**
     * @param addColumnsOp
     * @param olapTable
     * @param indexSchemaMap
     * @param ignoreSameColumn
     * @param colUniqueIdSupplierMap for multi add columns clause, we need stash middle state of maxColUniqueId
     * @return true: can light schema change, false: cannot light schema change
     * @throws DdlException
     */
    public boolean processAddColumns(AddColumnsOp addColumnsOp, OlapTable olapTable,
                                     Map<Long, LinkedList<Column>> indexSchemaMap, boolean ignoreSameColumn,
                                     Map<Long, IntSupplier> colUniqueIdSupplierMap) throws DdlException {
        List<Column> columns = addColumnsOp.getColumns();
        String targetIndexName = addColumnsOp.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        Set<String> newColNameSet = Sets.newHashSet();
        for (Column column : columns) {
            newColNameSet.add(column.getName());
        }

        long changelogIndexId = olapTable.getBaseIndexMeta().getChangelogIndexId();
        boolean needHistoricalValue = changelogIndexId > 0 && olapTable.getChangelogConfig().getNeedHistoricalValue();
        if (needHistoricalValue) {
            for (Column column : columns) {
                if (!column.isKey()) {
                    newColNameSet.add(Column.generateBeforeColName(column.getName()));
                }
            }
        }

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        long baseIndexId = olapTable.getBaseIndexId();
        long targetIndexId = -1L;
        if (targetIndexName != null) {
            targetIndexId = olapTable.getIndexIdByName(targetIndexName);
        }

        boolean lightSchemaChange = true;
        for (Column column : columns) {
            boolean result = addColumnInternal(olapTable, column, null, targetIndexId, baseIndexId, indexSchemaMap,
                    newColNameSet, ignoreSameColumn, colUniqueIdSupplierMap);
            if (!result) {
                lightSchemaChange = false;
            }

            // add column to changelog schema
            if (changelogIndexId > 0) {
                if (!lightSchemaChange) {
                    throw new DdlException("table with changelog only support light schema change," + "add column: "
                            + column);
                }
                Preconditions.checkState(indexSchemaMap.containsKey(changelogIndexId));

                LinkedList<Column> changelogSchema = indexSchemaMap.get(changelogIndexId);
                addColumnToChangelog(changelogSchema, column, null, newColNameSet, needHistoricalValue,
                        colUniqueIdSupplierMap.get(changelogIndexId));
            }
        }
        return lightSchemaChange;
    }

    private void addColumnToChangelog(List<Column> changelogSchema, Column newColumn, ColumnPosition columnPos,
                                    Set<String> newColNameSet, boolean needHistoricalValue,
                                    IntSupplier columnUniqueIdSupplier) throws DdlException {
        if (!newColumn.isVisible() && !newColumn.isKey()) {
            // Changelog writes visible columns plus hidden key columns. Skip hidden non-key
            // system columns such as sequence/delete/version/skip-bitmap columns.
            return;
        }

        if (newColumn.isAutoInc()) {
            throw new DdlException("can't add AutoInc column on table with changelog, column: "
                    + newColumn.getDataType());
        }
        if (newColumn.getType().isVariantType() && newColumn.getVariantEnableNestedGroup()) {
            throw new DdlException("can't add variant column with nested group on table with changelog, column: "
                    + newColumn.getName());
        }

        if (newColumn.isKey()) {
            // key (don't support now)
            Column keyChangelogColumn = Column.generateChangelogKeyColumn(newColumn);
            ColumnPosition keyChangelogColumnPos =
                    convertToChangelogPosition(changelogSchema, columnPos, true, false);
            checkAndAddColumn(changelogSchema, keyChangelogColumn, keyChangelogColumnPos, newColNameSet, false,
                    columnUniqueIdSupplier.getAsInt());
        } else {
            // after value
            Column afterChangelogColumn = Column.generateAfterValueColumn(newColumn);
            ColumnPosition afterChangelogColumnPos =
                    convertToChangelogPosition(changelogSchema, columnPos, false, false);
            checkAndAddColumn(changelogSchema, afterChangelogColumn, afterChangelogColumnPos, newColNameSet, false,
                    columnUniqueIdSupplier.getAsInt());

            // before value: only exist when table needs historical value.
            if (needHistoricalValue) {
                Column beforeChangelogColumn = Column.generateBeforeValueColumn(newColumn);
                ColumnPosition beforeChangelogColumnPos =
                        convertToChangelogPosition(changelogSchema, columnPos, false, true);
                checkAndAddColumn(changelogSchema, beforeChangelogColumn, beforeChangelogColumnPos, newColNameSet,
                        false, columnUniqueIdSupplier.getAsInt());
            }
        }
    }

    private ColumnPosition convertToChangelogPosition(List<Column> changelogSchema, ColumnPosition columnPosition,
                                                      boolean isKey, boolean before) {
        String lastKeyCol = "";
        String lastValueCol = "";
        String lastBeforeValueCol = "";
        for (Column column : changelogSchema) {
            String columnName = column.getName();
            if (column.isKey()) {
                lastKeyCol = columnName;
            } else {
                if (Column.isChangelogBeforeColumn(columnName)) {
                    lastBeforeValueCol = columnName;
                } else if (columnName.equals(Column.CHANGELOG_TSO_COL) || columnName.equals(Column.CHANGELOG_LSN_COL)
                        || columnName.equals(Column.CHANGELOG_OP_COL)) {
                    continue;
                } else {
                    lastValueCol = columnName;
                }
            }
        }
        if (Strings.isNullOrEmpty(lastValueCol)) {
            lastValueCol = lastKeyCol;
        }
        if (Strings.isNullOrEmpty(lastBeforeValueCol)) {
            lastBeforeValueCol = lastValueCol;
        }
        if (columnPosition == null) {
            // add to last
            if (isKey) {
                return new ColumnPosition(lastKeyCol);
            } else if (!before) {
                return new ColumnPosition(lastValueCol);
            } else {
                return new ColumnPosition(lastBeforeValueCol);
            }
        }
        if (columnPosition == ColumnPosition.FIRST) {
            return ColumnPosition.FIRST;
        }
        String lastCol = columnPosition.getLastCol();
        if (lastCol.equals(lastKeyCol)) {
            return new ColumnPosition(before ? lastValueCol : lastKeyCol);
        }
        return new ColumnPosition(before ? Column.generateBeforeColName(lastCol) : lastCol);
    }

    private void processAddSequenceMapping(Map<String, List<String>> sequenceMapping, OlapTable olapTable,
            Map<String, String> properties, List<Column> columns) throws DdlException {
        // not sequence mapping table
        if (olapTable.getKeysType() != KeysType.UNIQUE_KEYS) {
            return;
        }
        if (sequenceMapping.isEmpty()) {
            // currently not supported because we do not know which column should be the sequence column
            // If use an existed column as the sequence column, the query result may different from before
            // May be support in the future
            if (PropertyAnalyzer.hasSeqMapping(properties)) {
                throw new DdlException("can not create sequence mapping after table created without sequence mapping");
            }
            return;
        }
        checkSeqMapConditionMet(olapTable, properties, columns);
        for (Map.Entry<String, String> prop : properties.entrySet()) {
            if (prop.getKey().startsWith(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING)) {
                // sequence_mapping.s1 = c1,c2,c3
                String sequenceColumn = prop.getKey().split("\\.")[1];
                String[] cols = prop.getValue().replace(" ", "").split(",");
                Set<String> columnGroup;
                if (sequenceMapping.containsKey(sequenceColumn)) {
                    columnGroup = Sets.newHashSet(sequenceMapping.get(sequenceColumn));
                } else {
                    columnGroup = Sets.newHashSet();
                }
                columnGroup.addAll(Arrays.stream(cols).filter(StringUtils::isNoneBlank)
                        .map(String::toLowerCase).collect(Collectors.toSet()));
                sequenceMapping.put(sequenceColumn, Lists.newArrayList(columnGroup));
            }
        }
    }


    private void checkSeqMapConditionMet(OlapTable olapTable, Map<String, String> props, List<Column> columns)
            throws DdlException {
        if (props == null || props.isEmpty()) {
            throw new DdlException("Sequence mapping table needs mapping info in properties when add column.");
        }

        Map<String/* sequence column */, Set<String>/* columns */> sequenceColumn2Columns = new HashMap<>();
        String propertyNamePrefix = PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING + ".";
        for (Map.Entry<String, String> prop : props.entrySet()) {
            String propertyName = prop.getKey();
            if (!propertyName.startsWith(propertyNamePrefix)) {
                continue;
            }

            String[] columnGroupSequence = propertyName.split("\\.");
            if (columnGroupSequence.length != 2) {
                throw new DdlException("The sequence column of column group "
                        + "should be specified when add column");
            }
            String sequenceColumn = columnGroupSequence[1];
            String[] columnsInGroup = prop.getValue().replace(" ", "").split(",");

            Set<String> columnSet = Arrays.stream(columnsInGroup)
                    .filter(StringUtils::isNoneBlank).collect(Collectors.toSet());
            sequenceColumn2Columns.put(sequenceColumn, columnSet);
        }

        int total = sequenceColumn2Columns.values().stream().mapToInt(Set::size).sum();
        int dedup = sequenceColumn2Columns.values().stream().flatMap(Collection::stream)
                .collect(Collectors.toSet()).size();
        if (total != dedup) {
            throw new DdlException("columns must belong to exact one column group");
        }

        Set<String> newColNames = columns.stream().map(Column::getName)
                .map(String::toLowerCase).collect(Collectors.toSet());
        Set<String> baseSchemaColumns = olapTable.getBaseSchema(true).stream()
                .map(Column::getName)
                .collect(Collectors.toSet());
        Set<String> keyColumns = olapTable.getBaseSchema(true).stream()
                .filter(Column::isKey)
                .map(Column::getName)
                .collect(Collectors.toSet());
        columns.stream().filter(Column::isKey).map(Column::getName).map(String::toLowerCase).forEach(keyColumns::add);

        for (String seqColumn : sequenceColumn2Columns.keySet()) {
            if (!newColNames.contains(seqColumn)) {
                if (!baseSchemaColumns.contains(seqColumn)) {
                    throw new DdlException("sequence column [" + seqColumn + "] in column_group does not belong to "
                            + "current schema and new added columns");
                }
                if (!olapTable.isSeqMappingKeyColumn(seqColumn)) {
                    throw new DdlException("column [" + seqColumn + "] exists but belong to other column group");
                }
            }
            if (keyColumns.contains(seqColumn)) {
                throw new DdlException("sequence column [" + seqColumn + "] in column_group can't be key column");
            }
        }

        for (Map.Entry<String, Set<String>> seqColumn : sequenceColumn2Columns.entrySet()) {
            for (String valueColumn : seqColumn.getValue()) {
                if (!newColNames.contains(valueColumn)) {
                    if (!baseSchemaColumns.contains(valueColumn)) {
                        throw new DdlException("value column [" + valueColumn + "] in column_group ["
                                + seqColumn.getKey() + "] does not belong to current schema and new added columns");
                    }
                    if (!olapTable.isSeqMappingValueColumn(valueColumn)) {
                        throw new DdlException("value column [" + valueColumn + "] in column_group ["
                                + seqColumn.getKey() + "] exists but it's the sequence column of other column group");
                    }
                    if (!olapTable.getSeqMappingKey(valueColumn).toLowerCase().equals(seqColumn.getKey())) {
                        throw new DdlException("value column [" + valueColumn + "] belongs to other column group,"
                                + " can't change to the sequence group [" + seqColumn.getKey() + "]");
                    }
                }
                if (keyColumns.contains(valueColumn)) {
                    throw new DdlException("value column [" + valueColumn + "] in column_group [" + seqColumn.getKey()
                            + "] can't be key column");
                }
            }
        }

        for (Column newCol : columns) {
            if (!sequenceColumn2Columns.containsKey(newCol.getName()) && sequenceColumn2Columns.values()
                    .stream().noneMatch(v -> v.contains(newCol.getName()))) {
                throw new DdlException("new column must be a sequence column or belong to a column group: "
                        + newCol.getName());
            }
        }

        for (Map.Entry<String, Set<String>> seqColumn : sequenceColumn2Columns.entrySet()) {
            for (Column seqCol : columns) {
                if (seqColumn.getKey().equalsIgnoreCase(seqCol.getName())) {
                    if (!PropertyAnalyzer.validateSeqType(seqCol.getType())) {
                        throw new DdlException("unsupported data type in sequence column");
                    }
                    break;
                }
            }
        }
    }

    private void processDropColumn(DropColumnOp dropColumnOp, Table externalTable, List<Column> newSchema)
            throws DdlException {
        String dropColName = dropColumnOp.getColName();

        String constraintName = Env.getCurrentEnv().getConstraintManager()
                .findConstraintWithColumn(TableNameInfoUtils.fromCatalogDb(
                        externalTable.getDatabase().getCatalog(),
                        externalTable.getDatabase(), externalTable), dropColName);
        if (constraintName != null) {
            throw new DdlException(String.format(
                    "Cannot drop column '%s' because it is used by constraint '%s'. "
                            + "Drop the constraint first.",
                    dropColName, constraintName));
        }

        // find column in base index and remove it
        boolean found = false;
        Iterator<Column> baseIter = newSchema.iterator();
        while (baseIter.hasNext()) {
            Column column = baseIter.next();
            if (column.getName().equalsIgnoreCase(dropColName)) {
                if (newSchema.size() > 1) {
                    baseIter.remove();
                    found = true;
                } else {
                    throw new DdlException(
                        "Do not allow remove last column of table: " + externalTable.getName() + " column: "
                            + dropColName);
                }
                break;
            }
        }

        if (!found) {
            throw new DdlException("Column does not exists: " + dropColName);
        }
    }

    /**
     * @param dropColumnOp
     * @param olapTable
     * @param indexSchemaMap
     * @param indexes
     * @return true: can light schema change, false: cannot
     * @throws DdlException
     */
    private boolean processDropColumn(DropColumnOp dropColumnOp, OlapTable olapTable,
                                      Map<Long, LinkedList<Column>> indexSchemaMap, List<Index> indexes)
            throws DdlException {

        String dropColName = dropColumnOp.getColName();

        String constraintName = Env.getCurrentEnv().getConstraintManager()
                .findConstraintWithColumn(TableNameInfoUtils.fromCatalogDb(
                        olapTable.getDatabase().getCatalog(),
                        olapTable.getDatabase(), olapTable), dropColName);
        if (constraintName != null) {
            throw new DdlException(String.format(
                    "Cannot drop column '%s' because it is used by constraint '%s'. "
                            + "Drop the constraint first.",
                    dropColName, constraintName));
        }

        String targetIndexName = dropColumnOp.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);
        long baseIndexId = olapTable.getBaseIndexId();

        long targetIndexId = -1L;
        if (targetIndexName != null) {
            targetIndexId = olapTable.getIndexIdByName(targetIndexName);
        }

        boolean lightSchemaChange = olapTable.getEnableLightSchemaChange();
        /*
         * UNIQUE:
         *      Can not drop any key column, cluster key column
         * AGGREGATION:
         *      Can not drp any key column is has value with REPLACE method
         */
        if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            List<Column> baseSchema = indexSchemaMap.get(baseIndexId);
            for (Column column : baseSchema) {
                if (column.getName().equalsIgnoreCase(dropColName)) {
                    if (column.isKey()) {
                        throw new DdlException("Can not drop key column in Unique data model table");
                    } else if (column.isClusterKey()) {
                        throw new DdlException("Can not drop cluster key column in Unique data model table");
                    }
                }
            }
            if (olapTable.hasSequenceCol() && dropColName.equalsIgnoreCase(olapTable.getSequenceMapCol())) {
                throw new DdlException("Can not drop sequence mapping column[" + dropColName
                    + "] in Unique data model table[" + olapTable.getName() + "]");
            }
        } else if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (null == targetIndexName) {
                // drop column in base table
                List<Column> baseSchema = indexSchemaMap.get(baseIndexId);
                boolean isKey = false;
                boolean hasReplaceColumn = false;
                for (Column column : baseSchema) {
                    if (column.isKey() && column.getName().equalsIgnoreCase(dropColName)) {
                        isKey = true;
                        lightSchemaChange = false;
                    } else if (AggregateType.REPLACE == column.getAggregationType()
                            || AggregateType.REPLACE_IF_NOT_NULL == column.getAggregationType()) {
                        hasReplaceColumn = true;
                    }
                }
                if (isKey && hasReplaceColumn) {
                    throw new DdlException(
                        "Can not drop key column when table has value column with REPLACE aggregation method");
                }
            } else {
                // drop column in rollup and base index
                // find column
                List<Column> targetIndexSchema = indexSchemaMap.get(targetIndexId);
                boolean isKey = false;
                boolean hasReplaceColumn = false;
                for (Column column : targetIndexSchema) {
                    if (column.isKey() && column.getName().equalsIgnoreCase(dropColName)) {
                        isKey = true;
                        lightSchemaChange = false;
                    } else if (AggregateType.REPLACE == column.getAggregationType()
                            || AggregateType.REPLACE_IF_NOT_NULL == column.getAggregationType()) {
                        hasReplaceColumn = true;
                    }
                }
                if (isKey && hasReplaceColumn) {
                    throw new DdlException(
                        "Can not drop key column when rollup has value column with REPLACE aggregation method");
                }
            }
        } else if (KeysType.DUP_KEYS == olapTable.getKeysType()) {
            List<Column> baseSchema = indexSchemaMap.get(baseIndexId);
            for (Column column : baseSchema) {
                if (column.isKey() && column.getName().equalsIgnoreCase(dropColName)) {
                    lightSchemaChange = false;
                    break;
                }
            }
        }

        // generated column check
        Map<String, Column> nameToColumn = new HashMap<>();
        for (Column c : indexSchemaMap.get(baseIndexId)) {
            nameToColumn.put(c.getName(), c);
        }
        if (null == targetIndexName) {
            if (nameToColumn.containsKey(dropColName)) {
                Column column = nameToColumn.get(dropColName);
                if (CollectionUtils.isNotEmpty(column.getGeneratedColumnsThatReferToThis())) {
                    throw new DdlException(
                            "Column '" + dropColName + "' has a generated column dependency on :"
                                    + column.getGeneratedColumnsThatReferToThis());
                }
            }
        }

        Iterator<Index> it = indexes.iterator();
        while (it.hasNext()) {
            Index index = it.next();
            for (String indexCol : index.getColumns()) {
                if (dropColName.equalsIgnoreCase(indexCol)) {
                    it.remove();
                    break;
                }
            }
        }

        if (targetIndexName == null) {
            // if not specify rollup index, column should be dropped from both base and rollup indexes.
            List<Long> indexIds = new ArrayList<Long>();
            indexIds.add(baseIndexId);
            indexIds.addAll(olapTable.getIndexIdListExceptBaseIndex());

            // find column in base index and remove it
            List<Column> baseSchema = indexSchemaMap.get(baseIndexId);
            boolean found = false;
            Iterator<Column> baseIter = baseSchema.iterator();
            while (baseIter.hasNext()) {
                Column column = baseIter.next();
                if (column.getName().equalsIgnoreCase(dropColName)) {
                    baseIter.remove();
                    found = true;
                    // find generated column referred column
                    removeColumnWhenDropGeneratedColumn(column, nameToColumn);
                    break;
                }
            }
            if (!found) {
                throw new DdlException("Column does not exists: " + dropColName);
            }

            // drop bloom filter column
            Set<String> bfCols = olapTable.getCopiedBfColumns();
            if (bfCols != null) {
                Set<String> newBfCols = null;
                for (String bfCol : bfCols) {
                    if (!bfCol.equalsIgnoreCase(dropColName)) {
                        if (newBfCols == null) {
                            newBfCols = Sets.newHashSet();
                        }
                        newBfCols.add(bfCol);
                    }
                }
                olapTable.setBloomFilterInfo(newBfCols, olapTable.getBfFpp());
            }

            for (int i = 1; i < indexIds.size(); i++) {
                List<Column> rollupSchema = indexSchemaMap.get(indexIds.get(i));
                Iterator<Column> iter = rollupSchema.iterator();
                while (iter.hasNext()) {
                    Column column = iter.next();
                    boolean containedByMV = column.getName().equalsIgnoreCase(dropColName);
                    if (!containedByMV && column.getDefineExpr() != null) {
                        List<SlotRef> slots = new ArrayList<>();
                        column.getDefineExpr().collect(SlotRef.class, slots);
                        for (SlotRef slot : slots) {
                            if (slot.getColumnName().equalsIgnoreCase(dropColName)) {
                                containedByMV = true;
                                break;
                            }
                        }
                    }
                    if (containedByMV) {
                        throw new DdlException("Can not drop column contained by mv, mv="
                            + olapTable.getIndexNameById(indexIds.get(i)));
                    }
                }
            }
        } else {
            // if specify rollup index, only drop column from specified rollup index
            // find column
            List<Column> targetIndexSchema = indexSchemaMap.get(targetIndexId);
            boolean found = false;
            Iterator<Column> iter = targetIndexSchema.iterator();
            while (iter.hasNext()) {
                Column column = iter.next();
                if (column.getName().equalsIgnoreCase(dropColName)) {
                    iter.remove();
                    found = true;
                    if (column.isKey()) {
                        lightSchemaChange = false;
                    }
                    break;
                }
            }
            if (!found) {
                throw new DdlException("Column does not exists: " + dropColName);
            }
        }

        // drop column to changelog schema
        long changelogIndexId = olapTable.getBaseIndexMeta().getChangelogIndexId();
        if (changelogIndexId > 0) {
            if (!lightSchemaChange) {
                throw new DdlException("table with changelog only support light schema change,"
                        + "drop column: " + dropColName);
            }
            Preconditions.checkState(indexSchemaMap.containsKey(changelogIndexId));

            LinkedList<Column> changelogSchema = indexSchemaMap.get(changelogIndexId);
            dropColumnFromChangelog(changelogSchema, dropColumnOp);
        }
        return lightSchemaChange;
    }

    private void dropColumnFromChangelog(List<Column> changelogSchema, DropColumnOp dropColumnOp) throws DdlException {
        String dropColName = dropColumnOp.getColName();
        Iterator<Column> changelogIter = changelogSchema.iterator();
        boolean foundKey = false;
        boolean foundAfter = false;
        boolean foundBefore = false;
        while (changelogIter.hasNext()) {
            Column column = changelogIter.next();
            if (column.getName().equalsIgnoreCase(dropColName)) {
                changelogIter.remove();
                if (column.isKey()) {
                    foundKey = true;
                    // key column only exists once
                    continue;
                } else {
                    // value(after) column
                    foundAfter = true;
                }
            }
            if (column.getName().equalsIgnoreCase(Column.generateBeforeColName(dropColName))) {
                changelogIter.remove();
                foundBefore = true;
                continue;
            }
        }
        if (!foundKey && !foundAfter && !foundBefore) {
            throw new DdlException("Column does not exists in changelog: " + dropColName);
        }
    }

    private void processDropSequenceMapping(Map<String, List<String>> sequenceMapping, String colName)
            throws DdlException {
        colName = colName.toLowerCase();
        if (sequenceMapping.containsKey(colName) && !sequenceMapping.get(colName).isEmpty()) {
            throw new DdlException("Can not drop sequence column that has column group");
        }
        if (sequenceMapping.containsKey(colName)) {
            sequenceMapping.remove(colName);
            return;
        }
        for (List<String> colGroup : sequenceMapping.values()) {
            colGroup.remove(colName);
        }
    }

    // User can modify column type and column position
    private void processModifyColumn(ModifyColumnOp modifyColumnOp, Table externalTable, List<Column> newSchema)
            throws DdlException {
        Column modColumn = modifyColumnOp.getColumn();
        ColumnPosition columnPos = modifyColumnOp.getColPos();

        // find modified column
        String newColName = modColumn.getName();
        boolean hasColPos = (columnPos != null && !columnPos.isFirst());
        boolean found = false;

        int modColIndex = -1;
        int lastColIndex = -1;
        for (int i = 0; i < newSchema.size(); i++) {
            Column col = newSchema.get(i);
            if (col.getName().equalsIgnoreCase(newColName)) {
                modColIndex = i;
                found = true;
            }
            if (hasColPos) {
                if (col.getNonShadowName().equalsIgnoreCase(columnPos.getLastCol())) {
                    lastColIndex = i;
                }
            } else {
                // save the last Key position
                if (col.isKey()) {
                    lastColIndex = i;
                }
            }
        }
        // mod col not find
        if (!found) {
            throw new DdlException("Column[" + newColName + "] does not exists");
        }

        // last col not find
        if (hasColPos && lastColIndex == -1) {
            throw new DdlException("Column[" + columnPos.getLastCol() + "] does not exists");
        }

        // check if add to first
        if (columnPos != null && columnPos.isFirst()) {
            lastColIndex = -1;
            hasColPos = true;
        }

        Column oriColumn = newSchema.get(modColIndex);
        // retain old column name
        modColumn.setName(oriColumn.getName());

        // handle the move operation in 'indexForFindingColumn' if has
        if (hasColPos) {
            // move col
            if (lastColIndex > modColIndex) {
                newSchema.add(lastColIndex + 1, modColumn);
                newSchema.remove(modColIndex);
            } else if (lastColIndex < modColIndex) {
                newSchema.remove(modColIndex);
                newSchema.add(lastColIndex + 1, modColumn);
            } else {
                throw new DdlException("Column[" + columnPos.getLastCol() + "] modify position is invalid");
            }
        } else {
            newSchema.set(modColIndex, modColumn);
        }
    }

    // User can modify column type and column position
    private boolean processModifyColumn(ModifyColumnOp modifyColumnOp, OlapTable olapTable,
                                        Map<Long, LinkedList<Column>> indexSchemaMap) throws DdlException {
        Column modColumn = modifyColumnOp.getColumn();
        boolean lightSchemaChange = false;

        // Defensive guard: no type conversions to VARIANT are allowed today, but legacy metadata
        // may still contain VARIANT columns with light_schema_change disabled.
        if (modColumn.getType().isVariantType() && !olapTable.getEnableLightSchemaChange()) {
            throw new DdlException("Variant type rely on light schema change, "
                    + "please use light_schema_change = true.");
        }

        long changelogIndexId = olapTable.getBaseIndexMeta().getChangelogIndexId();
        if (changelogIndexId > 0) {
            throw new DdlException("table with changelog don't support modify column,"
                    + "modify column: " + modColumn);
        }

        if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (modColumn.isKey() && null != modColumn.getAggregationType()) {
                throw new DdlException("Can not assign aggregation method on key column: " + modColumn.getName());
            } else if (!modColumn.isKey() && null == modColumn.getAggregationType()) {
                throw new DdlException("Aggregate method must be specified for value column: " + modColumn.getName());
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            if (null != modColumn.getAggregationType() && modColumn.isKey()) {
                throw new DdlException("Can not assign aggregation method" + " on column in Unique data model table: "
                    + modColumn.getName());
            }
            if (!modColumn.isKey()) {
                if (olapTable.getEnableUniqueKeyMergeOnWrite()) {
                    modColumn.setAggregationType(AggregateType.NONE, true);
                } else {
                    modColumn.setAggregationType(AggregateType.REPLACE, true);
                }
            }
        } else {
            if (null != modColumn.getAggregationType() && modColumn.isKey()) {
                throw new DdlException(
                    "Can not assign aggregation method" + " on column in Duplicate data model table: "
                        + modColumn.getName());
            }
            if (!modColumn.isKey()) {
                modColumn.setAggregationType(AggregateType.NONE, true);
            }
        }
        ColumnPosition columnPos = modifyColumnOp.getColPos();
        String targetIndexName = modifyColumnOp.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        if (targetIndexName != null && columnPos == null) {
            throw new DdlException("Do not need to specify index name when just modifying column type");
        }

        String indexNameForFindingColumn = targetIndexName;
        if (indexNameForFindingColumn == null) {
            indexNameForFindingColumn = baseIndexName;
        }

        long indexIdForFindingColumn = olapTable.getIndexIdByName(indexNameForFindingColumn);

        // find modified column
        List<Column> schemaForFinding = indexSchemaMap.get(indexIdForFindingColumn);
        String newColName = modColumn.getName();
        boolean hasColPos = (columnPos != null && !columnPos.isFirst());
        boolean found = false;
        boolean typeChanged = false;
        int modColIndex = -1;
        int lastColIndex = -1;
        for (int i = 0; i < schemaForFinding.size(); i++) {
            Column col = schemaForFinding.get(i);
            if (col.getName().equalsIgnoreCase(newColName)) {
                modColIndex = i;
                found = true;
                // Keep idempotent with ModifyColumnOp.validate(): preserve immutable internal VARIANT layout flags.
                modColumn.inheritImmutableVariantProperties(col);
                if (!col.equals(modColumn)) {
                    typeChanged = true;
                    // TODO:the case where columnPos is not empty has not been considered
                    if (columnPos == null && col.getDataType() == PrimitiveType.VARCHAR
                            && modColumn.getDataType() == PrimitiveType.VARCHAR) {
                        ColumnType.checkForTypeLengthChange(col.getType(), modColumn.getType());
                        lightSchemaChange = olapTable.getEnableLightSchemaChange();
                    }
                    if (columnPos == null && col.getDataType().isComplexType()
                            && modColumn.getDataType().isComplexType()) {
                        ColumnType.checkSupportSchemaChangeForComplexType(col.getType(), modColumn.getType(), true);
                        lightSchemaChange = olapTable.getEnableLightSchemaChange();
                    }
                    // variant property-only change (e.g. variant_doc_materialization_min_rows)
                    if (columnPos == null && col.getDataType() == PrimitiveType.VARIANT
                            && modColumn.getDataType() == PrimitiveType.VARIANT) {
                        lightSchemaChange = olapTable.getEnableLightSchemaChange();
                    }
                    if (col.isClusterKey()) {
                        throw new DdlException("Can not modify cluster key column: " + col.getName());
                    }
                }
            }
            if (hasColPos) {
                if (col.getNonShadowName().equalsIgnoreCase(columnPos.getLastCol())) {
                    lastColIndex = i;
                }
            } else {
                // save the last Key position
                if (col.isKey()) {
                    lastColIndex = i;
                }
            }
        }
        // mod col not find
        if (!found) {
            throw new DdlException("Column[" + newColName + "] does not exists");
        }

        // last col not find
        if (hasColPos && lastColIndex == -1) {
            throw new DdlException("Column[" + columnPos.getLastCol() + "] does not exists");
        }

        // sequence col can not change type
        if (KeysType.UNIQUE_KEYS == olapTable.getKeysType() && typeChanged && modColumn.getName()
                .equalsIgnoreCase(olapTable.getSequenceMapCol())) {
            throw new DdlException("Can not alter sequence column[" + modColumn.getName() + "]");
        }

        // check if add to first
        if (columnPos != null && columnPos.isFirst()) {
            lastColIndex = -1;
            hasColPos = true;
        }

        Column oriColumn = schemaForFinding.get(modColIndex);
        // retain old column name
        modColumn.setName(oriColumn.getName());
        modColumn.setUniqueId(oriColumn.getUniqueId());

        if (!modColumn.equals(oriColumn) && oriColumn.isAutoInc() != modColumn.isAutoInc()) {
            throw new DdlException("Can't modify the column["
                + oriColumn.getName() + "]'s auto-increment attribute.");
        }

        // handle the move operation in 'indexForFindingColumn' if has
        if (hasColPos) {
            // move col
            if (lastColIndex > modColIndex) {
                schemaForFinding.add(lastColIndex + 1, modColumn);
                schemaForFinding.remove(modColIndex);
            } else if (lastColIndex < modColIndex) {
                schemaForFinding.remove(modColIndex);
                schemaForFinding.add(lastColIndex + 1, modColumn);
            } else {
                throw new DdlException("Column[" + columnPos.getLastCol() + "] modify position is invalid");
            }
        } else {
            schemaForFinding.set(modColIndex, modColumn);
        }

        // check if column being mod
        if (!modColumn.equals(oriColumn)) {
            // column is mod. we have to mod this column in all indices

            // handle other indices
            // 1 find other indices which contain this column
            List<Long> otherIndexIds = new ArrayList<Long>();
            for (Map.Entry<Long, List<Column>> entry : olapTable.getIndexIdToSchema().entrySet()) {
                if (entry.getKey() == indexIdForFindingColumn) {
                    // skip the index we used to find column. it has been handled before
                    continue;
                }
                List<Column> schema = entry.getValue();
                for (Column column : schema) {
                    String columnName = column.getName();
                    if (column.isMaterializedViewColumn()) {
                        throw new DdlException("Can not modify column contained by mv, mv="
                            + olapTable.getIndexNameById(entry.getKey()));
                    }
                    if (columnName.equalsIgnoreCase(modColumn.getName())) {
                        otherIndexIds.add(entry.getKey());
                        break;
                    }
                }
            }
            for (Long otherIndexId : otherIndexIds) {
                List<Column> otherIndexSchema = indexSchemaMap.get(otherIndexId);
                for (int i = 0; i < otherIndexSchema.size(); i++) {
                    modColIndex = -1;
                    Column otherCol = null;
                    Column col = otherIndexSchema.get(i);
                    String columnName = col.getName();
                    if (col.isMaterializedViewColumn()) {
                        throw new DdlException("Can not modify column contained by mv, mv="
                            + olapTable.getIndexNameById(otherIndexId));
                    }
                    if (!columnName.equalsIgnoreCase(modColumn.getName())) {
                        continue;
                    }
                    modColIndex = i;
                    otherCol = new Column(modColumn);
                    otherCol.setName(col.getName());
                    otherCol.setUniqueId(col.getUniqueId());
                    otherCol.setDefineExpr(col.getDefineExpr());
                    Preconditions.checkState(modColIndex != -1);
                    Preconditions.checkState(otherCol != null);
                    // replace the old column
                    if (KeysType.AGG_KEYS != olapTable.getKeysType()
                            && KeysType.UNIQUE_KEYS != olapTable.getKeysType()) {
                        Column oldCol = otherIndexSchema.get(modColIndex);
                        otherCol.setIsKey(oldCol.isKey());
                        otherCol.setAggregationType(oldCol.getAggregationType(), oldCol.isAggregationTypeImplicit());
                    }
                    if (typeChanged && !lightSchemaChange) {
                        otherCol.setName(SHADOW_NAME_PREFIX + otherCol.getName());
                    }
                    otherIndexSchema.set(modColIndex, otherCol);
                }
            } //  end for other indices
        } // end for handling other indices

        if (typeChanged && !lightSchemaChange) {
            /*
             * In new alter table process (AlterJobV2), any modified columns are treated as new columns.
             * But the modified columns' name does not changed. So in order to distinguish this, we will add
             * a prefix in the name of these modified columns.
             * This prefix only exist during the schema change process. Once the schema change is finished,
             * it will be removed.
             *
             * After adding this prefix, modify a column is just same as 'add' a column.
             *
             * And if the column type is not changed, the same column name is still to the same column type,
             * so no need to add prefix.
             */
            modColumn.setName(SHADOW_NAME_PREFIX + modColumn.getName());
        }
        LOG.info("modify column {} ", modColumn);
        return lightSchemaChange;
    }

    private void processReorderColumn(ReorderColumnsOp reorderColumnsOp, Table externalTable, List<Column> newSchema)
            throws DdlException {
        List<String> orderedColNames = reorderColumnsOp.getColumnsByPos();

        newSchema.clear();
        List<Column> targetIndexSchema = externalTable.getBaseSchema();

        // check and create new ordered column list
        Set<String> colNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (String colName : orderedColNames) {
            Column oneCol = null;
            for (Column column : targetIndexSchema) {
                if (column.getName().equalsIgnoreCase(colName) && column.isVisible()) {
                    oneCol = column;
                    break;
                }
            }
            if (oneCol == null) {
                throw new DdlException("Column[" + colName + "] not exists");
            }
            newSchema.add(oneCol);
            if (colNameSet.contains(colName)) {
                throw new DdlException("Reduplicative column[" + colName + "]");
            } else {
                colNameSet.add(colName);
            }
        }

        if (newSchema.size() != targetIndexSchema.size()) {
            throw new DdlException("Reorder stmt should contains all columns");
        }
    }

    private void processReorderColumn(ReorderColumnsOp reorderColumnsOp, OlapTable olapTable,
                                      Map<Long, LinkedList<Column>> indexSchemaMap) throws DdlException {
        List<String> orderedColNames = reorderColumnsOp.getColumnsByPos();
        String targetIndexName = reorderColumnsOp.getRollupName();
        checkIndexExists(olapTable, targetIndexName);

        String baseIndexName = olapTable.getName();
        checkAssignedTargetIndexName(baseIndexName, targetIndexName);

        if (targetIndexName == null) {
            targetIndexName = baseIndexName;
        }
        long targetIndexId = olapTable.getIndexIdByName(targetIndexName);

        LinkedList<Column> newSchema = new LinkedList<Column>();
        List<Column> targetIndexSchema = indexSchemaMap.get(targetIndexId);
        // When rollup is specified, there is no need to check the order of generated columns.
        // When rollup is not specified and the order of baseIndex needs to be modified, the order needs to be checked.
        if (reorderColumnsOp.getRollupName() == null) {
            checkOrder(targetIndexSchema, orderedColNames);
        }
        // check and create new ordered column list
        Set<String> colNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (String colName : orderedColNames) {
            Column oneCol = null;
            for (Column column : targetIndexSchema) {
                if (column.getName().equalsIgnoreCase(colName) && column.isVisible()) {
                    oneCol = column;
                    break;
                }
            }
            if (oneCol == null) {
                throw new DdlException("Column[" + colName + "] not exists");
            }
            newSchema.add(oneCol);
            if (colNameSet.contains(colName)) {
                throw new DdlException("Reduplicative column[" + colName + "]");
            } else {
                colNameSet.add(colName);
            }
        }
        if (olapTable.getKeysType() == KeysType.UNIQUE_KEYS) {
            for (Column column : targetIndexSchema) {
                if (!column.isVisible()) {
                    newSchema.add(column);
                }
            }
        }
        if (newSchema.size() != targetIndexSchema.size()) {
            throw new DdlException("Reorder stmt should contains all columns");
        }
        // replace the old column list
        indexSchemaMap.put(targetIndexId, newSchema);
    }

    /*
     * Add 'newColumn' to specified index.
     * Modified schema will be saved in 'indexSchemaMap'
     */
    private void addColumnInternal(Column newColumn, ColumnPosition columnPos, List<Column> modIndexSchema,
                                   Set<String> newColNameSet) throws DdlException {
        String newColName = newColumn.getName();
        int posIndex = -1;
        boolean hasPos = (columnPos != null && !columnPos.isFirst());

        if (newColumn.isAutoInc()) {
            throw new DdlException("Can not add auto-increment column " + newColumn.getName());
        }

        for (int i = 0; i < modIndexSchema.size(); i++) {
            Column col = modIndexSchema.get(i);
            if (col.getName().equalsIgnoreCase(newColName)) {
                if (!newColNameSet.contains(newColName)) {
                    // if this is not a base index, we should check if user repeatedly add columns
                    throw new DdlException("Repeatedly add column: " + newColName);
                }
                // this is a base index, and the column we check here is added by previous 'add column clause'
                // in same ALTER stmt.
                // so here we will check if the 2 columns is exactly same. if not, throw exception
                if (!col.equals(newColumn)) {
                    throw new DdlException("Repeatedly add same column with different definition: " + newColName);
                }

                // column already exist, return
                return;
            }

            if (hasPos) {
                // after the field
                if (col.getName().equalsIgnoreCase(columnPos.getLastCol())) {
                    posIndex = i;
                }
            }
        }

        // check if lastCol was found
        if (hasPos && posIndex == -1) {
            throw new DdlException("Column[" + columnPos.getLastCol() + "] does not found");
        }

        // check if add to first
        if (columnPos != null && columnPos.isFirst()) {
            posIndex = -1;
            hasPos = true;
        }

        if (hasPos) {
            // key
            modIndexSchema.add(posIndex + 1, newColumn);
        } else {
            modIndexSchema.add(newColumn);
        }
    }

    /**
     * @param olapTable
     * @param newColumn              Add 'newColumn' to specified index.
     * @param columnPos
     * @param targetIndexId
     * @param baseIndexId
     * @param indexSchemaMap         Modified schema will be saved in 'indexSchemaMap'
     * @param newColNameSet
     * @param ignoreSameColumn
     * @param colUniqueIdSupplierMap
     * @return true: can light schema change, false: cannot
     * @throws DdlException
     */
    private boolean addColumnInternal(OlapTable olapTable, Column newColumn, ColumnPosition columnPos,
                                      long targetIndexId, long baseIndexId,
                                      Map<Long, LinkedList<Column>> indexSchemaMap,
                                      Set<String> newColNameSet, boolean ignoreSameColumn,
                                      Map<Long, IntSupplier> colUniqueIdSupplierMap)
            throws DdlException {

        //only new table generate ColUniqueId, exist table do not.
        boolean lightSchemaChange = olapTable.getEnableLightSchemaChange();
        String newColName = newColumn.getName();

        if (newColumn.isAutoInc()) {
            throw new DdlException("Can not add auto-increment column " + newColumn.getName());
        }
        if (newColumn.getType().isVariantType() && !lightSchemaChange) {
            throw new DdlException("Variant type rely on light schema change, "
                    + "please use light_schema_change = true.");
        }

        // check the validation of aggregation method on column.
        // also fill the default aggregation method if not specified.
        if (KeysType.AGG_KEYS == olapTable.getKeysType()) {
            if (newColumn.isKey() && newColumn.getAggregationType() != null) {
                throw new DdlException("Can not assign aggregation method on key column: " + newColName);
            } else if (null == newColumn.getAggregationType()) {
                newColumn.setIsKey(true);
            } else if (newColumn.getAggregationType() == AggregateType.SUM && newColumn.getDefaultValue() != null
                    && !newColumn.getDefaultValue().equals("0")) {
                throw new DdlException(
                        "The default value of '" + newColName + "' with SUM aggregation function must be zero");
            } else if (olapTable.getDefaultDistributionInfo() instanceof RandomDistributionInfo) {
                if (newColumn.getAggregationType() == AggregateType.REPLACE
                        || newColumn.getAggregationType() == AggregateType.REPLACE_IF_NOT_NULL) {
                    throw new DdlException(
                            "Can not add value column with aggregation type " + newColumn.getAggregationType()
                                    + " for olap table with random distribution : " + newColName);
                }
            }
        } else if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            if (newColumn.getAggregationType() != null && newColumn.isKey()) {
                throw new DdlException(
                        "Can not assign aggregation method" + " on column in Unique data model table: " + newColName);
            }
            if (!newColumn.isKey()) {
                if (olapTable.getEnableUniqueKeyMergeOnWrite()) {
                    newColumn.setAggregationType(AggregateType.NONE, false);
                } else {
                    newColumn.setAggregationType(AggregateType.REPLACE, true);
                }
            }
        } else {
            if (newColumn.getAggregationType() != null && newColumn.isKey()) {
                throw new DdlException(
                        "Can not assign aggregation method" + " on column in Duplicate data model table: "
                                + newColName);
            }
            if (!newColumn.isKey()) {
                if (targetIndexId != -1L
                        && olapTable.getIndexMetaByIndexId(targetIndexId).getKeysType() == KeysType.AGG_KEYS) {
                    throw new DdlException("Please add non-key column on base table directly");
                }
                newColumn.setAggregationType(AggregateType.NONE, true);
            } else if (olapTable.isDuplicateWithoutKey()) {
                throw new DdlException("Duplicate table without keys do not support add key column!");
            }
        }

        if (newColumn.getType().isTimeV2()) {
            throw new DdlException("Time type is not supported for olap table");
        }

        // hll must be used in agg_keys
        if (newColumn.getType().isHllType() && KeysType.AGG_KEYS != olapTable.getKeysType()) {
            throw new DdlException("HLL type column can only be in Aggregation data model table: " + newColName);
        }

        if (newColumn.getAggregationType() == AggregateType.BITMAP_UNION
                && KeysType.AGG_KEYS != olapTable.getKeysType()) {
            throw new DdlException("BITMAP_UNION must be used in AGG_KEYS");
        }

        //type key column do not allow light schema change.
        if (newColumn.isKey()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("newColumn: {}, isKey()==true", newColumn);
            }
            lightSchemaChange = false;
        }

        // check if the new column already exist in base schema.
        // do not support adding new column which already exist in base schema.
        List<Column> baseSchema = olapTable.getBaseSchema(true);
        boolean found = false;
        Column foundColumn = null;
        for (Column column : baseSchema) {
            if (column.getName().equalsIgnoreCase(newColName)) {
                found = true;
                foundColumn = column;
                break;
            }
        }
        if (found) {
            if (newColName.equalsIgnoreCase(Column.DELETE_SIGN)) {
                throw new DdlException("Can not enable batch delete support, already supported batch delete.");
            } else if (newColName.equalsIgnoreCase(Column.SEQUENCE_COL)) {
                throw new DdlException("Can not enable sequence column support, already supported sequence column.");
            } else if (newColName.equalsIgnoreCase(Column.VERSION_COL)) {
                throw new DdlException("Can not enable version column support, already supported version column.");
            } else if (newColName.equalsIgnoreCase(Column.COMMIT_TSO_COL)) {
                throw new DdlException(
                        "Can not enable commit tso column support, already supported commit tso column.");
            } else {
                if (ignoreSameColumn && newColumn.equals(foundColumn)) {
                    //for add columns rpc, allow add same type column.
                } else {
                    throw new DdlException("Can not add column which already exists in base table: " + newColName);
                }
            }
        }

        if (newColumn.getGeneratedColumnInfo() != null) {
            throw new DdlException("Not supporting alter table add generated columns.");
        }

        /*
         * add new column to indexes.
         * UNIQUE:
         *      1. If new column is key, it should be added to all indexes.
         *      2. Else, add the new column to base index and specified rollup index.
         * DUPLICATE:
         *      1. If not specify rollup index, just add it to base index.
         *      2. Else, first add it to specify rollup index. Then if the new column is key, add it to base
         *          index, at the end of all other existing key columns. If new new column is value, add it to
         *          base index by user specified position.
         * AGGREGATION:
         *      1. Add it to base index, as well as specified rollup index.
         */
        if (KeysType.UNIQUE_KEYS == olapTable.getKeysType()) {
            List<Column> modIndexSchema;
            if (newColumn.isKey()) {
                // add key column to unique key table
                // add to all indexes including base and rollup
                for (Map.Entry<Long, LinkedList<Column>> entry : indexSchemaMap.entrySet()) {
                    modIndexSchema = entry.getValue();
                    boolean isBaseIdex = entry.getKey() == baseIndexId;
                    IntSupplier colUniqueIdSupplier = colUniqueIdSupplierMap.get(entry.getKey());
                    int newColumnUniqueId = olapTable.requiresColumnUniqueIds() ? colUniqueIdSupplier.getAsInt()
                            : Column.COLUMN_UNIQUE_ID_INIT_VALUE;
                    checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, isBaseIdex,
                            newColumnUniqueId);
                }
            } else {
                // 1. add to base table
                modIndexSchema = indexSchemaMap.get(baseIndexId);
                IntSupplier baseIndexColUniqueIdSupplier = colUniqueIdSupplierMap.get(baseIndexId);
                int baseIndexNewColumnUniqueId = olapTable.requiresColumnUniqueIds()
                        ? baseIndexColUniqueIdSupplier.getAsInt() : Column.COLUMN_UNIQUE_ID_INIT_VALUE;
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true,
                        baseIndexNewColumnUniqueId);
                if (targetIndexId == -1L) {
                    return lightSchemaChange;
                }
                // 2. add to rollup
                modIndexSchema = indexSchemaMap.get(targetIndexId);
                IntSupplier targetIndexColUniqueIdSupplier = colUniqueIdSupplierMap.get(targetIndexId);
                int rollUpNewColumnUniqueId = olapTable.requiresColumnUniqueIds()
                        ? targetIndexColUniqueIdSupplier.getAsInt() : Column.COLUMN_UNIQUE_ID_INIT_VALUE;
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, false, rollUpNewColumnUniqueId);
            }
        } else if (KeysType.DUP_KEYS == olapTable.getKeysType()) {
            //get baseIndexColUniqueIdSupplier
            IntSupplier baseIndexColUniqueIdSupplier = colUniqueIdSupplierMap.get(baseIndexId);
            int baseIndexNewColumnUniqueId = olapTable.requiresColumnUniqueIds()
                    ? baseIndexColUniqueIdSupplier.getAsInt() : Column.COLUMN_UNIQUE_ID_INIT_VALUE;

            if (targetIndexId == -1L) {
                // add to base index
                List<Column> modIndexSchema = indexSchemaMap.get(baseIndexId);
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true,
                        baseIndexNewColumnUniqueId);
                // no specified target index. return
                return lightSchemaChange;
            } else {
                // add to rollup index
                List<Column> modIndexSchema = indexSchemaMap.get(targetIndexId);
                IntSupplier targetIndexColUniqueIdSupplier = colUniqueIdSupplierMap.get(targetIndexId);
                int rollUpNewColumnUniqueId = olapTable.requiresColumnUniqueIds()
                        ? targetIndexColUniqueIdSupplier.getAsInt() : Column.COLUMN_UNIQUE_ID_INIT_VALUE;
                checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, false, rollUpNewColumnUniqueId);

                if (newColumn.isKey()) {
                    /*
                     * if add column in rollup is key,
                     * then put the column in base table as the last key column
                     */

                    modIndexSchema = indexSchemaMap.get(baseIndexId);
                    checkAndAddColumn(modIndexSchema, newColumn, null, newColNameSet, true, baseIndexNewColumnUniqueId);
                } else {
                    modIndexSchema = indexSchemaMap.get(baseIndexId);
                    checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true,
                            baseIndexNewColumnUniqueId);
                }
            }
        } else {
            // check if has default value. this should be done in Analyze phase
            // 1. add to base index first
            IntSupplier baseIndexColUniqueIdSupplier = colUniqueIdSupplierMap.get(baseIndexId);
            int baseIndexNewColumnUniqueId = olapTable.requiresColumnUniqueIds()
                    ? baseIndexColUniqueIdSupplier.getAsInt() : Column.COLUMN_UNIQUE_ID_INIT_VALUE;
            List<Column> modIndexSchema = indexSchemaMap.get(baseIndexId);
            checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, true, baseIndexNewColumnUniqueId);

            if (targetIndexId == -1L) {
                // no specified target index. return
                return lightSchemaChange;
            }

            // 2. add to rollup index
            IntSupplier targetIndexColUniqueIdSupplier = colUniqueIdSupplierMap.get(targetIndexId);
            int rollUpNewColumnUniqueId = olapTable.requiresColumnUniqueIds()
                    ? targetIndexColUniqueIdSupplier.getAsInt() : Column.COLUMN_UNIQUE_ID_INIT_VALUE;
            modIndexSchema = indexSchemaMap.get(targetIndexId);
            checkAndAddColumn(modIndexSchema, newColumn, columnPos, newColNameSet, false, rollUpNewColumnUniqueId);
        }
        return lightSchemaChange;
    }

    /*
     * add new column to specified index schema('modIndexSchema').
     * if 'isBaseIndex' is true, which means 'modIndexSchema' is base index's schema.
     * so we will not check repeat adding of column.
     * For example, user want to add column k1 to both rollup1 and rollup2 in one alter stmt:
     *      ADD COLUMN k1 int to rollup1,
     *      ADD COLUMN k1 int to rollup2
     * So that k1 will be added to base index 'twice', and we just ignore this repeat adding.
     */
    private void checkAndAddColumn(List<Column> modIndexSchema, Column newColumn, ColumnPosition columnPos,
                                   Set<String> newColNameSet, boolean isBaseIndex, int newColumnUniqueId)
            throws DdlException {
        int posIndex = -1;
        int lastVisibleIdx = -1;
        String newColName = newColumn.getName();
        boolean hasPos = (columnPos != null && !columnPos.isFirst());
        for (int i = 0; i < modIndexSchema.size(); i++) {
            Column col = modIndexSchema.get(i);
            if (col.getName().equalsIgnoreCase(newColName)) {
                if (!isBaseIndex || !newColNameSet.contains(newColName)) {
                    // if this is not a base index, we should check if user repeatedly add columns
                    throw new DdlException("Repeatedly add column: " + newColName);
                }
                // this is a base index, and the column we check here is added by previous 'add column clause'
                // in same ALTER stmt.
                // so here we will check if the 2 columns is exactly same. if not, throw exception
                if (!col.equals(newColumn)) {
                    throw new DdlException("Repeatedly add same column with different definition: " + newColName);
                }

                // column already exist, return
                return;
            }
            if (col.isVisible()) {
                lastVisibleIdx = i;
            }

            if (hasPos) {
                // after the field
                if (col.getName().equalsIgnoreCase(columnPos.getLastCol())) {
                    posIndex = i;
                }
            } else {
                // save the last Key position
                if (col.isKey()) {
                    posIndex = i;
                }
            }
        }

        // check if lastCol was found
        if (hasPos && posIndex == -1) {
            throw new DdlException("Column[" + columnPos.getLastCol() + "] does not found");
        }

        // check if add to first
        if (columnPos != null && columnPos.isFirst()) {
            posIndex = -1;
            hasPos = true;
        }

        // newColumn may add to baseIndex or rollups, so we need copy before change UniqueId
        Column toAddColumn = new Column(newColumn);
        toAddColumn.setUniqueId(newColumnUniqueId);
        if (hasPos) {
            modIndexSchema.add(posIndex + 1, toAddColumn);
        } else if (toAddColumn.isKey()) {
            // key
            modIndexSchema.add(posIndex + 1, toAddColumn);
        } else if (lastVisibleIdx != -1 && lastVisibleIdx < modIndexSchema.size() - 1) {
            // has hidden columns
            modIndexSchema.add(lastVisibleIdx + 1, toAddColumn);
        } else {
            // value
            modIndexSchema.add(toAddColumn);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("newColumn setUniqueId({}), modIndexSchema:{}", newColumnUniqueId, modIndexSchema);
        }
    }

    private void checkIndexExists(OlapTable olapTable, String targetIndexName) throws DdlException {
        if (targetIndexName != null && !olapTable.hasMaterializedIndex(targetIndexName)) {
            throw new DdlException(
                    "Index[" + targetIndexName + "] does not exist in table[" + olapTable.getName() + "]");
        }
    }

    private void checkAssignedTargetIndexName(String baseIndexName, String targetIndexName) throws DdlException {
        // user cannot assign base index to do schema change
        if (targetIndexName != null) {
            if (targetIndexName.equals(baseIndexName)) {
                throw new DdlException("Do not need to assign base index[" + baseIndexName + "] to do schema change");
            }
        }
    }

    static void checkColumnTypeConversion(Column source, Column target) throws DdlException {
        DataType sourceType = DataType.fromCatalogType(source.getType());
        DataType targetType = DataType.fromCatalogType(target.getType());
        if (!CheckCast.check(sourceType, targetType, false, false)) {
            throw new DdlException("Cannot change column '" + source.getNonShadowName()
                    + "' from " + sourceType.toSql() + " to " + targetType.toSql()
                    + ": incompatible cast or aggregate state signature");
        }
    }

    private void createJob(String rawSql, long dbId, OlapTable olapTable, Map<Long, LinkedList<Column>> indexSchemaMap,
            Map<String, String> propertyMap, List<Index> indexes,
            Map<String, List<String>> sequenceMapping) throws UserException {
        if (hasIndexChangeJobOnTable(dbId, olapTable.getId())) {
            throw new UserException(
                    "current table " + olapTable.getName() + " has build index job, schema change is not allowed.");
        }
        checkReplicaCount(olapTable);

        // process properties first
        // for now. properties has 3 options
        // property 1. to specify short key column count.
        // eg.
        //     "indexname1#short_key" = "3"
        //     "indexname2#short_key" = "4"
        Map<Long, Map<String, String>> indexIdToProperties = new HashMap<Long, Map<String, String>>();
        if (propertyMap.size() > 0) {
            for (String key : propertyMap.keySet()) {
                if (key.endsWith(PropertyAnalyzer.PROPERTIES_SHORT_KEY)) {
                    // short key
                    String[] keyArray = key.split("#");
                    if (keyArray.length != 2 || keyArray[0].isEmpty() || !keyArray[1].equals(
                            PropertyAnalyzer.PROPERTIES_SHORT_KEY)) {
                        throw new DdlException("Invalid alter table property: " + key);
                    }

                    HashMap<String, String> prop = new HashMap<String, String>();

                    if (!olapTable.hasMaterializedIndex(keyArray[0])) {
                        throw new DdlException("Index[" + keyArray[0] + "] does not exist");
                    }

                    prop.put(PropertyAnalyzer.PROPERTIES_SHORT_KEY, propertyMap.get(key));
                    indexIdToProperties.put(olapTable.getIndexIdByName(keyArray[0]), prop);
                }
            } // end for property keys
        }

        // for bitmapIndex
        boolean hasIndexChange = false;
        Set<Index> newSet = new HashSet<>(indexes);
        Set<Index> oriSet = new HashSet<>(olapTable.getIndexes());
        if (!newSet.equals(oriSet)) {
            hasIndexChange = true;
        }

        // property 2. bloom filter
        // eg. "bloom_filter_columns" = "k1,k2", "bloom_filter_fpp" = "0.05"
        Set<String> bfColumns = null;
        double bfFpp = 0;
        try {
            bfColumns = PropertyAnalyzer.analyzeBloomFilterColumns(propertyMap,
                    indexSchemaMap.get(olapTable.getBaseIndexId()), olapTable.getKeysType());
            bfFpp = PropertyAnalyzer.analyzeBloomFilterFpp(propertyMap);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // check bloom filter has been changed
        boolean hasBfChange = false;
        Set<String> oriBfColumns = olapTable.getCopiedBfColumns();
        double oriBfFpp = olapTable.getBfFpp();
        if (bfColumns != null) {
            if (bfFpp == 0) {
                // columns: yes, fpp: no
                if (bfColumns.equals(oriBfColumns)) {
                    throw new DdlException("Bloom filter index has no change");
                }

                if (oriBfColumns == null) {
                    bfFpp = FeConstants.default_bloom_filter_fpp;
                } else {
                    bfFpp = oriBfFpp;
                }
            } else {
                // columns: yes, fpp: yes
                if (bfColumns.equals(oriBfColumns) && bfFpp == oriBfFpp) {
                    throw new DdlException("Bloom filter index has no change");
                }
            }

            hasBfChange = true;
        } else {
            if (bfFpp == 0) {
                // columns: no, fpp: no
                bfFpp = oriBfFpp;
            } else {
                // columns: no, fpp: yes
                if (bfFpp == oriBfFpp) {
                    throw new DdlException("Bloom filter index has no change");
                }
                if (oriBfColumns == null) {
                    throw new DdlException("Bloom filter index has no change");
                }

                hasBfChange = true;
            }

            bfColumns = oriBfColumns;
        }

        if (bfColumns != null && bfColumns.isEmpty()) {
            bfColumns = null;
        }
        if (bfColumns == null) {
            bfFpp = 0;
        }

        Index.checkConflict(newSet, bfColumns);

        // property 3: timeout
        long timeoutSecond = PropertyAnalyzer.analyzeTimeout(propertyMap, Config.alter_table_timeout_second);

        TStorageFormat storageFormat = PropertyAnalyzer.analyzeStorageFormat(propertyMap);

        // if not explicitly specified in ALTER statement, use the current storage format of the table
        if (!propertyMap.containsKey("storage_format")) {
            storageFormat = olapTable.getStorageFormat();
        }

        // property store_row_column && row_store_columns
        // eg. "store_row_column" = "true"
        // eg. "row_store_columns" = "k1, k2"
        List<String> rsColumns = Lists.newArrayList();
        boolean storeRowColumn = false;
        try {
            storeRowColumn = PropertyAnalyzer.analyzeStoreRowColumn(propertyMap);
            rsColumns = PropertyAnalyzer.analyzeRowStoreColumns(propertyMap,
                        olapTable.getColumns().stream().map(Column::getName).collect(Collectors.toList()));
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        boolean hasRowStoreChanged = false;
        if (storeRowColumn || rsColumns != null) {
            List<String> oriRowStoreColumns = olapTable.getTableProperty().getCopiedRowStoreColumns();
            // correct the comparison logic for null and empty list
            boolean columnsChanged = false;
            if (rsColumns == null) {
                columnsChanged = oriRowStoreColumns != null;
            } else if (oriRowStoreColumns == null) {
                columnsChanged = true;
            } else {
                columnsChanged = !oriRowStoreColumns.equals(rsColumns);
            }
            // partial row store columns changed, or store_row_column enabled, not supported to disable at present
            if (columnsChanged || (!olapTable.storeRowColumn() && storeRowColumn)) {
                // only support mow and duplicate model
                if (!(olapTable.getKeysType() == KeysType.DUP_KEYS
                        || olapTable.getEnableUniqueKeyMergeOnWrite())) {
                    throw new DdlException("`store_row_column` only support duplicate model or mow model");
                }
                hasRowStoreChanged = true;
            }
        }

        // begin checking each table
        // ATTN: DO NOT change any meta in this loop
        long tableId = olapTable.getId();
        Map<Long, Short> indexIdToShortKeyColumnCount = Maps.newHashMap();
        Map<Long, List<Column>> changedIndexIdToSchema = Maps.newHashMap();
        for (Long alterIndexId : indexSchemaMap.keySet()) {
            // Must get all columns including invisible columns.
            // Because in alter process, all columns must be considered.
            List<Column> originSchema = olapTable.getSchemaByIndexId(alterIndexId, true);
            List<Column> alterSchema = indexSchemaMap.get(alterIndexId);
            Set<Column> needAlterColumns = Sets.newHashSet();

            // 0. check if unchanged
            boolean hasColumnChange = false;
            if (alterSchema.size() != originSchema.size()) {
                hasColumnChange = true;
            } else {
                for (int i = 0; i < alterSchema.size(); i++) {
                    Column alterColumn = alterSchema.get(i);
                    if (!alterColumn.equals(originSchema.get(i))) {
                        needAlterColumns.add(alterColumn);
                        hasColumnChange = true;
                    } else {
                        Column oriColumn = originSchema.get(i);
                        if ((oriColumn.getGeneratedColumnInfo() != null
                                || alterColumn.getGeneratedColumnInfo() != null)
                                        && !oriColumn.getGeneratedColumnInfo().getExprSql()
                                                .equals(alterColumn.getGeneratedColumnInfo().getExprSql())) {
                            throw new DdlException("Not supporting alter table modify generated columns.");
                        }
                    }
                }
            }

            // if has column changed, alter it.
            // else:
            //     if no bf change, no alter
            //     if has bf change, should check
            boolean needAlter = false;
            if (hasColumnChange) {
                needAlter = true;
            } else if (hasBfChange) {
                for (Column alterColumn : alterSchema) {
                    String columnName = alterColumn.getName();

                    boolean isOldBfColumn = false;
                    if (oriBfColumns != null && oriBfColumns.contains(columnName)) {
                        isOldBfColumn = true;
                    }

                    boolean isNewBfColumn = false;
                    if (bfColumns != null && bfColumns.contains(columnName)) {
                        isNewBfColumn = true;
                    }

                    if (isOldBfColumn != isNewBfColumn) {
                        // bf column change
                        needAlter = true;
                    } else if (isOldBfColumn && isNewBfColumn && oriBfFpp != bfFpp) {
                        // bf fpp change
                        needAlter = true;
                    }

                    if (needAlter) {
                        break;
                    }
                }
            } else if (hasIndexChange) {
                needAlter = true;
            } else if (hasRowStoreChanged) {
                needAlter = true;
            } else if (storageFormat == TStorageFormat.V2) {
                if (olapTable.getStorageFormat() != TStorageFormat.V2) {
                    needAlter = true;
                }
            }

            if (!needAlter) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("index[{}] is not changed. ignore", alterIndexId);
                }
                continue;
            }

            if (LOG.isDebugEnabled()) {
                LOG.debug("index[{}] is changed. start checking...", alterIndexId);
            }
            // 1. check order: a) has key; b) value after key
            boolean meetValue = false;
            boolean hasKey = false;
            for (Column column : alterSchema) {
                if (column.isKey() && meetValue) {
                    throw new DdlException(
                            "Invalid column order. value should be after key. index[" + olapTable.getIndexNameById(
                                    alterIndexId) + "]");
                }
                if (!column.isKey()) {
                    meetValue = true;
                } else {
                    hasKey = true;
                }
            }
            if (!hasKey && !olapTable.isDuplicateWithoutKey()) {
                throw new DdlException("No key column left. index[" + olapTable.getIndexNameById(alterIndexId) + "]");
            }

            // 2. check compatible
            for (Column alterColumn : alterSchema) {
                for (Column oriColumn : originSchema) {
                    if (alterColumn.nameEquals(oriColumn.getName(), true /* ignore prefix */)) {
                        if (!alterColumn.equals(oriColumn)) {
                            // 3.1 check type
                            oriColumn.checkSchemaChangeAllowed(alterColumn);
                            // Validate the rewrite before creating shadow tablets or persisting the job.
                            if (!Objects.equals(oriColumn.getType(), alterColumn.getType())) {
                                checkColumnTypeConversion(oriColumn, alterColumn);
                            }
                        }
                    }
                } // end for ori
            } // end for alter

            // 3. check partition key
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            if (partitionInfo.getType() == PartitionType.RANGE || partitionInfo.getType() == PartitionType.LIST) {
                List<Column> partitionColumns = partitionInfo.getPartitionColumns();
                for (Column partitionCol : partitionColumns) {
                    boolean found = false;
                    for (Column alterColumn : alterSchema) {
                        if (alterColumn.nameEquals(partitionCol.getName(), true)) {
                            // 2.1 partition column cannot be modified
                            if (needAlterColumns.contains(alterColumn) && !alterColumn.equals(partitionCol)) {
                                throw new DdlException(
                                        "Can not modify partition column[" + partitionCol.getName() + "]. index["
                                                + olapTable.getIndexNameById(alterIndexId) + "]");
                            }
                            found = true;
                            break;
                        }
                    } // end for alterColumns

                    if (!found && alterIndexId == olapTable.getBaseIndexId()) {
                        // 2.1 partition column cannot be deleted.
                        throw new DdlException(
                                "Partition column[" + partitionCol.getName() + "] cannot be dropped. index["
                                        + olapTable.getIndexNameById(alterIndexId) + "]");
                        // ATTN. partition columns' order also need remaining unchanged.
                        // for now, we only allow one partition column, so no need to check order.
                    }
                } // end for partitionColumns
            }

            // 4. check distribution key:
            DistributionInfo distributionInfo = olapTable.getDefaultDistributionInfo();
            if (distributionInfo.getType() == DistributionInfoType.HASH) {
                List<Column> distributionColumns = ((HashDistributionInfo) distributionInfo).getDistributionColumns();
                for (Column distributionCol : distributionColumns) {
                    boolean found = false;
                    for (Column alterColumn : alterSchema) {
                        if (alterColumn.nameEquals(distributionCol.getName(), true)) {
                            // 3.1 distribution column cannot be modified
                            if (needAlterColumns.contains(alterColumn) && !alterColumn.equals(distributionCol)) {
                                throw new DdlException(
                                        "Can not modify distribution column[" + distributionCol.getName() + "]. index["
                                                + olapTable.getIndexNameById(alterIndexId) + "]");
                            }
                            found = true;
                            break;
                        }
                    } // end for alterColumns

                    if (!found && alterIndexId == olapTable.getBaseIndexId()) {
                        // 2.2 distribution column cannot be deleted.
                        throw new DdlException(
                                "Distribution column[" + distributionCol.getName() + "] cannot be dropped. index["
                                        + olapTable.getIndexNameById(alterIndexId) + "]");
                    }
                } // end for distributionCols
            }

            // 5. calc short key
            short newShortKeyColumnCount = Env.calcShortKeyColumnCount(alterSchema,
                    indexIdToProperties.get(alterIndexId), !olapTable.isDuplicateWithoutKey());
            if (LOG.isDebugEnabled()) {
                LOG.debug("alter index[{}] short key column count: {}", alterIndexId, newShortKeyColumnCount);
            }
            indexIdToShortKeyColumnCount.put(alterIndexId, newShortKeyColumnCount);

            // 6. store the changed columns for edit log
            changedIndexIdToSchema.put(alterIndexId, alterSchema);

            if (LOG.isDebugEnabled()) {
                LOG.debug("schema change[{}-{}-{}] check pass.", dbId, tableId, alterIndexId);
            }
        } // end for indices

        if (changedIndexIdToSchema.isEmpty() && !hasIndexChange && !hasRowStoreChanged) {
            throw new DdlException("Nothing is changed. please check your alter stmt.");
        }

        // create job
        long bufferSize = BufferSizeUtil.getBufferSizeForAlterTable(olapTable, changedIndexIdToSchema.keySet());
        IdGeneratorBuffer idGeneratorBuffer = Env.getCurrentEnv().getIdGeneratorBuffer(bufferSize);
        long jobId = idGeneratorBuffer.getNextId();
        SchemaChangeJobV2 schemaChangeJob =
                AlterJobV2Factory.createSchemaChangeJobV2(rawSql, jobId, dbId, olapTable.getId(), olapTable.getName(),
                        timeoutSecond * 1000);
        schemaChangeJob.setBloomFilterInfo(hasBfChange, bfColumns, bfFpp);
        schemaChangeJob.setAlterIndexInfo(hasIndexChange, indexes);
        schemaChangeJob.setStoreRowColumnInfo(hasRowStoreChanged, storeRowColumn, rsColumns);
        // set storage format of schema change job
        schemaChangeJob.setStorageFormat(storageFormat);
        // set sequence column mapping
        schemaChangeJob.setColumnSeqMapping(sequenceMapping);

        // the following operations are done outside the 'for indices' loop
        // to avoid partial check success

        /*
         * Create schema change job
         * 1. For each index which has been changed, create a SHADOW index,
         *    and save the mapping of origin index to SHADOW index.
         * 2. Create all tablets and replicas of all SHADOW index, add them to tablet inverted index.
         * 3. Change table's state as SCHEMA_CHANGE
         */
        for (Map.Entry<Long, List<Column>> entry : changedIndexIdToSchema.entrySet()) {
            long originIndexId = entry.getKey();
            MaterializedIndexMeta currentIndexMeta = olapTable.getIndexMetaByIndexId(originIndexId);
            // 1. get new schema version/schema version hash, short key column count
            int currentSchemaVersion = currentIndexMeta.getSchemaVersion();
            int newSchemaVersion = currentSchemaVersion + 1;
            // generate schema hash for new index has to generate a new schema hash not equal to current schema hash
            int currentSchemaHash = currentIndexMeta.getSchemaHash();
            int newSchemaHash = Util.generateSchemaHash();
            while (currentSchemaHash == newSchemaHash) {
                newSchemaHash = Util.generateSchemaHash();
            }
            String newIndexName = SHADOW_NAME_PREFIX + olapTable.getIndexNameById(originIndexId);
            short newShortKeyColumnCount = indexIdToShortKeyColumnCount.get(originIndexId);
            long shadowIndexId = idGeneratorBuffer.getNextId();

            // create SHADOW index for each partition
            List<Tablet> addedTablets = Lists.newArrayList();
            for (Partition partition : olapTable.getPartitions()) {
                long partitionId = partition.getId();
                TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(partitionId).getStorageMedium();
                // index state is SHADOW
                MaterializedIndex shadowIndex = new MaterializedIndex(shadowIndexId, IndexState.SHADOW);
                MaterializedIndex originIndex = partition.getIndex(originIndexId);
                ReplicaAllocation replicaAlloc = olapTable.getPartitionInfo().getReplicaAllocation(partitionId);
                Short totalReplicaNum = replicaAlloc.getTotalReplicaNum();
                // All shadow tablets of the same (partition, shadow index) share the same TabletMeta;
                // build it once and bulk-publish to MaterializedIndex.tablets after the per-tablet
                // loop to keep copy-on-write O(n). TabletInvertedIndex registration stays
                // per-iteration because Tablet.addReplica(...) below needs the tablet present
                // in the inverted index.
                // Changelog tables permit only light schema changes, so this shadow index is ordinary.
                TabletMeta shadowTabletMeta = new TabletMeta(dbId, tableId, partitionId, shadowIndexId,
                        newSchemaHash, medium, false /* isChangelog */);
                List<Tablet> shadowTabletsForPartition = Lists.newArrayListWithCapacity(
                        originIndex.getTablets().size());
                TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
                for (Tablet originTablet : originIndex.getTablets()) {
                    long originTabletId = originTablet.getId();
                    long shadowTabletId = idGeneratorBuffer.getNextId();

                    Tablet shadowTablet = EnvFactory.getInstance().createTablet(shadowTabletId);
                    invertedIndex.addTablet(shadowTabletId, shadowTabletMeta);
                    shadowTabletsForPartition.add(shadowTablet);
                    addedTablets.add(shadowTablet);

                    schemaChangeJob.addTabletIdMap(partitionId, shadowIndexId, shadowTabletId, originTabletId);
                    List<Replica> originReplicas = originTablet.getReplicas();

                    int healthyReplicaNum = 0;
                    for (Replica originReplica : originReplicas) {
                        long shadowReplicaId = idGeneratorBuffer.getNextId();
                        long backendId = originReplica.getBackendId();

                        if (originReplica.getState() == Replica.ReplicaState.CLONE
                                || originReplica.getState() == Replica.ReplicaState.DECOMMISSION
                                || originReplica.getState() == ReplicaState.COMPACTION_TOO_SLOW
                                || originReplica.getLastFailedVersion() > 0) {
                            LOG.info("origin replica {} of tablet {} state is {},"
                                            + " and last failed version is {}, skip creating shadow replica",
                                    originReplica.getId(), originReplica, originReplica.getState(),
                                    originReplica.getLastFailedVersion());
                            continue;
                        }
                        Preconditions.checkState(originReplica.getState() == ReplicaState.NORMAL,
                                originReplica.getState());
                        ReplicaContext context = new ReplicaContext();
                        context.replicaId = shadowReplicaId;
                        context.backendId = backendId;
                        context.state = ReplicaState.ALTER;
                        context.version = Partition.PARTITION_INIT_VERSION;
                        context.schemaHash = newSchemaHash;
                        context.dbId = dbId;
                        context.tableId = tableId;
                        context.partitionId = partitionId;
                        context.indexId = shadowIndexId;
                        context.originReplica = originReplica;
                        // replica's init state is ALTER, so that tablet report process will ignore its report
                        Replica shadowReplica = EnvFactory.getInstance().createReplica(context);
                        shadowTablet.addReplica(shadowReplica);
                        healthyReplicaNum++;
                    }

                    if (healthyReplicaNum < totalReplicaNum / 2 + 1) {
                        /*
                         * TODO(cmy): This is a bad design.
                         * Because in the schema change job, we will only send tasks to the shadow replicas
                         * that have been created, without checking whether the quorum of replica number are satisfied.
                         * This will cause the job to fail until we find that the quorum of replica number
                         * is not satisfied until the entire job is done.
                         * So here we check the replica number strictly and do not allow to submit the job
                         * if the quorum of replica number is not satisfied.
                         */
                        for (Tablet tablet : addedTablets) {
                            Env.getCurrentInvertedIndex().deleteTablet(tablet.getId());
                        }
                        throw new DdlException(
                                "tablet " + originTabletId + " has few healthy replica: " + healthyReplicaNum);
                    }
                }

                // Bulk-publish all shadow tablets for this partition in one copy-on-write.
                shadowIndex.appendTablets(shadowTabletsForPartition);

                schemaChangeJob.addPartitionShadowIndex(partitionId, shadowIndexId, shadowIndex);
            } // end for partition
            schemaChangeJob.addIndexSchema(shadowIndexId, originIndexId, newIndexName, newSchemaVersion, newSchemaHash,
                    newShortKeyColumnCount, entry.getValue());
        } // end for index

        // set table state
        olapTable.setState(OlapTableState.SCHEMA_CHANGE);

        // 2. add schemaChangeJob
        addAlterJobV2(schemaChangeJob);

        // 3. write edit log
        Env.getCurrentEnv().getEditLog().logAlterJob(schemaChangeJob);
        LOG.info("finished to create schema change job: {}", schemaChangeJob.getJobId());
    }

    @Override
    protected void runAfterCatalogReady() {
        if (cycleCount >= CYCLE_COUNT_TO_CHECK_EXPIRE_SCHEMA_CHANGE_JOB) {
            clearFinishedOrCancelledSchemaChangeJobV2();
            clearExpireFinishedOrCancelledIndexChangeJobs();
            super.runAfterCatalogReady();
            cycleCount = 0;
        }
        runAlterJobV2();
        submitPendingIndexBuilds();
        runIndexChangeJob();
        cycleCount++;
    }

    private void runAlterJobV2() {
        if (Config.forbid_running_alter_job) {
            return;
        }
        runnableSchemaChangeJobV2.values().forEach(alterJobsV2 -> {
            if (!alterJobsV2.isDone() && !activeSchemaChangeJobsV2.containsKey(alterJobsV2.getJobId())
                    && activeSchemaChangeJobsV2.size() < MAX_ACTIVE_SCHEMA_CHANGE_JOB_V2_SIZE) {
                if (FeConstants.runningUnitTest) {
                    alterJobsV2.run();
                } else {
                    schemaChangeThreadPool.submit(() -> {
                        if (activeSchemaChangeJobsV2.putIfAbsent(alterJobsV2.getJobId(), alterJobsV2) == null) {
                            try {
                                alterJobsV2.run();
                            } finally {
                                activeSchemaChangeJobsV2.remove(alterJobsV2.getJobId());
                            }
                        }
                    });
                }
            }
        });
    }

    private void runIndexChangeJob() {
        runnableIndexChangeJob.values().forEach(indexChangeJob -> {
            if (!indexChangeJob.isDone() && !activeIndexChangeJob.containsKey(indexChangeJob.getJobId())
                    && activeIndexChangeJob.size() < MAX_ACTIVE_SCHEMA_CHANGE_JOB_V2_SIZE) {
                if (FeConstants.runningUnitTest) {
                    indexChangeJob.run();
                } else {
                    schemaChangeThreadPool.submit(() -> {
                        if (activeIndexChangeJob.putIfAbsent(
                                    indexChangeJob.getJobId(), indexChangeJob) == null) {
                            try {
                                indexChangeJob.run();
                            } finally {
                                activeIndexChangeJob.remove(indexChangeJob.getJobId());
                            }
                        }
                    });
                }
            }

            if (indexChangeJob.isDone()) {
                clearPendingIndexBuild(indexChangeJob);
                runnableIndexChangeJob.remove(indexChangeJob.getJobId());
            }
        });
    }

    private void changeTableState(long dbId, long tableId, OlapTableState olapTableState) {
        try {
            Database db = Env.getCurrentInternalCatalog().getDbOrMetaException(dbId);
            OlapTable olapTable = (OlapTable) db.getTableOrMetaException(tableId, Table.TableType.OLAP);
            olapTable.writeLockOrMetaException();
            try {
                if (olapTable.getState() == olapTableState) {
                    return;
                } else if (olapTable.getState() == OlapTableState.SCHEMA_CHANGE) {
                    olapTable.setState(olapTableState);
                }
            } finally {
                olapTable.writeUnlock();
            }
        } catch (MetaNotFoundException e) {
            LOG.warn("[INCONSISTENT META] changing table status failed after schema change job done", e);
        }
    }

    public Map<Long, IndexChangeJob> getIndexChangeJobs() {
        return indexChangeJobs;
    }

    public List<List<Comparable>> getAllIndexChangeJobInfos() {
        List<List<Comparable>> indexChangeJobInfos = new LinkedList<>();
        for (IndexChangeJob indexChangeJob : ImmutableList.copyOf(indexChangeJobs.values())) {
            // no need to check priv here. This method is only called in show proc stmt,
            // which already check the ADMIN priv.
            indexChangeJob.getInfo(indexChangeJobInfos);
        }

        // sort by "JobId", "TableName", "PartitionName", "CreateTime", "FinishTime"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4);
        indexChangeJobInfos.sort(comparator);
        return indexChangeJobInfos;
    }

    public List<List<Comparable>> getAllIndexChangeJobInfos(Database db) {
        List<List<Comparable>> indexChangeJobInfos = new LinkedList<>();
        for (IndexChangeJob indexChangeJob : ImmutableList.copyOf(indexChangeJobs.values())) {
            if (indexChangeJob.getDbId() != db.getId()) {
                continue;
            }
            indexChangeJob.getInfo(indexChangeJobInfos);
        }


        // sort by "JobId", "TableName", "PartitionName", "CreateTime", "FinishTime"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4);
        indexChangeJobInfos.sort(comparator);
        return indexChangeJobInfos;
    }

    public List<List<Comparable>> getAllAlterJobInfos() {
        List<List<Comparable>> schemaChangeJobInfos = new LinkedList<>();
        for (AlterJobV2 alterJob : ImmutableList.copyOf(alterJobsV2.values())) {
            // no need to check priv here. This method is only called in show proc stmt,
            // which already check the ADMIN priv.
            alterJob.getInfo(schemaChangeJobInfos);
        }

        // sort by "JobId", "PartitionName", "CreateTime", "FinishTime", "IndexName", "IndexState"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4, 5);
        schemaChangeJobInfos.sort(comparator);
        return schemaChangeJobInfos;
    }

    @Override
    public List<List<Comparable>> getAlterJobInfosByDb(Database db) {
        List<List<Comparable>> schemaChangeJobInfos = new LinkedList<>();
        getAlterJobV2Infos(db, schemaChangeJobInfos);

        // sort by "JobId", "PartitionName", "CreateTime", "FinishTime", "IndexName", "IndexState"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4, 5);
        schemaChangeJobInfos.sort(comparator);
        return schemaChangeJobInfos;
    }

    private void getAlterJobV2Infos(Database db, List<AlterJobV2> alterJobsV2,
                                    List<List<Comparable>> schemaChangeJobInfos) {
        ConnectContext ctx = ConnectContext.get();
        for (AlterJobV2 alterJob : alterJobsV2) {
            if (alterJob.getDbId() != db.getId()) {
                continue;
            }
            if (ctx != null) {
                if (!Env.getCurrentEnv().getAccessManager()
                        .checkTblPriv(ctx, InternalCatalog.INTERNAL_CATALOG_NAME, db.getFullName(),
                                alterJob.getTableName(), PrivPredicate.ALTER)) {
                    continue;
                }
            }
            alterJob.getInfo(schemaChangeJobInfos);
        }
    }

    private void getAlterJobV2Infos(Database db, List<List<Comparable>> schemaChangeJobInfos) {
        getAlterJobV2Infos(db, ImmutableList.copyOf(alterJobsV2.values()), schemaChangeJobInfos);
    }

    @Override
    public void process(String rawSql, List<AlterOp> alterOps, Database db,
                        OlapTable olapTable)
            throws UserException {
        olapTable.writeLockOrDdlException();
        try {
            olapTable.checkNormalStateForAlter();
            //alterClauses can or cannot light schema change
            boolean lightSchemaChange = true;
            boolean lightIndexChange = false;
            // A clause needs a heavy schema change job (a column or property change that can not be light, or
            // an index that has to be built for the existing data). The light index change path can not run it.
            boolean requiresHeavyChange = false;
            boolean buildIndexChange = false;

            // index id -> index schema
            Map<Long, LinkedList<Column>> indexSchemaMap = new HashMap<>();

            // The deprecated session variable decides how an ADD INDEX without a BUILD clause runs.
            boolean enableAddIndexForNewData = true;
            try {
                ConnectContext context = ConnectContext.get();
                if (context != null && context.getSessionVariable() != null) {
                    enableAddIndexForNewData = context.getSessionVariable().isEnableAddIndexForNewData();
                }
            } catch (Exception e) {
                LOG.warn("Failed to get session variable enable_add_index_for_new_data, "
                        + "using default value: false", e);
            }

            //for multi add columns clauses
            //index id -> index col_unique_id supplier
            Map<Long, IntSupplier> colUniqueIdSupplierMap = new HashMap<>();
            for (Map.Entry<Long, List<Column>> entry : olapTable.getIndexIdToSchema(true, true).entrySet()) {
                indexSchemaMap.put(entry.getKey(), new LinkedList<>(entry.getValue()));

                IntSupplier colUniqueIdSupplier = null;
                if (olapTable.requiresColumnUniqueIds()) {
                    colUniqueIdSupplier = new IntSupplier() {
                        public int pendingMaxColUniqueId = olapTable.getIndexMetaByIndexId(entry.getKey())
                                .getMaxColUniqueId();
                        public long indexId = entry.getKey();

                        @Override
                        public int getAsInt() {
                            pendingMaxColUniqueId++;
                            if (LOG.isDebugEnabled()) {
                                LOG.debug("index id:{}, pendingMaxColUniqueId:{}", indexId, pendingMaxColUniqueId);
                            }
                            return pendingMaxColUniqueId;
                        }
                    };
                }
                colUniqueIdSupplierMap.put(entry.getKey(), colUniqueIdSupplier);
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("in process indexSchemaMap:{}", indexSchemaMap);
            }

            List<Index> newIndexes = olapTable.getCopiedIndexes();
            List<Index> alterIndexes = new ArrayList<>();
            Map<Long, Set<String>> indexOnPartitions = new HashMap<>();
            boolean isDropIndex = false;
            Map<String, String> propertyMap = new HashMap<>();
            Map<String, List<String>> sequenceMapping = olapTable.getColumnSeqMapping() == null ? new HashMap<>()
                    : new HashMap<>(olapTable.getColumnSeqMapping());

            Map<String, String> sequenceMappingSettings = new HashMap<>();
            for (AlterOp alterOp : alterOps) {
                if (alterOp.getProperties() != null) {
                    alterOp.getProperties().entrySet().stream().filter(
                                    entry -> entry.getKey().startsWith(PropertyAnalyzer.PROPERTIES_SEQUENCE_MAPPING))
                            .forEach(entry -> sequenceMappingSettings.put(entry.getKey(), entry.getValue()));
                }
            }
            if (olapTable.hasRowTtl() && !sequenceMappingSettings.isEmpty()) {
                throw new DdlException(PropertyAnalyzer.ROW_TTL_SEQUENCE_COLUMN_CONFLICT);
            }

            // Resolve how each ADD INDEX runs before any clause below touches table metadata.
            Map<CreateIndexOp, AddIndexPath> addIndexPaths = resolveAddIndexPaths(alterOps, olapTable,
                    enableAddIndexForNewData, storagePolicyChanges.containsKey(olapTable.getId()));
            List<Index> indexesToBuild = new ArrayList<>();

            boolean addsValuesIndex = alterOps.stream().anyMatch(op -> op instanceof CreateIndexOp
                    && ((CreateIndexOp) op).getIndex().isVariantValuesIndex());
            if (addsValuesIndex) {
                if (addIndexPaths.entrySet().stream().anyMatch(entry -> entry.getKey().getIndex().isVariantValuesIndex()
                        && entry.getValue() != AddIndexPath.LIGHT)) {
                    throw new DdlException("ADD VARIANT values index requires enable_light_index_change=true"
                            + " and either BUILD DEFERRED or enable_add_index_for_new_data=true");
                }
                // A heavy change rewrites historical data. Keep new-data-only ADD on the light index path,
                // and reject before other clauses can mutate table metadata (for example bloom filter columns).
                if (alterOps.stream().anyMatch(op -> !(op instanceof CreateIndexOp))) {
                    throw new DdlException("ADD VARIANT values index can not be combined with other schema changes");
                }
            }

            // A light DROP INDEX publishes the index metadata before it submits its delete jobs. Run the checks
            // that can reject those jobs before any clause below touches table metadata (processDropColumn
            // updates the bloom filter columns in place), so a rejected statement leaves the table unchanged.
            checkLightDropIndexPreconditions(db, olapTable, alterOps, enableAddIndexForNewData,
                    addIndexPaths.containsValue(AddIndexPath.LIGHT)
                            || addIndexPaths.containsValue(AddIndexPath.LIGHT_AND_BUILD));
            // DROP INDEX ... PARTITION only submits partition scoped index jobs: that path ignores every other
            // clause, and both the light index path and other partition scoped drops would apply its index to
            // the wrong partitions. So it has to be the only clause of its statement.
            if (alterOps.size() > 1 && alterOps.stream().anyMatch(
                    alterOp -> alterOp instanceof DropIndexOp && ((DropIndexOp) alterOp).hasPartitionSpec())) {
                throw new DdlException("DROP INDEX on partitions can not be combined with other clauses in one"
                        + " ALTER statement, please run them in separate statements.");
            }

            for (AlterOp alterOp : alterOps) {
                Map<String, String> properties = alterOp.getProperties();
                // alter table properties
                if (properties != null) {
                    if (propertyMap.isEmpty()) {
                        propertyMap.putAll(properties);
                    } else {
                        throw new DdlException("reduplicated PROPERTIES");
                    }

                    // modification of colocate property is handle alone.
                    // And because there should be only one colocate property modification clause in stmt,
                    // so just return after finished handling.
                    if (properties.containsKey(PropertyAnalyzer.PROPERTIES_COLOCATE_WITH)) {
                        String colocateGroup = properties.get(PropertyAnalyzer.PROPERTIES_COLOCATE_WITH);
                        Env.getCurrentEnv().modifyTableColocate(db, olapTable, colocateGroup, false, null);
                        return;
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_DISTRIBUTION_TYPE)) {
                        String distributionType = properties.get(PropertyAnalyzer.PROPERTIES_DISTRIBUTION_TYPE);
                        if (!distributionType.equalsIgnoreCase("random")) {
                            throw new DdlException(
                                "Only support modifying distribution type of table from" + " hash to random");
                        }
                        Env.getCurrentEnv().convertDistributionType(db, olapTable);
                        return;
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_SEND_CLEAR_ALTER_TASK)) {
                        /*
                         * This is only for fixing bug when upgrading Doris from 0.9.x to 0.10.x.
                         */
                        sendClearAlterTask(db, olapTable);
                        return;
                    } else if (DynamicPartitionUtil.checkDynamicPartitionPropertiesExist(properties)) {
                        DynamicPartitionUtil.checkDynamicPartitionPropertyKeysValid(properties);
                        if (olapTable.getPartitionRetentionCount() > 0) {
                            throw new DdlException("Can not use partition.retention_count and "
                                    + "dynamic_partition properties at the same time");
                        }
                        if (!olapTable.dynamicPartitionExists()) {
                            try {
                                DynamicPartitionUtil.checkInputDynamicPartitionProperties(properties,
                                        olapTable);
                            } catch (DdlException e) {
                                // This table is not a dynamic partition table
                                // and didn't supply all dynamic partition properties
                                throw new DdlException("Table " + db.getFullName() + "." + olapTable.getName()
                                    + " is not a dynamic partition table." + " Use command `HELP ALTER TABLE` "
                                    + "to see how to change a normal table to a dynamic partition table.");
                            }
                        }
                        Env.getCurrentEnv().modifyTableDynamicPartition(db, olapTable, properties);
                        return;
                    } else if (properties.containsKey(
                            "default." + PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION)) {
                        Preconditions.checkNotNull(
                                properties.get("default." + PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION));
                        Env.getCurrentEnv().modifyTableDefaultReplicaAllocation(db, olapTable, properties);
                        return;
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION)) {
                        Env.getCurrentEnv().modifyTableReplicaAllocation(db, olapTable, properties);
                        return;
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY)) {
                        olapTable.setStoragePolicy(properties.get(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY));
                        return;
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_LIGHT_SCHEMA_CHANGE)) {
                        lightSchemaChange = Boolean.parseBoolean(
                            properties.get(PropertyAnalyzer.PROPERTIES_ENABLE_LIGHT_SCHEMA_CHANGE));
                        if (Objects.equals(olapTable.getEnableLightSchemaChange(), lightSchemaChange)) {
                            return;
                        }
                        if (!lightSchemaChange) {
                            throw new DdlException("Can not alter light_schema_change from true to false currently");
                        }
                        enableLightSchemaChange(db, olapTable);
                        return;
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_STORE_ROW_COLUMN)
                            || properties.containsKey(PropertyAnalyzer.PROPERTIES_ROW_STORE_COLUMNS)) {
                        String value = properties.get(PropertyAnalyzer.PROPERTIES_STORE_ROW_COLUMN);
                        if (value != null && value.equalsIgnoreCase("false")) {
                            throw new DdlException("Can not alter store_row_column from true to false currently");
                        }
                        if (!olapTable.storeRowColumn()) {
                            Column rowColumn = ColumnDefinition
                                    .newRowStoreColumnDefinition(null).translateToCatalogStyle();
                            int maxColUniqueId = olapTable
                                    .getIndexMetaByIndexId(olapTable.getBaseIndexId()).getMaxColUniqueId();
                            rowColumn.setUniqueId(maxColUniqueId + 1);
                            indexSchemaMap.get(olapTable.getBaseIndexId()).add(rowColumn);
                        }
                    } else if (properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM)) {
                        Env.getCurrentEnv().modifyTableProperties(db, olapTable, properties);
                        return;
                    }
                }

                // the following operations can not be done when there are temp partitions exist.
                if (olapTable.existTempPartitions()) {
                    throw new DdlException("Can not alter table when there are temp partitions in table");
                }

                if (alterOp instanceof AddColumnOp) {
                    // add column
                    processAddSequenceMapping(sequenceMapping, olapTable, sequenceMappingSettings,
                            Lists.newArrayList(((AddColumnOp) alterOp).getColumn()));
                    boolean clauseCanLightSchemaChange = processAddColumn((AddColumnOp) alterOp, olapTable,
                            indexSchemaMap, colUniqueIdSupplierMap);
                    if (!clauseCanLightSchemaChange) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                    // TODO sequence mapping do not support light schema yet
                    if (olapTable.hasColumnSeqMapping() || !sequenceMapping.isEmpty()) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                } else if (alterOp instanceof AddColumnsOp) {
                    // add columns
                    processAddSequenceMapping(sequenceMapping, olapTable, sequenceMappingSettings,
                            ((AddColumnsOp) alterOp).getColumns());
                    boolean clauseCanLightSchemaChange = processAddColumns((AddColumnsOp) alterOp, olapTable,
                            indexSchemaMap, false, colUniqueIdSupplierMap);
                    if (!clauseCanLightSchemaChange) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                    // TODO sequence mapping do not support light schema yet
                    if (olapTable.hasColumnSeqMapping() || !sequenceMapping.isEmpty()) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                } else if (alterOp instanceof DropColumnOp) {
                    // drop column and drop indexes on this column
                    processDropSequenceMapping(sequenceMapping, ((DropColumnOp) alterOp).getColName());
                    boolean clauseCanLightSchemaChange = processDropColumn((DropColumnOp) alterOp, olapTable,
                            indexSchemaMap, newIndexes);
                    if (!clauseCanLightSchemaChange) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                    // TODO sequence mapping do not support light schema yet
                    if (olapTable.hasColumnSeqMapping() || !sequenceMapping.isEmpty()) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                } else if (alterOp instanceof ModifyColumnOp) {
                    // modify column
                    boolean clauseCanLightSchemaChange = processModifyColumn((ModifyColumnOp) alterOp,
                            olapTable, indexSchemaMap);
                    if (!clauseCanLightSchemaChange) {
                        lightSchemaChange = false;
                        requiresHeavyChange = true;
                    }
                } else if (alterOp instanceof ReorderColumnsOp) {
                    // reorder column
                    processReorderColumn((ReorderColumnsOp) alterOp, olapTable, indexSchemaMap);
                    lightSchemaChange = false;
                    requiresHeavyChange = true;
                } else if (alterOp instanceof ModifyTablePropertiesOp) {
                    // modify table properties
                    // do nothing, properties are already in propertyMap
                    lightSchemaChange = false;
                    requiresHeavyChange = true;
                } else if (alterOp instanceof CreateIndexOp) {
                    CreateIndexOp createIndexOp = (CreateIndexOp) alterOp;
                    Index index = createIndexOp.getIndex();
                    if (processAddIndex(createIndexOp, olapTable, newIndexes)) {
                        return;
                    }
                    lightSchemaChange = false;

                    AddIndexPath addIndexPath = addIndexPaths.get(createIndexOp);
                    if (addIndexPath == AddIndexPath.HEAVY) {
                        // The index has to be built for the existing data as well.
                        requiresHeavyChange = true;
                    } else {
                        alterIndexes.add(index);
                        isDropIndex = false;
                        lightIndexChange = true;
                        if (addIndexPath == AddIndexPath.LIGHT_AND_BUILD) {
                            indexesToBuild.add(index);
                        }
                    }
                } else if (alterOp instanceof BuildIndexOp) {
                    // SNII BUILD can rebuild resident indexes from the same container.
                    if (olapTable.getIndexes().stream().anyMatch(Index::isVariantValuesIndex)) {
                        throw new DdlException("BUILD INDEX is not supported on a table with a VARIANT values index");
                    }
                    BuildIndexOp buildIndexOp = (BuildIndexOp) alterOp;
                    IndexDefinition indexDef = buildIndexOp.getIndexDef();
                    Index index = buildIndexOp.getIndex();

                    for (Column column : olapTable.getBaseSchema()) {
                        if (!column.getType().isVariantType()) {
                            continue;
                        }
                        // variant type column can not support for building index
                        for (String indexColumn : index.getColumns()) {
                            if (column.getName().equalsIgnoreCase(indexColumn)) {
                                throw new DdlException("BUILD INDEX operation failed: The "
                                    + indexDef.getIndexName() + " index can not be built on the "
                                    + indexColumn + " column, because it is a variant type column.");
                            }
                        }
                    }

                    if (indexDef.getPartitionNames().isEmpty()) {
                        indexOnPartitions.put(index.getIndexId(), olapTable.getPartitionNames());
                    } else {
                        indexOnPartitions.put(
                                index.getIndexId(), new HashSet<>(indexDef.getPartitionNames()));
                    }

                    alterIndexes.add(index);
                    buildIndexChange = true;
                    lightSchemaChange = false;
                } else if (alterOp instanceof DropIndexOp) {
                    DropIndexOp dropIndexOp = (DropIndexOp) alterOp;

                    if (dropIndexOp.hasPartitionSpec()) {
                        // DROP INDEX ON PARTITION: only delete physical index files,
                        // do not modify table-level index metadata.
                        List<Index> existedIndexes = olapTable.getIndexes();
                        Index found = null;
                        for (Index existedIdx : existedIndexes) {
                            if (existedIdx.getIndexName().equalsIgnoreCase(dropIndexOp.getIndexName())) {
                                found = existedIdx;
                                break;
                            }
                        }
                        if (found == null) {
                            if (dropIndexOp.isSetIfExists()) {
                                LOG.info("drop index[{}] which does not exist on table[{}]",
                                        dropIndexOp.getIndexName(), olapTable.getName());
                                return;
                            }
                            throw new DdlException("index " + dropIndexOp.getIndexName() + " does not exist");
                        }
                        if (found.isVariantValuesIndex()) {
                            throw new DdlException(
                                    "DROP INDEX is not supported for a VARIANT values index");
                        }
                        if (found.getIndexType() != IndexType.INVERTED) {
                            throw new DdlException(
                                    "Only inverted index supports DROP INDEX ON PARTITION");
                        }
                        // For a VARIANT column the BE finds only values indexes under the root column, so a
                        // partition drop of any other index on it would finish without deleting anything.
                        for (String indexColumn : found.getColumns()) {
                            Column column = olapTable.getColumn(indexColumn);
                            if (column != null && column.getType().isVariantType()) {
                                throw new DdlException("DROP INDEX ON PARTITION is not supported for index "
                                        + found.getIndexName() + " on VARIANT column " + column.getName());
                            }
                        }
                        if (!olapTable.isPartitionedTable()) {
                            throw new DdlException("table " + olapTable.getName()
                                    + " is not partitioned, cannot drop index with partitions");
                        }
                        Set<String> specifiedPartitions = new HashSet<>(dropIndexOp.getPartitionNames());
                        for (String partName : specifiedPartitions) {
                            Partition partition = olapTable.getPartition(partName);
                            if (partition == null) {
                                throw new DdlException("partition " + partName + " does not exist");
                            }
                            checkPartitionHoldsOnlyLocalData(olapTable, partition);
                        }

                        alterIndexes.add(found);
                        indexOnPartitions.put(found.getIndexId(), specifiedPartitions);
                        isDropIndex = true;
                        buildIndexChange = true;
                        lightSchemaChange = false;
                    } else {
                        // Original full-table DROP INDEX logic
                        if (processDropIndex(dropIndexOp, olapTable, newIndexes)) {
                            return;
                        }
                        lightSchemaChange = false;

                        List<Index> existedIndexes = olapTable.getIndexes();
                        Index found = null;
                        for (Index existedIdx : existedIndexes) {
                            if (existedIdx.getIndexName().equalsIgnoreCase(dropIndexOp.getIndexName())) {
                                found = existedIdx;
                                break;
                            }
                        }
                        if (found != null && isLightDropIndexSupported(found, enableAddIndexForNewData)) {
                            alterIndexes.add(found);
                            isDropIndex = true;
                            lightIndexChange = true;
                        }
                    }
                } else {
                    Preconditions.checkState(false);
                }
            } // end for alter clauses

            PropertyAnalyzer.validateVariantTable(olapTable.getVariantEscapeDotsInKeys(),
                    indexSchemaMap.values().stream().flatMap(Collection::stream).collect(Collectors.toList()),
                    newIndexes);

            if (LOG.isDebugEnabled()) {
                LOG.debug("table: {}({}), lightSchemaChange: {}, lightIndexChange: {},"
                        + " buildIndexChange: {}, indexSchemaMap:{}",
                        olapTable.getName(), olapTable.getId(), lightSchemaChange,
                        lightIndexChange, buildIndexChange, indexSchemaMap);
            }

            // The light index change path only publishes the new schema and submits index delete jobs. When a
            // clause also needs a heavy schema change, the whole statement runs as a heavy schema change job,
            // which applies the index changes as well.
            boolean useLightIndexChange = Config.enable_light_index_change && lightIndexChange
                    && !requiresHeavyChange;
            if (addsValuesIndex && !useLightIndexChange) {
                throw new DdlException("ADD VARIANT values index supports only light index changes for new data");
            }
            if (olapTable.hasChangelog() && !(lightSchemaChange || useLightIndexChange)) {
                throw new DdlException("only support light schema change operator when use table with changelog");
            }

            if (lightSchemaChange) {
                long jobId = Env.getCurrentEnv().getNextId();
                //for schema change add/drop value column optimize, direct modify table meta.
                modifyTableLightSchemaChange(rawSql, db, olapTable, indexSchemaMap, newIndexes,
                        null, isDropIndex, jobId, false, propertyMap);
            } else if (useLightIndexChange) {
                Index.checkConflict(newIndexes, olapTable.getCopiedBfColumns());
                long jobId = Env.getCurrentEnv().getNextId();
                // For light index changes, directly modify table metadata first.
                modifyTableLightSchemaChange(rawSql, db, olapTable, indexSchemaMap, newIndexes,
                        alterIndexes, isDropIndex, jobId, false, propertyMap,
                        indexesToBuild.stream().map(Index::getIndexId).collect(Collectors.toList()));
                if (!indexesToBuild.isEmpty()) {
                    recordPendingIndexBuild(db.getId(), olapTable, indexesToBuild);
                    submitBuildJobs(db, olapTable, indexSchemaMap, indexesToBuild);
                }
            } else if (buildIndexChange) {
                if (alterIndexes.isEmpty()) {
                    throw new DdlException("Altered index is empty. please check your alter stmt.");
                }
                // BUILD INDEX and DROP INDEX ... PARTITION run only as index change jobs.
                if (!Config.enable_light_index_change) {
                    throw new DdlException("BUILD INDEX and DROP INDEX ... PARTITION require"
                            + " enable_light_index_change=true");
                }
                buildOrDeleteTableInvertedIndices(db, olapTable, indexSchemaMap,
                        alterIndexes, indexOnPartitions, isDropIndex);
            } else {
                createJob(rawSql, db.getId(), olapTable, indexSchemaMap, propertyMap, newIndexes, sequenceMapping);
            }
        } finally {
            olapTable.writeUnlock();
        }
    }

    @Override
    public void processForNereids(String rawSql, List<AlterCommand> alterCommands, Database db,
                               OlapTable olapTable) throws UserException {
        // TODO: convert alterClauses to alterSystemCommands for schema change
    }


    private void enableLightSchemaChange(Database db, OlapTable olapTable) throws DdlException {
        final AlterLightSchChangeHelper alterLightSchChangeHelper = new AlterLightSchChangeHelper(db, olapTable);
        try {
            alterLightSchChangeHelper.enableLightSchemaChange();
        } catch (IllegalStateException e) {
            throw new DdlException(String.format("failed to enable light schema change for table %s.%s",
                    db.getFullName(), olapTable.getName()), e);
        }
    }

    public void replayAlterLightSchChange(AlterLightSchemaChangeInfo info) throws MetaNotFoundException {
        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(), TableType.OLAP);
        olapTable.writeLock();
        final AlterLightSchChangeHelper alterLightSchChangeHelper = new AlterLightSchChangeHelper(db, olapTable);
        try {
            alterLightSchChangeHelper.updateTableMeta(info);
        } catch (IllegalStateException e) {
            LOG.warn("failed to replay alter light schema change", e);
        } finally {
            olapTable.writeUnlock();
        }
    }

    @Override
    public void processExternalTable(List<AlterOp> alterOps, Database db, Table externalTable)
            throws UserException {
        externalTable.writeLockOrDdlException();
        try {
            // copy the external table schema columns
            List<Column> newSchema = Lists.newArrayList();
            newSchema.addAll(externalTable.getBaseSchema(true));

            for (AlterOp alterOp : alterOps) {
                if (alterOp instanceof AddColumnOp) {
                    // add column
                    processAddColumn((AddColumnOp) alterOp, externalTable, newSchema);
                } else if (alterOp instanceof AddColumnsOp) {
                    // add columns
                    processAddColumns((AddColumnsOp) alterOp, externalTable, newSchema);
                } else if (alterOp instanceof DropColumnOp) {
                    // drop column and drop indexes on this column
                    processDropColumn((DropColumnOp) alterOp, externalTable, newSchema);
                } else if (alterOp instanceof ModifyColumnOp) {
                    // modify column
                    processModifyColumn((ModifyColumnOp) alterOp, externalTable, newSchema);
                } else if (alterOp instanceof ReorderColumnsOp) {
                    // reorder column
                    processReorderColumn((ReorderColumnsOp) alterOp, externalTable, newSchema);
                } else {
                    Preconditions.checkState(false);
                }
            } // end for alter clauses
            // replace the old column list
            externalTable.setNewFullSchema(newSchema);
            // refresh external table column in edit log
            Env.getCurrentEnv().refreshExternalTableSchema(db, externalTable, newSchema);
        } finally {
            externalTable.writeUnlock();
        }
    }

    private void sendClearAlterTask(Database db, OlapTable olapTable) {
        AgentBatchTask batchTask = new AgentBatchTask();
        olapTable.readLock();
        try {
            for (Partition partition : olapTable.getPartitions()) {
                for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE)) {
                    int schemaHash = olapTable.getSchemaHashByIndexId(index.getId());
                    for (Tablet tablet : index.getTablets()) {
                        for (Replica replica : tablet.getReplicas()) {
                            ClearAlterTask alterTask = new ClearAlterTask(replica.getBackendIdWithoutException(),
                                    db.getId(), olapTable.getId(), partition.getId(),
                                    index.getId(), tablet.getId(), schemaHash);
                            batchTask.addTask(alterTask);
                        }
                    }
                }
            }
        } finally {
            olapTable.readUnlock();
        }

        AgentTaskExecutor.submit(batchTask);
        LOG.info("send clear alter task for table {}, number: {}", olapTable.getName(), batchTask.getTaskNum());
    }

    static long storagePolicyNameToId(String storagePolicy) throws DdlException {
        if (storagePolicy == null) {
            return -1; // don't update storage policy
        }
        // if storagePolicy is "", means to reset the storage policy of this table
        if (storagePolicy.isEmpty()) {
            return 0; // reset storage policy
        } else {
            Optional<Policy> policy = Env.getCurrentEnv().getPolicyMgr()
                    .findPolicy(storagePolicy, PolicyTypeEnum.STORAGE);
            if (!policy.isPresent()) {
                throw new DdlException("StoragePolicy[" + storagePolicy + "] not exist");
            }
            return policy.get().getId();
        }
    }

    /**
     * Update all partitions' properties of table
     */
    public void updateTableProperties(Database db, String tableName, Map<String, String> properties)
            throws UserException {
        final Set<String> allowedProps = new HashSet<String>() {
            {
                add(PropertyAnalyzer.PROPERTIES_INMEMORY);
                add(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY);
                add(PropertyAnalyzer.PROPERTIES_IS_BEING_SYNCED);
                add(PropertyAnalyzer.PROPERTIES_COMPACTION_POLICY);
                add(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES);
                add(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD);
                add(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS);
                add(PropertyAnalyzer.PROPERTIES_GROUP_COMMIT_MODE);
                add(PropertyAnalyzer.PROPERTIES_GROUP_COMMIT_INTERVAL_MS);
                add(PropertyAnalyzer.PROPERTIES_GROUP_COMMIT_DATA_BYTES);
                add(PropertyAnalyzer.PROPERTIES_ENABLE_MOW_LIGHT_DELETE);
                add(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION);
                add(PropertyAnalyzer.PROPERTIES_SKIP_WRITE_INDEX_ON_LOAD);
                add(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD);
                add(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD);
                add(PropertyAnalyzer.PROPERTIES_VERTICAL_COMPACTION_NUM_COLUMNS_PER_GROUP);
                add(PropertyAnalyzer.PROPERTIES_AUTO_ANALYZE_POLICY);
                add(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM);
                add(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_COUNT);
            }
        };
        List<String> notAllowedProps = properties.keySet().stream().filter(s -> !allowedProps.contains(s))
                .collect(Collectors.toList());
        if (!notAllowedProps.isEmpty()) {
            throw new UserException("modifying property " + notAllowedProps + " is forbidden");
        }

        Env.getCurrentEnv().getAlterInstance().checkNoForceProperty(properties);
        List<Partition> partitions = Lists.newArrayList();
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(tableName, TableType.OLAP);
        boolean enableUniqueKeyMergeOnWrite = false;
        olapTable.readLock();
        try {
            enableUniqueKeyMergeOnWrite = olapTable.getEnableUniqueKeyMergeOnWrite();
            partitions.addAll(olapTable.getPartitions());
        } finally {
            olapTable.readUnlock();
        }

        String inMemory = properties.get(PropertyAnalyzer.PROPERTIES_INMEMORY);
        int isInMemory = -1; // < 0 means don't update inMemory properties
        if (inMemory != null) {
            isInMemory = Boolean.parseBoolean(inMemory) ? 1 : 0;
            if ((isInMemory > 0) == olapTable.isInMemory()) {
                // already up-to-date
                isInMemory = -1;
            }
        }
        String storagePolicy = properties.get(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY);
        long storagePolicyId = storagePolicyNameToId(storagePolicy);

        String compactionPolicy = properties.get(PropertyAnalyzer.PROPERTIES_COMPACTION_POLICY);
        if (compactionPolicy != null
                                    && !compactionPolicy.equals(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY)
                                    && !compactionPolicy.equals(PropertyAnalyzer.SIZE_BASED_COMPACTION_POLICY)) {
            throw new UserException("Table compaction policy only support for "
                                                + PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY
                                                + " or " + PropertyAnalyzer.SIZE_BASED_COMPACTION_POLICY);
        }

        if (compactionPolicy != null && compactionPolicy.equals(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY)
                && olapTable.getKeysType() == KeysType.UNIQUE_KEYS) {
            throw new UserException("Time series compaction policy is not supported for unique key table");
        }

        Map<String, Long> timeSeriesCompactionConfig = new HashMap<>();
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES)) {
            timeSeriesCompactionConfig
                        .put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES,
                        Long.parseLong(properties
                        .get(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES)));
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD)) {
            timeSeriesCompactionConfig
                        .put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD,
                        Long.parseLong(properties
                        .get(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD)));
        }
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS)) {
            timeSeriesCompactionConfig
                        .put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS,
                        Long.parseLong(properties
                        .get(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS)));
        }

        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD)) {
            timeSeriesCompactionConfig
                        .put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD,
                        Long.parseLong(properties
                        .get(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD)));
        }

        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD)) {
            timeSeriesCompactionConfig
                        .put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD,
                        Long.parseLong(properties
                        .get(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD)));
        }


        int verticalCompactionNumColumnsPerGroup = -1; // < 0 means don't update
        if (properties.containsKey(PropertyAnalyzer.PROPERTIES_VERTICAL_COMPACTION_NUM_COLUMNS_PER_GROUP)) {
            verticalCompactionNumColumnsPerGroup = Integer.parseInt(
                    properties.get(PropertyAnalyzer.PROPERTIES_VERTICAL_COMPACTION_NUM_COLUMNS_PER_GROUP));
        }

        if (isInMemory < 0 && storagePolicyId < 0 && compactionPolicy == null && timeSeriesCompactionConfig.isEmpty()
                && verticalCompactionNumColumnsPerGroup < 0
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_IS_BEING_SYNCED)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_ENABLE_MOW_LIGHT_DELETE)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_GROUP_COMMIT_INTERVAL_MS)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_GROUP_COMMIT_MODE)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_GROUP_COMMIT_DATA_BYTES)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_SKIP_WRITE_INDEX_ON_LOAD)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_AUTO_ANALYZE_POLICY)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM)
                && !properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_COUNT)) {
            LOG.info("Properties already up-to-date");
            return;
        }

        String enableMowLightDelete = properties.get(
                PropertyAnalyzer.PROPERTIES_ENABLE_MOW_LIGHT_DELETE);
        if (enableMowLightDelete != null && !enableUniqueKeyMergeOnWrite) {
            throw new UserException(
                    "enable_mow_light_delete property is only supported for unique merge-on-write table");
        }

        String disableAutoCompactionBoolean = properties.get(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION);
        int disableAutoCompaction = -1; // < 0 means don't update
        if (disableAutoCompactionBoolean != null) {
            disableAutoCompaction = Boolean.parseBoolean(disableAutoCompactionBoolean) ? 1 : 0;
        }

        String skipWriteIndexOnLoad = properties.get(PropertyAnalyzer.PROPERTIES_SKIP_WRITE_INDEX_ON_LOAD);
        int skip = -1; // < 0 means don't update
        if (skipWriteIndexOnLoad != null) {
            skip = Boolean.parseBoolean(skipWriteIndexOnLoad) ? 1 : 0;
        }

        // Only iterate partitions when there are properties that actually need to be
        // dispatched to each partition's tablets. Pure catalog-level metadata properties
        // such as partition.retention_count do not require per-partition updates, and
        // iterating over a stale partition snapshot can race with concurrent partition
        // drops (e.g., by DynamicPartitionScheduler when retention_count or dynamic_partition
        // is enabled) and fail with "Partition does not exist".
        boolean needPerPartitionUpdate = isInMemory >= 0 || storagePolicyId >= 0
                || compactionPolicy != null || !timeSeriesCompactionConfig.isEmpty()
                || skip >= 0 || disableAutoCompaction >= 0
                || verticalCompactionNumColumnsPerGroup >= 0;
        if (needPerPartitionUpdate) {
            for (Partition partition : partitions) {
                try {
                    updatePartitionProperties(db, olapTable.getName(), partition.getName(),
                            storagePolicyId, isInMemory, null, compactionPolicy, timeSeriesCompactionConfig,
                            skip, disableAutoCompaction,
                            verticalCompactionNumColumnsPerGroup);
                } catch (DdlException e) {
                    // The partition may have been dropped concurrently (e.g., by
                    // DynamicPartitionScheduler). It is safe to skip the meta dispatch
                    // for a partition that no longer exists.
                    if (olapTable.getPartition(partition.getName()) == null) {
                        LOG.info("partition {} of table {} was dropped concurrently, "
                                + "skip updating its properties", partition.getName(), olapTable.getName());
                        continue;
                    }
                    throw e;
                }
            }
        }

        olapTable.writeLockOrDdlException();
        try {
            checkPartitionRetentionCount(olapTable, properties);
            Env.getCurrentEnv().modifyTableProperties(db, olapTable, properties);
        } finally {
            olapTable.writeUnlock();
        }

        // after modifyTableProperties, buildPartitionRetentionCount has been done.
        DynamicPartitionUtil.registerOrRemoveDynamicPartitionTable(db.getId(), olapTable, false);
    }

    protected void checkPartitionRetentionCount(OlapTable olapTable, Map<String, String> properties)
            throws UserException {
        if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_COUNT)) {
            return;
        }
        if (!(olapTable.getPartitionInfo().enableAutomaticPartition()
                && olapTable.getPartitionInfo().getType() == PartitionType.RANGE)) {
            throw new UserException("Only AUTO RANGE PARTITION table could set "
                    + PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_COUNT);
        }
        // Dynamic partition creation and retention-count cleanup are mutually exclusive scheduler modes.
        if (olapTable.dynamicPartitionExists()
                && olapTable.getTableProperty().getDynamicPartitionProperty().getEnable()) {
            throw new UserException("Can not use partition.retention_count and "
                    + "dynamic_partition properties at the same time");
        }
    }

    /**
     * Update some specified partitions' properties of table
     */
    public void updatePartitionsProperties(Database db, String tableName, List<String> partitionNames,
                                           Map<String, String> properties) throws DdlException, MetaNotFoundException {
        Preconditions.checkState(properties.containsKey(PropertyAnalyzer.PROPERTIES_INMEMORY)
                || properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY));

        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        String inMemory = properties.get(PropertyAnalyzer.PROPERTIES_INMEMORY);
        int isInMemory = -1; // < 0 means don't update inMemory properties
        if (inMemory != null) {
            isInMemory = Boolean.parseBoolean(inMemory) ? 1 : 0;
            if ((isInMemory > 0) == olapTable.isInMemory()) {
                // already up-to-date
                isInMemory = -1;
            }
        }
        String storagePolicy = properties.get(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY);
        boolean enableUniqueKeyMergeOnWrite = olapTable.getEnableUniqueKeyMergeOnWrite();
        if (enableUniqueKeyMergeOnWrite && !Strings.isNullOrEmpty(storagePolicy)) {
            throw new DdlException(
                    "Can not set UNIQUE KEY table that enables Merge-On-write" + " with storage policy(" + storagePolicy
                            + ")");
        }
        long storagePolicyId = storagePolicyNameToId(storagePolicy);

        if (isInMemory < 0 && storagePolicyId < 0) {
            LOG.info("Properties already up-to-date");
            return;
        }

        for (String partitionName : partitionNames) {
            try {
                updatePartitionProperties(db, olapTable.getName(), partitionName,
                        storagePolicyId, isInMemory, null, null, null, -1, -1, -1);
            } catch (Exception e) {
                String errMsg = "Failed to update partition[" + partitionName + "]'s 'in_memory' property. "
                        + "The reason is [" + e.getMessage() + "]";
                throw new DdlException(errMsg);
            }
        }
    }

    /**
     * Update one specified partition's properties by partition name of table
     * This operation may return partial successfully, with an exception to inform user to retry
     */
    public void updatePartitionProperties(Database db, String tableName, String partitionName, long storagePolicyId,
                                          int isInMemory, TabletBinlogConfig binlogConfig, String compactionPolicy,
                                          Map<String, Long> timeSeriesCompactionConfig,
                                          int skipWriteIndexOnLoad,
                                          int disableAutoCompaction,
                                          int verticalCompactionNumColumnsPerGroup) throws UserException {
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(tableName, Table.TableType.OLAP);
        Partition partition;
        olapTable.readLock();
        try {
            partition = olapTable.getPartition(partitionName);
            if (partition == null) {
                throw new DdlException(
                        "Partition[" + partitionName + "] does not exist in table[" + olapTable.getName() + "]");
            }
        } finally {
            olapTable.readUnlock();
        }
        updatePartitionProperties(db, olapTable, partition, storagePolicyId, isInMemory, binlogConfig,
                compactionPolicy, timeSeriesCompactionConfig, skipWriteIndexOnLoad, disableAutoCompaction,
                verticalCompactionNumColumnsPerGroup);
    }

    protected void updatePartitionProperties(Database db, OlapTable olapTable, Partition partition,
            long storagePolicyId, int isInMemory, TabletBinlogConfig binlogConfig, String compactionPolicy,
            Map<String, Long> timeSeriesCompactionConfig, int skipWriteIndexOnLoad, int disableAutoCompaction,
            int verticalCompactionNumColumnsPerGroup) throws UserException {
        updatePartitionProperties(db, olapTable, partition, storagePolicyId, isInMemory, binlogConfig,
                compactionPolicy, timeSeriesCompactionConfig, skipWriteIndexOnLoad, disableAutoCompaction,
                verticalCompactionNumColumnsPerGroup, null);
    }

    protected void updatePartitionProperties(Database db, OlapTable olapTable, Partition partition,
            long storagePolicyId, int isInMemory, TabletBinlogConfig binlogConfig, String compactionPolicy,
            Map<String, Long> timeSeriesCompactionConfig, int skipWriteIndexOnLoad, int disableAutoCompaction,
            int verticalCompactionNumColumnsPerGroup, RowTtlConfig rowTtlConfig) throws UserException {
        String tableName = olapTable.getName();
        String partitionName = partition.getName();
        // Use the captured partition identity, including temporary partitions with the same name.
        Map<Long, Set<Pair<Long, Integer>>> beIdToTabletIdWithHash = Maps.newHashMap();
        // Changelog tablets keep the changelog compaction policy they are created with, so a new compaction
        // policy or time series setting must not reach them. ALTER sets one table property at a time,
        // so such an update has nothing else for them.
        boolean includeChangelog = rowTtlConfig == null && compactionPolicy == null
                && (timeSeriesCompactionConfig == null || timeSeriesCompactionConfig.isEmpty());
        olapTable.readLock();
        try {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, includeChangelog)) {
                int schemaHash = olapTable.getSchemaHashByIndexId(index.getId());
                for (Tablet tablet : index.getTablets()) {
                    for (Replica replica : tablet.getReplicas()) {
                        Set<Pair<Long, Integer>> tabletIdWithHash = beIdToTabletIdWithHash.computeIfAbsent(
                                replica.getBackendId(), k -> Sets.newHashSet());
                        tabletIdWithHash.add(Pair.of(tablet.getId(), schemaHash));
                    }
                }
            }
        } finally {
            olapTable.readUnlock();
        }

        int totalTaskNum = beIdToTabletIdWithHash.keySet().size();
        MarkedCountDownLatch<Long, Set<Pair<Long, Integer>>> countDownLatch = new MarkedCountDownLatch<>(totalTaskNum);
        AgentBatchTask batchTask = new AgentBatchTask();
        for (Map.Entry<Long, Set<Pair<Long, Integer>>> kv : beIdToTabletIdWithHash.entrySet()) {
            countDownLatch.addMark(kv.getKey(), kv.getValue());
            UpdateTabletMetaInfoTask task = new UpdateTabletMetaInfoTask(kv.getKey(), kv.getValue(), isInMemory,
                                            storagePolicyId, binlogConfig, countDownLatch, compactionPolicy,
                                            timeSeriesCompactionConfig, skipWriteIndexOnLoad,
                                            disableAutoCompaction, verticalCompactionNumColumnsPerGroup);
            task.setRowTtlConfig(rowTtlConfig);
            batchTask.addTask(task);
        }
        if (!FeConstants.runningUnitTest) {
            // send all tasks and wait them finished
            AgentTaskQueue.addBatchTask(batchTask);
            AgentTaskExecutor.submit(batchTask);
            LOG.info("send update tablet meta task for table {}, partitions {}, number: {}", tableName, partitionName,
                    batchTask.getTaskNum());

            // estimate timeout
            long timeout = DbUtil.getCreateReplicasTimeoutMs(totalTaskNum);
            boolean ok = false;
            try {
                ok = countDownLatch.await(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                LOG.warn("InterruptedException: ", e);
            }

            if (!ok || !countDownLatch.getStatus().ok()) {
                String errMsg = "Failed to update partition[" + partitionName + "]. tablet meta.";
                // clear tasks
                AgentTaskQueue.removeBatchTask(batchTask, TTaskType.UPDATE_TABLET_META_INFO);

                if (!countDownLatch.getStatus().ok()) {
                    errMsg += " Error: " + countDownLatch.getStatus().getErrorMsg();
                } else {
                    // only show at most 3 results
                    List<String> subList = countDownLatch.getLeftMarks().stream().limit(3)
                            .map(item -> "(backendId = " + item.getKey() + ", tabletsWithHash = "
                                    + item.getValue() + ")")
                            .collect(Collectors.toList());
                    if (!subList.isEmpty()) {
                        errMsg += " Unfinished: " + Joiner.on(", ").join(subList);
                    }
                }
                errMsg += ". This operation maybe partial successfully, You should retry until success.";
                LOG.warn(errMsg);
                throw new DdlException(errMsg);
            }
        }
    }

    public void cancel(CancelAlterTableCommand command) throws DdlException {
        cancelColumnJob(command);
    }

    private void cancelColumnJob(CancelAlterTableCommand command) throws DdlException {
        String dbName = command.getDbName();
        String tableName = command.getTableName();
        Preconditions.checkState(!Strings.isNullOrEmpty(dbName));
        Preconditions.checkState(!Strings.isNullOrEmpty(tableName));

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(dbName);
        AlterJobV2 schemaChangeJobV2 = null;

        OlapTable olapTable = db.getOlapTableOrDdlException(tableName);
        olapTable.writeLockOrDdlException();
        try {
            if (olapTable.getState() != OlapTableState.SCHEMA_CHANGE
                    && olapTable.getState() != OlapTableState.WAITING_STABLE) {
                throw new DdlException("Table[" + tableName + "] is not under SCHEMA_CHANGE.");
            }

            // find from new alter jobs first
            List<AlterJobV2> schemaChangeJobV2List = getUnfinishedAlterJobV2ByTableId(olapTable.getId());
            // current schemaChangeJob job doesn't support batch operation,so just need to get one job
            schemaChangeJobV2 = schemaChangeJobV2List.size() == 0 ? null
                    : Iterables.getOnlyElement(schemaChangeJobV2List);
            if (schemaChangeJobV2 == null) {
                throw new DdlException(
                    "Table[" + tableName + "] is under schema change state" + " but could not find related job");
            }
        } finally {
            olapTable.writeUnlock();
        }

        // alter job v2's cancel must be called outside the database lock
        if (schemaChangeJobV2 != null) {
            if (!schemaChangeJobV2.cancel("user cancelled")) {
                throw new DdlException("Job can not be cancelled. State: " + schemaChangeJobV2.getJobState());
            }
        }
    }

    public void cancelIndexJob(CancelBuildIndexCommand command) throws DdlException {
        String dbName = command.getDbName();
        String tableName = command.getTableName();
        Preconditions.checkState(!Strings.isNullOrEmpty(dbName));
        Preconditions.checkState(!Strings.isNullOrEmpty(tableName));

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException(dbName);

        List<IndexChangeJob> jobList = new ArrayList<>();

        Table olapTable = db.getTableOrDdlException(tableName, Table.TableType.OLAP);
        olapTable.writeLock();
        try {
            // find from index change jobs first
            if (command.getAlterJobIdList() != null
                    && command.getAlterJobIdList().size() > 0) {
                for (Long jobId : command.getAlterJobIdList()) {
                    IndexChangeJob job = indexChangeJobs.get(jobId);
                    if (job == null) {
                        continue;
                    }
                    jobList.add(job);
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("add build index job {} on table {} for specific id", jobId, tableName);
                    }
                }
            } else {
                for (IndexChangeJob job : indexChangeJobs.values()) {
                    if (!job.isDone() && job.getTableId() == olapTable.getId()) {
                        jobList.add(job);
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("add build index job {} on table {} for all", job.getJobId(), tableName);
                        }
                    }
                }
            }
        } finally {
            olapTable.writeUnlock();
        }

        // alter job v2's cancel must be called outside the table lock
        if (jobList.size() > 0) {
            for (IndexChangeJob job : jobList) {
                long jobId = job.getJobId();
                if (LOG.isDebugEnabled()) {
                    LOG.debug("cancel build index job {} on table {}", jobId, tableName);
                }
                if (!job.cancel("user cancelled")) {
                    LOG.warn("cancel build index job {} on table {} failed", jobId, tableName);
                    throw new DdlException("Job can not be cancelled. State: " + job.getJobState());
                } else {
                    LOG.info("cancel build index job {} on table {} success", jobId, tableName);
                }
            }
        } else {
            throw new DdlException("No job to cancel for Table[" + tableName + "]");
        }
    }

    /**
     * Returns true if the index already exists, there is no need to create the job to add the index.
     * Otherwise, return false, there is need to create a job to add the index.
     */
    private boolean processAddIndex(CreateIndexOp createIndexOp, OlapTable olapTable, List<Index> newIndexes)
             throws UserException {
        Index alterIndex = createIndexOp.getIndex();
        if (alterIndex == null) {
            return false;
        }

        List<Index> existedIndexes = olapTable.getIndexes();
        IndexDefinition indexDef = createIndexOp.getIndexDef();
        Set<String> newColset = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        newColset.addAll(indexDef.getColumnNames());
        Set<Long> existedIndexIdSet = Sets.newHashSet();
        if (checkDuplicateIndexes(existedIndexes, indexDef, newColset, existedIndexIdSet, olapTable)) {
            return true;
        }
        if (checkDuplicateIndexes(newIndexes, indexDef, newColset, existedIndexIdSet, olapTable)) {
            return true;
        }

        // The restored olap table may not reset the index id, which comes from the upstream,
        // so we need to check and reset the index id here, to avoid confliction.
        // See OlapTable.resetIdsForRestore for details.
        while (existedIndexIdSet.contains(alterIndex.getIndexId())) {
            alterIndex.setIndexId(Env.getCurrentEnv().getNextId());
        }

        if (indexDef.isAnnIndex()) {
            if (olapTable.getKeysType() != KeysType.DUP_KEYS
                    && !(olapTable.getKeysType() == KeysType.UNIQUE_KEYS
                    && olapTable.getEnableUniqueKeyMergeOnWrite())) {
                throw new AnalysisException(
                        "ANN index can only be built on table with DUP_KEYS or UNIQUE_KEYS"
                                + " with merge-on-write enabled");
            }
            AnnIndexPropertiesChecker.checkProperties(indexDef.getProperties());
        }

        TInvertedIndexFileStorageFormat indexStorageFormat = olapTable.getInvertedIndexFileStorageFormat();
        if (indexDef.getIndexType() == IndexType.INVERTED
                && indexStorageFormat == TInvertedIndexFileStorageFormat.V1) {
            throw new DdlException("Inverted index V1 is deprecated and no longer allowed for new index creation."
                    + " Upgrading inverted_index_storage_format via ALTER TABLE is not supported;"
                    + " recreate the table with inverted_index_storage_format = V2.");
        }

        if (indexDef.isVariantValuesIndex() && Config.isCloudMode()) {
            // Match CREATE TABLE by validating the index against the effective partition format.
            indexStorageFormat = olapTable.getPartitionInvertedIndexFileStorageFormat();
            if (indexStorageFormat != TInvertedIndexFileStorageFormat.SNII
                    || olapTable.getPartitions().stream().anyMatch(partition ->
                            olapTable.getInvertedIndexFileStorageFormatForPartition(partition.getId())
                                    != TInvertedIndexFileStorageFormat.SNII)) {
                throw new DdlException("VARIANT values index requires SNII for all existing and future partitions");
            }
        }

        for (String col : indexDef.getColumnNames()) {
            Column column = olapTable.getColumn(col);
            if (column != null) {
                indexDef.checkColumn(column, olapTable.getKeysType(),
                        olapTable.getEnableUniqueKeyMergeOnWrite(), indexStorageFormat);
                if (!InvertedIndexUtil.getInvertedIndexFieldPattern(indexDef.getProperties()).isEmpty()) {
                    throw new DdlException("Can not create index with field pattern");
                }
            } else {
                throw new DdlException("index column does not exist in table. invalid column: " + col);
            }
        }

        // CreateIndexOp#validate materializes the IndexDefinition into alterIndex before
        // checkColumn runs, so the property defaults that are only filled in during checkColumn
        // (currently the gram family's support_phrase=false) have to be written back here, or the
        // index that is persisted and shipped to BE would lose them.
        indexDef.applyPropertiesTo(alterIndex);

        // the column name in CreateIndexClause is not check case sensitivity,
        // when send index description to BE, there maybe cannot find column by name,
        // so here update column name in CreateIndexClause after checkColumn for indexDef,
        // there will use the column name in olapTable instead of the column name in CreateIndexClause.
        alterIndex.setColumns(indexDef.getColumnNames());
        newIndexes.add(alterIndex);
        return false;
    }

    private boolean checkDuplicateIndexes(List<Index> indexes, IndexDefinition indexDef, Set<String> newColset,
                                          Set<Long> existedIndexIdSet, OlapTable olapTable) throws DdlException {
        for (Index index : indexes) {
            if (index.getIndexName().equalsIgnoreCase(indexDef.getIndexName())) {
                if (indexDef.isSetIfNotExists()) {
                    LOG.info("create index[{}] which already exists on table[{}]", indexDef.getIndexName(),
                            olapTable.getName());
                    return true;
                }
                throw new DdlException("index `" + indexDef.getIndexName() + "` already exist.");
            }
            Set<String> existedIdxColSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            existedIdxColSet.addAll(index.getColumns());
            // Values indexes and path indexes have disjoint scopes.
            if (index.getIndexType() == indexDef.getIndexType() && newColset.equals(existedIdxColSet)
                    && index.isVariantValuesIndex() == indexDef.isVariantValuesIndex()) {
                if (index.isVariantValuesIndex()) {
                    throw new DdlException("VARIANT column supports only one values index");
                }
                if (newColset.size() == 1
                        && olapTable.getInvertedIndexFileStorageFormat()
                        .compareTo(TInvertedIndexFileStorageFormat.V2) >= 0) {
                    String columnName = indexDef.getColumnNames().get(0);
                    Column column = olapTable.getColumn(columnName);
                    if (column != null && (column.getType().isStringType() || column.getType().isVariantType())) {
                        if (index.getIndexType() == IndexType.INVERTED) {
                            if (InvertedIndexUtil.hasSameNonIkAnalyzerSelector(
                                    index.getProperties(), indexDef.getProperties())) {
                                throw new DdlException(indexDef.getIndexType()
                                        + " index for column (" + columnName
                                        + ") with the same analyzer selector already exists.");
                            }
                            String existingIdentity = InvertedIndexUtil.getAnalyzerIdentity(index);
                            String newIdentity = indexDef.getAnalyzerIdentity();
                            if (Objects.equals(existingIdentity, newIdentity)) {
                                String analyzerDesc = "__default__".equals(newIdentity)
                                        ? "default analyzer"
                                        : "analyzer identity '" + newIdentity + "'";
                                throw new DdlException(indexDef.getIndexType()
                                        + " index for column (" + columnName + ") with analyzer "
                                        + analyzerDesc + " already exists.");
                            }
                        } else {
                            boolean isExistingIndexAnalyzer = index.isAnalyzedInvertedIndex();
                            boolean isNewIndexAnalyzer = indexDef.isAnalyzedInvertedIndex();
                            if (isExistingIndexAnalyzer == isNewIndexAnalyzer) {
                                throw new DdlException(
                                    indexDef.getIndexType() + " index for column (" + columnName + ") with "
                                        + (isNewIndexAnalyzer ? "analyzed" : "non-analyzed")
                                        + " type already exists.");
                            }
                        }
                    } else {
                        throw new DdlException(
                            indexDef.getIndexType() + " index for column (" + columnName + ") already exists.");
                    }
                } else {
                    throw new DdlException(
                        indexDef.getIndexType() + " index for columns (" + String.join(",", indexDef.getColumnNames())
                            + ") already exist.");
                }
            }
            existedIndexIdSet.add(index.getIndexId());
        }
        return false;
    }

    /**
     * Returns true if the index does not exist, there is no need to create the job to drop the index.
     * Otherwise return false, there is need to create a job to drop the index.
     */
    private boolean processDropIndex(DropIndexOp dropIndexOp, OlapTable olapTable, List<Index> indexes)
            throws DdlException {
        String indexName = dropIndexOp.getIndexName();
        List<Index> existedIndexes = olapTable.getIndexes();
        Index found = null;
        for (Index existedIdx : existedIndexes) {
            if (existedIdx.getIndexName().equalsIgnoreCase(indexName)) {
                found = existedIdx;
                break;
            }
        }
        if (found == null) {
            if (dropIndexOp.isSetIfExists()) {
                LOG.info("drop index[{}] which does not exist on table[{}]", indexName, olapTable.getName());
                return true;
            }
            throw new DdlException("index " + indexName + " does not exist");
        }

        if (!InvertedIndexUtil.getInvertedIndexFieldPattern(found.getProperties()).isEmpty()) {
            throw new DdlException("Can not drop index with field pattern");
        }

        Iterator<Index> itr = indexes.iterator();
        while (itr.hasNext()) {
            Index idx = itr.next();
            if (idx.getIndexName().equalsIgnoreCase(dropIndexOp.getIndexName())) {
                itr.remove();
                break;
            }
        }
        return false;
    }

    @Override
    public void addAlterJobV2(AlterJobV2 alterJob) throws AnalysisException {
        super.addAlterJobV2(alterJob);
        runnableSchemaChangeJobV2.put(alterJob.getJobId(), alterJob);
    }

    public void addIndexChangeJob(IndexChangeJob indexChangeJob) {
        indexChangeJobs.put(indexChangeJob.getJobId(), indexChangeJob);
        runnableIndexChangeJob.put(indexChangeJob.getJobId(), indexChangeJob);
        LOG.info("add inverted/ann index change job {}", indexChangeJob.getJobId());
    }

    private void clearFinishedOrCancelledSchemaChangeJobV2() {
        Iterator<Map.Entry<Long, AlterJobV2>> iterator = runnableSchemaChangeJobV2.entrySet().iterator();
        while (iterator.hasNext()) {
            AlterJobV2 alterJobV2 = iterator.next().getValue();
            if (alterJobV2.isDone()) {
                iterator.remove();
            }
        }
    }

    private void clearExpireFinishedOrCancelledIndexChangeJobs() {
        Iterator<Map.Entry<Long, IndexChangeJob>> iterator = indexChangeJobs.entrySet().iterator();
        while (iterator.hasNext()) {
            IndexChangeJob indexChangeJob = iterator.next().getValue();
            if (indexChangeJob.isExpire()) {
                iterator.remove();
                LOG.info("remove expired inverted/ann index change job {}. finish at {}",
                        indexChangeJob.getJobId(), TimeUtils.longToTimeString(indexChangeJob.getFinishedTimeMs()));
            }
        }

        Iterator<Map.Entry<Long, IndexChangeJob>> runnableIterator = runnableIndexChangeJob.entrySet().iterator();
        while (runnableIterator.hasNext()) {
            IndexChangeJob indexChangeJob = runnableIterator.next().getValue();
            if (indexChangeJob.isDone()) {
                clearPendingIndexBuild(indexChangeJob);
                runnableIterator.remove();
            }
        }
    }

    @Override
    public void replayRemoveAlterJobV2(RemoveAlterJobV2OperationLog log) {
        if (runnableSchemaChangeJobV2.containsKey(log.getJobId())) {
            runnableSchemaChangeJobV2.remove(log.getJobId());
        }
        super.replayRemoveAlterJobV2(log);
    }

    @Override
    public void replayAlterJobV2(AlterJobV2 alterJob) throws AnalysisException {
        if (!alterJob.isDone() && !runnableSchemaChangeJobV2.containsKey(alterJob.getJobId())) {
            runnableSchemaChangeJobV2.put(alterJob.getJobId(), alterJob);
        }
        super.replayAlterJobV2(alterJob);
    }

    // the invoker should keep table's write lock
    public void modifyTableLightSchemaChange(String rawSql, Database db, OlapTable olapTable,
                                             Map<Long, LinkedList<Column>> indexSchemaMap, List<Index> indexes,
                                             List<Index> alterIndexes, boolean isDropIndex,
                                             long jobId, boolean isReplay, Map<String, String> propertyMap)
            throws DdlException, AnalysisException {
        modifyTableLightSchemaChange(rawSql, db, olapTable, indexSchemaMap, indexes, alterIndexes, isDropIndex,
                jobId, isReplay, propertyMap, Collections.emptyList());
    }

    // buildIndexIds are the added indexes that BUILD IMMEDIATE builds for the existing data; the journal record
    // keeps them so that a new master can submit build jobs that were not journaled yet.
    private void modifyTableLightSchemaChange(String rawSql, Database db, OlapTable olapTable,
                                              Map<Long, LinkedList<Column>> indexSchemaMap, List<Index> indexes,
                                              List<Index> alterIndexes, boolean isDropIndex,
                                              long jobId, boolean isReplay, Map<String, String> propertyMap,
                                              List<Long> buildIndexIds)
            throws DdlException, AnalysisException {

        if (LOG.isDebugEnabled()) {
            LOG.debug("indexSchemaMap:{}, indexes:{}", indexSchemaMap, indexes);
        }
        // for index
        boolean hasIndexChange = false;
        Set<Index> newSet = new HashSet<>(indexes);
        Set<Index> oriSet = new HashSet<>(olapTable.getIndexes());
        if (!newSet.equals(oriSet)) {
            hasIndexChange = true;
        }

        // begin checking each table
        Map<Long, List<Column>> changedIndexIdToSchema = Maps.newHashMap();
        try {
            changedIndexIdToSchema = checkTable(db, olapTable, indexSchemaMap);
        } catch (DdlException e) {
            throw new DdlException("Table " + db.getFullName() + "." + olapTable.getName() + " check failed", e);
        }

        if (changedIndexIdToSchema.isEmpty() && !hasIndexChange) {
            throw new DdlException("Nothing is changed. please check your alter stmt.");
        }

        //for compatibility, we need create a finished state schema change job v2

        SchemaChangeJobV2 schemaChangeJob = AlterJobV2Factory.createSchemaChangeJobV2(
                rawSql, jobId, db.getId(), olapTable.getId(),
                olapTable.getName(), 1000);

        for (Map.Entry<Long, List<Column>> entry : changedIndexIdToSchema.entrySet()) {
            long originIndexId = entry.getKey();
            String newIndexName = SHADOW_NAME_PREFIX + olapTable.getIndexNameById(originIndexId);
            MaterializedIndexMeta currentIndexMeta = olapTable.getIndexMetaByIndexId(originIndexId);
            // 1. get new schema version/schema version hash, short key column count
            int currentSchemaVersion = currentIndexMeta.getSchemaVersion();
            int newSchemaVersion = currentSchemaVersion + 1;
            // generate schema hash for new index has to generate a new schema hash not equal to current schema hash
            schemaChangeJob.addIndexSchema(originIndexId, originIndexId, newIndexName, newSchemaVersion,
                    currentIndexMeta.getSchemaHash(), currentIndexMeta.getShortKeyColumnCount(), entry.getValue());
        }

        //update base index schema
        Map<Long, List<Column>> oldIndexSchemaMap = olapTable.getCopiedIndexIdToSchema(true, true);
        try {
            updateBaseIndexSchema(olapTable, indexSchemaMap, indexes);
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }

        schemaChangeJob.stateWait("FE.LIGHT_SCHEMA_CHANGE");

        if (alterIndexes != null) {
            if (!isReplay) {
                TableAddOrDropInvertedIndicesInfo info = new TableAddOrDropInvertedIndicesInfo(rawSql, db.getId(),
                        olapTable.getId(), indexSchemaMap, indexes, alterIndexes, isDropIndex, jobId, buildIndexIds);
                if (LOG.isDebugEnabled()) {
                    LOG.debug("logModifyTableAddOrDropInvertedIndices info:{}", info);
                }
                if (!FeConstants.runningUnitTest) {
                    Env.getCurrentEnv().getEditLog().logModifyTableAddOrDropInvertedIndices(info);
                    // Drop table column stats after light schema change finished.
                    Env.getCurrentEnv().getAnalysisManager().removeTableStats(olapTable.getId());
                    Env.getCurrentEnv().getAnalysisManager().dropStats(olapTable, null);
                }

                if (isDropIndex) {
                    // send drop rpc to be
                    Map<Long, Set<String>> invertedIndexOnPartitions = new HashMap<>();
                    for (Index index : alterIndexes) {
                        invertedIndexOnPartitions.put(index.getIndexId(), olapTable.getPartitionNames());
                    }
                    try {
                        buildOrDeleteTableInvertedIndices(db, olapTable, indexSchemaMap,
                                alterIndexes, invertedIndexOnPartitions, true);
                    } catch (Exception e) {
                        throw new DdlException(e.getMessage());
                    }
                }
            }

            LOG.info("finished modify table's meta for add or drop inverted index. table: {}, job: {}, is replay: {}",
                    olapTable.getName(), jobId, isReplay);
        } else {
            if (!isReplay) {
                Map<String, Long> indexNameToId = new HashMap<>(olapTable.getIndexNameToId());
                TableAddOrDropColumnsInfo info = new TableAddOrDropColumnsInfo(
                        rawSql, db.getId(), olapTable.getId(), olapTable.getBaseIndexId(),
                        indexSchemaMap, oldIndexSchemaMap, indexNameToId, indexes, jobId);
                if (LOG.isDebugEnabled()) {
                    LOG.debug("logModifyTableAddOrDropColumns info:{}", info);
                }
                if (!FeConstants.runningUnitTest) {
                    Env.getCurrentEnv().getEditLog().logModifyTableAddOrDropColumns(info);
                    // Drop table column stats after light schema change finished.
                    Env.getCurrentEnv().getAnalysisManager().removeTableStats(olapTable.getId());
                    Env.getCurrentEnv().getAnalysisManager().dropStats(olapTable, null);
                }
            }
            LOG.info("finished modify table's add or drop or modify columns. table: {}, job: {}, is replay: {}",
                    olapTable.getName(), jobId, isReplay);
        }
        // for bloom filter, rebuild bloom filter info by table schema in replay
        if (isReplay) {
            Set<String> bfCols = olapTable.getCopiedBfColumns();
            if (bfCols != null) {
                List<Column> columns = olapTable.getBaseSchema();
                Set<String> newBfCols = null;
                for (String bfCol : bfCols) {
                    for (Column column : columns) {
                        if (column.getName().equalsIgnoreCase(bfCol)) {
                            if (newBfCols == null) {
                                newBfCols = Sets.newHashSet();
                            }
                            newBfCols.add(column.getName());
                        }
                    }
                }
                olapTable.setBloomFilterInfo(newBfCols, olapTable.getBfFpp());
            }
        }

        // add job after edit log
        // set Job state then add job
        schemaChangeJob.setJobState(AlterJobV2.JobState.FINISHED);
        schemaChangeJob.setFinishedTimeMs(System.currentTimeMillis());
        this.addAlterJobV2(schemaChangeJob);
    }

    public void replayModifyTableLightSchemaChange(TableAddOrDropColumnsInfo info)
            throws MetaNotFoundException, AnalysisException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("info:{}", info);
        }
        long dbId = info.getDbId();
        long tableId = info.getTableId();
        Map<Long, LinkedList<Column>> indexSchemaMap = info.getIndexSchemaMap();
        List<Index> indexes = info.getIndexes();
        long jobId = info.getJobId();

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrMetaException(dbId);
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(tableId, TableType.OLAP);
        Env.getCurrentEnv().getAnalysisManager().removeTableStats(tableId);
        olapTable.writeLock();
        try {
            modifyTableLightSchemaChange("", db, olapTable, indexSchemaMap, indexes, null, false, jobId,
                    true, new HashMap<>());
        } catch (DdlException e) {
            // should not happen
            LOG.warn("failed to replay modify table add or drop or modify columns", e);
        } finally {
            olapTable.writeUnlock();
        }
    }

    public Map<Long, List<Column>> checkTable(Database db, OlapTable olapTable,
                                              Map<Long, LinkedList<Column>> indexSchemaMap) throws DdlException {
        Map<Long, List<Column>> changedIndexIdToSchema = Maps.newHashMap();
        // ATTN: DO NOT change any meta in this loop
        for (Long alterIndexId : indexSchemaMap.keySet()) {
            // Must get all columns including invisible columns.
            // Because in alter process, all columns must be considered.
            List<Column> alterSchema = indexSchemaMap.get(alterIndexId);
            if (LOG.isDebugEnabled()) {
                LOG.debug("index[{}] is changed. start checking...", alterIndexId);
            }
            // 1. check order: a) has key; b) value after key
            boolean meetValue = false;
            boolean hasKey = false;
            for (Column column : alterSchema) {
                if (column.isKey() && meetValue) {
                    throw new DdlException(
                            "Invalid column order. value should be after key. index[" + olapTable.getIndexNameById(
                                    alterIndexId) + "]");
                }
                if (!column.isKey()) {
                    meetValue = true;
                } else {
                    hasKey = true;
                }
            }
            if (!hasKey && !olapTable.isDuplicateWithoutKey()) {
                throw new DdlException("No key column left. index[" + olapTable.getIndexNameById(alterIndexId) + "]");
            }

            // 2. check partition key
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            if (partitionInfo.getType() == PartitionType.RANGE || partitionInfo.getType() == PartitionType.LIST) {
                List<Column> partitionColumns = partitionInfo.getPartitionColumns();
                for (Column partitionCol : partitionColumns) {
                    boolean found = false;
                    for (Column alterColumn : alterSchema) {
                        if (alterColumn.nameEquals(partitionCol.getName(), true)) {
                            found = true;
                            break;
                        }
                    } // end for alterColum

                    if (!found && alterIndexId == olapTable.getBaseIndexId()) {
                        // 2.1 partition column cannot be deleted.
                        throw new DdlException(
                                "Partition column[" + partitionCol.getName() + "] cannot be dropped. index["
                                        + olapTable.getIndexNameById(alterIndexId) + "]");
                    }
                } // end for partitionColumns
            }

            // 3. check distribution key:
            DistributionInfo distributionInfo = olapTable.getDefaultDistributionInfo();
            if (distributionInfo.getType() == DistributionInfoType.HASH) {
                List<Column> distributionColumns = ((HashDistributionInfo) distributionInfo).getDistributionColumns();
                for (Column distributionCol : distributionColumns) {
                    boolean found = false;
                    for (Column alterColumn : alterSchema) {
                        if (alterColumn.nameEquals(distributionCol.getName(), true)) {
                            found = true;
                            break;
                        }
                    } // end for alterColumns
                    if (!found && alterIndexId == olapTable.getBaseIndexId()) {
                        // 2.2 distribution column cannot be deleted.
                        throw new DdlException(
                                "Distribution column[" + distributionCol.getName() + "] cannot be dropped. index["
                                        + olapTable.getIndexNameById(alterIndexId) + "]");
                    }
                } // end for distributionCols
            }

            // 5. store the changed columns for edit log
            changedIndexIdToSchema.put(alterIndexId, alterSchema);

            if (LOG.isDebugEnabled()) {
                LOG.debug("schema change[{}-{}-{}] check pass.", db.getId(), olapTable.getId(), alterIndexId);
            }
        } // end for indices
        return changedIndexIdToSchema;
    }

    public void updateBaseIndexSchema(OlapTable olapTable, Map<Long, LinkedList<Column>> indexSchemaMap,
                                      List<Index> indexes) throws IOException {
        long baseIndexId = olapTable.getBaseIndexId();
        List<Long> indexIds = new ArrayList<Long>();
        indexIds.add(baseIndexId);
        indexIds.addAll(olapTable.getIndexIdListExceptBaseIndex());
        long changelogIndexId = olapTable.getBaseIndexMeta().getChangelogIndexId();
        if (changelogIndexId > 0 && indexSchemaMap.containsKey(changelogIndexId)) {
            indexIds.add(changelogIndexId);
        }
        for (int i = 0; i < indexIds.size(); i++) {
            List<Column> indexSchema = indexSchemaMap.get(indexIds.get(i));
            MaterializedIndexMeta currentIndexMeta = olapTable.getIndexMetaByIndexId(indexIds.get(i));
            currentIndexMeta.setSchema(indexSchema);

            int currentSchemaVersion = currentIndexMeta.getSchemaVersion();
            int newSchemaVersion = currentSchemaVersion + 1;
            currentIndexMeta.setSchemaVersion(newSchemaVersion);

            //update max column unique id
            int maxColUniqueId = currentIndexMeta.getMaxColUniqueId();
            for (Column column : indexSchema) {
                if (column.getUniqueId() > maxColUniqueId) {
                    maxColUniqueId = column.getUniqueId();
                }
            }
            currentIndexMeta.setMaxColUniqueId(maxColUniqueId);
            currentIndexMeta.setIndexes(indexes);
        }
        olapTable.setIndexes(indexes);
        olapTable.rebuildFullSchema();
        olapTable.rebuildDistributionInfo();
    }

    public void replayModifyTableAddOrDropInvertedIndices(TableAddOrDropInvertedIndicesInfo info)
            throws MetaNotFoundException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("info:{}", info);
        }
        long dbId = info.getDbId();
        long tableId = info.getTableId();
        Map<Long, LinkedList<Column>> indexSchemaMap = info.getIndexSchemaMap();
        List<Index> newIndexes = info.getIndexes();
        List<Index> alterIndexes = info.getAlterInvertedIndexes();
        boolean isDropIndex = info.getIsDropInvertedIndex();
        long jobId = info.getJobId();

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrMetaException(dbId);
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(tableId, TableType.OLAP);
        Env.getCurrentEnv().getAnalysisManager().removeTableStats(tableId);
        olapTable.writeLock();
        try {
            modifyTableLightSchemaChange("", db, olapTable, indexSchemaMap, newIndexes,
                                             alterIndexes, isDropIndex, jobId, true, new HashMap<>());
            List<Index> indexesToBuild = alterIndexes.stream()
                    .filter(index -> info.getBuildIndexIds().contains(index.getIndexId()))
                    .collect(Collectors.toList());
            if (!indexesToBuild.isEmpty()) {
                recordPendingIndexBuild(dbId, olapTable, indexesToBuild);
            }
        } catch (UserException e) {
            // should not happen
            LOG.warn("failed to replay modify table add or drop indexes", e);
        } finally {
            olapTable.writeUnlock();
        }
    }

    private String getCloudClusterName() throws UserException {
        String clusterName = "";
        if (Config.isCloudMode()) {
            ConnectContext context = ConnectContext.get();
            try {
                clusterName = context.getCloudCluster();
            } catch (ComputeGroupException e) {
                LOG.warn("failed to get compute group name", e);
                throw new UserException("Get cluster failed when submit build index job.");
            }
            if (!Strings.isNullOrEmpty(clusterName)) {
                return clusterName;
            } else {
                throw new UserException("It should specify a cluster when submit build index job.");
            }
        }
        return clusterName;
    }

    // How one ADD INDEX runs: LIGHT only changes metadata, so only data written afterwards gets the index;
    // LIGHT_AND_BUILD also builds the existing data of every partition through index change jobs;
    // HEAVY rewrites the existing data in a schema change job.
    private enum AddIndexPath { LIGHT, LIGHT_AND_BUILD, HEAVY }

    // Resolves the path of every ADD INDEX in alterOps. An index added with BUILD DEFERRED keeps the existing
    // data unindexed, so it can not share a statement with a clause that rewrites or changes that data.
    private static Map<CreateIndexOp, AddIndexPath> resolveAddIndexPaths(List<AlterOp> alterOps,
            OlapTable olapTable, boolean enableAddIndexForNewData, boolean storagePolicyChanging)
            throws DdlException {
        boolean onlyAddIndex = alterOps.stream().allMatch(alterOp -> alterOp instanceof CreateIndexOp);
        boolean sniiTable = olapTable.getInvertedIndexFileStorageFormat() == TInvertedIndexFileStorageFormat.SNII;
        boolean tableHasValuesIndex = olapTable.getIndexes().stream().anyMatch(Index::isVariantValuesIndex);
        // A partition with a storage policy may hold rowsets that have cooled to remote storage. A table policy, or a
        // policy change in progress, comes before the partition policies.
        boolean mayHaveCooledData = storagePolicyChanging || !Strings.isNullOrEmpty(olapTable.getStoragePolicy())
                || olapTable.getPartitionIds().stream().anyMatch(partitionId -> !Strings.isNullOrEmpty(
                        olapTable.getPartitionInfo().getDataProperty(partitionId).getStoragePolicy()));
        // A BUILD INDEX rewrite of an SNII container keeps only the indexes that the rowset schema names, which
        // leaves out the path indexes of an inverted index on a VARIANT column.
        boolean sniiVariantPathIndexes = sniiTable && olapTable.getIndexes().stream()
                .filter(index -> index.getIndexType() == IndexType.INVERTED && !index.isVariantValuesIndex())
                .anyMatch(index -> olapTable.getBaseSchema().stream()
                        .filter(column -> column.getType().isVariantType())
                        .anyMatch(column -> index.getColumns().stream().anyMatch(column.getName()::equalsIgnoreCase)));
        Map<CreateIndexOp, AddIndexPath> paths = new IdentityHashMap<>();
        for (AlterOp alterOp : alterOps) {
            if (alterOp instanceof CreateIndexOp) {
                CreateIndexOp createIndexOp = (CreateIndexOp) alterOp;
                Index index = createIndexOp.getIndex();
                // BUILD INDEX can not build an index on a VARIANT column, see the BuildIndexOp branch of process.
                Optional<Column> variantColumn = olapTable.getBaseSchema().stream()
                        .filter(column -> column.getType().isVariantType())
                        .filter(column -> index.getColumns().stream().anyMatch(column.getName()::equalsIgnoreCase))
                        .findFirst();
                Optional<String> rollupWithColumn = olapTable.getVisibleIndexIdToMeta().entrySet().stream()
                        .filter(entry -> entry.getKey() != olapTable.getBaseIndexId())
                        .filter(entry -> entry.getValue().getSchema().stream().anyMatch(column ->
                                index.getColumns().stream().anyMatch(column.getName()::equalsIgnoreCase)))
                        .map(entry -> olapTable.getIndexNameById(entry.getKey()))
                        .findFirst();
                paths.put(createIndexOp, resolveAddIndexPath(index, createIndexOp.getBuildMode().orElse(null),
                        enableAddIndexForNewData, sniiTable, onlyAddIndex, mayHaveCooledData || sniiVariantPathIndexes,
                        tableHasValuesIndex, variantColumn, rollupWithColumn));
            }
        }
        boolean hasDeferred = paths.keySet().stream()
                .anyMatch(createIndexOp -> createIndexOp.getBuildMode().orElse(null) == BuildMode.DEFERRED);
        if (hasDeferred && (!onlyAddIndex || paths.containsValue(AddIndexPath.HEAVY))) {
            throw new DdlException("BUILD DEFERRED can not be combined with other schema changes or with an index"
                    + " that rewrites the existing data, please run them in separate statements.");
        }
        // An index that needs the heavy schema change makes the whole statement run as one, which builds no ANN
        // index for existing data (see resolveAddIndexPath), so an ANN index that would get BUILD INDEX jobs alone
        // can not join it.
        if (paths.containsValue(AddIndexPath.HEAVY)) {
            Optional<Index> annToBuild = paths.entrySet().stream()
                    .filter(entry -> entry.getValue() == AddIndexPath.LIGHT_AND_BUILD)
                    .map(entry -> entry.getKey().getIndex())
                    .filter(index -> index.getIndexType() == IndexType.ANN)
                    .findFirst();
            if (annToBuild.isPresent()) {
                throw annImmediateOnHeavyPath(annToBuild.get());
            }
        }
        return paths;
    }

    private static DdlException annImmediateOnHeavyPath(Index index) {
        return new DdlException("BUILD IMMEDIATE for ANN index " + index.getIndexName() + " must run alone,"
                + " with enable_light_index_change=true, on a table without a storage policy and, if it stores SNII"
                + " indexes, without an inverted index on a VARIANT column, because a heavy schema change does not"
                + " build ANN indexes for existing data");
    }

    // buildIndexNotEnough: BUILD INDEX can not index the existing data correctly, because a partition may hold
    // rowsets that cooled to remote storage, which it skips, or because its SNII rewrite would drop the path indexes
    // of an inverted index on a VARIANT column. rollupWithColumn: a rollup that holds an index column.
    private static AddIndexPath resolveAddIndexPath(Index index, BuildMode buildMode,
            boolean enableAddIndexForNewData, boolean sniiTable, boolean onlyAddIndex, boolean buildIndexNotEnough,
            boolean tableHasValuesIndex, Optional<Column> variantColumn, Optional<String> rollupWithColumn)
            throws DdlException {
        boolean lightEnabled = Config.enable_light_index_change;
        if (buildMode == null) {
            return lightEnabled && index.isLightAddIndexSupported(enableAddIndexForNewData)
                    ? AddIndexPath.LIGHT : AddIndexPath.HEAVY;
        }
        if (buildMode == BuildMode.DEFERRED) {
            if (!lightEnabled) {
                throw new DdlException("BUILD DEFERRED requires enable_light_index_change=true");
            }
            if (!index.isLightAddIndexSupported(true)) {
                throw new DdlException("BUILD DEFERRED is not supported for " + index.getIndexType() + " index "
                        + index.getIndexName() + " in " + (Config.isCloudMode() ? "cloud" : "local") + " mode");
            }
            return AddIndexPath.LIGHT;
        }
        if (index.isVariantValuesIndex()) {
            throw new DdlException("VARIANT values index supports only BUILD DEFERRED");
        }
        // BUILD INDEX builds only the base tablets, and a schema change gives the rollup tablets no index, so
        // nothing builds the index for a rollup's existing data.
        if (rollupWithColumn.isPresent()) {
            throw new DdlException("BUILD IMMEDIATE is not supported for index " + index.getIndexName()
                    + ", because rollup " + rollupWithColumn.get() + " holds its column and neither BUILD INDEX nor"
                    + " a schema change builds the index for a rollup's existing data; use BUILD DEFERRED instead");
        }
        // Where adding the index is heavy by default, the heavy schema change already indexes the existing data.
        // Next to other clauses, the statement runs as one heavy schema change, which indexes all data as well.
        // Where BUILD INDEX can not index the existing data correctly, the heavy schema change does it instead.
        if (!lightEnabled || !index.isLightAddIndexSupported(false) || !onlyAddIndex || buildIndexNotEnough) {
            // A local heavy schema change links the existing segments unless another change forces a rewrite,
            // because BE compares neither ANN nor NGRAM_BF indexes when it picks the schema change kind (cloud
            // rowsets are remote and always rewritten). Linked segments get no such index.
            if (index.getIndexType() == IndexType.ANN && Config.isNotCloudMode()) {
                throw annImmediateOnHeavyPath(index);
            }
            if (index.getIndexType() == IndexType.NGRAM_BF && Config.isNotCloudMode()) {
                throw new DdlException("BUILD IMMEDIATE is not supported for NGRAM_BF index " + index.getIndexName()
                        + " in local mode, because a heavy schema change does not build NGRAM_BF indexes for"
                        + " existing data; use BUILD DEFERRED instead");
            }
            return AddIndexPath.HEAVY;
        }
        Preconditions.checkState(index.isBuildIndexSupported(sniiTable), index.getIndexName());
        if (tableHasValuesIndex) {
            throw new DdlException("BUILD IMMEDIATE is not supported on a table with a VARIANT values index,"
                    + " because BUILD INDEX is not supported on it");
        }
        if (variantColumn.isPresent()) {
            throw new DdlException("BUILD IMMEDIATE is not supported for index " + index.getIndexName()
                    + " on VARIANT column " + variantColumn.get().getName()
                    + ", because BUILD INDEX can not build it; use BUILD DEFERRED instead");
        }
        return AddIndexPath.LIGHT_AND_BUILD;
    }

    // Called with the table write lock held, right after the index metadata of a BUILD IMMEDIATE ADD INDEX is
    // applied, so the pending partitions are exactly the ones the build jobs are submitted for.
    private void recordPendingIndexBuild(long dbId, OlapTable olapTable, List<Index> indexes) {
        olapTable.addPendingIndexBuilds(indexes.stream().map(Index::getIndexId).collect(Collectors.toList()),
                olapTable.getPartitionIds());
        tablesWithPendingIndexBuilds.put(olapTable.getId(), dbId);
    }

    // A table recovered from the recycle bin, or one with a recovered partition, can hold pending builds that the
    // master stopped looking at while they were in the recycle bin.
    public void watchPendingIndexBuilds(long dbId, OlapTable olapTable) {
        if (olapTable.hasPendingIndexBuilds()) {
            tablesWithPendingIndexBuilds.put(olapTable.getId(), dbId);
        }
    }

    // A build job that ended, finished or cancelled, on the master or in replay, ends the pending build of its indexes
    // on its partition. Images do not hold build jobs, so the build stays pending until then.
    private void clearPendingIndexBuild(IndexChangeJob indexChangeJob) {
        Database db = Env.getCurrentInternalCatalog().getDbNullable(indexChangeJob.getDbId());
        Table table = db == null ? null : db.getTableNullable(indexChangeJob.getTableId());
        if (table instanceof OlapTable) {
            ((OlapTable) table).removePendingIndexBuilds(indexChangeJob.getAlterInvertedIndexIds(),
                    indexChangeJob.getPartitionId());
        }
    }

    // Submits the build jobs of BUILD IMMEDIATE whose index metadata a previous master journaled, but not the jobs.
    // Runs on the master only. A failed submission is logged and dropped; BUILD INDEX can build the rest.
    @VisibleForTesting
    void submitPendingIndexBuilds() {
        if (!pendingIndexBuildsScanned) {
            // Tables loaded from an image can hold pending builds that no replayed journal record added.
            for (Database db : Env.getCurrentInternalCatalog().getDbs()) {
                for (Table table : db.getTables()) {
                    if (table instanceof OlapTable && ((OlapTable) table).hasPendingIndexBuilds()) {
                        tablesWithPendingIndexBuilds.put(table.getId(), db.getId());
                    }
                }
            }
            pendingIndexBuildsScanned = true;
        }
        for (Map.Entry<Long, Long> entry : ImmutableList.copyOf(tablesWithPendingIndexBuilds.entrySet())) {
            long tableId = entry.getKey();
            long dbId = entry.getValue();
            // Stop watching before looking at the table, so a RECOVER that watches it again after this point keeps
            // its watch.
            tablesWithPendingIndexBuilds.remove(tableId);
            Database db = Env.getCurrentInternalCatalog().getDbNullable(dbId);
            Table table = db == null ? null : lookUpWatchedTable(db, tableId);
            // A dropped table, also one dropped between the lookup and the lock, is watched again when it is
            // recovered.
            if (!(table instanceof OlapTable) || !((OlapTable) table).writeLockIfExist()) {
                continue;
            }
            OlapTable olapTable = (OlapTable) table;
            try {
                if (olapTable.getState() != OlapTableState.NORMAL) {
                    // Look again once the schema change running on the table is done.
                    tablesWithPendingIndexBuilds.put(tableId, dbId);
                    continue;
                }
                for (Map.Entry<Long, Set<Long>> pending : olapTable.getPendingIndexBuilds().entrySet()) {
                    submitPendingIndexBuild(db, olapTable, pending.getKey(), pending.getValue());
                }
            } finally {
                olapTable.writeUnlock();
            }
        }
    }

    // The watched table, or null when it was dropped. A method of its own so a test can run a DDL right after it.
    @VisibleForTesting
    Table lookUpWatchedTable(Database db, long tableId) {
        return db.getTableNullable(tableId);
    }

    // Submits one index on its own: a build job skips a rowset that already has any of its indexes, so a job for
    // indexes with different pending partitions could miss one of them.
    private void submitPendingIndexBuild(Database db, OlapTable olapTable, long indexId, Set<Long> partitionIds) {
        Optional<Index> index = olapTable.getIndexes().stream()
                .filter(existing -> existing.getIndexId() == indexId)
                .findFirst();
        Set<Long> partitionIdsNow = Sets.newHashSet(olapTable.getPartitionIds());
        // A build job of any state already covers its partition: a running one ends the pending build when it ends,
        // and an ended one already did or is about to.
        Set<Long> partitionsWithJob = indexChangeJobs.values().stream()
                .filter(job -> job.getTableId() == olapTable.getId()
                        && job.getAlterInvertedIndexIds().contains(indexId))
                .map(IndexChangeJob::getPartitionId)
                .collect(Collectors.toSet());
        Set<String> existingPartitions = new HashSet<>();
        for (long partitionId : partitionIds) {
            if (!index.isPresent()) {
                // The index was dropped since.
                olapTable.removePendingIndexBuilds(Lists.newArrayList(indexId), partitionId);
            } else if (partitionIdsNow.contains(partitionId)) {
                // A renamed partition keeps its id.
                if (!partitionsWithJob.contains(partitionId)) {
                    existingPartitions.add(olapTable.getPartition(partitionId).getName());
                }
            } else if (!Env.getCurrentRecycleBin().isRecyclePartition(db.getId(), olapTable.getId(), partitionId)) {
                // A partition dropped for good, replaced or truncated has a new id or none, and its old data with it.
                // One in the recycle bin can be recovered with its old data, so its build stays pending until then.
                olapTable.removePendingIndexBuilds(Lists.newArrayList(indexId), partitionId);
            }
        }
        if (existingPartitions.isEmpty()) {
            return;
        }
        Map<Long, LinkedList<Column>> indexSchemaMap = new HashMap<>();
        indexSchemaMap.put(olapTable.getBaseIndexId(),
                new LinkedList<>(olapTable.getSchemaByIndexId(olapTable.getBaseIndexId(), true)));
        Map<Long, Set<String>> indexOnPartitions = new HashMap<>();
        indexOnPartitions.put(indexId, existingPartitions);
        LOG.info("submit pending BUILD IMMEDIATE jobs. table: {}, index: {}, partitions: {}",
                olapTable.getName(), index.get().getIndexName(), existingPartitions);
        try {
            buildOrDeleteTableInvertedIndices(db, olapTable, indexSchemaMap, Lists.newArrayList(index.get()),
                    indexOnPartitions, false);
        } catch (UserException e) {
            LOG.warn("failed to submit BUILD IMMEDIATE jobs of index {} of table {}, run BUILD INDEX to build them",
                    index.get().getIndexName(), olapTable.getName(), e);
        }
    }

    // BUILD IMMEDIATE: index the existing data of every partition, as BUILD INDEX does.
    private void submitBuildJobs(Database db, OlapTable olapTable, Map<Long, LinkedList<Column>> indexSchemaMap,
            List<Index> indexes) throws UserException {
        Map<Long, Set<String>> indexOnPartitions = new HashMap<>();
        for (Index index : indexes) {
            indexOnPartitions.put(index.getIndexId(), olapTable.getPartitionNames());
        }
        // buildOrDeleteTableInvertedIndices removes the entries of the map it gets that are not the base index.
        buildOrDeleteTableInvertedIndices(db, olapTable, new HashMap<>(indexSchemaMap), indexes,
                indexOnPartitions, false);
    }

    public void buildOrDeleteTableInvertedIndices(Database db, OlapTable olapTable,
            Map<Long, LinkedList<Column>> indexSchemaMap, List<Index> alterIndexes,
            Map<Long, Set<String>> invertedIndexOnPartitions, boolean isDropOp) throws UserException {
        LOG.info("begin to build table's inverted index. table: {}", olapTable.getName());

        // for now table's state can only be NORMAL
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());

        // remove the index which is not the base index, only base index can be built inverted index
        indexSchemaMap.entrySet().removeIf(entry -> !entry.getKey().equals(olapTable.getBaseIndexId()));
        // begin checking each table
        Map<Long, List<Column>> changedIndexIdToSchema = Maps.newHashMap();
        try {
            changedIndexIdToSchema = checkTable(db, olapTable, indexSchemaMap);
        } catch (DdlException e) {
            throw new DdlException("Table " + db.getFullName() + "." + olapTable.getName()
                                   + " check failed");
        }
        if (changedIndexIdToSchema.isEmpty() && alterIndexes.isEmpty()) {
            throw new DdlException("Nothing is changed. please check your alter stmt.");
        }

        String cloudClusterName = getCloudClusterName();

        try {
            long timeoutSecond = Config.alter_table_timeout_second;
            for (Map.Entry<Long, List<Column>> entry : changedIndexIdToSchema.entrySet()) {
                long originIndexId = entry.getKey();

                MaterializedIndexMeta indexMeta = olapTable.getIndexMetaByIndexId(originIndexId);
                List<Column> colList = indexMeta.getSchema(true);
                for (Column col : colList) {
                    TColumn tColumn = ColumnToThrift.toThrift(col);
                    ColumnToThrift.setIndexFlag(tColumn, olapTable);
                }
                List<Index> indexList = indexMeta.getIndexes();
                int schemaVersion = indexMeta.getSchemaVersion();

                for (Partition partition : olapTable.getPartitions()) {
                    // create job
                    long jobId = Env.getCurrentEnv().getNextId();
                    IndexChangeJob indexChangeJob = new IndexChangeJob(
                            jobId, db.getId(), olapTable.getId(), olapTable.getName(), timeoutSecond * 1000,
                            schemaVersion, colList, indexList);
                    indexChangeJob.setOriginIndexId(originIndexId);
                    indexChangeJob.setAlterInvertedIndexInfo(isDropOp, alterIndexes);
                    indexChangeJob.setCloudClusterName(cloudClusterName);
                    long partitionId = partition.getId();
                    String partitionName = partition.getName();
                    boolean found = false;
                    for (Set<String> partitions : invertedIndexOnPartitions.values()) {
                        if (partitions.contains(partitionName)) {
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        continue;
                    }

                    if (hasIndexChangeJobOnPartition(originIndexId, db.getId(), olapTable.getId(),
                            partitionId, alterIndexes)) {
                        throw new DdlException("partition " + partitionName + " has been built specified index."
                                            + " please check your build stmt.");
                    }

                    indexChangeJob.setPartitionId(partitionId);
                    indexChangeJob.setPartitionName(partitionName);

                    addIndexChangeJob(indexChangeJob);

                    // write edit log
                    if (!FeConstants.runningUnitTest) {
                        Env.getCurrentEnv().getEditLog().logIndexChangeJob(indexChangeJob);
                    }
                    LOG.info("finish create table's inverted index job. table: {}, partition: {}, job: {}",
                            olapTable.getName(), partitionName, jobId);
                } // end for partition
            } // end for index
        } catch (Exception e) {
            LOG.warn("Exception:", e);
            throw new UserException(e.getMessage());
        }
    }

    // Inverted index supports light schema change in both cloud and local mode.
    // NGRAM_BF and BfIndex support it only in cloud mode.
    private static boolean isLightDropIndexSupported(Index index, boolean enableAddIndexForNewData) {
        if (Config.isCloudMode()) {
            return enableAddIndexForNewData
                    && (index.getIndexType() == IndexType.NGRAM_BF
                    || index.getIndexType() == IndexType.BLOOMFILTER
                    || index.getIndexType() == IndexType.INVERTED);
        }
        return index.getIndexType() == IndexType.INVERTED || index.getIndexType() == IndexType.ANN;
    }

    // Throws if a full-table DROP INDEX in alterOps takes the light index change path and would then fail to
    // submit its delete jobs: no compute group, or an unfinished index change job on the dropped index.
    // Also rejects a light DROP INDEX together with a light ADD INDEX: their delete jobs carry one direction
    // for all altered indexes, so the added index would be deleted or the dropped one would be kept.
    private void checkLightDropIndexPreconditions(Database db, OlapTable olapTable, List<AlterOp> alterOps,
            boolean enableAddIndexForNewData, boolean addsLightIndex) throws UserException {
        if (!Config.enable_light_index_change) {
            return;
        }
        List<Index> droppedIndexes = new ArrayList<>();
        for (AlterOp alterOp : alterOps) {
            if (!(alterOp instanceof DropIndexOp) || ((DropIndexOp) alterOp).hasPartitionSpec()) {
                continue;
            }
            String indexName = ((DropIndexOp) alterOp).getIndexName();
            olapTable.getIndexes().stream()
                    .filter(index -> index.getIndexName().equalsIgnoreCase(indexName))
                    .filter(index -> isLightDropIndexSupported(index, enableAddIndexForNewData))
                    .findFirst()
                    .ifPresent(droppedIndexes::add);
        }
        if (droppedIndexes.isEmpty()) {
            return;
        }
        if (addsLightIndex) {
            throw new DdlException("Can not add and drop indexes in one ALTER statement,"
                    + " please run them in separate statements.");
        }
        getCloudClusterName();
        checkNoIndexChangeJobOnPartitions(db, olapTable, droppedIndexes, new HashSet<>(olapTable.getPartitionIds()));
    }

    // Throws if any of the partitions still has an unfinished index change job on the base index.
    // Jobs are matched by partition ID because a partition can be renamed while its job is unfinished.
    private void checkNoIndexChangeJobOnPartitions(Database db, OlapTable olapTable, List<Index> alterIndexes,
            Set<Long> partitionIds) throws DdlException {
        // Scan the retained job history once instead of once per partition, the table write lock is held here.
        for (IndexChangeJob indexChangeJob : ImmutableList.copyOf(indexChangeJobs.values())) {
            // Cheap partition check first, the predicate compares index lists.
            if (partitionIds.contains(indexChangeJob.getPartitionId())
                    && isConflictingIndexChangeJob(indexChangeJob, olapTable.getBaseIndexId(), db.getId(),
                    olapTable.getId(), alterIndexes)) {
                throw new DdlException("partition " + olapTable.getPartition(indexChangeJob.getPartitionId()).getName()
                        + " of table " + olapTable.getName()
                        + " has an unfinished index change job, please retry after it finishes.");
            }
        }
    }

    // Jobs are matched by partition ID because a partition can be renamed while its job is unfinished.
    public boolean hasIndexChangeJobOnPartition(
            long originIndexId, long dbId, long tableId, long partitionId, List<Index> alterIndexes) {
        // TODO: this is temporary methods
        for (IndexChangeJob indexChangeJob : ImmutableList.copyOf(indexChangeJobs.values())) {
            if (indexChangeJob.getPartitionId() == partitionId
                    && isConflictingIndexChangeJob(indexChangeJob, originIndexId, dbId, tableId, alterIndexes)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isConflictingIndexChangeJob(IndexChangeJob indexChangeJob, long originIndexId,
            long dbId, long tableId, List<Index> alterIndexes) {
        // if JobState is done (CANCELLED or FINISHED), also allow user to create job again
        return indexChangeJob.getOriginIndexId() == originIndexId
                && indexChangeJob.getDbId() == dbId
                && indexChangeJob.getTableId() == tableId
                && ((Config.isNotCloudMode() && indexChangeJob.hasAlterInvertedIndex(alterIndexes))
                || Config.isCloudMode())
                && !indexChangeJob.isDone();
    }

    // Throws if the BE can keep rowsets of the partition in remote storage, where it does not drop an index.
    // New tablets of a partition without its own storage policy get the table's policy, so that one counts too.
    static void checkPartitionHoldsOnlyLocalData(OlapTable olapTable, Partition partition) throws DdlException {
        String storagePolicy = olapTable.getPartitionInfo().getDataProperty(partition.getId()).getStoragePolicy();
        if (!Strings.isNullOrEmpty(storagePolicy) || !Strings.isNullOrEmpty(olapTable.getStoragePolicy())
                || partition.getRemoteDataSize() > 0) {
            throw new DdlException("DROP INDEX ON PARTITION is not supported for partition " + partition.getName()
                    + " because it has a storage policy or data in remote storage");
        }
    }

    public void checkCanSetStoragePolicy(Database db, OlapTable olapTable, String storagePolicy)
            throws DdlException {
        checkCanSetStoragePolicy(db, olapTable, null, storagePolicy);
    }

    // Throws if a storage policy is set on a partition with an unfinished DROP INDEX ... PARTITION job, since
    // rowsets that cool before the job runs would keep the index. Jobs are matched by partition ID because a
    // partition can be renamed while its job is unfinished.
    public void checkCanSetStoragePolicy(Database db, OlapTable olapTable, Collection<String> partitionNames,
            String storagePolicy) throws DdlException {
        if (Strings.isNullOrEmpty(storagePolicy)) {
            return;
        }
        olapTable.readLock();
        try {
            Set<Long> partitionIds;
            if (partitionNames == null) {
                partitionIds = new HashSet<>(olapTable.getPartitionIds());
            } else {
                partitionIds = Sets.newHashSetWithExpectedSize(partitionNames.size());
                for (String partitionName : partitionNames) {
                    Partition partition = olapTable.getPartition(partitionName);
                    if (partition != null) {
                        partitionIds.add(partition.getId());
                    }
                }
            }
            if (partitionIds.isEmpty()) {
                return;
            }
            for (IndexChangeJob indexChangeJob : ImmutableList.copyOf(indexChangeJobs.values())) {
                if (indexChangeJob.getDbId() == db.getId() && indexChangeJob.getTableId() == olapTable.getId()
                        && !indexChangeJob.isDone() && partitionIds.contains(indexChangeJob.getPartitionId())
                        && indexChangeJob.isPartitionIndexDrop(olapTable)) {
                    throw new DdlException("partition "
                            + olapTable.getPartition(indexChangeJob.getPartitionId()).getName() + " of table "
                            + olapTable.getName() + " has an unfinished DROP INDEX ... PARTITION job,"
                            + " please set the storage policy after it finishes.");
                }
            }
        } finally {
            olapTable.readUnlock();
        }
    }

    // A MODIFY PARTITION that sets a storage policy sends it to BE before it changes the partition metadata. It
    // reserves the change under the table write lock, as BUILD IMMEDIATE takes that lock to pick its path and submit
    // its build jobs, so either the policy is rejected because build jobs exist or BUILD IMMEDIATE sees the change.
    boolean reserveStoragePolicyChange(long dbId, OlapTable olapTable, String storagePolicy) throws DdlException {
        if (Strings.isNullOrEmpty(storagePolicy)) {
            return false;
        }
        olapTable.writeLockOrDdlException();
        try {
            checkNoIndexBuildBeforeStoragePolicy(dbId, olapTable, storagePolicy);
            storagePolicyChanges.merge(olapTable.getId(), 1, Integer::sum);
        } finally {
            olapTable.writeUnlock();
        }
        return true;
    }

    void releaseStoragePolicyChange(long tableId) {
        storagePolicyChanges.computeIfPresent(tableId, (id, count) -> count == 1 ? null : count - 1);
    }

    // BUILD INDEX builds only local rowsets, so data that cools before a build job reaches it stays unindexed while the
    // job still finishes. Pending BUILD IMMEDIATE builds are jobs this master has yet to submit.
    void checkNoIndexBuildBeforeStoragePolicy(long dbId, OlapTable olapTable, String storagePolicy)
            throws DdlException {
        if (!Strings.isNullOrEmpty(storagePolicy)
                && (hasIndexChangeJobOnTable(dbId, olapTable.getId()) || olapTable.hasPendingIndexBuilds())) {
            throw new DdlException("Can not set storage policy on table " + olapTable.getName()
                    + " while BUILD INDEX jobs on it have not finished, because BUILD INDEX does not build rowsets"
                    + " that cooled to remote storage; wait for them or cancel them first");
        }
    }

    // schema change job is not allowed when index change job is running
    boolean hasIndexChangeJobOnTable(long dbId, long tableId) {
        for (IndexChangeJob indexChangeJob : ImmutableList.copyOf(indexChangeJobs.values())) {
            if (indexChangeJob.getDbId() == dbId
                    && indexChangeJob.getTableId() == tableId
                    && !indexChangeJob.isDone()) {
                return true;
            }
        }
        return false;
    }

    public void replayIndexChangeJob(IndexChangeJob indexChangeJob) throws MetaNotFoundException {
        if (!indexChangeJob.isDone() && !runnableSchemaChangeJobV2.containsKey(indexChangeJob.getJobId())) {
            runnableIndexChangeJob.put(indexChangeJob.getJobId(), indexChangeJob);
        }
        indexChangeJobs.put(indexChangeJob.getJobId(), indexChangeJob);
        indexChangeJob.replay(indexChangeJob);
        if (indexChangeJob.isDone()) {
            clearPendingIndexBuild(indexChangeJob);
            runnableIndexChangeJob.remove(indexChangeJob.getJobId());
        }
    }

    public boolean updateBinlogConfig(Database db, OlapTable olapTable, List<AlterOp> alterOps)
            throws DdlException, UserException {
        List<Partition> partitions = Lists.newArrayList();
        BinlogConfig oldBinlogConfig;
        BinlogConfig newBinlogConfig;
        boolean hasChangelog;

        olapTable.readLock();
        try {
            oldBinlogConfig = new BinlogConfig(olapTable.getBinlogConfig());
            newBinlogConfig = new BinlogConfig(oldBinlogConfig);
            hasChangelog = olapTable.hasChangelog();
            partitions.addAll(olapTable.getPartitions());
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        } finally {
            olapTable.readUnlock();
        }

        for (AlterOp alterOp : alterOps) {
            Map<String, String> properties = alterOp.getProperties();
            if (properties == null) {
                continue;
            }

            try {
                Map<String, String> binlogConfigMap = PropertyAnalyzer.analyzeBinlogConfig(Maps.newHashMap(properties));
                if (binlogConfigMap != null) {
                    newBinlogConfig.mergeFromProperties(binlogConfigMap);
                }
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
        }

        boolean hasChanged = !newBinlogConfig.equals(oldBinlogConfig);
        if (!hasChanged) {
            LOG.info("table {} binlog config is same as the previous version, so nothing need to do",
                    olapTable.getName());
            return true;
        }

        // CCR binlog and changelog are mutually exclusive, and a changelog table ships its changelog
        // configuration instead of the binlog one, see TabletBinlogConfig.
        if (hasChangelog) {
            throw new DdlException("Can not change binlog properties of table " + olapTable.getName()
                    + " because the table enables changelog");
        }

        if (newBinlogConfig.isEnableForCCR()) {
            if (Config.isCloudMode()) {
                throw new DdlException("Binlog<CCR> is not supported in cloud mode");
            }
        }

        // check db binlog config, if db binlog config is not same as table binlog config, throw exception
        BinlogConfig dbBinlogConfig;
        db.readLock();
        try {
            dbBinlogConfig = new BinlogConfig(db.getBinlogConfig());
        } finally {
            db.readUnlock();
        }
        boolean dbBinlogEnable = (dbBinlogConfig != null && dbBinlogConfig.isEnableForCCR());
        if (dbBinlogEnable && !newBinlogConfig.isEnableForCCR()) {
            throw new DdlException("db binlog is enable, but table binlog is disable");
        }

        LOG.info("begin to update table's binlog config. table: {}, old binlog: {}, new binlog: {}",
                olapTable.getName(), oldBinlogConfig, newBinlogConfig);

        TabletBinlogConfig tabletBinlogConfig = TabletBinlogConfig.of(newBinlogConfig, new ChangelogConfig());
        for (Partition partition : partitions) {
            updatePartitionProperties(db, olapTable.getName(), partition.getName(), -1, -1,
                    tabletBinlogConfig, null, null, -1, -1, -1);
        }

        olapTable.writeLockOrDdlException();
        try {
            Env.getCurrentEnv().updateBinlogConfig(db, olapTable, newBinlogConfig);
        } finally {
            olapTable.writeUnlock();
        }

        return false;
    }

    public void updateRowTtl(Database db, OlapTable table, String ttl) throws UserException {
        long durationUs = PropertyAnalyzer.parseRowTtlDurationMicros(ttl);
        RowTtlConfig config;
        List<Partition> partitions;
        Map<Long, Set<Long>> replicas;
        table.writeLockOrDdlException();
        try {
            table.checkNormalStateForAlter();
            if (!table.hasRowTtl() || table.isDirectRowTtl()) {
                throw new DdlException("function_column.ttl can only be changed on a source-column row TTL table");
            }
            // Independent replica/rollup GC makes resurrection of previously expired rows
            // nondeterministic. Source cells alone cannot safely support retention extensions.
            if (durationUs > table.getRowTtlDurationMicros()) {
                throw new DdlException("Increasing function_column.ttl is not supported because expired rows "
                        + "may already have been reclaimed independently by replicas");
            }
            config = new RowTtlConfig(durationUs, Math.addExact(table.getRowTtlConfig().getConfigVersion(), 1));
            Map<String, String> published = config.toProperties();
            // Persist the shorter query policy before authorizing deletion. New replicas
            // created while these RPCs run inherit this policy and its generation.
            published.put(RowTtlConfig.TTL_PROPERTY, ttl);
            Env.getCurrentEnv().modifyTableProperties(db, table, published);
            partitions = Lists.newArrayList(table.getAllPartitions());
            replicas = rowTtlReplicas(table);
        } finally {
            table.writeUnlock();
        }
        int updatedPartitions = 0;
        for (Partition partition : partitions) {
            int failAfter = DebugPointUtil.getDebugParamOrDefault(
                    "SchemaChangeHandler.updateRowTtl.fail_after_partitions", -1);
            if (failAfter >= 0 && updatedPartitions >= failAfter) {
                throw new DdlException("debug point: row TTL update failed after " + updatedPartitions + " partitions");
            }
            updatePartitionProperties(db, table, partition, -1, -1, null, null, null, -1, -1, -1, config);
            updatedPartitions++;
        }
        table.writeLockOrDdlException();
        try {
            if (table.getRowTtlConfig().getConfigVersion() != config.getConfigVersion()
                    || !replicas.equals(rowTtlReplicas(table))) {
                throw new DdlException("Table changed during row TTL update; retry ALTER TABLE");
            }
        } finally {
            table.writeUnlock();
        }
    }

    private Map<Long, Set<Long>> rowTtlReplicas(OlapTable table) {
        Map<Long, Set<Long>> replicas = new HashMap<>();
        for (Partition partition : table.getAllPartitions()) {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE)) {
                for (Tablet tablet : index.getTablets()) {
                    // A clone may have captured the old policy before these RPCs. Require
                    // a retry so every current replica acknowledges the new GC policy.
                    replicas.put(tablet.getId(), tablet.getReplicas().stream()
                            .map(Replica::getId).collect(Collectors.toSet()));
                }
            }
        }
        return replicas;
    }

    public boolean updateChangelogConfig(Database db, OlapTable olapTable, List<AlterOp> alterOps)
            throws UserException {
        ChangelogConfig oldChangelogConfig;
        olapTable.readLock();
        try {
            oldChangelogConfig = new ChangelogConfig(olapTable.getChangelogConfig());
        } finally {
            olapTable.readUnlock();
        }

        ChangelogConfig newChangelogConfig = new ChangelogConfig(oldChangelogConfig);
        boolean setTtl = false;
        for (AlterOp alterOp : alterOps) {
            Map<String, String> properties = alterOp.getProperties();
            if (properties == null) {
                continue;
            }
            try {
                newChangelogConfig.alterFromProperties(
                        PropertyAnalyzer.analyzeChangelogConfig(Maps.newHashMap(properties)));
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
            setTtl |= properties.containsKey(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS);
        }

        if (!oldChangelogConfig.isEnable()) {
            // Changelog can not be turned on, and a table without changelog has no retention.
            if (setTtl) {
                throw new DdlException(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS
                        + " can not be set because changelog is not enabled for table: " + olapTable.getName());
            }
            LOG.info("table {} changelog config is same as the previous version, so nothing need to do",
                    olapTable.getName());
            return true;
        }

        LOG.info("begin to update table's changelog config. table: {}, old changelog: {}, new changelog: {}",
                olapTable.getName(), oldChangelogConfig, newChangelogConfig);
        updateChangelogConfig(db, olapTable, oldChangelogConfig, newChangelogConfig);
        return false;
    }

    private void updateChangelogConfig(Database db, OlapTable table, ChangelogConfig oldConfig,
            ChangelogConfig newConfig) throws UserException {
        List<Partition> partitions;
        BinlogConfig binlogConfig;
        table.writeLockOrDdlException();
        try {
            if (!table.getChangelogConfig().equals(oldConfig)) {
                throw new DdlException("Changelog configuration changed concurrently; retry ALTER TABLE");
            }
            // Journal a new generation even for an identical retry. Earlier timed-out tasks
            // must not overwrite tablets after a later retention extension has succeeded.
            newConfig.setConfigVersion(Math.addExact(oldConfig.getConfigVersion(), 1));
            ChangelogConfig published = new ChangelogConfig(newConfig);
            if (oldConfig.isTtlEnabled() && newConfig.getTtlSeconds() > oldConfig.getTtlSeconds()) {
                // An extension is visible only after every tablet accepts the longer TTL.
                published.setTtlSeconds(oldConfig.getTtlSeconds());
            }
            // A shorter TTL authorizes irreversible deletion. Persist it before any RPC.
            Env.getCurrentEnv().updateChangelogConfig(db, table, published);
            partitions = Lists.newArrayList(table.getAllPartitions());
            binlogConfig = new BinlogConfig(table.getBinlogConfig());
        } finally {
            table.writeUnlock();
        }

        TabletBinlogConfig tabletBinlogConfig = TabletBinlogConfig.of(binlogConfig, newConfig);
        int updatedPartitions = 0;
        for (Partition partition : partitions) {
            int failAfter = DebugPointUtil.getDebugParamOrDefault(
                    "SchemaChangeHandler.updateChangelogConfig.fail_after_partitions", -1);
            if (failAfter >= 0 && updatedPartitions >= failAfter) {
                throw new DdlException("debug point: changelog configuration update failed after "
                        + updatedPartitions + " partitions");
            }
            updatePartitionProperties(db, table, partition, -1, -1,
                    tabletBinlogConfig, null, null, -1, -1, -1);
            updatedPartitions++;
        }

        table.writeLockOrDdlException();
        try {
            if (table.getChangelogConfig().getConfigVersion() != newConfig.getConfigVersion()) {
                throw new DdlException("Changelog configuration changed concurrently; retry ALTER TABLE");
            }
            Set<Long> updatedIds = partitions.stream().map(Partition::getId).collect(Collectors.toSet());
            Set<Long> currentIds = table.getAllPartitions().stream().map(Partition::getId).collect(Collectors.toSet());
            if (!updatedIds.equals(currentIds)) {
                throw new DdlException(
                        "Partitions changed during changelog configuration update; retry ALTER TABLE");
            }
            if (!table.getChangelogConfig().equals(newConfig)) {
                Env.getCurrentEnv().updateChangelogConfig(db, table, newConfig);
            }
        } finally {
            table.writeUnlock();
        }
    }

    private void removeColumnWhenDropGeneratedColumn(Column dropColumn, Map<String, Column> nameToColumn) {
        GeneratedColumnInfo generatedColumnInfo = dropColumn.getGeneratedColumnInfo();
        if (generatedColumnInfo == null) {
            return;
        }
        String dropColName = dropColumn.getName();
        Expr expr = generatedColumnInfo.getExpr();
        Set<Expr> slotRefsInGeneratedExpr = new HashSet<>();
        expr.collect(e -> e instanceof SlotRef, slotRefsInGeneratedExpr);
        for (Expr slotRef : slotRefsInGeneratedExpr) {
            String name = ((SlotRef) slotRef).getColumnName();
            if (!nameToColumn.containsKey(name)) {
                continue;
            }
            Column c = nameToColumn.get(name);
            if (CollectionUtils.isNotEmpty(c.getGeneratedColumnsThatReferToThis())) {
                c.getGeneratedColumnsThatReferToThis().remove(dropColName);
            }
        }
    }

    private void checkOrder(List<Column> targetIndexSchema, List<String> orderedColNames) throws DdlException {
        Set<String> nameSet = new HashSet<>();
        for (Column column : targetIndexSchema) {
            if (column.isVisible() && null == column.getGeneratedColumnInfo()) {
                nameSet.add(column.getName());
            }
        }
        for (String colName : orderedColNames) {
            Column oneCol = null;
            for (Column column : targetIndexSchema) {
                if (column.getName().equalsIgnoreCase(colName) && column.isVisible()) {
                    oneCol = column;
                    break;
                }
            }
            if (oneCol == null) {
                throw new DdlException("Column[" + colName + "] not exists");
            }
            if (null == oneCol.getGeneratedColumnInfo()) {
                continue;
            }
            Expr expr = oneCol.getGeneratedColumnInfo().getExpr();
            Set<Expr> slotRefsInGeneratedExpr = new HashSet<>();
            expr.collect(e -> e instanceof SlotRef, slotRefsInGeneratedExpr);
            for (Expr slotRef : slotRefsInGeneratedExpr) {
                String slotName = ((SlotRef) slotRef).getColumnName();
                if (!nameSet.contains(slotName)) {
                    throw new DdlException("The specified column order is incorrect, `" + colName
                            + "` should come after `" + slotName
                            + "`, because both of them are generated columns, and `"
                            + colName + "` refers to `" + slotName + "`.");
                }
            }
            nameSet.add(colName);
        }
    }
}
