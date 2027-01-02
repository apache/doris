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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.OrderByPair;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.system.Backend;

import com.google.common.base.Strings;
import com.google.common.collect.ComparisonChain;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Ordering;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * show data command
 */
public class ShowDataCommand extends ShowCommand {
    private static final ShowResultSetMetaData SHOW_DATABASE_DATA_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("DbId", ScalarType.createVarchar(20)))
                    .addColumn(new Column("DbName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("Size", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("ChangelogSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RecycleSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RecycleRemoteSize", ScalarType.createVarchar(30)))
                    .build();

    private static final ShowResultSetMetaData SHOW_TABLE_DATA_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("TableName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("Size", ScalarType.createVarchar(30)))
                    .addColumn(new Column("ReplicaCount", ScalarType.createVarchar(20)))
                    .addColumn(new Column("RemoteSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("ChangelogSize", ScalarType.createVarchar(30)))
                    .build();

    private static final ShowResultSetMetaData SHOW_WAREHOUSE_DATA_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("DBName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("DataSize", ScalarType.createVarchar(20)))
                    .addColumn(new Column("RecycleSize", ScalarType.createVarchar(20)))
                    .addColumn(new Column("ChangelogSize", ScalarType.createVarchar(20)))
                    .build();

    // Row of the all-database and entire-warehouse listings that carries the query spill currently
    // held in object storage (cloud mode, spill_storage_type=remote). Spill is not attributable to a
    // database; it gets its own row and is included in the total. A user database name has to
    // start with a letter, so this name cannot collide with one.
    private static final String REMOTE_SPILL_ROW_NAME = "__remote_spill__";

    private static final ShowResultSetMetaData SHOW_INDEX_DATA_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("TableName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("IndexName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("Size", ScalarType.createVarchar(30)))
                    .addColumn(new Column("ReplicaCount", ScalarType.createVarchar(20)))
                    .addColumn(new Column("RowCount", ScalarType.createVarchar(20)))
                    .addColumn(new Column("RemoteSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("ChangelogSize", ScalarType.createVarchar(30)))
                    .build();

    private static final ImmutableList<String> SHOW_TABLE_DATA_META_DATA_ORIGIN =
            new ImmutableList.Builder<String>().add("TableName").add("Size").add("ReplicaCount")
                  .add("RemoteSize").add("ChangelogSize").build();

    private static final ImmutableList<String> SHOW_INDEX_DATA_META_DATA_ORIGIN =
            new ImmutableList.Builder<String>().add("TableName").add("IndexName").add("Size").add("ReplicaCount")
                    .add("RowCount").add("RemoteSize").add("ChangelogSize").build();

    private static final ShowResultSetMetaData SHOW_DETAILED_TABLE_DATA_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("TableName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("ReplicaCount", ScalarType.createVarchar(20)))
                    .addColumn(new Column("LocalTotalSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("LocalDataSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("LocalIndexSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteTotalSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteDataSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteIndexSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("LocalChangelogSize", ScalarType.createVarchar(30)))
                    .build();

    private static final ShowResultSetMetaData SHOW_DETAILED_INDEX_DATA_META_DATA =
            ShowResultSetMetaData.builder()
                    .addColumn(new Column("TableName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("IndexName", ScalarType.createVarchar(20)))
                    .addColumn(new Column("ReplicaCount", ScalarType.createVarchar(20)))
                    .addColumn(new Column("RowCount", ScalarType.createVarchar(20)))
                    .addColumn(new Column("LocalTotalSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("LocalDataSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("LocalIndexSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteTotalSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteDataSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("RemoteIndexSize", ScalarType.createVarchar(30)))
                    .addColumn(new Column("LocalChangelogSize", ScalarType.createVarchar(30)))
                    .build();

    private static final String WAREHOUSE = "entire_warehouse";
    private static final String DB_LIST = "db_names";

    TableNameInfo tableName;
    String dbName;
    List<List<String>> totalRows = Lists.newArrayList();
    List<List<Object>> totalRowsObject = Lists.newArrayList();

    private List<OrderKey> orderByElements = null;
    private List<OrderByPair> orderByPairs = null;

    private Map<String, String> properties = null;
    private boolean detailed = true;

    private long totalSize = 0;
    private long totalReplicaCount = 0;
    private long totalRemoteSize = 0;
    private long totalChangelogSize = 0;
    private long totalLocalInvertedSize = 0;
    private long totalLocalSegmentSize = 0;
    private long totalRemoteInvertedSize = 0;
    private long totalRemoteSegmentSize = 0;

    /**
     * constructor
     */
    public ShowDataCommand(TableNameInfo tableName, List<OrderKey> orderByElements,
                           Map<String, String> properties, boolean detailed) {
        super(PlanType.SHOW_DATA_COMMAND);
        this.tableName = tableName;
        this.orderByElements = orderByElements;
        this.properties = properties;
        this.detailed = detailed;
    }

    /**
     * validate
     */
    public void validate(ConnectContext ctx) throws UserException {
        if (getDbStatsByProperties()) {
            return;
        }
        dbName = ctx.getDatabase();
        if (Strings.isNullOrEmpty(dbName) && tableName == null) {
            getAllDbStats();
            return;
        }
        if (tableName != null) {
            tableName.analyze(ctx.getNameSpaceContext());
            // disallow external catalog
            Util.prohibitExternalCatalog(tableName.getCtl(), this.getClass().getSimpleName());
            dbName = tableName.getDb();
        } else {
            Util.prohibitExternalCatalog(ctx.getDefaultCatalog(), this.getClass().getSimpleName());
        }

        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(dbName);

        // order by
        if (orderByElements != null && !orderByElements.isEmpty()) {
            orderByPairs = new ArrayList<>();
            for (OrderKey orderByElement : orderByElements) {
                if (!(orderByElement.getExpr() instanceof Slot)) {
                    throw new AnalysisException("Should order by column");
                }
                Slot slot = (Slot) orderByElement.getExpr();
                int index = analyzeColumn(slot.getName(), tableName == null ? null : tableName.getTbl());
                OrderByPair orderByPair = new OrderByPair(index, !orderByElement.isAsc());
                orderByPairs.add(orderByPair);
            }
        }

        if (hasTable()) {
            if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(ConnectContext.get(), tableName,
                    PrivPredicate.SHOW)) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, "SHOW DATA",
                        ConnectContext.get().getQualifiedUser(),
                        ConnectContext.get().getRemoteIP(),
                        dbName + ": " + tableName);
            }
            OlapTable table = (OlapTable) db.getTableOrMetaException(tableName.getTbl(), TableIf.TableType.OLAP);
            getSingleTableStats(table);
        } else {
            getSingleDbStats(db);
        }
        return;
    }

    private void collectDbStats(Database db) {
        // sort by table name
        List<Table> tables = db.getTables();
        SortedSet<Table> sortedTables = new TreeSet<>(new Comparator<Table>() {
            @Override
            public int compare(Table t1, Table t2) {
                return t1.getName().compareTo(t2.getName());
            }
        });

        boolean isAdmin = Env.getCurrentEnv().getAccessManager()
                .checkGlobalPriv(ConnectContext.get(), PrivPredicate.ADMIN);
        for (Table table : tables) {
            if (!Env.getCurrentEnv().getAccessManager()
                    .checkTblPriv(ConnectContext.get(), InternalCatalog.INTERNAL_CATALOG_NAME, dbName,
                            table.getName(), PrivPredicate.SHOW)) {
                continue;
            }
            // admin users can see all temporary tables no matter they are created by which session
            if (!isAdmin) {
                // non admin user can only see temporary tables in current session
                if (table.isTemporary() && !Util.isTempTableInCurrentSession(table.getName())) {
                    continue;
                }
            }
            sortedTables.add(table);
        }

        for (Table table : sortedTables) {
            if (!table.isManagedTable()) {
                continue;
            }

            OlapTable olapTable = (OlapTable) table;
            long tableSize = 0;
            long replicaCount = 0;
            long remoteSize = 0;
            long changelogSize = 0;

            tableSize = olapTable.getDataSize();
            replicaCount = olapTable.getReplicaCount();
            remoteSize = olapTable.getRemoteDataSize();
            changelogSize = olapTable.getChangelogSize();

            boolean useDisplayName = false;
            if (!isAdmin && olapTable.isTemporary()) {
                useDisplayName = true;
            }
            String tableName = useDisplayName ? olapTable.getDisplayName() : olapTable.getName();
            if (!detailed) {
                totalRowsObject.add(Arrays.asList(tableName, tableSize, replicaCount, remoteSize, changelogSize));
            } else {
                long localIndexSize = olapTable.getLocalIndexFileSize();
                long localSegmentSize = olapTable.getLocalSegmentSize();
                long remoteIndexSize = olapTable.getRemoteIndexFileSize();
                long remoteSegmentSize = olapTable.getRemoteSegmentSize();
                totalRowsObject.add(Arrays.asList(table.getName(), tableSize, replicaCount, remoteSize,
                        localIndexSize, localSegmentSize, remoteIndexSize, remoteSegmentSize, changelogSize));
                totalLocalInvertedSize += localIndexSize;
                totalLocalSegmentSize += localSegmentSize;
                totalRemoteInvertedSize += remoteIndexSize;
                totalRemoteSegmentSize += remoteSegmentSize;
            }

            totalSize += tableSize;
            totalReplicaCount += replicaCount;
            totalRemoteSize += remoteSize;
            totalChangelogSize += changelogSize;
        } // end for tables
    }

    private void collectTableStats(OlapTable table) {
        // sort by index name
        Map<String, Long> sortedIndexNames = new TreeMap<String, Long>();
        for (Long indexId : table.getIndexIdToMeta(true).keySet()) {
            sortedIndexNames.put(table.getIndexNameById(indexId), indexId);
        }

        for (Long indexId : sortedIndexNames.values()) {
            long indexSize = 0;
            long indexReplicaCount = 0;
            long indexRowCount = 0;
            long indexRemoteSize = 0;
            long localIndexSize = 0;
            long localSegmentSize = 0;
            long remoteIndexSize = 0;
            long remoteSegmentSize = 0;
            long localChangelogSize = 0;
            for (Partition partition : table.getAllPartitions()) {
                MaterializedIndex mIndex = partition.getIndex(indexId);
                indexSize += mIndex.getDataSize(false, false);
                indexReplicaCount += mIndex.getReplicaCount();
                indexRowCount += mIndex.getRowCount() == -1 ? 0 : mIndex.getRowCount();
                indexRemoteSize += mIndex.getRemoteDataSize();
                localIndexSize += mIndex.getLocalIndexSize();
                localSegmentSize += mIndex.getLocalSegmentSize();
                remoteIndexSize += mIndex.getRemoteIndexSize();
                remoteSegmentSize += mIndex.getRemoteSegmentSize();
                localChangelogSize += mIndex.getChangelogSize();
            }

            String indexName = table.getIndexNameById(indexId);
            if (!detailed) {
                totalRowsObject.add(Arrays.asList(tableName, indexName, indexSize, indexReplicaCount,
                        indexRowCount, indexRemoteSize, localChangelogSize));
            } else {
                totalRowsObject.add(Arrays.asList(tableName, indexName, indexSize, indexReplicaCount, indexRowCount,
                        indexRemoteSize, localIndexSize, localSegmentSize, remoteIndexSize, remoteSegmentSize,
                        localChangelogSize));
            }

            totalSize += indexSize;
            totalReplicaCount += indexReplicaCount;
            totalRemoteSize += indexRemoteSize;
            totalLocalInvertedSize += localIndexSize;
            totalLocalSegmentSize += localSegmentSize;
            totalRemoteInvertedSize += remoteIndexSize;
            totalRemoteSegmentSize += remoteSegmentSize;
            totalChangelogSize += localChangelogSize;
        } // end for indices
    }

    private void sortResult() {
        if (orderByPairs != null && !orderByPairs.isEmpty()) {
            // k-> index, v-> isDesc
            Map<Integer, Boolean> sortMap = Maps.newLinkedHashMap();
            for (OrderByPair orderByPair : orderByPairs) {
                sortMap.put(orderByPair.getIndex(), orderByPair.isDesc());
            }
            totalRowsObject.sort(sortRows(sortMap));
        }
    }

    private void buildDbStatsOutput(long quota, long replicaQuota) {
        // for output
        for (List<Object> row : totalRowsObject) {
            if (!detailed) {
                totalRows.add(Arrays.asList(String.valueOf(row.get(0)),
                        DebugUtil.printByteWithUnit((long) row.get(1)), String.valueOf(row.get(2)),
                        DebugUtil.printByteWithUnit((long) row.get(3)),
                        DebugUtil.printByteWithUnit((long) row.get(4))));
            } else {
                totalRows.add(Arrays.asList(String.valueOf(row.get(0)), String.valueOf(row.get(2)),
                        DebugUtil.printByteWithUnit((long) row.get(1)), DebugUtil.printByteWithUnit((long) row.get(5)),
                        DebugUtil.printByteWithUnit((long) row.get(4)), DebugUtil.printByteWithUnit((long) row.get(3)),
                        DebugUtil.printByteWithUnit((long) row.get(7)),
                        DebugUtil.printByteWithUnit((long) row.get(6)),
                        DebugUtil.printByteWithUnit((long) row.get(8))));
            }
        }

        long left = Math.max(0, quota - totalSize);
        long replicaCountLeft = Math.max(0, replicaQuota - totalReplicaCount);

        if (!detailed) {
            totalRows.add(Arrays.asList("Total", DebugUtil.printByteWithUnit(totalSize),
                    String.valueOf(totalReplicaCount), DebugUtil.printByteWithUnit(totalRemoteSize),
                    DebugUtil.printByteWithUnit(totalChangelogSize)));
            totalRows.add(Arrays.asList("Quota", DebugUtil.printByteWithUnit(quota),
                    String.valueOf(replicaQuota), "", ""));
            totalRows.add(Arrays.asList("Left", DebugUtil.printByteWithUnit(left),
                    String.valueOf(replicaCountLeft), "", ""));
        } else {
            totalRows.add(Arrays.asList("Total", String.valueOf(totalReplicaCount),
                    DebugUtil.printByteWithUnit(totalSize),
                    DebugUtil.printByteWithUnit(totalLocalSegmentSize),
                    DebugUtil.printByteWithUnit(totalLocalInvertedSize),
                    DebugUtil.printByteWithUnit(totalRemoteSize),
                    DebugUtil.printByteWithUnit(totalRemoteSegmentSize),
                    DebugUtil.printByteWithUnit(totalRemoteInvertedSize),
                    DebugUtil.printByteWithUnit(totalChangelogSize)));
            totalRows.add(Arrays.asList("Quota", String.valueOf(replicaQuota),
                    DebugUtil.printByteWithUnit(quota), "", "", "", "", "", ""));
            totalRows.add(Arrays.asList("Left", String.valueOf(replicaCountLeft),
                    DebugUtil.printByteWithUnit(left), "", "", "", "", "", ""));
        }
    }

    private void buildTableStatsOutput() {
        for (int index = 0; index < totalRowsObject.size(); index++) {
            List<Object> row = totalRowsObject.get(index);
            String indexName = index == 0 ? tableName.getTbl() : "";
            if (!detailed) {
                totalRows.add(Arrays.asList(indexName, String.valueOf(row.get(1)),
                        DebugUtil.printByteWithUnit((long) row.get(2)), String.valueOf(row.get(3)),
                        String.valueOf(row.get(4)), DebugUtil.printByteWithUnit((long) row.get(5)),
                        DebugUtil.printByteWithUnit((long) row.get(6))));
            } else {
                totalRows.add(Arrays.asList(indexName, String.valueOf(row.get(1)),
                        String.valueOf(row.get(3)), String.valueOf(row.get(4)),
                        DebugUtil.printByteWithUnit((long) row.get(2)), DebugUtil.printByteWithUnit((long) row.get(7)),
                        DebugUtil.printByteWithUnit((long) row.get(6)), DebugUtil.printByteWithUnit((long) row.get(5)),
                        DebugUtil.printByteWithUnit((long) row.get(9)),
                        DebugUtil.printByteWithUnit((long) row.get(8)),
                        DebugUtil.printByteWithUnit((long) row.get(10))));
            }
        }

        // Total
        if (!detailed) {
            totalRows.add(Arrays.asList("", "Total", DebugUtil.printByteWithUnit(totalSize),
                    String.valueOf(totalReplicaCount), "", DebugUtil.printByteWithUnit(totalRemoteSize),
                    DebugUtil.printByteWithUnit(totalChangelogSize)));
        } else {
            totalRows.add(Arrays.asList("", "Total", String.valueOf(totalReplicaCount), "",
                    DebugUtil.printByteWithUnit(totalSize), DebugUtil.printByteWithUnit(totalLocalSegmentSize),
                    DebugUtil.printByteWithUnit(totalLocalInvertedSize),
                    DebugUtil.printByteWithUnit(totalRemoteSize),
                    DebugUtil.printByteWithUnit(totalRemoteSegmentSize),
                    DebugUtil.printByteWithUnit(totalRemoteInvertedSize),
                    DebugUtil.printByteWithUnit(totalChangelogSize)));
        }
    }

    // |TableName|Size|ReplicaCount|RemoteSize|
    // |TableName|ReplicaCount|LocalTotalSize|LocalDataSize|LocalIndexSize|
    //                        |RemoteTotalSize|RemoteDataSize|RemoteIndexSize|
    //                        |LocalChangelogSize|
    private void getSingleDbStats(Database db) {
        db.readLock();
        long quota = 0;
        long replicaQuota = 0;
        try {
            collectDbStats(db);
            quota = db.getDataQuota();
            replicaQuota = db.getReplicaQuota();
        } finally {
            db.readUnlock();
        }
        // sort by
        sortResult();
        buildDbStatsOutput(quota, replicaQuota);
    }

    // |TableName|IndexName|Size|ReplicaCount|RowCount|RemoteSize|
    // |TableName|IndexName|ReplicaCount||RowCount|LocalTotalSize |LocalDataSize |LocalIndexSize|
    //                                            |RemoteTotalSize|RemoteDataSize|RemoteIndexSize|
    //                                            |ChangelogSize|
    private void getSingleTableStats(OlapTable table) {
        table.readLock();
        try {
            collectTableStats(table);
        } finally {
            table.readUnlock();
        }
        // sort by
        sortResult();
        buildTableStatsOutput();
    }

    private int analyzeColumn(String columnName, String tableName) throws AnalysisException {
        ImmutableList<String> titles = SHOW_TABLE_DATA_META_DATA_ORIGIN;
        if (tableName != null) {
            titles = SHOW_INDEX_DATA_META_DATA_ORIGIN;
        }
        for (String title : titles) {
            if (title.equalsIgnoreCase(columnName)) {
                return titles.indexOf(title);
            }
        }

        throw new AnalysisException("Title name[" + columnName + "] does not exist");
    }

    private Comparator<List<Object>> sortRows(Map<Integer, Boolean> sortMap) {
        Ordering ordering = Ordering.natural();

        return new Comparator<List<Object>>() {
            @Override
            public int compare(final List<Object> o1, final List<Object> o2) {
                ComparisonChain comparisonChain = ComparisonChain.start();

                for (Map.Entry<Integer, Boolean> sort : sortMap.entrySet()) {
                    int index = sort.getKey();
                    boolean isDesc = sort.getValue();
                    comparisonChain = comparisonChain.compare(o1.get(index), o2.get(index),
                            isDesc ? ordering.reverse() : ordering);
                }
                return comparisonChain.result();
            }
        };
    }

    public boolean hasTable() {
        return this.tableName != null;
    }

    public List<List<String>> getResultRows() throws AnalysisException {
        return totalRows;
    }

    /**
     * getMetaData
     */
    public ShowResultSetMetaData getMetaData() {
        if (properties != null) {
            String value = properties.get(WAREHOUSE);
            if (value != null && value.equals("true")) {
                return SHOW_WAREHOUSE_DATA_META_DATA;
            }
        }

        if (Strings.isNullOrEmpty(dbName)) {
            return SHOW_DATABASE_DATA_META_DATA;
        }

        if (hasTable()) {
            if (!detailed) {
                return SHOW_INDEX_DATA_META_DATA;
            } else {
                return SHOW_DETAILED_INDEX_DATA_META_DATA;
            }
        } else {
            if (!detailed) {
                return SHOW_TABLE_DATA_META_DATA;
            } else {
                return SHOW_DETAILED_TABLE_DATA_META_DATA;
            }
        }
    }

    /**
     * toSql
     */
    public String toSql() {
        StringBuilder builder = new StringBuilder();
        builder.append("SHOW ");
        if (detailed) {
            builder.append("DETAILED DATA");
        } else {
            builder.append("DATA");
        }

        if (tableName != null) {
            builder.append(" FROM ");
            builder.append(tableName.toSql());
        }

        // Order By clause
        if (orderByElements != null) {
            builder.append(" ORDER BY ");
            for (int i = 0; i < orderByElements.size(); ++i) {
                builder.append(orderByElements.get(i).getExpr().toSql());
                builder.append((orderByElements.get(i).isAsc()) ? " ASC" : " DESC");
                builder.append((i + 1 != orderByElements.size()) ? ", " : "");
            }
        }
        return builder.toString();
    }

    @Override
    public String toString() {
        return toSql();
    }

    /**
     * Bytes of query spill currently held in object storage, summed over the alive BEs from their
     * latest disk reports. Only the master FE keeps these values, so the listings that show them
     * are forwarded to it (see toRedirectStatus).
     */
    private long getRemoteSpillSize() throws AnalysisException {
        long total = 0;
        for (Backend backend : Env.getCurrentSystemInfo().getAllBackendsByAllCluster().values()) {
            if (backend.isAlive()) {
                total += backend.getRemoteSpillBytes();
            }
        }
        return total;
    }

    // |DBName|DataSize|RecycleSize|ChangelogSize|
    private boolean getDbStatsByProperties() throws AnalysisException {
        if (properties == null) {
            return false;
        }
        String value = properties.get(WAREHOUSE);
        if (value != null && value.equals("true")) {
            List<String> dbList = null;
            String dbNames = properties.get(DB_LIST);
            if (dbNames != null) {
                dbList = Arrays.asList(dbNames.split(","));
            }
            Map<String, Long> dbToDataSize = Env.getCurrentInternalCatalog().getUsedDataQuota();
            Map<Long, Pair<Long, Long>> dbToRecycleSize = Env.getCurrentRecycleBin().getDbToRecycleSize();
            Long total = 0L;
            Long totalChangelogSize = 0L;
            Long totalRecycleSize = 0L;
            if (dbList == null) {
                for (Map.Entry<String, Long> pair : dbToDataSize.entrySet()) {
                    Database db = Env.getCurrentInternalCatalog().getDbNullable(pair.getKey());
                    if (db == null) {
                        continue;
                    }
                    Long changelogSize = 0L;
                    for (Table table : db.getTables()) {
                        if (table instanceof OlapTable) {
                            changelogSize += ((OlapTable) table).getChangelogSize();
                        }
                    }
                    Long recycleSize = dbToRecycleSize.getOrDefault(db.getId(), Pair.of(0L, 0L)).first;
                    List<String> result = Arrays.asList(db.getName(), String.valueOf(pair.getValue()),
                            String.valueOf(recycleSize), String.valueOf(changelogSize));
                    totalRows.add(result);
                    total += pair.getValue();
                    totalChangelogSize += changelogSize;
                    totalRecycleSize += recycleSize;
                    dbToRecycleSize.remove(db.getId());
                }

                // Append left database in recycle bin
                for (Map.Entry<Long, Pair<Long, Long>> entry : dbToRecycleSize.entrySet()) {
                    List<String> result = Arrays.asList("NULL:" + entry.getKey(),
                            "0", String.valueOf(entry.getValue().first), "0");
                    totalRows.add(result);
                    totalRecycleSize += entry.getValue().first;
                }
            } else {
                for (String databaseName : Env.getCurrentInternalCatalog().getDbNames()) {
                    Database db = Env.getCurrentInternalCatalog().getDbNullable(databaseName);
                    if (db == null) {
                        continue;
                    }
                    if (!dbList.contains(db.getName())) {
                        continue;
                    }
                    Long changelogSize = 0L;
                    for (Table table : db.getTables()) {
                        if (table instanceof OlapTable) {
                            changelogSize += ((OlapTable) table).getChangelogSize();
                        }
                    }
                    Long recycleSize = dbToRecycleSize.getOrDefault(db.getId(), Pair.of(0L, 0L)).first;
                    Long dataSize = dbToDataSize.getOrDefault(databaseName, 0L);
                    List<String> result = Arrays.asList(db.getName(), String.valueOf(dataSize),
                            String.valueOf(recycleSize), String.valueOf(changelogSize));
                    totalRows.add(result);
                    total += dataSize;
                    totalChangelogSize += changelogSize;
                    totalRecycleSize += recycleSize;
                }
            }
            // The spill row belongs to the whole warehouse, not to a list of databases.
            if (dbList == null && Config.isCloudMode()) {
                long remoteSpillSize = getRemoteSpillSize();
                totalRows.add(Arrays.asList(REMOTE_SPILL_ROW_NAME, String.valueOf(remoteSpillSize), "0", "0"));
                total += remoteSpillSize;
            }
            List<String> result = Arrays.asList("total", String.valueOf(total), String.valueOf(totalRecycleSize),
                    String.valueOf(totalChangelogSize));
            totalRows.add(result);
            return true;
        }
        return false;
    }

    // |DbId|DbName|Size|RemoteSize|ChangelogSize|RecycleSize|RecycleRemoteSize|
    private void getAllDbStats() throws AnalysisException {
        // check auth
        if (!Env.getCurrentEnv().getAccessManager().checkGlobalPriv(ConnectContext.get(), PrivPredicate.ADMIN)) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_SPECIFIC_ACCESS_DENIED_ERROR,
                    PrivPredicate.ADMIN.getPrivs().toString());
        }
        List<String> dbNames = Env.getCurrentInternalCatalog().getDbNames();
        if (dbNames == null || dbNames.isEmpty()) {
            return;
        }
        long totalSize = 0;
        long totalRemoteSize = 0;
        long totalChangelogSize = 0;
        long totalRecycleSize = 0;
        long totalRecycleRemoteSize = 0;
        Map<Long, Pair<Long, Long>> dbToRecycleSize = Env.getCurrentRecycleBin().getDbToRecycleSize();
        // show all database datasize
        for (String dbName : dbNames) {
            DatabaseIf db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
            if (db == null) {
                continue;
            }
            List<String> dbInfo = new ArrayList<>();
            db.readLock();
            try {
                dbInfo.add(String.valueOf(db.getId()));
                dbInfo.add(dbName);
                Pair<Long, Long> usedSize = ((Database) db).getUsedDataSize();
                long usedChangelogSize = 0;
                for (Table table : ((Database) db).getTables()) {
                    if (!table.isManagedTable()) {
                        continue;
                    }
                    usedChangelogSize += ((OlapTable) table).getChangelogSize();
                }
                dbInfo.add(String.valueOf(usedSize.first));
                dbInfo.add(String.valueOf(usedSize.second));
                dbInfo.add(String.valueOf(usedChangelogSize));
                totalSize += usedSize.first;
                totalRemoteSize += usedSize.second;
                totalChangelogSize += usedChangelogSize;
            } finally {
                db.readUnlock();
            }

            Pair<Long, Long> recycleSize = dbToRecycleSize.getOrDefault(db.getId(), Pair.of(0L, 0L));
            dbInfo.add(String.valueOf(recycleSize.first));
            dbInfo.add(String.valueOf(recycleSize.second));
            totalRecycleSize += recycleSize.first;
            totalRecycleRemoteSize += recycleSize.second;
            dbToRecycleSize.remove(db.getId());
            totalRows.add(dbInfo);
        }

        // Append left database in recycle bin
        for (Map.Entry<Long, Pair<Long, Long>> entry : dbToRecycleSize.entrySet()) {
            List<String> dbInfo = new ArrayList<>();
            dbInfo.add(String.valueOf(entry.getKey()));
            dbInfo.add("NULL");
            dbInfo.add("0");
            dbInfo.add("0");
            dbInfo.add("0");
            dbInfo.add(String.valueOf(entry.getValue().first));
            dbInfo.add(String.valueOf(entry.getValue().second));
            totalRecycleSize += entry.getValue().first;
            totalRecycleRemoteSize += entry.getValue().second;
            totalRows.add(dbInfo);
        }

        // Query spill held in object storage is not attributable to a database: its own row.
        if (Config.isCloudMode()) {
            long remoteSpillSize = getRemoteSpillSize();
            totalRows.add(Arrays.asList("NULL", REMOTE_SPILL_ROW_NAME, String.valueOf(remoteSpillSize),
                    "0", "0", "0", "0"));
            totalSize += remoteSpillSize;
        }

        // calc total size
        List<String> dbInfo = new ArrayList<>();
        dbInfo.add("Total");
        dbInfo.add("NULL");
        dbInfo.add(String.valueOf(totalSize));
        dbInfo.add(String.valueOf(totalRemoteSize));
        dbInfo.add(String.valueOf(totalChangelogSize));
        dbInfo.add(String.valueOf(totalRecycleSize));
        dbInfo.add(String.valueOf(totalRecycleRemoteSize));
        totalRows.add(dbInfo);
    }

    @Override
    public ShowResultSet doRun(ConnectContext ctx, StmtExecutor executor) throws Exception {
        validate(ctx);
        return new ShowResultSet(getMetaData(), totalRows);
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitShowDataCommand(this, context);
    }

    @Override
    public RedirectStatus toRedirectStatus() {
        // In cloud mode the master FE keeps the remote spill size reported by BEs, and follower FEs
        // may not have synced tablet row counts yet. Forward the listings that read them; the other
        // forms are served locally as before.
        if (!Config.isCloudMode()) {
            return RedirectStatus.NO_FORWARD;
        }
        if (properties != null && "true".equals(properties.get(WAREHOUSE))) {
            return properties.get(DB_LIST) == null ? RedirectStatus.FORWARD_NO_SYNC
                    : RedirectStatus.NO_FORWARD;
        }
        if (tableName != null) {
            return RedirectStatus.FORWARD_NO_SYNC;
        }
        return Strings.isNullOrEmpty(ConnectContext.get().getDatabase())
                ? RedirectStatus.FORWARD_NO_SYNC : RedirectStatus.NO_FORWARD;
    }
}
