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

import org.apache.doris.alter.QuotaType;
import org.apache.doris.analysis.DataSortInfo;
import org.apache.doris.analysis.DistributionDesc;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.KeysDesc;
import org.apache.doris.analysis.MultiPartitionDesc;
import org.apache.doris.analysis.PartitionDesc;
import org.apache.doris.analysis.PartitionKeyDesc;
import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.backup.RestoreJob;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.ColocateGroupSchema;
import org.apache.doris.catalog.ColocateTableIndex;
import org.apache.doris.catalog.ColocateTableIndex.GroupId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.DatabaseProperty;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.DistributionInfo.DistributionInfoType;
import org.apache.doris.catalog.DynamicPartitionProperty;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.FunctionUtil;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.MetaIdGenerator.IdGeneratorBuffer;
import org.apache.doris.catalog.MysqlCompatibleDatabase;
import org.apache.doris.catalog.MysqlDb;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.OlapTableFactory;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.RecyclePartitionParam;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Replica.ReplicaState;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletBinlogConfig;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.TableStreamBuildFactory;
import org.apache.doris.clone.DynamicPartitionScheduler;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.transaction.CloudGlobalTransactionMgr;
import org.apache.doris.cluster.Cluster;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.CountingDataOutputStream;
import org.apache.doris.common.lock.MonitoredReentrantLock;
import org.apache.doris.common.util.BufferSizeUtil;
import org.apache.doris.common.util.DbUtil;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DynamicPartitionUtil;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.event.DropPartitionEvent;
import org.apache.doris.foundation.type.ResultOr;
import org.apache.doris.info.TableNameInfoUtils;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.SqlCacheContext.FullTableName;
import org.apache.doris.nereids.trees.plans.commands.CreateStreamCommand;
import org.apache.doris.nereids.trees.plans.commands.DropCatalogRecycleBinCommand.IdType;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionLikeOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddRollupOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterMultiPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.AlterOp;
import org.apache.doris.nereids.trees.plans.commands.info.CreateStreamInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionOp;
import org.apache.doris.persist.AlterDatabasePropertyInfo;
import org.apache.doris.persist.AutoIncrementIdUpdateLog;
import org.apache.doris.persist.ColocatePersistInfo;
import org.apache.doris.persist.CreateDbInfo;
import org.apache.doris.persist.DatabaseInfo;
import org.apache.doris.persist.DropDbInfo;
import org.apache.doris.persist.DropInfo;
import org.apache.doris.persist.DropPartitionInfo;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.PartitionPersistInfo;
import org.apache.doris.persist.RecoverInfo;
import org.apache.doris.persist.ReplicaPersistInfo;
import org.apache.doris.persist.TruncateTableInfo;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.resource.Tag;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.CreateReplicaTask;
import org.apache.doris.task.DropReplicaTask;
import org.apache.doris.thrift.TCompressionType;
import org.apache.doris.thrift.TEncryptionAlgorithm;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageFormat;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTabletRole;
import org.apache.doris.thrift.TTabletType;
import org.apache.doris.thrift.TTaskType;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.time.StopWatch;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.Nullable;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * The Internal catalog will manage all self-managed meta object in a Doris cluster.
 * Such as Database, tables, etc.
 * There is only one internal catalog in a cluster. And its id is always 0.
 */
public class InternalCatalog implements CatalogIf<Database> {
    /** @deprecated Use {@link org.apache.doris.catalog.NameSpaceContext#INTERNAL_CATALOG_NAME} instead. */
    @Deprecated
    public static final String INTERNAL_CATALOG_NAME = org.apache.doris.catalog.NameSpaceContext.INTERNAL_CATALOG_NAME;
    public static final long INTERNAL_CATALOG_ID = 0L;

    private static final Logger LOG = LogManager.getLogger(InternalCatalog.class);

    private MonitoredReentrantLock lock = new MonitoredReentrantLock(true);
    private transient ConcurrentHashMap<Long, Database> idToDb = new ConcurrentHashMap<>();
    private transient ConcurrentHashMap<String, Database> fullNameToDb = new ConcurrentHashMap<>();



    public InternalCatalog() {
        // create internal databases
        List<MysqlCompatibleDatabase> mysqlCompatibleDatabases = new ArrayList<>();
        mysqlCompatibleDatabases.add(new InfoSchemaDb());
        mysqlCompatibleDatabases.add(new MysqlDb());
        MysqlCompatibleDatabase.COUNT = 2;

        for (MysqlCompatibleDatabase idb : mysqlCompatibleDatabases) {
            // do not call unprotectedCreateDb, because it will cause loop recursive when initializing Env singleton
            idToDb.put(idb.getId(), idb);
            fullNameToDb.put(idb.getFullName(), idb);
        }
    }

    @Override
    public String getType() {
        return "internal";
    }

    @Override
    public long getId() {
        return INTERNAL_CATALOG_ID;
    }

    @Override
    public String getName() {
        return INTERNAL_CATALOG_NAME;
    }

    @Override
    public List<String> getDbNames() {
        return Lists.newArrayList(fullNameToDb.keySet());
    }

    public List<Long> getDbIds() {
        return Lists.newArrayList(idToDb.keySet());
    }

    public int getDbNum() {
        return idToDb.size();
    }

    @Nullable
    @Override
    public Database getDbNullable(String dbName) {
        if (StringUtils.isEmpty(dbName)) {
            return null;
        }
        if (fullNameToDb.containsKey(dbName)) {
            return fullNameToDb.get(dbName);
        } else {
            // This maybe a information_schema db request, and information_schema db name is case insensitive.
            // So, we first extract db name to check if it is information_schema.
            // Then we reassemble the origin cluster name with lower case db name,
            // and finally get information_schema db from the name map.
            if (dbName.equalsIgnoreCase(InfoSchemaDb.DATABASE_NAME)) {
                return fullNameToDb.get(InfoSchemaDb.DATABASE_NAME);
            }
        }
        return null;
    }

    @Nullable
    @Override
    public Database getDbNullable(long dbId) {
        return idToDb.get(dbId);
    }

    @Override
    public Map<String, String> getProperties() {
        return Maps.newHashMap();
    }

    @Override
    public void modifyCatalogName(String name) {
        LOG.warn("Ignore the modify catalog name in build-in catalog.");
    }

    @Override
    public void modifyCatalogProps(Map<String, String> props) {
        LOG.warn("Ignore the modify catalog props in build-in catalog.");
    }

    @Override
    public String getComment() {
        return "Doris internal catalog";
    }

    public List<String> getTableNameByTableId(long tableId) {
        for (Database db : fullNameToDb.values()) {
            Table table = db.getTableNullable(tableId);
            if (table != null) {
                return Lists.newArrayList(INTERNAL_CATALOG_NAME, db.getFullName(), table.getName());
            }
        }
        return null;
    }

    public Table getTableByTableId(Long tableId) {
        for (Database db : fullNameToDb.values()) {
            Table table = db.getTableNullable(tableId);
            if (table != null) {
                return table;
            }
        }
        return null;
    }

    // Use tryLock to avoid potential dead lock
    private boolean tryLock(boolean mustLock) {
        while (true) {
            try {
                if (!lock.tryLock(Config.catalog_try_lock_timeout_ms, TimeUnit.MILLISECONDS)) {
                    // to see which thread held this lock for long time.
                    Thread owner = lock.getOwner();
                    if (owner != null) {
                        // There are many catalog timeout during regression test
                        // And this timeout should not happen very often, so it could be info log
                        LOG.info("catalog lock is held by: {}", Util.dumpThread(owner, 10));
                    }

                    if (mustLock) {
                        continue;
                    } else {
                        return false;
                    }
                }
                return true;
            } catch (InterruptedException e) {
                LOG.warn("got exception while getting catalog lock", e);
                if (mustLock) {
                    continue;
                } else {
                    return lock.isHeldByCurrentThread();
                }
            }
        }
    }

    public List<Database> getDbs() {
        return Lists.newArrayList(idToDb.values());
    }

    private void unlock() {
        if (lock.isHeldByCurrentThread()) {
            this.lock.unlock();
        }
    }

    /**
     * create the tablet inverted index from metadata.
     */
    public void recreateTabletInvertIndex() {
        // create inverted index
        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        for (Database db : this.fullNameToDb.values()) {
            long dbId = db.getId();
            for (Table table : db.getTables()) {
                if (!table.isManagedTable()) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) table;
                long tableId = olapTable.getId();
                Collection<Partition> allPartitions = olapTable.getAllPartitions();
                for (Partition partition : allPartitions) {
                    long partitionId = partition.getId();
                    TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(partitionId)
                            .getStorageMedium();
                    for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.ALL, true)) {
                        long indexId = index.getId();
                        int schemaHash = olapTable.getSchemaHashByIndexId(indexId);
                        for (Tablet tablet : index.getTablets()) {
                            TabletMeta tabletMeta = new TabletMeta(dbId, tableId, partitionId, indexId, schemaHash,
                                    medium, index.isChangelog());
                            long tabletId = tablet.getId();
                            invertedIndex.addTablet(tabletId, tabletMeta);
                            for (Replica replica : tablet.getReplicas()) {
                                invertedIndex.addReplica(tabletId, replica);
                            }
                        }
                    } // end for indices
                } // end for partitions
            } // end for tables
        } // end for dbs
    }

    /**
     * Entry of creating a database.
     *
     * @param dbName
     * @param ifNotExists
     * @param properties
     * @throws DdlException
     */
    public void createDb(String dbName, boolean ifNotExists, Map<String, String> properties) throws DdlException {
        long id = Env.getCurrentEnv().getNextId();
        Database db = new Database(id, dbName);
        // check and analyze database properties before create database
        db.checkStorageVault(properties);
        db.setDbProperties(new DatabaseProperty(properties));

        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire catalog lock. Try again");
        }
        try {
            if (fullNameToDb.containsKey(dbName)) {
                if (ifNotExists) {
                    LOG.info("create database[{}] which already exists", dbName);
                    return;
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_DB_CREATE_EXISTS, dbName);
                }
            } else {
                if (!db.tryWriteLock(100, TimeUnit.SECONDS)) {
                    LOG.warn("try lock failed, create database failed {}", dbName);
                    ErrorReport.reportDdlException(ErrorCode.ERR_EXECUTE_TIMEOUT,
                            "create database " + dbName + " time out");
                }
                try {
                    unprotectCreateDb(db);
                    CreateDbInfo dbInfo = new CreateDbInfo(InternalCatalog.INTERNAL_CATALOG_NAME, db.getName(), db);
                    Env.getCurrentEnv().getEditLog().logCreateDb(dbInfo);
                } finally {
                    db.writeUnlock();
                }
            }
        } finally {
            unlock();
        }
        LOG.info("create dbName = " + dbName + ", id = " + id);
    }

    /**
     * For replaying creating database.
     *
     * @param db
     */
    public void unprotectCreateDb(Database db) {
        idToDb.put(db.getId(), db);
        fullNameToDb.put(db.getFullName(), db);
        Env.getCurrentGlobalTransactionMgr().addDatabaseTransactionMgr(db.getId());
    }

    /**
     * replayCreateDb.
     *
     * @param db
     */
    public void replayCreateDb(Database db, String newDbName) {
        tryLock(true);
        try {
            if (!Strings.isNullOrEmpty(newDbName)) {
                db.setNameWithLock(newDbName);
            }
            unprotectCreateDb(db);
        } finally {
            unlock();
        }
    }

    @Override
    public void dropDb(String dbName, boolean ifExists, boolean force) throws DdlException {
        LOG.info("begin drop database[{}], is force : {}", dbName, force);

        List<Function> forceDroppedFunctions = Collections.emptyList();
        List<BaseTableInfo> droppedOlapTableInfos = Collections.emptyList();
        EditLogItem dropDbEdit;
        List<EditLogItem> mtmvInvalidationEdits;
        // 1. check if database exists
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire catalog lock. Try again");
        }
        String droppedDbName;
        try {
            if (!fullNameToDb.containsKey(dbName)) {
                if (ifExists) {
                    LOG.info("drop database[{}] which does not exist", dbName);
                    return;
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_DB_DROP_EXISTS, dbName);
                }
            }

            // 2. drop tables in db
            Database db = this.fullNameToDb.get(dbName);
            db.writeLock();
            long recycleTime = 0;
            try {
                if (!force) {
                    if (Env.getCurrentGlobalTransactionMgr().existCommittedTxns(db.getId(), null, null)) {
                        throw new DdlException(
                            "There are still some transactions in the COMMITTED state waiting to be completed. "
                                + "The database [" + dbName
                                + "] cannot be dropped. If you want to forcibly drop(cannot be recovered),"
                                + " please use \"DROP database FORCE\".");
                    }
                }

                // save table names for recycling
                Set<String> tableNames = db.getTableNamesWithLock();
                List<Table> tableList = db.getTablesOnIdOrder();
                Set<Long> tableIds = Sets.newHashSet();
                for (Table table : tableList) {
                    tableIds.add(table.getId());
                }
                MetaLockUtils.writeLockTables(tableList);
                try {
                    if (!force) {
                        for (Table table : tableList) {
                            if (table.isManagedTable()) {
                                OlapTable olapTable = (OlapTable) table;
                                if (olapTable.getState() != OlapTableState.NORMAL) {
                                    throw new DdlException("The table [" + olapTable.getState() + "]'s state is "
                                        + olapTable.getState() + ", cannot be dropped."
                                        + " please cancel the operation on olap table firstly."
                                        + " If you want to forcibly drop(cannot be recovered),"
                                        + " please use \"DROP table FORCE\".");
                                }
                            }
                        }
                    }
                    if (force) {
                        forceDroppedFunctions = db.getFunctions();
                    }
                    // Snapshot BaseTableInfo for OlapTables before db is removed from catalog, because
                    // Table.getDatabase() resolves via fullNameToDb and returns null after dropDb removes it.
                    List<BaseTableInfo> olapTableInfos = new ArrayList<>();
                    for (Table table : tableList) {
                        if (table instanceof OlapTable) {
                            olapTableInfos.add(new BaseTableInfo(table));
                        }
                    }
                    droppedOlapTableInfos = olapTableInfos;
                    unprotectDropDb(db, force, false, 0);
                } finally {
                    MetaLockUtils.writeUnlockTables(tableList);
                }

                Env.getCurrentRecycleBin().recycleDatabase(db, tableNames, tableIds, false, force, 0);
                recycleTime = Env.getCurrentRecycleBin().getRecycleTimeById(db.getId());
            } finally {
                db.writeUnlock();
            }

            // 3. remove db from catalog
            droppedDbName = db.getFullName();
            idToDb.remove(db.getId());
            fullNameToDb.remove(droppedDbName);
            Env.getCurrentEnv().getFunctionRegistry().dropUdfByDb(droppedDbName);
            DropDbInfo info = new DropDbInfo(dbName, force, recycleTime);
            Env.getCurrentEnv().getQueryStats().clear(Env.getCurrentEnv().getCurrentCatalog().getId(), db.getId());
            Env.getCurrentEnv().getDictionaryManager().dropDbDictionaries(dbName);
            dropDbEdit = Env.getCurrentEnv().getEditLog().submitEdit(OperationType.OP_DROP_DB, info);
            // Invalidate dependent MVs before releasing the catalog lock so a concurrent CREATE/RECOVER
            // DATABASE reusing the same db/table name cannot be falsely invalidated by name-based matching.
            mtmvInvalidationEdits = Env.getCurrentEnv().getMtmvService().dropTablesAsync(droppedOlapTableInfos);
            Env.getCurrentEnv().getSqlCacheManager()
                    .invalidateMetadataVersionsAboutDatabase(INTERNAL_CATALOG_NAME, droppedDbName);
            Env.getCurrentEnv().invalidateSortedPartitionsCacheAboutDatabase(INTERNAL_CATALOG_NAME, droppedDbName);
        } finally {
            unlock();
        }
        // Every dropped table/view already invalidated dependent MTMV rewrite caches under lock in
        // unprotectDropTable; only sweep obsolete SQL cache entries after unlock so a concurrent
        // CREATE DATABASE with the same name cannot have its fresh MTMV plans wiped.
        Env.getCurrentEnv().sweepSqlCacheAboutDatabase(INTERNAL_CATALOG_NAME, droppedDbName);

        dropDbEdit.await();
        for (EditLogItem edit : mtmvInvalidationEdits) {
            edit.await();
        }
        FunctionUtil.submitCleanUdfCacheTasks(forceDroppedFunctions);
        LOG.info("finish drop database[{}], is force : {}", dbName, force);
    }

    public void unprotectDropDb(Database db, boolean isForeDrop, boolean isReplay, long recycleTime)
            throws DdlException {
        // Pre-drop all constraints for this database to avoid ordering-dependent FK check failures.
        // Without this, if table B has an FK referencing table A's PK, and B is iterated before A,
        // dropping A would fail because B's FK still exists.
        Env.getCurrentEnv().getConstraintManager().dropDatabaseConstraints(
                InternalCatalog.INTERNAL_CATALOG_NAME, db.getFullName());
        for (Table table : db.getTables()) {
            unprotectDropTable(db, table, isForeDrop, isReplay, recycleTime);
        }
        if (!db.getTables().isEmpty()) {
            throw new IllegalStateException("Database " + db.getFullName() + " is not empty. Contains tables: "
                                            + db.getTableIds().stream().collect(Collectors.toSet()));
        }
        if (!db.getTableNames().isEmpty()) {
            throw new IllegalStateException("Database " + db.getFullName() + " is not empty. Contains tables: "
                                            + db.getTableNames().stream().collect(Collectors.toSet()));
        }
        db.markDropped();
    }

    public void replayDropDb(String dbName, boolean isForceDrop, Long recycleTime) throws DdlException {
        tryLock(true);
        try {
            Database db = fullNameToDb.get(dbName);
            db.writeLock();
            try {
                Set<String> tableNames = db.getTableNamesWithLock();
                List<Table> tableList = db.getTablesOnIdOrder();
                Set<Long> tableIds = Sets.newHashSet();
                for (Table table : tableList) {
                    tableIds.add(table.getId());
                }
                MetaLockUtils.writeLockTables(tableList);
                try {
                    unprotectDropDb(db, isForceDrop, true, recycleTime);
                } finally {
                    MetaLockUtils.writeUnlockTables(tableList);
                }
                Env.getCurrentRecycleBin().recycleDatabase(db, tableNames, tableIds, true, isForceDrop, recycleTime);
                Env.getCurrentEnv().getQueryStats().clear(Env.getCurrentEnv().getInternalCatalog().getId(), db.getId());
            } finally {
                db.writeUnlock();
            }

            fullNameToDb.remove(dbName);
            idToDb.remove(db.getId());
            Env.getCurrentEnv().getFunctionRegistry().dropUdfByDb(dbName);
        } finally {
            unlock();
        }
    }

    public void recoverDatabase(String dbName, long dbId, String newDbName) throws DdlException {
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire catalog lock. Try again");
        }
        String recoveredDbName;
        try {
            // check is new db with same name already exist
            String targetDbName = Strings.isNullOrEmpty(newDbName) ? dbName : newDbName;
            if (getDb(targetDbName).isPresent()) {
                throw new DdlException("Database[" + targetDbName + "] already exist.");
            }

            Database db = Env.getCurrentRecycleBin().recoverDatabase(dbName, dbId);
            db.writeLock();
            List<Table> tableList = db.getTablesOnIdOrder();
            MetaLockUtils.writeLockTables(tableList);
            try {
                if (!Strings.isNullOrEmpty(newDbName)) {
                    db.setNameWithLock(newDbName);
                }
                recoveredDbName = db.getFullName();
                // Advance the destination database revision before exposing the recovered DB so
                // concurrent queries that resolve it while waiting for table locks observe the
                // post-recovery revision.
                Env.getCurrentEnv().getSqlCacheManager()
                        .invalidateMetadataVersionsAboutDatabase(INTERNAL_CATALOG_NAME, recoveredDbName);
                // add db to catalog
                fullNameToDb.put(recoveredDbName, db);
                idToDb.put(db.getId(), db);
                // log
                RecoverInfo recoverInfo = new RecoverInfo(db.getId(), -1L, -1L, newDbName, "", "", "", "");
                Env.getCurrentEnv().getEditLog().logRecoverDb(recoverInfo);
                // Clear pre-recovery sorted-partition entries before unlocking so fresh ranges
                // populated by queries after unlock are never discarded by deferred cleanup.
                Env.getCurrentEnv().invalidateSortedPartitionsCacheAboutDatabase(
                        INTERNAL_CATALOG_NAME, recoveredDbName);
                db.unmarkDropped();
                registerDbFunctionsToNereids(db);
            } finally {
                MetaLockUtils.writeUnlockTables(tableList);
                db.writeUnlock();
            }
            LOG.info("recover database[{}]", db.getId());
        } finally {
            unlock();
        }
        Env.getCurrentEnv().sweepSqlCacheAboutDatabase(INTERNAL_CATALOG_NAME, recoveredDbName);
    }

    public void recoverTable(String dbName, String tableName, String newTableName, long tableId) throws DdlException {
        Database db = getDbOrDdlException(dbName);
        long recoveredTableId;
        boolean shouldSweepSqlCache;
        FullTableName recoveredFullName;
        db.writeLockOrDdlException();
        try {
            if (Strings.isNullOrEmpty(newTableName)) {
                if (db.getTable(tableName).isPresent()) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
                }
            } else {
                if (db.getTable(newTableName).isPresent()) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, newTableName);
                }
            }
            if (!Env.getCurrentRecycleBin().recoverTable(db, tableName, tableId, newTableName)) {
                ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_TABLE, tableName, dbName);
            }
            String targetTableName = Strings.isNullOrEmpty(newTableName) ? tableName : newTableName;
            Table recoveredTable = db.getTableNullable(targetTableName);
            recoveredTableId = recoveredTable == null ? -1L : recoveredTable.getId();
            shouldSweepSqlCache = recoveredTable == null
                    || recoveredTable instanceof OlapTable || recoveredTable instanceof View;
            String canonicalTableName = recoveredTable == null ? targetTableName : recoveredTable.getName();
            recoveredFullName = new FullTableName(INTERNAL_CATALOG_NAME, db.getFullName(), canonicalTableName);
        } finally {
            db.writeUnlock();
        }
        if (shouldSweepSqlCache) {
            Env.getCurrentEnv().sweepSqlCacheAboutTable(recoveredTableId, recoveredFullName);
        }
        Env.getCurrentEnv().invalidateMtmvRewriteCaches(
                INTERNAL_CATALOG_NAME, recoveredFullName.db, recoveredFullName.table);
    }

    public void recoverPartition(String dbName, String tableName, String partitionName,
                                    String newPartitionName, long partitionId) throws DdlException {
        Database db = getDbOrDdlException(dbName);
        OlapTable olapTable = db.getOlapTableOrDdlException(tableName);
        olapTable.writeLockOrDdlException();
        try {
            if (Strings.isNullOrEmpty(newPartitionName)) {
                if (olapTable.getPartition(partitionName) != null) {
                    throw new DdlException("partition[" + partitionName + "] "
                            + "already exist in table[" + tableName + "]");
                }
            } else {
                if (olapTable.getPartition(newPartitionName) != null) {
                    throw new DdlException("partition[" + newPartitionName + "] "
                            + "already exist in table[" + tableName + "]");
                }
            }

            Env.getCurrentRecycleBin().recoverPartition(db.getId(), olapTable, partitionName,
                                                            partitionId, newPartitionName);
        } finally {
            olapTable.writeUnlock();
        }
    }

    public void dropCatalogRecycleBin(IdType idType, long id) throws DdlException {
        switch (idType) {
            case DATABASE_ID:
                Env.getCurrentRecycleBin().eraseDatabaseInstantly(id);
                LOG.info("drop database[{}] in catalog recycle bin", id);
                break;
            case TABLE_ID:
                Env.getCurrentRecycleBin().eraseTableInstantly(id);
                LOG.info("drop table[{}] in catalog recycle bin", id);
                break;
            case PARTITION_ID:
                Env.getCurrentRecycleBin().erasePartitionInstantly(id);
                LOG.info("drop partition[{}] in catalog recycle bin", id);
                break;
            default:
                String message = "DROP CATALOG RECYCLE BIN: idType should be 'DbId', 'TableId' or 'PartitionId'.";
                throw new DdlException(message);
        }
    }

    public void replayRecoverDatabase(RecoverInfo info) {
        long dbId = info.getDbId();
        String newDbName = info.getNewDbName();
        Database db = Env.getCurrentRecycleBin().replayRecoverDatabase(dbId);

        // add db to catalog
        replayCreateDb(db, newDbName);
        db.unmarkDropped();
        registerDbFunctionsToNereids(db);
        LOG.info("replay recover db[{}]", dbId);
    }

    private void registerDbFunctionsToNereids(Database db) {
        // A recovered database reuses catalog Function objects, so rebuild their Nereids builders.
        for (Function function : db.getFunctions()) {
            FunctionUtil.translateToNereids(db.getFullName(), function);
        }
    }

    public void alterDatabaseQuota(String dbName, QuotaType quotaType, long quotaValue) throws DdlException {
        Database db = getDbOrDdlException(dbName);
        db.writeLockOrDdlException();
        try {
            if (quotaType == QuotaType.DATA) {
                db.setDataQuota(quotaValue);
            } else if (quotaType == QuotaType.REPLICA) {
                db.setReplicaQuota(quotaValue);
            } else if (quotaType == QuotaType.TRANSACTION) {
                db.setTransactionQuotaSize(quotaValue);
            }

            DatabaseInfo dbInfo = new DatabaseInfo(dbName, "", quotaValue, quotaType);
            Env.getCurrentEnv().getEditLog().logAlterDb(dbInfo);
        } finally {
            db.writeUnlock();
        }
    }

    public void replayAlterDatabaseQuota(String dbName, long quota, QuotaType quotaType) throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(dbName);
        db.writeLock();
        try {
            if (quotaType == QuotaType.DATA) {
                db.setDataQuota(quota);
            } else if (quotaType == QuotaType.REPLICA) {
                db.setReplicaQuota(quota);
            } else if (quotaType == QuotaType.TRANSACTION) {
                db.setTransactionQuotaSize(quota);
            }
        } finally {
            db.writeUnlock();
        }
    }

    public void alterDatabaseProperty(String dbName, Map<String, String> properties) throws DdlException {
        Database db = (Database) getDbOrDdlException(dbName);
        long dbId = db.getId();

        db.writeLockOrDdlException();
        try {
            boolean update = db.updateDbProperties(properties);
            if (!update) {
                return;
            }

            AlterDatabasePropertyInfo info = new AlterDatabasePropertyInfo(dbId, dbName, properties);
            Env.getCurrentEnv().getEditLog().logAlterDatabaseProperty(info);
        } finally {
            db.writeUnlock();
        }
    }

    public void replayAlterDatabaseProperty(String dbName, Map<String, String> properties)
            throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(dbName);
        db.writeLock();
        try {
            db.replayUpdateDbProperties(properties);
        } finally {
            db.writeUnlock();
        }
    }

    public void renameDatabase(String dbName, String newDbName) throws DdlException {

        if (dbName.equals(newDbName)) {
            throw new DdlException("Same database name");
        }

        Database db = null;
        // catalog lock
        if (!tryLock(false)) {
            throw new DdlException("Failed to acquire catalog lock. Try again");
        }
        boolean hadRelations = false;
        try {
            // check if db exists
            db = fullNameToDb.get(dbName);
            if (db == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
            }
            // check if name is already used
            if (fullNameToDb.get(newDbName) != null) {
                throw new DdlException("Database name[" + newDbName + "] is already used");
            }
            // db lock
            db.writeLock();
            try {
                hadRelations = !db.getTables().isEmpty();
                // 1. rename db
                db.setNameWithoutLock(newDbName);

                // 2. fence both old and new names BEFORE exposing newDbName so concurrent queries
                // resolving newDbName while journaling waits observe post-rename revisions.
                fullNameToDb.remove(dbName);
                Env.getCurrentEnv().getSqlCacheManager()
                        .invalidateMetadataVersionsAboutDatabase(INTERNAL_CATALOG_NAME, dbName);
                Env.getCurrentEnv().getSqlCacheManager()
                        .invalidateMetadataVersionsAboutDatabase(INTERNAL_CATALOG_NAME, newDbName);
                fullNameToDb.put(newDbName, db);

                DatabaseInfo dbInfo = new DatabaseInfo(dbName, newDbName, -1L, QuotaType.NONE);
                Env.getCurrentEnv().getEditLog().logDatabaseRename(dbInfo);
                if (hadRelations) {
                    Env.getCurrentEnv().invalidateSortedPartitionsCacheAboutDatabase(INTERNAL_CATALOG_NAME, dbName);
                }
            } finally {
                // db lock
                db.writeUnlock();
            }
        } finally {
            // catalog lock
            unlock();
        }
        if (hadRelations) {
            // Rename does not transition dependent MTMVs to SCHEMA_CHANGE, so only sweep SQL
            // cache here in a single pass across both names; skip full-cache walks for empty DBs.
            Env.getCurrentEnv().sweepSqlCacheAboutDatabases(
                    INTERNAL_CATALOG_NAME, Sets.newHashSet(dbName, newDbName));
        }

        LOG.info("rename database[{}] to [{}]", dbName, newDbName);
    }

    public void replayRenameDatabase(String dbName, String newDbName) {
        tryLock(true);
        try {
            Database db = fullNameToDb.get(dbName);
            db.setName(newDbName);
            fullNameToDb.remove(dbName);
            fullNameToDb.put(newDbName, db);
        } finally {
            unlock();
        }

        LOG.info("replay rename database {} to {}", dbName, newDbName);
    }

    @Override
    public void dropTable(String dbName, String tableName, boolean isView, boolean isMtmv, boolean isStream,
            boolean ifExists, boolean mustTemporary, boolean force) throws DdlException {
        Map<String, Long> costTimes = new TreeMap<String, Long>();
        StopWatch watch = StopWatch.createStarted();
        LOG.info("begin to drop table: {} from db: {}, is force: {}", tableName, dbName, force);

        // check database
        Database db = getDbOrDdlException(dbName);
        if (db instanceof MysqlCompatibleDatabase) {
            throw new DdlException("Drop table from this database is not allowed.");
        }

        db.writeLockOrDdlException();
        watch.split();
        costTimes.put("1:dbWriteLock", watch.getSplitTime());
        try {
            Table table = db.getTableNullable(tableName);
            if (table == null) {
                if (ifExists) {
                    LOG.info("drop table[{}] which does not exist", tableName);
                    return;
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_TABLE, tableName, dbName);
                }
            }
            // Check if a view
            if (isView) {
                if (!(table instanceof View)) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "VIEW",
                            genDropHint(dbName, table));
                }
            } else {
                if (table instanceof View) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "TABLE",
                            genDropHint(dbName, table));
                }
            }

            if (!isMtmv && table instanceof MTMV) {
                ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "TABLE",
                        genDropHint(dbName, table));
            } else if (isMtmv && !(table instanceof MTMV)) {
                ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "MTMV",
                        genDropHint(dbName, table));
            }

            // Check if a stream
            if (!isStream && table instanceof BaseTableStream) {
                ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "TABLE",
                        genDropHint(dbName, table));
            } else if (isStream && !(table instanceof BaseTableStream)) {
                ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "TABLE STREAM",
                        genDropHint(dbName, table));
            }

            if (!force) {
                if (Env.getCurrentGlobalTransactionMgr().existCommittedTxns(db.getId(), table.getId(), null)) {
                    throw new DdlException(
                        "There are still some transactions in the COMMITTED state waiting to be completed. "
                            + "The table [" + tableName
                            + "] cannot be dropped. If you want to forcibly drop(cannot be recovered),"
                            + " please use \"DROP table FORCE\".");
                }
                watch.split();
                costTimes.put("2:existCommittedTxns", watch.getSplitTime());
            }

            if (table instanceof OlapTable && !force) {
                OlapTable olapTable = (OlapTable) table;
                if ((olapTable.getState() != OlapTableState.NORMAL)) {
                    throw new DdlException("The table [" + tableName + "]'s state is " + olapTable.getState()
                        + ", cannot be dropped. please cancel the operation on olap table firstly."
                        + " If you want to forcibly drop(cannot be recovered),"
                        + " please use \"DROP table FORCE\".");
                }
                if (olapTable.isInAtomicRestore()) {
                    throw new DdlException("The table [" + tableName + "]'s state is in atomic restore"
                        + ", cannot be dropped. please cancel the restore operation on olap table"
                        + " firstly. If you want to forcibly drop(cannot be recovered),"
                        + " please use \"DROP table FORCE\".");
                }
            }

            if (table.isTemporary()) {
                dropTableInternal(db, table, false, true, watch, costTimes);
            } else {
                if (mustTemporary) {
                    // Name resolution falls back to the normal table when this session owns no
                    // temporary one, but DROP TEMPORARY TABLE must never drop that table. So the
                    // temporary table the statement asked for does not exist, and IF EXISTS asks
                    // for a no-op in exactly that case.
                    if (ifExists) {
                        LOG.info("drop temporary table[{}] which does not exist", tableName);
                        return;
                    }
                    ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_TABLE, tableName, dbName);
                }
                dropTableInternal(db, table, isView, force, watch, costTimes);
            }
        } catch (UserException e) {
            throw new DdlException(e.getMessage(), e.getMysqlErrorCode());
        } finally {
            db.writeUnlock();
        }
        watch.stop();
        costTimes.put("6:total", watch.getTime());
        LOG.info("finished dropping table: {} from db: {}, is view: {}, is force: {}, cost: {}",
                tableName, dbName, isView, force, costTimes);
    }

    // drop table without any check.
    public void dropTableWithoutCheck(Database db, Table table, boolean isView, boolean forceDrop) throws DdlException {
        if (!db.writeLockIfExist()) {
            return;
        }
        try {
            LOG.info("drop table {} without check, force: {}", table.getQualifiedName(), forceDrop);
            dropTableInternal(db, table, isView, forceDrop, null, null);
        } catch (Exception e) {
            LOG.warn("drop table without check", e);
            throw e;
        } finally {
            db.writeUnlock();
        }
    }

    // Drop a table, the db lock must hold.
    private void dropTableInternal(Database db, Table table, boolean isView, boolean forceDrop,
            StopWatch watch, Map<String, Long> costTimes) throws DdlException {
        table.writeLock();
        String tableName = table.getName();
        if (watch != null) {
            watch.split();
            costTimes.put("3:tableWriteLock", watch.getSplitTime());
        }
        long recycleTime = 0;
        try {
            unprotectDropTable(db, table, forceDrop, false, 0);
            if (watch != null) {
                watch.split();
                costTimes.put("4:unprotectDropTable", watch.getSplitTime());
            }
            if (!forceDrop) {
                recycleTime = Env.getCurrentRecycleBin().getRecycleTimeById(table.getId());
                if (watch != null) {
                    watch.split();
                    costTimes.put("5:getRecycleTimeById", watch.getSplitTime());
                }
            }
            DropInfo info = new DropInfo(db.getId(), table.getId(), tableName, isView, forceDrop, recycleTime);
            Env.getCurrentEnv().getEditLog().logDropTable(info);
        } finally {
            table.writeUnlock();
        }
        if (table instanceof OlapTable) {
            Env.getCurrentEnv().getMtmvService().dropTable(new BaseTableInfo(table));
        }
        if (Config.isCloudMode()) {
            ((CloudGlobalTransactionMgr) Env.getCurrentGlobalTransactionMgr()).afterDropTable(db.getId(),
                    table.getId());
        }
    }

    private static String genDropHint(String dbName, TableIf table) {
        String type = "";
        if (table instanceof View) {
            type = "VIEW";
        } else if (table instanceof MTMV) {
            type = "MATERIALIZED VIEW";
        } else if (table instanceof OlapTable) {
            type = "TABLE";
        } else if (table instanceof BaseTableStream) {
            type = "STREAM";
        }
        return String.format("Use 'DROP %s %s.%s'", type, dbName, table.getName());
    }

    public boolean unprotectDropTable(Database db, Table table, boolean isForceDrop, boolean isReplay,
            long recycleTime) throws DdlException {
        if (table instanceof MTMV) {
            Env.getCurrentEnv().getMtmvService().dropJob((MTMV) table, isReplay);
            unprotectDropIvmStreams(db, (MTMV) table, isForceDrop, isReplay);
        }
        if (table instanceof View) {
            Env.getCurrentEnv().getMtmvService().dropView(new BaseTableInfo(table));
        }
        if (table instanceof BaseTableStream) {
            Env.getCurrentEnv().getTableStreamManager().removeTableStream((BaseTableStream) table);
        }
        Env.getCurrentEnv().getAnalysisManager().removeTableStats(table.getId());
        Env.getCurrentEnv().getDictionaryManager().dropTableDictionaries(db.getName(), table.getName());
        Env.getCurrentEnv().getQueryStats().clear(Env.getCurrentInternalCatalog().getId(), db.getId(), table.getId());
        Env.getCurrentEnv().getConstraintManager().checkAndDropTableConstraints(
                TableNameInfoUtils.fromDb(db, table.getName()),
                !isForceDrop && !isReplay);
        db.unregisterTable(table.getId());
        Env.getCurrentEnv().onTableChanged(table);
        StopWatch watch = StopWatch.createStarted();
        Env.getCurrentRecycleBin().recycleTable(db.getId(), table, isReplay, isForceDrop, recycleTime);
        watch.stop();
        LOG.info("finished dropping table[{}] in db[{}] recycleTable cost: {}ms",
                table.getName(), db.getFullName(), watch.getTime());
        return true;
    }

    public void unprotectDropIvmStreams(Database db, MTMV mtmv, boolean isForceDrop, boolean isReplay)
            throws DdlException {
        MTMVRelation relation = mtmv.getRelation();
        if (!mtmv.isIvm() || relation == null || relation.getBaseTables() == null) {
            return;
        }
        for (BaseTableInfo baseTableInfo : relation.getBaseTables()) {
            List<String> baseTableFullQualifiers = baseTableInfo.toList();
            String streamName = IvmUtil.streamName(mtmv.getId(), baseTableFullQualifiers);
            TableIf streamTable = db.getTableNullable(streamName);
            if (streamTable != null) {
                if (!(streamTable instanceof BaseTableStream)) {
                    LOG.warn("skip dropping IVM stream candidate {} because it is not a stream", streamName);
                    continue;
                }
                if (!IvmUtil.isStreamOwnedBy((BaseTableStream) streamTable, baseTableFullQualifiers)) {
                    LOG.warn("skip dropping IVM stream candidate {} because it belongs to another base table",
                            streamName);
                    continue;
                }
                Table stream = (Table) streamTable;
                stream.writeLock();
                try {
                    unprotectDropTable(db, stream, isForceDrop, isReplay, 0L);
                    LOG.info("dropped stream {} associated with MTMV {}", streamName, mtmv.getName());
                } finally {
                    stream.writeUnlock();
                }
            }
        }
    }

    private void dropTable(Database db, long tableId, boolean isForceDrop, boolean isReplay,
                          Long recycleTime) throws MetaNotFoundException, DdlException {
        Table table = db.getTableOrMetaException(tableId);
        db.writeLock();
        table.writeLock();
        try {
            unprotectDropTable(db, table, isForceDrop, isReplay, recycleTime);
        } finally {
            table.writeUnlock();
            db.writeUnlock();
        }
    }

    public void replayDropTable(Database db, long tableId, boolean isForceDrop,
            Long recycleTime) throws MetaNotFoundException, DdlException {
        dropTable(db, tableId, isForceDrop, true, recycleTime);
    }

    public void replayEraseTable(long tableId) {
        Env.getCurrentRecycleBin().replayEraseTable(tableId);
    }

    public void replayRecoverTable(RecoverInfo info) throws MetaNotFoundException, DdlException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        db.writeLockOrDdlException();
        try {
            Env.getCurrentRecycleBin().replayRecoverTable(db, info.getTableId(), info.getNewTableName());
        } finally {
            db.writeUnlock();
        }
    }

    public void eraseTableDropBackendReplicas(long dbId, OlapTable olapTable, boolean isReplay) {
        if (isReplay || Env.isCheckpointThread()) {
            return;
        }

        // drop all replicas
        AgentBatchTask batchTask = new AgentBatchTask();
        for (Partition partition : olapTable.getAllPartitions()) {
            List<MaterializedIndex> allIndices = partition.getMaterializedIndices(IndexExtState.ALL, true);
            for (MaterializedIndex materializedIndex : allIndices) {
                long indexId = materializedIndex.getId();
                int schemaHash = olapTable.getSchemaHashByIndexId(indexId);
                for (Tablet tablet : materializedIndex.getTablets()) {
                    long tabletId = tablet.getId();
                    List<Replica> replicas = tablet.getReplicas();
                    for (Replica replica : replicas) {
                        long backendId = replica.getBackendIdWithoutException();
                        long replicaId = replica.getId();
                        DropReplicaTask dropTask = new DropReplicaTask(backendId, tabletId,
                                replicaId, schemaHash, true);
                        batchTask.addTask(dropTask);
                    } // end for replicas
                } // end for tablets
            } // end for indices
        } // end for partitions
        AgentTaskExecutor.submit(batchTask);
    }

    /** Creates durable external cleanup work before a recycle-bin table entry is erased. */
    public void beforeEraseTable(long dbId, Table table, boolean isReplay) throws DdlException {
        // Local tables do not need an external cleanup task before their recycle entry is erased.
    }

    public void erasePartitionDropBackendReplicas(List<Partition> partitions) {
        // no need send be delete task, when be report its tablets, fe will send delete task then.
    }

    public void eraseDroppedIndex(long dbId, long tableId, List<Long> indexIdList) {
        // nothing to do in non cloud mode
    }

    private void unprotectAddReplica(OlapTable olapTable, ReplicaPersistInfo info) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("replay add a replica {}", info);
        }
        Partition partition = olapTable.getPartition(info.getPartitionId());
        MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
        Tablet tablet = materializedIndex.getTablet(info.getTabletId());

        // for compatibility
        int schemaHash = info.getSchemaHash();
        if (schemaHash == -1) {
            schemaHash = olapTable.getSchemaHashByIndexId(info.getIndexId());
        }

        Replica replica = new LocalReplica(info.getReplicaId(), info.getBackendId(), info.getVersion(), schemaHash,
                info.getDataSize(),
                info.getRemoteDataSize(), info.getRowCount(), ReplicaState.NORMAL, info.getLastFailedVersion(),
                info.getLastSuccessVersion());
        tablet.addReplica(replica);
    }

    private void unprotectUpdateReplica(OlapTable olapTable, ReplicaPersistInfo info) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("replay update a replica {}", info);
        }
        Partition partition = olapTable.getPartition(info.getPartitionId());
        MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
        Tablet tablet = materializedIndex.getTablet(info.getTabletId());
        Replica replica = tablet.getReplicaById(info.getReplicaId());
        Preconditions.checkNotNull(replica, info);
        replica.updateVersionWithFailed(info.getVersion(), info.getLastFailedVersion(),
                info.getLastSuccessVersion());
        replica.setDataSize(info.getDataSize());
        replica.setRemoteDataSize(info.getRemoteDataSize());
        replica.setRowCount(info.getRowCount());
        replica.setBad(false);
    }

    public void replayAddReplica(ReplicaPersistInfo info) throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(), TableType.OLAP);
        olapTable.writeLock();
        try {
            unprotectAddReplica(olapTable, info);
        } finally {
            olapTable.writeUnlock();
        }
    }

    public void replayUpdateReplica(ReplicaPersistInfo info) throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(), TableType.OLAP);
        olapTable.writeLock();
        try {
            unprotectUpdateReplica(olapTable, info);
        } finally {
            olapTable.writeUnlock();
        }
    }

    public void unprotectDeleteReplica(OlapTable olapTable, ReplicaPersistInfo info) {
        Partition partition = olapTable.getPartition(info.getPartitionId());
        MaterializedIndex materializedIndex = partition.getIndex(info.getIndexId());
        Tablet tablet = materializedIndex.getTablet(info.getTabletId());
        tablet.deleteReplicaByBackendId(info.getBackendId());
    }

    public void replayDeleteReplica(ReplicaPersistInfo info) throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(), TableType.OLAP);
        olapTable.writeLock();
        try {
            unprotectDeleteReplica(olapTable, info);
        } finally {
            olapTable.writeUnlock();
        }
    }

    /**
     * The internal catalog creates olap tables. It still recognizes the three engine names it used to serve
     * itself — {@code odbc} / {@code mysql} / {@code broker} — purely to keep answering with the retirement
     * message that tells the user where those table types went; every other name is somebody else's.
     */
    @Override
    public void validateCreateTableEngine(String engineName) throws AnalysisException {
        if (CreateTableInfo.ENGINE_OLAP.equals(engineName)) {
            return;
        }
        if (CreateTableInfo.ENGINE_ODBC.equals(engineName)
                || CreateTableInfo.ENGINE_MYSQL.equals(engineName)
                || CreateTableInfo.ENGINE_BROKER.equals(engineName)) {
            throw new AnalysisException("odbc, mysql and broker table is no longer supported."
                    + " For odbc and mysql external table, use jdbc table or jdbc catalog instead."
                    + " For broker table, use table valued function instead.");
        }
        throw new AnalysisException(CatalogIf.engineMismatchError(engineName, getName()));
    }

    /**
     * Following is the step to create an olap table:
     * 1. create columns
     * 2. create partition info
     * 3. create distribution info
     * 4. set table id and base index id
     * 5. set bloom filter columns
     * 6. set and build TableProperty includes:
     * 6.1. dynamicProperty
     * 6.2. replicationNum
     * 6.3. inMemory
     * 6.4. storageFormat
     * 6.5. compressionType
     * 7. set index meta
     * 8. check colocation properties
     * 9. create tablet in BE
     * 10. add this table to FE's meta
     * 11. add this table to ColocateGroup if necessary
     */
    public boolean createTable(CreateTableInfo createTableInfo) throws UserException {
        String engineName = createTableInfo.getEngineName();
        String dbName = createTableInfo.getDbName();
        String tableName = createTableInfo.getTableName();
        String tableShowName = tableName;
        if (createTableInfo.isTemp()) {
            tableName = Util.generateTempTableInnerName(tableName);
        }

        // check if db exists
        Database db = getDbOrDdlException(dbName);
        // InfoSchemaDb and MysqlDb can not create table manually
        if (db instanceof MysqlCompatibleDatabase) {
            ErrorReport.reportDdlException(ErrorCode.ERR_CANT_CREATE_TABLE, tableShowName,
                    ErrorCode.ERR_CANT_CREATE_TABLE.getCode(), "not supported create table in this database");
        }

        // only internal table should check quota and cluster capacity
        if (!createTableInfo.isExternal()) {
            checkAvailableCapacity(db);
        }

        // check if table exists in db
        boolean isTableExist = db.isTableExist(tableName);
        if (isTableExist) {
            if (createTableInfo.isIfNotExists()) {
                LOG.info("create table[{}] which already exists", tableShowName);
                return true;
            } else {
                ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableShowName);
            }
        }
        if (db.getTable(RestoreJob.tableAliasWithAtomicRestore(tableName)).isPresent()) {
            ErrorReport.reportDdlException(
                    "table[{}] is in atomic restore, please cancel the restore operation firstly",
                    ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
        }

        // Only olap can reach here: validateCreateTableEngine already rejected every other name during
        // analysis, including the retired odbc/mysql/broker and the external engines a user aimed at the wrong
        // catalog. The check stays as a guard against a caller that skips analysis.
        if (!CreateTableInfo.ENGINE_OLAP.equals(engineName)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_STORAGE_ENGINE, engineName);
        }
        return createOlapTable(db, createTableInfo);
    }

    public void replayCreateTable(String dbName, long dbId, Table table) throws MetaNotFoundException {
        if (dbId != -1L) {
            Database db = getDbOrMetaException(dbId);
            replayCreateTableInternal(db, table);
        } else {
            // Compatible with old logic
            Database db = getDbOrMetaException(dbName);
            replayCreateTableInternal(db, table);
        }
    }

    private void replayCreateTableInternal(Database db, Table table) throws MetaNotFoundException {
        try {
            db.createTableWithLock(table, true, false);
        } catch (DdlException e) {
            throw new MetaNotFoundException(e.getMessage());
        }
        // add to inverted index
        if (table.isManagedTable()) {
            TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
            OlapTable olapTable = (OlapTable) table;
            long dbId = db.getId();
            long tableId = table.getId();
            for (Partition partition : olapTable.getAllPartitions()) {
                long partitionId = partition.getId();
                TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(partitionId)
                        .getStorageMedium();
                for (MaterializedIndex mIndex : partition.getMaterializedIndices(IndexExtState.ALL, true)) {
                    long indexId = mIndex.getId();
                    int schemaHash = olapTable.getSchemaHashByIndexId(indexId);
                    for (Tablet tablet : mIndex.getTablets()) {
                        TabletMeta tabletMeta = new TabletMeta(dbId, tableId, partitionId, indexId, schemaHash,
                                medium, mIndex.isChangelog());
                        long tabletId = tablet.getId();
                        invertedIndex.addTablet(tabletId, tabletMeta);
                        for (Replica replica : tablet.getReplicas()) {
                            invertedIndex.addReplica(tabletId, replica);
                        }
                    }
                }
            } // end for partitions
            if (!Env.isCheckpointThread()) {
                DynamicPartitionUtil.registerOrRemoveDynamicPartitionTable(dbId, olapTable, true);
            }
        }
    }

    public void addPartitionLike(Database db, String tableName, AddPartitionLikeOp addPartitionLikeOp)
            throws DdlException {
        try {
            Table table = db.getTableOrDdlException(tableName);

            if (!table.isManagedTable()) {
                throw new DdlException("Only support create partition from a OLAP table");
            }

            // Lock the table to prevent other SQL from performing write operation during table structure modification
            AddPartitionOp addPartitionOp = null;
            table.readLock();
            try {
                String partitionName = addPartitionLikeOp.getPartitionName();
                String existedName = addPartitionLikeOp.getExistedPartitionName();
                OlapTable olapTable = (OlapTable) table;
                Partition part = olapTable.getPartition(existedName);
                if (part == null) {
                    throw new DdlException("Failed to ADD PARTITION" + partitionName + " LIKE "
                        + existedName + ". Reason: " + "partition " + existedName + "not exist");
                }
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                SinglePartitionDesc newPartitionDesc;
                if (partitionInfo instanceof SinglePartitionInfo) {
                    newPartitionDesc = new SinglePartitionDesc(false, partitionName,
                        PartitionKeyDesc.DUMMY_KEY_DESC, Maps.newHashMap());
                } else {
                    PartitionDesc partitionDesc = partitionInfo.toPartitionDesc((OlapTable) table);
                    SinglePartitionDesc oldPartitionDesc = partitionDesc.getSinglePartitionDescByName(existedName);
                    if (oldPartitionDesc == null) {
                        throw new DdlException("Failed to ADD PARTITION" + partitionName + " LIKE "
                            + existedName + ". Reason: " + "partition " + existedName + "desc not exist");
                    }
                    newPartitionDesc = new SinglePartitionDesc(false, partitionName,
                        oldPartitionDesc.getPartitionKeyDesc(), oldPartitionDesc.getProperties());
                }
                DistributionDesc distributionDesc = part.getDistributionInfo().toDistributionDesc();
                Map<String, String> properties = newPartitionDesc.getProperties();
                addPartitionOp = new AddPartitionOp(newPartitionDesc,
                    distributionDesc.toDistributionDescriptor(),
                    properties, addPartitionLikeOp.getTempPartition());
            } finally {
                table.readUnlock();
            }
            addPartition(db, tableName, addPartitionOp, false, 0, true, null);

        } catch (UserException e) {
            throw new DdlException("Failed to ADD PARTITION " + addPartitionLikeOp.getPartitionName()
                + " LIKE " + addPartitionLikeOp.getExistedPartitionName() + ". Reason: " + e.getMessage());
        }
    }

    public static long checkAndGetBufferSize(long indexNum, long bucketNum,
                                             long replicaNum, Database db, String tableName) throws DdlException {
        long totalReplicaNum = indexNum * bucketNum * replicaNum;
        if (Config.isNotCloudMode() && totalReplicaNum >= db.getReplicaQuotaLeftWithLock()) {
            throw new DdlException("Database " + db.getFullName() + " table " + tableName + " add partition increasing "
                + totalReplicaNum + " of replica exceeds quota[" + db.getReplicaQuota() + "]");
        }
        return 1 + totalReplicaNum + indexNum * bucketNum;
    }

    private ResultOr<CompletableFuture<Void>, DdlException> getCurrentPartitionFuture(
            Database db, String tableName, OlapTable olapTable, String partitionName,
            SinglePartitionDesc singlePartitionDesc
    ) throws DdlException {
        // Guard to serialize concurrent creation of the same partition within the same table.
        // We acquire or wait on a per-partition future to ensure only one creator proceeds to heavy work.
        while (true) {
            Pair<CompletableFuture<Void>, Boolean> acquire = olapTable.acquirePartitionCreationFuture(partitionName);
            if (acquire.second) {
                // we have the ownership. do the creation work and share the result by completePartitionCreationFuture.
                if (LOG.isDebugEnabled()) {
                    LOG.debug("acquired owner for table[{}] partition[{}], tableId={}", tableName, partitionName,
                            olapTable.getId());
                }
                return ResultOr.ok(acquire.first);
            } else {
                // Wait for ongoing creation to finish, then double-check existence.
                if (LOG.isDebugEnabled()) {
                    LOG.debug("waiting for ongoing creation of table[{}] partition[{}]", tableName, partitionName);
                }
                try {
                    acquire.first.get(Config.create_partition_wait_seconds, TimeUnit.SECONDS);
                } catch (ExecutionException ex) {
                    // ignore the exception. we only care about it's created or not. will check below.
                    if (LOG.isDebugEnabled()) {
                        LOG.debug(
                                "previous creation future for table[{}] partition[{}] completed exceptionally: {}: {}",
                                tableName, partitionName, ex.getClass().getSimpleName(), ex.getMessage());
                    }
                } catch (TimeoutException | InterruptedException ex) {
                    // execute by myself again. It may cause a small number of partitions to be created repeatedly,
                    // but can avoid pseudo deadlocks.
                    LOG.warn("wait for table[{}] partition[{}] creation future timeout, try by myself",
                            tableName, partitionName);
                    // current thread as an isolated thread and do creation, does not hold any future.
                    return ResultOr.ok(null);
                }
                OlapTable t = db.getOlapTableOrDdlException(tableName);
                t.readLock();
                try {
                    // if other succeed, always return.
                    if (t.checkPartitionNameExist(partitionName)) {
                        if (singlePartitionDesc.isSetIfNotExists()) {
                            if (LOG.isDebugEnabled()) {
                                LOG.debug("partition[{}] already exists after waiting; IF NOT EXISTS no-op",
                                        partitionName);
                            }
                            return ResultOr.err(null);
                        } else {
                            if (LOG.isDebugEnabled()) {
                                LOG.debug("partition[{}] already exists after waiting; raising duplicate error",
                                        partitionName);
                            }
                            return ResultOr.err(
                                    new DdlException("Partition " + partitionName + " already exists in table "
                                            + tableName));
                        }
                    }
                    // If failed, continue this loop. Try acquire again before we decide to do by ourself in case
                    // another task acquired the ownership between our wait and the check.
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("partition[{}] not present after wait on table[{}]; will retry acquire ownership",
                                partitionName, tableName);
                    }
                } finally {
                    t.readUnlock();
                }
            }
        }
    }

    public void addPartition(Database db, String tableName, AddPartitionOp addPartitionOp,
                                             boolean isCreateTable, long generatedPartitionId,
                                             boolean writeEditLog,
                                             List<Pair<PartitionPersistInfo, Partition>> batchPartitions)
            throws DdlException {
        addPartition(db, tableName, addPartitionOp, isCreateTable, generatedPartitionId,
                writeEditLog, batchPartitions, false);
    }

    public void addPartition(Database db, String tableName, AddPartitionOp addPartitionOp,
                                             boolean isCreateTable, long generatedPartitionId,
                                             boolean writeEditLog,
                                             List<Pair<PartitionPersistInfo, Partition>> batchPartitions,
                                             boolean enforceAutoPartitionLimit)
            throws DdlException {
        addPartition(db, tableName, addPartitionOp, isCreateTable, generatedPartitionId,
                writeEditLog, batchPartitions, enforceAutoPartitionLimit, true);
    }

    public boolean addPartition(Database db, String tableName, AddPartitionOp addPartitionOp,
                                             boolean isCreateTable, long generatedPartitionId,
                                             boolean writeEditLog,
                                             List<Pair<PartitionPersistInfo, Partition>> batchPartitions,
                                             boolean enforceAutoPartitionLimit,
                                             boolean notifyTableChanged)
            throws DdlException {
        // in cloud mode, isCreateTable == true, create dynamic partition use, so partitionId must have been generated.
        // isCreateTable == false, other case, partitionId generate in below, must be set 0
        if (!FeConstants.runningUnitTest && Config.isCloudMode()
                && (isCreateTable && generatedPartitionId == 0) || (!isCreateTable && generatedPartitionId != 0)) {
            throw new DdlException("not impossible");
        }
        SinglePartitionDesc singlePartitionDesc = addPartitionOp.getSingeRangePartitionDesc();
        DistributionDesc distributionDesc = addPartitionOp.getDistributionDesc();
        boolean isTempPartition = addPartitionOp.isTempPartition();

        DistributionInfo distributionInfo;
        Map<Long, MaterializedIndexMeta> indexIdToMeta;
        Set<String> bfColumns;
        String partitionName = singlePartitionDesc.getPartitionName();
        TabletBinlogConfig binlogConfig;
        TInvertedIndexFileStorageFormat partitionInvertedIndexFileStorageFormat;

        // check
        OlapTable olapTable = db.getOlapTableOrDdlException(tableName);
        olapTable.readLock();
        try {
            olapTable.checkNormalStateForAlter();
            // check partition type
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            // check partition name
            if (olapTable.checkPartitionNameExist(partitionName)) {
                if (singlePartitionDesc.isSetIfNotExists()) {
                    LOG.info("table[{}] add partition[{}] which already exists", olapTable.getName(), partitionName);
                    if (!DebugPointUtil.isEnable("InternalCatalog.addPartition.noCheckExists")) {
                        return false;
                    }
                } else {
                    ErrorReport.reportDdlException(ErrorCode.ERR_SAME_NAME_PARTITION, partitionName);
                }
            }

            if (partitionInfo.getType() != PartitionType.RANGE && partitionInfo.getType() != PartitionType.LIST
                    && !isTempPartition) {
                throw new DdlException("Alter table [" + olapTable.getName() + "] failed. Not a partitioned table");
            }

            Map<String, String> properties = singlePartitionDesc.getProperties();

            /*
             * sql: alter table test_tbl add  partition  xxx values less than ('xxx') properties('mutable' = 'false');
             *
             * sql_parser.cup definition:
             * AddPartitionClause:
             *      KW_ADD ... single_partition_desc:desc opt_distribution:distribution opt_properties:properties)
             * SinglePartitionDesc:
             *      single_partition_desc ::= KW_PARTITION ... ident:partName KW_VALUES KW_LESS KW_THAN
             *                       partition_key_desc:desc opt_key_value_map:properties)
             *
             * If there is no opt_distribution definition, the properties in SQL is ambiguous to JCUP. It can bind
             * properties to AddPartitionClause(`opt_properties`) or SinglePartitionDesc(`opt_key_value_map`).
             * And JCUP choose to bind to AddPartitionClause, so we should add properties of AddPartitionClause to
             * SinglePartitionDesc's properties here.
             */
            if (null != addPartitionOp.getProperties()) {
                properties.putAll(addPartitionOp.getProperties());
            }

            // partition properties should inherit table properties
            ReplicaAllocation replicaAlloc = olapTable.getDefaultReplicaAllocation();
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM) && !properties.containsKey(
                    PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION)) {
                properties.put(PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION, replicaAlloc.toCreateStmt());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_INMEMORY)) {
                properties.put(PropertyAnalyzer.PROPERTIES_INMEMORY, olapTable.isInMemory().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION)) {
                properties.put(PropertyAnalyzer.PROPERTIES_DISABLE_AUTO_COMPACTION,
                        olapTable.disableAutoCompaction().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED)) {
                properties.put(PropertyAnalyzer.PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED,
                        olapTable.variantEnableFlattenNested().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_STORE_ROW_COLUMN)) {
                properties.put(PropertyAnalyzer.PROPERTIES_STORE_ROW_COLUMN,
                        olapTable.storeRowColumn().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_ROW_STORE_PAGE_SIZE)) {
                properties.put(PropertyAnalyzer.PROPERTIES_ROW_STORE_PAGE_SIZE,
                        Long.toString(olapTable.rowStorePageSize()));
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE)) {
                properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_PAGE_SIZE,
                        Long.toString(olapTable.storagePageSize()));
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE)) {
                properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_DICT_PAGE_SIZE,
                        Long.toString(olapTable.storageDictPageSize()));
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_SKIP_WRITE_INDEX_ON_LOAD)) {
                properties.put(PropertyAnalyzer.PROPERTIES_SKIP_WRITE_INDEX_ON_LOAD,
                        olapTable.skipWriteIndexOnLoad().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_COMPACTION_POLICY)) {
                properties.put(PropertyAnalyzer.PROPERTIES_COMPACTION_POLICY, olapTable.getCompactionPolicy());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES)) {
                properties.put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES,
                                                olapTable.getTimeSeriesCompactionGoalSizeMbytes().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD)) {
                properties.put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD,
                                                olapTable.getTimeSeriesCompactionFileCountThreshold().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS)) {
                properties.put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS,
                                                olapTable.getTimeSeriesCompactionTimeThresholdSeconds().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD)) {
                properties.put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD,
                                                olapTable.getTimeSeriesCompactionEmptyRowsetsThreshold().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD)) {
                properties.put(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD,
                                                olapTable.getTimeSeriesCompactionLevelThreshold().toString());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY)) {
                properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY, olapTable.getStoragePolicy());
            }
            if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM)) {
                properties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, olapTable.getTDEAlgorithm().name());
            }

            singlePartitionDesc.analyze(partitionInfo.getPartitionColumns().size(), properties);
            partitionInfo.createAndCheckPartitionItem(singlePartitionDesc, isTempPartition);

            // get distributionInfo
            // Use full schema (including hidden columns) so that distribution columns
            // such as __DORIS_IVM_ROW_ID_COL__ (hidden but used as hash distribution key
            // for IVM materialized views) can be resolved correctly.
            List<Column> baseSchema = olapTable.getBaseSchema(true);
            DistributionInfo defaultDistributionInfo = olapTable.getDefaultDistributionInfo();
            if (distributionDesc != null) {
                distributionInfo = distributionDesc.toDistributionInfo(baseSchema);
                // for now. we only support modify distribution's bucket num
                if (distributionInfo.getType() != defaultDistributionInfo.getType()) {
                    throw new DdlException("Cannot assign different distribution type. default is: "
                            + defaultDistributionInfo.getType());
                }

                if (distributionInfo.getType() == DistributionInfoType.HASH) {
                    HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) distributionInfo;
                    if (hashDistributionInfo.getBucketNum() <= 0) {
                        throw new DdlException("Cannot assign hash distribution buckets less than 1");
                    }
                    if (Config.max_bucket_num_per_partition > 0
                            && hashDistributionInfo.getBucketNum() > Config.max_bucket_num_per_partition) {
                        throw new DdlException(String.format(
                                "Number of buckets (%d) exceeds the maximum allowed value (%d). "
                                        + "Generally, a large number of buckets is not needed. "
                                        + "If you have a specific use case requiring more buckets, "
                                        + "please review your schema design or modify the FE config "
                                        + "'max_bucket_num_per_partition' to adjust this limit.",
                                hashDistributionInfo.getBucketNum(), Config.max_bucket_num_per_partition));
                    }
                    if (!hashDistributionInfo.sameDistributionColumns((HashDistributionInfo) defaultDistributionInfo)) {
                        throw new DdlException("Cannot assign hash distribution with different distribution cols. "
                                + "new is: " + hashDistributionInfo.getDistributionColumns() + " default is: "
                                + ((HashDistributionInfo) defaultDistributionInfo).getDistributionColumns());
                    }
                } else if (distributionInfo.getType() == DistributionInfoType.RANDOM) {
                    RandomDistributionInfo randomDistributionInfo = (RandomDistributionInfo) distributionInfo;
                    if (randomDistributionInfo.getBucketNum() <= 0) {
                        throw new DdlException("Cannot assign random distribution buckets less than 1");
                    }
                    if (Config.max_bucket_num_per_partition > 0
                            && randomDistributionInfo.getBucketNum() > Config.max_bucket_num_per_partition) {
                        throw new DdlException(String.format(
                                "Number of buckets (%d) exceeds the maximum allowed value (%d). "
                                        + "Generally, a large number of buckets is not needed. "
                                        + "If you have a specific use case requiring more buckets, "
                                        + "please review your schema design or modify the FE config "
                                        + "'max_bucket_num_per_partition' to adjust this limit.",
                                randomDistributionInfo.getBucketNum(), Config.max_bucket_num_per_partition));
                    }
                }
            } else {
                // make sure partition-dristribution-info is deep copied from default-distribution-info
                distributionInfo = defaultDistributionInfo.toDistributionDesc().toDistributionInfo(baseSchema);
            }

            // check colocation
            if (Env.getCurrentColocateIndex().isColocateTable(olapTable.getId())) {
                String fullGroupName = GroupId.getFullGroupName(db.getId(), olapTable.getColocateGroup());
                ColocateGroupSchema groupSchema = Env.getCurrentColocateIndex().getGroupSchema(fullGroupName);
                Preconditions.checkNotNull(groupSchema);
                groupSchema.checkDistribution(distributionInfo);
                groupSchema.checkReplicaAllocation(singlePartitionDesc.getReplicaAlloc());
            }

            indexIdToMeta = olapTable.getCopiedIndexIdToMeta(true);
            bfColumns = olapTable.getCopiedBfColumns();

            // get the binlog config of the new tablets
            binlogConfig = olapTable.getTabletBinlogConfig();
            partitionInvertedIndexFileStorageFormat = olapTable.getPartitionInvertedIndexFileStorageFormat();
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        } finally {
            olapTable.readUnlock();
        }

        Preconditions.checkNotNull(distributionInfo);
        Preconditions.checkNotNull(olapTable);
        Preconditions.checkNotNull(indexIdToMeta);

        ResultOr<CompletableFuture<Void>, DdlException> ownerFutureOr = getCurrentPartitionFuture(
                db, tableName, olapTable, partitionName, singlePartitionDesc);
        if (ownerFutureOr.isErr()) {
            if (ownerFutureOr.unwrapErr() == null) {
                return false;
            } else {
                throw ownerFutureOr.unwrapErr();
            }
        }
        CompletableFuture<Void> ownerFuture = ownerFutureOr.unwrap();

        // create partition outside db lock
        if (LOG.isDebugEnabled()) {
            LOG.debug("start creating table[{}] partition[{}] (owner), temp={}", tableName, partitionName,
                    isTempPartition);
        }
        DataProperty dataProperty = singlePartitionDesc.getPartitionDataProperty();
        Preconditions.checkNotNull(dataProperty);
        // check replica quota if this operation done
        long bufferSize = checkAndGetBufferSize(indexIdToMeta.size(), distributionInfo.getBucketNum(),
                singlePartitionDesc.getReplicaAlloc().getTotalReplicaNum(), db, tableName);
        IdGeneratorBuffer idGeneratorBuffer = Env.getCurrentEnv().getIdGeneratorBuffer(bufferSize);
        Set<Long> tabletIdSet = new HashSet<>();
        String storagePolicy = olapTable.getStoragePolicy();
        if (!Strings.isNullOrEmpty(dataProperty.getStoragePolicy())) {
            storagePolicy = dataProperty.getStoragePolicy();
        }
        Runnable failedCleanCallback = () -> {
            for (Long tabletId : tabletIdSet) {
                Env.getCurrentInvertedIndex().deleteTablet(tabletId);
            }
        };
        Throwable creationThrowable = null;
        boolean partitionInfoUpdated = false;
        boolean editLogWritten = false;
        boolean partitionPublished = false;
        boolean formalPartitionAdded = false;
        long partitionId = -1L;
        try {
            partitionId = Config.isCloudMode() && !FeConstants.runningUnitTest && isCreateTable
                    ? generatedPartitionId : idGeneratorBuffer.getNextId();
            List<Long> partitionIds = Lists.newArrayList(partitionId);
            List<Long> indexIds = new ArrayList<>(indexIdToMeta.keySet());
            if (!isCreateTable) {
                beforeCreatePartitions(db.getId(), olapTable.getId(), partitionIds, indexIds, isCreateTable);
            }
            Partition partition = createPartitionWithIndices(db.getId(), olapTable,
                    partitionId, partitionName, indexIdToMeta,
                    distributionInfo, dataProperty, singlePartitionDesc.getReplicaAlloc(),
                    singlePartitionDesc.getVersionInfo(), bfColumns, tabletIdSet,
                    singlePartitionDesc.isInMemory(),
                    singlePartitionDesc.getTabletType(),
                    storagePolicy, idGeneratorBuffer,
                    binlogConfig, dataProperty.isStorageMediumSpecified());

            // check again
            olapTable = db.getOlapTableOrDdlException(tableName);
            olapTable.writeLockOrDdlException();
            try {
                olapTable.checkNormalStateForAlter();
                // check partition name
                if (olapTable.checkPartitionNameExist(partitionName)) {
                    LOG.info("table[{}] add partition[{}] which already exists", olapTable.getName(), partitionName);
                    if (singlePartitionDesc.isSetIfNotExists()) {
                        failedCleanCallback.run();
                        return false;
                    } else {
                        ErrorReport.reportDdlException(ErrorCode.ERR_SAME_NAME_PARTITION, partitionName);
                    }
                }

                // Check at publication under the table write lock. A request may have passed the
                // batch precheck before another request published its own auto partitions.
                if (enforceAutoPartitionLimit) {
                    int partitionNum = olapTable.getPartitionNum();
                    int autoPartitionLimit = Config.max_auto_partition_num;
                    if (partitionNum >= autoPartitionLimit) {
                        throw new DdlException(String.format(
                                "partition numbers %d exceeded limit of variable max_auto_partition_num %d",
                                (long) partitionNum + 1, autoPartitionLimit));
                    }
                }

                // check if meta changed
                // rollup index may be added or dropped during add partition operation.
                // schema may be changed during add partition operation.
                boolean metaChanged = false;
                if (olapTable.getIndexIdToMeta(true).size() != indexIdToMeta.size()) {
                    metaChanged = true;
                } else if (olapTable.getPartitionInvertedIndexFileStorageFormat()
                        != partitionInvertedIndexFileStorageFormat) {
                    metaChanged = true;
                } else if (olapTable.hasChangelog() && !olapTable.getTabletBinlogConfig().equals(binlogConfig)) {
                    // Do not install tablets created with an older retention policy after ALTER.
                    metaChanged = true;
                } else {
                    // compare schemaHash
                    for (Map.Entry<Long, MaterializedIndexMeta> entry
                            : olapTable.getIndexIdToMeta(true).entrySet()) {
                        long indexId = entry.getKey();
                        if (!indexIdToMeta.containsKey(indexId)) {
                            metaChanged = true;
                            break;
                        }
                        if (indexIdToMeta.get(indexId).getSchemaHash() != entry.getValue().getSchemaHash()) {
                            metaChanged = true;
                            break;
                        }

                        List<Column> oldSchema = indexIdToMeta.get(indexId).getSchema();
                        List<Column> newSchema = entry.getValue().getSchema();
                        if (oldSchema.size() != newSchema.size()) {
                            LOG.warn("schema column size diff, old schema {}, new schema {}", oldSchema, newSchema);
                            metaChanged = true;
                            break;
                        } else {
                            List<Column> oldSchemaCopy = Lists.newArrayList(oldSchema);
                            List<Column> newSchemaCopy = Lists.newArrayList(newSchema);
                            oldSchemaCopy.sort((Column a, Column b) -> a.getUniqueId() - b.getUniqueId());
                            newSchemaCopy.sort((Column a, Column b) -> a.getUniqueId() - b.getUniqueId());
                            for (int i = 0; i < oldSchemaCopy.size(); ++i) {
                                if (!oldSchemaCopy.get(i).equals(newSchemaCopy.get(i))) {
                                    LOG.warn("schema diff, old schema {}, new schema {}", oldSchemaCopy.get(i),
                                            newSchemaCopy.get(i));
                                    metaChanged = true;
                                    break;
                                }
                            }
                        }
                    }
                }

                if (metaChanged) {
                    throw new DdlException("Table[" + tableName + "]'s meta has been changed. try again.");
                }

                // check partition type
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();

                // update partition info
                partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, partitionId, isTempPartition);
                partitionInfoUpdated = true;
                partitionInfo.setInvertedIndexFileStorageFormat(partitionId,
                        partitionInvertedIndexFileStorageFormat);

                // log
                PartitionPersistInfo info = null;
                if (partitionInfo.getType() == PartitionType.RANGE) {
                    info = new PartitionPersistInfo(db.getId(), olapTable.getId(), partition,
                        partitionInfo.getItem(partitionId).getItems(), ListPartitionItem.DUMMY_ITEM, dataProperty,
                        partitionInfo.getReplicaAllocation(partitionId), partitionInfo.getIsInMemory(partitionId),
                        isTempPartition, partitionInfo.getIsMutable(partitionId),
                        partitionInvertedIndexFileStorageFormat);
                } else if (partitionInfo.getType() == PartitionType.LIST) {
                    info = new PartitionPersistInfo(db.getId(), olapTable.getId(), partition,
                        RangePartitionItem.DUMMY_RANGE, partitionInfo.getItem(partitionId), dataProperty,
                        partitionInfo.getReplicaAllocation(partitionId), partitionInfo.getIsInMemory(partitionId),
                        isTempPartition, partitionInfo.getIsMutable(partitionId),
                        partitionInvertedIndexFileStorageFormat);
                } else {
                    info = new PartitionPersistInfo(db.getId(), olapTable.getId(), partition,
                        RangePartitionItem.DUMMY_RANGE, ListPartitionItem.DUMMY_ITEM, dataProperty,
                        partitionInfo.getReplicaAllocation(partitionId), partitionInfo.getIsInMemory(partitionId),
                        isTempPartition, partitionInfo.getIsMutable(partitionId),
                        partitionInvertedIndexFileStorageFormat);
                }

                if (!isCreateTable) {
                    try {
                        afterCreatePartitions(db.getId(), olapTable.getId(), partitionIds, indexIds, isCreateTable,
                                false /* isBatchCommit */, olapTable);
                    } catch (Throwable t) {
                        if (rollbackPartitionInfoWithTableLock(db, tableName, partitionId, partitionInfoUpdated,
                                editLogWritten, partitionPublished, olapTable)) {
                            partitionInfoUpdated = false;
                        }
                        throw t;
                    }
                }
                if (writeEditLog) {
                    Env.getCurrentEnv().getEditLog().logAddPartition(info);
                    editLogWritten = true;
                    if (isTempPartition) {
                        olapTable.addTempPartition(partition);
                    } else if (Config.isCloudMode()) {
                        // Cloud partition commit retries can succeed without returning table_version, and a
                        // BE-direct Stream Load can commit into the new partition before its async version
                        // report reaches the leader. Bump sqlCacheTopologyVersion under the lock so concurrent
                        // lookups fence immediately, then evict derived caches after releasing the write lock.
                        olapTable.addPartition(partition);
                        formalPartitionAdded = true;
                    } else {
                        olapTable.addEmptyPartition(partition);
                        formalPartitionAdded = true;
                    }
                    partitionPublished = true;
                    LOG.info("succeed in creating partition[{}], temp: {}", partitionId, isTempPartition);
                } else {
                    batchPartitions.add(Pair.of(info, partition));
                    partitionPublished = true;
                    LOG.info("postpone creating partition[{}], temp: {}", partitionId, isTempPartition);
                }
            } finally {
                olapTable.writeUnlock();
            }
            if (formalPartitionAdded && notifyTableChanged) {
                Env.getCurrentEnv().onTableChanged(olapTable,
                        Config.isCloudMode() ? Env.ALL_DERIVED_CACHES : Env.PARTITION_TOPOLOGY_CACHES);
            }
        } catch (DdlException e) {
            rollbackPartitionInfoOnCreatePartitionFailure(db, tableName, partitionId, partitionInfoUpdated,
                    editLogWritten, partitionPublished);
            failedCleanCallback.run();
            creationThrowable = e;
            throw e;
        } catch (Throwable t) {
            // Ensure cleanup and propagate unexpected errors as well
            rollbackPartitionInfoOnCreatePartitionFailure(db, tableName, partitionId, partitionInfoUpdated,
                    editLogWritten, partitionPublished);
            failedCleanCallback.run();
            creationThrowable = t;
            throw t;
        } finally {
            if (ownerFuture != null) {
                if (creationThrowable == null) {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("complete owner future for table[{}] partition[{}]: success", tableName,
                                partitionName);
                    }
                } else {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("complete owner future for table[{}] partition[{}]: failed: {}: {}", tableName,
                                partitionName, creationThrowable.getClass().getSimpleName(),
                                creationThrowable.getMessage());
                    }
                }
                olapTable.completePartitionCreationFuture(partitionName, ownerFuture, creationThrowable);
            }
        }
        return formalPartitionAdded;
    }

    private void rollbackPartitionInfoOnCreatePartitionFailure(Database db, String tableName, long partitionId,
            boolean partitionInfoUpdated, boolean editLogWritten, boolean partitionPublished) {
        if (!partitionInfoUpdated || partitionId < 0 || editLogWritten || partitionPublished) {
            return;
        }

        try {
            OlapTable olapTable = db.getOlapTableOrDdlException(tableName);
            olapTable.writeLockOrDdlException();
            try {
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                partitionInfo.dropPartition(partitionId);
                LOG.info("rollback partition info after failed partition creation, db={}, table={}, partition_id={}",
                        db.getFullName(), tableName, partitionId);
            } finally {
                olapTable.writeUnlock();
            }
        } catch (Throwable t) {
            LOG.warn("failed to rollback partition info after failed partition creation, db={}, table={}, "
                    + "partition_id={}", db.getFullName(), tableName, partitionId, t);
        }
    }

    private boolean rollbackPartitionInfoWithTableLock(Database db, String tableName, long partitionId,
            boolean partitionInfoUpdated, boolean editLogWritten, boolean partitionPublished, OlapTable olapTable) {
        if (!partitionInfoUpdated || partitionId < 0 || editLogWritten || partitionPublished) {
            return false;
        }

        try {
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            partitionInfo.dropPartition(partitionId);
            LOG.info("rollback partition info after failed partition creation, db={}, table={}, partition_id={}",
                    db.getFullName(), tableName, partitionId);
            return true;
        } catch (Throwable t) {
            LOG.warn("failed to rollback partition info after failed partition creation, db={}, table={}, "
                    + "partition_id={}", db.getFullName(), tableName, partitionId, t);
            return false;
        }
    }

    public void addMultiPartitions(Database db, String tableName, AlterMultiPartitionOp multiPartitionOp)
            throws DdlException {
        List<SinglePartitionDesc> singlePartitionDescs;
        try {
            MultiPartitionDesc multiPartitionDesc = new MultiPartitionDesc(multiPartitionOp.getPartitionKeyDesc(),
                    multiPartitionOp.getProperties());
            singlePartitionDescs = multiPartitionDesc.getSinglePartitionDescList();
        } catch (AnalysisException e) {
            throw new DdlException("Failed to analyze multi partition clause: " + e.getMessage());
        }

        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            AddPartitionOp addPartitionOp = new AddPartitionOp(
                    singlePartitionDesc.translateToPartitionDefinition(), null,
                    multiPartitionOp.getProperties(), false);
            addPartition(db, tableName, addPartitionOp, false, 0, true, null);
        }
    }

    public void replayAddPartition(PartitionPersistInfo info) throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(),
                Lists.newArrayList(TableType.OLAP, TableType.MATERIALIZED_VIEW));
        olapTable.writeLock();
        try {
            Partition partition = info.getPartition();
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            if (info.isTempPartition()) {
                olapTable.addTempPartition(partition);
            } else if (Config.isCloudMode()) {
                // Cloud version sync can install a newer table version before OP_ADD_PARTITION replays,
                // so cloud replay must bump sqlCacheTopologyVersion to reject stale SQL cache entries.
                olapTable.addPartition(partition);
            } else {
                olapTable.addEmptyPartition(partition);
            }

            PartitionItem partitionItem = null;
            if (partitionInfo.getType() == PartitionType.RANGE) {
                partitionItem = new RangePartitionItem(info.getRange());
            } else if (partitionInfo.getType() == PartitionType.LIST) {
                partitionItem = info.getListPartitionItem();
            }

            partitionInfo.unprotectHandleNewSinglePartitionDesc(partition.getId(), info.isTempPartition(),
                    partitionItem, info.getDataProperty(), info.getReplicaAlloc(), info.isInMemory(), info.isMutable());
            if (info.getInvertedIndexFileStorageFormat() != null) {
                partitionInfo.setInvertedIndexFileStorageFormat(partition.getId(),
                        info.getInvertedIndexFileStorageFormat());
            }

            // add to inverted index
            TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.ALL, true)) {
                long indexId = index.getId();
                int schemaHash = olapTable.getSchemaHashByIndexId(indexId);
                for (Tablet tablet : index.getTablets()) {
                    TabletMeta tabletMeta = new TabletMeta(info.getDbId(), info.getTableId(), partition.getId(),
                            index.getId(), schemaHash, info.getDataProperty().getStorageMedium(),
                            index.isChangelog());
                    long tabletId = tablet.getId();
                    invertedIndex.addTablet(tabletId, tabletMeta);
                    for (Replica replica : tablet.getReplicas()) {
                        invertedIndex.addReplica(tabletId, replica);
                    }
                }
            }
        } finally {
            olapTable.writeUnlock();
        }
    }

    public void dropPartition(Database db, OlapTable olapTable, DropPartitionOp dropPartitionOp) throws DdlException {
        Preconditions.checkArgument(olapTable.isWriteLockHeldByCurrentThread());

        String partitionName = dropPartitionOp.getPartitionName();
        boolean isTempPartition = dropPartitionOp.isTempPartition();
        boolean isForceDrop = dropPartitionOp.isForceDrop();

        olapTable.checkNormalStateForAlter();
        if (!olapTable.checkPartitionNameExist(partitionName, isTempPartition)) {
            if (dropPartitionOp.isSetIfExists()) {
                LOG.info("drop partition[{}] which does not exist", partitionName);
                return;
            } else {
                ErrorReport.reportDdlException(ErrorCode.ERR_DROP_PARTITION_NON_EXISTENT, partitionName);
            }
        }

        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo.getType() != PartitionType.RANGE && partitionInfo.getType() != PartitionType.LIST
                && !isTempPartition) {
            throw new DdlException("Alter table [" + olapTable.getName() + "] failed. Not a partitioned table");
        }

        if (!isTempPartition && !isForceDrop) {
            Partition partition = olapTable.getPartition(partitionName);
            if (partition != null && Env.getCurrentGlobalTransactionMgr()
                    .existCommittedTxns(db.getId(), olapTable.getId(), partition.getId())) {
                throw new DdlException(
                    "There are still some transactions in the COMMITTED state waiting to be completed."
                        + " The partition [" + partitionName
                        + "] cannot be dropped. If you want to forcibly drop(cannot be recovered),"
                        + " please use \"DROP partition FORCE\".");
            }
        }

        if (!isTempPartition) {
            // Dropping a normal partition removes visible rows through metadata, not changelog entries.
            Partition partition = olapTable.getPartition(partitionName);
            Env.getCurrentEnv().getMtmvService().getRelationManager().markIvmBaselineRebuildForPartitionChange(
                    new BaseTableInfo(olapTable), Collections.singletonMap(partitionName, partition.getId()),
                    "Base table partition was dropped without changelog");
        }
        dropPartitionWithoutCheck(db, olapTable, partitionName, isTempPartition, isForceDrop);
    }

    // drop partition without any check, the caller should hold the table write lock.
    public void dropPartitionWithoutCheck(Database db, OlapTable olapTable, String partitionName,
            boolean isTempPartition, boolean isForceDrop) throws DdlException {
        Partition partition = null;
        long recycleTime = -1;
        if (isTempPartition) {
            partition = olapTable.dropTempPartition(partitionName, true);
        } else {
            partition = olapTable.dropPartition(db.getId(), partitionName, isForceDrop);
            if (!isForceDrop && partition != null) {
                recycleTime = Env.getCurrentRecycleBin().getRecycleTimeById(partition.getId());
            }
        }

        // In cloud mode, the internal partition deletion logic will update the table version,
        // so here we only need to handle non-cloud mode.
        long version = 0L;
        long versionTime = olapTable.getVisibleVersionTime();
        // Only update table version if drop a non-empty partition
        if (partition != null && partition.hasData()) {
            versionTime = System.currentTimeMillis();
            if (Config.isNotCloudMode()) {
                version = olapTable.getNextVersion();
                olapTable.updateVisibleVersionAndTime(version, versionTime);
            }
        }
        if (partition != null) {
            Env.getCurrentEnv().onTableChanged(olapTable,
                    isTempPartition ? Env.SQL_ONLY_CACHES : Env.ALL_DERIVED_CACHES);
        }

        // Here, we only wait for the EventProcessor to finish processing the event,
        // but regardless of the success or failure of the result,
        // it does not affect the logic of deleting the partition
        try {
            Env.getCurrentEnv().getEventProcessor().processEvent(
                    new DropPartitionEvent(db.getCatalog().getId(), db.getId(), olapTable.getId(), isTempPartition));
        } catch (Throwable t) {
            // According to normal logic, no exceptions will be thrown,
            // but in order to avoid bugs affecting the original logic, all exceptions are caught
            LOG.warn("produceEvent failed: ", t);
        }
        // Set new partition loaded flag for statistics. This will trigger auto analyzing to update dropped partition.
        TableStatsMeta tableStats = Env.getCurrentEnv().getAnalysisManager().findTableStatsStatus(olapTable.getId());
        if (tableStats != null && tableStats.partitionChanged != null) {
            tableStats.partitionChanged.set(true);
        }
        // log
        long partitionId = partition == null ? -1L : partition.getId();
        DropPartitionInfo info = new DropPartitionInfo(db.getId(), olapTable.getId(), partitionId, partitionName,
                isTempPartition, isForceDrop, recycleTime, version, versionTime);
        Env.getCurrentEnv().getEditLog().logDropPartition(info);
        LOG.info("succeed in dropping partition[{}], table : [{}-{}], is temp : {}, is force : {}",
                partitionName, olapTable.getId(), olapTable.getName(), isTempPartition, isForceDrop);
    }

    public void replayDropPartition(DropPartitionInfo info) throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(), TableType.OLAP);
        olapTable.writeLock();
        try {
            Partition partition = null;
            if (info.isTempPartition()) {
                partition = olapTable.dropTempPartition(info.getPartitionName(), true);
            } else {
                partition = olapTable.dropPartition(info.getDbId(), info.getPartitionName(), info.isForceDrop());
                if (!info.isForceDrop() && partition != null && info.getRecycleTime() != 0) {
                    Env.getCurrentRecycleBin().setRecycleTimeByIdForReplay(partition.getId(), info.getRecycleTime());
                }
            }
            if (partition != null) {
                Env.getCurrentEnv().onTableChanged(olapTable,
                        info.isTempPartition() ? Env.SQL_ONLY_CACHES : Env.ALL_DERIVED_CACHES);
            }
            olapTable.updateVisibleVersionAndTime(info.getVersion(), info.getVersionTime());
            // Replay set new partition loaded flag to true for auto analyze.
            TableStatsMeta stats = Env.getCurrentEnv().getAnalysisManager().findTableStatsStatus(olapTable.getId());
            if (stats != null && stats.partitionChanged != null) {
                stats.partitionChanged.set(true);
            }
        } finally {
            olapTable.writeUnlock();
        }
    }

    public void replayErasePartition(long partitionId) {
        Env.getCurrentRecycleBin().replayErasePartition(partitionId);
    }

    public void replayRecoverPartition(RecoverInfo info) throws MetaNotFoundException, DdlException {
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTableId(), TableType.OLAP);
        olapTable.writeLockOrDdlException();
        try {
            Env.getCurrentRecycleBin().replayRecoverPartition(olapTable, info.getPartitionId(),
                    info.getNewPartitionName());
        } finally {
            olapTable.writeUnlock();
        }
    }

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
        MaterializedIndex baseIndex = new MaterializedIndex(tbl.getBaseIndexId(), IndexState.NORMAL);

        // create partition with base index
        Partition partition = new Partition(partitionId, partitionName, baseIndex, distributionInfo);

        // add to index map
        // Use LinkedHashMap so the base index is processed before the changelog companion index:
        // the companion tablets are derived from base tablets, which must be created first.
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

        // version and version hash
        if (versionInfo != null) {
            partition.updateVisibleVersion(versionInfo);
            partition.setNextVersion(versionInfo + 1);
        }
        long version = partition.getVisibleVersion();

        short totalReplicaNum = replicaAlloc.getTotalReplicaNum();
        TStorageMedium realStorageMedium = null;
        Map<Object, Object> objectPool = new HashMap<Object, Object>();
        for (Map.Entry<Long, MaterializedIndex> entry : indexMap.entrySet()) {
            long indexId = entry.getKey();
            MaterializedIndex index = entry.getValue();
            MaterializedIndexMeta indexMeta = indexIdToMeta.get(indexId);
            boolean isChangelogIndex = indexMeta.isChangelogIndex();

            // create tablets
            int schemaHash = indexMeta.getSchemaHash();
            TabletMeta tabletMeta = new TabletMeta(dbId, tbl.getId(), partitionId, indexId,
                    schemaHash, dataProperty.getStorageMedium(), isChangelogIndex);
            if (isChangelogIndex) {
                createChangelogTablets(index, baseIndex, version, tabletMeta, tabletIdSet, idGeneratorBuffer);
            } else {
                realStorageMedium = createTablets(index, ReplicaState.NORMAL, distributionInfo, version, replicaAlloc,
                    tabletMeta, tabletIdSet, idGeneratorBuffer, dataProperty.isStorageMediumSpecified());
            }
            if (!isChangelogIndex && realStorageMedium != null
                    && !realStorageMedium.equals(dataProperty.getStorageMedium())) {
                dataProperty.setStorageMedium(realStorageMedium);
                LOG.info("real medium not eq default "
                        + "tableName={} tableId={} partitionName={} partitionId={} readMedium {}",
                        tbl.getName(), tbl.getId(), partitionName, partitionId, realStorageMedium);
            }

            boolean ok = false;
            String errMsg = null;

            // add create replica task for olap
            short shortKeyColumnCount = indexMeta.getShortKeyColumnCount();
            TStorageType storageType = indexMeta.getStorageType();
            List<Column> schema = indexMeta.getSchema();
            List<Integer> clusterKeyUids = null;
            if (indexId == tbl.getBaseIndexId()) {
                // only base and shadow index need cluster key unique column ids
                clusterKeyUids = OlapTable.getClusterKeyUids(schema);
            }
            KeysType keysType = indexMeta.getKeysType();
            boolean enableUniqueKeyMergeOnWrite = !isChangelogIndex && tbl.getEnableUniqueKeyMergeOnWrite();
            List<Index> indexes = indexId == tbl.getBaseIndexId() ? tbl.getCopiedIndexes() : null;
            int totalTaskNum = index.getTablets().size() * totalReplicaNum;
            MarkedCountDownLatch<Long, Long> countDownLatch = new MarkedCountDownLatch<Long, Long>(totalTaskNum);
            AgentBatchTask batchTask = new AgentBatchTask();
            List<String> rowStoreColumns = tbl.getTableProperty().getCopiedRowStoreColumns();
            for (Tablet tablet : index.getTablets()) {
                long tabletId = tablet.getId();
                Tablet baseTablet = null;
                TStorageMedium taskMedium = realStorageMedium;
                if (isChangelogIndex) {
                    baseTablet = baseIndex.getTablet(tablet.getChangelogBaseTabletId());
                    Preconditions.checkNotNull(baseTablet,
                            "changelog tablet %s's base tablet %s can not be found in meta",
                            tabletId, tablet.getChangelogBaseTabletId());
                    // The companion tablet shares the partition data medium with its base tablet (same disk).
                    taskMedium = dataProperty.getStorageMedium();
                }
                for (Replica replica : tablet.getReplicas()) {
                    long backendId = replica.getBackendIdWithoutException();
                    long replicaId = replica.getId();
                    countDownLatch.addMark(backendId, tabletId);
                    CreateReplicaTask task = new CreateReplicaTask(backendId, dbId, tbl.getId(), partitionId, indexId,
                            tabletId, replicaId, shortKeyColumnCount, schemaHash, version, keysType, storageType,
                            taskMedium, schema, bfColumns, tbl.getBfFpp(), countDownLatch,
                            indexes, tbl.isInMemory(), tabletType,
                            tbl.getDataSortInfo(), tbl.getCompressionType(),
                            enableUniqueKeyMergeOnWrite, storagePolicy, tbl.disableAutoCompaction(),
                            tbl.skipWriteIndexOnLoad(),
                            tbl.getCompactionPolicy(), tbl.getTimeSeriesCompactionGoalSizeMbytes(),
                            tbl.getTimeSeriesCompactionFileCountThreshold(),
                            tbl.getTimeSeriesCompactionTimeThresholdSeconds(),
                            tbl.getTimeSeriesCompactionEmptyRowsetsThreshold(),
                            tbl.getTimeSeriesCompactionLevelThreshold(),
                            tbl.storeRowColumn(), binlogConfig,
                            tbl.getRowStoreColumnsUniqueIds(rowStoreColumns),
                            objectPool, tbl.rowStorePageSize(),
                            tbl.variantEnableFlattenNested(), tbl.getVariantEscapeDotsInKeys(),
                            tbl.storagePageSize(), tbl.getTDEAlgorithm(),
                            tbl.storageDictPageSize(),
                            tbl.getColumnSeqMapping(),
                            tbl.getVerticalCompactionNumColumnsPerGroup(),
                            tbl.getRowTtlConfig(),
                            tbl.getRowTtlTimeZoneOffsetSeconds());
                    if (isChangelogIndex) {
                        // BE locates the companion changelog tablet via base_tablet_id and writes it to the same disk.
                        task.setTabletRole(TTabletRole.TABLET_ROLE_CHANGELOG);
                        task.setBaseTablet(baseTablet.getId(), tbl.getBaseIndexMeta().getSchemaHash());
                    }

                    task.setStorageFormat(tbl.getStorageFormat());
                    task.setInvertedIndexFileStorageFormat(tbl.getInvertedIndexFileStorageFormat());
                    if (!CollectionUtils.isEmpty(clusterKeyUids)) {
                        task.setClusterKeyUids(clusterKeyUids);
                        LOG.info("table: {}, partition: {}, index: {}, tablet: {}, cluster key uids: {}",
                                tbl.getId(), partitionId, indexId, tabletId, clusterKeyUids);
                    }
                    batchTask.addTask(task);
                    // add to AgentTaskQueue for handling finish report.
                    // not for resending task
                    AgentTaskQueue.addTask(task);
                }
            }
            AgentTaskExecutor.submit(batchTask);

            // estimate timeout
            long timeout = DbUtil.getCreateReplicasTimeoutMs(totalTaskNum);
            try {
                ok = countDownLatch.await(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                LOG.warn("InterruptedException: ", e);
                ok = false;
            }

            if (!ok || !countDownLatch.getStatus().ok()) {
                // clear tasks
                AgentTaskQueue.removeBatchTask(batchTask, TTaskType.CREATE);

                int quorumReplicaNum = totalReplicaNum / 2 + 1;
                Map<Long, Integer> failedTabletCounter = Maps.newHashMap();
                countDownLatch.getLeftMarks().stream().forEach(
                        item -> failedTabletCounter.put(item.getValue(),
                        failedTabletCounter.getOrDefault(item.getValue(), 0) + 1));
                boolean createFailed = failedTabletCounter.values().stream().anyMatch(
                        failedNum -> (totalReplicaNum - failedNum) < quorumReplicaNum);
                errMsg = createFailed ? "Failed to create partition[" + partitionName + "]."
                    : "Failed to create some replicas when create partition[" + partitionName + "].";

                if (!countDownLatch.getStatus().ok()) {
                    errMsg += " Error: " + countDownLatch.getStatus().getErrorMsg();
                    if (countDownLatch.getStatus().getErrorCode() == TStatusCode.TIMEOUT) {
                        SystemInfoService infoService = Env.getCurrentSystemInfo();
                        Set<String> downBeSet = countDownLatch.getLeftMarks().stream()
                                .map(item -> infoService.getBackend(item.getKey()))
                                .filter(backend -> !backend.isAlive())
                                .map(Backend::getHost)
                                .collect(Collectors.toSet());
                        if (null != downBeSet || downBeSet.size() != 0) {
                            String downBE = StringUtils.join(downBeSet, ",");
                            errMsg += "The BE " + downBE + " is down,please check BE status!";
                        }
                    }
                } else {
                    errMsg += "Timeout:" + (timeout / 1000) + " seconds.";
                    // only show at most 3 results
                    List<String> subList = countDownLatch.getLeftMarks().stream().limit(3)
                            .map(item -> "(backendId = " + item.getKey() + ", tabletId = "  + item.getValue() + ")")
                            .collect(Collectors.toList());
                    if (!subList.isEmpty()) {
                        errMsg += " Unfinished: " + Joiner.on(", ").join(subList);
                    }
                }

                LOG.warn(errMsg);
                if (createFailed) {
                    throw new DdlException(errMsg);
                }
            }

            if (index.getId() != tbl.getBaseIndexId()) {
                // add rollup index to partition
                partition.createRollupIndex(index);
            }
        } // end for indexMap

        LOG.info("succeed in creating partition[{}-{}], table : [{}-{}]", partitionId, partitionName,
                tbl.getId(), tbl.getName());

        return partition;
    }

    /** Release resources allocated for a table that lost the atomic registration race. */
    public void onCreateTableConflict(long dbId, OlapTable table) throws DdlException {
    }

    public void beforeCreatePartitions(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
                                          boolean isCreateTable)
            throws DdlException {
    }

    /**
     * Commit partition creation to MetaService (Cloud mode only).
     *
     * @param partitionIds Partition IDs to commit
     * @param indexIds Index IDs to commit
     * @param isCreateTable Whether this is part of table creation
     * @param isBatchCommit If true, use commit_index RPC to batch commit all partitions and indexes in one call;
     *                      If false, use commit_partition RPC to commit partitions individually
     * @throws DdlException If commit fails
     */
    public void afterCreatePartitions(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
                                         boolean isCreateTable, boolean isBatchCommit)
            throws DdlException {
        afterCreatePartitions(dbId, tableId, partitionIds, indexIds, isCreateTable, isBatchCommit, null);
    }

    public void afterCreatePartitions(long dbId, long tableId, List<Long> partitionIds, List<Long> indexIds,
            boolean isCreateTable, boolean isBatchCommit, OlapTable olapTable) throws DdlException {
    }

    public void checkAvailableCapacity(Database db) throws DdlException {
        // check cluster capacity
        Env.getCurrentSystemInfo().checkAvailableCapacity();
        // check db quota
        db.checkQuota();
    }

    // Create olap table and related base index synchronously.
    private boolean createOlapTable(Database db, CreateTableInfo createTableInfo) throws UserException {
        String tableName = createTableInfo.getTableName();
        if (LOG.isDebugEnabled()) {
            LOG.debug("begin create olap table: {}", tableName);
        }
        String tableShowName = tableName;
        if (createTableInfo.isTemp()) {
            tableName = Util.generateTempTableInnerName(tableName);
        }

        boolean tableHasExist = false;
        ChangelogConfig createTableChangelogConfig;
        try {
            // Check the binlog properties as written: the effective binlog config is put back over them below.
            PropertyAnalyzer.analyzeBinlogConfig(Maps.newHashMap(createTableInfo.getProperties()));
            createTableChangelogConfig = db.getChangelogConfigForCreateTable(createTableInfo.getProperties());
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        Pair<BinlogConfig, BinlogConfig> binlogConfigs =
                db.getBinlogConfigsForCreateTable(createTableInfo.getProperties());
        BinlogConfig dbBinlogConfig = binlogConfigs.first;
        BinlogConfig createTableBinlogConfig = binlogConfigs.second;
        if (createTableInfo.isTemp()) {
            // A temporary table never has changelog: asking for it fails, the database default is ignored.
            if (Boolean.parseBoolean(
                    createTableInfo.getProperties().get(PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE))) {
                throw new DdlException("Cannot create temporary table with changelog enable");
            }
            createTableChangelogConfig = new ChangelogConfig();
            createTableInfo.getProperties().keySet()
                    .removeIf(key -> key.startsWith(PropertyAnalyzer.PROPERTIES_CHANGELOG_PREFIX));
        }
        // Check the effective config, including database defaults, before adding hidden columns
        // or allocating any table/tablet metadata.
        if (!Config.enable_feature_changelog && createTableChangelogConfig.isEnable()) {
            throw new DdlException("Cannot create table " + tableShowName
                    + " with changelog when enable_feature_changelog=false");
        }
        // CCR binlog and changelog are mutually exclusive.
        if (createTableChangelogConfig.isEnable() && dbBinlogConfig.isEnableForCCR()) {
            throw new DdlException("Can not create table " + tableShowName + " with changelog in database "
                    + db.getFullName() + " because the database enables binlog");
        }
        if (createTableChangelogConfig.isEnable() && createTableBinlogConfig.isEnableForCCR()) {
            throw new DdlException("Table " + tableShowName + " can not enable both binlog and changelog");
        }
        if (dbBinlogConfig.isEnableForCCR() && !createTableBinlogConfig.isEnableForCCR()
                && !createTableInfo.isTemp()) {
            throw new DdlException("Cannot create table with binlog disabled when database binlog enable");
        }
        if (createTableInfo.isTemp() && createTableBinlogConfig.isEnableForCCR()) {
            throw new DdlException("Cannot create temporary table with binlog enable");
        }
        createTableInfo.getProperties().putAll(createTableBinlogConfig.toProperties());
        if (createTableChangelogConfig.isEnable()) {
            createTableInfo.getProperties().putAll(createTableChangelogConfig.toProperties());
        }
        createTableInfo.createChangelogHiddenColumnsIfNecessary(createTableChangelogConfig);

        // get keys type
        KeysDesc keysDesc = createTableInfo.getKeysDesc();
        Preconditions.checkNotNull(keysDesc);
        KeysType keysType = keysDesc.getKeysType();
        int keysColumnSize = keysDesc.keysColumnSize();
        boolean isKeysRequired = !(keysType == KeysType.DUP_KEYS && keysColumnSize == 0);

        // create columns
        List<Column> baseSchema = createTableInfo.getColumns();
        validateColumns(baseSchema, isKeysRequired);
        checkAutoIncColumns(baseSchema, keysType);

        // analyze replica allocation
        ReplicaAllocation replicaAlloc = PropertyAnalyzer.analyzeReplicaAllocation(createTableInfo.getProperties(), "");
        if (replicaAlloc.isNotSet()) {
            replicaAlloc = ReplicaAllocation.DEFAULT_ALLOCATION;
        }

        long bufferSize = BufferSizeUtil.getBufferSizeForCreateTable(createTableInfo, replicaAlloc);
        IdGeneratorBuffer idGeneratorBuffer = Env.getCurrentEnv().getIdGeneratorBuffer(bufferSize);

        // create partition info
        PartitionDesc partitionDesc = createTableInfo.getPartitionDesc();

        ConnectContext ctx = ConnectContext.get();
        Env env = Env.getCurrentEnv();
        PartitionInfo partitionInfo = null;
        Map<String, Long> partitionNameToId = Maps.newHashMap();
        if (partitionDesc != null) {
            for (SinglePartitionDesc desc : partitionDesc.getSinglePartitionDescs()) {
                long partitionId = idGeneratorBuffer.getNextId();
                partitionNameToId.put(desc.getPartitionName(), partitionId);
            }
            partitionInfo = partitionDesc.toPartitionInfo(baseSchema, partitionNameToId, false);
        } else {
            if (DynamicPartitionUtil.checkDynamicPartitionPropertiesExist(createTableInfo.getProperties())) {
                throw new DdlException("Only support dynamic partition properties on range partition table");
            }
            long partitionId = idGeneratorBuffer.getNextId();
            // use table name as single partition name
            partitionNameToId.put(Util.getTempTableDisplayName(tableName), partitionId);
            partitionInfo = new SinglePartitionInfo();
        }

        // create distribution info
        DistributionDesc distributionDesc = createTableInfo.getDistributionDesc();
        Preconditions.checkNotNull(distributionDesc);
        DistributionInfo defaultDistributionInfo = distributionDesc.toDistributionInfo(baseSchema);

        if (defaultDistributionInfo instanceof HashDistributionInfo
                && ((HashDistributionInfo) defaultDistributionInfo).getDistributionColumns()
                .stream().anyMatch(column -> column.getType().isVariantType())) {
            throw new DdlException("Hash distribution info should not contain variant columns");
        }

        // calc short key column count
        short shortKeyColumnCount = Env.calcShortKeyColumnCount(baseSchema, createTableInfo.getProperties(),
                isKeysRequired);
        if (LOG.isDebugEnabled()) {
            LOG.debug("create table[{}] short key column count: {}", tableName, shortKeyColumnCount);
        }

        // create table
        long tableId = idGeneratorBuffer.getNextId();
        TableType tableType = OlapTableFactory.getTableType(createTableInfo);
        OlapTable olapTable = (OlapTable) new OlapTableFactory()
                .init(tableType, createTableInfo.isTemp())
                .withTableId(tableId)
                .withTableName(tableName)
                .withSchema(baseSchema)
                .withKeysType(keysType)
                .withPartitionInfo(partitionInfo)
                .withDistributionInfo(defaultDistributionInfo)
                .withExtraParams(createTableInfo)
                .build();
        olapTable.setComment(createTableInfo.getComment());

        // set base index id
        long baseIndexId = idGeneratorBuffer.getNextId();
        olapTable.setBaseIndexId(baseIndexId);

        // set base index info to table
        // this should be done before create partition.
        Map<String, String> properties = createTableInfo.getProperties();
        String ttlColProperty = PropertyAnalyzer.PROPERTIES_FUNCTION_COLUMN + "."
                + PropertyAnalyzer.PROPERTIES_TTL_COL;
        String ttlProperty = PropertyAnalyzer.PROPERTIES_FUNCTION_COLUMN + "."
                + PropertyAnalyzer.PROPERTIES_TTL;
        String ttlTimeZoneProperty = PropertyAnalyzer.PROPERTIES_FUNCTION_COLUMN + "."
                + PropertyAnalyzer.PROPERTIES_TTL_TIME_ZONE;
        Map<String, String> rowTtlProperties = new HashMap<>();
        for (String property : List.of(PropertyAnalyzer.PROPERTIES_ENABLE_ROW_TTL,
                ttlColProperty, ttlProperty, ttlTimeZoneProperty)) {
            if (properties.containsKey(property)) {
                rowTtlProperties.put(property, properties.remove(property));
            }
        }
        if (!rowTtlProperties.isEmpty()) {
            olapTable.setTableProperty(new TableProperty(rowTtlProperties));
        }

        if (createTableInfo.isTemp()) {
            properties.put("binlog.enable", "false");
        }

        short minLoadReplicaNum = -1;
        try {
            minLoadReplicaNum = PropertyAnalyzer.analyzeMinLoadReplicaNum(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        if (minLoadReplicaNum > replicaAlloc.getTotalReplicaNum()) {
            throw new DdlException("Failed to check min load replica num [" + minLoadReplicaNum + "]  <= "
                + "default replica num [" + replicaAlloc.getTotalReplicaNum() + "]");
        }
        olapTable.setMinLoadReplicaNum(minLoadReplicaNum);

        // get use light schema change
        Boolean enableLightSchemaChange;
        try {
            enableLightSchemaChange = PropertyAnalyzer.analyzeUseLightSchemaChange(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        // use light schema change optimization
        olapTable.setEnableLightSchemaChange(enableLightSchemaChange);

        if (!enableLightSchemaChange) {
            // ANN TopN needs column unique IDs to include the virtual distance column in the scan schema.
            if (olapTable.hasIndexOfType(IndexType.ANN)) {
                throw new DdlException("ANN indexes require light_schema_change = true");
            }
            for (Column column : baseSchema) {
                if (column.getType().isVariantType()) {
                    throw new DdlException("Variant type rely on light schema change, "
                        + " please use light_schema_change = true.");
                }
            }
        }

        boolean disableAutoCompaction = false;
        try {
            disableAutoCompaction = PropertyAnalyzer.analyzeDisableAutoCompaction(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        // use light schema change optimization
        olapTable.setDisableAutoCompaction(disableAutoCompaction);

        // set compaction policy
        String compactionPolicy = PropertyAnalyzer.SIZE_BASED_COMPACTION_POLICY;
        try {
            compactionPolicy = PropertyAnalyzer.analyzeCompactionPolicy(properties, olapTable.getKeysType());
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setCompactionPolicy(compactionPolicy);

        if (!compactionPolicy.equals(PropertyAnalyzer.TIME_SERIES_COMPACTION_POLICY)
                && (properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES)
                || properties.containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD)
                || properties
                .containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS)
                || properties
                .containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD)
                || properties
                .containsKey(PropertyAnalyzer.PROPERTIES_TIME_SERIES_COMPACTION_LEVEL_THRESHOLD))) {
            throw new DdlException("only time series compaction policy support for time series config");
        }

        // set time series compaction goal size
        long timeSeriesCompactionGoalSizeMbytes
                = PropertyAnalyzer.TIME_SERIES_COMPACTION_GOAL_SIZE_MBYTES_DEFAULT_VALUE;
        try {
            timeSeriesCompactionGoalSizeMbytes = PropertyAnalyzer
                .analyzeTimeSeriesCompactionGoalSizeMbytes(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setTimeSeriesCompactionGoalSizeMbytes(timeSeriesCompactionGoalSizeMbytes);

        // set time series compaction file count threshold
        long timeSeriesCompactionFileCountThreshold
                = PropertyAnalyzer.TIME_SERIES_COMPACTION_FILE_COUNT_THRESHOLD_DEFAULT_VALUE;
        try {
            timeSeriesCompactionFileCountThreshold = PropertyAnalyzer
                .analyzeTimeSeriesCompactionFileCountThreshold(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setTimeSeriesCompactionFileCountThreshold(timeSeriesCompactionFileCountThreshold);

        // set time series compaction time threshold
        long timeSeriesCompactionTimeThresholdSeconds
                = PropertyAnalyzer.TIME_SERIES_COMPACTION_TIME_THRESHOLD_SECONDS_DEFAULT_VALUE;
        try {
            timeSeriesCompactionTimeThresholdSeconds = PropertyAnalyzer
                .analyzeTimeSeriesCompactionTimeThresholdSeconds(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setTimeSeriesCompactionTimeThresholdSeconds(timeSeriesCompactionTimeThresholdSeconds);

        // set time series compaction empty rowsets threshold
        long timeSeriesCompactionEmptyRowsetsThreshold
                = PropertyAnalyzer.TIME_SERIES_COMPACTION_EMPTY_ROWSETS_THRESHOLD_DEFAULT_VALUE;
        try {
            timeSeriesCompactionEmptyRowsetsThreshold = PropertyAnalyzer
                .analyzeTimeSeriesCompactionEmptyRowsetsThreshold(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setTimeSeriesCompactionEmptyRowsetsThreshold(timeSeriesCompactionEmptyRowsetsThreshold);

        // set time series compaction level threshold
        long timeSeriesCompactionLevelThreshold
                = PropertyAnalyzer.TIME_SERIES_COMPACTION_LEVEL_THRESHOLD_DEFAULT_VALUE;
        try {
            timeSeriesCompactionLevelThreshold = PropertyAnalyzer
                .analyzeTimeSeriesCompactionLevelThreshold(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setTimeSeriesCompactionLevelThreshold(timeSeriesCompactionLevelThreshold);

        // set vertical compaction num columns per group
        int verticalCompactionNumColumnsPerGroup
                = PropertyAnalyzer.VERTICAL_COMPACTION_NUM_COLUMNS_PER_GROUP_DEFAULT_VALUE;
        try {
            verticalCompactionNumColumnsPerGroup = PropertyAnalyzer
                .analyzeVerticalCompactionNumColumnsPerGroup(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setVerticalCompactionNumColumnsPerGroup(verticalCompactionNumColumnsPerGroup);

        try {
            if (olapTable instanceof MTMV) {
                List<TableIf> baseTables = Lists.newArrayList();
                for (BaseTableInfo baseTable : ((MTMV) olapTable).getRelation().getBaseTables()) {
                    baseTables.add(MTMVUtil.getTable(baseTable));
                }
                properties.putAll(PropertyAnalyzer.inheritVariantEscapeDotsInKeys(properties, baseTables, true));
            }
            olapTable.setVariantEscapeDotsInKeys(PropertyAnalyzer.analyzeVariantEscapeDotsInKeys(properties));
            PropertyAnalyzer.validateVariantTable(olapTable.getVariantEscapeDotsInKeys(),
                    baseSchema, createTableInfo.getIndexes());
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        boolean variantEnableFlattenNested  = false;
        try {
            variantEnableFlattenNested = PropertyAnalyzer.analyzeVariantFlattenNested(properties);
            // Deprecated legacy flatten-nested switches.
            // Only if session variable: enable_variant_flatten_nested = true and
            // table property: variant_enable_flatten_nested = true
            // we can enable variant flatten nested otherwise throw error
            if (ctx != null && ctx.getSessionVariable().getEnableVariantFlattenNested()
                    && variantEnableFlattenNested) {
                olapTable.setVariantEnableFlattenNested(variantEnableFlattenNested);
            } else if (variantEnableFlattenNested) {
                throw new DdlException("If you want to enable variant flatten nested, "
                        + "please set session variable: enable_variant_flatten_nested = true");
            } else {
                // keep table property: variant_enable_flatten_nested = false
                olapTable.setVariantEnableFlattenNested(false);
            }
            for (Column column : baseSchema) {
                if (column.getType().isVariantType()) {
                    ScalarType scalarType = (ScalarType) column.getType();
                    if (scalarType.getVariantEnableDocMode() && variantEnableFlattenNested) {
                        throw new DdlException("variant flatten nested is not enabled, "
                                                        + "because doc snapshot mode is enabled");
                    }
                }
            }
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // get storage format
        TStorageFormat storageFormat = TStorageFormat.V2; // default is segment v2
        try {
            storageFormat = PropertyAnalyzer.analyzeStorageFormat(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setStorageFormat(storageFormat);

        TInvertedIndexFileStorageFormat invertedIndexFileStorageFormat;
        try {
            invertedIndexFileStorageFormat = PropertyAnalyzer.analyzeInvertedIndexFileStorageFormat(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setInvertedIndexFileStorageFormat(invertedIndexFileStorageFormat);

        TInvertedIndexFileStorageFormat partitionInvertedIndexFileStorageFormat;
        try {
            partitionInvertedIndexFileStorageFormat =
                    PropertyAnalyzer.analyzePartitionInvertedIndexFileStorageFormat(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        if (partitionInvertedIndexFileStorageFormat != null) {
            olapTable.setPartitionInvertedIndexFileStorageFormat(partitionInvertedIndexFileStorageFormat);
        }

        // get compression type
        TCompressionType compressionType = TCompressionType.LZ4;
        try {
            compressionType = PropertyAnalyzer.analyzeCompressionType(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setCompressionType(compressionType);

        // get row_store_page_size
        long rowStorePageSize = PropertyAnalyzer.ROW_STORE_PAGE_SIZE_DEFAULT_VALUE;
        try {
            rowStorePageSize = PropertyAnalyzer.analyzeRowStorePageSize(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        olapTable.setRowStorePageSize(rowStorePageSize);

        long storagePageSize = PropertyAnalyzer.STORAGE_PAGE_SIZE_DEFAULT_VALUE;
        try {
            storagePageSize = PropertyAnalyzer.analyzeStoragePageSize(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setStoragePageSize(storagePageSize);

        long storageDictPageSize = PropertyAnalyzer.STORAGE_DICT_PAGE_SIZE_DEFAULT_VALUE;
        try {
            storageDictPageSize = PropertyAnalyzer.analyzeStorageDictPageSize(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        olapTable.setStorageDictPageSize(storageDictPageSize);

        // check data sort properties
        int keyColumnSize = CollectionUtils.isEmpty(keysDesc.getOrderByKeysColumnNames()) ? keysDesc.keysColumnSize() :
                keysDesc.getOrderByKeysColumnNames().size();
        DataSortInfo dataSortInfo = PropertyAnalyzer.analyzeDataSortInfo(properties, keysType,
                keyColumnSize, storageFormat);
        olapTable.setDataSortInfo(dataSortInfo);

        boolean enableUniqueKeyMergeOnWrite = false;
        if (keysType == KeysType.UNIQUE_KEYS) {
            try {
                enableUniqueKeyMergeOnWrite = PropertyAnalyzer.analyzeUniqueKeyMergeOnWrite(properties);
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
            if (enableUniqueKeyMergeOnWrite && !enableLightSchemaChange && !CollectionUtils.isEmpty(
                    keysDesc.getOrderByKeysColumnNames())) {
                throw new DdlException(
                    "Unique merge-on-write tables with cluster keys require light schema change to be enabled.");
            }
        }
        olapTable.setEnableUniqueKeyMergeOnWrite(enableUniqueKeyMergeOnWrite);

        if (keysType == KeysType.UNIQUE_KEYS && enableUniqueKeyMergeOnWrite) {
            try {
                // don't store this property, check and remove it from `properties`
                PropertyAnalyzer.analyzeUniqueKeySkipBitmapColumn(properties);
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
        }

        boolean enableDeleteOnDeletePredicate = false;
        try {
            enableDeleteOnDeletePredicate = PropertyAnalyzer.analyzeEnableDeleteOnDeletePredicate(properties,
                enableUniqueKeyMergeOnWrite);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        if (enableDeleteOnDeletePredicate && !enableUniqueKeyMergeOnWrite) {
            throw new DdlException(PropertyAnalyzer.PROPERTIES_ENABLE_MOW_LIGHT_DELETE
                + " property is only supported for unique merge-on-write table");
        }
        olapTable.setEnableMowLightDelete(enableDeleteOnDeletePredicate);

        if (Config.isCloudMode() && ((CloudEnv) env).getEnableStorageVault()) {
            // <storageVaultName, storageVaultId>
            Pair<String, String> storageVaultInfoPair = PropertyAnalyzer.analyzeStorageVault(properties, db);

            // Check if user has storage vault usage privilege
            if (ConnectContext.get() != null && !env.getAccessManager()
                    .checkStorageVaultPriv(ctx.getCurrentUserIdentity(),
                    storageVaultInfoPair.first, PrivPredicate.USAGE)) {
                throw new DdlException("USAGE denied to user '" + ConnectContext.get().getQualifiedUser()
                    + "'@'" + ConnectContext.get().getRemoteIP()
                    + "' for storage vault '" + storageVaultInfoPair.first + "'");
            }
            Preconditions.checkArgument(StringUtils.isNumeric(storageVaultInfoPair.second),
                    "Invalid storage vault id :%s", storageVaultInfoPair.second);
            olapTable.setStorageVaultId(storageVaultInfoPair.second);
        }

        // check `update on current_timestamp`
        if (!enableUniqueKeyMergeOnWrite) {
            for (Column column : baseSchema) {
                if (column.hasOnUpdateDefaultValue()) {
                    throw new DdlException("'ON UPDATE CURRENT_TIMESTAMP' is only supportted"
                        + " in unique table with merge-on-write enabled.");
                }
            }
        }

        // analyze bloom filter columns
        Set<String> bfColumns = null;
        double bfFpp = 0;
        try {
            bfColumns = PropertyAnalyzer.analyzeBloomFilterColumns(properties, baseSchema, keysType);
            if (bfColumns != null && bfColumns.isEmpty()) {
                bfColumns = null;
            }

            bfFpp = PropertyAnalyzer.analyzeBloomFilterFpp(properties);
            if (bfColumns != null && bfFpp == 0) {
                bfFpp = FeConstants.default_bloom_filter_fpp;
            } else if (bfColumns == null) {
                bfFpp = 0;
            }

            olapTable.setBloomFilterInfo(bfColumns, bfFpp);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        Index.checkConflict(createTableInfo.getIndexes(), bfColumns);

        olapTable.setReplicationAllocation(replicaAlloc);

        // set auto bucket
        boolean isAutoBucket = PropertyAnalyzer.analyzeBooleanProp(properties, PropertyAnalyzer.PROPERTIES_AUTO_BUCKET,
                false);
        olapTable.setIsAutoBucket(isAutoBucket);

        // set estimate partition size
        if (isAutoBucket) {
            String estimatePartitionSize = PropertyAnalyzer.analyzeEstimatePartitionSize(properties);
            olapTable.setEstimatePartitionSize(estimatePartitionSize);
        }

        // set in memory
        boolean isInMemory = PropertyAnalyzer.analyzeBooleanProp(properties, PropertyAnalyzer.PROPERTIES_INMEMORY,
                false);
        if (isInMemory) {
            throw new AnalysisException("Not support set 'in_memory'='true' now!");
        }
        olapTable.setIsInMemory(false);

        boolean isBeingSynced = PropertyAnalyzer.analyzeIsBeingSynced(properties, false);
        olapTable.setIsBeingSynced(isBeingSynced);
        if (isBeingSynced) {
            // erase colocate table, storage policy
            olapTable.ignoreInvalidPropertiesWhenSynced(properties);
            // remark auto bucket
            if (isAutoBucket) {
                olapTable.markAutoBucket();
            }
        }

        // analyze row store columns
        try {
            boolean storeRowColumn = false;
            storeRowColumn = PropertyAnalyzer.analyzeStoreRowColumn(properties);
            if (storeRowColumn && !enableLightSchemaChange) {
                throw new DdlException(
                    "Row store column rely on light schema change, enable light schema change first");
            }
            olapTable.setStoreRowColumn(storeRowColumn);
            List<String> rowStoreColumns;
            try {
                rowStoreColumns = PropertyAnalyzer.analyzeRowStoreColumns(properties,
                    baseSchema.stream().map(Column::getName).collect(Collectors.toList()));
                if (rowStoreColumns != null && rowStoreColumns.isEmpty()) {
                    rowStoreColumns = null;
                }
                olapTable.setRowStoreColumns(rowStoreColumns);
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // set skip inverted index on load
        boolean skipWriteIndexOnLoad = PropertyAnalyzer.analyzeSkipWriteIndexOnLoad(properties);
        olapTable.setSkipWriteIndexOnLoad(skipWriteIndexOnLoad);

        boolean isMutable = PropertyAnalyzer.analyzeBooleanProp(properties, PropertyAnalyzer.PROPERTIES_MUTABLE, true);

        Long ttlSeconds = PropertyAnalyzer.analyzeTTL(properties);
        olapTable.setTTLSeconds(ttlSeconds);

        int retentionCount = -1;
        try {
            retentionCount = PropertyAnalyzer.analyzePartitionRetentionCount(properties);
            if ((partitionDesc == null || !partitionDesc.isAutoCreatePartitions()
                    || partitionDesc.getType() != PartitionType.RANGE) && retentionCount > 0) {
                throw new DdlException("Only AUTO RANGE PARTITION table could set "
                        + PropertyAnalyzer.PROPERTIES_PARTITION_RETENTION_COUNT);
            }
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        if (retentionCount > 0) {
            olapTable.setPartitionRetentionCount(retentionCount);
        }

        // set storage policy
        String storagePolicy = PropertyAnalyzer.analyzeStoragePolicy(properties);
        Env.getCurrentEnv().getPolicyMgr().checkStoragePolicyExist(storagePolicy);
        if (olapTable.getEnableUniqueKeyMergeOnWrite()
                && !Strings.isNullOrEmpty(storagePolicy)) {
            throw new AnalysisException(
                "Can not create UNIQUE KEY table that enables Merge-On-write"
                    + " with storage policy(" + storagePolicy + ")");
        }
        // Consider one situation: if the table has no storage policy but some partitions
        // have their own storage policy then it might be erased by the following function.
        // So we only set the storage policy if the table's policy is not null or empty
        if (!Strings.isNullOrEmpty(storagePolicy)) {
            olapTable.setStoragePolicy(storagePolicy);
        }

        TTabletType tabletType;
        try {
            tabletType = PropertyAnalyzer.analyzeTabletType(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // set binlog config
        try {
            Map<String, String> binlogConfigMap = PropertyAnalyzer.analyzeBinlogConfig(properties);
            if (binlogConfigMap != null) {
                BinlogConfig binlogConfig = new BinlogConfig();
                binlogConfig.mergeFromProperties(binlogConfigMap);
                if (binlogConfig.isEnableForCCR()) {
                    if (Config.isCloudMode()) {
                        throw new AnalysisException("Binlog<CCR> is not supported in cloud mode");
                    }
                }
                olapTable.setBinlogConfig(binlogConfig);
            }
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // set changelog config
        try {
            ChangelogConfig changelogConfig = ChangelogConfig.fromProperties(
                    PropertyAnalyzer.analyzeChangelogConfig(properties));
            if (changelogConfig.isEnable()) {
                if (!(keysType == KeysType.DUP_KEYS
                        || (keysType == KeysType.UNIQUE_KEYS && enableUniqueKeyMergeOnWrite))) {
                    throw new AnalysisException("Only duplicate and mow table model support changelog");
                }
                if (keysType == KeysType.UNIQUE_KEYS && enableUniqueKeyMergeOnWrite
                        && !CollectionUtils.isEmpty(keysDesc.getOrderByKeysColumnNames())) {
                    throw new AnalysisException(
                            "Unique merge-on-write tables with cluster keys do not support changelog");
                }
                if (keysType == KeysType.DUP_KEYS && changelogConfig.getNeedHistoricalValue()) {
                    throw new AnalysisException("Duplicate table model don't support record historical value");
                }
                for (Column column : baseSchema) {
                    if (column.isAutoInc()) {
                        throw new AnalysisException("auto-inc column can't be created on table with changelog");
                    } else if (column.getType().isVariantType() && column.getVariantEnableNestedGroup()) {
                        throw new AnalysisException(
                                "variant column with nested group can't be created on table with changelog");
                    }
                }
                olapTable.setChangelogConfig(changelogConfig);
            }
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        TabletBinlogConfig binlogConfigForTask = olapTable.getTabletBinlogConfig();

        Map<String, List<String>> columnSequenceMapping;
        try {
            columnSequenceMapping = PropertyAnalyzer.analyzeSeqMapping(properties, baseSchema, keysType);
            if (columnSequenceMapping != null) {
                boolean supportSequenceMapping = baseSchema.stream().noneMatch(column -> column.isDeleteSignColumn());
                if (!supportSequenceMapping) {
                    // never reach here, we do not add delete sign column when table has seq mapping
                    // add check here is to prevent others from modifying the logic for adding the delete sign column
                    throw new AnalysisException("sequence mapping do not support batch delete");
                }
                if (enableUniqueKeyMergeOnWrite) {
                    throw new AnalysisException("sequence mapping do not support merge on write, please set "
                            + " enable_unique_key_merge_on_write = false");
                }
                if (!enableLightSchemaChange) {
                    throw new AnalysisException("sequence mapping rely on light schema change, "
                            + "please use light_schema_change = true.");
                }
                if (createTableInfo.getAddRollupOps() != null && createTableInfo.getAddRollupOps().size() > 0) {
                    throw new DdlException("sequence mapping not support rollup yet");
                }
            }
            olapTable.setColumnSeqMapping(columnSequenceMapping);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        if (partitionInfo.getType() == PartitionType.UNPARTITIONED) {
            // if this is an unpartitioned table, we should analyze data property and replication num here.
            // if this is a partitioned table, there properties are already analyzed
            // in RangePartitionDesc analyze phase.

            // use table name as this single partition name
            long partitionId = -1;
            partitionId = partitionNameToId.get(Util.getTempTableDisplayName(tableName));
            DataProperty dataProperty = null;
            try {
                dataProperty = PropertyAnalyzer.analyzeDataProperty(createTableInfo.getProperties(),
                    new DataProperty(DataProperty.DEFAULT_STORAGE_MEDIUM));
                olapTable.setStorageMedium(dataProperty.getStorageMedium());
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
            Preconditions.checkNotNull(dataProperty);
            partitionInfo.setDataProperty(partitionId, dataProperty);
            partitionInfo.setReplicaAllocation(partitionId, replicaAlloc);
            partitionInfo.setIsInMemory(partitionId, isInMemory);
            partitionInfo.setTabletType(partitionId, tabletType);
            partitionInfo.setIsMutable(partitionId, isMutable);
            if (isBeingSynced) {
                partitionInfo.refreshTableStoragePolicy("");
            }
        }
        // check colocation properties
        try {
            String colocateGroup = PropertyAnalyzer.analyzeColocate(properties);
            if (colocateGroup != null) {
                if (defaultDistributionInfo.getType() == DistributionInfoType.RANDOM) {
                    throw new AnalysisException("Random distribution for colocate table is unsupported");
                }
                if (isAutoBucket) {
                    throw new AnalysisException("Auto buckets for colocate table is unsupported");
                }
                String fullGroupName = GroupId.getFullGroupName(db.getId(), colocateGroup);
                ColocateGroupSchema groupSchema = Env.getCurrentColocateIndex().getGroupSchema(fullGroupName);
                if (groupSchema != null) {
                    // group already exist, check if this table can be added to this group
                    groupSchema.checkColocateSchema(olapTable);
                    groupSchema.checkDynamicPartition(properties, olapTable.getDefaultDistributionInfo());
                }
                // add table to this group, if group does not exist, create a new one
                Env.getCurrentColocateIndex()
                        .addTableToGroup(db.getId(), olapTable, fullGroupName, null /* generate group id inside */);
                olapTable.setColocateGroup(colocateGroup);
            }
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }

        // get base index storage type. default is COLUMN
        TStorageType baseIndexStorageType = null;
        try {
            baseIndexStorageType = PropertyAnalyzer.analyzeStorageType(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        Preconditions.checkNotNull(baseIndexStorageType);
        // set base index meta
        int schemaVersion = 0;
        try {
            schemaVersion = PropertyAnalyzer.analyzeSchemaVersion(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        int schemaHash = Util.generateSchemaHash();
        olapTable.setIndexMeta(baseIndexId, tableName, baseSchema, schemaVersion, schemaHash, shortKeyColumnCount,
                baseIndexStorageType, keysType, olapTable.getIndexes());

        if (olapTable.hasChangelog()) {
            olapTable.createChangelogIndexMeta(idGeneratorBuffer, db.getId());
        }

        for (AlterOp alterOp : createTableInfo.getAddRollupOps()) {
            if (olapTable.isDuplicateWithoutKey()) {
                throw new DdlException("Duplicate table without keys do not support add rollup!");
            }
            AddRollupOp addRollupOp = (AddRollupOp) alterOp;

            Long baseRollupIndex = olapTable.getIndexIdByName(tableName);

            // get storage type for rollup index
            TStorageType rollupIndexStorageType = null;
            try {
                rollupIndexStorageType = PropertyAnalyzer.analyzeStorageType(addRollupOp.getProperties());
            } catch (AnalysisException e) {
                throw new DdlException(e.getMessage());
            }
            Preconditions.checkNotNull(rollupIndexStorageType);
            // set rollup index meta to olap table
            List<Column> rollupColumns = Env.getCurrentEnv().getMaterializedViewHandler()
                    .checkAndPrepareMaterializedView(addRollupOp, olapTable, baseRollupIndex, false);
            short rollupShortKeyColumnCount = Env.calcShortKeyColumnCount(rollupColumns, alterOp.getProperties(),
                    true/*isKeysRequired*/);
            int rollupSchemaHash = Util.generateSchemaHash();
            long rollupIndexId = idGeneratorBuffer.getNextId();
            olapTable.setIndexMeta(rollupIndexId, addRollupOp.getRollupName(), rollupColumns, schemaVersion,
                    rollupSchemaHash, rollupShortKeyColumnCount, rollupIndexStorageType, keysType);
        }

        // analyse sequence map column
        String sequenceMapCol = null;
        try {
            sequenceMapCol = PropertyAnalyzer.analyzeSequenceMapCol(properties, olapTable.getKeysType());
            if (sequenceMapCol != null) {
                Column col = olapTable.getColumn(sequenceMapCol);
                if (col == null) {
                    throw new DdlException("The specified sequence column[" + sequenceMapCol + "] not exists");
                }
                if (!col.getType().isFixedPointType() && !col.getType().isDateType()) {
                    throw new DdlException("Sequence type only support integer types and date types");
                }
                olapTable.setSequenceMapCol(col.getName());
                olapTable.setSequenceInfo(col.getType(), col);
            }
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }

        // analyse sequence type
        Type sequenceColType = null;
        try {
            sequenceColType = PropertyAnalyzer.analyzeSequenceType(properties, olapTable.getKeysType());
            if (sequenceMapCol != null && sequenceColType != null) {
                throw new DdlException("The sequence_col and sequence_type cannot be set at the same time");
            }
            if (sequenceColType != null) {
                olapTable.setSequenceInfo(sequenceColType, null);
            }
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }
        try {
            int groupCommitIntervalMs = PropertyAnalyzer.analyzeGroupCommitIntervalMs(properties, true);
            olapTable.setGroupCommitIntervalMs(groupCommitIntervalMs);
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }

        try {
            int groupCommitDataBytes = PropertyAnalyzer.analyzeGroupCommitDataBytes(properties, true);
            olapTable.setGroupCommitDataBytes(groupCommitDataBytes);
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }

        try {
            String groupCommitMode = PropertyAnalyzer.analyzeGroupCommitMode(properties, true);
            olapTable.setGroupCommitMode(groupCommitMode);
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }

        try {
            TEncryptionAlgorithm tdeAlgorithm = PropertyAnalyzer.analyzeTDEAlgorithm(properties);
            olapTable.setEncryptionAlgorithm(tdeAlgorithm);
        } catch (Exception e) {
            throw new DdlException(e.getMessage());
        }

        olapTable.initSchemaColumnUniqueId();
        olapTable.initAutoIncrementGenerator(db.getId());
        olapTable.rebuildFullSchema();

        // analyze version info
        Long versionInfo = null;
        try {
            versionInfo = PropertyAnalyzer.analyzeVersionInfo(properties);
        } catch (AnalysisException e) {
            throw new DdlException(e.getMessage());
        }
        Preconditions.checkNotNull(versionInfo);

        // a set to record every new tablet created when create table
        // if failed in any step, use this set to do clear things
        Set<Long> tabletIdSet = new HashSet<>();
        // create partition
        boolean hadLogEditCreateTable = false;
        try {
            if (partitionInfo.getType() == PartitionType.UNPARTITIONED) {
                if (properties != null && !properties.isEmpty()) {
                    // here, all properties should be checked
                    throw new DdlException("Unknown properties: " + properties);
                }
                // this is a 1-level partitioned table
                // use table name as partition name
                DistributionInfo partitionDistributionInfo = distributionDesc.toDistributionInfo(baseSchema);
                String partitionName = tableName;
                if (createTableInfo.isTemp()) {
                    partitionName = Util.getTempTableDisplayName(tableName);
                }
                long partitionId = partitionNameToId.get(partitionName);

                // check replica quota if this operation done
                long indexNum = olapTable.getIndexNumber(true);
                long bucketNum = partitionDistributionInfo.getBucketNum();
                long replicaNum = partitionInfo.getReplicaAllocation(partitionId).getTotalReplicaNum();
                long totalReplicaNum = indexNum * bucketNum * replicaNum;
                if (Config.isNotCloudMode() && totalReplicaNum >= db.getReplicaQuotaLeftWithLock()) {
                    throw new DdlException(
                        "Database " + db.getFullName() + " create unpartitioned table " + tableShowName
                            + " increasing " + totalReplicaNum + " of replica exceeds quota["
                            + db.getReplicaQuota() + "]");
                }
                beforeCreatePartitions(db.getId(), olapTable.getId(), null,
                        olapTable.getIndexIdList(true), true);
                Partition partition = createPartitionWithIndices(db.getId(), olapTable,
                        partitionId, partitionName,
                        olapTable.getIndexIdToMeta(true), partitionDistributionInfo,
                        partitionInfo.getDataProperty(partitionId),
                        partitionInfo.getReplicaAllocation(partitionId), versionInfo, bfColumns, tabletIdSet,
                        isInMemory, tabletType,
                        storagePolicy,
                        idGeneratorBuffer,
                        binlogConfigForTask,
                        partitionInfo.getDataProperty(partitionId).isStorageMediumSpecified());
                olapTable.addPartition(partition);
                partitionInfo.setInvertedIndexFileStorageFormat(partitionId,
                        olapTable.getPartitionInvertedIndexFileStorageFormat());
                afterCreatePartitions(db.getId(), olapTable.getId(), olapTable.getPartitionIds(),
                        olapTable.getIndexIdList(true),
                        true /* isCreateTable */, true /* isBatchCommit */, olapTable);
            } else if (partitionInfo.getType() == PartitionType.RANGE
                    || partitionInfo.getType() == PartitionType.LIST) {
                try {
                    DataProperty dataProperty = PropertyAnalyzer.analyzeDataProperty(createTableInfo.getProperties(),
                        new DataProperty(DataProperty.DEFAULT_STORAGE_MEDIUM));
                    Map<String, String> propertiesCheck = new HashMap<>(properties);
                    propertiesCheck.entrySet().removeIf(entry -> entry.getKey().contains("dynamic_partition"));
                    if (propertiesCheck != null && !propertiesCheck.isEmpty()) {
                        // here, all properties should be checked
                        throw new DdlException("Unknown properties: " + propertiesCheck);
                    }
                    // just for remove entries in stmt.getProperties(),
                    // and then check if there still has unknown properties
                    olapTable.setStorageMedium(dataProperty.getStorageMedium());
                    if (partitionInfo.getType() == PartitionType.RANGE) {
                        DynamicPartitionUtil.checkDynamicPartitionPropertyKeysValid(properties);
                        DynamicPartitionUtil.checkAndSetDynamicPartitionProperty(olapTable, properties, db);
                    } else if (partitionInfo.getType() == PartitionType.LIST) {
                        if (DynamicPartitionUtil.checkDynamicPartitionPropertiesExist(properties)) {
                            throw new DdlException(
                                "Only support dynamic partition properties on range partition table");
                        }
                    }
                    // check the interval same between dynamic & auto range partition
                    DynamicPartitionProperty dynamicProperty = olapTable.getTableProperty()
                            .getDynamicPartitionProperty();
                    if (dynamicProperty.isExist() && dynamicProperty.getEnable()
                            && partitionDesc.isAutoCreatePartitions()) {
                        String dynamicUnit = dynamicProperty.getTimeUnit();
                        ArrayList<Expr> autoExprs = partitionDesc.getPartitionExprs();
                        // check same interval. fail will leading to AnalysisException
                        DynamicPartitionUtil.partitionIntervalCompatible(dynamicUnit, autoExprs);
                    }
                    // only support one in the same time
                    if (dynamicProperty.isExist() && dynamicProperty.getEnable()
                            && olapTable.getPartitionRetentionCount() > 0) {
                        throw new DdlException(
                                "Please remove dynamic_partition properties when partition.retention_count enabled");
                    }
                } catch (AnalysisException e) {
                    throw new DdlException(e.getMessage());
                }

                // check replica quota if this operation done
                long totalReplicaNum = 0;
                for (Map.Entry<String, Long> entry : partitionNameToId.entrySet()) {
                    long indexNum = olapTable.getIndexNumber(true);
                    long bucketNum = defaultDistributionInfo.getBucketNum();
                    long replicaNum = partitionInfo.getReplicaAllocation(entry.getValue()).getTotalReplicaNum();
                    totalReplicaNum += indexNum * bucketNum * replicaNum;
                }
                if (Config.isNotCloudMode() && totalReplicaNum >= db.getReplicaQuotaLeftWithLock()) {
                    throw new DdlException(
                        "Database " + db.getFullName() + " create table " + tableShowName + " increasing "
                            + totalReplicaNum + " of replica exceeds quota[" + db.getReplicaQuota() + "]");
                }

                beforeCreatePartitions(db.getId(), olapTable.getId(), null,
                        olapTable.getIndexIdList(true), true);

                // this is a 2-level partitioned tables
                for (Map.Entry<String, Long> entry : partitionNameToId.entrySet()) {
                    DataProperty dataProperty = partitionInfo.getDataProperty(entry.getValue());
                    DistributionInfo partitionDistributionInfo = distributionDesc.toDistributionInfo(baseSchema);
                    // use partition storage policy if it exist.
                    String partionStoragePolicy = partitionInfo.getStoragePolicy(entry.getValue());
                    if (olapTable.getEnableUniqueKeyMergeOnWrite()
                            && !Strings.isNullOrEmpty(partionStoragePolicy)) {
                        throw new AnalysisException(
                            "Can not create UNIQUE KEY table that enables Merge-On-write"
                                + " with storage policy(" + partionStoragePolicy + ")");
                    }
                    // The table's storage policy has higher priority than partition's policy,
                    // so we'll directly use table's policy when it's set. Otherwise we use the
                    // partition's policy
                    if (!storagePolicy.isEmpty()) {
                        partionStoragePolicy = storagePolicy;
                    }
                    Env.getCurrentEnv().getPolicyMgr().checkStoragePolicyExist(partionStoragePolicy);
                    Partition partition = createPartitionWithIndices(db.getId(),
                            olapTable, entry.getValue(),
                            entry.getKey(), olapTable.getIndexIdToMeta(true), partitionDistributionInfo,
                            dataProperty, partitionInfo.getReplicaAllocation(entry.getValue()),
                            versionInfo, bfColumns, tabletIdSet, isInMemory,
                            partitionInfo.getTabletType(entry.getValue()),
                            partionStoragePolicy, idGeneratorBuffer,
                            binlogConfigForTask,
                            dataProperty.isStorageMediumSpecified());
                    olapTable.addPartition(partition);
                    partitionInfo.setInvertedIndexFileStorageFormat(partition.getId(),
                            olapTable.getPartitionInvertedIndexFileStorageFormat());
                    olapTable.getPartitionInfo().getDataProperty(partition.getId())
                        .setStoragePolicy(partionStoragePolicy);
                }
                afterCreatePartitions(db.getId(), olapTable.getId(), olapTable.getPartitionIds(),
                        olapTable.getIndexIdList(true),
                        true /* isCreateTable */, true /* isBatchCommit */, olapTable);
            } else {
                throw new DdlException("Unsupported partition method: " + partitionInfo.getType().name());
            }

            Pair<Boolean, Boolean> result;
            boolean holdTableLock = false;
            db.writeLockOrDdlException();
            try {
                // db name not changed
                if (!db.getName().equals(createTableInfo.getDbName())) {
                    throw new DdlException("Database name renamed, please check the database name");
                }
                // register table, write create table edit log
                result = db.createTableWithoutLock(olapTable, false, createTableInfo.isIfNotExists());
                // CTAS must skip INSERT when another creator registered the table first.
                tableHasExist = result.second;
                if (!result.second) {
                    olapTable.writeLock();
                    holdTableLock = true;
                }
            } finally {
                db.writeUnlock();
            }
            try {
                if (result.second) {
                    // Cloud indexes have already been committed. Recycle them outside the DB lock,
                    // including when a CREATE without IF NOT EXISTS must report a duplicate error.
                    onCreateTableConflict(db.getId(), olapTable);
                }
                if (!result.first) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableShowName);
                }

                if (result.second) { // table already exists
                    if (Env.getCurrentColocateIndex().isColocateTable(tableId)) {
                        // if this is a colocate table, its table id is already added to colocate group
                        // so we should remove the tableId here
                        Env.getCurrentColocateIndex().removeTable(tableId);
                    }
                    for (Long tabletId : tabletIdSet) {
                        Env.getCurrentInvertedIndex().deleteTablet(tabletId);
                    }
                    LOG.info("duplicate create table[{};{}] in db[{};{}], skip next steps",
                            tableName, tableId, db.getName(), db.getId());
                } else {
                    // if table not exists, then db.createTableWithLock will write an editlog.
                    hadLogEditCreateTable = true;

                    // we have added these index to memory, only need to persist here
                    if (Env.getCurrentColocateIndex().isColocateTable(tableId)) {
                        GroupId groupId = Env.getCurrentColocateIndex().getGroup(tableId);
                        Map<Tag, List<List<Long>>> backendsPerBucketSeq = Env.getCurrentColocateIndex()
                                .getBackendsPerBucketSeq(groupId);
                        ColocatePersistInfo info = ColocatePersistInfo.createForAddTable(groupId, tableId,
                                backendsPerBucketSeq);
                        Env.getCurrentEnv().getEditLog().logColocateAddTable(info);
                    }
                    LOG.info("successfully create table[{};{}] in db[{};{}]",
                            tableName, tableId, db.getName(), db.getId());

                    if (DebugPointUtil.isEnable("FE.createOlapTable.beforeFirstTimeDynamicPartition")) {
                        long sleepMs = DebugPointUtil.getDebugParamOrDefault(
                                "FE.createOlapTable.beforeFirstTimeDynamicPartition", "sleepMs", 0L);
                        if (sleepMs > 0) {
                            LOG.info("debug point FE.createOlapTable.beforeFirstTimeDynamicPartition, sleep {}ms",
                                    sleepMs);
                            try {
                                Thread.sleep(sleepMs);
                            } catch (InterruptedException ignore) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }

                    Env.getCurrentEnv().getDynamicPartitionScheduler()
                            .executeDynamicPartitionFirstTime(db.getId(), olapTable.getId());
                    // register or remove table from DynamicPartition after table created
                    DynamicPartitionUtil.registerOrRemoveDynamicPartitionTable(db.getId(), olapTable, false);
                    Env.getCurrentEnv().getDynamicPartitionScheduler()
                            .createOrUpdateRuntimeInfo(tableId, DynamicPartitionScheduler.LAST_UPDATE_TIME,
                                    TimeUtils.getCurrentFormatTime());
                }

                if (DebugPointUtil.isEnable("FE.createOlapTable.exception")) {
                    LOG.info("debug point FE.createOlapTable.exception, throw e");
                    throw new DdlException("debug point FE.createOlapTable.exception");
                }
            } finally {
                if (holdTableLock) {
                    olapTable.writeUnlock();
                }
            }
        } catch (DdlException e) {
            LOG.warn("create table failed {} - {}", tabletIdSet, e.getMessage());
            for (Long tabletId : tabletIdSet) {
                Env.getCurrentInvertedIndex().deleteTablet(tabletId);
            }
            // edit log write DropTableInfo will result in deleting colocate group,
            // but follow fe may need wait 30s (recycle bin mgr run every 30s).
            if (Env.getCurrentColocateIndex().isColocateTable(tableId)) {
                Env.getCurrentColocateIndex().removeTable(tableId);
            }
            try {
                dropTable(db, tableId, true, false, 0L);
                if (hadLogEditCreateTable) {
                    DropInfo info = new DropInfo(db.getId(), tableId, olapTable.getName(), false, true, 0L);
                    Env.getCurrentEnv().getEditLog().logDropTable(info);
                }
            } catch (Exception ex) {
                LOG.warn("drop table", ex);
            }

            throw e;
        }

        if (olapTable instanceof MTMV) {
            Env.getCurrentEnv().getMtmvService().postCreateMTMV((MTMV) olapTable);
        }

        return tableHasExist;
    }


    private boolean checkCreateTableResult(String tableName, long tableId, Pair<Boolean, Boolean> result)
                throws DdlException {
        if (Boolean.FALSE.equals(result.first)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, tableName);
        }
        if (Boolean.TRUE.equals(result.second)) {
            return true;
        }
        LOG.info("successfully create table[{}-{}]", tableName, tableId);
        return false;
    }

    @VisibleForTesting
    public TStorageMedium createTablets(MaterializedIndex index, ReplicaState replicaState,
            DistributionInfo distributionInfo, long version, ReplicaAllocation replicaAlloc, TabletMeta tabletMeta,
            Set<Long> tabletIdSet, IdGeneratorBuffer idGeneratorBuffer, boolean isStorageMediumSpecified)
            throws DdlException {
        ColocateTableIndex colocateIndex = Env.getCurrentColocateIndex();
        SystemInfoService systemInfoService = Env.getCurrentSystemInfo();
        Map<Tag, List<List<Long>>> backendsPerBucketSeq = null;
        GroupId groupId = null;
        if (colocateIndex.isColocateTable(tabletMeta.getTableId())) {
            if (distributionInfo.getType() == DistributionInfoType.RANDOM) {
                throw new DdlException("Random distribution for colocate table is unsupported");
            }
            // if this is a colocate table, try to get backend seqs from colocation index.
            groupId = colocateIndex.getGroup(tabletMeta.getTableId());
            backendsPerBucketSeq = colocateIndex.getBackendsPerBucketSeq(groupId);
        }

        // chooseBackendsArbitrary is true, means this may be the first table of colocation group,
        // or this is just a normal table, and we can choose backends arbitrary.
        // otherwise, backends should be chosen from backendsPerBucketSeq;
        boolean chooseBackendsArbitrary = backendsPerBucketSeq == null || backendsPerBucketSeq.isEmpty();
        if (chooseBackendsArbitrary) {
            backendsPerBucketSeq = Maps.newHashMap();
        }

        TStorageMedium storageMedium = Config.disable_storage_medium_check ? null : tabletMeta.getStorageMedium();
        Map<Tag, Integer> nextIndexs = new HashMap<>();
        if (Config.enable_round_robin_create_tablet) {
            for (Tag tag : replicaAlloc.getAllocMap().keySet()) {
                int startPos = -1;
                if (Config.create_tablet_round_robin_from_start) {
                    startPos = 0;
                } else {
                    startPos = systemInfoService.getStartPosOfRoundRobin(tag, storageMedium,
                            isStorageMediumSpecified);
                }
                nextIndexs.put(tag, startPos);
            }
        }

        // Collect bucket tablets locally and bulk-publish to the MaterializedIndex's
        // tablets list in a single copy-on-write after the loop (O(bucketNum) instead
        // of O(bucketNum^2)). TabletInvertedIndex registration stays per-iteration
        // because Tablet.addReplica(...) below needs the tablet present in the
        // inverted index.
        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        List<Tablet> bucketTablets = new ArrayList<>(distributionInfo.getBucketNum());
        for (int i = 0; i < distributionInfo.getBucketNum(); ++i) {
            // create a new tablet with random chosen backends
            Tablet tablet = EnvFactory.getInstance().createTablet(idGeneratorBuffer.getNextId());

            invertedIndex.addTablet(tablet.getId(), tabletMeta);
            bucketTablets.add(tablet);
            tabletIdSet.add(tablet.getId());

            // get BackendIds
            Map<Tag, List<Long>> chosenBackendIds;
            if (chooseBackendsArbitrary) {
                // This is the first colocate table in the group, or just a normal table,
                // choose backends
                Pair<Map<Tag, List<Long>>, TStorageMedium> chosenBackendIdsAndMedium
                        = systemInfoService.selectBackendIdsForReplicaCreation(
                        replicaAlloc, nextIndexs,
                        storageMedium, isStorageMediumSpecified, false);
                chosenBackendIds = chosenBackendIdsAndMedium.first;
                storageMedium = chosenBackendIdsAndMedium.second;
                for (Map.Entry<Tag, List<Long>> entry : chosenBackendIds.entrySet()) {
                    backendsPerBucketSeq.putIfAbsent(entry.getKey(), Lists.newArrayList());
                    backendsPerBucketSeq.get(entry.getKey()).add(entry.getValue());
                }
            } else {
                // get backends from existing backend sequence
                chosenBackendIds = Maps.newHashMap();
                for (Map.Entry<Tag, List<List<Long>>> entry : backendsPerBucketSeq.entrySet()) {
                    chosenBackendIds.put(entry.getKey(), entry.getValue().get(i));
                }
            }
            // create replicas
            short totalReplicaNum = (short) 0;
            for (List<Long> backendIds : chosenBackendIds.values()) {
                for (long backendId : backendIds) {
                    long replicaId = idGeneratorBuffer.getNextId();
                    Replica replica = new LocalReplica(replicaId, backendId, replicaState, version,
                            tabletMeta.getOldSchemaHash());
                    tablet.addReplica(replica);
                    totalReplicaNum++;
                }
            }
            Preconditions.checkState(totalReplicaNum == replicaAlloc.getTotalReplicaNum(),
                    totalReplicaNum + " vs. " + replicaAlloc.getTotalReplicaNum());
        }

        // Publish all bucket tablets to the materialized index in one batch.
        index.appendTablets(bucketTablets);

        if (groupId != null && chooseBackendsArbitrary) {
            colocateIndex.addBackendsPerBucketSeq(groupId, backendsPerBucketSeq);
            ColocatePersistInfo info = ColocatePersistInfo.createForBackendsPerBucketSeq(groupId, backendsPerBucketSeq);
            Env.getCurrentEnv().getEditLog().logColocateBackendsPerBucketSeq(info);
        }
        return storageMedium;
    }

    // Create the companion changelog tablets aligned to base tablets. Each companion reuses its
    // base replica backends so BE can place it on the same disk (located via base_tablet_id in the
    // CreateReplicaTask).
    private void createChangelogTablets(MaterializedIndex changelogIndex, MaterializedIndex baseIndex,
            long version, TabletMeta tabletMeta, Set<Long> tabletIdSet, IdGeneratorBuffer idGeneratorBuffer) {
        TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
        List<Tablet> baseTablets = baseIndex.getTablets();
        List<Tablet> changelogTablets = new ArrayList<>(baseTablets.size());
        for (Tablet baseTablet : baseTablets) {
            Tablet changelogTablet = EnvFactory.getInstance().createTablet(idGeneratorBuffer.getNextId());
            baseTablet.setChangelogTabletId(changelogTablet.getId());
            changelogTablet.setChangelogBaseTabletId(baseTablet.getId());
            invertedIndex.addTablet(changelogTablet.getId(), tabletMeta);
            changelogTablets.add(changelogTablet);
            tabletIdSet.add(changelogTablet.getId());

            for (Replica baseReplica : baseTablet.getReplicas()) {
                long replicaId = idGeneratorBuffer.getNextId();
                Replica replica = new LocalReplica(replicaId, baseReplica.getBackendIdWithoutException(),
                        ReplicaState.NORMAL, version, tabletMeta.getOldSchemaHash());
                changelogTablet.addReplica(replica);
            }
        }
        changelogIndex.appendTablets(changelogTablets);
    }

    /*
     * generate and check columns' order and key's existence,
     */
    private void validateColumns(List<Column> columns, boolean isKeysRequired) throws DdlException {
        if (columns.isEmpty()) {
            ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_MUST_HAVE_COLUMNS);
        }

        boolean encounterValue = false;
        boolean hasKey = false;
        for (Column column : columns) {
            if (column.isKey()) {
                if (encounterValue) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_OLAP_KEY_MUST_BEFORE_VALUE);
                }
                hasKey = true;
            } else {
                encounterValue = true;
            }
        }

        if (!hasKey && isKeysRequired) {
            ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_MUST_HAVE_KEYS);
        }
    }

    /*
     * check column's auto increment property
     */
    private void checkAutoIncColumns(List<Column> columns, KeysType type) throws DdlException {
        boolean encounterAutoIncColumn = false;
        for (Column column : columns) {
            if (column.isAutoInc()) {
                if (encounterAutoIncColumn) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_MORE_THAN_ONE_AUTO_INCREMENT_COLUMN);
                }
                encounterAutoIncColumn = true;
                if (column.isAllowNull()) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_AUTO_INCREMENT_COLUMN_NULLABLE);
                }
                if (column.getDefaultValue() != null) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_AUTO_INCREMENT_COLUMN_WITH_DEFAULT_VALUE);
                }
                if (!column.getType().isBigIntType()) {
                    ErrorReport.reportDdlException(ErrorCode.ERR_AUTO_INCREMENT_COLUMN_NOT_BIGINT_TYPE);
                }
            }
        }
        if (encounterAutoIncColumn && type == KeysType.AGG_KEYS) {
            ErrorReport.reportDdlException(ErrorCode.ERR_AUTO_INCREMENT_COLUMN_IN_AGGREGATE_TABLE);
        }
    }

    /*
     * Truncate specified table or partitions.
     * The main idea is:
     *
     * 1. using the same schema to create new table(partitions)
     * 2. use the new created table(partitions) to replace the old ones.
     *
     * if no partition specified, it will truncate all partitions of this table, including all temp partitions,
     * otherwise, it will only truncate those specified partitions.
     *
     */
    public void truncateTable(String dbName, String tableName, PartitionNamesInfo partitionNamesInfo, boolean forceDrop,
                              String rawTruncateSql)
            throws DdlException {
        // check, and save some info which need to be checked again later
        Map<String, Long> origPartitions = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        Map<Long, DistributionInfo> partitionsDistributionInfo = Maps.newHashMap();
        OlapTable copiedTbl;

        boolean truncateEntireTable = partitionNamesInfo == null || partitionNamesInfo.isStar();

        Database db = getDbOrDdlException(dbName);
        OlapTable olapTable = db.getOlapTableOrDdlException(tableName);
        if (olapTable instanceof MTMV && !MTMVUtil.allowModifyMTMVData(ConnectContext.get())) {
            throw new DdlException("Not allowed to perform current operation on async materialized view");
        }

        HashMap<Long, Long> updateRecords = new HashMap<>();

        TabletBinlogConfig binlogConfig;
        olapTable.readLock();
        try {
            olapTable.checkNormalStateForAlter();
            if (!truncateEntireTable) {
                for (String partName : partitionNamesInfo.getPartitionNames()) {
                    Partition partition = olapTable.getPartition(partName);
                    if (partition == null) {
                        throw new DdlException("Partition " + partName + " does not exist");
                    }
                    // If need absolutely correct, should check running txn here.
                    // But if the txn is in prepare state, can't known which partitions had load data.
                    if ((forceDrop) && (!partition.hasData())) {
                        // if not force drop, then need to add partition to
                        // recycle bin, so behavior for recover would be clear
                        continue;
                    }
                    origPartitions.put(partName, partition.getId());
                    partitionsDistributionInfo.put(partition.getId(), partition.getDistributionInfo());
                    updateRecords.put(partition.getId(), partition.getBaseIndex().getRowCount());
                }
            } else {
                for (Partition partition : olapTable.getPartitions()) {
                    // If need absolutely correct, should check running txn here.
                    // But if the txn is in prepare state, can't known which partitions had load data.
                    if ((forceDrop) && (!partition.hasData())) {
                        // if not force drop, then need to add partition to
                        // recycle bin, so behavior for recover would be clear
                        continue;
                    }
                    origPartitions.put(partition.getName(), partition.getId());
                    partitionsDistributionInfo.put(partition.getId(), partition.getDistributionInfo());
                    updateRecords.put(partition.getId(), partition.getBaseIndex().getRowCount());
                }
            }
            // if table currently has no partitions, this sql like empty command and do nothing, should return directly.
            // but if truncate whole table, the temporary partitions also need drop
            if (origPartitions.isEmpty() && (!truncateEntireTable || olapTable.getAllTempPartitions().isEmpty())) {
                LOG.info("finished to truncate table {}.{}, no partition contains data, do nothing",
                        dbName, tableName);
                return;
            }
            copiedTbl = olapTable.selectiveCopy(origPartitions.keySet(), IndexExtState.VISIBLE, false);

            binlogConfig = olapTable.getTabletBinlogConfig();
        } finally {
            olapTable.readUnlock();
        }

        // 2. use the copied table to create partitions
        List<Partition> newPartitions = Lists.newArrayList();
        // tabletIdSet to save all newly created tablet ids.
        Set<Long> tabletIdSet = Sets.newHashSet();
        Runnable failedCleanCallback = () -> {
            for (Long tabletId : tabletIdSet) {
                Env.getCurrentInvertedIndex().deleteTablet(tabletId);
            }
        };
        try {
            long bufferSize = BufferSizeUtil.getBufferSizeForTruncateTable(copiedTbl, origPartitions.values());
            IdGeneratorBuffer idGeneratorBuffer =
                    origPartitions.isEmpty() ? null : Env.getCurrentEnv().getIdGeneratorBuffer(bufferSize);

            Map<Long, Long> oldToNewPartitionId = new HashMap<Long, Long>();
            List<Long> newPartitionIds = new ArrayList<Long>();
            for (Map.Entry<String, Long> entry : origPartitions.entrySet()) {
                long oldPartitionId = entry.getValue();
                long newPartitionId = idGeneratorBuffer.getNextId();
                oldToNewPartitionId.put(oldPartitionId, newPartitionId);
                newPartitionIds.add(newPartitionId);
            }

            List<Long> indexIds = copiedTbl.getIndexIdList(true);
            beforeCreatePartitions(db.getId(), copiedTbl.getId(), newPartitionIds, indexIds, true);

            for (Map.Entry<String, Long> entry : origPartitions.entrySet()) {
                // the new partition must use new id
                // If we still use the old partition id, the behavior of current load jobs on this partition
                // will be undefined.
                // By using a new id, load job will be aborted(just like partition is dropped),
                // which is the right behavior.
                long oldPartitionId = entry.getValue();
                long newPartitionId = oldToNewPartitionId.get(oldPartitionId);
                Partition newPartition = createPartitionWithIndices(db.getId(), copiedTbl,
                        newPartitionId, entry.getKey(),
                        copiedTbl.getIndexIdToMeta(true), partitionsDistributionInfo.get(oldPartitionId),
                        copiedTbl.getPartitionInfo().getDataProperty(oldPartitionId),
                        copiedTbl.getPartitionInfo().getReplicaAllocation(oldPartitionId), null /* version info */,
                        copiedTbl.getCopiedBfColumns(), tabletIdSet,
                        copiedTbl.isInMemory(),
                        copiedTbl.getPartitionInfo().getTabletType(oldPartitionId),
                        olapTable.getPartitionInfo().getDataProperty(oldPartitionId).getStoragePolicy(),
                        idGeneratorBuffer, binlogConfig,
                        copiedTbl.getPartitionInfo().getDataProperty(oldPartitionId).isStorageMediumSpecified());
                newPartitions.add(newPartition);
            }

            afterCreatePartitions(db.getId(), copiedTbl.getId(), newPartitionIds, indexIds, true /* isCreateTable */,
                    false /* isBatchCommit */, olapTable);

        } catch (DdlException e) {
            // create partition failed, remove all newly created tablets
            failedCleanCallback.run();
            throw e;
        }
        Preconditions.checkState(origPartitions.size() == newPartitions.size());

        // all partitions are created successfully, try to replace the old partitions.
        // before replacing, we need to check again.
        // Things may be changed outside the table lock.
        List<Partition> oldPartitions = Lists.newArrayList();
        boolean hasWriteLock = false;
        try {
            olapTable = (OlapTable) db.getTableOrDdlException(copiedTbl.getId());
            olapTable.writeLockOrDdlException();
            hasWriteLock = true;
            olapTable.checkNormalStateForAlter();
            // check partitions
            for (Map.Entry<String, Long> entry : origPartitions.entrySet()) {
                Partition partition = olapTable.getPartition(entry.getValue());
                if (partition == null || !partition.getName().equalsIgnoreCase(entry.getKey())) {
                    throw new DdlException("Partition [" + entry.getKey() + "] is changed"
                        + " during truncating table, please retry");
                }
            }

            // check if meta changed
            // rollup index may be added or dropped, and schema may be changed during creating partition operation.
            boolean metaChanged = false;
            if (olapTable.getIndexNameToId().size() != copiedTbl.getIndexNameToId().size()) {
                metaChanged = true;
            } else if (olapTable.getPartitionInvertedIndexFileStorageFormat()
                    != copiedTbl.getPartitionInvertedIndexFileStorageFormat()) {
                metaChanged = true;
            } else if (olapTable.hasChangelog() && !olapTable.getTabletBinlogConfig().equals(binlogConfig)) {
                metaChanged = true;
            } else {
                // compare schemaHash
                Map<Long, Integer> copiedIndexIdToSchemaHash = copiedTbl.getIndexIdToSchemaHash();
                for (Map.Entry<Long, Integer> entry : olapTable.getIndexIdToSchemaHash().entrySet()) {
                    long indexId = entry.getKey();
                    if (!copiedIndexIdToSchemaHash.containsKey(indexId)) {
                        metaChanged = true;
                        break;
                    }
                    if (!copiedIndexIdToSchemaHash.get(indexId).equals(entry.getValue())) {
                        metaChanged = true;
                        break;
                    }
                }

                List<Column> oldSchema = copiedTbl.getFullSchema();
                List<Column> newSchema = olapTable.getFullSchema();
                if (oldSchema.size() != newSchema.size()) {
                    LOG.warn("schema column size diff, old schema {}, new schema {}", oldSchema, newSchema);
                    metaChanged = true;
                } else {
                    List<Column> oldSchemaCopy = Lists.newArrayList(oldSchema);
                    List<Column> newSchemaCopy = Lists.newArrayList(newSchema);
                    oldSchemaCopy.sort((Column a, Column b) -> a.getUniqueId() - b.getUniqueId());
                    newSchemaCopy.sort((Column a, Column b) -> a.getUniqueId() - b.getUniqueId());
                    for (int i = 0; i < oldSchemaCopy.size(); ++i) {
                        if (!oldSchemaCopy.get(i).equals(newSchemaCopy.get(i))) {
                            LOG.warn("schema diff, old schema {}, new schema {}", oldSchemaCopy.get(i),
                                    newSchemaCopy.get(i));
                            metaChanged = true;
                            break;
                        }
                    }
                }
            }
            if (DebugPointUtil.isEnable("InternalCatalog.truncateTable.metaChanged")) {
                metaChanged = true;
                LOG.warn("debug set truncate table meta changed");
            }

            if (metaChanged) {
                throw new DdlException("Table[" + copiedTbl.getName() + "]'s meta has been changed. try again.");
            }

            if (!origPartitions.isEmpty()) {
                // Truncate replaces partitions through metadata, so existing changelog streams become incomplete.
                Env.getCurrentEnv().getMtmvService().getRelationManager().markIvmBaselineRebuildForPartitionChange(
                        new BaseTableInfo(olapTable), origPartitions,
                        "Base table was truncated without changelog");
            }
            //replace
            Map<Long, RecyclePartitionParam> recyclePartitionParamMap  =  new HashMap<>();
            long version = Config.isNotCloudMode() ? olapTable.getNextVersion() : 0L;
            long versionTimeMs = Config.isNotCloudMode() ? System.currentTimeMillis() : 0L;
            oldPartitions = truncateTableInternal(olapTable, newPartitions,
                    truncateEntireTable, recyclePartitionParamMap, forceDrop, version, versionTimeMs);
            if (truncateEntireTable) {
                Env.getCurrentEnv().getAnalysisManager().removeTableStats(olapTable.getId());
            } else {
                Env.getCurrentEnv().getAnalysisManager().updateUpdatedRows(
                        updateRecords, db.getId(), olapTable.getId(), 0);
            }

            // write edit log
            TruncateTableInfo info =
                    new TruncateTableInfo(db.getId(), db.getFullName(), olapTable.getId(), olapTable.getName(),
                    newPartitions, truncateEntireTable,
                            rawTruncateSql, oldPartitions, forceDrop, updateRecords, version, versionTimeMs);
            Env.getCurrentEnv().getEditLog().logTruncateTable(info);
        } catch (DdlException e) {
            failedCleanCallback.run();
            throw e;
        } finally {
            if (hasWriteLock) {
                olapTable.writeUnlock();
            }
        }

        Env.getCurrentEnv().getAnalysisManager().dropStats(olapTable, partitionNamesInfo);
        LOG.info("finished to truncate table {}.{}, partitions: {}", dbName, tableName, partitionNamesInfo);
    }

    private List<Partition> truncateTableInternal(OlapTable olapTable, List<Partition> newPartitions,
            boolean isEntireTable, Map<Long, RecyclePartitionParam> recyclePartitionParamMap, boolean isforceDrop,
            long version, long versionTimeMs) {
        // use new partitions to replace the old ones.
        List<Partition> oldPartitions = Lists.newArrayList();
        for (Partition newPartition : newPartitions) {
            RecyclePartitionParam recyclePartitionParam = new RecyclePartitionParam();
            Partition oldPartition = olapTable.replacePartition(newPartition, recyclePartitionParam);
            oldPartitions.add(oldPartition);
            recyclePartitionParamMap.put(oldPartition.getId(), recyclePartitionParam);
        }

        if (isEntireTable) {
            Set<Long> oldPartitionsIds = oldPartitions.stream().map(Partition::getId).collect(Collectors.toSet());
            for (Partition partition : olapTable.getAllTempPartitions()) {
                if (!oldPartitionsIds.contains(partition.getId())) {
                    RecyclePartitionParam recyclePartitionParam = new RecyclePartitionParam();
                    olapTable.fillInfo(partition, recyclePartitionParam);
                    oldPartitions.add(partition);
                    recyclePartitionParamMap.put(partition.getId(), recyclePartitionParam);
                    // clear temp partition from memory.
                    // tablet may be moved to recycle bin or deleted inside
                    // dropPartitionForTruncate function.
                    olapTable.dropTempPartition(partition.getName(), false);
                }
            }
        }

        for (Map.Entry<Long, RecyclePartitionParam> pair : recyclePartitionParamMap.entrySet()) {
            olapTable.dropPartitionForTruncate(olapTable.getDatabase().getId(), isforceDrop, pair.getValue());
        }

        if (Config.isNotCloudMode() && version > 0) {
            // Persisted values make the version transition deterministic during journal replay.
            olapTable.updateVisibleVersionAndTime(version, versionTimeMs);
        } else {
            // Preserve legacy replay and Cloud's local cache invalidation behavior.
            olapTable.resetVisibleVersion();
        }

        Env.getCurrentEnv().onTableChanged(olapTable);
        return oldPartitions;
    }

    public void replayTruncateTable(TruncateTableInfo info) throws MetaNotFoundException {
        boolean isForceDrop = info.getForce();
        List<Partition> oldPartitions = Lists.newArrayList();
        Database db = (Database) getDbOrMetaException(info.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(info.getTblId(), TableType.OLAP);
        olapTable.writeLock();
        try {
            Map<Long, RecyclePartitionParam> recyclePartitionParamMap =  new HashMap<>();
            truncateTableInternal(olapTable, info.getPartitions(), info.isEntireTable(),
                                    recyclePartitionParamMap, isForceDrop,
                                    info.getVersion(), info.getVersionTimeMs());

            // add tablet to inverted index
            TabletInvertedIndex invertedIndex = Env.getCurrentInvertedIndex();
            for (Partition partition : info.getPartitions()) {
                oldPartitions.add(partition);
                long partitionId = partition.getId();
                TStorageMedium medium = olapTable.getPartitionInfo().getDataProperty(partitionId)
                        .getStorageMedium();
                for (MaterializedIndex mIndex : partition.getMaterializedIndices(IndexExtState.ALL, true)) {
                    long indexId = mIndex.getId();
                    int schemaHash = olapTable.getSchemaHashByIndexId(indexId);
                    for (Tablet tablet : mIndex.getTablets()) {
                        TabletMeta tabletMeta = new TabletMeta(db.getId(), olapTable.getId(), partitionId, indexId,
                                schemaHash, medium, mIndex.isChangelog());
                        long tabletId = tablet.getId();
                        invertedIndex.addTablet(tabletId, tabletMeta);
                        for (Replica replica : tablet.getReplicas()) {
                            invertedIndex.addReplica(tabletId, replica);
                        }
                    }
                }
            }
        } finally {
            olapTable.writeUnlock();
        }

        if (!Env.isCheckpointThread()) {
            erasePartitionDropBackendReplicas(oldPartitions);
        }
    }

    @Override
    /** 0=case-sensitive, 1=stored lowercase, 2=case-insensitive comparison */
    public int getLowerCaseTableNames() {
        return GlobalVariable.lowerCaseTableNames;
    }

    public void replayAlterExternalTableSchema(String dbName, String tableName, List<Column> newSchema)
            throws MetaNotFoundException {
        Database db = (Database) getDbOrMetaException(dbName);
        Table table = db.getTableOrMetaException(tableName);
        table.writeLock();
        try {
            table.setNewFullSchema(newSchema);
        } finally {
            table.writeUnlock();
        }
    }

    // for test only
    public void clearDbs() {
        if (idToDb != null) {
            idToDb.clear();
        }
        if (fullNameToDb != null) {
            fullNameToDb.clear();
        }
    }

    @Deprecated
    public long loadCluster(DataInputStream dis, long checksum) throws IOException, DdlException {
        int clusterCount = dis.readInt();
        checksum ^= clusterCount;
        Preconditions.checkState(clusterCount <= 1, clusterCount);
        if (clusterCount == 1) {
            // read the old cluster
            Cluster oldCluster = Cluster.read(dis);
            checksum ^= oldCluster.getId();
        }
        return checksum;
    }

    public long saveDb(CountingDataOutputStream dos, long checksum) throws IOException {
        // 2 is for information_schema db & mysql db, which does not need to be persisted.
        // And internal database could not be dropped, so we assert dbCount >= 0
        int dbCount = idToDb.size() - MysqlCompatibleDatabase.COUNT;
        if (dbCount < 0) {
            throw new IOException("Invalid database count");
        }

        checksum ^= dbCount;
        dos.writeInt(dbCount);

        for (Map.Entry<Long, Database> entry : idToDb.entrySet()) {
            Database db = entry.getValue();
            // Don't write internal database meta.
            if (!(db instanceof MysqlCompatibleDatabase)) {
                checksum ^= entry.getKey();
                db.write(dos);
            }
        }
        return checksum;
    }

    public long loadDb(DataInputStream dis, long checksum) throws IOException, DdlException {
        int dbCount = dis.readInt();
        long newChecksum = checksum ^ dbCount;
        for (long i = 0; i < dbCount; ++i) {
            Database db = Database.read(dis);
            newChecksum ^= db.getId();

            Database dbPrev = fullNameToDb.get(db.getFullName());
            if (dbPrev != null) {
                String errMsg;
                if (dbPrev instanceof MysqlCompatibleDatabase || db instanceof MysqlCompatibleDatabase) {
                    errMsg = String.format(
                        "Mysql compatibility problem, previous checkpoint already has a database with full name "
                        + "%s. If its name is mysql, try to add mysqldb_replace_name=\"mysql_comp\" in fe.conf.",
                        db.getFullName());
                } else {
                    errMsg = String.format("Logical error, duplicated database fullname: %s, id: %d %d.",
                                    db.getFullName(), db.getId(), fullNameToDb.get(db.getFullName()).getId());
                }
                throw new IOException(errMsg);
            }
            idToDb.put(db.getId(), db);
            fullNameToDb.put(db.getFullName(), db);
            Env.getCurrentGlobalTransactionMgr().addDatabaseTransactionMgr(db.getId());

            db.analyze();
        }
        // ATTN: this should be done after load Db, and before loadAlterJob
        recreateTabletInvertIndex();
        LOG.info("finished replay databases from image");
        return newChecksum;
    }

    @Override
    public Collection<DatabaseIf<? extends TableIf>> getAllDbs() {
        return new HashSet<>(idToDb.values());
    }

    public void replayAutoIncrementIdUpdateLog(AutoIncrementIdUpdateLog log) throws MetaNotFoundException {
        Database db = getDbOrMetaException(log.getDbId());
        OlapTable olapTable = (OlapTable) db.getTableOrMetaException(log.getTableId(), TableType.OLAP);
        olapTable.getAutoIncrementGenerator().applyChange(log.getColumnId(), log.getBatchEndId());
    }

    @Override
    public boolean enableAutoAnalyze() {
        return true;
    }

    public Map<String, Long> getUsedDataQuota() {
        Map<String, Long> dbToDataSize = new TreeMap<>();
        for (Database db : this.idToDb.values()) {
            dbToDataSize.put(db.getFullName(), db.getUsedDataQuota());
        }
        return dbToDataSize;
    }

    @Override
    public void onClose() {
        Env.getCurrentEnv().getRefreshManager().removeFromRefreshMap(getId());
    }

    public static void checkTableStreamEnabled() throws DdlException {
        if (!Config.enable_table_stream) {
            throw new DdlException("Table Stream is experimental."
                    + " Please set enable_table_stream=true to enable it.");
        }
    }

    public void createTableStream(CreateStreamCommand command) throws DdlException {
        checkTableStreamEnabled();
        CreateStreamInfo createStreamInfo = command.getCreateStreamInfo();
        String dbName = createStreamInfo.getStreamName().getDb();
        String streamName = createStreamInfo.getStreamName().getTbl();
        // check if db exists
        Database db = getDbOrDdlException(dbName);
        // check if table exists in db
        boolean replace = false;
        if (db.getTable(streamName).isPresent()) {
            if (createStreamInfo.isIfNotExists()) {
                LOG.info("create stream[{}] which already exists", streamName);
                return;
            } else if (createStreamInfo.isOrReplace()) {
                replace = true;
                LOG.info("stream[{}] already exists, need to replace it", streamName);
            } else {
                ErrorReport.reportDdlException(ErrorCode.ERR_TABLE_EXISTS_ERROR, streamName);
            }
        }
        if (replace) {
            throw new DdlException("do not support replace currently");
        } else {
            // get base table
            CatalogIf baseCatalog;
            if (Strings.isNullOrEmpty(createStreamInfo.getBaseTableName().getCtl())) {
                baseCatalog = this;
            } else {
                baseCatalog = Env.getCurrentEnv().getCatalogMgr()
                        .getCatalogOrDdlException(createStreamInfo.getBaseTableName().getCtl());
            }
            BaseTableStream newStream;
            List<Long> basePartitionIds;
            int baseSchemaVersion;
            TableIf baseTable = baseCatalog.getDbOrDdlException(createStreamInfo.getBaseTableName().getDb())
                    .getTableOrDdlException(createStreamInfo.getBaseTableName().getTbl());
            // Build the Stream from a stable base-table snapshot. Cloud Offset capture and
            // preparation RPCs run after releasing this lock because they can retry for a long time.
            baseTable.readLock();
            try {
                Map<String, String> properties = createStreamInfo.getProperties();
                // build new stream
                newStream = new TableStreamBuildFactory()
                        .withName(streamName)
                        .withBaseTable(baseTable)
                        .build();
                newStream.setComment(createStreamInfo.getComment());
                try {
                    setTableStreamProperties(newStream, properties);
                } catch (AnalysisException e) {
                    throw new DdlException(e.getMessage(), e);
                }
                // check base table type is supported for stream
                baseTable.checkAsTableStreamBaseTable(newStream.getStreamScanType());
                if (properties != null && !properties.isEmpty()) {
                    // before here, all properties should be checked
                    throw new DdlException("Unknown properties: " + properties);
                }
                newStream.setId((Env.getCurrentEnv().getNextId()));
                OlapTable olapBaseTable = (OlapTable) baseTable;
                basePartitionIds = olapBaseTable.getPartitionIds();
                baseSchemaVersion = olapBaseTable.getBaseSchemaVersion();
            } finally {
                baseTable.readUnlock();
            }

            beforeCreateTableStream(db, newStream, baseTable, basePartitionIds);

            // Publish the Stream in MS only after confirming that the snapshot captured above is
            // still valid. New partitions are allowed and use the lazy UNKNOWN Offset semantics.
            baseTable.readLock();
            try {
                validateTableStreamBaseSnapshot(newStream, baseTable, basePartitionIds, baseSchemaVersion);
                afterCreateTableStream(db, newStream, baseTable);
            } finally {
                baseTable.readUnlock();
            }
            if (!db.createTableWithLock(newStream, false, createStreamInfo.isIfNotExists()).first) {
                throw new DdlException("Failed to create stream[" + streamName + "].");
            }
            LOG.info("successfully create stream[{}]", streamName);
        }
    }

    protected void setTableStreamProperties(BaseTableStream stream, Map<String, String> properties)
            throws AnalysisException {
        stream.setProperties(properties);
    }

    protected void beforeCreateTableStream(Database db, BaseTableStream stream, TableIf baseTable,
            List<Long> basePartitionIds)
            throws DdlException {
        // No external metadata is created for a local Table Stream.
    }

    protected void afterCreateTableStream(Database db, BaseTableStream stream, TableIf baseTable)
            throws DdlException {
        // No external metadata is committed for a local Table Stream.
    }

    protected void validateTableStreamBaseSnapshot(BaseTableStream stream, TableIf baseTable,
            List<Long> basePartitionIds, int baseSchemaVersion) throws DdlException {
        if (stream.getBaseTableInfo().getTableNullable() != baseTable) {
            throw new DdlException("Base table changed while creating Table Stream");
        }
        OlapTable olapBaseTable = (OlapTable) baseTable;
        if (olapBaseTable.getBaseSchemaVersion() != baseSchemaVersion) {
            throw new DdlException("Base table schema changed while creating Table Stream");
        }
        if (!new HashSet<>(olapBaseTable.getPartitionIds()).containsAll(basePartitionIds)) {
            throw new DdlException("Base table partition changed while creating Table Stream");
        }
        baseTable.checkAsTableStreamBaseTable(stream.getStreamScanType());
    }
}
