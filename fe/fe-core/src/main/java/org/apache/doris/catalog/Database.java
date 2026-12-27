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

package org.apache.doris.catalog;

import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.lock.MonitoredReentrantReadWriteLock;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshTrigger;
import org.apache.doris.mtmv.MTMVRelationManager;
import org.apache.doris.persist.CreateTableInfo;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Internal representation of db-related metadata. Owned by Catalog instance.
 * Not thread safe.
 * <p/>
 * The static initialization method loadDb is the only way to construct a Db
 * object.
 * <p/>
 * Tables are stored in a map from the table name to the table object. They may
 * be loaded 'eagerly' at construction or 'lazily' on first reference. Tables
 * are accessed via getTable which may trigger a metadata read in two cases: *
 * if the table has never been loaded * if the table loading failed on the
 * previous attempt
 */
public class Database extends MetaObject implements Writable, DatabaseIf<Table>, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(Database.class);

    private static final String TRANSACTION_QUOTA_SIZE = "transactionQuotaSize";
    private static final ThreadLocal<Boolean> SKIP_REGISTER_NEREIDS_FUNCTIONS = new ThreadLocal<>();

    @SerializedName(value = "id")
    private long id;
    @SerializedName(value = "fullQualifiedName")
    private volatile String fullQualifiedName;

    private MonitoredReentrantReadWriteLock rwLock;

    // table family group map
    private final Map<Long, Table> idToTable;
    private ConcurrentMap<String, Table> nameToTable;
    // table name lower case -> table name
    private final ConcurrentMap<String, String> lowerCaseToTableName;

    // user define function
    @SerializedName(value = "name2Function")
    private ConcurrentMap<String, ImmutableList<Function>> name2Function = Maps.newConcurrentMap();
    // user define encryptKey for current db
    @SerializedName(value = "dbEncryptKey")
    private DatabaseEncryptKey dbEncryptKey;

    @SerializedName(value = "dataQuotaBytes")
    private volatile long dataQuotaBytes;

    @SerializedName(value = "replicaQuotaSize")
    private volatile long replicaQuotaSize;

    // from dbProperties;
    private volatile long transactionQuotaSize;

    private volatile boolean isDropped;

    public enum DbState {
        NORMAL, LINK, MOVE
    }

    @SerializedName(value = "attachDbName")
    private String attachDbName;
    @SerializedName(value = "dbState")
    private DbState dbState;

    @SerializedName(value = "dbProperties")
    private DatabaseProperty dbProperties = new DatabaseProperty();

    // from dbProperties;
    private BinlogConfig binlogConfig = new BinlogConfig();
    // from dbProperties, the changelog default of the tables created in the database
    private ChangelogConfig changelogConfig = new ChangelogConfig();

    // ATTN: This field is only used for compatible with old version
    // Do not use it except for replaying OP_CREATE_DB
    // it will be removed in version 4.0
    @Deprecated
    @SerializedName(value = "cn")
    private String ctlName;

    public Database() {
        this(0, null);
    }

    public Database(long id, String name) {
        this.id = id;
        this.fullQualifiedName = name;
        if (this.fullQualifiedName == null) {
            this.fullQualifiedName = "";
        }
        this.rwLock = new MonitoredReentrantReadWriteLock(true);
        this.idToTable = Maps.newConcurrentMap();
        this.nameToTable = Maps.newConcurrentMap();
        this.lowerCaseToTableName = Maps.newConcurrentMap();
        this.dataQuotaBytes = Config.default_db_data_quota_bytes;
        this.replicaQuotaSize = Config.default_db_replica_quota_size;
        this.transactionQuotaSize = Config.default_db_max_running_txn_num == -1L
                ? Config.max_running_txn_num_per_db
                : Config.default_db_max_running_txn_num;
        this.dbState = DbState.NORMAL;
        this.attachDbName = "";
        this.dbEncryptKey = new DatabaseEncryptKey();
    }

    // DO NOT use it except for replaying OP_CREATE_DB
    public String getCtlName() {
        return ctlName;
    }

    public void markDropped() {
        isDropped = true;
    }

    public void unmarkDropped() {
        isDropped = false;
    }

    /** True while the database is being dropped (before it is removed from the catalog). */
    public boolean isDropped() {
        return isDropped;
    }

    public void readLock() {
        this.rwLock.readLock().lock();
    }

    public void readUnlock() {
        this.rwLock.readLock().unlock();
    }

    public void writeLock() {
        this.rwLock.writeLock().lock();
    }

    public void writeUnlock() {
        this.rwLock.writeLock().unlock();
    }

    public boolean tryWriteLock(long timeout, TimeUnit unit) {
        try {
            if (!this.rwLock.writeLock().tryLock(timeout, unit)) {
                Thread owner = this.rwLock.getOwner();
                if (owner != null) {
                    LOG.info("database[{}] lock is held by: {}", getName(), Util.dumpThread(owner, 10));
                }
                return false;
            }
            return true;
        } catch (InterruptedException e) {
            LOG.warn("failed to try write lock at db[" + id + "]", e);
            return false;
        }
    }

    public boolean isWriteLockHeldByCurrentThread() {
        return this.rwLock.writeLock().isHeldByCurrentThread();
    }

    public boolean writeLockIfExist() {
        if (!isDropped) {
            this.rwLock.writeLock().lock();
            return true;
        }
        return false;
    }

    public <E extends Exception> void writeLockOrException(E e) throws E {
        writeLock();
        if (isDropped) {
            writeUnlock();
            throw e;
        }
    }

    public void writeLockOrDdlException() throws DdlException {
        writeLockOrException(new DdlException("unknown db, dbName=" + fullQualifiedName));
    }

    public long getId() {
        return id;
    }

    public String getFullName() {
        return fullQualifiedName;
    }

    public String getName() {
        String[] strs = fullQualifiedName.split(":");
        return strs.length == 2 ? strs[1] : strs[0];
    }

    public void setNameWithoutLock(String newName) {
        this.fullQualifiedName = newName;
        for (Table table : idToTable.values()) {
            table.setQualifiedDbName(fullQualifiedName);
        }
    }

    public void setNameWithLock(String newName) {
        writeLock();
        try {
            setNameWithoutLock(newName);
        } finally {
            writeUnlock();
        }
    }


    public void setDataQuota(long newQuota) {
        Preconditions.checkArgument(newQuota >= 0L);
        LOG.info("database[{}] set quota from {} to {}", fullQualifiedName, dataQuotaBytes, newQuota);
        this.dataQuotaBytes = newQuota;
    }

    public void setReplicaQuota(long newQuota) {
        Preconditions.checkArgument(newQuota >= 0L);
        LOG.info("database[{}] set replica quota from {} to {}", fullQualifiedName, replicaQuotaSize, newQuota);
        this.replicaQuotaSize = newQuota;
    }

    public DbState getDbState() {
        return dbState;
    }

    public void setTransactionQuotaSize(long newQuota) {
        writeLock();
        try {
            Preconditions.checkArgument(newQuota >= 0L);
            LOG.info("database[{}] try to set transaction quota from {} to {}",
                    fullQualifiedName, transactionQuotaSize, newQuota);
            this.transactionQuotaSize = newQuota;
            this.dbProperties.put(TRANSACTION_QUOTA_SIZE, String.valueOf(transactionQuotaSize));
        } finally {
            writeUnlock();
        }
    }

    public long getDataQuota() {
        return dataQuotaBytes;
    }

    public long getReplicaQuota() {
        return replicaQuotaSize;
    }

    public long getTransactionQuotaSize() {
        return transactionQuotaSize;
    }

    public DatabaseProperty getDbProperties() {
        return dbProperties;
    }

    public void setDbProperties(DatabaseProperty dbProperties) {
        this.dbProperties = dbProperties;
        buildBinlogConfig();
    }

    // Builds the CCR binlog config and the changelog default from dbProperties. The binlog keys the changelog.*
    // properties replaced are dropped. A database they made a changelog default ("binlog.enable" = "true" with
    // "binlog.format" = "ROW") would turn into a CCR database without them, so it does not enable binlog either.
    private void buildBinlogConfig() {
        Map<String, String> properties = dbProperties.getProperties();
        if (PropertyAnalyzer.isLegacyChangelog(properties)) {
            LOG.warn("database {} enables changelog with \"{}\" = \"ROW\", which is no longer supported. Reset \"{}\""
                    + " to false, set \"{}\" = \"true\" on it to enable changelog for its new tables",
                    fullQualifiedName, PropertyAnalyzer.PROPERTIES_LEGACY_BINLOG_FORMAT,
                    PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE);
            properties.put(PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE, "false");
        }
        PropertyAnalyzer.removeLegacyBinlogProperties(properties);
        binlogConfig = dbProperties.getBinlogConfig();
        changelogConfig = dbProperties.getChangelogConfig();
    }

    public long getUsedDataQuota() {
        return getUsedDataSize().first;
    }

    public Pair<Long, Long> getUsedDataSize() {
        long usedDataSize = 0;
        long usedRemoteDataSize = 0;
        List<Table> tables = new ArrayList<>(this.idToTable.values());

        for (Table table : tables) {
            if (!table.isManagedTable()) {
                continue;
            }

            OlapTable olapTable = (OlapTable) table;
            usedDataSize = usedDataSize + olapTable.getDataSize();
            usedRemoteDataSize = usedRemoteDataSize + olapTable.getRemoteDataSize();

        }
        return Pair.of(usedDataSize, usedRemoteDataSize);
    }

    public long getReplicaCount() {
        readLock();
        try {
            long usedReplicaCount = 0;
            for (Table table : this.idToTable.values()) {
                if (!table.isManagedTable()) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) table;
                usedReplicaCount = usedReplicaCount + olapTable.getReplicaCount();
            }
            return usedReplicaCount;
        } finally {
            readUnlock();
        }
    }

    public long getReplicaQuotaLeftWithLock() {
        long leftReplicaQuota = replicaQuotaSize - getReplicaCount();
        return Math.max(leftReplicaQuota, 0L);
    }

    public void checkDataSizeQuota() throws DdlException {
        Pair<Double, String> quotaUnitPair = DebugUtil.getByteUint(dataQuotaBytes);
        String readableQuota = DebugUtil.DECIMAL_FORMAT_SCALE_3.format(quotaUnitPair.first) + " "
                + quotaUnitPair.second;
        long usedDataQuota = getUsedDataQuota();
        long leftDataQuota = Math.max(dataQuotaBytes - usedDataQuota, 0);

        Pair<Double, String> leftQuotaUnitPair = DebugUtil.getByteUint(leftDataQuota);
        String readableLeftQuota = DebugUtil.DECIMAL_FORMAT_SCALE_3.format(leftQuotaUnitPair.first) + " "
                + leftQuotaUnitPair.second;

        LOG.info("database[{}] data quota: left bytes: {} / total: {}",
                fullQualifiedName, readableLeftQuota, readableQuota);

        if (leftDataQuota <= 0L) {
            throw new DdlException("Database[" + fullQualifiedName
                    + "] data size exceeds quota[" + readableQuota + "]");
        }
    }

    public void checkReplicaQuota() throws DdlException {
        long leftReplicaQuota = getReplicaQuotaLeftWithLock();
        LOG.info("database[{}] replica quota: left number: {} / total: {}",
                fullQualifiedName, leftReplicaQuota, replicaQuotaSize);

        if (leftReplicaQuota <= 0L) {
            throw new DdlException("Database[" + fullQualifiedName
                    + "] replica number exceeds quota[" + replicaQuotaSize + "]");
        }
    }

    public void checkQuota() throws DdlException {
        checkDataSizeQuota();
        checkReplicaQuota();
    }

    public boolean isTableExist(String tableName) {
        if (GlobalVariable.isTableNamesCaseInsensitive()) {
            tableName = lowerCaseToTableName.get(tableName.toLowerCase());
            if (tableName == null) {
                return false;
            }
        }
        return nameToTable.containsKey(tableName);
    }

    public Pair<Boolean, Boolean> createTableWithLock(
            Table table, boolean isReplay, boolean setIfNotExist) throws DdlException {
        writeLockOrDdlException();
        try {
            return createTableWithoutLock(table, isReplay, setIfNotExist);
        } finally {
            writeUnlock();
        }
    }

    // return pair <success?, table exist?>
    // caller must hold db lock
    public Pair<Boolean, Boolean> createTableWithoutLock(
            Table table, boolean isReplay, boolean setIfNotExist) throws DdlException {
        boolean result = true;
        // if a table is already exists, then edit log won't be executed
        // some caller of this method may need to know this message
        boolean isTableExist = false;
        table.setQualifiedDbName(fullQualifiedName);
        String tableName = table.getName();
        if (GlobalVariable.isStoredTableNamesLowerCase()) {
            tableName = tableName.toLowerCase();
        }
        if (isTableExist(tableName)) {
            result = setIfNotExist;
            isTableExist = true;
        } else {
            table.writeLock();
            try {
                registerTable(table);
                if (table.isTemporary()) {
                    Env.getCurrentEnv().registerTempTableAndSession(table);
                }
                if (table instanceof MTMV) {
                    Env.getCurrentEnv().getMtmvService().createJob((MTMV) table, isReplay);
                }

                if (table instanceof BaseTableStream) {
                    Env.getCurrentEnv().getTableStreamManager().addTableStream((BaseTableStream) table);
                }
                if (!isReplay) {
                    // Write edit log
                    CreateTableInfo info = new CreateTableInfo(fullQualifiedName, id, table);
                    Env.getCurrentEnv().getEditLog().logCreateTable(info);
                }
            } finally {
                table.writeUnlock();
            }
        }
        return Pair.of(result, isTableExist);
    }

    @Override
    public boolean registerTable(TableIf table) {
        boolean result = true;
        Table olapTable = (Table) table;
        olapTable.setQualifiedDbName(fullQualifiedName);
        String tableName = olapTable.getName();
        if (GlobalVariable.isStoredTableNamesLowerCase()) {
            tableName = tableName.toLowerCase();
        }
        if (isTableExist(tableName)) {
            result = false;
        } else {
            idToTable.put(olapTable.getId(), olapTable);
            nameToTable.put(olapTable.getName(), olapTable);
            lowerCaseToTableName.put(tableName.toLowerCase(), tableName);
            if (olapTable instanceof MTMV) {
                Env.getCurrentEnv().getMtmvService().registerMTMV((MTMV) olapTable, id);
            }
        }
        olapTable.unmarkDropped();
        return result;
    }

    /**
     * Re-indexes a renamed table without removing it from {@code idToTable} or unregistering its
     * MTMV reverse dependencies before the new name is published, so concurrent base-table DDLs
     * cannot miss invalidating an IVM MV across a rename.
     */
    public void renameTable(Table table, String oldTableName, String newTableName) {
        String oldKey = GlobalVariable.isStoredTableNamesLowerCase()
                ? oldTableName.toLowerCase() : oldTableName;
        String newKey = GlobalVariable.isStoredTableNamesLowerCase()
                ? newTableName.toLowerCase() : newTableName;
        table.setQualifiedDbName(fullQualifiedName);
        idToTable.put(table.getId(), table);
        nameToTable.put(table.getName(), table);
        lowerCaseToTableName.put(newKey.toLowerCase(), newKey);
        if (table instanceof MTMV) {
            Env.getCurrentEnv().getMtmvService().registerMTMV((MTMV) table, id);
        }
        if (!oldTableName.equals(table.getName())) {
            nameToTable.remove(oldTableName);
        }
        if (!oldKey.equalsIgnoreCase(newKey)) {
            lowerCaseToTableName.remove(oldKey.toLowerCase());
        }
        if (table instanceof MTMV && !oldTableName.equals(table.getName())) {
            Env.getCurrentEnv().getMtmvService().getRelationManager().removeMTMV(new BaseTableInfo(
                    new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, fullQualifiedName, oldTableName)));
        }
        table.unmarkDropped();
    }

    /**
     * Re-indexes two swapped tables (after their names have been exchanged) without removing either
     * from {@code idToTable} or leaving an unregistered window in {@link MTMVRelationManager}.
     */
    public void swapTables(Table origTable, String oldTblName, Table newTbl, String newTblName) {
        String oldKey = GlobalVariable.isStoredTableNamesLowerCase()
                ? oldTblName.toLowerCase() : oldTblName;
        String newKey = GlobalVariable.isStoredTableNamesLowerCase()
                ? newTblName.toLowerCase() : newTblName;
        newTbl.setQualifiedDbName(fullQualifiedName);
        origTable.setQualifiedDbName(fullQualifiedName);
        idToTable.put(newTbl.getId(), newTbl);
        idToTable.put(origTable.getId(), origTable);
        MTMVRelationManager relationManager = Env.getCurrentEnv().getMtmvService().getRelationManager();
        // Publish new dependency entries before updating nameToTable and pruning stale entries,
        // so a concurrent base-table DDL resolves each surviving MTMV before and after the swap.
        if (newTbl instanceof MTMV) {
            relationManager.addMTMV(((MTMV) newTbl).getRelation(), new BaseTableInfo((MTMV) newTbl, id));
        }
        if (origTable instanceof MTMV) {
            relationManager.addMTMV(((MTMV) origTable).getRelation(), new BaseTableInfo((MTMV) origTable, id));
        }
        nameToTable.put(newTbl.getName(), newTbl);
        nameToTable.put(origTable.getName(), origTable);
        lowerCaseToTableName.put(oldKey.toLowerCase(), oldKey);
        lowerCaseToTableName.put(newKey.toLowerCase(), newKey);
        if (newTbl instanceof MTMV) {
            Env.getCurrentEnv().getMtmvService().registerMTMV((MTMV) newTbl, id);
        } else if (origTable instanceof MTMV) {
            relationManager.removeMTMV(new BaseTableInfo(
                    new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, fullQualifiedName, oldTblName)));
        }
        if (origTable instanceof MTMV) {
            Env.getCurrentEnv().getMtmvService().registerMTMV((MTMV) origTable, id);
        } else if (newTbl instanceof MTMV) {
            relationManager.removeMTMV(new BaseTableInfo(
                    new TableNameInfo(InternalCatalog.INTERNAL_CATALOG_NAME, fullQualifiedName, newTblName)));
        }
        newTbl.unmarkDropped();
        origTable.unmarkDropped();
    }

    @Override
    public void unregisterTable(String tableName) {
        if (GlobalVariable.isStoredTableNamesLowerCase()) {
            tableName = tableName.toLowerCase();
        }
        Table table = getTableNullable(tableName);
        if (table == null) {
            return;
        }
        unregisterTable(table.getId());
    }

    public void unregisterTable(Long tableId) {
        Table table = getTableNullable(tableId);
        if (table != null) {
            this.nameToTable.remove(table.getName());
            this.lowerCaseToTableName.remove(table.getName().toLowerCase());
            this.idToTable.remove(table.getId());
            if (table.isTemporary()) {
                Env.getCurrentEnv().unregisterTempTable(table);
            }
            table.markDropped();
            // will check mtmv if exist by markDrop, so unregisterMTMV() need after markDropped()
            if (table instanceof MTMV) {
                Env.getCurrentEnv().getMtmvService().unregisterMTMV((MTMV) table);
            }
        }
    }

    @Override
    public CatalogIf getCatalog() {
        return Env.getCurrentInternalCatalog();
    }

    public List<Table> getTables() {
        return new ArrayList<>(idToTable.values());
    }

    public Map<Long, Table> getIdToTableRef() {
        return idToTable;
    }

    public List<Long> getTableIds() {
        return new ArrayList<>(idToTable.keySet());
    }

    // tables must get read or write table in fixed order to avoid potential dead lock
    public List<Table> getTablesOnIdOrder() {
        return idToTable.values().stream()
                .sorted(Comparator.comparing(Table::getId))
                .collect(Collectors.toList());
    }

    public List<Table> getViews() {
        List<Table> views = new ArrayList<>();
        for (Table table : idToTable.values()) {
            if (table.getType() == TableType.VIEW) {
                views.add(table);
            }
        }
        return views;
    }

    public List<Table> getViewsOnIdOrder() {
        List<Table> tables = idToTable.values().stream()
                .sorted(Comparator.comparing(Table::getId))
                .collect(Collectors.toList());
        List<Table> views = new ArrayList<>();
        for (Table table : tables) {
            if (table.getType() == TableType.VIEW) {
                views.add(table);
            }
        }
        return views;
    }

    /**
     * this method is used for get existed table list by table id list, if table not exist, just ignore it.
     */
    public List<Table> getTablesOnIdOrderIfExist(List<Long> tableIdList) {
        List<Table> tableList = Lists.newArrayListWithCapacity(tableIdList.size());
        for (Long tableId : tableIdList) {
            Table table = idToTable.get(tableId);
            if (table != null) {
                tableList.add(table);
            }
        }
        if (tableList.size() > 1) {
            return tableList.stream().sorted(Comparator.comparing(Table::getId)).collect(Collectors.toList());
        }
        return tableList;
    }

    public List<Table> getTablesOnIdOrderOrThrowException(List<Long> tableIdList) throws MetaNotFoundException {
        List<Table> tableList = Lists.newArrayListWithCapacity(tableIdList.size());
        for (Long tableId : tableIdList) {
            Table table = idToTable.get(tableId);
            if (table == null) {
                throw new MetaNotFoundException("table not found, tableId=" + tableId);
            }
            tableList.add(table);
        }
        if (tableList.size() > 1) {
            return tableList.stream().sorted(Comparator.comparing(Table::getId)).collect(Collectors.toList());
        }
        return tableList;
    }

    public Set<String> getTableNamesWithLock() {
        readLock();
        try {
            return new HashSet<>(this.nameToTable.keySet());
        } finally {
            readUnlock();
        }
    }

    public Set<String> getTableNames() {
        return new HashSet<>(this.nameToTable.keySet());
    }

    /**
     * This is a thread-safe method when nameToTable is a concurrent hash map
     */
    @Override
    public Table getTableNullable(String tableName) {
        if (GlobalVariable.isStoredTableNamesLowerCase()) {
            tableName = tableName.toLowerCase();
        }
        if (GlobalVariable.isTableNamesCaseInsensitive()) {
            tableName = lowerCaseToTableName.get(tableName.toLowerCase());
            if (tableName == null) {
                return null;
            }
        }

        // return temp table first
        Table table = nameToTable.get(Util.generateTempTableInnerName(tableName));
        if (table == null) {
            table = nameToTable.get(tableName);
        }

        return table;
    }

    /**
     * This is a thread-safe method when idToTable is a concurrent hash map
     */
    @Override
    public Table getTableNullable(long tableId) {
        return idToTable.get(tableId);
    }

    public static Database read(DataInput in) throws IOException {
        return read(in, false);
    }

    public static Database readForRecycleBin(DataInput in) throws IOException {
        return read(in, true);
    }

    private static Database read(DataInput in, boolean skipRegisterNereidsFunctions) throws IOException {
        LOG.info("read db from journal {}", in);
        Boolean previous = SKIP_REGISTER_NEREIDS_FUNCTIONS.get();
        SKIP_REGISTER_NEREIDS_FUNCTIONS.set(skipRegisterNereidsFunctions);
        try {
            Database db = GsonUtils.GSON.fromJson(Text.readString(in), Database.class);
            db.readTables(in);
            return db;
        } finally {
            if (previous == null) {
                SKIP_REGISTER_NEREIDS_FUNCTIONS.remove();
            } else {
                SKIP_REGISTER_NEREIDS_FUNCTIONS.set(previous);
            }
        }
    }

    private void writeTables(DataOutput out) throws IOException {
        out.writeInt(nameToTable.size());
        for (Table table : nameToTable.values()) {
            Text.writeString(out, GsonUtils.GSON.toJson(table));
        }
    }

    private void readTables(DataInput in) throws IOException {
        nameToTable = Maps.newConcurrentMap();
        int numTables = in.readInt();
        for (int i = 0; i < numTables; ++i) {
            Table table = Table.read(in);
            registerTable(table);
        }
    }

    @Override
    public void gsonPostProcess() throws IOException {
        Preconditions.checkState(nameToTable.getClass() == ConcurrentHashMap.class,
                                 "nameToTable should be ConcurrentMap");
        nameToTable.forEach((tn, tb) -> {
            registerTable(tb);
        });

        String txnQuotaStr = dbProperties.getOrDefault(TRANSACTION_QUOTA_SIZE,
                String.valueOf(Config.max_running_txn_num_per_db));
        transactionQuotaSize = Long.parseLong(txnQuotaStr);
        buildBinlogConfig();

        if (!Boolean.TRUE.equals(SKIP_REGISTER_NEREIDS_FUNCTIONS.get())) {
            for (ImmutableList<Function> functions : name2Function.values()) {
                for (Function function : functions) {
                    try {
                        FunctionUtil.translateToNereids(this.getFullName(), function);
                    } catch (Exception e) {
                        LOG.warn("Nereids add function failed", e);
                    }
                }
            }
        }
    }

    @Override
    public String getSignature(int signatureVersion) {
        StringBuilder sb = new StringBuilder(signatureVersion);
        sb.append(fullQualifiedName);
        String md5 = DigestUtils.md5Hex(sb.toString());
        if (LOG.isDebugEnabled()) {
            LOG.debug("get signature of database {}: {}. signature string: {}", fullQualifiedName, md5, sb.toString());
        }
        return md5;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
        writeTables(out);
    }

    public void analyze() {
        for (Table table : nameToTable.values()) {
            table.analyze(getFullName());
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, fullQualifiedName, dataQuotaBytes);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Database)) {
            return false;
        }

        Database other = (Database) obj;

        return id == other.id
                && idToTable.equals(other.idToTable)
                && fullQualifiedName.equals(other.fullQualifiedName)
                && dataQuotaBytes == other.dataQuotaBytes;
    }

    public void setName(String name) {
        this.fullQualifiedName = name;
        for (Table table : nameToTable.values()) {
            table.setQualifiedDbName(name);
        }
    }

    public synchronized void addFunction(Function function, boolean ifNotExists) throws UserException {
        addFunctions(ImmutableList.of(function), ifNotExists, false);
    }

    public synchronized void addTableFunction(Function function, boolean ifNotExists) throws UserException {
        // Doris table functions are registered as two functions: the normal function and its outer variant.
        Function outerFunction = function.clone();
        FunctionName name = outerFunction.getFunctionName();
        name.setFn(name.getFunction() + "_outer");
        List<Function> functionsToAdd = getTableFunctionsToAdd(function, outerFunction, ifNotExists);
        if (functionsToAdd.isEmpty()) {
            return;
        }
        addFunctions(functionsToAdd, false, functionsToAdd.size() > 1);
    }

    private List<Function> getTableFunctionsToAdd(Function function, Function outerFunction, boolean ifNotExists)
            throws UserException {
        Function existingFunction = getExistingFunction(function);
        Function existingOuterFunction = getExistingFunction(outerFunction);
        if (existingFunction == null && existingOuterFunction == null) {
            return ImmutableList.of(function, outerFunction);
        }
        if (!ifNotExists) {
            throw new UserException(getExistingFunctionMessage(existingFunction, existingOuterFunction));
        }
        return ImmutableList.of();
    }

    private String getExistingFunctionMessage(Function existingFunction, Function existingOuterFunction) {
        List<String> existingFunctionNames = Lists.newArrayList();
        if (existingFunction != null) {
            existingFunctionNames.add(existingFunction.functionName());
        }
        if (existingOuterFunction != null) {
            existingFunctionNames.add(existingOuterFunction.functionName());
        }
        return "function already exists: " + String.join(", ", existingFunctionNames);
    }

    private Function getExistingFunction(Function function) {
        try {
            return getFunction(getFunctionSearchDesc(function));
        } catch (AnalysisException e) {
            return null;
        }
    }

    private void addFunctions(List<Function> functions, boolean ifNotExists, boolean logAsBatch) throws UserException {
        List<Function> addedFunctions = Lists.newArrayList();
        try {
            for (Function function : functions) {
                function.checkWritable();
                if (FunctionUtil.addFunctionImpl(function, ifNotExists, false, name2Function)) {
                    addedFunctions.add(function);
                }
            }
            for (Function function : addedFunctions) {
                FunctionUtil.translateToNereidsThrows(this.getFullName(), function);
            }
        } catch (Exception e) {
            for (Function function : addedFunctions) {
                FunctionUtil.dropFromNereids(this.getFullName(), getFunctionSearchDesc(function));
            }
            for (int i = addedFunctions.size() - 1; i >= 0; i--) {
                FunctionUtil.removeFunctionImpl(addedFunctions.get(i), true, name2Function);
            }
            throw e;
        }
        if (logAsBatch) {
            Env.getCurrentEnv().getEditLog().logAddFunctions(addedFunctions);
        } else {
            for (Function function : addedFunctions) {
                Env.getCurrentEnv().getEditLog().logAddFunction(function);
            }
        }
    }

    private FunctionSearchDesc getFunctionSearchDesc(Function function) {
        return new FunctionSearchDesc(function.getFunctionName(), function.getArgs(), function.hasVarArgs());
    }

    public synchronized void replayAddFunction(Function function) {
        try {
            FunctionUtil.addFunctionImpl(function, false, true, name2Function);
            FunctionUtil.translateToNereids(this.getFullName(), function);
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    public synchronized List<Long> dropFunction(FunctionSearchDesc function, boolean ifExists) throws UserException {
        Function udfFunction = null;
        try {
            // here we must first getFunction, as dropFunctionImpl will remove it
            udfFunction = getFunction(function);
        } catch (AnalysisException e) {
            if (!ifExists) {
                throw new UserException(e);
            } else {
                // ignore it, as drop it if exist, so can't sure it must exist
                return ImmutableList.of();
            }
        }

        List<Long> droppedFunctionIds = Lists.newArrayList();
        dropFunctionImpl(function, ifExists);
        droppedFunctionIds.add(udfFunction.getId());
        if (udfFunction != null && udfFunction.isUDTFunction()) {
            // all of the table function in doris will have two function
            // one is the normal, and another is outer, the different of them is deal with
            // empty: whether need to insert NULL result value
            FunctionName name = new FunctionName(function.getName().getDb(),
                    function.getName().getFunction() + "_outer");
            FunctionSearchDesc functionOuter = new FunctionSearchDesc(name, function.getArgTypes(),
                    function.isVariadic());
            Function udfOuterFunction = null;
            try {
                udfOuterFunction = getFunction(functionOuter);
            } catch (AnalysisException e) {
                // Let dropFunctionImpl preserve the existing IF EXISTS and error behavior.
            }
            dropFunctionImpl(functionOuter, ifExists);
            if (udfOuterFunction != null) {
                droppedFunctionIds.add(udfOuterFunction.getId());
            }
        }
        return droppedFunctionIds;
    }

    public synchronized void dropFunctionImpl(FunctionSearchDesc function, boolean ifExists) throws UserException {
        if (FunctionUtil.dropFunctionImpl(function, ifExists, name2Function)) {
            Env.getCurrentEnv().getEditLog().logDropFunction(function);
            FunctionUtil.dropFromNereids(this.getFullName(), function);
            LOG.info("finished to drop function {}", function.getName().getFunction());
        }
    }

    public synchronized void replayDropFunction(FunctionSearchDesc functionSearchDesc) {
        try {
            // Set ifExists to true to avoid throw exception if function is not found.
            // It should not happen but the reason is unknown, so add warn log for debug.
            if (!FunctionUtil.dropFunctionImpl(functionSearchDesc, true, name2Function)) {
                LOG.warn("failed to find function to drop: {} when replay, skip",
                        functionSearchDesc.getName().getFunction());
            }
            FunctionUtil.dropFromNereids(this.getFullName(), functionSearchDesc);
            LOG.info("finished to replay drop function {}", functionSearchDesc.getName().getFunction());
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    public synchronized Function getFunction(FunctionSearchDesc function) throws AnalysisException {
        return FunctionUtil.getFunction(function, name2Function);
    }

    public synchronized List<Function> getFunctions() {
        return FunctionUtil.getFunctions(name2Function);
    }

    public synchronized void addEncryptKey(EncryptKey encryptKey, boolean ifNotExists) throws UserException {
        if (addEncryptKeyImpl(encryptKey, false, ifNotExists)) {
            Env.getCurrentEnv().getEditLog().logAddEncryptKey(encryptKey);
        }
    }

    public synchronized void replayAddEncryptKey(EncryptKey encryptKey) {
        try {
            addEncryptKeyImpl(encryptKey, true, true);
        } catch (UserException e) {
            Preconditions.checkArgument(false);
        }
    }

    private boolean addEncryptKeyImpl(EncryptKey encryptKey, boolean isReplay, boolean ifNotExists)
            throws UserException {
        String keyName = encryptKey.getEncryptKeyName().getKeyName();
        EncryptKey existKey = dbEncryptKey.getName2EncryptKey().get(keyName);
        if (!isReplay) {
            if (existKey != null) {
                if (existKey.isIdentical(encryptKey)) {
                    if (ifNotExists) {
                        return false;
                    }
                    throw new UserException("encryptKey ["
                            + existKey.getEncryptKeyName().toString() + "] already exists");
                }
            }
        }

        dbEncryptKey.getName2EncryptKey().put(keyName, encryptKey);
        return true;
    }

    public synchronized void dropEncryptKey(EncryptKeySearchDesc encryptKeySearchDesc, boolean ifExists)
            throws UserException {
        if (dropEncryptKeyImpl(encryptKeySearchDesc, ifExists)) {
            Env.getCurrentEnv().getEditLog().logDropEncryptKey(encryptKeySearchDesc);
        }
    }

    public synchronized void replayDropEncryptKey(EncryptKeySearchDesc encryptKeySearchDesc) {
        try {
            dropEncryptKeyImpl(encryptKeySearchDesc, true);
        } catch (UserException e) {
            Preconditions.checkArgument(false);
        }
    }

    private boolean dropEncryptKeyImpl(EncryptKeySearchDesc encryptKeySearchDesc, boolean ifExists)
            throws UserException {
        String keyName = encryptKeySearchDesc.getKeyEncryptKeyName().getKeyName();
        EncryptKey existKey = dbEncryptKey.getName2EncryptKey().get(keyName);
        if (existKey == null) {
            if (ifExists) {
                return false;
            }
            throw new UserException("Unknown encryptKey, encryptKey=" + encryptKeySearchDesc.toString());
        }
        boolean isFound = false;
        if (encryptKeySearchDesc.isIdentical(existKey)) {
            isFound = true;
        }
        if (!isFound) {
            if (ifExists) {
                return false;
            }
            throw new UserException("Unknown encryptKey, encryptKey=" + encryptKeySearchDesc.toString());
        }
        dbEncryptKey.getName2EncryptKey().remove(keyName);
        return true;
    }

    public synchronized List<EncryptKey> getEncryptKeys() {
        List<EncryptKey> encryptKeys = Lists.newArrayList();
        for (Map.Entry<String, EncryptKey> entry : dbEncryptKey.getName2EncryptKey().entrySet()) {
            encryptKeys.add(entry.getValue());
        }
        return encryptKeys;
    }

    public synchronized EncryptKey getEncryptKey(String keyName) {
        if (dbEncryptKey.getName2EncryptKey().containsKey(keyName)) {
            return dbEncryptKey.getName2EncryptKey().get(keyName);
        }
        return null;
    }

    public void replayUpdateDbProperties(Map<String, String> properties) {
        dbProperties.updateProperties(properties);
        buildBinlogConfig();
    }

    public boolean updateDbProperties(Map<String, String> properties) throws DdlException {
        BinlogConfig oldBinlogConfig = getBinlogConfig();
        BinlogConfig newBinlogConfig = new BinlogConfig(oldBinlogConfig);
        newBinlogConfig.mergeFromProperties(properties);
        ChangelogConfig newChangelogConfig = new ChangelogConfig(changelogConfig);
        newChangelogConfig.mergeFromProperties(properties);
        if (newChangelogConfig.isEnable()) {
            if (newChangelogConfig.getTtlSeconds() <= 0) {
                throw new DdlException(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS + " must be greater than 0");
            }
            if (newBinlogConfig.isEnableForCCR()) {
                throw new DdlException("Database " + getFullName() + " can not enable both binlog and changelog");
            }
        }

        if (newBinlogConfig.isEnableForCCR() && !oldBinlogConfig.isEnableForCCR()) {
            // check all tables binlog enable is true
            for (Table table : idToTable.values()) {
                if (!table.isManagedTable()) {
                    continue;
                }

                OlapTable olapTable = (OlapTable) table;
                olapTable.readLock();
                try {
                    if (olapTable.hasChangelog()) {
                        throw new DdlException("Can not enable binlog in database " + getFullName()
                                + " because table " + table.getDisplayName() + " enables changelog");
                    }
                    if (!olapTable.getBinlogConfig().isEnableForCCR()) {
                        String errMsg = String
                                .format("binlog is not enable in table[%s] in db [%s]",
                                    table.getDisplayName(), getFullName());
                        throw new DdlException(errMsg);
                    }
                } finally {
                    olapTable.readUnlock();
                }
            }
        }

        checkStorageVault(properties);
        replayUpdateDbProperties(properties);
        return true;
    }

    public BinlogConfig getBinlogConfig() {
        return binlogConfig;
    }

    public ChangelogConfig getChangelogConfig() {
        return changelogConfig;
    }

    /**
     * Get the database binlog config snapshot and the effective table binlog config for creating a table.
     *
     * <p>The first value is the database binlog config snapshot, and the second value is the effective
     * table binlog config after applying table properties.
     */
    public Pair<BinlogConfig, BinlogConfig> getBinlogConfigsForCreateTable(Map<String, String> tableProperties) {
        BinlogConfig dbBinlogConfig;
        readLock();
        try {
            dbBinlogConfig = new BinlogConfig(binlogConfig);
        } finally {
            readUnlock();
        }
        BinlogConfig createTableBinlogConfig = new BinlogConfig(dbBinlogConfig);
        createTableBinlogConfig.mergeFromProperties(tableProperties);
        return Pair.of(dbBinlogConfig, createTableBinlogConfig);
    }

    /**
     * Get the effective table changelog config for creating a table: the database default after applying
     * table properties. A table without changelog can not set the other changelog properties.
     */
    public ChangelogConfig getChangelogConfigForCreateTable(Map<String, String> tableProperties)
            throws AnalysisException {
        Map<String, String> changelogProperties = PropertyAnalyzer.analyzeChangelogConfig(
                new HashMap<>(tableProperties));
        ChangelogConfig createTableChangelogConfig;
        readLock();
        try {
            createTableChangelogConfig = new ChangelogConfig(changelogConfig);
        } finally {
            readUnlock();
        }
        createTableChangelogConfig.mergeFromProperties(changelogProperties);
        if (createTableChangelogConfig.isEnable()) {
            createTableChangelogConfig.applyExplicitTtl(createTableChangelogConfig.getTtlSeconds());
            return createTableChangelogConfig;
        }
        for (String key : Lists.newArrayList(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS,
                PropertyAnalyzer.PROPERTIES_CHANGELOG_NEED_HISTORICAL_VALUE)) {
            if (changelogProperties.containsKey(key)) {
                throw new AnalysisException("Property " + key + " requires \""
                        + PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE + "\" = \"true\"");
            }
        }
        return createTableChangelogConfig;
    }

    public void checkStorageVault(Map<String, String> properties) throws DdlException {
        Env env = Env.getCurrentEnv();
        if (!Config.isCloudMode() || !((CloudEnv) env).getEnableStorageVault()) {
            return;
        }

        Map<String, String> propertiesCheck = new HashMap<>(properties);
        String storageVaultName = PropertyAnalyzer.analyzeStorageVaultName(propertiesCheck);
        if (Strings.isNullOrEmpty(storageVaultName)) {
            return;
        }

        String storageVaultId = env.getStorageVaultMgr().getVaultIdByName(storageVaultName);
        if (Strings.isNullOrEmpty(storageVaultId)) {
            throw new DdlException("Storage vault '" + storageVaultName + "' does not exist. "
                    + "You can use `SHOW STORAGE VAULT` to get all available vaults, "
                    + "or create a new one with `CREATE STORAGE VAULT`.");
        }
    }

    public String toJson() {
        return GsonUtils.GSON.toJson(this);
    }

    @Override
    public String toString() {
        return toJson();
    }

    public int getTableNum() {
        return idToTable.size();
    }

    /**
     * get mtmv num
     *
     * @param trigger
     * @param method
     * @param partitionType
     * @return
     */
    public int getMTMVNum(RefreshTrigger trigger, RefreshMethod method, MTMVPartitionType partitionType) {
        if (trigger == null || method == null || partitionType == null) {
            return 0;
        }
        int res = 0;
        for (Table table : idToTable.values()) {
            if (table instanceof MTMV) {
                MTMV mtmv = (MTMV) table;
                if (mtmv.getRefreshInfo().getRefreshTriggerInfo().getRefreshTrigger().equals(trigger)
                        && mtmv.getRefreshInfo().getRefreshMethod().equals(method) && mtmv.getMvPartitionInfo()
                        .getPartitionType().equals(partitionType)) {
                    res++;
                }
            }
        }
        return res;
    }
}
