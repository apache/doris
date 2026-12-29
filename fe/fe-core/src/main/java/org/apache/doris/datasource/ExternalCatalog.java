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

import org.apache.doris.analysis.ColumnPath;
import org.apache.doris.analysis.ColumnPosition;
import org.apache.doris.analysis.TableName;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.MysqlDb;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.cluster.ClusterNamespace;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.UserException;
import org.apache.doris.common.Version;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.connectivity.CatalogConnectivityTestCoordinator;
import org.apache.doris.datasource.doris.RemoteDorisExternalDatabase;
import org.apache.doris.datasource.es.EsExternalDatabase;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalDatabase;
import org.apache.doris.datasource.iceberg.IcebergExternalDatabase;
import org.apache.doris.datasource.infoschema.ExternalInfoSchemaDatabase;
import org.apache.doris.datasource.infoschema.ExternalMysqlDatabase;
import org.apache.doris.datasource.jdbc.JdbcExternalDatabase;
import org.apache.doris.datasource.lakesoul.LakeSoulExternalDatabase;
import org.apache.doris.datasource.lance.LanceExternalDatabase;
import org.apache.doris.datasource.maxcompute.MaxComputeExternalDatabase;
import org.apache.doris.datasource.metacache.ExternalMetaCacheBudgetManager;
import org.apache.doris.datasource.metacache.MetaCache;
import org.apache.doris.datasource.operations.ExternalMetadataOps;
import org.apache.doris.datasource.paimon.PaimonExternalDatabase;
import org.apache.doris.datasource.test.TestExternalCatalog;
import org.apache.doris.datasource.test.TestExternalDatabase;
import org.apache.doris.datasource.trinoconnector.TrinoConnectorExternalDatabase;
import org.apache.doris.fs.remote.dfs.DFSFileSystem;
import org.apache.doris.info.PartitionNamesInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceBranchInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateOrReplaceTagInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DropBranchInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DropTagInfo;
import org.apache.doris.persist.CreateDbInfo;
import org.apache.doris.persist.DropDbInfo;
import org.apache.doris.persist.DropInfo;
import org.apache.doris.persist.TableBranchOrTagInfo;
import org.apache.doris.persist.TruncateTableInfo;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.transaction.TransactionManager;

import com.github.benmanes.caffeine.cache.RemovalCause;
import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * The abstract class for all types of external catalogs.
 */
public abstract class ExternalCatalog
        implements CatalogIf<ExternalDatabase<? extends ExternalTable>>, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(ExternalCatalog.class);

    public static final String ENABLE_AUTO_ANALYZE = "enable.auto.analyze";
    public static final String DORIS_VERSION = "doris.version";
    public static final String DORIS_VERSION_VALUE = Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH;
    public static final String USE_META_CACHE = "use_meta_cache";

    public static final String CREATE_TIME = "create_time";
    public static final boolean DEFAULT_USE_META_CACHE = true;

    public static final String FOUND_CONFLICTING = "Found conflicting";
    @Deprecated
    // use LOWER_CASE_TABLE_NAMES instead
    public static final String ONLY_TEST_LOWER_CASE_TABLE_NAMES = "only_test_lower_case_table_names";
    public static final String LOWER_CASE_TABLE_NAMES = "lower_case_table_names";
    public static final String LOWER_CASE_DATABASE_NAMES = "lower_case_database_names";

    // https://help.aliyun.com/zh/emr/emr-on-ecs/user-guide/use-rootpolicy-to-access-oss-hdfs?spm=a2c4g.11186623.help-menu-search-28066.d_0
    public static final String OOS_ROOT_POLICY = "oss.root_policy";
    public static final String SCHEMA_CACHE_TTL_SECOND = "schema.cache.ttl-second";
    // -1 means cache with no ttl
    public static final int CACHE_NO_TTL = -1;
    // 0 means cache is disabled; >0 means cache with ttl;
    public static final int CACHE_TTL_DISABLE_CACHE = 0;

    // Properties that should not be shown in the `show create catalog` result
    public static final Set<String> HIDDEN_PROPERTIES = Sets.newHashSet(
            CREATE_TIME,
            USE_META_CACHE,
            CatalogProperty.ENABLE_MAPPING_VARBINARY,
            CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ);

    protected static final int ICEBERG_CATALOG_EXECUTOR_THREAD_NUM = Runtime.getRuntime().availableProcessors();

    public static final String TEST_CONNECTION = "test_connection";
    public static final boolean DEFAULT_TEST_CONNECTION = false;

    public static final String INCLUDE_DATABASE_LIST = "include_database_list";
    public static final String EXCLUDE_DATABASE_LIST = "exclude_database_list";
    public static final String LOWER_CASE_META_NAMES = "lower_case_meta_names";
    public static final String META_NAMES_MAPPING = "meta_names_mapping";
    // db1.tbl1,db2.tbl2,...
    public static final String INCLUDE_TABLE_LIST = "include_table_list";

    // Unique id of this catalog, will be assigned after catalog is loaded.
    @SerializedName(value = "id")
    protected long id;
    @SerializedName(value = "name")
    protected String name;
    // TODO: Keep this to compatible with older version meta data. Need to remove after several DORIS versions.
    protected String type;
    @SerializedName(value = "logType")
    protected InitCatalogLog.Type logType;
    // save properties of this catalog, such as hive meta store url.
    @SerializedName(value = "catalogProperty")
    protected CatalogProperty catalogProperty;
    @SerializedName(value = "initialized")
    protected boolean initialized = false;
    private AtomicLong metadataLoadEpoch = new AtomicLong();
    // Catalog-owned so refresh protection survives normal database/table object eviction.
    private transient volatile long tableLookupRefreshGeneration;
    private transient int activeTableLookupRefreshes;

    @SerializedName(value = "lastUpdateTime")
    protected long lastUpdateTime;
    // <db name, table name> to tableAutoAnalyzePolicy
    @SerializedName(value = "taap")
    protected Map<Pair<String, String>, String> tableAutoAnalyzePolicy = Maps.newHashMap();
    @SerializedName(value = "comment")
    private String comment;

    // Save the error info if initialization fails.
    // can be seen in `show catalogs` result.
    // no need to persist this field.
    private String errorMsg = "";

    // db name does not contains "default_cluster"
    protected Map<String, Long> dbNameToId = Maps.newConcurrentMap();
    private boolean objectCreated = false;
    protected ExternalMetadataOps metadataOps;
    protected TransactionManager transactionManager;
    protected MetaCache<ExternalDatabase<? extends ExternalTable>> metaCache;
    private ThreadLocal<Boolean> invalidateEngineCacheOnDatabaseRemoval =
            ThreadLocal.withInitial(() -> true);
    private transient ThreadLocal<Boolean> invalidatingAllMetaCache = ThreadLocal.withInitial(() -> false);
    protected ExecutionAuthenticator executionAuthenticator;
    protected ThreadPoolExecutor threadPoolWithPreAuth;
    // Map lowercase database names to actual remote database names for case-insensitive lookup
    private volatile Map<String, String> lowerCaseToDatabaseName = Maps.newConcurrentMap();

    private volatile Configuration cachedConf = null;
    private byte[] confLock = new byte[0];

    private volatile boolean isInitializing = false;

    public ExternalCatalog() {
    }

    public ExternalCatalog(long catalogId, String name, InitCatalogLog.Type logType, String comment) {
        this.id = catalogId;
        this.name = name;
        this.logType = logType;
        this.comment = Strings.nullToEmpty(comment);
    }

    /**
     * Initializes the PreExecutionAuthenticator instance.
     * This method ensures that the authenticator is created only once in a thread-safe manner.
     * If additional authentication logic is required, it should be extended and implemented in subclasses.
     */
    protected synchronized void initPreExecutionAuthenticator() {
        if (executionAuthenticator == null) {
            executionAuthenticator = new ExecutionAuthenticator(){};
        }
    }

    public Configuration getConfiguration() {
        // build configuration is costly, so we cache it.
        if (cachedConf != null) {
            return cachedConf;
        }
        synchronized (confLock) {
            if (cachedConf != null) {
                return cachedConf;
            }
            cachedConf = buildConf();
            return cachedConf;
        }
    }

    private Configuration buildConf() {
        Configuration conf = DFSFileSystem.getHdfsConf(ifNotSetFallbackToSimpleAuth());
        Map<String, String> catalogProperties = catalogProperty.getHadoopProperties();
        for (Map.Entry<String, String> entry : catalogProperties.entrySet()) {
            conf.set(entry.getKey(), entry.getValue());
        }
        return conf;
    }

    /**
     * Lists all database names in this catalog.
     *
     * @return list of database names in this catalog
     */
    protected List<String> listDatabaseNames() {
        if (metadataOps == null) {
            throw new UnsupportedOperationException("List databases is not supported for catalog: " + getName());
        } else {
            // Allow manual regression to isolate catalog-level metadata enumeration cost during collect.
            if (DebugPointUtil.isEnable("ExternalCatalog.listDatabaseNames.sleep")) {
                long sleepMs = DebugPointUtil.getDebugParamOrDefault(
                        "ExternalCatalog.listDatabaseNames.sleep", "sleepMs", 0L);
                if (sleepMs > 0) {
                    LOG.info("debug point ExternalCatalog.listDatabaseNames.sleep hit for {}, sleep {}ms",
                            getName(), sleepMs);
                    try {
                        Thread.sleep(sleepMs);
                    } catch (InterruptedException ignore) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            return metadataOps.listDatabaseNames();
        }
    }

    public ExternalMetadataOps getMetadataOps() {
        makeSureInitialized();
        return metadataOps;
    }

    // Will be called when creating catalog(so when as replaying)
    // to add some default properties if missing.
    public void setDefaultPropsIfMissing(boolean isReplay) {
        // set default value to true, no matter is replaying or not.
        // After 4.0, all external catalogs will use meta cache by default.
        catalogProperty.addProperty(USE_META_CACHE, String.valueOf(DEFAULT_USE_META_CACHE));
        // New CREATE logs include the marker. Preserve old replayed values so master promotion
        // can migrate them through a replicated ALTER log rather than a process-local rewrite.
        if (!isReplay) {
            catalogProperty.setEnableMappingVarbinary(true);
            catalogProperty.setEnableMappingTimestampTz(true);
        }
    }

    public boolean getEnableMappingVarbinary() {
        return catalogProperty.getEnableMappingVarbinary();
    }

    public boolean getEnableMappingTimestampTz() {
        return catalogProperty.getEnableMappingTimestampTz();
    }

    // we need check auth fallback for kerberos or simple
    public boolean ifNotSetFallbackToSimpleAuth() {
        return catalogProperty.getOrDefault(DFSFileSystem.PROP_ALLOW_FALLBACK_TO_SIMPLE_AUTH, "").isEmpty();
    }

    // Will be called when creating catalog(not replaying).
    // Subclass can override this method to do some check when creating catalog.
    public void checkWhenCreating() throws DdlException {
        boolean testConnection = Boolean.parseBoolean(
                catalogProperty.getOrDefault(TEST_CONNECTION, String.valueOf(DEFAULT_TEST_CONNECTION)));

        if (testConnection) {
            CatalogConnectivityTestCoordinator testCoordinator = new CatalogConnectivityTestCoordinator(
                    name,
                    catalogProperty.getMetastoreProperties(),
                    catalogProperty.getOrderedStoragePropertiesList(),
                    catalogProperty.getStoragePropertiesMap()
            );
            testCoordinator.runTests();
        }
    }

    /**
     * @param dbName
     * @return names of tables in specified database, filtered by include_table_list if configured
     */
    public final List<String> listTableNames(SessionContext ctx, String dbName) {
        makeSureInitialized();
        Map<String, List<String>> includeTableMap = getIncludeTableMap();
        if (includeTableMap.containsKey(dbName) && !includeTableMap.get(dbName).isEmpty()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("get table list from include map. catalog: {}, db: {}, tables: {}",
                        name, dbName, includeTableMap.get(dbName));
            }
            return includeTableMap.get(dbName);
        }
        return listTableNamesFromRemote(ctx, dbName);
    }

    /**
     * Subclasses implement this method to list table names from the remote data source.
     *
     * @param ctx session context
     * @param dbName database name
     * @return names of tables in the specified database from the remote source
     */
    protected abstract List<String> listTableNamesFromRemote(SessionContext ctx, String dbName);

    /**
     * Returns whether the shared table-name cache should be skipped for the current session.
     *
     * Catalogs whose remote list result depends on session credentials should bypass the cache so one user's
     * visible table set is not reused for another user.
     *
     * @param ctx session context for the current request
     * @return true if table names must be fetched from the remote source for this session
     */
    protected boolean shouldBypassTableNameCache(SessionContext ctx) {
        return false;
    }

    /**
     * check if the specified table exist.
     *
     * @param dbName
     * @param tblName
     * @return true if table exists, false otherwise
     */
    public abstract boolean tableExist(SessionContext ctx, String dbName, String tblName);

    /**
     * init some local objects such as:
     * hms client, read properties from hive-site.xml, es client
     */
    protected abstract void initLocalObjectsImpl();

    /**
     * check if the specified table exist in doris.
     * Currently only be used for hms event handler.
     *
     * @param dbName
     * @param tblName
     * @return true if table exists, false otherwise
     */
    public boolean tableExistInLocal(String dbName, String tblName) {
        throw new NotImplementedException("tableExistInLocal not implemented");
    }

    /**
     * Catalog can't be init when creating because the external catalog may depend on third system.
     * So you have to make sure the client of third system is initialized before any method was called.
     */
    public final synchronized void makeSureInitialized() {
        if (LOG.isDebugEnabled()) {
            LOG.debug("start to init catalog {}:{}", name, id);
        }
        if (isInitializing) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("catalog {}:{} is initializing, skip make sure initialized.", name, id, new Exception());
            }
            return;
        }
        try {
            initLocalObjects();
            if (!initialized) {
                buildMetaCache();
                setLastUpdateTime(System.currentTimeMillis());
                initialized = true;
                this.errorMsg = "";
            }
        } catch (Exception e) {
            LOG.warn("failed to init catalog {}:{}", name, id, e);
            this.errorMsg = ExceptionUtils.getRootCauseMessage(e);
            throw new RuntimeException("Failed to init catalog: " + name + ", error: " + this.errorMsg, e);
        } finally {
            isInitializing = false;
        }
    }

    protected final void initLocalObjects() {
        if (!objectCreated) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("start to init local objects of catalog {}:{}", getName(), id, new Exception());
            }
            initLocalObjectsImpl();
            objectCreated = true;
        }
    }

    public boolean isInitialized() {
        return this.initialized;
    }

    private void buildMetaCache() {
        if (metaCache == null) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("buildMetaCache for catalog: {}:{}", this.name, this.id, new Exception());
            }
            metaCache = Env.getCurrentEnv().getExtMetaCacheMgr().legacyMetaCacheFactory().build(
                    name,
                    OptionalLong.of(Config.external_cache_expire_time_seconds_after_access),
                    OptionalLong.of(Config.external_cache_refresh_time_minutes * 60L),
                    Math.max(Config.max_meta_object_cache_num, 1),
                    ignored -> getFilteredDatabaseNames(),
                    this::updateLowerCaseToDatabaseName,
                    (remoteName, localName) -> lowerCaseToDatabaseName.put(foldDatabaseName(remoteName), remoteName),
                    localName -> lowerCaseToDatabaseName.remove(foldDatabaseName(localName)),
                    localDbName -> Optional.ofNullable(
                            buildDbForInit(null, localDbName, Util.genIdByName(name, localDbName), logType,
                                    true)),
                    (key, value, cause) -> handleDatabaseMetaCacheRemoval(value, cause),
                    this::acquireMetadataLoadEpoch,
                    this::isMetadataLoadEpochCurrent);
        }
    }

    public synchronized void beginTableLookupRefresh() {
        activeTableLookupRefreshes++;
        tableLookupRefreshGeneration++;
    }

    public synchronized void endTableLookupRefresh() {
        activeTableLookupRefreshes--;
        tableLookupRefreshGeneration++;
    }

    synchronized OptionalLong observeTableLookupRefreshGeneration() {
        return activeTableLookupRefreshes == 0
                ? OptionalLong.of(tableLookupRefreshGeneration) : OptionalLong.empty();
    }

    long getTableLookupRefreshGeneration() {
        return tableLookupRefreshGeneration;
    }

    protected long acquireMetadataLoadEpoch() {
        synchronized (this) {
            makeSureInitialized();
            return metadataLoadEpoch.get();
        }
    }

    boolean isMetadataLoadEpochCurrent(long epoch) {
        return metadataLoadEpoch.get() == epoch;
    }

    protected final boolean executeIfDatabaseCurrent(
            ExternalDatabase<? extends ExternalTable> database, BooleanSupplier action) {
        return metaCache.executeIfMetaObjCurrent(database.getFullName(), database, action);
    }

    // check if all required properties are set when creating catalog
    public void checkProperties() throws DdlException {
        checkProperties(catalogProperty);
    }

    protected void checkProperties(CatalogProperty property) throws DdlException {
        // check refresh parameter of catalog
        Map<String, String> properties = property.getProperties();
        if (properties.containsKey(CatalogMgr.METADATA_REFRESH_INTERVAL_SEC)) {
            try {
                int metadataRefreshIntervalSec = Integer.parseInt(
                        properties.get(CatalogMgr.METADATA_REFRESH_INTERVAL_SEC));
                if (metadataRefreshIntervalSec < 0) {
                    throw new DdlException("Invalid properties: " + CatalogMgr.METADATA_REFRESH_INTERVAL_SEC);
                }
            } catch (NumberFormatException e) {
                throw new DdlException("Invalid properties: " + CatalogMgr.METADATA_REFRESH_INTERVAL_SEC);
            }
        }

        try {
            Env currentEnv = Env.getCurrentEnv();
            ExternalMetaCacheMgr extMetaCacheMgr = currentEnv == null ? null : currentEnv.getExtMetaCacheMgr();
            if (extMetaCacheMgr == null) {
                // This fallback is only for isolated construction tests before Env is initialized.
                ExternalMetaCacheBudgetManager.fromConfig().validateCatalogMaxWeight(properties);
            } else {
                // Validate what runtime will honor. Newly supplied keys are validated strictly by
                // CatalogMgr for CREATE and ALTER; persisted legacy keys that initialization
                // ignores must not reject an unrelated later ALTER.
                extMetaCacheMgr.validateEffectiveCatalogCacheProperties(this, properties);
            }
        } catch (IllegalArgumentException e) {
            throw new DdlException(e.getMessage());
        }

        // check schema.cache.ttl-second parameter
        String schemaCacheTtlSecond = property.getOrDefault(SCHEMA_CACHE_TTL_SECOND, null);
        if (java.util.Objects.nonNull(schemaCacheTtlSecond) && NumberUtils.toInt(schemaCacheTtlSecond, CACHE_NO_TTL)
                < CACHE_TTL_DISABLE_CACHE) {
            throw new DdlException(
                    "The parameter " + SCHEMA_CACHE_TTL_SECOND + " is wrong, value is " + schemaCacheTtlSecond);
        }
    }

    /**
     * Validate an ALTER candidate without publishing it to this catalog. A true return value
     * declares that the connector performed complete detached validation; false retains the
     * legacy tentative-mutation path for connectors that have not implemented this contract.
     */
    public boolean validatePropertiesBeforeUpdate(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) throws DdlException {
        return false;
    }

    /**
     * Validate an ALTER candidate with checks that may block on the network, such as the SSRF probe of a
     * user-supplied endpoint. {@link CatalogMgr#alterCatalogProps} calls this on a snapshot of the catalog's
     * properties before it takes its write lock, and applies the ALTER only if the properties still equal that
     * snapshot once it holds the lock. Replay never calls it. Checks that do not block belong in
     * {@link #validatePropertiesBeforeUpdate}, which runs under the lock.
     */
    public void validatePropertiesBeforeUpdateUnlocked(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) throws DdlException {
    }

    /**
     * eg:
     * (
     * ""access_controller.class" = "org.apache.doris.mysql.privilege.RangerHiveAccessControllerFactory",
     * "access_controller.properties.prop1" = "xxx",
     * "access_controller.properties.prop2" = "yyy",
     * )
     * <p>
     * isDryRun: if true, it will try to create the custom access controller, but will not add it to the access manager.
     */
    public void initAccessController(boolean isDryRun) {
        Map<String, String> properties = catalogProperty.getProperties();
        // 1. get access controller class name
        String className = properties.getOrDefault(CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, "");
        if (Strings.isNullOrEmpty(className)) {
            // not set access controller, use internal access controller
            return;
        }

        // 2. get access controller properties
        Map<String, String> acProperties = Maps.newHashMap();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey().startsWith(CatalogMgr.ACCESS_CONTROLLER_PROPERTY_PREFIX_PROP)) {
                acProperties.put(
                        StringUtils.removeStart(entry.getKey(), CatalogMgr.ACCESS_CONTROLLER_PROPERTY_PREFIX_PROP),
                        entry.getValue());
            }
        }

        // 3. create access controller
        Env.getCurrentEnv().getAccessManager().createAccessController(name, className, acProperties, isDryRun);
    }

    /**
     * Retrieves a filtered list of database names and their corresponding local database names.
     * The method applies to include and exclude filters based on the database properties, ensuring
     * only the relevant databases are included for further operations.
     * <p>
     * The method also handles conflicts in database names under case-insensitive conditions
     * and throws an exception if such conflicts are detected.
     * <p>
     * Steps:
     * 1. Fetch all database names from the remote source.
     * 2. Apply to include and exclude database filters:
     * - Exclude filters take precedence over include filters.
     * - If a database is in the exclude list, it is ignored.
     * - If a database is not in the include list and the include list is not empty, it is ignored.
     * 3. Map the filtered remote database names to local database names.
     * 4. Handle conflicts when `lower_case_meta_names` is enabled:
     * - Detect cases where multiple remote database names map to the same lower-cased local name.
     * - Throw an exception if conflicts are found.
     *
     * @return A list of pairs where each pair contains the remote database name and local database name.
     * @throws RuntimeException if there are conflicting database names under case-insensitive conditions.
     */
    @NotNull
    private List<Pair<String, String>> getFilteredDatabaseNames() {
        List<String> allDatabases = Lists.newArrayList(listDatabaseNames());
        allDatabases.remove(InfoSchemaDb.DATABASE_NAME);
        allDatabases.add(InfoSchemaDb.DATABASE_NAME);
        allDatabases.remove(MysqlDb.DATABASE_NAME);
        allDatabases.add(MysqlDb.DATABASE_NAME);

        Map<String, Boolean> includeDatabaseMap = getIncludeDatabaseMap();
        Map<String, Boolean> excludeDatabaseMap = getExcludeDatabaseMap();

        List<Pair<String, String>> remoteToLocalPairs = Lists.newArrayList();

        allDatabases = allDatabases.stream()
                .filter(dbName -> isDatabaseAllowedByFilter(
                        dbName, includeDatabaseMap, excludeDatabaseMap, getLowerCaseDatabaseNames() != 0))
                .collect(Collectors.toList());

        for (String remoteDbName : allDatabases) {
            remoteToLocalPairs.add(Pair.of(remoteDbName, localDatabaseNameFromRemote(remoteDbName)));
        }

        // Check for conflicts when lower_case_meta_names = true or lower_case_database_names = 2
        if (Boolean.parseBoolean(getLowerCaseMetaNames()) || getLowerCaseDatabaseNames() == 2) {
            // Map to track lowercase local names and their corresponding remote names
            Map<String, List<String>> lowerCaseToRemoteNames = Maps.newHashMap();

            // Collect lowercased local names and their remote counterparts
            for (Pair<String, String> pair : remoteToLocalPairs) {
                String lowerCaseLocalName = foldDatabaseName(pair.second);
                lowerCaseToRemoteNames.computeIfAbsent(lowerCaseLocalName, k -> Lists.newArrayList()).add(pair.first);
            }

            // Identify conflicts: multiple remote names mapping to the same lowercase local name
            List<String> conflicts = lowerCaseToRemoteNames.values().stream()
                    .filter(remoteNames -> remoteNames.size() > 1) // Conflict: more than one remote name
                    .flatMap(List::stream) // Collect all conflicting remote names
                    .collect(Collectors.toList());

            // Throw exception if conflicts are found
            if (!conflicts.isEmpty()) {
                throw new RuntimeException(String.format(
                        FOUND_CONFLICTING + " database names under case-insensitive conditions. "
                                + "Conflicting remote database names: %s in catalog %s. "
                                + "Please use meta_names_mapping to handle name mapping.",
                        String.join(", ", conflicts), name));
            }
        }

        return remoteToLocalPairs;
    }

    /** Use the same local identity for database discovery and HMS create events. */
    protected final String localDatabaseNameFromRemote(String remoteDbName) {
        String localDbName = fromRemoteDatabaseName(remoteDbName);
        int mode = getLowerCaseDatabaseNames();
        if (mode == 1) {
            return foldDatabaseName(localDbName);
        }
        // Mode 2 preserves remote spelling for display and deterministic database IDs.
        return mode == 2 ? remoteDbName : localDbName;
    }

    private static String foldDatabaseName(String dbName) {
        return dbName.toLowerCase(Locale.ROOT);
    }

    protected boolean isDatabaseAllowedByFilter(String dbName) {
        return isDatabaseAllowedByFilter(dbName, getIncludeDatabaseMap(), getExcludeDatabaseMap(),
                getLowerCaseDatabaseNames() != 0);
    }

    private boolean isDatabaseAllowedByFilter(String dbName, Map<String, Boolean> includeDatabaseMap,
            Map<String, Boolean> excludeDatabaseMap, boolean ignoreCase) {
        if (dbName.equals(InfoSchemaDb.DATABASE_NAME) || dbName.equals(MysqlDb.DATABASE_NAME)) {
            return true;
        }
        // Exclude database map takes precedence over include database map.
        if (!excludeDatabaseMap.isEmpty() && containsDatabaseName(excludeDatabaseMap, dbName, ignoreCase)) {
            return false;
        }
        return includeDatabaseMap.isEmpty() || containsDatabaseName(includeDatabaseMap, dbName, ignoreCase);
    }

    private boolean containsDatabaseName(Map<String, Boolean> databaseMap, String dbName, boolean ignoreCase) {
        if (!ignoreCase) {
            return databaseMap.containsKey(dbName);
        }
        String normalizedDbName = foldDatabaseName(dbName);
        return databaseMap.keySet().stream()
                .anyMatch(configuredName -> foldDatabaseName(configuredName).equals(normalizedDbName));
    }

    private void updateLowerCaseToDatabaseName(List<Pair<String, String>> names) {
        Map<String, String> updated = Maps.newConcurrentMap();
        names.forEach(pair -> updated.put(foldDatabaseName(pair.key()), pair.key()));
        lowerCaseToDatabaseName = updated;
    }

    /**
     * Resets the Catalog state to uninitialized, releases resources held by {@code initLocalObjectsImpl()}
     * <p>
     * This method is typically invoked during operations such as {@code CREATE CATALOG}
     * and {@code MODIFY CATALOG}. It marks the object as uninitialized, clears cached
     * configurations, and ensures that resources allocated during {@link #initLocalObjectsImpl()}
     * are properly released via {@link #onClose()}
     * </p>
     * <p>
     * The {@code onClose()} method is responsible for cleaning up resources that were initialized
     * in {@code initLocalObjectsImpl()}, preventing potential resource leaks.
     * </p>
     *
     * @param invalidCache if {@code true}, the catalog cache will be invalidated
     *                     and reloaded during the refresh process.
     */
    public void resetToUninitialized(boolean invalidCache) {
        beginTableLookupRefresh();
        try {
            MetaCache<ExternalDatabase<? extends ExternalTable>> cacheToInvalidate = null;
            Runnable objectInvalidation = null;
            try {
                synchronized (this) {
                    metadataLoadEpoch.incrementAndGet();
                    this.objectCreated = false;
                    this.initialized = false;
                    synchronized (this.confLock) {
                        this.cachedConf = null;
                    }
                    this.lowerCaseToDatabaseName.clear();
                    cacheToInvalidate = metaCache;
                    if (cacheToInvalidate != null) {
                        cacheToInvalidate.invalidateNames();
                        objectInvalidation = cacheToInvalidate.retireObjects();
                    }
                    onClose();
                }
            } finally {
                if (objectInvalidation != null) {
                    objectInvalidation.run();
                }
            }
            setLastUpdateTime(System.currentTimeMillis());
            if (invalidCache) {
                Env.getCurrentEnv().getExtMetaCacheMgr().invalidateCatalog(id);
            }
        } finally {
            try {
                Env.getCurrentEnv().onCatalogChanged(name);
            } finally {
                endTableLookupRefresh();
            }
        }
    }

    /**
     * Refresh both meta cache and catalog cache.
     *
     * @param invalidCache
     */
    public void onRefreshCache(boolean invalidCache) {
        beginTableLookupRefresh();
        try {
            setLastUpdateTime(System.currentTimeMillis());
            try {
                refreshMetaCacheOnly(invalidCache);
            } finally {
                if (invalidCache) {
                    Env.getCurrentEnv().getExtMetaCacheMgr().invalidateCatalog(id);
                }
            }
        } finally {
            endTableLookupRefresh();
        }
    }

    /**
     * Refresh meta cache only (database level cache), without invalidating catalog level cache.
     */
    private void refreshMetaCacheOnly(boolean invalidCache) {
        Runnable objectInvalidation;
        ExternalMetaCacheMgr cacheMgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        synchronized (this) {
            if (metaCache == null) {
                return;
            }
            // Publish the names/object generation transition together, before allowing another
            // catalog initialization. The old cache removal callbacks can be much slower.
            cacheMgr.invalidateRowCountCache(id);
            metaCache.invalidateNames();
            objectInvalidation = metaCache.retireObjects();
        }
        // A catalog-wide engine invalidation below supersedes every database invalidation.
        // Removal listeners are synchronous, but run them after releasing the catalog monitor.
        invalidateEngineCacheOnDatabaseRemoval.set(!invalidCache);
        invalidatingAllMetaCache.set(true);
        try {
            objectInvalidation.run();
        } finally {
            invalidatingAllMetaCache.remove();
            invalidateEngineCacheOnDatabaseRemoval.remove();
            if (!invalidCache) {
                cacheMgr.invalidateRowCountCache(id);
            }
        }
    }

    public final Optional<SchemaCacheValue> getSchema(SchemaCacheKey key) {
        makeSureInitialized();
        Optional<ExternalDatabase<? extends ExternalTable>> db = getDb(key.getNameMapping().getLocalDbName());
        if (db.isPresent()) {
            Optional<? extends ExternalTable> table = db.get().getTable(key.getNameMapping().getLocalTblName());
            if (table.isPresent()) {
                return table.get().initSchemaAndUpdateTime(key);
            }
        }
        return Optional.empty();
    }

    @Override
    public long getId() {
        return id;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public String getType() {
        return logType.name().toLowerCase(Locale.ROOT);
    }

    @Override
    public String getComment() {
        return comment;
    }

    public void setComment(String comment) {
        this.comment = comment;
    }

    @Override
    public String getErrorMsg() {
        return errorMsg;
    }

    /**
     * Different from 'listDatabases()', this method will return dbnames from cache.
     * while 'listDatabases()' will return dbnames from remote datasource.
     *
     * @return names of database in this catalog.
     */
    @Override
    public List<String> getDbNames() {
        makeSureInitialized();
        return metaCache.listNames();
    }

    @Override
    public List<String> getDbNamesOrEmpty() {
        if (initialized) {
            try {
                return getDbNames();
            } catch (Exception e) {
                LOG.warn("failed to get db names in catalog {}", getName(), e);
                return Lists.newArrayList();
            }
        } else {
            return Lists.newArrayList();
        }
    }

    @Override
    public TableName getTableNameByTableId(Long tableId) {
        throw new UnsupportedOperationException("External catalog does not support getTableNameByTableId() method."
                + ", table id: " + tableId);
    }

    @Nullable
    @Override
    public ExternalDatabase<? extends ExternalTable> getDbNullable(String dbName) {
        if (StringUtils.isEmpty(dbName)) {
            return null;
        }
        try {
            makeSureInitialized();
        } catch (Exception e) {
            LOG.warn("failed to get db {} in catalog {}", dbName, name, e);
            return null;
        }
        String realDbName = ClusterNamespace.getNameFromFullName(dbName);

        // information_schema db name is case-insensitive.
        // So, we first convert it to standard database name.
        if (realDbName.equalsIgnoreCase(InfoSchemaDb.DATABASE_NAME)) {
            realDbName = InfoSchemaDb.DATABASE_NAME;
        } else if (realDbName.equalsIgnoreCase(MysqlDb.DATABASE_NAME)) {
            realDbName = MysqlDb.DATABASE_NAME;
        } else {
            // Apply case-insensitive lookup for non-system databases
            String localDbName = getLocalDatabaseName(realDbName, false);
            if (localDbName != null) {
                realDbName = localDbName;
            }
        }

        // must use full qualified name to generate id.
        // otherwise, if 2 catalogs have the same db name, the id will be the same.
        return metaCache.getMetaObj(realDbName, Util.genIdByName(name, realDbName)).orElse(null);
    }

    @Nullable
    @Override
    public ExternalDatabase<? extends ExternalTable> getDbNullable(long dbId) {
        try {
            makeSureInitialized();
        } catch (Exception e) {
            LOG.warn("failed to get db {} in catalog {}", dbId, name, e);
            return null;
        }

        return metaCache.getMetaObjById(dbId).orElse(null);
    }

    @Override
    public List<Long> getDbIds() {
        makeSureInitialized();
        return getAllDbs().stream().map(DatabaseIf::getId).collect(Collectors.toList());
    }

    @Override
    public Map<String, String> getProperties() {
        return catalogProperty.getProperties();
    }

    @Override
    public void modifyCatalogName(String name) {
        this.name = name;
    }

    @Override
    public void modifyCatalogProps(Map<String, String> props) {
        catalogProperty.modifyCatalogProps(props);
        notifyPropertiesUpdated(props);
    }

    public void tryModifyCatalogProps(Map<String, String> props) {
        catalogProperty.modifyCatalogProps(props);
    }

    public void rollBackCatalogProps(Map<String, String> props) {
        catalogProperty.rollBackCatalogProps(props);
    }

    public long getLastUpdateTime() {
        return lastUpdateTime;
    }

    public void setLastUpdateTime(long lastUpdateTime) {
        this.lastUpdateTime = lastUpdateTime;
    }

    @Override
    public void onClose() {
        removeAccessController();
        if (threadPoolWithPreAuth != null) {
            ThreadPoolManager.shutdownExecutorService(threadPoolWithPreAuth);
        }
        if (null != executionAuthenticator) {
            executionAuthenticator = null;
        }
        if (null != transactionManager) {
            transactionManager = null;
        }
    }

    private void removeAccessController() {
        Env.getCurrentEnv().getAccessManager().removeAccessController(name);
    }

    /**
     * This method will try getting db from cache only,
     * If there is no cache, it will return empty.
     * Different from "getDbNullable()", this method will not visit the remote catalog to get db when it does not exist
     * in cache.
     * This is used for replaying the metadata, to avoid exception when trying to get db from remote catalog.
     *
     * @param dbId
     * @return
     */
    public Optional<ExternalDatabase<? extends ExternalTable>> getDbForReplay(long dbId) {
        if (!isInitialized() || metaCache == null) {
            return Optional.empty();
        }
        return metaCache.getMetaObjById(dbId);
    }

    /**
     * Same as "getDbForReplay(long dbId)", use "tryGetMetaObj" to get db from cache only.
     *
     * @param dbName
     * @return
     */
    public Optional<ExternalDatabase<? extends ExternalTable>> getDbForReplay(String dbName) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("getDbForReplay from metacache, db: {}.{}, catalog id: {}, is catalog init: {}",
                    this.name, dbName, this.id, isInitialized());
        }
        if (!isInitialized() || metaCache == null) {
            return Optional.empty();
        }

        // Apply case-insensitive lookup with isReplay=true (no remote calls)
        String localDbName = getLocalDatabaseName(dbName, true);
        if (localDbName == null) {
            localDbName = dbName;  // Fallback to original name
        }

        return metaCache.tryGetMetaObj(localDbName);
    }

    /** Resolve a replay log's database identity without reloading an evicted database object. */
    public Optional<Pair<String, Long>> getDbIdentityForReplay(String dbName, long dbId) {
        if (!isInitialized() || metaCache == null) {
            return Optional.empty();
        }
        if (dbName != null && !dbName.isEmpty()) {
            String localName = getLocalDatabaseName(dbName, true);
            return localName == null ? Optional.empty()
                    : Optional.of(Pair.of(localName, Util.genIdByName(name, localName)));
        }
        return metaCache.getNameByIdIfPresent(dbId).map(localName -> Pair.of(localName, dbId));
    }

    /** A DROP must not follow a mode-2 mapping that has rebound to a case-only replacement. */
    private Optional<Pair<String, Long>> getDbIdentityForDrop(String dbName) {
        if (!isInitialized() || metaCache == null) {
            return Optional.empty();
        }
        String localName = getLocalDatabaseName(dbName, true);
        if (localName == null) {
            return Optional.empty();
        }
        if (getLowerCaseDatabaseNames() == 2 && !localName.equals(dbName)) {
            long historicalId = Util.genIdByName(name, dbName);
            return metaCache.getNameByIdIfPresent(historicalId)
                    .map(historicalName -> Pair.of(historicalName, historicalId));
        }
        return Optional.of(Pair.of(localName, Util.genIdByName(name, localName)));
    }

    /** Cache-only DROP lookup; normal replay lookups may follow a current case-insensitive alias. */
    public Optional<ExternalDatabase<? extends ExternalTable>> getDbForDropReplay(String dbName) {
        return getDbIdentityForDrop(dbName).flatMap(identity -> metaCache.tryGetMetaObj(identity.first));
    }

    /**
     * Build a database instance.
     * If checkExists is true, it will check if the database exists in the remote system.
     *
     * @param remoteDbName
     * @param dbId
     * @param logType
     * @param checkExists
     * @return
     */
    protected ExternalDatabase<? extends ExternalTable> buildDbForInit(String remoteDbName, String localDbName,
            long dbId, InitCatalogLog.Type logType, boolean checkExists) {
        // Step 1: Map local database name if not already provided
        if (localDbName == null && remoteDbName != null) {
            localDbName = localDatabaseNameFromRemote(remoteDbName);
        }

        // Step 2:
        // When running ut, disable this check to make ut pass.
        // Because in ut, the database is not created in remote system.
        if (checkExists && (!FeConstants.runningUnitTest || this instanceof TestExternalCatalog)) {
            try {
                List<String> dbNames = getDbNames();
                if (!dbNames.contains(localDbName)) {
                    dbNames = getFilteredDatabaseNames().stream()
                            .map(Pair::value)
                            .collect(Collectors.toList());
                    if (!dbNames.contains(localDbName)) {
                        LOG.warn("Database {} does not exist in the remote system. Skipping initialization.",
                                localDbName);
                        return null;
                    }
                }
            } catch (RuntimeException e) {
                // Handle "Found conflicting" exception explicitly
                if (e.getMessage().contains(FOUND_CONFLICTING)) {
                    LOG.error(e.getMessage());
                    throw e; // Rethrow to let the caller handle this critical issue
                } else {
                    // Any errors other than name conflicts, we default to not finding the database
                    LOG.warn("Failed to check db {} exist in remote system, ignore it.", localDbName, e);
                    return null;
                }
            } catch (Exception e) {
                // If connection failed, it will throw exception.
                // ignore it and treat it as not exist.
                LOG.warn("Failed to check db {} exist in remote system, ignore it.", localDbName, e);
                return null;
            }
        }

        // Step 3: Resolve remote database name if using meta cache
        if (remoteDbName == null) {
            if (Boolean.parseBoolean(getLowerCaseMetaNames()) || !Strings.isNullOrEmpty(getMetaNamesMapping())) {
                remoteDbName = metaCache.getRemoteName(localDbName);
                if (remoteDbName == null) {
                    LOG.warn("Could not resolve remote database name for local database: {}", localDbName);
                    return null;
                }
            } else {
                remoteDbName = localDbName;
            }
        }

        // Step 4: Instantiate the appropriate ExternalDatabase based on logType
        if (localDbName.equalsIgnoreCase(InfoSchemaDb.DATABASE_NAME)) {
            return new ExternalInfoSchemaDatabase(this, dbId);
        }
        if (localDbName.equalsIgnoreCase(MysqlDb.DATABASE_NAME)) {
            return new ExternalMysqlDatabase(this, dbId);
        }
        switch (logType) {
            case HMS:
                return new HMSExternalDatabase(this, dbId, localDbName, remoteDbName);
            case ES:
                return new EsExternalDatabase(this, dbId, localDbName, remoteDbName);
            case JDBC:
                return new JdbcExternalDatabase(this, dbId, localDbName, remoteDbName);
            case ICEBERG:
                return new IcebergExternalDatabase(this, dbId, localDbName, remoteDbName);
            case MAX_COMPUTE:
                return new MaxComputeExternalDatabase(this, dbId, localDbName, remoteDbName);
            case LAKESOUL:
                return new LakeSoulExternalDatabase(this, dbId, localDbName, remoteDbName);
            case TEST:
                return new TestExternalDatabase(this, dbId, localDbName, remoteDbName);
            case PAIMON:
                return new PaimonExternalDatabase(this, dbId, localDbName, remoteDbName);
            case TRINO_CONNECTOR:
                return new TrinoConnectorExternalDatabase(this, dbId, localDbName, remoteDbName);
            case REMOTE_DORIS:
                return new RemoteDorisExternalDatabase(this, dbId, localDbName, remoteDbName);
            case LANCE:
                return new LanceExternalDatabase(this, dbId, localDbName, remoteDbName);
            default:
                break;
        }
        return null;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        objectCreated = false;
        metadataLoadEpoch = new AtomicLong();
        tableLookupRefreshGeneration = 0;
        activeTableLookupRefreshes = 0;
        invalidateEngineCacheOnDatabaseRemoval = ThreadLocal.withInitial(() -> true);
        invalidatingAllMetaCache = ThreadLocal.withInitial(() -> false);
        // TODO: This code is to compatible with older version of metadata.
        //  Could only remove after all users upgrate to the new version.
        if (logType == null) {
            if (type == null) {
                logType = InitCatalogLog.Type.UNKNOWN;
            } else {
                try {
                    logType = InitCatalogLog.Type.valueOf(type.toUpperCase(Locale.ROOT));
                } catch (Exception e) {
                    logType = InitCatalogLog.Type.UNKNOWN;
                }
            }
        }
        this.confLock = new byte[0];
        this.initialized = false;
        setDefaultPropsIfMissing(true);
        if (tableAutoAnalyzePolicy == null) {
            tableAutoAnalyzePolicy = Maps.newHashMap();
        }
        if (this.lowerCaseToDatabaseName == null) {
            this.lowerCaseToDatabaseName = Maps.newConcurrentMap();
        }
    }

    public void addDatabaseForTest(ExternalDatabase<? extends ExternalTable> db) {
        buildMetaCache();
        metaCache.addObjForTest(db.getId(), db.getFullName(), db);
    }

    /**
     * Set the initialized status for testing purposes only.
     * This method should only be used in test cases.
     */
    public void setInitializedForTest(boolean initialized) {
        this.initialized = initialized;
        if (this.initialized) {
            buildMetaCache();
        }
    }

    @Override
    public void createDb(String dbName, boolean ifNotExists, Map<String, String> properties) throws DdlException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new DdlException("Create database is not supported for catalog: " + getName());
        }
        try {
            boolean res = metadataOps.createDb(dbName, ifNotExists, properties);
            if (!res) {
                // we should get the db stored in Doris, and use local name in edit log.
                CreateDbInfo info = new CreateDbInfo(getName(), dbName, null);
                Env.getCurrentEnv().getEditLog().logCreateDb(info);
            }
        } catch (Exception e) {
            LOG.warn("Failed to create database {} in catalog {}.", dbName, getName(), e);
            throw e;
        }
    }

    public void replayCreateDb(String dbName) {
        if (metadataOps != null) {
            metadataOps.afterCreateDb(dbName);
        }
    }

    @Override
    public void dropDb(String dbName, boolean ifExists, boolean force) throws DdlException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new DdlException("Drop database is not supported for catalog: " + getName());
        }
        try {
            Optional<String> resolvedDbName = metadataOps.dropDbWithResolvedName(dbName, ifExists, force);
            if (!resolvedDbName.isPresent()) {
                if (!metadataOps.shouldJournalDropDbNoOp()) {
                    // No remote drop happened (for example DROP DATABASE IF EXISTS on a missing
                    // database). Do not journal the no-op unless the connector needs follower FEs
                    // to replay cache reconciliation.
                    LOG.info("skip drop database {}.{} because the database does not exist", getName(), dbName);
                    return;
                }
            }
            String journalDbName = resolvedDbName.orElse(dbName);
            DropDbInfo info = new DropDbInfo(getName(), journalDbName, journalDbName);
            Env.getCurrentEnv().getEditLog().logDropDb(info);
        } catch (Exception e) {
            LOG.warn("Failed to drop database {} in catalog {}", dbName, getName(), e);
            throw e;
        }
    }

    public void replayDropDb(String dbName) {
        if (metadataOps != null) {
            metadataOps.afterDropDb(dbName);
        }
    }

    public void replayDropDb(String dbName, String resolvedDbName) {
        if (resolvedDbName != null) {
            replayDropDb(resolvedDbName);
        } else if (getLowerCaseDatabaseNames() == 2) {
            // An old name-only record cannot distinguish a historical DROP from an alias that
            // targeted a case-only replacement. The dropped name must not remain visible either.
            retireUnresolvedDatabaseGeneration(true);
        } else {
            replayDropDb(dbName);
        }
    }

    @Override
    public boolean createTable(CreateTableInfo createTableInfo) throws UserException {
        PropertyAnalyzer.rejectVariantEscapeDotsInKeysExternal(createTableInfo.getProperties());
        makeSureInitialized();

        if (metadataOps == null) {
            throw new DdlException("Create table is not supported for catalog: " + getName());
        }
        try {
            boolean res = metadataOps.createTable(createTableInfo);
            if (!res) {
                // res == false means the table does not exist before, and we create it.
                // we should get the table stored in Doris, and use local name in edit log.
                org.apache.doris.persist.CreateTableInfo info = new org.apache.doris.persist.CreateTableInfo(
                        getName(),
                        createTableInfo.getDbName(),
                        createTableInfo.getTableName());
                Env.getCurrentEnv().getEditLog().logCreateTable(info);
                LOG.info("finished to create table {}.{}.{}", getName(), createTableInfo.getDbName(),
                        createTableInfo.getTableName());
            }
            return res;
        } catch (Exception e) {
            LOG.warn("Failed to create a table.", e);
            throw e;
        }
    }

    public void replayCreateTable(String dbName, String tblName) {
        if (metadataOps != null) {
            metadataOps.afterCreateTable(dbName, tblName);
        }
    }

    @Override
    public void renameTable(String dbName, String oldTableName, String newTableName) throws DdlException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new DdlException("Rename table is not supported for catalog: " + getName());
        }
        try {
            metadataOps.renameTable(dbName, oldTableName, newTableName);
            Env.getCurrentEnv().getEditLog()
                    .logRefreshExternalTable(
                            ExternalObjectLog.createForRenameTable(getId(), dbName, oldTableName, newTableName));
        } catch (Exception e) {
            LOG.warn("Failed to rename table {} in database {}.", oldTableName, dbName, e);
            throw e;
        }
    }

    @Override
    public void dropTable(String dbName, String tableName, boolean isView, boolean isMtmv, boolean ifExists,
            boolean mustTemporary, boolean force) throws DdlException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new DdlException("Drop table is not supported for catalog: " + getName());
        }
        // 1. get table in doris catalog first.
        ExternalDatabase db = getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Failed to get database: '" + dbName + "' in catalog: " + getName());
        }
        ExternalTable dorisTable = db.getTableNullable(tableName);
        if (dorisTable == null) {
            if (ifExists) {
                return;
            }
            throw new DdlException("Failed to get table: '" + tableName + "' in database: " + dbName);
        }
        // The metadata API receives no kind/lifetime flags and may purge an ordinary table.
        // External catalogs have no temporary tables or MTMVs; reject mismatches before dispatch.
        if (mustTemporary) {
            if (ifExists) {
                return;
            }
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_TABLE, tableName, dbName);
        }
        if (isMtmv) {
            ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, "MTMV",
                    "External catalogs do not support materialized views");
        }
        boolean actualIsView = dorisTable.isView();
        if (isView != actualIsView) {
            // IF EXISTS must not relax the type check for an existing object.
            ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_OBJECT, dbName, tableName, isView ? "VIEW" : "TABLE",
                    "Use DROP " + (actualIsView ? "VIEW" : "TABLE") + " instead");
        }
        try {
            metadataOps.dropTable(dorisTable, ifExists);
            DropInfo info = new DropInfo(getName(), db.getFullName(), dorisTable.getName(), db.getFullName());
            Env.getCurrentEnv().getEditLog().logDropTable(info);
        } catch (Exception e) {
            LOG.warn("Failed to drop a table", e);
            throw e;
        }
    }

    public void replayDropTable(String dbName, String tblName) {
        if (metadataOps != null) {
            metadataOps.afterDropTable(dbName, tblName);
        }
    }

    public void replayDropTable(String dbName, String tblName, String resolvedDbName) {
        if (resolvedDbName != null) {
            replayDropTable(resolvedDbName, tblName);
        } else if (getLowerCaseDatabaseNames() == 2) {
            // Old logs carry only caller spelling, which can identify either side of a case-only
            // database replacement. Never guess which cached database was actually dropped.
            retireUnresolvedDatabaseGeneration();
        } else {
            replayDropTable(dbName, tblName);
        }
    }

    /**
     * Unregisters a database from the catalog.
     * Internally, remove the database meta from cache
     *
     * @param dbName
     */
    public void unregisterDatabase(String dbName) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("unregister database [{}]", dbName);
        }
        if (!isInitialized()) {
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateDb(getId(), dbName);
            return;
        }
        Optional<Pair<String, Long>> identity = getDbIdentityForDrop(dbName);
        if (!identity.isPresent()) {
            // A mode-2 remote-to-local mapping can disappear (for example after a names refresh)
            // while the resident database object survives. The canonical key is then unknown, so
            // treat the scope as unknown: retire every cached database object and flush the engine
            // caches and row counts catalog-wide instead of evicting the wrong local key.
            retireAllDatabaseObjectsWithoutEngineInvalidation();
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateCatalog(getId());
            return;
        }
        unregisterDatabase(identity.get().first, identity.get().second);
    }

    /** A no-op remote DROP may retire matching resident history, but never unrelated databases. */
    public void retireCachedDatabaseForNoOp(String dbName) {
        if (!isInitialized() || metaCache == null) {
            return;
        }
        for (Pair<String, Long> identity : metaCache.getCachedIdentitiesMatching(
                dbName, getLowerCaseDatabaseNames() != 0)) {
            unregisterDatabase(identity.first, identity.second);
        }
    }

    private void unregisterDatabase(String localDbName, long dbId) {
        // A cold database has no removal callback. Fence its deterministic table IDs before
        // removing the name slot, so a same-name replacement cannot use an old completed count.
        Env.getCurrentEnv().getExtMetaCacheMgr().invalidateRowCountCache(getId(), dbId);
        // The explicit routed invalidation below owns this DROP. Suppress the object removal
        // callback's routed work so a warm database does not flush the SDK cache twice.
        invalidateEngineCacheOnDatabaseRemoval.set(false);
        try {
            metaCache.invalidate(localDbName, dbId);
        } finally {
            invalidateEngineCacheOnDatabaseRemoval.remove();
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateDb(getId(), dbId, localDbName);
        }
    }

    boolean shouldInvalidateRowCountOnDatabaseRemoval() {
        return invalidateEngineCacheOnDatabaseRemoval.get() && !invalidatingAllMetaCache.get();
    }

    boolean shouldInvalidateRoutedCacheOnDatabaseRemoval() {
        return invalidateEngineCacheOnDatabaseRemoval.get();
    }

    void handleDatabaseMetaCacheRemoval(Optional<ExternalDatabase<? extends ExternalTable>> value,
            RemovalCause cause) {
        value.ifPresent(database -> {
            if (cause.wasEvicted()) {
                // MetaCache objects are local representatives. Capacity/expiry retirement is not
                // a schema or data change and must not invalidate a query that is loading its DBs.
                database.resetMetaToUninitializedOnEviction(shouldInvalidateRoutedCacheOnDatabaseRemoval());
            } else {
                database.resetMetaToUninitialized(shouldInvalidateRoutedCacheOnDatabaseRemoval(),
                        shouldInvalidateRowCountOnDatabaseRemoval());
            }
        });
    }

    /**
     * Conservatively retire every cached database object of this catalog without triggering
     * per-database engine invalidation. Used when a replayed drop cannot resolve the canonical
     * local name (for example a case-insensitive name mapping disappeared before replay) and the
     * caller invalidates the whole engine cache separately.
     */
    public void retireAllDatabaseObjectsWithoutEngineInvalidation() {
        if (metaCache == null) {
            return;
        }
        // A mode-2 mapping loss can hide an old object while its row count remains reachable.
        // Close that window before swapping the database-object cache generation.
        Env.getCurrentEnv().getExtMetaCacheMgr().invalidateRowCountCache(getId());
        invalidateEngineCacheOnDatabaseRemoval.set(false);
        try {
            metaCache.invalidateObjects();
        } finally {
            invalidateEngineCacheOnDatabaseRemoval.remove();
            // The removal callbacks above suppress every per-database row-count fence, so publish
            // one catalog-wide fence here; otherwise a recreated same-name object can reuse a stale
            // count through its deterministic table id.
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateRowCountCache(getId());
        }
    }

    /**
     * Best-effort cleanup for a drop event whose canonical database object cannot be resolved
     * (for example a mode-2 name mapping was lost). Retires the hidden database-object generation
     * and flushes the catalog-wide engine state so a same-name recreation cannot reuse the old
     * incarnation, engine entries, or row counts.
     */
    public void retireUnresolvedDatabaseGeneration() {
        retireUnresolvedDatabaseGeneration(false);
    }

    private void retireUnresolvedDatabaseGeneration(boolean invalidateNames) {
        try {
            if (invalidateNames && metaCache != null) {
                // A name refresh can expose a new incarnation before the object generation swaps.
                Env.getCurrentEnv().getExtMetaCacheMgr().invalidateRowCountCache(getId());
                metaCache.invalidateNames();
            }
            retireAllDatabaseObjectsWithoutEngineInvalidation();
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateCatalog(getId());
        } catch (Exception e) {
            LOG.warn("Failed to retire unresolved database objects for catalog {}: {}",
                    getName(), e.getMessage(), e);
        }
    }

    /** Retire a cold replay database narrowly when its canonical name survived object eviction. */
    public void invalidateColdDatabaseForReplay(String dbName) {
        try {
            Optional<Pair<String, Long>> identity = getDbIdentityForDrop(dbName);
            if (identity.isPresent()) {
                Env.getCurrentEnv().getExtMetaCacheMgr()
                        .invalidateDb(getId(), identity.get().second, identity.get().first);
            } else {
                retireUnresolvedDatabaseGeneration();
            }
        } catch (Exception e) {
            // The remote DROP is already committed; local cleanup cannot suppress its edit log.
            LOG.warn("Failed to invalidate cold database {} in catalog {}: {}",
                    dbName, getName(), e.getMessage(), e);
        }
    }

    public void registerDatabase(long dbId, String dbName) {
        throw new NotImplementedException("registerDatabase not implemented");
    }

    protected Map<String, Boolean> getIncludeDatabaseMap() {
        return getSpecifiedDatabaseMap(ExternalCatalog.INCLUDE_DATABASE_LIST);
    }

    protected Map<String, Boolean> getExcludeDatabaseMap() {
        return getSpecifiedDatabaseMap(ExternalCatalog.EXCLUDE_DATABASE_LIST);
    }

    protected Map<String, List<String>> getIncludeTableMap() {
        Map<String, List<String>> includeTableMap = Maps.newHashMap();
        String tableList = catalogProperty.getOrDefault(ExternalCatalog.INCLUDE_TABLE_LIST, "");
        if (Strings.isNullOrEmpty(tableList)) {
            return includeTableMap;
        }
        String[] parts = tableList.split(",");
        for (String part : parts) {
            String dbTbl = part.trim();
            String[] splits = dbTbl.split("\\.");
            if (splits.length != 2) {
                LOG.warn("debug invalid include table list: {}, ignore", part);
                continue;
            }
            String db = splits[0];
            String tbl = splits[1];
            List<String> tbls = includeTableMap.get(db);
            if (tbls == null) {
                includeTableMap.put(db, Lists.newArrayList());
                tbls = includeTableMap.get(db);
            }
            tbls.add(tbl);
        }
        return includeTableMap;
    }

    private Map<String, Boolean> getSpecifiedDatabaseMap(String catalogPropertyKey) {
        String specifiedDatabaseList = catalogProperty.getOrDefault(catalogPropertyKey, "");
        Map<String, Boolean> specifiedDatabaseMap = Maps.newHashMap();
        specifiedDatabaseList = specifiedDatabaseList.trim();
        if (specifiedDatabaseList.isEmpty()) {
            return specifiedDatabaseMap;
        }
        String[] databaseList = specifiedDatabaseList.split(",");
        for (String database : databaseList) {
            String dbname = database.trim();
            if (!dbname.isEmpty()) {
                specifiedDatabaseMap.put(dbname, true);
            }
        }
        return specifiedDatabaseMap;
    }

    public String getLowerCaseMetaNames() {
        return catalogProperty.getOrDefault(LOWER_CASE_META_NAMES, "false");
    }

    /**
     * Whether this catalog can resolve databases/tables via a per-user live lookup path that uses
     * {@code equalsIgnoreCase} instead of the shared {@code Locale.ROOT} name cache.
     */
    public boolean usesLiveCaseInsensitiveLookup() {
        return false;
    }

    @Override
    public int getLowerCaseTableNames() {
        return Integer.parseInt(catalogProperty.getOrDefault(LOWER_CASE_TABLE_NAMES,
                catalogProperty.getOrDefault(ONLY_TEST_LOWER_CASE_TABLE_NAMES,
                        String.valueOf(GlobalVariable.lowerCaseTableNames))));
    }

    /**
     * Get the lower_case_database_names configuration value.
     * Returns the mode for database name case handling:
     * - 0: Case-sensitive (default)
     * - 1: Database names are stored as lowercase
     * - 2: Database name comparison is case-insensitive
     */
    @Override
    public int getLowerCaseDatabaseNames() {
        return Integer.parseInt(catalogProperty.getOrDefault(LOWER_CASE_DATABASE_NAMES, "0"));
    }

    public String getMetaNamesMapping() {
        return catalogProperty.getOrDefault(ExternalCatalog.META_NAMES_MAPPING, "");
    }

    /**
     * Get the local database name based on the lower_case_database_names mode.
     * Handles case-insensitive database lookup similar to ExternalDatabase.getLocalTableName().
     */
    @Nullable
    private String getLocalDatabaseName(String dbName, boolean isReplay) {
        String finalName = dbName;
        int mode = getLowerCaseDatabaseNames();

        if (mode == 1) {
            // Mode 1: Store as lowercase
            finalName = foldDatabaseName(dbName);
        } else if (mode == 2) {
            // Mode 2: Case-insensitive comparison
            finalName = lowerCaseToDatabaseName.get(foldDatabaseName(dbName));
            if (finalName == null && !isReplay) {
                try {
                    metaCache.refreshNames();
                    finalName = lowerCaseToDatabaseName.get(foldDatabaseName(dbName));
                } catch (Exception e) {
                    if (Thread.currentThread().isInterrupted()
                            && e instanceof java.util.concurrent.CompletionException
                            && e.getCause() instanceof InterruptedException) {
                        throw new RuntimeException(e);
                    }
                    LOG.warn("Failed to refresh database list for catalog {}", getName(), e);
                }
            }
            if (finalName == null && LOG.isDebugEnabled()) {
                LOG.debug("Failed to get database name from: {}.{}, isReplay={}",
                        getName(), dbName, isReplay);
            }
        }

        return finalName;
    }

    public String bindBrokerName() {
        return catalogProperty.getProperties().get(HMSExternalCatalog.BIND_BROKER_NAME);
    }

    // ATTN: this method only return all cached databases.
    // will not visit remote datasource's metadata
    @Override
    public Collection<DatabaseIf<? extends TableIf>> getAllDbs() {
        makeSureInitialized();
        Set<DatabaseIf<? extends TableIf>> dbs = Sets.newHashSet();
        List<String> dbNames = getDbNames();
        for (String dbName : dbNames) {
            ExternalDatabase<? extends ExternalTable> db = getDbNullable(dbName);
            if (db != null) {
                dbs.add(db);
            }
        }
        return dbs;
    }

    @Override
    public boolean enableAutoAnalyze() {
        // By default, external catalog disables auto analyze, users could set catalog property to enable it:
        // "enable.auto.analyze" = "true"
        Map<String, String> properties = catalogProperty.getProperties();
        boolean ret = false;
        if (properties.containsKey(ENABLE_AUTO_ANALYZE)
                && properties.get(ENABLE_AUTO_ANALYZE).equalsIgnoreCase("true")) {
            ret = true;
        }
        return ret;
    }

    @Override
    public void truncateTable(String dbName, String tableName, PartitionNamesInfo partitionNamesInfo, boolean forceDrop,
                              String rawTruncateSql) throws DdlException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new DdlException("Truncate table is not supported for catalog: " + getName());
        }
        try {
            // delete all table data if null
            List<String> partitions = null;
            if (partitionNamesInfo != null) {
                partitions = partitionNamesInfo.getPartitionNames();
            }
            ExternalTable dorisTable = getDbOrDdlException(dbName).getTableOrDdlException(tableName);
            long updateTime = System.currentTimeMillis();
            metadataOps.truncateTable(dorisTable, partitions, updateTime);
            TruncateTableInfo info = new TruncateTableInfo(getName(), dbName, tableName, partitions, updateTime);
            Env.getCurrentEnv().getEditLog().logTruncateTable(info);
        } catch (Exception e) {
            LOG.warn("Failed to truncate table {}.{} in catalog {}", dbName, tableName, getName(), e);
            throw e;
        }
    }

    public void replayTruncateTable(TruncateTableInfo info) {
        beginTableLookupRefresh();
        try {
            if (metadataOps != null) {
                metadataOps.afterTruncateTable(info.getDb(), info.getTable(), info.getUpdateTime());
            }
        } finally {
            endTableLookupRefresh();
        }
    }

    public void setAutoAnalyzePolicy(String dbName, String tableName, String policy) {
        Pair<String, String> key = Pair.of(dbName, tableName);
        if (policy == null) {
            tableAutoAnalyzePolicy.remove(key);
        } else {
            tableAutoAnalyzePolicy.put(key, policy);
        }
    }

    public ExecutionAuthenticator getExecutionAuthenticator() {
        if (null == executionAuthenticator) {
            throw new RuntimeException("ExecutionAuthenticator is null, please confirm it is initialized.");
        }
        return executionAuthenticator;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ExternalCatalog)) {
            return false;
        }
        ExternalCatalog that = (ExternalCatalog) o;
        return Objects.equal(name, that.name);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(name);
    }

    @Override
    public void notifyPropertiesUpdated(Map<String, String> updatedProps) {
        try {
            CatalogIf.super.notifyPropertiesUpdated(updatedProps);
        } finally {
            // The committed ALTER already published the properties; the property-specific cache-group
            // removal must still run when the reset's own client cleanup throws.
            invalidatePropertySpecificCacheGroups(updatedProps);
        }
    }

    private void invalidatePropertySpecificCacheGroups(Map<String, String> updatedProps) {
        String schemaCacheTtl = updatedProps.getOrDefault(SCHEMA_CACHE_TTL_SECOND, null);
        ExternalMetaCacheMgr extMetaCacheMgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        if (java.util.Objects.nonNull(schemaCacheTtl)
                || updatedProps.containsKey(ExternalMetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY)) {
            extMetaCacheMgr.removeCatalog(id, name);
            return;
        }
        for (String key : updatedProps.keySet()) {
            if (key == null || !key.startsWith("meta.cache.")) {
                continue;
            }
            String remainder = key.substring("meta.cache.".length());
            int separator = remainder.indexOf('.');
            if (separator <= 0) {
                continue;
            }
            String engine = remainder.substring(0, separator);
            try {
                extMetaCacheMgr.removeCatalogByEngine(id, engine);
            } catch (IllegalArgumentException e) {
                // New DDL is validated before it reaches this notification. A persisted key with
                // an unknown or legacy engine namespace (edit-log replay, image load) has no cache
                // group to retire and must not abort the replay; runtime sanitization ignores it.
                LOG.warn("Ignoring external meta cache property '{}' with unknown engine namespace '{}' "
                        + "for catalog {}: {}", key, engine, id, e.getMessage());
            }
        }
    }

    public CatalogProperty getCatalogProperty() {
        return catalogProperty;
    }

    public Map<Pair<String, String>, String> getTableAutoAnalyzePolicy() {
        return tableAutoAnalyzePolicy;
    }

    public TransactionManager getTransactionManager() {
        return transactionManager;
    }

    public ThreadPoolExecutor getThreadPoolWithPreAuth() {
        return threadPoolWithPreAuth;
    }

    /**
     * Check if an external view exists.
     * @param dbName
     * @param viewName
     * @return
     */
    public boolean viewExists(String dbName, String viewName) {
        throw new UnsupportedOperationException("View is not supported.");
    }

    @Override
    public void createOrReplaceBranch(TableIf dorisTable, CreateOrReplaceBranchInfo branchInfo)
            throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("branching operation is not supported for catalog: " + getName());
        }
        try {
            metadataOps.createOrReplaceBranch(externalTable, branchInfo);
            TableBranchOrTagInfo info = new TableBranchOrTagInfo(getName(), externalTable.getDbName(),
                    externalTable.getName());
            Env.getCurrentEnv().getEditLog().logBranchOrTag(info);
        } catch (Exception e) {
            LOG.warn("Failed to create or replace branch for table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void createOrReplaceTag(TableIf dorisTable, CreateOrReplaceTagInfo tagInfo)
            throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Tagging operation is not supported for catalog: " + getName());
        }
        try {
            metadataOps.createOrReplaceTag(externalTable, tagInfo);
            TableBranchOrTagInfo info = new TableBranchOrTagInfo(getName(), externalTable.getDbName(),
                    externalTable.getName());
            Env.getCurrentEnv().getEditLog().logBranchOrTag(info);
        } catch (Exception e) {
            LOG.warn("Failed to create or replace tag for table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void replayOperateOnBranchOrTag(String dbName, String tblName) {
        if (metadataOps != null) {
            metadataOps.afterOperateOnBranchOrTag(dbName, tblName);
        }
    }

    @Override
    public void dropBranch(TableIf dorisTable, DropBranchInfo branchInfo) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("DropBranch operation is not supported for catalog: " + getName());
        }
        try {
            metadataOps.dropBranch(externalTable, branchInfo);
            TableBranchOrTagInfo info = new TableBranchOrTagInfo(getName(), externalTable.getDbName(),
                    externalTable.getName());
            Env.getCurrentEnv().getEditLog().logBranchOrTag(info);
        } catch (Exception e) {
            LOG.warn("Failed to drop branch for table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void dropTag(TableIf dorisTable, DropTagInfo tagInfo) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("DropTag operation is not supported for catalog: " + getName());
        }
        try {
            metadataOps.dropTag(externalTable, tagInfo);
            TableBranchOrTagInfo info = new TableBranchOrTagInfo(getName(), externalTable.getDbName(),
                    externalTable.getName());
            Env.getCurrentEnv().getEditLog().logBranchOrTag(info);
        } catch (Exception e) {
            LOG.warn("Failed to drop tag for table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    /**
     * Resets the name list in meta cache.
     * Usually used after creating database in catalog, so that user can see newly created db immediately.
     */
    public void resetMetaCacheNames() {
        if (metaCache != null) {
            metaCache.resetNames();
        }
    }

    // log the refresh external table operation
    private void logRefreshExternalTable(ExternalTable dorisTable, long updateTime) {
        Env.getCurrentEnv().getEditLog()
                .logRefreshExternalTable(
                        ExternalObjectLog.createForRefreshTable(dorisTable.getCatalog().getId(),
                                dorisTable.getDbName(), dorisTable.getName(), updateTime));
    }

    public void updateTableProperties(TableIf dorisTable, Map<String, String> properties) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Update table properties operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.updateTableProperties(externalTable, properties, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to update properties for table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void addColumn(TableIf dorisTable, Column column, ColumnPosition position) throws UserException {
        addColumn(dorisTable, ColumnPath.of(column.getName()), column, position);
    }

    @Override
    public void addColumn(TableIf dorisTable, ColumnPath columnPath, Column column, ColumnPosition position)
            throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Add column operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.addColumn(externalTable, columnPath, column, position, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to add column {} to table {}.{} in catalog {}",
                    columnPath.getFullPath(), externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void addColumns(TableIf dorisTable, List<Column> columns) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Add columns operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.addColumns(externalTable, columns, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to add columns to table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void dropColumn(TableIf dorisTable, String columnName) throws UserException {
        dropColumn(dorisTable, ColumnPath.of(columnName));
    }

    @Override
    public void dropColumn(TableIf dorisTable, ColumnPath columnPath) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Drop column operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.dropColumn(externalTable, columnPath, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to drop column {} from table {}.{} in catalog {}",
                    columnPath.getFullPath(), externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void renameColumn(TableIf dorisTable, String oldName, String newName) throws UserException {
        renameColumn(dorisTable, ColumnPath.of(oldName), newName);
    }

    @Override
    public void renameColumn(TableIf dorisTable, ColumnPath columnPath, String newName) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Rename column operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.renameColumn(externalTable, columnPath, newName, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to rename column {} to {} in table {}.{} in catalog {}", columnPath.getFullPath(),
                    newName, externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void modifyColumn(TableIf dorisTable, Column column, ColumnPosition columnPosition) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Modify column operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.modifyColumn(externalTable, column, columnPosition, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to modify column {} in table {}.{} in catalog {}",
                    column.getName(), externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void modifyColumn(TableIf dorisTable, ColumnPath columnPath, Column column, ColumnPosition columnPosition)
            throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Modify column operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.modifyColumn(externalTable, columnPath, column, columnPosition, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to modify column {} in table {}.{} in catalog {}",
                    columnPath.getFullPath(), externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void modifyColumnComment(TableIf dorisTable, ColumnPath columnPath, String comment) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Modify column comment operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.modifyColumnComment(externalTable, columnPath, comment, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to modify column comment {} in table {}.{} in catalog {}",
                    columnPath.getFullPath(), externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }

    @Override
    public void reorderColumns(TableIf dorisTable, List<String> newOrder) throws UserException {
        makeSureInitialized();
        Preconditions.checkState(dorisTable instanceof ExternalTable, dorisTable.getName());
        ExternalTable externalTable = (ExternalTable) dorisTable;
        if (metadataOps == null) {
            throw new DdlException("Reorder columns operation is not supported for catalog: " + getName());
        }
        try {
            long updateTime = System.currentTimeMillis();
            metadataOps.reorderColumns(externalTable, newOrder, updateTime);
            logRefreshExternalTable(externalTable, updateTime);
        } catch (Exception e) {
            LOG.warn("Failed to reorder columns in table {}.{} in catalog {}",
                    externalTable.getDbName(), externalTable.getName(), getName(), e);
            throw e;
        }
    }
}
