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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.analysis.AddPartitionFieldClause;
import org.apache.doris.analysis.DropPartitionFieldClause;
import org.apache.doris.analysis.ReplacePartitionFieldClause;
import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.UserException;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalObjectLog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InitCatalogLog;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.metacache.CacheSpec;
import org.apache.doris.datasource.operations.ExternalMetadataOperations;
import org.apache.doris.datasource.property.metastore.AbstractIcebergProperties;
import org.apache.doris.datasource.property.metastore.IcebergRestProperties;
import org.apache.doris.datasource.property.metastore.MetastoreProperties;
import org.apache.doris.datasource.property.storage.StorageProperties;
import org.apache.doris.foundation.security.JdbcDriverUrlSecurity;
import org.apache.doris.transaction.TransactionManagerFactory;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadPoolExecutor;

public abstract class IcebergExternalCatalog extends ExternalCatalog {

    private static final Logger LOG = LogManager.getLogger(IcebergExternalCatalog.class);
    public static final String ICEBERG_CATALOG_TYPE = "iceberg.catalog.type";
    public static final String ICEBERG_REST = "rest";
    public static final String ICEBERG_HMS = "hms";
    public static final String ICEBERG_HADOOP = "hadoop";
    public static final String ICEBERG_GLUE = "glue";
    public static final String ICEBERG_DLF = "dlf";
    public static final String ICEBERG_JDBC = "jdbc";
    public static final String ICEBERG_S3_TABLES = "s3tables";
    public static final String EXTERNAL_CATALOG_NAME = "external_catalog.name";
    public static final String ICEBERG_TABLE_CACHE_ENABLE = "meta.cache.iceberg.table.enable";
    public static final String ICEBERG_TABLE_CACHE_TTL_SECOND = "meta.cache.iceberg.table.ttl-second";
    public static final String ICEBERG_TABLE_CACHE_CAPACITY = "meta.cache.iceberg.table.capacity";
    public static final String ICEBERG_MANIFEST_CACHE_ENABLE = "meta.cache.iceberg.manifest.enable";
    public static final String ICEBERG_MANIFEST_CACHE_TTL_SECOND = "meta.cache.iceberg.manifest.ttl-second";
    public static final String ICEBERG_MANIFEST_CACHE_CAPACITY = "meta.cache.iceberg.manifest.capacity";
    public static final boolean DEFAULT_ICEBERG_MANIFEST_CACHE_ENABLE = false;
    public static final long DEFAULT_ICEBERG_MANIFEST_CACHE_CAPACITY = 1024;
    public static final long DEFAULT_ICEBERG_MANIFEST_CACHE_TTL_SECOND = 48 * 60 * 60;
    protected String icebergCatalogType;
    protected Catalog catalog;
    private IcebergCatalogResourceTracker resourceTracker = new IcebergCatalogResourceTracker();

    private AbstractIcebergProperties msProperties;

    public IcebergExternalCatalog(long catalogId, String name, String comment) {
        super(catalogId, name, InitCatalogLog.Type.ICEBERG, comment);
    }

    @Override
    public synchronized void modifyCatalogProps(Map<String, String> props) {
        // Keep property publication and runtime reset under the same monitor used by
        // beginTableLoad(), so a load context cannot splice old runtime objects with new mapping
        // options while ALTER CATALOG is between those two operations.
        super.modifyCatalogProps(props);
    }

    @Override
    public void gsonPostProcess() throws IOException {
        super.gsonPostProcess();
        resourceTracker = new IcebergCatalogResourceTracker();
    }

    // Create catalog based on catalog type
    protected void initCatalog() {
        try {
            msProperties = (AbstractIcebergProperties) catalogProperty.getMetastoreProperties();
            this.catalog = msProperties.initializeCatalog(getName(), catalogProperty.getOrderedStoragePropertiesList());
            this.icebergCatalogType = msProperties.getIcebergCatalogType();
        } catch (ClassCastException e) {
            // The caller logs this exception chain; raw properties can contain private keys and tokens.
            throw new RuntimeException("Invalid properties for Iceberg catalog", e);
        } catch (Exception e) {
            throw new RuntimeException("Unexpected error while initializing Iceberg catalog: " + e.getMessage(), e);
        }
    }

    @Override
    public void checkProperties() throws DdlException {
        checkProperties(catalogProperty);
    }

    @Override
    public void checkWhenCreating() throws DdlException {
        checkGcsEndpoint(catalogProperty.getProperties());
        super.checkWhenCreating();
    }

    @Override
    public void validatePropertiesBeforeUpdateUnlocked(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) throws DdlException {
        // The endpoint probe can block on the network and must run outside the catalog manager lock.
        checkGcsEndpoint(updatedProperties);
    }

    private static void checkGcsEndpoint(Map<String, String> properties) throws DdlException {
        String value = properties.get("gcs.service.host");
        if (value == null || value.trim().isEmpty()) {
            return;
        }
        SecurityChecker checker = SecurityChecker.getInstance();
        if (!checker.isEnabled()) {
            return;
        }
        try {
            String endpoint = value.trim();
            URI uri = URI.create(endpoint.contains("://") ? endpoint : "https://" + endpoint);
            if (uri.getHost() == null) {
                throw new IllegalArgumentException();
            }
            int defaultPort = "http".equalsIgnoreCase(uri.getScheme()) ? 80 : 443;
            checker.checkEndpointForSsrf(uri.getHost(), uri.getPort() == -1 ? defaultPort : uri.getPort());
        } catch (IllegalArgumentException e) {
            throw new DdlException("Invalid Iceberg gcs.service.host");
        } catch (Exception e) {
            throw new DdlException(e.getMessage(), e);
        }
    }

    @Override
    public boolean validatePropertiesBeforeUpdate(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) throws DdlException {
        Map<String, String> candidateProperties = currentProperties == null
                ? new HashMap<>() : new HashMap<>(currentProperties);
        candidateProperties.putAll(updatedProperties);
        checkProperties(new CatalogProperty(null, candidateProperties));
        return true;
    }

    @Override
    protected void checkProperties(CatalogProperty property) throws DdlException {
        super.checkProperties(property);
        if (ICEBERG_REST.equalsIgnoreCase(property.getOrDefault(ICEBERG_CATALOG_TYPE, ""))) {
            // Validate statements only; replay binding must keep accepting persisted properties.
            String purge = property.getOrDefault(IcebergRestProperties.DROP_WITH_PURGE_ENABLED, null);
            if (purge != null && !"true".equalsIgnoreCase(purge) && !"false".equalsIgnoreCase(purge)) {
                throw new DdlException(IcebergRestProperties.DROP_WITH_PURGE_ENABLED + " must be true or false");
            }
        }
        CacheSpec.checkBooleanProperty(property.getOrDefault(ICEBERG_TABLE_CACHE_ENABLE, null),
                ICEBERG_TABLE_CACHE_ENABLE);
        CacheSpec.checkLongProperty(property.getOrDefault(ICEBERG_TABLE_CACHE_TTL_SECOND, null),
                -1L, ICEBERG_TABLE_CACHE_TTL_SECOND);
        CacheSpec.checkLongProperty(property.getOrDefault(ICEBERG_TABLE_CACHE_CAPACITY, null),
                0L, ICEBERG_TABLE_CACHE_CAPACITY);

        CacheSpec.checkBooleanProperty(property.getOrDefault(ICEBERG_MANIFEST_CACHE_ENABLE, null),
                ICEBERG_MANIFEST_CACHE_ENABLE);
        CacheSpec.checkLongProperty(property.getOrDefault(ICEBERG_MANIFEST_CACHE_TTL_SECOND, null),
                -1L, ICEBERG_MANIFEST_CACHE_TTL_SECOND);
        CacheSpec.checkLongProperty(property.getOrDefault(ICEBERG_MANIFEST_CACHE_CAPACITY, null),
                0L, ICEBERG_MANIFEST_CACHE_CAPACITY);
        // Mandatory, non-configurable security rule for the driver jar the jdbc flavor loads into the
        // FE JVM (shared with the jdbc / paimon-jdbc catalogs; see JdbcDriverUrlSecurity). Read from the
        // raw properties and checked BEFORE the metastore-properties build below: that build also runs
        // on catalog rebuild, which must never validate, and for the jdbc flavor it already attempts to
        // register the driver. Key owned by IcebergJdbcMetaStoreProperties. Only the jdbc flavor loads
        // a jar; on every other flavor the key is dead config that must not fail a catalog.
        if ("jdbc".equalsIgnoreCase(property.getOrDefault(ICEBERG_CATALOG_TYPE, ""))) {
            try {
                JdbcDriverUrlSecurity.check(property.getOrDefault("iceberg.jdbc.driver_url", null));
            } catch (IllegalArgumentException e) {
                throw new DdlException(e.getMessage(), e);
            }
        }
        property.checkMetaStoreAndStorageProperties(AbstractIcebergProperties.class);
    }

    @Override
    public void notifyPropertiesUpdated(Map<String, String> updatedProps) {
        try {
            super.notifyPropertiesUpdated(updatedProps);
        } finally {
            // The committed ALTER already published the properties; retire the engine group even
            // when the generic reset cleanup throws.
            if (updatedProps.keySet().stream()
                    .anyMatch(key -> CacheSpec.isMetaCacheKeyForEngine(key, IcebergExternalMetaCache.ENGINE))) {
                Env.getCurrentEnv().getExtMetaCacheMgr()
                        .removeCatalogByEngine(getId(), IcebergExternalMetaCache.ENGINE);
            }
        }
    }

    @Override
    protected synchronized void initPreExecutionAuthenticator() {
        if (executionAuthenticator == null) {
            executionAuthenticator = msProperties.getExecutionAuthenticator();
        }
    }

    @Override
    protected void initLocalObjectsImpl() {
        initCatalog();
        initPreExecutionAuthenticator();
        threadPoolWithPreAuth = ThreadPoolManager.newDaemonFixedThreadPoolWithPreAuth(
                ICEBERG_CATALOG_EXECUTOR_THREAD_NUM,
                Integer.MAX_VALUE,
                String.format("iceberg_catalog_%s_executor_pool", name),
                true,
                executionAuthenticator);
        IcebergMetadataOps ops = ExternalMetadataOperations.newIcebergMetadataOps(this, catalog);
        transactionManager = TransactionManagerFactory.createIcebergTransactionManager(ops);
        metadataOps = ops;
    }

    /**
     * Returns the underlying {@link Catalog} instance used by this external catalog.
     *
     * <p><strong>Warning:</strong> This method does not handle any authentication logic. If the
     * returned catalog implementation relies on external systems
     * that require authentication — especially in environments where Kerberos is enabled — the caller is
     * fully responsible for ensuring the appropriate authentication has been performed <em>before</em>
     * invoking this method.
     * <p>Failing to authenticate beforehand may result in authorization errors or IO failures.
     *
     * @return the underlying catalog instance
     */
    public Catalog getCatalog() {
        makeSureInitialized();
        return ((IcebergMetadataOps) metadataOps).getCatalog();
    }

    synchronized TableLoadContext beginTableLoad() {
        makeSureInitialized();
        return new TableLoadContext((IcebergMetadataOps) metadataOps, executionAuthenticator, icebergCatalogType,
                catalogProperty.getMetastoreProperties(),
                new HashMap<>(catalogProperty.getStoragePropertiesMap()),
                catalogProperty.getEnableMappingVarbinary(), catalogProperty.getEnableMappingTimestampTz(),
                resourceTracker.beginLoad());
    }

    synchronized IcebergCatalogResourceTracker.LoadGuard beginCatalogOperation(IcebergMetadataOps expectedOps) {
        makeSureInitialized();
        if (metadataOps != expectedOps) {
            throw new IllegalStateException("Iceberg catalog runtime changed before the operation started");
        }
        return resourceTracker.beginOperation();
    }

    ExternalDatabase<? extends ExternalTable> getDbForCatalogOperation(
            IcebergMetadataOps expectedOps, String dbName) {
        synchronized (this) {
            makeSureInitialized();
            if (metadataOps != expectedOps) {
                throw new IllegalStateException("Iceberg catalog runtime changed before database resolution");
            }
        }
        // Database resolution can acquire its cache key. Never hold the catalog monitor across it.
        ExternalDatabase<? extends ExternalTable> database = getDbNullable(dbName);
        synchronized (this) {
            if (metadataOps != expectedOps) {
                throw new IllegalStateException("Iceberg catalog runtime changed during database resolution");
            }
        }
        return database;
    }

    public String getIcebergCatalogType() {
        makeSureInitialized();
        return icebergCatalogType;
    }

    @Override
    public boolean tableExist(SessionContext ctx, String dbName, String tblName) {
        makeSureInitialized();
        return metadataOps.tableExist(dbName, tblName);
    }

    @Override
    protected List<String> listTableNamesFromRemote(SessionContext ctx, String dbName) {
        // On the Doris side, the result of SHOW TABLES for Iceberg external tables includes both tables and views,
        // so the combined set of tables and views is used here.
        List<String> tableNames = metadataOps.listTableNames(dbName);
        List<String> viewNames = metadataOps.listViewNames(dbName);
        tableNames.addAll(viewNames);
        return tableNames;
    }

    @Override
    public synchronized void onClose() {
        ThreadPoolExecutor retiredExecutor = threadPoolWithPreAuth;
        threadPoolWithPreAuth = null;
        super.onClose();
        // Retire the cache group first so cached values release tracker references
        // before we retire the tracker; this keeps the teardown callback
        // (closeCatalog + executor shutdown) outside the cache-removal lock stack.
        ExternalMetaCacheMgr cacheMgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        cacheMgr.removeCatalogByEngine(getId(), IcebergExternalMetaCache.ENGINE);
        Catalog retiredCatalog = catalog;
        catalog = null;
        resourceTracker.retireCurrent(() -> {
            closeCatalog(retiredCatalog);
            if (retiredExecutor != null) {
                ThreadPoolManager.shutdownExecutorService(retiredExecutor);
            }
        });
    }

    @Override
    public synchronized void resetToUninitialized(boolean invalidCache) {
        ExternalMetaCacheMgr cacheMgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        resetCatalogRuntime(cacheMgr, invalidCache);
    }

    private void resetCatalogRuntime(ExternalMetaCacheMgr cacheMgr, boolean invalidCache) {
        cacheMgr.removeCatalogByEngine(getId(), IcebergExternalMetaCache.ENGINE);
        super.resetToUninitialized(invalidCache);
    }

    private void closeCatalog(Catalog retiredCatalog) {
        if (retiredCatalog == null) {
            return;
        }
        try {
            if (retiredCatalog instanceof AutoCloseable) {
                ((AutoCloseable) retiredCatalog).close();
            }
        } catch (Exception e) {
            LOG.warn("Failed to close iceberg catalog: {}", getName(), e);
        }
    }

    final class TableLoadContext implements AutoCloseable {
        private final IcebergMetadataOps ops;
        private final ExecutionAuthenticator authenticator;
        private final String catalogType;
        private final MetastoreProperties metastoreProperties;
        private final Map<StorageProperties.Type, StorageProperties> storageProperties;
        private final boolean enableMappingVarbinary;
        private final boolean enableMappingTimestampTz;
        private final IcebergCatalogResourceTracker.LoadGuard guard;

        private TableLoadContext(IcebergMetadataOps ops, ExecutionAuthenticator authenticator, String catalogType,
                MetastoreProperties metastoreProperties,
                Map<StorageProperties.Type, StorageProperties> storageProperties,
                boolean enableMappingVarbinary, boolean enableMappingTimestampTz,
                IcebergCatalogResourceTracker.LoadGuard guard) {
            this.ops = ops;
            this.authenticator = authenticator;
            this.catalogType = catalogType;
            this.metastoreProperties = metastoreProperties;
            this.storageProperties = storageProperties;
            this.enableMappingVarbinary = enableMappingVarbinary;
            this.enableMappingTimestampTz = enableMappingTimestampTz;
            this.guard = guard;
        }

        IcebergMetadataOps getOps() {
            return ops;
        }

        Table loadTable(String dbName, String tableName) throws Exception {
            return authenticator.execute(() -> ops.loadTableWithinCatalogGeneration(dbName, tableName));
        }

        String getCatalogType() {
            return catalogType;
        }

        ExecutionAuthenticator getAuthenticator() {
            return authenticator;
        }

        MetastoreProperties getMetastoreProperties() {
            return metastoreProperties;
        }

        Map<StorageProperties.Type, StorageProperties> getStorageProperties() {
            return storageProperties;
        }

        boolean isEnableMappingVarbinary() {
            return enableMappingVarbinary;
        }

        boolean isEnableMappingTimestampTz() {
            return enableMappingTimestampTz;
        }

        IcebergCatalogResourceTracker.ResourceLease promote() {
            return guard.promote();
        }

        @Override
        public void close() {
            guard.close();
        }
    }

    @Override
    public boolean viewExists(String dbName, String viewName) {
        return metadataOps.viewExists(dbName, viewName);
    }

    /**
     * Add partition field to Iceberg table for partition evolution
     */
    public void addPartitionField(IcebergExternalTable table, AddPartitionFieldClause clause, long updateTime)
            throws UserException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new UserException("Add partition field operation is not supported for catalog: " + getName());
        }
        ((IcebergMetadataOps) metadataOps).addPartitionField(table, clause, updateTime);
        Env.getCurrentEnv().getEditLog()
                .logRefreshExternalTable(
                        ExternalObjectLog.createForRefreshTable(table.getCatalog().getId(),
                                table.getDbName(), table.getName(), updateTime));
    }

    /**
     * Drop partition field from Iceberg table for partition evolution
     */
    public void dropPartitionField(IcebergExternalTable table, DropPartitionFieldClause clause, long updateTime)
            throws UserException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new UserException("Drop partition field operation is not supported for catalog: " + getName());
        }
        ((IcebergMetadataOps) metadataOps).dropPartitionField(table, clause, updateTime);
        Env.getCurrentEnv().getEditLog()
                .logRefreshExternalTable(
                        ExternalObjectLog.createForRefreshTable(table.getCatalog().getId(),
                                table.getDbName(), table.getName(), updateTime));
    }

    /**
     * Replace partition field in Iceberg table for partition evolution
     */
    public void replacePartitionField(IcebergExternalTable table,
            ReplacePartitionFieldClause clause, long updateTime) throws UserException {
        makeSureInitialized();
        if (metadataOps == null) {
            throw new UserException("Replace partition field operation is not supported for catalog: " + getName());
        }
        ((IcebergMetadataOps) metadataOps).replacePartitionField(table, clause, updateTime);
        Env.getCurrentEnv().getEditLog()
                .logRefreshExternalTable(
                        ExternalObjectLog.createForRefreshTable(table.getCatalog().getId(),
                                table.getDbName(), table.getName(), updateTime));
    }
}
