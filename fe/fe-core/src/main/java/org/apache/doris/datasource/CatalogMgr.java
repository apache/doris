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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.cluster.ClusterNamespace;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.CaseSensibility;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.PatternMatcher;
import org.apache.doris.common.PatternMatcherWrapper;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.lock.MonitoredReentrantReadWriteLock;
import org.apache.doris.common.util.PrintableMap;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalDatabase;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.hive.HiveExternalMetaCache;
import org.apache.doris.datasource.jdbc.JdbcExternalCatalog;
import org.apache.doris.datasource.lance.LanceExternalCatalog;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.Lock;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * CatalogMgr will load all catalogs at FE startup,
 * and save them in map with name.
 * Note: Catalog in sql syntax will be treated as catalog interface in code level.
 * TODO: Change the package name into catalog.
 */
public class CatalogMgr implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(CatalogMgr.class);

    public static final String ACCESS_CONTROLLER_CLASS_PROP = "access_controller.class";
    public static final String ACCESS_CONTROLLER_PROPERTY_PREFIX_PROP = "access_controller.properties.";
    public static final String METADATA_REFRESH_INTERVAL_SEC = "metadata_refresh_interval_sec";
    public static final String CATALOG_TYPE_PROP = "type";

    /**
     * The Lance catalog properties whose change moves the persisted target identity
     * (provider, stable locator, or namespace mapping) out from under an index
     * statement that captured that identity. Credentials stay unguarded and may be
     * rotated freely: an access key, secret key or session token authenticates to the
     * same target. Storage-routing properties are part of the identity instead, because
     * the target is identified by a URI and a different endpoint or region can land that
     * same URI on a different storage service. The routing entries are the canonical
     * endpoint/region spellings of every S3-compatible property family the Lance storage
     * chain consumes: an s3 dataset reads whichever S3-compatible configuration the
     * catalog carries (LanceS3StorageProvider prefers a concrete family over the generic
     * s3 keys), while an oss dataset reads the oss keys only. Other properties are not
     * target-changing and stay unguarded. Keys match case-insensitively because the
     * catalog property chain performs no key normalization.
     */
    private static final Set<String> LANCE_TARGET_IDENTITY_KEYS = ImmutableSet.of(
            "lance.catalog.type", "warehouse",
            "lance.namespace.parent", "lance.namespace.delimiter", "lance.namespace.root_database",
            "s3.endpoint", "s3.region", "oss.endpoint", "oss.region",
            "cos.endpoint", "cos.region", "obs.endpoint", "obs.region",
            "minio.endpoint", "minio.region", "gs.endpoint",
            "ozone.endpoint", "ozone.region");

    private final MonitoredReentrantReadWriteLock lock = new MonitoredReentrantReadWriteLock(true);

    @SerializedName(value = "idToCatalog")
    private ConcurrentMap<Long, CatalogIf<? extends DatabaseIf<? extends TableIf>>> idToCatalog
            = Maps.newConcurrentMap();
    // this map will be regenerated from idToCatalog, so not need to persist.
    private Map<String, CatalogIf> nameToCatalog = Maps.newConcurrentMap();

    // Use a separate instance to facilitate access.
    // internalDataSource still exists in idToCatalog and nameToCatalog
    private InternalCatalog internalCatalog;

    public CatalogMgr() {
        initInternalCatalog();
    }

    public static CatalogMgr read(DataInput in) throws IOException {
        String json = Text.readString(in);
        if (LOG.isDebugEnabled()) {
            LOG.debug("debug: read json: {}", json);
        }
        return GsonUtils.GSON.fromJson(json, CatalogMgr.class);
    }

    private void initInternalCatalog() {
        internalCatalog = EnvFactory.getInstance().createInternalCatalog();
        addCatalog(internalCatalog);
    }

    private void addCatalog(CatalogIf catalog) {
        nameToCatalog.put(catalog.getName(), catalog);
        idToCatalog.put(catalog.getId(), catalog);
        String catalogName = catalog.getName();
        if (!catalogName.equals(InternalCatalog.INTERNAL_CATALOG_NAME)) {
            ((ExternalCatalog) catalog).resetToUninitialized(false);
        }
    }

    @FunctionalInterface
    private interface CatalogMutationAction<E extends Exception> {
        void run(CatalogIf catalog) throws E;
    }

    private <E extends Exception> void withCatalogForMutation(Supplier<CatalogIf> lookup,
            CatalogMutationAction<E> action, Runnable afterMutation) throws E {
        while (true) {
            CatalogIf snapshot = lookup.get();
            if (snapshot == null) {
                writeLock();
                try {
                    if (lookup.get() != null) {
                        continue;
                    }
                    action.run(null);
                    afterMutation.run();
                    return;
                } finally {
                    writeUnlock();
                }
            }
            boolean managerLocked = false;
            boolean lifecycleContended = false;
            Lock lifecycleLock = snapshot instanceof ExternalCatalog
                    ? Env.getCurrentEnv().getExtMetaCacheMgr().getCatalogLifecycleLock(snapshot.getId()) : null;
            try {
                try {
                    // Remote initialization holds this monitor; never wait for it under the manager lock.
                    synchronized (snapshot) {
                        // HMS takes stripe -> monitor, while other catalogs still take monitor -> stripe.
                        // Only nonblocking attempts are safe here; join a contended queue after releasing both.
                        if (lifecycleLock != null && !lifecycleLock.tryLock()) {
                            lifecycleContended = true;
                        } else {
                            try {
                                managerLocked = lock.writeLock().tryLock();
                                if (managerLocked) {
                                    if (lookup.get() != snapshot) {
                                        continue;
                                    }
                                    action.run(snapshot);
                                }
                            } finally {
                                if (lifecycleLock != null) {
                                    lifecycleLock.unlock();
                                }
                            }
                        }
                    }
                } finally {
                    if (managerLocked) {
                        // Preserve journal order and publication-on-close-failure without pinning initialization.
                        afterMutation.run();
                    }
                }
                if (managerLocked) {
                    return;
                }
            } finally {
                if (managerLocked) {
                    writeUnlock();
                }
            }
            if (lifecycleContended) {
                lifecycleLock.lock();
                lifecycleLock.unlock();
            } else {
                writeLock();
                writeUnlock();
            }
        }
    }

    private static final class CatalogPropertyUpdate {
        private CatalogLog appliedLog;
    }

    private void journalCatalogPropertyUpdate(CatalogPropertyUpdate update) {
        if (update.appliedLog != null) {
            Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_ALTER_CATALOG_PROPS, update.appliedLog);
        }
    }

    private RemovedCatalog removeCatalog(long catalogId) {
        CatalogIf catalog = idToCatalog.get(catalogId);
        if (catalog == null) {
            return null;
        }
        String catalogName = catalog.getName();
        Env.getCurrentEnv().getRefreshManager().removeFromRefreshMap(catalogId);
        // Remove both lock-free mappings first: a row-count load admitted after the fence below
        // could otherwise still resolve this catalog through them and alias a same-name
        // replacement, because RowCountKey equality uses only tableId. Fence last, while this
        // write lock still excludes a same-name CREATE.
        idToCatalog.remove(catalogId);
        nameToCatalog.remove(catalogName);
        Env.getCurrentEnv().getExtMetaCacheMgr().invalidateRowCountCache(catalogId);
        return new RemovedCatalog(catalog, catalogName);
    }

    private void cleanupRemovedCatalog(RemovedCatalog removedCatalog) {
        cleanupRemovedCatalog(removedCatalog, true);
    }

    private void cleanupRemovedCatalog(RemovedCatalog removedCatalog, boolean permanentRemoval) {
        if (removedCatalog == null) {
            return;
        }
        CatalogIf catalog = removedCatalog.catalog;
        catalog.onClose();
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null) {
            ctx.removeLastDBOfCatalog(removedCatalog.catalogName);
        }
        if (permanentRemoval) {
            Env.getCurrentEnv().getExtMetaCacheMgr().removeCatalogPermanently(removedCatalog.catalogId);
        } else {
            // A rename re-adds the same catalog id afterwards: engine side state such as the
            // Hive statement-scoped generation counters must survive, or a statement planned
            // across the rename could reuse stale file tasks under a restarted generation.
            Env.getCurrentEnv().getExtMetaCacheMgr().removeCatalog(removedCatalog.catalogId);
        }
        Env.getCurrentEnv().getQueryStats().clear(removedCatalog.catalogId);
        Env.getCurrentEnv().onCatalogChanged(removedCatalog.catalogName);
        LOG.info("Removed catalog with id {}, name {}", removedCatalog.catalogId, removedCatalog.catalogName);
    }

    private static final class RemovedCatalog {
        private final CatalogIf catalog;
        private final String catalogName;
        private final long catalogId;

        private RemovedCatalog(CatalogIf catalog, String catalogName) {
            this.catalog = catalog;
            this.catalogName = catalogName;
            this.catalogId = catalog.getId();
        }
    }

    public InternalCatalog getInternalCatalog() {
        return internalCatalog;
    }

    public CatalogIf getCatalog(String name) {
        return nameToCatalog.get(name);
    }

    public CatalogIf<? extends DatabaseIf<? extends TableIf>> getCatalog(long id) {
        return idToCatalog.get(id);
    }

    public CatalogIf getCatalogOrAnalysisException(long id) throws AnalysisException {
        return getCatalogOrException(id,
                catalog -> new AnalysisException(ErrorCode.ERR_UNKNOWN_CATALOG.formatErrorMsg(catalog),
                        ErrorCode.ERR_UNKNOWN_CATALOG));
    }

    public <E extends Exception> CatalogIf<? extends DatabaseIf<? extends TableIf>>
            getCatalogOrException(long id, Function<Long, E> e) throws E {
        CatalogIf catalog = idToCatalog.get(id);
        if (catalog == null) {
            throw e.apply(id);
        }
        return catalog;
    }

    public <E extends Exception> CatalogIf getCatalogOrException(String name, Function<String, E> e) throws E {
        CatalogIf catalog = nameToCatalog.get(name);
        if (catalog == null) {
            throw e.apply(name);
        }
        return catalog;
    }

    public CatalogIf getCatalogOrDdlException(String name) throws DdlException {
        return getCatalogOrException(name,
                catalog -> new DdlException(ErrorCode.ERR_UNKNOWN_CATALOG.formatErrorMsg(catalog),
                        ErrorCode.ERR_UNKNOWN_CATALOG));
    }

    public CatalogIf getCatalogOrAnalysisException(String name) throws AnalysisException {
        return getCatalogOrException(name,
                catalog -> new AnalysisException(ErrorCode.ERR_UNKNOWN_CATALOG.formatErrorMsg(catalog),
                        ErrorCode.ERR_UNKNOWN_CATALOG));
    }

    public List<Long> getCatalogIds() {
        return Lists.newArrayList(idToCatalog.keySet());
    }

    /**
     * Get db allow return null
     **/
    public DatabaseIf getDbNullable(long dbId) {
        DatabaseIf db = internalCatalog.getDbNullable(dbId);
        if (db != null) {
            return db;
        }
        for (CatalogIf catalog : nameToCatalog.values()) {
            if (catalog == internalCatalog) {
                continue;
            }
            db = catalog.getDbNullable(dbId);
            if (db != null) {
                return db;
            }
        }
        return null;
    }

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        lock.writeLock().unlock();
    }

    private void readLock() {
        lock.readLock().lock();
    }

    private void readUnlock() {
        lock.readLock().unlock();
    }

    private void createCatalogImpl(CatalogIf catalog, String catalogName,
            boolean ifNotExists) throws UserException {
        writeLock();
        try {
            if (nameToCatalog.containsKey(catalog.getName())) {
                if (ifNotExists) {
                    LOG.warn("Catalog {} is already exist.", catalogName);
                    return;
                }
                throw new DdlException("Catalog had already exist with name: " + catalogName);
            }
            createCatalogInternal(catalog, false);
            Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_CREATE_CATALOG, catalog.constructEditLog());
        } finally {
            writeUnlock();
        }
    }

    /**
     * Create and hold the catalog instance and write the meta log.
     */
    public void createCatalog(CreateCatalogCommand cmd) throws UserException {
        long id = Env.getCurrentEnv().getNextId();
        CatalogIf catalog = CatalogFactory.createFromCommand(id, cmd);
        createCatalogImpl(catalog, cmd.getCatalogName(), cmd.isSetIfNotExists());
    }

    /**
     * Remove the catalog instance by name and write the meta log.
     */
    public void dropCatalog(String catalogName, boolean ifExists) throws UserException {
        RemovedCatalog removedCatalog = null;
        writeLock();
        try {
            if (ifExists && !nameToCatalog.containsKey(catalogName)) {
                LOG.warn("Non catalog {} is found.", catalogName);
                return;
            }
            // Raw CatalogIf: the parameterized CatalogIf<DatabaseIf<TableIf>> can never be
            // a LanceExternalCatalog at compile time, which would reject the instanceof below.
            CatalogIf catalog = nameToCatalog.get(catalogName);
            if (catalog == null) {
                throw new DdlException("No catalog found with name: " + catalogName);
            }
            CatalogLog log = new CatalogLog();
            log.setCatalogId(catalog.getId());
            removedCatalog = removeCatalog(log.getCatalogId());
            Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_DROP_CATALOG, log);
        } finally {
            writeUnlock();
            cleanupRemovedCatalog(removedCatalog);
        }
        if (removedCatalog == null) {
            return;
        }
        LOG.info("finished to drop catalog {}:{}", removedCatalog.catalogName, removedCatalog.catalogId);
    }

    /**
     * Modify the catalog name into a new one and write the meta log.
     */
    public void alterCatalogName(String catalogName, String newCatalogName) throws UserException {
        RemovedCatalog removedCatalog = null;
        String lastDb = null;
        writeLock();
        try {
            CatalogIf catalog = nameToCatalog.get(catalogName);
            if (catalog == null) {
                throw new DdlException("No catalog found with name: " + catalogName);
            }
            if (nameToCatalog.get(newCatalogName) != null) {
                throw new DdlException("Catalog with name " + newCatalogName + " already exist");
            }
            CatalogLog log = new CatalogLog();
            log.setCatalogId(catalog.getId());
            log.setNewCatalogName(newCatalogName);
            ConnectContext ctx = ConnectContext.get();
            if (ctx != null) {
                lastDb = ctx.getLastDBOfCatalog(catalogName);
            }
            removedCatalog = removeCatalog(log.getCatalogId());
        } finally {
            writeUnlock();
        }
        cleanupRemovedCatalog(removedCatalog, false);
        if (removedCatalog == null) {
            throw new IllegalStateException("No catalog found with name: " + catalogName);
        }

        writeLock();
        try {
            DdlException ddlException = null;
            CatalogIf catalog = removedCatalog.catalog;
            if (nameToCatalog.get(newCatalogName) != null) {
                addCatalog(catalog);
                ddlException = new DdlException("Catalog with name " + newCatalogName + " already exist");
            } else {
                catalog.modifyCatalogName(newCatalogName);
                addCatalog(catalog);

                CatalogLog log = new CatalogLog();
                log.setCatalogId(catalog.getId());
                log.setNewCatalogName(newCatalogName);
                Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_ALTER_CATALOG_NAME, log);
            }

            ConnectContext ctx = ConnectContext.get();
            if (ctx != null) {
                if (lastDb != null) {
                    if (ddlException == null) {
                        ctx.addLastDBOfCatalog(newCatalogName, lastDb);
                    } else {
                        ctx.addLastDBOfCatalog(catalogName, lastDb);
                    }
                }
            }
            if (ddlException != null) {
                throw ddlException;
            }
        } finally {
            writeUnlock();
        }
    }

    /**
     * Modify the catalog comment to a new one and write the meta log.
     */
    public void alterCatalogComment(String catalogName, String comment) throws UserException {
        writeLock();
        try {
            CatalogIf catalog = nameToCatalog.get(catalogName);
            if (catalog == null) {
                throw new DdlException("No catalog found with name: " + catalogName);
            }
            CatalogLog log = new CatalogLog();
            log.setCatalogId(catalog.getId());
            log.setComment(comment);
            replayAlterCatalogComment(log);
            Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_ALTER_CATALOG_COMMENT, log);
        } finally {
            writeUnlock();
        }
    }

    /**
     * Modify the catalog property and write the meta log.
     */
    public void alterCatalogProps(String catalogName, Map<String, String> newProperties) throws UserException {
        while (true) {
            CatalogIf catalog;
            Map<String, String> oldProperties;
            readLock();
            try {
                catalog = nameToCatalog.get(catalogName);
                if (catalog == null) {
                    throw new DdlException("No catalog found with name: " + catalogName);
                }
                oldProperties = Maps.newHashMap(catalog.getProperties());
                if (newProperties.containsKey("type") && !catalog.getType()
                        .equalsIgnoreCase(newProperties.get("type"))) {
                    throw new DdlException("Can't modify the type of catalog property with name: " + catalogName);
                }
            } finally {
                readUnlock();
            }
            Map<String, String> preparedProperties = newProperties;
            if (catalog instanceof JdbcExternalCatalog) {
                preparedProperties = JdbcExternalCatalog.prepareAlterUrlProperties(oldProperties, newProperties);
            }
            if (catalog instanceof ExternalCatalog) {
                // Checks that may block on the network (the SSRF endpoint probe) must not hold the global catalog
                // write lock: run them on the snapshot, and apply below only if no other DDL changed it meanwhile.
                ((ExternalCatalog) catalog).validatePropertiesBeforeUpdateUnlocked(oldProperties, preparedProperties);
            }
            Map<String, String> validatedUpdates = preparedProperties;
            CatalogPropertyUpdate update = new CatalogPropertyUpdate();
            this.<DdlException>withCatalogForMutation(() -> {
                // A replacement requires fresh validation, not a wait for its unrelated initialization.
                return nameToCatalog.get(catalogName) == catalog ? catalog : null;
            }, current -> {
                if (current != catalog || !oldProperties.equals(current.getProperties())) {
                    return;
                }
                alterCatalogPropsLocked(catalog, validatedUpdates, oldProperties, update);
            }, () -> journalCatalogPropertyUpdate(update));
            if (update.appliedLog != null) {
                return;
            }
        }
    }

    /**
     * Applies one ALTER CATALOG ... SET PROPERTIES. The caller holds both locks and has already
     * run {@link ExternalCatalog#validatePropertiesBeforeUpdateUnlocked} on these same old properties.
     */
    private void alterCatalogPropsLocked(CatalogIf catalog, Map<String, String> newProperties,
            Map<String, String> oldProperties, CatalogPropertyUpdate update) throws DdlException {
        CatalogLog log = new CatalogLog();
        log.setCatalogId(catalog.getId());
        Map<String, String> loggedProperties = Maps.newHashMap(newProperties);
        if (catalog instanceof ExternalCatalog
                && loggedProperties.containsKey(CatalogProperty.ENABLE_MAPPING_VARBINARY)) {
            // Older FEs replay this map verbatim, so normalize the durable record, not just
            // the live CatalogProperty. Do not mutate the caller's possibly immutable map.
            loggedProperties.put(CatalogProperty.ENABLE_MAPPING_VARBINARY, "true");
        }
        if (catalog instanceof ExternalCatalog
                && loggedProperties.containsKey(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ)) {
            // Replicate the effective type policy so older followers infer the same schema.
            loggedProperties.put(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ, "true");
        }
        log.setNewProps(loggedProperties);
        applyAlterCatalogProps(log, oldProperties, false, update);
        if (!(catalog instanceof ExternalCatalog)) {
            update.appliedLog = log;
        }
    }

    /** Capture local target identity before reading remote metadata, without holding a DDL lock over I/O. */
    public LanceIndexTarget captureLanceIndexTarget(LanceExternalCatalog catalog) throws DdlException {
        readLock();
        try {
            requireCurrentLanceCatalog(catalog);
            return new LanceIndexTarget(lanceIndexTargetProperties(catalog), catalog.getIndexTargetVersion());
        } finally {
            readUnlock();
        }
    }

    public static final class LanceIndexTarget {
        private final Map<String, String> properties;
        private final long version;

        private LanceIndexTarget(Map<String, String> properties, long version) {
            this.properties = properties;
            this.version = version;
        }
    }

    @FunctionalInterface
    public interface LanceIndexAdmissionAction<T> {
        T run() throws Exception;
    }

    /**
     * Revalidate the target and run the prepared admission action atomically with DROP CATALOG
     * and identity ALTER. The action must contain only local work or a no-op; all metadata
     * loading must finish before entering this short critical section.
     */
    public <T> T withLanceIndexAdmission(LanceExternalCatalog catalog, LanceIndexTarget expectedTarget,
            LanceIndexAdmissionAction<T> action) throws Exception {
        readLock();
        try {
            requireCurrentLanceCatalog(catalog);
            if (catalog.getIndexTargetVersion() != expectedTarget.version
                    || !lanceIndexTargetProperties(catalog).equals(expectedTarget.properties)) {
                throw new DdlException("Lance catalog target changed during index admission; retry the statement");
            }
            return action.run();
        } finally {
            readUnlock();
        }
    }

    private void requireCurrentLanceCatalog(LanceExternalCatalog catalog) throws DdlException {
        if (idToCatalog.get(catalog.getId()) != catalog) {
            throw new DdlException("Lance catalog changed during index admission; retry the statement");
        }
    }

    private static Map<String, String> lanceIndexTargetProperties(LanceExternalCatalog catalog) {
        Map<String, String> target = Maps.newHashMap();
        for (Map.Entry<String, String> entry : catalog.getProperties().entrySet()) {
            for (String identityKey : LANCE_TARGET_IDENTITY_KEYS) {
                if (identityKey.equalsIgnoreCase(entry.getKey())) {
                    target.put(entry.getKey(), entry.getValue());
                    break;
                }
            }
        }
        return target;
    }

    /**
     * Whether the supplied properties change any Lance target identity key relative to the
     * currently persisted values. A same-value rewrite is an idempotent no-op and is not a
     * change; a newly supplied identity key counts as a change when the persisted value
     * differs (including when it was never set). Package-private for the guard test.
     */
    static boolean hasLanceIdentityKeyChange(Map<String, String> oldProperties,
            Map<String, String> newProperties) {
        for (Map.Entry<String, String> entry : newProperties.entrySet()) {
            String key = entry.getKey();
            if (key == null) {
                continue;
            }
            for (String identityKey : LANCE_TARGET_IDENTITY_KEYS) {
                if (identityKey.equalsIgnoreCase(key)
                        && !Objects.equals(oldProperties.get(key), entry.getValue())) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Migrate legacy markers after fenced master replay, before accepting queries or starting checkpoints.
     */
    public void migrateVarbinaryMappingProperties() throws DdlException {
        writeLock();
        try {
            for (CatalogIf catalog : idToCatalog.values()) {
                if (!(catalog instanceof ExternalCatalog)) {
                    continue;
                }
                ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
                Map<String, String> migratedProperties = Maps.newHashMap();
                for (String marker : new String[] {CatalogProperty.ENABLE_MAPPING_VARBINARY,
                        CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ}) {
                    if (!Boolean.parseBoolean(externalCatalog.getProperties().get(marker))) {
                        migratedProperties.put(marker, "true");
                    }
                }
                if (migratedProperties.isEmpty()) {
                    continue;
                }
                CatalogLog log = new CatalogLog();
                log.setCatalogId(catalog.getId());
                log.setNewProps(migratedProperties);
                // Use the existing ALTER format so running older followers can replay the change.
                // Journal first: a failed write must leave the marker eligible for a retry.
                Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_ALTER_CATALOG_PROPS, log);
                // Migration must not revalidate unrelated legacy connection properties or contact
                // the external system while the master is still becoming ready.
                replayAlterCatalogProps(log, null, true);
            }
        } finally {
            writeUnlock();
        }
    }

    public List<List<String>> showCatalogs(
            String catalogName, String pattern, String currentCatalogName) throws AnalysisException {
        List<List<String>> rows = Lists.newArrayList();
        readLock();
        try {
            if (catalogName == null) {
                PatternMatcher matcher = null;
                if (pattern != null) {
                    matcher = PatternMatcherWrapper.createMysqlPattern(pattern,
                        CaseSensibility.CATALOG.getCaseSensibility());
                }
                for (CatalogIf catalog : listCatalogsWithCheckPriv(ConnectContext.get().getCurrentUserIdentity())) {
                    String name = catalog.getName();
                    // Filter catalog name
                    if (matcher != null && !matcher.match(name)) {
                        continue;
                    }
                    List<String> row = Lists.newArrayList();
                    row.add(String.valueOf(catalog.getId()));
                    row.add(name);
                    row.add(catalog.getType());
                    if (name.equals(currentCatalogName)) {
                        row.add("Yes");
                    } else {
                        row.add("No");
                    }
                    Map<String, String> props = catalog.getProperties();
                    String createTime = props.getOrDefault(ExternalCatalog.CREATE_TIME, FeConstants.null_string);
                    row.add(createTime);
                    row.add(TimeUtils.longToTimeString(catalog.getLastUpdateTime()));
                    row.add(catalog.getComment());
                    row.add(Strings.nullToEmpty(catalog.getErrorMsg()));
                    rows.add(row);

                    // sort by catalog name
                    rows.sort(Comparator.comparing(x -> x.get(1)));
                }
            } else {
                if (!nameToCatalog.containsKey(catalogName)) {
                    throw new AnalysisException("No catalog found with name: " + catalogName);
                }
                CatalogIf<DatabaseIf> catalog = nameToCatalog.get(catalogName);
                if (!Env.getCurrentEnv().getAccessManager()
                        .checkCtlPriv(ConnectContext.get(), catalog.getName(), PrivPredicate.SHOW)) {
                    ErrorReport.reportAnalysisException(
                            ErrorCode.ERR_CATALOG_ACCESS_DENIED,
                            ConnectContext.get().getQualifiedUser(),
                            catalog.getName());
                }
                Map<String, String> sortedMap = getCatalogPropertiesWithPrintable(catalog);
                sortedMap.forEach((k, v) -> rows.add(Arrays.asList(k, v)));
            }
        } finally {
            readUnlock();
        }

        return rows;
    }

    public static Map<String, String> getCatalogPropertiesWithPrintable(CatalogIf<?> catalog) {
        // use tree map to maintain display order, making it easier to view properties
        Map<String, String> sortedMap = new TreeMap<>();
        catalog.getProperties().forEach(
                (key, value) -> {
                    if (PrintableMap.HIDDEN_KEY.contains(key)) {
                        return;
                    }
                    sortedMap.put(key, PrintableMap.redactProperty(key, value));
                }
        );
        return sortedMap;
    }

    public List<List<String>> showCreateCatalog(String catalogName) throws AnalysisException {
        List<List<String>> rows = Lists.newArrayList();
        readLock();
        try {
            CatalogIf catalog = nameToCatalog.get(catalogName);
            if (catalog == null) {
                throw new AnalysisException("No catalog found with name " + catalogName);
            }
            StringBuilder sb = new StringBuilder();
            sb.append("\nCREATE CATALOG `").append(ClusterNamespace.getNameFromFullName(catalogName))
                    .append("`");
            if (!Strings.isNullOrEmpty(catalog.getComment())) {
                sb.append("\nCOMMENT \"").append(catalog.getComment()).append("\"\n");
            }
            if (catalog.getProperties().size() > 0) {
                sb.append(" PROPERTIES (\n");
                PrintableMap<String, String> printableMap = new PrintableMap<>(catalog.getProperties(), "=", true, true,
                        true, true);
                printableMap.setAdditionalHiddenKeys(ExternalCatalog.HIDDEN_PROPERTIES);
                sb.append(printableMap);
                sb.append("\n);");
            }

            rows.add(Lists.newArrayList(ClusterNamespace.getNameFromFullName(catalogName), sb.toString()));
        } finally {
            readUnlock();
        }

        return rows;
    }

    /**
     * Reply for create catalog event.
     */
    public void replayCreateCatalog(CatalogLog log) throws DdlException {
        CatalogIf catalog = CatalogFactory.createFromLog(log);
        createCatalogInternal(catalog, true);
    }

    private void createCatalogInternal(CatalogIf catalog, boolean isReplay) throws DdlException {
        writeLock();
        try {
            if (!isReplay && catalog instanceof ExternalCatalog) {
                ((ExternalCatalog) catalog).checkProperties();
                validateSuppliedCacheProperties((ExternalCatalog) catalog, catalog.getProperties());
            }
            Map<String, String> props = catalog.getProperties();
            if (props.containsKey(METADATA_REFRESH_INTERVAL_SEC)) {
                // need refresh
                long catalogId = catalog.getId();
                Integer metadataRefreshIntervalSec = Integer.valueOf(props.get(METADATA_REFRESH_INTERVAL_SEC));
                Integer[] sec = {metadataRefreshIntervalSec, metadataRefreshIntervalSec};
                Env.getCurrentEnv().getRefreshManager().addToRefreshMap(catalogId, sec);
            }
            addCatalog(catalog);
            LOG.info("finished to create catalog {}:{}, is replay: {}", catalog.getName(), catalog.getId(), isReplay);
        } finally {
            writeUnlock();
        }
    }

    /**
     * Reply for drop catalog event.
     */
    public void replayDropCatalog(CatalogLog log) {
        RemovedCatalog removedCatalog;
        writeLock();
        try {
            removedCatalog = removeCatalog(log.getCatalogId());
        } finally {
            writeUnlock();
        }
        cleanupRemovedCatalog(removedCatalog);
    }

    /**
     * Reply for alter catalog name event.
     */
    public void replayAlterCatalogName(CatalogLog log) {
        RemovedCatalog removedCatalog;
        writeLock();
        try {
            removedCatalog = removeCatalog(log.getCatalogId());
        } finally {
            writeUnlock();
        }
        cleanupRemovedCatalog(removedCatalog, false);

        if (removedCatalog == null) {
            throw new IllegalStateException("No catalog found with id: " + log.getCatalogId());
        }
        CatalogIf catalog = removedCatalog.catalog;
        catalog.modifyCatalogName(log.getNewCatalogName());

        writeLock();
        try {
            addCatalog(catalog);
        } finally {
            writeUnlock();
        }
    }

    /**
     * Reply for alter catalog comment event.
     */
    public void replayAlterCatalogComment(CatalogLog log) {
        writeLock();
        try {
            CatalogIf catalog = idToCatalog.get(log.getCatalogId());
            if (catalog != null) {
                catalog.setComment(log.getComment());
            }
        } finally {
            writeUnlock();
        }
    }

    public List<CatalogIf> listCatalogs() {
        return nameToCatalog.values().stream().collect(Collectors.toList());
    }

    public List<CatalogIf> listCatalogsWithCheckPriv(UserIdentity userIdentity) {
        return nameToCatalog.values().stream().filter(
                catalog -> Env.getCurrentEnv().getAccessManager()
                        .checkCtlPriv(userIdentity, catalog.getName(), PrivPredicate.SHOW)
        ).collect(Collectors.toList());
    }


    /** CREATE: every supplied external meta cache property is validated strictly. */
    private static void validateSuppliedCacheProperties(ExternalCatalog catalog, Map<String, String> properties)
            throws DdlException {
        Env currentEnv = Env.getCurrentEnv();
        ExternalMetaCacheMgr cacheMgr = currentEnv == null ? null : currentEnv.getExtMetaCacheMgr();
        if (cacheMgr == null) {
            return;
        }
        try {
            cacheMgr.validateCatalogCacheProperties(catalog, properties);
        } catch (IllegalArgumentException e) {
            throw new DdlException(e.getMessage());
        }
    }

    /**
     * ALTER: newly supplied external meta cache properties are validated strictly, persisted
     * ones only as runtime honors them, so a legacy key cannot block an unrelated update.
     */
    private static void validateSuppliedCacheProperties(ExternalCatalog catalog,
            Map<String, String> persistedProperties, Map<String, String> updatedProperties)
            throws DdlException {
        Env currentEnv = Env.getCurrentEnv();
        ExternalMetaCacheMgr cacheMgr = currentEnv == null ? null : currentEnv.getExtMetaCacheMgr();
        if (cacheMgr == null) {
            return;
        }
        try {
            cacheMgr.validateCatalogCachePropertyUpdate(catalog, persistedProperties, updatedProperties);
        } catch (IllegalArgumentException e) {
            throw new DdlException(e.getMessage());
        }
    }

    /**
     * Reply for alter catalog props event.
     */
    public void replayAlterCatalogProps(CatalogLog log, Map<String, String> oldProperties, boolean isReplay)
            throws DdlException {
        CatalogPropertyUpdate update = new CatalogPropertyUpdate();
        if (isReplay) {
            withCatalogForMutation(() -> idToCatalog.get(log.getCatalogId()), catalog -> {
                applyAlterCatalogProps(log, oldProperties, true, update);
            }, () -> { });
        } else {
            // Preserve the legacy direct-call validation contract; live ALTER uses the snapshot path above.
            writeLock();
            try {
                applyAlterCatalogProps(log, oldProperties, false, update);
            } finally {
                try {
                    journalCatalogPropertyUpdate(update);
                } finally {
                    writeUnlock();
                }
            }
        }
    }

    private void applyAlterCatalogProps(CatalogLog log, Map<String, String> oldProperties, boolean isReplay,
            CatalogPropertyUpdate update) throws DdlException {
        CatalogIf catalog = idToCatalog.get(log.getCatalogId());
        if (catalog instanceof LanceExternalCatalog
                && hasLanceIdentityKeyChange(catalog.getProperties(), log.getNewProps())) {
            // Invalidate in-flight snapshots before a tentative mutation, even if validation
            // rolls it back. A loader outside this lock may have observed the temporary target.
            ((LanceExternalCatalog) catalog).advanceIndexTargetVersion();
        }
        if (catalog instanceof ExternalCatalog) {
            // The tentative property window (legacy validators mutate the live CatalogProperty
            // before commit/rollback) must be invisible to a concurrent lazy cache-group
            // initialization of a sibling engine, or budget creation can observe the candidate
            // catalog max-weight while another engine's group still pins the committed one.
            // The lifecycle stripe is reentrant, so nested rollback/removal re-enters safely.
            try {
                Env.getCurrentEnv().getExtMetaCacheMgr().withCatalogLifecycleLock(catalog.getId(), () -> {
                    try {
                        alterExternalCatalogPropsFenced((ExternalCatalog) catalog, log,
                                oldProperties, isReplay, update);
                    } catch (DdlException e) {
                        throw new IllegalStateException(e);
                    }
                    return null;
                });
            } catch (IllegalStateException e) {
                if (e.getCause() instanceof DdlException) {
                    throw (DdlException) e.getCause();
                }
                throw e;
            }
        } else {
            catalog.modifyCatalogProps(log.getNewProps());
        }
    }

    private void alterExternalCatalogPropsFenced(ExternalCatalog externalCatalog, CatalogLog log,
            Map<String, String> oldProperties, boolean isReplay, CatalogPropertyUpdate update) throws DdlException {
        Map<String, String> newProps = log.getNewProps();
        if (!isReplay) {
            boolean tentativelyMutated = false;
            try {
                validateSuppliedCacheProperties(externalCatalog, oldProperties, newProps);
                boolean validatedWithoutMutation = externalCatalog.validatePropertiesBeforeUpdate(
                        oldProperties, newProps);
                if (!validatedWithoutMutation) {
                    externalCatalog.tryModifyCatalogProps(newProps);
                    tentativelyMutated = true;
                    externalCatalog.checkProperties();
                }
            } catch (Exception validationException) {
                // Only legacy validators publish a tentative candidate. Detached validators
                // leave the live CatalogProperty untouched while concurrent initialization runs.
                if (oldProperties != null && tentativelyMutated) {
                    Env currentEnv = Env.getCurrentEnv();
                    ExternalMetaCacheMgr cacheMgr = currentEnv == null
                            ? null : currentEnv.getExtMetaCacheMgr();
                    if (cacheMgr == null) {
                        externalCatalog.rollBackCatalogProps(oldProperties);
                    } else {
                        cacheMgr.rollbackCatalogProperties(externalCatalog, oldProperties);
                    }
                }
                if (validationException instanceof DdlException) {
                    throw (DdlException) validationException;
                }
                throw new DdlException("Invalid catalog properties: "
                        + validationException.getMessage(), validationException);
            }
        }
        if (newProps.containsKey(METADATA_REFRESH_INTERVAL_SEC)) {
            long catalogId = externalCatalog.getId();
            Integer metadataRefreshIntervalSec = Integer.valueOf(newProps.get(METADATA_REFRESH_INTERVAL_SEC));
            Integer[] sec = {metadataRefreshIntervalSec, metadataRefreshIntervalSec};
            Env.getCurrentEnv().getRefreshManager().addToRefreshMap(catalogId, sec);
        }
        // The commit reset the catalog's execution context and closed its SDK resources. Cached
        // base generations and projections are bound to the replaced context; retire them now so
        // the next statement loads a generation the planning fences accept, instead of retrying
        // against an unplannable cached generation until managed refresh. The properties are
        // published before the reset's throwable cleanup, so retirement must run either way.
        Env currentEnv = Env.getCurrentEnv();
        ExternalMetaCacheMgr cacheMgr = currentEnv == null ? null : currentEnv.getExtMetaCacheMgr();
        try {
            if (cacheMgr != null) {
                // Close the old row-count generation before publishing the new catalog context.
                // The completion fence below also retires values loaded during the reset.
                cacheMgr.invalidateRowCountCache(externalCatalog.getId());
            }
            externalCatalog.modifyCatalogProps(newProps);
        } catch (RuntimeException e) {
            if (!isReplay) {
                throw e;
            }
            // A follower must not terminate because a local connector cleanup failed while applying
            // an already-durable ALTER record. The property publication and the derived-state
            // transitions above are failure-safe, so the record is considered applied.
            LOG.warn("Failed to complete local cleanup while replaying ALTER CATALOG for {}: {}",
                    externalCatalog.getName(), e.getMessage(), e);
        } finally {
            if (cacheMgr != null) {
                cacheMgr.onCatalogOperationalContextChanged(externalCatalog.getId());
            }
            if (!isReplay && currentEnv != null) {
                // Publication has happened once modifyCatalogProps is reached; journal it even if the
                // reset's own cleanup throws. Pre-publication validation failures never reach here.
                update.appliedLog = log;
            }
        }
    }

    public void unregisterExternalTable(String dbName, String tableName, String catalogName, boolean ignoreIfExists)
            throws DdlException {
        CatalogIf<?> catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support drop ExternalCatalog Tables");
        }
        ExternalDatabase<?> db = ((ExternalCatalog) catalog).getDbNullable(dbName);
        if (db == null) {
            if (!ignoreIfExists) {
                throw new DdlException("Database " + dbName + " does not exist in catalog " + catalog.getName());
            }
            return;
        }

        TableIf table = db.getTableNullable(tableName);
        if (table == null) {
            if (!ignoreIfExists) {
                throw new DdlException("Table " + tableName + " does not exist in db " + dbName);
            }
            return;
        }

        db.writeLock();
        try {
            db.unregisterTable(table.getName());
        } finally {
            db.writeUnlock();
        }
    }

    public boolean externalTableExistInLocal(String dbName, String tableName, String catalogName) throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support ExternalCatalog Tables");
        }
        return ((ExternalCatalog) catalog).tableExistInLocal(dbName, tableName);
    }

    public void registerExternalTableFromEvent(String dbName, String tableName,
            String catalogName, long updateTime,
            boolean ignoreIfExists) throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support create ExternalCatalog Tables");
        }
        HMSExternalCatalog hmsCatalog = (HMSExternalCatalog) catalog;
        DatabaseIf db = catalog.getDbNullable(dbName);
        if (db == null) {
            if (!ignoreIfExists) {
                throw new DdlException("Database " + dbName + " does not exist in catalog " + catalog.getName());
            }
            return;
        }
        long tblId;
        tblId = Util.genIdByName(catalogName, dbName, tableName);
        // -1L means it will be dropped later, ignore
        if (tblId == ExternalMetaIdMgr.META_ID_FOR_NOT_EXISTS) {
            return;
        }

        HMSExternalDatabase hmsDatabase = (HMSExternalDatabase) db;
        boolean registered = hmsCatalog.executeIfDatabaseCurrent(hmsDatabase, () -> {
            long metadataLoadEpoch = hmsDatabase.acquireTableMetadataLoadEpoch();
            hmsDatabase.writeLock();
            try {
                HMSExternalTable namedTable = hmsDatabase
                        .buildTableForInit(tableName, tableName, tblId, hmsCatalog, hmsDatabase, false);
                namedTable.setUpdateTime(updateTime);
                return hmsDatabase.registerTableFromEvent(namedTable, metadataLoadEpoch);
            } finally {
                hmsDatabase.writeUnlock();
            }
        });
        if (!registered) {
            throw new DdlException("External table metadata changed while processing create event");
        }
    }

    public void unregisterExternalDatabase(String dbName, String catalogName)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support drop ExternalCatalog databases");
        }
        HMSExternalCatalog hmsCatalog = (HMSExternalCatalog) catalog;
        if (hmsCatalog.isDatabaseEventTargetExcluded(dbName)) {
            return;
        }
        hmsCatalog.unregisterDatabase(dbName);
    }

    public void registerExternalDatabaseFromEvent(String dbName, String catalogName)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support create ExternalCatalog databases");
        }

        HMSExternalCatalog hmsCatalog = (HMSExternalCatalog) catalog;
        long metadataLoadEpoch = hmsCatalog.acquireMetadataLoadEpoch();
        long dbId = Util.genIdByName(catalogName, hmsCatalog.localDatabaseNameFromRemote(dbName));
        // -1L means it will be dropped later, ignore
        if (dbId == ExternalMetaIdMgr.META_ID_FOR_NOT_EXISTS) {
            return;
        }

        if (!hmsCatalog.registerDatabaseFromEvent(dbId, dbName, metadataLoadEpoch)) {
            throw new DdlException("External catalog metadata changed while processing create database event");
        }
    }

    public void addExternalPartitions(String catalogName, String dbName, String tableName,
            List<String> partitionNames, long updateTime, boolean ignoreIfNotExists)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support ExternalCatalog");
        }
        if (catalog instanceof HMSExternalCatalog
                && ((HMSExternalCatalog) catalog).isPartitionEventTargetExcluded(dbName, tableName)) {
            return;
        }
        // Partition events are already committed remotely. Fence the row count by cached identity
        // before any database/table reload can fail and make the ignored-not-found path return.
        Env.getCurrentEnv().getExtMetaCacheMgr()
                .invalidateRowCountCache(catalog.getId(), dbName, tableName);
        try {
            addExternalPartitionsAfterFence(catalog, dbName, tableName, partitionNames, updateTime,
                    ignoreIfNotExists);
        } finally {
            Env.getCurrentEnv().getExtMetaCacheMgr()
                    .invalidateRowCountCache(catalog.getId(), dbName, tableName);
        }
    }

    private void addExternalPartitionsAfterFence(CatalogIf catalog, String dbName, String tableName,
            List<String> partitionNames, long updateTime, boolean ignoreIfNotExists) throws DdlException {
        DatabaseIf db = catalog.getDbNullable(dbName);
        if (db == null) {
            Env.getCurrentEnv().getExtMetaCacheMgr()
                    .invalidateTableByNameOrWider(catalog.getId(), dbName, tableName);
            if (!ignoreIfNotExists) {
                throw new DdlException("Database " + dbName + " does not exist in catalog " + catalog.getName());
            }
            return;
        }

        TableIf table = db.getTableNullable(tableName);
        if (table == null) {
            Env.getCurrentEnv().getExtMetaCacheMgr()
                    .invalidateTableByNameOrWider(catalog.getId(), dbName, tableName);
            if (!ignoreIfNotExists) {
                throw new DdlException("Table " + tableName + " does not exist in db " + dbName);
            }
            return;
        }
        if (!(table instanceof HMSExternalTable)) {
            LOG.warn("only support HMSTable");
            return;
        }

        HMSExternalTable hmsTable = (HMSExternalTable) table;
        ExternalMetaCacheMgr cacheMgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        if (!cacheMgr.invalidatePaimonOnHmsPartitionEvent(hmsTable)) {
            List<Type> partitionColumnTypes;
            try {
                partitionColumnTypes = hmsTable.getPartitionColumnTypes(MvccUtil.getSnapshotFromContext(hmsTable));
            } catch (NotSupportedException e) {
                LOG.warn("Ignore not supported hms table, message: {} ", e.getMessage());
                return;
            }
            HiveExternalMetaCache cache = cacheMgr.hive(catalog.getId());
            cache.addPartitionsCache(hmsTable.getOrBuildNameMapping(), partitionNames, partitionColumnTypes);
        }
        hmsTable.setUpdateTime(updateTime);
    }

    public void dropExternalPartitions(String catalogName, String dbName, String tableName,
            List<String> partitionNames, long updateTime, boolean ignoreIfNotExists)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support ExternalCatalog");
        }
        if (catalog instanceof HMSExternalCatalog
                && ((HMSExternalCatalog) catalog).isPartitionEventTargetExcluded(dbName, tableName)) {
            return;
        }
        // Partition events are already committed remotely. Fence the row count by cached identity
        // before any database/table reload can fail and make the ignored-not-found path return.
        Env.getCurrentEnv().getExtMetaCacheMgr()
                .invalidateRowCountCache(catalog.getId(), dbName, tableName);
        try {
            dropExternalPartitionsAfterFence(catalog, dbName, tableName, partitionNames, updateTime,
                    ignoreIfNotExists);
        } finally {
            Env.getCurrentEnv().getExtMetaCacheMgr()
                    .invalidateRowCountCache(catalog.getId(), dbName, tableName);
        }
    }

    private void dropExternalPartitionsAfterFence(CatalogIf catalog, String dbName, String tableName,
            List<String> partitionNames, long updateTime, boolean ignoreIfNotExists) throws DdlException {
        DatabaseIf db = catalog.getDbNullable(dbName);
        if (db == null) {
            Env.getCurrentEnv().getExtMetaCacheMgr()
                    .invalidateTableByNameOrWider(catalog.getId(), dbName, tableName);
            if (!ignoreIfNotExists) {
                throw new DdlException("Database " + dbName + " does not exist in catalog " + catalog.getName());
            }
            return;
        }

        TableIf table = db.getTableNullable(tableName);
        if (table == null) {
            Env.getCurrentEnv().getExtMetaCacheMgr()
                    .invalidateTableByNameOrWider(catalog.getId(), dbName, tableName);
            if (!ignoreIfNotExists) {
                throw new DdlException("Table " + tableName + " does not exist in db " + dbName);
            }
            return;
        }

        HMSExternalTable hmsTable = (HMSExternalTable) table;
        ExternalMetaCacheMgr cacheMgr = Env.getCurrentEnv().getExtMetaCacheMgr();
        if (!cacheMgr.invalidatePaimonOnHmsPartitionEvent(hmsTable)) {
            cacheMgr.hive(catalog.getId()).dropPartitionsCache(hmsTable, partitionNames, true);
        }
        hmsTable.setUpdateTime(updateTime);
    }

    public void registerCatalogRefreshListener(Env env) {
        int registeredCount = 0;
        for (CatalogIf catalog : idToCatalog.values()) {
            Map<String, String> properties = catalog.getProperties();
            if (properties.containsKey(METADATA_REFRESH_INTERVAL_SEC)) {
                try {
                    Integer metadataRefreshIntervalSec = Integer.valueOf(properties.get(METADATA_REFRESH_INTERVAL_SEC));
                    LOG.info("Registering scheduled refresh for catalog {} (id={}), type={}, interval={}s",
                            catalog.getName(), catalog.getId(), catalog.getType(), metadataRefreshIntervalSec);
                    Integer[] sec = {metadataRefreshIntervalSec, metadataRefreshIntervalSec};
                    env.getRefreshManager().addToRefreshMap(catalog.getId(), sec);
                    registeredCount++;
                } catch (Exception e) {
                    LOG.warn("Failed to register scheduled refresh for catalog {} (id={}), "
                            + "invalid {} value: {}",
                            catalog.getName(), catalog.getId(), METADATA_REFRESH_INTERVAL_SEC,
                            properties.get(METADATA_REFRESH_INTERVAL_SEC), e);
                }
            }
        }
        LOG.info("Finished registering catalog refresh listeners, {} catalogs with scheduled refresh enabled",
                registeredCount);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        String json = GsonUtils.GSON.toJson(this);
        Text.writeString(out, json);
    }

    @Override
    public void gsonPostProcess() throws IOException {
        Map<String, CatalogIf> newNameToCatalog = Maps.newConcurrentMap();
        for (CatalogIf catalog : idToCatalog.values()) {
            newNameToCatalog.put(catalog.getName(), catalog);
            // ATTN: can not call catalog.getProperties() here, because ResourceMgr is not replayed yet.
        }
        this.nameToCatalog = newNameToCatalog;
        internalCatalog = (InternalCatalog) idToCatalog.get(InternalCatalog.INTERNAL_CATALOG_ID);
    }

    public Map<Long, CatalogIf<? extends DatabaseIf<? extends TableIf>>> getIdToCatalog() {
        return idToCatalog;
    }

    public Set<CatalogIf> getCopyOfCatalog() {
        return new HashSet<>(idToCatalog.values());
    }

    public int getCatalogNum() {
        return idToCatalog.size();
    }
}
