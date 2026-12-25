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
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.log.CatalogLog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Strings;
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
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentMap;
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
        String catalogName = catalog.getName();
        if (!catalogName.equals(InternalCatalog.INTERNAL_CATALOG_NAME)) {
            ((ExternalCatalog) catalog).resetToUninitialized(false);
        }
        nameToCatalog.put(catalog.getName(), catalog);
        idToCatalog.put(catalog.getId(), catalog);
    }

    private RemovedCatalog removeCatalog(long catalogId) {
        CatalogIf catalog = idToCatalog.get(catalogId);
        if (catalog == null) {
            return null;
        }
        String catalogName = catalog.getName();
        // Authorization lookups do not take our lock. Unpublish first so they cannot install another
        // controller after onClose() detaches the old one. Keep the write lock until retirement finishes.
        idToCatalog.remove(catalogId);
        nameToCatalog.remove(catalogName);
        catalog.onClose();
        Env.getCurrentEnv().getRefreshManager().removeFromRefreshMap(catalogId);
        return new RemovedCatalog(catalog, catalogName);
    }

    @FunctionalInterface
    private interface CatalogMutationAction<E extends Exception> {
        void run(CatalogIf catalog) throws E;
    }

    private <E extends Exception> void withCatalogForMutation(Supplier<CatalogIf> lookup,
            CatalogMutationAction<E> action) throws E {
        withCatalogForMutation(lookup, action, () -> { });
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
            try {
                // Initialization can perform remote IO under this monitor. Wait without the manager lock.
                synchronized (snapshot) {
                    // Other mutations still acquire manager -> catalog. Never wait for the manager while
                    // holding the catalog monitor: release it and join the manager's wait queue instead.
                    managerLocked = lock.writeLock().tryLock();
                    if (managerLocked) {
                        if (lookup.get() != snapshot) {
                            continue;
                        }
                        action.run(snapshot);
                    }
                }
                if (managerLocked) {
                    // Journal ordering still needs the manager lock, but journal IO must not pin initialization.
                    afterMutation.run();
                    return;
                }
            } finally {
                if (managerLocked) {
                    writeUnlock();
                }
            }
            writeLock();
            writeUnlock();
        }
    }

    /** Records removal even if journaling fails, and cleans up after both locks have been released. */
    private final class CatalogRemoval implements AutoCloseable {
        private RemovedCatalog removed;

        @Override
        public void close() {
            cleanupRemovedCatalog(removed);
        }
    }

    /** Keeps detached resource cleanup outside both the manager lock and the catalog monitor. */
    private static final class CatalogPropertyUpdate implements AutoCloseable {
        private Runnable resourceCleanup = () -> { };
        private CatalogLog appliedLog;

        @Override
        public void close() {
            resourceCleanup.run();
        }
    }

    private void cleanupRemovedCatalog(RemovedCatalog removedCatalog) {
        if (removedCatalog == null) {
            return;
        }
        Env.getCurrentEnv().getConstraintManager().dropCatalogConstraints(removedCatalog.catalogName);
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null) {
            ctx.removeLastDBOfCatalog(removedCatalog.catalogName);
        }
        Env.getCurrentEnv().getQueryStats().clear(removedCatalog.catalogId);
        Env.getCurrentEnv().onCatalogChanged(removedCatalog.catalogName);
        LOG.info("Removed catalog with id {}, name {}", removedCatalog.catalogId, removedCatalog.catalogName);
    }

    private static final class RemovedCatalog {
        private final String catalogName;
        private final long catalogId;

        private RemovedCatalog(CatalogIf catalog, String catalogName) {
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
                // Close the already-constructed catalog to release connector resources.
                catalog.onCreateFailure();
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
        // Fast-path: skip connector/pool creation for catalogs that already exist.
        // This avoids resource leaks from checkWhenCreating() when the catalog won't be registered.
        // The TOCTOU race (another thread creates catalog after this check) is handled by
        // createCatalogImpl() which closes the constructed catalog under write lock.
        readLock();
        try {
            if (nameToCatalog.containsKey(cmd.getCatalogName())) {
                if (cmd.isSetIfNotExists()) {
                    LOG.warn("Catalog {} is already exist.", cmd.getCatalogName());
                    return;
                }
                throw new DdlException("Catalog had already exist with name: " + cmd.getCatalogName());
            }
        } finally {
            readUnlock();
        }
        long id = Env.getCurrentEnv().getNextId();
        CatalogIf catalog = CatalogFactory.createFromCommand(id, cmd);
        if (catalog instanceof ExternalCatalog) {
            try {
                ((ExternalCatalog) catalog).checkProperties();
                ((ExternalCatalog) catalog).checkSubmittedMetaCacheProperties(
                        catalog.getProperties(), cmd.getProperties());
            } catch (DdlException | RuntimeException e) {
                catalog.onCreateFailure();
                throw e;
            }
        }
        createCatalogImpl(catalog, cmd.getCatalogName(), cmd.isSetIfNotExists());
    }

    /**
     * Remove the catalog instance by name and write the meta log.
     */
    public void dropCatalog(String catalogName, boolean ifExists) throws UserException {
        try (CatalogRemoval removal = new CatalogRemoval()) {
            this.<UserException>withCatalogForMutation(() -> nameToCatalog.get(catalogName), catalog -> {
                if (catalog == null) {
                    if (ifExists) {
                        LOG.warn("Non catalog {} is found.", catalogName);
                        return;
                    }
                    throw new DdlException("No catalog found with name: " + catalogName);
                }
                CatalogLog log = new CatalogLog();
                log.setCatalogId(catalog.getId());
                removal.removed = removeCatalog(log.getCatalogId());
                Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_DROP_CATALOG, log);
            });
            if (removal.removed != null) {
                LOG.info("finished to drop catalog {}:{}", removal.removed.catalogName, removal.removed.catalogId);
            }
        }
    }

    /**
     * Modify the catalog name into a new one and write the meta log.
     */
    public void alterCatalogName(String catalogName, String newCatalogName) throws UserException {
        try (CatalogRemoval removal = new CatalogRemoval()) {
            this.<UserException>withCatalogForMutation(() -> nameToCatalog.get(catalogName), catalog -> {
                if (catalog == null) {
                    throw new DdlException("No catalog found with name: " + catalogName);
                }
                if (nameToCatalog.get(newCatalogName) != null) {
                    throw new DdlException("Catalog with name " + newCatalogName + " already exist");
                }
                ConnectContext ctx = ConnectContext.get();
                String lastDb = ctx == null ? null : ctx.getLastDBOfCatalog(catalogName);
                removal.removed = renameCatalog(catalog, newCatalogName);
                CatalogLog log = new CatalogLog();
                log.setCatalogId(catalog.getId());
                log.setNewCatalogName(newCatalogName);
                Env.getCurrentEnv().getEditLog().logCatalogLog(OperationType.OP_ALTER_CATALOG_NAME, log);
                if (ctx != null && lastDb != null) {
                    ctx.addLastDBOfCatalog(newCatalogName, lastDb);
                }
            });
        }
    }

    // Caller holds the catalog write lock. Only local state changes and resource detachment run here.
    private RemovedCatalog renameCatalog(CatalogIf catalog, String newCatalogName) {
        RemovedCatalog removedCatalog = removeCatalog(catalog.getId());
        catalog.modifyCatalogName(newCatalogName);
        addCatalog(catalog);
        return removedCatalog;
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
        Map<String, String> updates = Maps.newHashMap(newProperties);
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
                if (updates.containsKey("type") && !catalog.getType()
                        .equalsIgnoreCase(updates.get("type"))) {
                    throw new DdlException("Can't modify the type of catalog property with name: " + catalogName);
                }
            } finally {
                readUnlock();
            }

            Map<String, String> preparedUpdates = updates;
            if (catalog instanceof ExternalCatalog) {
                // Validate and journal the effective mapping policy so older followers replay it verbatim.
                for (String marker : new String[] {CatalogProperty.ENABLE_MAPPING_VARBINARY,
                        CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ}) {
                    if (updates.containsKey(marker)) {
                        updates.put(marker, "true");
                    }
                }
                Map<String, String> effectiveProperties = Maps.newHashMap(oldProperties);
                effectiveProperties.putAll(updates);
                ((ExternalCatalog) catalog).checkSubmittedMetaCacheProperties(effectiveProperties, updates);
                if (catalog instanceof PluginDrivenExternalCatalog) {
                    // Prepare only the effective submitted URL, starting from the original update on each retry.
                    preparedUpdates = CatalogFactory.prepareCatalogProperties(
                            catalog.getType(), effectiveProperties, updates);
                }
            }

            // Filesystem binding may read Hadoop XML files. Validate the detached snapshot before
            // taking the global catalog write lock, then retry if another ALTER changed the snapshot.
            boolean validatedWithoutMutation = catalog instanceof ExternalCatalog
                    && validateCatalogPropsBeforeUpdate((ExternalCatalog) catalog, oldProperties, preparedUpdates);
            Map<String, String> validatedUpdates = preparedUpdates;
            try (CatalogPropertyUpdate update = new CatalogPropertyUpdate()) {
                // Initialization holds the catalog monitor during remote IO. Wait without the manager lock,
                // then recheck the same identity and properties before publishing the validated update.
                this.<DdlException>withCatalogForMutation(() -> {
                    // A replacement needs fresh validation, not a wait for its unrelated initialization.
                    return nameToCatalog.get(catalogName) == catalog ? catalog : null;
                }, current -> {
                    if (current != catalog || !oldProperties.equals(current.getProperties())) {
                        return;
                    }
                    CatalogLog log = new CatalogLog();
                    log.setCatalogId(catalog.getId());
                    log.setNewProps(validatedUpdates);
                    update.resourceCleanup = applyAlterCatalogProps(
                            log, oldProperties, false, true, validatedWithoutMutation);
                    if ("hms".equalsIgnoreCase(oldProperties.get("type"))) {
                        Set<String> removed = new HashSet<>(oldProperties.keySet());
                        removed.removeAll(catalog.getProperties().keySet());
                        if (!removed.isEmpty()) {
                            log.setRemovedProps(removed);
                        }
                    }
                    update.appliedLog = log;
                }, () -> {
                    if (update.appliedLog != null) {
                        Env.getCurrentEnv().getEditLog().logCatalogLog(
                                OperationType.OP_ALTER_CATALOG_PROPS, update.appliedLog);
                    }
                });
                if (update.appliedLog != null) {
                    return;
                }
            }
        }
    }

    private boolean validateCatalogPropsBeforeUpdate(ExternalCatalog catalog, Map<String, String> oldProperties,
            Map<String, String> newProperties) throws DdlException {
        try {
            return catalog.validatePropertiesBeforeUpdate(oldProperties, newProperties);
        } catch (Exception validationException) {
            if (validationException instanceof DdlException) {
                throw (DdlException) validationException;
            }
            throw new DdlException("Invalid catalog properties: "
                    + validationException.getMessage(), validationException);
        }
    }

    /**
     * Migrate legacy markers after fenced master replay, before accepting queries or starting checkpoints.
     */
    public void migrateVarbinaryMappingProperties() throws DdlException {
        List<Runnable> cleanups = Lists.newArrayList();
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
                cleanups.add(applyAlterCatalogProps(log, null, true, true, false));
            }
        } finally {
            writeUnlock();
            // Reentrant replay would close plugins while the outer migration write lock is still held.
            for (Runnable cleanup : cleanups) {
                cleanup.run();
            }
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
                    if (DatasourcePrintableMap.HIDDEN_KEY.contains(key)) {
                        return;
                    }
                    sortedMap.put(key, DatasourcePrintableMap.redactProperty(key, value));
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
            sb.append("\nCREATE CATALOG `").append(catalogName)
                    .append("`");
            if (!Strings.isNullOrEmpty(catalog.getComment())) {
                sb.append("\nCOMMENT \"").append(catalog.getComment()).append("\"\n");
            }
            if (catalog.getProperties().size() > 0) {
                sb.append(" PROPERTIES (\n");
                DatasourcePrintableMap<String, String> printableMap =
                        new DatasourcePrintableMap<>(catalog.getProperties(), "=", true, true,
                                true, true);
                printableMap.setAdditionalHiddenKeys(ExternalCatalog.HIDDEN_PROPERTIES);
                sb.append(printableMap);
                sb.append("\n);");
            }

            rows.add(Lists.newArrayList(catalogName, sb.toString()));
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
        try (CatalogRemoval removal = new CatalogRemoval()) {
            withCatalogForMutation(() -> idToCatalog.get(log.getCatalogId()), catalog -> {
                removal.removed = removeCatalog(log.getCatalogId());
            });
        }
    }

    /**
     * Reply for alter catalog name event.
     */
    public void replayAlterCatalogName(CatalogLog log) {
        try (CatalogRemoval removal = new CatalogRemoval()) {
            withCatalogForMutation(() -> idToCatalog.get(log.getCatalogId()), catalog -> {
                if (catalog == null) {
                    throw new IllegalStateException("No catalog found with id: " + log.getCatalogId());
                }
                removal.removed = renameCatalog(catalog, log.getNewCatalogName());
            });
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


    /**
     * Reply for alter catalog props event.
     */
    public void replayAlterCatalogProps(CatalogLog log, Map<String, String> oldProperties, boolean isReplay)
            throws DdlException {
        try (CatalogPropertyUpdate update = new CatalogPropertyUpdate()) {
            if (isReplay) {
                withCatalogForMutation(() -> idToCatalog.get(log.getCatalogId()), catalog -> {
                    update.resourceCleanup = applyAlterCatalogProps(log, oldProperties, true, true, false);
                });
            } else {
                // Detached validation may overlap initialization; it must not acquire the catalog monitor.
                // Live ALTER uses the separately validated path above before waiting for either lock.
                writeLock();
                try {
                    update.resourceCleanup = applyAlterCatalogProps(log, oldProperties, false, true, false);
                } finally {
                    writeUnlock();
                }
            }
        }
    }

    private Runnable applyAlterCatalogProps(CatalogLog log, Map<String, String> oldProperties,
            boolean isReplay, boolean deferResourceCleanup, boolean validatedWithoutMutation)
            throws DdlException {
        CatalogIf catalog = idToCatalog.get(log.getCatalogId());
        if (catalog instanceof ExternalCatalog) {
            ExternalCatalog externalCatalog = (ExternalCatalog) catalog;
            Map<String, String> newProps = log.getNewProps();
            if (!isReplay && !validatedWithoutMutation) {
                try {
                    boolean validatedWithoutMutationInLock = externalCatalog.validatePropertiesBeforeUpdate(
                            oldProperties, newProps);
                    if (!validatedWithoutMutationInLock) {
                        synchronized (externalCatalog) {
                            Map<String, String> currentProperties = Maps.newHashMap(externalCatalog.getProperties());
                            try {
                                externalCatalog.tryModifyCatalogProps(newProps);
                                externalCatalog.checkProperties();
                            } finally {
                                // Never expose tentative limits to lazy cache initialization. The real update
                                // publishes properties with budget retirement after validation succeeds.
                                externalCatalog.rollBackCatalogProps(currentProperties);
                            }
                        }
                    }
                } catch (Exception validationException) {
                    if (validationException instanceof DdlException) {
                        throw (DdlException) validationException;
                    }
                    throw new DdlException("Invalid catalog properties: "
                            + validationException.getMessage(), validationException);
                }
            }
            if (newProps.containsKey(METADATA_REFRESH_INTERVAL_SEC)) {
                long catalogId = catalog.getId();
                Integer metadataRefreshIntervalSec = Integer.valueOf(newProps.get(METADATA_REFRESH_INTERVAL_SEC));
                Integer[] sec = {metadataRefreshIntervalSec, metadataRefreshIntervalSec};
                Env.getCurrentEnv().getRefreshManager().addToRefreshMap(catalogId, sec);
            }
            if (isReplay && "hms".equalsIgnoreCase(externalCatalog.getProperties().get("type"))) {
                return externalCatalog.replayHmsProperties(newProps, log.getRemovedProps(), deferResourceCleanup);
            }
            if (deferResourceCleanup) {
                return externalCatalog.modifyCatalogPropsWithDeferredResourceCleanup(newProps);
            }
        }
        catalog.modifyCatalogProps(log.getNewProps());
        return () -> { };
    }

    /** Applies a table drop event using canonical FE-local identities. */
    public void unregisterExternalTableFromEvent(
            String localDbName, String localTableName, String catalogName) throws DdlException {
        CatalogIf<?> catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support drop ExternalCatalog Tables");
        }
        ExternalDatabase<?> db = ((ExternalCatalog) catalog).getDbNullable(localDbName);
        if (db == null) {
            return;
        }

        // The remote table may already be gone, so do not perform a load-through existence check.
        db.writeLock();
        try {
            db.unregisterTable(localTableName);
        } finally {
            db.writeUnlock();
        }
    }

    /** Applies a table create event while preserving both its remote and canonical FE-local identities. */
    public void registerExternalTableFromEvent(String localDbName,
            String remoteTableName, String localTableName, String catalogName, long updateTime) throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support create ExternalCatalog Tables");
        }
        DatabaseIf db = catalog.getDbNullable(localDbName);
        if (db == null) {
            return;
        }

        ExternalDatabase<?> externalDatabase = (ExternalDatabase<?>) db;
        long tblId = Util.genIdByName(catalogName, db.getFullName(), localTableName);

        db.writeLock();
        try {
            // buildTableForInit dispatches to the catalog's own table type, so connector events do not depend
            // on a connector-specific ExternalDatabase subtype.
            ExternalTable namedTable = externalDatabase.buildTableForInit(
                    remoteTableName, localTableName, tblId, (ExternalCatalog) catalog, externalDatabase, false);
            namedTable.setUpdateTime(updateTime);
            db.registerTable(namedTable);
        } finally {
            db.writeUnlock();
        }
    }

    public void unregisterExternalDatabaseFromEvent(String localDbName, String catalogName)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support drop ExternalCatalog databases");
        }
        ((ExternalCatalog) catalog).unregisterDatabase(localDbName);
    }

    public void registerExternalDatabaseFromEvent(
            String remoteDbName, String localDbName, String catalogName) throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support create ExternalCatalog databases");
        }

        // Plugin-driven catalogs implement event registration; the generic ExternalCatalog base throws
        // (fail-loud for catalogs that cannot register).
        ((ExternalCatalog) catalog).registerDatabaseFromEvent(remoteDbName, localDbName);
    }

    public void addExternalPartitionsFromEvent(String catalogName,
            String localDbName, String localTableName, List<String> partitionNames, long updateTime)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support ExternalCatalog");
        }
        DatabaseIf db = catalog.getDbNullable(localDbName);
        if (db == null) {
            return;
        }

        TableIf table = db.getTableNullable(localTableName);
        if (table == null) {
            return;
        }
        try {
            if (catalog instanceof PluginDrivenExternalCatalog) {
                ((PluginDrivenExternalCatalog) catalog).getConnector().invalidatePartition(
                        ((ExternalDatabase<?>) db).getRemoteName(), ((ExternalTable) table).getRemoteName(),
                        partitionNames);
                ((ExternalTable) table).setUpdateTime(updateTime);
            }
        } finally {
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateTableRowCountCache((ExternalTable) table);
        }
    }

    public void dropExternalPartitionsFromEvent(String catalogName,
            String localDbName, String localTableName, List<String> partitionNames, long updateTime)
            throws DdlException {
        CatalogIf catalog = nameToCatalog.get(catalogName);
        if (catalog == null) {
            throw new DdlException("No catalog found with name: " + catalogName);
        }
        if (!(catalog instanceof ExternalCatalog)) {
            throw new DdlException("Only support ExternalCatalog");
        }
        DatabaseIf db = catalog.getDbNullable(localDbName);
        if (db == null) {
            return;
        }

        TableIf table = db.getTableNullable(localTableName);
        if (table == null) {
            return;
        }

        try {
            if (catalog instanceof PluginDrivenExternalCatalog) {
                ((PluginDrivenExternalCatalog) catalog).getConnector().invalidatePartition(
                        ((ExternalDatabase<?>) db).getRemoteName(), ((ExternalTable) table).getRemoteName(),
                        partitionNames);
                ((ExternalTable) table).setUpdateTime(updateTime);
            }
        } finally {
            Env.getCurrentEnv().getExtMetaCacheMgr().invalidateTableRowCountCache((ExternalTable) table);
        }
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
