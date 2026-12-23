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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.hms.HmsTypeMapping;
import org.apache.doris.connector.hms.ThriftHmsClient;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.BranchChange;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.DropRefChange;
import org.apache.doris.connector.spi.ddl.PartitionFieldChange;
import org.apache.doris.connector.spi.ddl.TagChange;

import com.google.common.base.Splitter;
import org.apache.hadoop.hive.metastore.TableType;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.iceberg.ManageSnapshots;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.hadoop.ConfigProperties;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.RESTCatalogProperties;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.View;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Injection seam over the remote Iceberg {@link Catalog} calls.
 *
 * <p>The default {@link CatalogBackedIcebergCatalogOps} simply delegates to a real {@code Catalog},
 * which requires a live remote catalog (REST / HMS / Glue / Hadoop / JDBC / S3Tables / DLF). By
 * depending on this interface instead of {@code Catalog} directly, {@link IcebergConnectorMetadata}
 * becomes unit-testable offline with a hand-written recording fake (no Mockito) — mirroring the paimon
 * connector's {@link org.apache.doris.connector.iceberg.IcebergCatalogFactory} sibling seam pattern
 * {@code PaimonCatalogOps}.
 *
 * <p>P6.1 (this task) declares only the read subset the metadata layer needs. Write / DDL / MVCC
 * methods land in later phases, with signatures mirroring the real Iceberg {@code Catalog}. The
 * {@code SupportsNamespaces}-vs-plain-{@code Catalog} branch (which the skeleton leaked into the
 * metadata layer) is kept INTERNAL to the default impl.
 */
public interface IcebergCatalogOps {

    /**
     * Lists database names, or an empty list when the catalog does not support namespaces.
     * Flat discovery returns each child's last level. REST nested discovery returns full names,
     * omitting ambiguous names when a root is configured.
     */
    List<String> listDatabaseNames();

    /** Checks whether the namespace exists and can be exposed by its database name. */
    boolean databaseExists(String dbName);

    /** Lists the table names in {@code dbName}. */
    List<String> listTableNames(String dbName);

    /** Lists the view names in {@code dbName}; empty when the catalog is not a (view-enabled) ViewCatalog. */
    List<String> listViewNames(String dbName);

    /** Lists relations without requiring callers to subtract and then re-add view names. */
    default List<String> listRelationNames(String dbName) {
        LinkedHashSet<String> names = new LinkedHashSet<>(listTableNames(dbName));
        names.addAll(listViewNames(dbName));
        return new ArrayList<>(names);
    }

    /** Returns {@code true} iff {@code dbName.tableName} exists. */
    boolean tableExists(String dbName, String tableName);

    /** Returns {@code true} iff the view {@code dbName.viewName} exists; {@code false} when no view support. */
    boolean viewExists(String dbName, String viewName);

    /**
     * Loads the SDK {@link View} for {@code dbName.viewName}, mirroring {@link #loadTable}. Requires a
     * (view-enabled) {@link ViewCatalog}; otherwise fails loud. The sql/dialect/column extraction lives in
     * {@code IcebergConnectorMetadata.getViewDefinition} (which holds the type-mapping flags this SDK-only
     * seam does not).
     */
    View loadView(String dbName, String viewName);

    default boolean supportsHmsRelations() {
        return false;
    }

    default Optional<HmsTableInfo> hmsRelation(String dbName, String name) {
        throw new UnsupportedOperationException("Not an HMS catalog");
    }

    /**
     * HMS only: the names of a database's Iceberg views and traditional Hive views, from one enumeration of its
     * {@code VIRTUAL_VIEW} entries, classified by their markers alone.
     */
    default List<String> hmsViewNames(String dbName) {
        throw new UnsupportedOperationException("Not an HMS catalog");
    }

    /** HMS only: the names of a database's Iceberg tables and of its {@link #hmsViewNames views}. */
    default List<String> hmsRelationNames(String dbName) {
        throw new UnsupportedOperationException("Not an HMS catalog");
    }

    /**
     * HMS only: whether Iceberg takes the metastore lock when it commits a view through this catalog, which it does
     * unless the catalog's Hadoop configuration sets {@code iceberg.engine.hive.lock-enabled=false}.
     */
    default boolean hmsLockEnabled() {
        throw new UnsupportedOperationException("Not an HMS catalog");
    }

    default List<String> viewNamespace(String dbName) {
        return List.of(dbName);
    }

    /** Returns the Doris database name for a saved namespace, or empty when it cannot be represented. */
    default String viewDatabaseName(Namespace namespace) {
        return namespace.length() == 1 ? namespace.level(0) : "";
    }

    default String viewBackendCatalog() {
        return null;
    }

    /** Drops the view {@code dbName.viewName}. Requires a (view-enabled) {@link ViewCatalog}; else fails loud. */
    void dropView(String dbName, String viewName);

    /** Loads the Iceberg {@link Table} for {@code dbName.tableName}. */
    Table loadTable(String dbName, String tableName);

    /** Runs a bounded operation against a loaded table. Implementations may release table-owned resources. */
    default <T> T withTable(String dbName, String tableName, Function<Table, T> operation) {
        return operation.apply(loadTable(dbName, tableName));
    }

    // ---- DDL writes (B1) — thin delegations to the real Catalog / SupportsNamespaces ----

    /** Creates the database (namespace) {@code dbName} with {@code properties}. */
    void createDatabase(String dbName, Map<String, String> properties);

    /** Drops the (already-emptied) database (namespace) {@code dbName}. */
    void dropDatabase(String dbName);

    /**
     * Creates {@code dbName.tableName} with the given Iceberg {@code schema} / {@code partitionSpec} /
     * {@code properties} and, when non-null and sorted, {@code sortOrder}.
     */
    void createTable(String dbName, String tableName, Schema schema, PartitionSpec partitionSpec,
            SortOrder sortOrder, Map<String, String> properties);

    /** Drops {@code dbName.tableName}; {@code purge} requests deletion of the underlying data + metadata. */
    void dropTable(String dbName, String tableName, boolean purge);

    /** Renames {@code dbName.oldName} to {@code dbName.newName} (same database). */
    void renameTable(String dbName, String oldName, String newName);

    /**
     * Sets {@code properties} on {@code dbName.tableName} in ONE {@code UpdateProperties} commit, so iceberg
     * validates the whole map before any of it is written. Keys not in the map keep their current values.
     */
    void setTableProperties(String dbName, String tableName, Map<String, String> properties);

    /** The table's storage location, or empty when blank — read BEFORE a drop to prune empty dirs. */
    Optional<String> loadTableLocation(String dbName, String tableName);

    /** The database (namespace)'s {@code location} metadata, or empty when absent/blank. */
    Optional<String> loadNamespaceLocation(String dbName);

    // ---- Column evolution (B2) — build + commit an UpdateSchema; thin delegations to the real Table ----

    /** Adds {@code column} to {@code dbName.tableName} at {@code position} (null = append at the end). */
    void addColumn(String dbName, String tableName, IcebergColumnChange column, ConnectorColumnPosition position);

    /** Adds {@code columns} to {@code dbName.tableName}, appended in order, in a single schema update. */
    void addColumns(String dbName, String tableName, List<IcebergColumnChange> columns);

    /** Drops {@code columnName} from {@code dbName.tableName}. */
    void dropColumn(String dbName, String tableName, String columnName);

    /** Renames {@code oldName} to {@code newName} in {@code dbName.tableName}. */
    void renameColumn(String dbName, String tableName, String oldName, String newName);

    /**
     * Modifies a primitive {@code column} (type/comment/nullable) of {@code dbName.tableName}, optional move.
     * {@code nullableSpecified} / {@code commentSpecified} carry the #65329 "omit-preserves-metadata" semantics:
     * an omitted NULL keeps the column's current requiredness and an omitted COMMENT keeps its current doc
     * (parity with {@link #modifyNestedColumn} and legacy {@code IcebergMetadataOps.modifyColumn}).
     */
    void modifyColumn(String dbName, String tableName, IcebergColumnChange column, boolean nullableSpecified,
            boolean commentSpecified, ConnectorColumnPosition position);

    /** Reorders the columns of {@code dbName.tableName} to match {@code newOrder} (full ordered name list). */
    void reorderColumns(String dbName, String tableName, List<String> newOrder);

    // ---- Nested (dotted-path) column evolution (#65329) — resolve the path + commit an UpdateSchema ----
    // Default methods so the whole execution lives in IcebergNestedColumnEvolution off the one seam primitive
    // (loadTable); an implementation (or a recording fake) only supplies loadTable and inherits the behavior.

    /** Adds the nested field at {@code path} to {@code dbName.tableName} at {@code position} (null = append). */
    default void addNestedColumn(String dbName, String tableName, ConnectorColumnPath path,
            IcebergColumnChange column, ConnectorColumnPosition position) {
        withTable(dbName, tableName, table -> {
            IcebergNestedColumnEvolution.addColumn(IcebergSpatialSchemaValidator.forDdl(table,
                    IcebergSpatialSchemaValidator.containsSpatial(column.getType())), path, column, position);
            return null;
        });
    }

    /** Drops the nested field at {@code path} from {@code dbName.tableName}. */
    default void dropNestedColumn(String dbName, String tableName, ConnectorColumnPath path) {
        withTable(dbName, tableName, table -> {
            IcebergNestedColumnEvolution.dropColumn(table, path);
            return null;
        });
    }

    /** Renames the nested field at {@code path} to {@code newName} (a leaf name) in {@code dbName.tableName}. */
    default void renameNestedColumn(String dbName, String tableName, ConnectorColumnPath path, String newName) {
        withTable(dbName, tableName, table -> {
            IcebergNestedColumnEvolution.renameColumn(table, path, newName);
            return null;
        });
    }

    /** Modifies the nested field at {@code path} (type/comment/nullable) of {@code dbName.tableName}, optional move. */
    default void modifyNestedColumn(String dbName, String tableName, ConnectorColumnPath path,
            IcebergColumnChange column, boolean nullableSpecified, boolean commentSpecified,
            ConnectorColumnPosition position) {
        withTable(dbName, tableName, table -> {
            IcebergNestedColumnEvolution.modifyColumn(IcebergSpatialSchemaValidator.forDdl(table,
                    IcebergSpatialSchemaValidator.containsSpatial(column.getType())), path, column,
                    nullableSpecified, commentSpecified, position);
            return null;
        });
    }

    /** Sets (or clears) the comment of the flat-or-nested field at {@code path} of {@code dbName.tableName}. */
    default void modifyColumnComment(String dbName, String tableName, ConnectorColumnPath path, String comment) {
        withTable(dbName, tableName, table -> {
            IcebergNestedColumnEvolution.modifyColumnComment(table, path, comment);
            return null;
        });
    }

    // ---- Branch / tag refs (B4) — build + commit a ManageSnapshots; needs the live Table ----

    /** Creates or replaces the branch described by {@code branch} on {@code dbName.tableName}. */
    void createOrReplaceBranch(String dbName, String tableName, BranchChange branch);

    /** Creates or replaces the tag described by {@code tag} on {@code dbName.tableName}. */
    void createOrReplaceTag(String dbName, String tableName, TagChange tag);

    /** Drops the branch named by {@code branch} from {@code dbName.tableName} (no-op when absent + ifExists). */
    void dropBranch(String dbName, String tableName, DropRefChange branch);

    /** Drops the tag named by {@code tag} from {@code dbName.tableName} (no-op when absent + ifExists). */
    void dropTag(String dbName, String tableName, DropRefChange tag);

    // ---- Partition evolution (B5) — build + commit an UpdatePartitionSpec; needs the live Table ----

    /** Adds the partition field described by {@code change} to {@code dbName.tableName}'s spec. */
    void addPartitionField(String dbName, String tableName, PartitionFieldChange change);

    /** Drops the partition field described by {@code change} from {@code dbName.tableName}'s spec. */
    void dropPartitionField(String dbName, String tableName, PartitionFieldChange change);

    /** Replaces a partition field (remove old + add new) per {@code change} in {@code dbName.tableName}'s spec. */
    void replacePartitionField(String dbName, String tableName, PartitionFieldChange change);

    void close() throws IOException;

    /**
     * Default implementation backing the seam with a real Iceberg {@link Catalog}. Each method is a
     * thin delegation; the {@code Catalog} is the only state. Keeps the {@code SupportsNamespaces}
     * branch internal.
     */
    class CatalogBackedIcebergCatalogOps implements IcebergCatalogOps {

        private static final Logger LOG = LogManager.getLogger(CatalogBackedIcebergCatalogOps.class);

        // The iceberg namespace-metadata key carrying the database location (legacy NAMESPACE_LOCATION_PROP).
        private static final String NAMESPACE_LOCATION_PROP = "location";
        // Iceberg's HiveCatalog fetches view objects from the metastore in batches of this size.
        private static final int HMS_VIEW_BATCH_SIZE = 100;

        private final Catalog catalog;
        // Explicit view catalog for the session-aware (iceberg.rest.session=user) path: a per-request
        // RESTSessionCatalog.asCatalog(ctx) is a Catalog + SupportsNamespaces but NOT a ViewCatalog, so its view
        // facet (asViewCatalog(ctx)) is injected here separately. null on the shared path, where the catalog
        // itself is cast to ViewCatalog when it implements it (RESTCatalog does).
        private final ViewCatalog viewCatalog;
        // Listing-parity gating mirrored from legacy IcebergMetadataOps (threaded from IcebergConnector):
        private final boolean restFlavor;
        private final boolean nestedNamespaceEnabled;
        private final boolean viewEnabled;
        private final Optional<String> externalCatalogName;
        private final String restNamespaceSeparator;
        private final boolean namespaceListSupported;
        private final Function<Table, Runnable> tableCleanup;

        public CatalogBackedIcebergCatalogOps(Catalog catalog) {
            this(catalog, false, false, true, Optional.empty(), table -> () -> { });
        }

        public CatalogBackedIcebergCatalogOps(Catalog catalog, boolean restFlavor,
                boolean nestedNamespaceEnabled, boolean viewEnabled, Optional<String> externalCatalogName) {
            this(catalog, restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName,
                    table -> () -> { });
        }

        public CatalogBackedIcebergCatalogOps(Catalog catalog, boolean restFlavor,
                boolean nestedNamespaceEnabled, boolean viewEnabled, Optional<String> externalCatalogName,
                Function<Table, Runnable> tableCleanup) {
            this(catalog, null, restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName, tableCleanup);
        }

        public CatalogBackedIcebergCatalogOps(Catalog catalog, ViewCatalog viewCatalog, boolean restFlavor,
                boolean nestedNamespaceEnabled, boolean viewEnabled, Optional<String> externalCatalogName) {
            this(catalog, viewCatalog, restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName,
                    table -> () -> { });
        }

        public CatalogBackedIcebergCatalogOps(Catalog catalog, ViewCatalog viewCatalog, boolean restFlavor,
                boolean nestedNamespaceEnabled, boolean viewEnabled, Optional<String> externalCatalogName,
                Function<Table, Runnable> tableCleanup) {
            this(catalog, viewCatalog, restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName,
                    RESTCatalogProperties.NAMESPACE_SEPARATOR_DEFAULT, true, tableCleanup);
        }

        CatalogBackedIcebergCatalogOps(Catalog catalog, ViewCatalog viewCatalog, boolean restFlavor,
                boolean nestedNamespaceEnabled, boolean viewEnabled, Optional<String> externalCatalogName,
                String restNamespaceSeparator, boolean namespaceListSupported, Function<Table, Runnable> tableCleanup) {
            this.catalog = catalog;
            this.viewCatalog = viewCatalog;
            this.restFlavor = restFlavor;
            this.nestedNamespaceEnabled = nestedNamespaceEnabled;
            this.viewEnabled = viewEnabled;
            this.externalCatalogName = externalCatalogName;
            this.restNamespaceSeparator = restNamespaceSeparator;
            this.namespaceListSupported = namespaceListSupported;
            this.tableCleanup = tableCleanup;
        }

        @Override
        public List<String> listDatabaseNames() {
            if (!(catalog instanceof SupportsNamespaces)) {
                LOG.warn("Iceberg catalog does not support namespaces");
                return Collections.emptyList();
            }
            SupportsNamespaces nsCatalog = (SupportsNamespaces) catalog;
            Namespace root = rootNamespace();
            try {
                if (!canListNamespaceExactly(root)) {
                    throw new DorisConnectorException("Iceberg REST LIST cannot address configured root namespace "
                            + Arrays.toString(root.levels()) + " with namespace-separator=" + restNamespaceSeparator);
                }
                List<Namespace> children = nsCatalog.listNamespaces(root);
                if (!usesNestedNamespaces()) {
                    return children.stream()
                            .filter(child -> !restFlavor || root.isEmpty() || isDirectChild(root, child))
                            .map(namespace -> namespace.level(namespace.length() - 1))
                            .collect(Collectors.toList());
                }
                List<Namespace> namespaces = new ArrayList<>();
                Set<Namespace> unlisted = new LinkedHashSet<>();
                collectNestedNamespaces(nsCatalog, root, children, namespaces, unlisted);
                return toNestedDatabaseNames(nsCatalog, namespaces, unlisted);
            } catch (NoSuchNamespaceException e) {
                // Hadoop creates the warehouse lazily with the first namespace. Its absent implicit
                // root is an empty catalog, unlike a missing named or REST root; I/O errors still fail.
                if (catalog instanceof HadoopCatalog && root.isEmpty()) {
                    return Collections.emptyList();
                }
                throw e;
            }
        }

        private void collectNestedNamespaces(SupportsNamespaces nsCatalog, Namespace parent,
                List<Namespace> children, List<Namespace> namespaces, Set<Namespace> unlisted) {
            for (Namespace child : children) {
                if (externalCatalogName.isPresent() && !isDirectChild(parent, child)) {
                    continue;
                }
                if (externalCatalogName.isPresent() && !canListNamespaceExactly(child)) {
                    // The parent LIST identifies this child, but its own LIST would address a different namespace.
                    if (namespaceExistsForDiscovery(nsCatalog, child)) {
                        namespaces.add(child);
                        unlisted.add(child);
                    }
                    continue;
                }
                listNamespacesIfPresent(nsCatalog, child).ifPresent(grandchildren -> {
                    namespaces.add(child);
                    collectNestedNamespaces(nsCatalog, child, grandchildren, namespaces, unlisted);
                });
            }
        }

        private boolean canListNamespaceExactly(Namespace namespace) {
            if (!restFlavor || namespace.isEmpty()) {
                return true;
            }
            return namespace.equals(RESTUtil.namespaceFromQueryParam(
                    RESTUtil.namespaceToQueryParam(namespace, restNamespaceSeparator), restNamespaceSeparator));
        }

        private boolean namespaceExistsForDiscovery(SupportsNamespaces nsCatalog, Namespace namespace) {
            try {
                return nsCatalog.namespaceExists(namespace);
            } catch (ForbiddenException | UnsupportedOperationException unavailable) {
                // The parent LIST already reported this child. Exact metadata is optional for discovery.
                return true;
            }
        }

        private Optional<List<Namespace>> listNamespacesIfPresent(SupportsNamespaces nsCatalog, Namespace namespace) {
            try {
                return Optional.of(nsCatalog.listNamespaces(namespace));
            } catch (NoSuchNamespaceException e) {
                LOG.debug("Namespace {} was not found during listing", namespace, e);
                return Optional.empty();
            }
        }

        private boolean usesNestedNamespaces() {
            return restFlavor && nestedNamespaceEnabled;
        }

        private List<String> toNestedDatabaseNames(SupportsNamespaces nsCatalog, List<Namespace> namespaces,
                Set<Namespace> unlisted) {
            Set<String> unrepresentableNames = new HashSet<>();
            if (externalCatalogName.isPresent()) {
                for (Namespace namespace : unlisted) {
                    LOG.warn("Cannot list descendants of Iceberg namespace {} with namespace-separator={}",
                            Arrays.toString(namespace.levels()), restNamespaceSeparator);
                }
                // A dotted child level aliases a different hierarchy, even if that hierarchy also exists.
                for (Namespace namespace : namespaces) {
                    if (hasDottedChildLevel(namespace)) {
                        unrepresentableNames.add(namespace.toString());
                        LOG.warn("Cannot expose Iceberg namespace {}: a child level contains '.'",
                                Arrays.toString(namespace.levels()));
                    }
                }
            }
            return namespaces.stream()
                    .map(Namespace::toString)
                    .filter(name -> !unrepresentableNames.contains(name))
                    .filter(name -> !hasUnlistedNamespaceAlias(nsCatalog, unlisted, name))
                    .collect(Collectors.toList());
        }

        private boolean hasUnlistedNamespaceAlias(SupportsNamespaces nsCatalog, Set<Namespace> unlisted, String name) {
            for (Namespace parent : unlisted) {
                String prefix = parent + ".";
                if (name.startsWith(prefix)) {
                    try {
                        if (existsNamespaceWithSuffix(nsCatalog, parent, name.substring(prefix.length()))) {
                            return true;
                        }
                    } catch (ForbiddenException | UnsupportedOperationException unavailable) {
                        // Without an exact lookup, discovery cannot safely publish names under this prefix.
                        return true;
                    }
                }
            }
            return false;
        }

        private static boolean hasDottedChildLevel(Namespace namespace) {
            // The configured root is one known level, so dots within that root remain unambiguous.
            for (int index = 1; index < namespace.length(); index++) {
                if (namespace.level(index).contains(".")) {
                    return true;
                }
            }
            return false;
        }

        private boolean hasDottedNamespaceAlias(SupportsNamespaces nsCatalog, Namespace namespace,
                boolean allowListFallback) {
            // A single child level has no alternative split after the configured root.
            if (!usesNestedNamespaces() || !externalCatalogName.isPresent() || namespace.length() <= 2) {
                return false;
            }
            // A separator inside any canonical level also makes LIST of that prefix lossy.
            // The SDK returns an empty list without consulting the server if LIST was not advertised.
            if (!namespaceListSupported || !canListNamespaceExactly(namespace)) {
                return hasDottedNamespaceAliasByExactPath(nsCatalog, namespace);
            }
            Namespace root = rootNamespace();
            // A missing root cannot contain an alias. The backend can still create the missing parents.
            return listNamespacesIfPresent(nsCatalog, root)
                    .map(children -> hasDottedNamespaceAlias(
                            nsCatalog, root, children, namespace.toString(), allowListFallback))
                    .orElse(false);
        }

        private boolean hasDottedNamespaceAlias(SupportsNamespaces nsCatalog, Namespace parent,
                List<Namespace> children, String dbName, boolean allowListFallback) {
            int parentLength = parent.length();
            for (Namespace child : children) {
                // A server that uses dots in the LIST query can return children of a different structured parent.
                if (!isDirectChild(parent, child)) {
                    continue;
                }
                String childName = child.toString();
                boolean exact = dbName.equals(childName);
                if (!exact && !dbName.startsWith(childName + ".")) {
                    continue;
                }
                int suffixStart = childName.length() + 1;
                if (child.level(parentLength).contains(".")) {
                    // Start with a dotted level returned by LIST. JDBC can report existence for
                    // different arrays that map to the same stored name. REST LIST can join a real
                    // dotted level ambiguously, while the exact HEAD/GET path preserves it.
                    boolean exists;
                    try {
                        exists = nsCatalog.namespaceExists(child)
                                && (exact || existsNamespaceWithSuffix(
                                        nsCatalog, child, dbName.substring(suffixStart)));
                    } catch (UnsupportedOperationException unsupported) {
                        if (!allowListFallback) {
                            throw unsupported;
                        }
                        exists = exact
                                ? listNamespacesIfPresent(nsCatalog, parent).map(listed -> listed.contains(child))
                                        .orElse(false)
                                : existsListedNamespaceWithSuffix(nsCatalog, child, dbName.substring(suffixStart));
                    }
                    if (exists) {
                        return true;
                    }
                } else if (!exact && dbName.indexOf('.', suffixStart) >= 0
                        && listNamespacesIfPresent(nsCatalog, child)
                                .map(grandchildren -> hasDottedNamespaceAlias(
                                        nsCatalog, child, grandchildren, dbName, allowListFallback))
                                .orElse(false)) {
                    return true;
                }
            }
            return false;
        }

        /** Looks for the remaining display suffix below an observed literal-dot prefix using exact paths. */
        private boolean existsNamespaceWithSuffix(SupportsNamespaces nsCatalog, Namespace parent, String suffix) {
            if (nsCatalog.namespaceExists(appendNamespaceLevel(parent, suffix))) {
                return true;
            }
            for (int dot = suffix.indexOf('.'); dot >= 0; dot = suffix.indexOf('.', dot + 1)) {
                Namespace child = appendNamespaceLevel(parent, suffix.substring(0, dot));
                if (nsCatalog.namespaceExists(child)
                        && existsNamespaceWithSuffix(nsCatalog, child, suffix.substring(dot + 1))) {
                    return true;
                }
            }
            return false;
        }

        private boolean existsListedNamespaceWithSuffix(SupportsNamespaces nsCatalog, Namespace parent, String suffix) {
            if (!canListNamespaceExactly(parent)) {
                throw new DorisConnectorException("Cannot check Iceberg namespace " + parent + "." + suffix
                        + " for ambiguity: REST LIST cannot address " + Arrays.toString(parent.levels())
                        + " with namespace-separator=" + restNamespaceSeparator);
            }
            for (Namespace child : listNamespacesIfPresent(nsCatalog, parent).orElseGet(Collections::emptyList)) {
                if (!isDirectChild(parent, child)) {
                    continue;
                }
                String level = child.level(parent.length());
                if (suffix.equals(level) || (suffix.startsWith(level + ".")
                        && existsListedNamespaceWithSuffix(nsCatalog, child, suffix.substring(level.length() + 1)))) {
                    return true;
                }
            }
            return false;
        }

        private boolean hasDottedNamespaceAliasByExactPath(SupportsNamespaces nsCatalog, Namespace namespace) {
            String[] levels = namespace.levels();
            // Choose the first merged level of an alternative spelling. Before it, all levels are canonical.
            for (int start = 1; start < levels.length - 1; start++) {
                Namespace parent = Namespace.of(Arrays.copyOf(levels, start));
                for (int end = start + 2; end <= levels.length; end++) {
                    Namespace alias = appendNamespaceLevel(parent, String.join(".", Arrays.copyOfRange(levels, start,
                            end)));
                    if (nsCatalog.namespaceExists(alias) && (end == levels.length
                            || existsNamespaceWithSuffix(nsCatalog, alias,
                                    String.join(".", Arrays.copyOfRange(levels, end, levels.length))))) {
                        return true;
                    }
                }
            }
            return false;
        }

        private static boolean isDirectChild(Namespace parent, Namespace child) {
            int parentLength = parent.length();
            return child.length() == parentLength + 1
                    && Arrays.equals(parent.levels(), 0, parentLength, child.levels(), 0, parentLength);
        }

        private static Namespace appendNamespaceLevel(Namespace parent, String level) {
            String[] levels = Arrays.copyOf(parent.levels(), parent.length() + 1);
            levels[parent.length()] = level;
            return Namespace.of(levels);
        }

        @Override
        public boolean databaseExists(String dbName) {
            if (!(catalog instanceof SupportsNamespaces)) {
                return false;
            }
            SupportsNamespaces nsCatalog = (SupportsNamespaces) catalog;
            Namespace namespace = toNamespace(dbName);
            // The remote IF NOT EXISTS probe must exclude names hidden by dotted aliases.
            return nsCatalog.namespaceExists(namespace) && !hasDottedNamespaceAlias(nsCatalog, namespace, false);
        }

        @Override
        public List<String> listTableNames(String dbName) {
            Namespace ns = toNamespace(dbName);
            List<String> tableNames = catalog.listTables(ns).stream()
                    .map(TableIdentifier::name)
                    .collect(Collectors.toList());
            // iceberg's listTables also returns views, so subtract the view names when the catalog is a
            // (view-enabled) ViewCatalog — mirrors legacy IcebergMetadataOps.listTableNames.
            List<String> views = listViewNames(dbName);
            if (views.isEmpty()) {
                return tableNames;
            }
            return tableNames.stream()
                    .filter(name -> !views.contains(name))
                    .collect(Collectors.toList());
        }

        @Override
        public List<String> listViewNames(String dbName) {
            // Mirrors legacy IcebergMetadataOps.listViewNames: empty unless the catalog is a
            // (view-enabled) ViewCatalog. The auth wrapping / exception normalization is in
            // IcebergConnectorMetadata.listViewNames, keeping this a thin catalog delegation.
            if (!isViewCatalogEnabled()) {
                return Collections.emptyList();
            }
            return probeViews(() -> resolveViewCatalog().listViews(toNamespace(dbName)).stream()
                    .map(TableIdentifier::name)
                    .collect(Collectors.toList()), Collections.emptyList());
        }

        @Override
        public List<String> listRelationNames(String dbName) {
            LinkedHashSet<String> names = catalog.listTables(toNamespace(dbName)).stream()
                    .map(TableIdentifier::name)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            names.addAll(listViewNames(dbName));
            return new ArrayList<>(names);
        }

        @Override
        public boolean tableExists(String dbName, String tableName) {
            return catalog.tableExists(toTableIdentifier(dbName, tableName));
        }

        @Override
        public boolean viewExists(String dbName, String viewName) {
            // Mirrors legacy IcebergMetadataOps.viewExists: false unless the catalog is a
            // (view-enabled) ViewCatalog. Auth wrapping is in IcebergConnectorMetadata.viewExists.
            if (!isViewCatalogEnabled()) {
                return false;
            }
            return probeViews(() -> resolveViewCatalog().viewExists(toTableIdentifier(dbName, viewName)), false);
        }

        @Override
        public View loadView(String dbName, String viewName) {
            // Mirrors loadTable: a thin SDK delegation that returns the iceberg View. Requires a (view-enabled)
            // ViewCatalog; otherwise fails loud. The sql/dialect/column extraction lives in
            // IcebergConnectorMetadata.getViewDefinition (which holds the type-mapping flags this SDK-only seam
            // does not). Auth wrapping is in IcebergConnectorMetadata.getViewDefinition.
            if (!isViewCatalogEnabled()) {
                throw new DorisConnectorException("View is not supported with not view catalog.");
            }
            return resolveViewCatalog().loadView(toTableIdentifier(dbName, viewName));
        }

        @Override
        public void dropView(String dbName, String viewName) {
            // Mirrors legacy IcebergMetadataOps.performDropView: requires a (view-enabled) ViewCatalog;
            // otherwise fails loud. Auth wrapping is in IcebergConnectorMetadata.dropView.
            if (!isViewCatalogEnabled()) {
                throw new DorisConnectorException("Drop Iceberg view is not supported with not view catalog.");
            }
            resolveViewCatalog().dropView(toTableIdentifier(dbName, viewName));
        }

        @Override
        public Table loadTable(String dbName, String tableName) {
            return catalog.loadTable(toTableIdentifier(dbName, tableName));
        }

        @Override
        public <T> T withTable(String dbName, String tableName, Function<Table, T> operation) {
            Table table = loadTable(dbName, tableName);
            try {
                return operation.apply(table);
            } finally {
                tableCleanup.apply(table).run();
            }
        }

        @Override
        public void createDatabase(String dbName, Map<String, String> properties) {
            SupportsNamespaces nsCatalog = requireNamespaces();
            Namespace namespace = toNamespace(dbName);
            boolean ambiguous;
            try {
                ambiguous = hasDottedNamespaceAlias(nsCatalog, namespace, true);
            } catch (ForbiddenException forbidden) {
                // Creating in a child does not require permission to list the configured root on all REST servers.
                // Probe the possible aliases using exact paths and the same catalog identity before the write.
                ambiguous = hasDottedNamespaceAliasByExactPath(nsCatalog, namespace);
            }
            if (ambiguous) {
                throw new DorisConnectorException("Iceberg database '" + dbName
                        + "' is ambiguous because a namespace with a literal dot in a child level has the same name");
            }
            nsCatalog.createNamespace(namespace, properties);
        }

        @Override
        public void dropDatabase(String dbName) {
            requireNamespaces().dropNamespace(toNamespace(dbName));
        }

        @Override
        public void createTable(String dbName, String tableName, Schema schema, PartitionSpec partitionSpec,
                SortOrder sortOrder, Map<String, String> properties) {
            TableIdentifier id = toTableIdentifier(dbName, tableName);
            // Mirror legacy IcebergMetadataOps.performCreateTable: the buildTable path is only needed to
            // attach a sort order; otherwise the plain createTable overload is used.
            Table table;
            if (sortOrder != null && !sortOrder.isUnsorted()) {
                table = catalog.buildTable(id, schema)
                        .withPartitionSpec(partitionSpec)
                        .withProperties(properties)
                        .withSortOrder(sortOrder)
                        .create();
            } else {
                table = catalog.createTable(id, schema, partitionSpec, properties);
            }
            tableCleanup.apply(table).run();
        }

        @Override
        public void dropTable(String dbName, String tableName, boolean purge) {
            catalog.dropTable(toTableIdentifier(dbName, tableName), purge);
        }

        @Override
        public void renameTable(String dbName, String oldName, String newName) {
            catalog.renameTable(toTableIdentifier(dbName, oldName), toTableIdentifier(dbName, newName));
        }

        @Override
        public void setTableProperties(String dbName, String tableName, Map<String, String> properties) {
            withTable(dbName, tableName, table -> {
                UpdateProperties updateProperties = IcebergSpatialSchemaValidator.forDdl(table,
                        IcebergSpatialSchemaValidator.containsFormatProperty(properties)).updateProperties();
                properties.forEach(updateProperties::set);
                updateProperties.commit();
                return null;
            });
        }

        @Override
        public Optional<String> loadTableLocation(String dbName, String tableName) {
            return withTable(dbName, tableName, table -> {
                String location = table.location();
                return isBlank(location) ? Optional.empty() : Optional.of(location);
            });
        }

        @Override
        public Optional<String> loadNamespaceLocation(String dbName) {
            Map<String, String> metadata = requireNamespaces().loadNamespaceMetadata(toNamespace(dbName));
            String location = metadata.get(NAMESPACE_LOCATION_PROP);
            return isBlank(location) ? Optional.empty() : Optional.of(location);
        }

        @Override
        public void addColumn(String dbName, String tableName, IcebergColumnChange column,
                ConnectorColumnPosition position) {
            withTable(dbName, tableName, table -> {
                if (column.getType().isVariantType()) {
                    IcebergWriterHelper.validateVariantColumn(table, column.getName());
                }
                IcebergWriterHelper.validateNotRowLineageColumn(table, column.getName(), "add");
                IcebergNestedColumnEvolution.validateNoCaseInsensitiveSiblingCollision(
                        table.schema().asStruct(), "", column.getName(), null, "add");
                UpdateSchema updateSchema = IcebergSpatialSchemaValidator.forDdl(table,
                        IcebergSpatialSchemaValidator.containsSpatial(column.getType())).updateSchema();
                updateSchema.addColumn(column.getName(), column.getType(), column.getComment(),
                        column.getDefaultValue());
                applyPosition(updateSchema, position, column.getName());
                updateSchema.commit();
                return null;
            });
        }

        @Override
        public void addColumns(String dbName, String tableName, List<IcebergColumnChange> columns) {
            withTable(dbName, tableName, table -> {
                for (IcebergColumnChange column : columns) {
                    if (column.getType().isVariantType()) {
                        IcebergWriterHelper.validateVariantColumn(table, column.getName());
                    }
                    IcebergWriterHelper.validateNotRowLineageColumn(table, column.getName(), "add");
                }
                IcebergNestedColumnEvolution.validateNoCaseInsensitiveTopLevelCollisions(table.schema(), columns);
                UpdateSchema updateSchema = IcebergSpatialSchemaValidator.forDdl(table,
                        columns.stream().anyMatch(column ->
                                IcebergSpatialSchemaValidator.containsSpatial(column.getType()))).updateSchema();
                for (IcebergColumnChange column : columns) {
                    updateSchema.addColumn(column.getName(), column.getType(), column.getComment(),
                            column.getDefaultValue());
                }
                updateSchema.commit();
                return null;
            });
        }

        @Override
        public void dropColumn(String dbName, String tableName, String columnName) {
            withTable(dbName, tableName, table -> {
                IcebergNestedColumnEvolution.dropTopLevelColumn(table, columnName);
                return null;
            });
        }

        @Override
        public void renameColumn(String dbName, String tableName, String oldName, String newName) {
            withTable(dbName, tableName, table -> {
                IcebergWriterHelper.validateNotRowLineageColumn(table, newName, "rename to");
                IcebergNestedColumnEvolution.renameTopLevelColumn(table, oldName, newName);
                return null;
            });
        }

        @Override
        public void modifyColumn(String dbName, String tableName, IcebergColumnChange column,
                boolean nullableSpecified, boolean commentSpecified, ConnectorColumnPosition position) {
            withTable(dbName, tableName, table -> {
                Schema schema = table.schema();
                Types.NestedField current = IcebergNestedColumnEvolution.findTopLevelField(
                        schema, column.getName());
                if (current == null) {
                    throw new DorisConnectorException("Column " + column.getName() + " does not exist");
                }
                // Iceberg update paths are case-sensitive, so stage every change with the persisted spelling.
                String currentName = current.name();
                // Iceberg can widen required -> optional but never optional -> required (existing data may hold
                // nulls), so a NOT NULL request on an already-nullable column fails loud — legacy parity
                // (IcebergMetadataOps.validateForModifyColumn / validateForModifyComplexColumn).
                if (current.isOptional() && !column.isNullable()) {
                    throw new DorisConnectorException(
                            "Can not change nullable column " + column.getName() + " to not null");
                }
                UpdateSchema updateSchema = IcebergSpatialSchemaValidator.forDdl(table,
                        IcebergSpatialSchemaValidator.containsSpatial(column.getType())).updateSchema();
                Type newType = column.getType();
                // #65329 omit-preserves: an omitted COMMENT keeps the field's current doc rather than clearing it
                // (mirror of IcebergNestedColumnEvolution.modifyColumn / legacy IcebergMetadataOps).
                String targetComment = commentSpecified ? column.getComment() : current.doc();
                if (current.type().isVariantType() != newType.isVariantType()) {
                    throw new DorisConnectorException("Cannot change column type involving Iceberg VARIANT: "
                            + column.getName() + ": " + current.type() + " -> " + newType);
                }
                if (newType.isVariantType()) {
                    // A VARIANT modify changes only metadata, so it does not check the file format: an existing
                    // v3 ORC table can hold a VARIANT column although Doris writes VARIANT values only to Parquet.
                    if (!Objects.equals(current.doc(), targetComment)) {
                        updateSchema.updateColumnDoc(currentName, targetComment);
                    }
                } else if (newType.isPrimitiveType()) {
                    // Reject a complex -> primitive change with a clean message before iceberg's updateColumn leaks
                    // a raw type-diff error — parity with IcebergNestedColumnEvolution.modifyColumn / legacy
                    // IcebergMetadataOps (symmetric with the non-complex -> complex guard below).
                    if (!current.type().isPrimitiveType()) {
                        throw new DorisConnectorException("Modify column type from complex to primitive is not"
                                + " supported: " + column.getName());
                    }
                    updateSchema.updateColumn(currentName, newType.asPrimitiveType(), targetComment);
                } else {
                    // A complex (STRUCT/ARRAY/MAP) modify diffs the new type against the current one field-by-field
                    // (IcebergComplexTypeDiff); the top-level column doc is updated separately, as in legacy.
                    if (current.type().isPrimitiveType()) {
                        throw new DorisConnectorException("Modify column type from non-complex to complex is not"
                                + " supported: " + column.getName());
                    }
                    IcebergComplexTypeDiff.apply(updateSchema, currentName, current.type(), newType,
                            column.getSourceType());
                    if (!Objects.equals(current.doc(), targetComment)) {
                        updateSchema.updateColumnDoc(currentName, targetComment);
                    }
                }
                // #65329: only an explicit NULL widens the column; an omitted NULL keeps it required.
                if (nullableSpecified && column.isNullable()) {
                    updateSchema.makeColumnOptional(currentName);
                }
                IcebergNestedColumnEvolution.applyTopLevelPosition(
                        updateSchema, position, currentName, schema, "modify");
                updateSchema.commit();
                return null;
            });
        }

        @Override
        public void reorderColumns(String dbName, String tableName, List<String> newOrder) {
            withTable(dbName, tableName, table -> {
                UpdateSchema updateSchema = table.updateSchema();
                updateSchema.moveFirst(newOrder.get(0));
                for (int i = 1; i < newOrder.size(); i++) {
                    updateSchema.moveAfter(newOrder.get(i), newOrder.get(i - 1));
                }
                updateSchema.commit();
                return null;
            });
        }

        @Override
        public void createOrReplaceBranch(String dbName, String tableName, BranchChange branch) {
            withTable(dbName, tableName, icebergTable -> {
                String branchName = branch.getName();
                if (branchName == null || branchName.trim().isEmpty()) {
                    throw new DorisConnectorException("Branch name cannot be empty");
                }
                Long snapshotId = resolveSnapshotId(branch.getSnapshotId(), icebergTable);
                boolean refExists = icebergTable.refs().get(branchName) != null;
                ManageSnapshots manageSnapshots = icebergTable.manageSnapshots();
                if (branch.isCreate() && branch.isReplace() && !refExists) {
                    createBranch(manageSnapshots, branchName, snapshotId);
                } else if (branch.isReplace()) {
                    if (snapshotId == null) {
                        throw new DorisConnectorException("Cannot complete replace branch operation on "
                                + icebergTable.name() + " , main has no snapshot");
                    }
                    manageSnapshots.replaceBranch(branchName, snapshotId);
                } else {
                    if (refExists && branch.isIfNotExists()) {
                        return null;
                    }
                    createBranch(manageSnapshots, branchName, snapshotId);
                }
                if (branch.getMaxSnapshotAgeMs() != null) {
                    manageSnapshots.setMaxSnapshotAgeMs(branchName, branch.getMaxSnapshotAgeMs());
                }
                if (branch.getMinSnapshotsToKeep() != null) {
                    manageSnapshots.setMinSnapshotsToKeep(branchName, branch.getMinSnapshotsToKeep());
                }
                if (branch.getMaxRefAgeMs() != null) {
                    manageSnapshots.setMaxRefAgeMs(branchName, branch.getMaxRefAgeMs());
                }
                manageSnapshots.commit();
                return null;
            });
        }

        @Override
        public void createOrReplaceTag(String dbName, String tableName, TagChange tag) {
            withTable(dbName, tableName, icebergTable -> {
                Long snapshotId = resolveSnapshotId(tag.getSnapshotId(), icebergTable);
                if (snapshotId == null) {
                    // Creating a tag on an empty table is not allowed (legacy parity, incl. legacy message text).
                    throw new DorisConnectorException("Cannot complete replace branch operation on "
                            + icebergTable.name() + " , main has no snapshot");
                }
                String tagName = tag.getName();
                if (tagName == null || tagName.trim().isEmpty()) {
                    throw new DorisConnectorException("Tag name cannot be empty");
                }
                boolean refExists = icebergTable.refs().get(tagName) != null;
                ManageSnapshots manageSnapshots = icebergTable.manageSnapshots();
                if (tag.isCreate() && tag.isReplace() && !refExists) {
                    manageSnapshots.createTag(tagName, snapshotId);
                } else if (tag.isReplace()) {
                    manageSnapshots.replaceTag(tagName, snapshotId);
                } else {
                    if (refExists && tag.isIfNotExists()) {
                        return null;
                    }
                    manageSnapshots.createTag(tagName, snapshotId);
                }
                if (tag.getMaxRefAgeMs() != null) {
                    manageSnapshots.setMaxRefAgeMs(tagName, tag.getMaxRefAgeMs());
                }
                manageSnapshots.commit();
                return null;
            });
        }

        @Override
        public void dropBranch(String dbName, String tableName, DropRefChange branch) {
            withTable(dbName, tableName, icebergTable -> {
                SnapshotRef ref = icebergTable.refs().get(branch.getName());
                if (ref != null || !branch.isIfExists()) {
                    icebergTable.manageSnapshots().removeBranch(branch.getName()).commit();
                }
                return null;
            });
        }

        @Override
        public void dropTag(String dbName, String tableName, DropRefChange tag) {
            withTable(dbName, tableName, icebergTable -> {
                SnapshotRef ref = icebergTable.refs().get(tag.getName());
                if (ref != null || !tag.isIfExists()) {
                    icebergTable.manageSnapshots().removeTag(tag.getName()).commit();
                }
                return null;
            });
        }

        /** The explicit snapshot id, else the table's current snapshot id, else {@code null} (empty table). */
        private static Long resolveSnapshotId(Long explicitSnapshotId, Table icebergTable) {
            if (explicitSnapshotId != null) {
                return explicitSnapshotId;
            }
            Snapshot current = icebergTable.currentSnapshot();
            return current == null ? null : current.snapshotId();
        }

        /** {@code createBranch(name)} when no snapshot is pinned, else {@code createBranch(name, id)}. */
        private static void createBranch(ManageSnapshots manageSnapshots, String branchName, Long snapshotId) {
            if (snapshotId == null) {
                manageSnapshots.createBranch(branchName);
            } else {
                manageSnapshots.createBranch(branchName, snapshotId);
            }
        }

        @Override
        public void addPartitionField(String dbName, String tableName, PartitionFieldChange change) {
            withTable(dbName, tableName, table -> {
                UpdatePartitionSpec updateSpec = table.updateSpec();
                Term transform = getTransform(change.getTransformName(), change.getColumnName(),
                        change.getTransformArg());
                // A non-null partitionFieldName is the AS alias (mirroring IcebergMetadataOps.addPartitionField).
                if (change.getPartitionFieldName() != null) {
                    updateSpec.addField(change.getPartitionFieldName(), transform);
                } else {
                    updateSpec.addField(transform);
                }
                updateSpec.commit();
                return null;
            });
        }

        @Override
        public void dropPartitionField(String dbName, String tableName, PartitionFieldChange change) {
            withTable(dbName, tableName, table -> {
                UpdatePartitionSpec updateSpec = table.updateSpec();
                // Remove by field name when given, else by the transform that identifies the field (legacy parity).
                if (change.getPartitionFieldName() != null) {
                    updateSpec.removeField(change.getPartitionFieldName());
                } else {
                    Term transform = getTransform(change.getTransformName(), change.getColumnName(),
                            change.getTransformArg());
                    updateSpec.removeField(transform);
                }
                updateSpec.commit();
                return null;
            });
        }

        @Override
        public void replacePartitionField(String dbName, String tableName, PartitionFieldChange change) {
            withTable(dbName, tableName, table -> {
                UpdatePartitionSpec updateSpec = table.updateSpec();
                // Remove the old field first, then add the new one — both in one spec update (legacy parity).
                if (change.getOldPartitionFieldName() != null) {
                    updateSpec.removeField(change.getOldPartitionFieldName());
                } else {
                    Term oldTransform = getTransform(change.getOldTransformName(), change.getOldColumnName(),
                            change.getOldTransformArg());
                    updateSpec.removeField(oldTransform);
                }
                Term newTransform = getTransform(change.getTransformName(), change.getColumnName(),
                        change.getTransformArg());
                if (change.getPartitionFieldName() != null) {
                    updateSpec.addField(change.getPartitionFieldName(), newTransform);
                } else {
                    updateSpec.addField(newTransform);
                }
                updateSpec.commit();
                return null;
            });
        }

        /**
         * Builds an iceberg partition {@link Term} from a neutral transform spec, mirroring legacy
         * {@code IcebergMetadataOps.getTransform}: a {@code null} transform name is identity ({@code ref}),
         * {@code bucket}/{@code truncate} require a width, and {@code year}/{@code month}/{@code day}/
         * {@code hour} take none. An unknown transform fails loud.
         */
        private static Term getTransform(String transformName, String columnName, Integer transformArg) {
            if (columnName == null) {
                throw new DorisConnectorException("Column name is required for partition transform");
            }
            if (transformName == null) {
                return Expressions.ref(columnName);
            }
            switch (transformName.toLowerCase(Locale.ROOT)) {
                case "bucket":
                    if (transformArg == null) {
                        throw new DorisConnectorException("Bucket transform requires a bucket count argument");
                    }
                    return Expressions.bucket(columnName, transformArg);
                case "truncate":
                    if (transformArg == null) {
                        throw new DorisConnectorException("Truncate transform requires a width argument");
                    }
                    return Expressions.truncate(columnName, transformArg);
                case "year":
                    return Expressions.year(columnName);
                case "month":
                    return Expressions.month(columnName);
                case "day":
                    return Expressions.day(columnName);
                case "hour":
                    return Expressions.hour(columnName);
                default:
                    throw new DorisConnectorException("Unsupported partition transform: " + transformName);
            }
        }

        /** Applies the (nullable) position to a not-yet-committed schema update: FIRST / AFTER / no-op. */
        private void applyPosition(UpdateSchema updateSchema, ConnectorColumnPosition position,
                String columnName) {
            if (position == null) {
                return;
            }
            if (position.isFirst()) {
                updateSchema.moveFirst(columnName);
            } else {
                updateSchema.moveAfter(columnName, position.getAfterColumn());
            }
        }

        /** The catalog as a {@link SupportsNamespaces}, or a fail-loud error (legacy cast unconditionally). */
        private SupportsNamespaces requireNamespaces() {
            if (!(catalog instanceof SupportsNamespaces)) {
                throw new DorisConnectorException("Iceberg catalog does not support databases (namespaces)");
            }
            return (SupportsNamespaces) catalog;
        }

        private <T> T probeViews(Supplier<T> probe, T noViews) {
            try {
                return probe.get();
            } catch (UnsupportedOperationException e) {
                // JdbcCatalog implements ViewCatalog even for V0, which cannot store views. The SDK
                // rejects these probes before SQL; do not require a V1 migration merely to read tables.
                if (resolveViewCatalog() instanceof JdbcCatalog) {
                    return noViews;
                }
                throw e;
            }
        }

        /** View filtering is on iff a view catalog is resolvable and (for REST) views are enabled. */
        private boolean isViewCatalogEnabled() {
            if (resolveViewCatalog() == null) {
                return false;
            }
            return !restFlavor || viewEnabled;
        }

        /**
         * The view catalog to route view ops through: the explicitly-injected one (the session=user per-request
         * {@code asViewCatalog(ctx)}), else the backing catalog itself when it implements {@link ViewCatalog}
         * (the shared RESTCatalog path). {@code null} when the catalog has no view facet.
         */
        private ViewCatalog resolveViewCatalog() {
            if (viewCatalog != null) {
                return viewCatalog;
            }
            return catalog instanceof ViewCatalog ? (ViewCatalog) catalog : null;
        }

        /** The root namespace to start database listing from: the external-catalog level, else empty. */
        private Namespace rootNamespace() {
            return externalCatalogName.map(Namespace::of).orElseGet(Namespace::empty);
        }

        /**
         * Inverts database discovery: rooted direct children have relative names, while rooted nested
         * names already include the root. Unrooted names retain their existing dotted parsing.
         */
        private Namespace toNamespace(String dbName) {
            if (!externalCatalogName.isPresent()) {
                return Namespace.of(Splitter.on('.').omitEmptyStrings().trimResults().splitToList(dbName)
                        .toArray(new String[0]));
            }
            String root = externalCatalogName.get();
            if (!usesNestedNamespaces()) {
                return Namespace.of(root, dbName);
            }
            String prefix = root + ".";
            if (!dbName.startsWith(prefix)) {
                throw new DorisConnectorException("Iceberg database '" + dbName
                        + "' must be under the configured namespace root '" + root
                        + "' when nested namespaces are enabled");
            }
            // Remove the known root before splitting so a dot inside the root stays in one level.
            // Preserve child levels exactly as returned by discovery, including whitespace.
            List<String> levels = new ArrayList<>();
            levels.add(root);
            levels.addAll(Splitter.on('.').splitToList(dbName.substring(prefix.length())));
            return Namespace.of(levels.toArray(new String[0]));
        }

        @Override
        public boolean supportsHmsRelations() {
            return catalog instanceof HiveCatalog;
        }

        @Override
        public boolean hmsLockEnabled() {
            // The configuration HiveCatalog hands to each view's operations, which read the switch from it with the
            // same default (HiveViewOperations.hiveLockEnabled).
            return ((HiveCatalog) catalog).getConf().getBoolean(ConfigProperties.LOCK_HIVE_ENABLED, true);
        }

        @Override
        public Optional<HmsTableInfo> hmsRelation(String dbName, String name) {
            try {
                return Optional.of(ThriftHmsClient.toTableInfo(IcebergHmsClientPool.clients((HiveCatalog) catalog)
                        .run(client -> client.getTable(dbName, name), true), HmsTypeMapping.Options.DEFAULT));
            } catch (NoSuchObjectException e) {
                return Optional.empty();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DorisConnectorException("Interrupted reading HMS relation " + dbName + "." + name, e);
            } catch (shade.doris.hive.org.apache.thrift.TException e) {
                throw new DorisConnectorException("Failed to read HMS relation " + dbName + "." + name, e);
            }
        }

        /**
         * Lists the views once, where Iceberg's own {@code listViews} and a separate Hive-view pass would each fetch
         * every entry: objects are fetched in batches of {@link #HMS_VIEW_BATCH_SIZE}, as Iceberg does, and only
         * their markers are read. Iceberg views follow {@code HiveCatalog.listViews}; a malformed one is listed and
         * fails when it is opened, not the listing.
         */
        @Override
        public List<String> hmsViewNames(String dbName) {
            boolean icebergViews = isViewCatalogEnabled();
            try {
                return IcebergHmsClientPool.clients((HiveCatalog) catalog).run(client -> {
                    List<String> names = client.getTables(dbName, ".*", TableType.VIRTUAL_VIEW);
                    List<String> views = new ArrayList<>();
                    for (int start = 0; start < names.size(); start += HMS_VIEW_BATCH_SIZE) {
                        List<String> batch = names.subList(start, Math.min(start + HMS_VIEW_BATCH_SIZE, names.size()));
                        for (org.apache.hadoop.hive.metastore.api.Table table
                                : client.getTableObjectsByName(dbName, batch)) {
                            if (HmsTableInfo.isMarkedHiveView(table.getTableType(), table.getParameters())
                                    || (icebergViews && HmsTableInfo.isMarkedIcebergView(
                                            table.getTableType(), table.getParameters()))) {
                                views.add(table.getTableName());
                            }
                        }
                    }
                    return views;
                }, true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DorisConnectorException("Interrupted listing HMS views in " + dbName, e);
            } catch (shade.doris.hive.org.apache.thrift.TException e) {
                throw new DorisConnectorException("Failed to list HMS views in " + dbName, e);
            }
        }

        @Override
        public List<String> hmsRelationNames(String dbName) {
            LinkedHashSet<String> names = catalog.listTables(toNamespace(dbName)).stream()
                    .map(TableIdentifier::name)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            names.addAll(hmsViewNames(dbName));
            return new ArrayList<>(names);
        }

        @Override
        public List<String> viewNamespace(String dbName) {
            return Arrays.asList(toNamespace(dbName).levels());
        }

        @Override
        public String viewDatabaseName(Namespace namespace) {
            if (externalCatalogName.isPresent()) {
                if (namespace.length() < 2 || !externalCatalogName.get().equals(namespace.level(0))) {
                    return "";
                }
                if (!usesNestedNamespaces()) {
                    return namespace.length() == 2 ? namespace.level(1) : "";
                }
            }
            String database = namespace.toString();
            // Reject a name that would resolve to a different set of levels.
            return namespace.equals(toNamespace(database)) ? database : "";
        }

        @Override
        public String viewBackendCatalog() {
            return catalog.name();
        }

        private TableIdentifier toTableIdentifier(String dbName, String tableName) {
            return TableIdentifier.of(toNamespace(dbName), tableName);
        }

        private static boolean isBlank(String s) {
            return s == null || s.trim().isEmpty();
        }

        @Override
        public void close() throws IOException {
            if (catalog instanceof java.io.Closeable) {
                ((java.io.Closeable) catalog).close();
            }
        }
    }
}
