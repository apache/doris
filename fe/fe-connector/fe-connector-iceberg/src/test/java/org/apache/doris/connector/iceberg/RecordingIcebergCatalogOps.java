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
import org.apache.doris.connector.spi.ddl.BranchChange;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.DropRefChange;
import org.apache.doris.connector.spi.ddl.PartitionFieldChange;
import org.apache.doris.connector.spi.ddl.TagChange;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.view.View;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Hand-written recording fake for {@link IcebergCatalogOps} (no Mockito), mirroring the paimon
 * connector's {@code RecordingPaimonCatalogOps}.
 *
 * <p>Records an ordered call log, returns configurable fixed data, and can be told that a table
 * does not exist ({@link #tableExists} returns the canned {@link #tableExists} boolean) or that
 * {@link #loadTable} should fail (via {@link #throwOnLoadTable}). Because the seam fully covers
 * every remote call {@link IcebergConnectorMetadata} makes, the metadata under test is built with
 * a {@code null} real Catalog — the test stays entirely offline.
 */
final class RecordingIcebergCatalogOps implements IcebergCatalogOps {

    final List<String> log = new ArrayList<>();

    /** Canned database (namespace) names returned by {@link #listDatabaseNames()}. */
    List<String> databases = new ArrayList<>();
    /** Canned table names returned by {@link #listTableNames(String)}. */
    List<String> tables = new ArrayList<>();
    /** Canned view names returned by {@link #listViewNames(String)}. */
    List<String> views = new ArrayList<>();
    /** Canned existence answer for {@link #databaseExists(String)}. */
    boolean databaseExists;
    /** Canned existence answer for {@link #tableExists(String, String)}. */
    boolean tableExists;
    /** Optional exact failure thrown by {@link #tableExists(String, String)}. */
    RuntimeException tableExistsFailure;
    /** Canned existence answer for {@link #viewExists(String, String)}. */
    boolean viewExists;
    /** Canned SDK view returned by {@link #loadView(String, String)}. */
    View view;
    /** HMS entries by name, for an Iceberg HMS catalog; {@code null} for any other catalog type. */
    Map<String, HmsTableInfo> hmsRelations;
    /** Canned answer of {@link #hmsViewNames(String)}. */
    List<String> hmsViews = new ArrayList<>();
    /** Canned answer of {@link #hmsLockEnabled()}: Iceberg's default, the metastore lock on. */
    boolean hmsLockEnabled = true;
    RuntimeException loadViewFailure;
    /** The (dbName, viewName) the metadata layer passed to the most recent {@link #loadView}. */
    String lastLoadViewDb;
    String lastLoadViewName;
    /** The (dbName, viewName) the metadata layer passed to the most recent {@link #dropView}. */
    String lastDropViewDb;
    String lastDropViewName;
    /** Canned table returned by {@link #loadTable(String, String)}. */
    Table table;
    /** When set, {@link #loadTable(String, String)} throws instead of returning {@link #table}. */
    boolean throwOnLoadTable;
    /** Optional exact failure thrown by {@link #loadTable(String, String)}. */
    RuntimeException loadTableFailure;
    /** Bounded-table lifecycle hooks used to assert cleanup and catalog-lease ordering. */
    int tableCleanupCount;
    Runnable beforeTableOperation;
    Runnable onTableCleanup;
    /** When set, {@link #loadTable(String, String)} throws {@link NoSuchTableException} (concurrent-drop race). */
    boolean throwNoSuchTableOnLoadTable;
    /**
     * When set, the namespace-scoped reads/drops ({@link #loadNamespaceLocation}, {@link #listTableNames},
     * {@link #dropDatabase}) throw {@link NoSuchNamespaceException}, simulating a namespace whose remote side
     * was deleted out-of-band while the FE cache still holds it.
     */
    boolean throwNoSuchNamespace;

    /** The (dbName, tableName) the metadata layer passed to the most recent {@link #loadTable}. */
    String lastLoadDb;
    String lastLoadTable;
    /** The (dbName, tableName) the metadata layer passed to the most recent {@link #tableExists}. */
    String lastExistsDb;
    String lastExistsTable;

    // ---- DDL write recording (B1) ----
    String lastCreateDb;
    Map<String, String> lastCreateDbProps;
    String lastDropDb;
    String lastCreateTableDb;
    String lastCreateTableName;
    Schema lastCreateSchema;
    PartitionSpec lastCreateSpec;
    SortOrder lastCreateSortOrder;
    Map<String, String> lastCreateProps;
    String lastDropTableDb;
    String lastDropTableName;
    boolean lastDropPurge;
    RuntimeException dropTableFailure;
    String lastRenameTableDb;
    String lastRenameTableOld;
    String lastRenameTableNew;
    String lastSetPropertiesDb;
    String lastSetPropertiesTable;
    Map<String, String> lastSetProperties;
    /** Canned location answers for the load-before-drop helpers (default: absent). */
    Optional<String> tableLocation = Optional.empty();
    Optional<String> namespaceLocation = Optional.empty();

    // ---- Column-evolution write recording (B2) ----
    IcebergColumnChange lastAddColumn;
    ConnectorColumnPosition lastAddColumnPos;
    List<IcebergColumnChange> lastAddColumns;
    String lastDropColumn;
    String lastRenameColumnOld;
    String lastRenameColumnNew;
    IcebergColumnChange lastModifyColumn;
    boolean lastModifyNullableSpecified;
    boolean lastModifyCommentSpecified;
    ConnectorColumnPosition lastModifyColumnPos;
    List<String> lastReorder;

    // ---- Branch / tag write recording (B4) ----
    String lastBranchTagDb;
    String lastBranchTagTable;
    BranchChange lastBranch;
    TagChange lastTag;
    DropRefChange lastDropBranch;
    DropRefChange lastDropTag;

    // ---- Partition-evolution write recording (B5) ----
    String lastPartitionFieldDb;
    String lastPartitionFieldTable;
    PartitionFieldChange lastAddPartitionField;
    PartitionFieldChange lastDropPartitionField;
    PartitionFieldChange lastReplacePartitionField;

    @Override
    public List<String> listDatabaseNames() {
        log.add("listDatabaseNames");
        return databases;
    }

    @Override
    public boolean databaseExists(String dbName) {
        log.add("databaseExists:" + dbName);
        return databaseExists;
    }

    @Override
    public List<String> listTableNames(String dbName) {
        log.add("listTableNames:" + dbName);
        if (throwNoSuchNamespace) {
            throw new NoSuchNamespaceException("simulated missing namespace %s", dbName);
        }
        return tables;
    }

    @Override
    public boolean tableExists(String dbName, String tableName) {
        log.add("tableExists:" + dbName + "." + tableName);
        lastExistsDb = dbName;
        lastExistsTable = tableName;
        if (tableExistsFailure != null) {
            throw tableExistsFailure;
        }
        return tableExists;
    }

    @Override
    public List<String> listViewNames(String dbName) {
        log.add("listViewNames:" + dbName);
        return views;
    }

    @Override
    public boolean viewExists(String dbName, String viewName) {
        log.add("viewExists:" + dbName + "." + viewName);
        return viewExists;
    }

    @Override
    public View loadView(String dbName, String viewName) {
        if (loadViewFailure != null) {
            throw loadViewFailure;
        }
        log.add("loadView:" + dbName + "." + viewName);
        lastLoadViewDb = dbName;
        lastLoadViewName = viewName;
        return view;
    }

    @Override
    public boolean supportsHmsRelations() {
        return hmsRelations != null;
    }

    @Override
    public Optional<HmsTableInfo> hmsRelation(String dbName, String name) {
        log.add("hmsRelation:" + dbName + "." + name);
        return Optional.ofNullable(hmsRelations.get(name));
    }

    @Override
    public boolean hmsLockEnabled() {
        return hmsLockEnabled;
    }

    @Override
    public List<String> hmsViewNames(String dbName) {
        log.add("hmsViewNames:" + dbName);
        return hmsViews;
    }

    @Override
    public List<String> hmsRelationNames(String dbName) {
        log.add("hmsRelationNames:" + dbName);
        List<String> names = new ArrayList<>(tables);
        names.addAll(hmsViews);
        return names;
    }

    @Override
    public void dropView(String dbName, String viewName) {
        log.add("dropView:" + dbName + "." + viewName);
        lastDropViewDb = dbName;
        lastDropViewName = viewName;
    }

    @Override
    public Table loadTable(String dbName, String tableName) {
        log.add("loadTable:" + dbName + "." + tableName);
        lastLoadDb = dbName;
        lastLoadTable = tableName;
        if (throwNoSuchTableOnLoadTable) {
            throw new NoSuchTableException("simulated missing table %s.%s", dbName, tableName);
        }
        if (loadTableFailure != null) {
            throw loadTableFailure;
        }
        if (throwOnLoadTable) {
            throw new RuntimeException("simulated loadTable failure for " + dbName + "." + tableName);
        }
        return table;
    }

    @Override
    public <T> T withTable(String dbName, String tableName, Function<Table, T> operation) {
        Table loaded = loadTable(dbName, tableName);
        try {
            if (beforeTableOperation != null) {
                beforeTableOperation.run();
            }
            return operation.apply(loaded);
        } finally {
            tableCleanupCount++;
            if (onTableCleanup != null) {
                onTableCleanup.run();
            }
        }
    }

    @Override
    public void createDatabase(String dbName, Map<String, String> properties) {
        log.add("createDatabase:" + dbName);
        lastCreateDb = dbName;
        lastCreateDbProps = properties;
    }

    @Override
    public void dropDatabase(String dbName) {
        log.add("dropDatabase:" + dbName);
        if (throwNoSuchNamespace) {
            throw new NoSuchNamespaceException("simulated missing namespace %s", dbName);
        }
        lastDropDb = dbName;
    }

    @Override
    public void createTable(String dbName, String tableName, Schema schema, PartitionSpec partitionSpec,
            SortOrder sortOrder, Map<String, String> properties) {
        log.add("createTable:" + dbName + "." + tableName);
        lastCreateTableDb = dbName;
        lastCreateTableName = tableName;
        lastCreateSchema = schema;
        lastCreateSpec = partitionSpec;
        lastCreateSortOrder = sortOrder;
        lastCreateProps = properties;
    }

    @Override
    public void dropTable(String dbName, String tableName, boolean purge) {
        log.add("dropTable:" + dbName + "." + tableName + ":purge=" + purge);
        lastDropTableDb = dbName;
        lastDropTableName = tableName;
        lastDropPurge = purge;
        if (dropTableFailure != null) {
            throw dropTableFailure;
        }
    }

    @Override
    public void renameTable(String dbName, String oldName, String newName) {
        log.add("renameTable:" + dbName + "." + oldName + "->" + newName);
        lastRenameTableDb = dbName;
        lastRenameTableOld = oldName;
        lastRenameTableNew = newName;
    }

    @Override
    public void setTableProperties(String dbName, String tableName, Map<String, String> properties) {
        log.add("setTableProperties:" + dbName + "." + tableName + ":" + properties);
        lastSetPropertiesDb = dbName;
        lastSetPropertiesTable = tableName;
        lastSetProperties = properties;
    }

    @Override
    public Optional<String> loadTableLocation(String dbName, String tableName) {
        log.add("loadTableLocation:" + dbName + "." + tableName);
        return tableLocation;
    }

    @Override
    public Optional<String> loadNamespaceLocation(String dbName) {
        log.add("loadNamespaceLocation:" + dbName);
        if (throwNoSuchNamespace) {
            throw new NoSuchNamespaceException("simulated missing namespace %s", dbName);
        }
        return namespaceLocation;
    }

    @Override
    public void addColumn(String dbName, String tableName, IcebergColumnChange column,
            ConnectorColumnPosition position) {
        log.add("addColumn:" + dbName + "." + tableName + ":" + column.getName());
        lastAddColumn = column;
        lastAddColumnPos = position;
    }

    @Override
    public void addColumns(String dbName, String tableName, List<IcebergColumnChange> columns) {
        log.add("addColumns:" + dbName + "." + tableName + ":" + columns.size());
        lastAddColumns = columns;
    }

    @Override
    public void dropColumn(String dbName, String tableName, String columnName) {
        log.add("dropColumn:" + dbName + "." + tableName + ":" + columnName);
        lastDropColumn = columnName;
    }

    @Override
    public void renameColumn(String dbName, String tableName, String oldName, String newName) {
        log.add("renameColumn:" + dbName + "." + tableName + ":" + oldName + "->" + newName);
        lastRenameColumnOld = oldName;
        lastRenameColumnNew = newName;
    }

    @Override
    public void modifyColumn(String dbName, String tableName, IcebergColumnChange column,
            boolean nullableSpecified, boolean commentSpecified, ConnectorColumnPosition position) {
        log.add("modifyColumn:" + dbName + "." + tableName + ":" + column.getName());
        lastModifyColumn = column;
        lastModifyNullableSpecified = nullableSpecified;
        lastModifyCommentSpecified = commentSpecified;
        lastModifyColumnPos = position;
    }

    @Override
    public void reorderColumns(String dbName, String tableName, List<String> newOrder) {
        log.add("reorderColumns:" + dbName + "." + tableName + ":" + newOrder);
        lastReorder = newOrder;
    }

    @Override
    public void createOrReplaceBranch(String dbName, String tableName, BranchChange branch) {
        log.add("createOrReplaceBranch:" + dbName + "." + tableName + ":" + branch.getName());
        lastBranchTagDb = dbName;
        lastBranchTagTable = tableName;
        lastBranch = branch;
    }

    @Override
    public void createOrReplaceTag(String dbName, String tableName, TagChange tag) {
        log.add("createOrReplaceTag:" + dbName + "." + tableName + ":" + tag.getName());
        lastBranchTagDb = dbName;
        lastBranchTagTable = tableName;
        lastTag = tag;
    }

    @Override
    public void dropBranch(String dbName, String tableName, DropRefChange branch) {
        log.add("dropBranch:" + dbName + "." + tableName + ":" + branch.getName());
        lastBranchTagDb = dbName;
        lastBranchTagTable = tableName;
        lastDropBranch = branch;
    }

    @Override
    public void dropTag(String dbName, String tableName, DropRefChange tag) {
        log.add("dropTag:" + dbName + "." + tableName + ":" + tag.getName());
        lastBranchTagDb = dbName;
        lastBranchTagTable = tableName;
        lastDropTag = tag;
    }

    @Override
    public void addPartitionField(String dbName, String tableName, PartitionFieldChange change) {
        log.add("addPartitionField:" + dbName + "." + tableName + ":" + change.getColumnName());
        lastPartitionFieldDb = dbName;
        lastPartitionFieldTable = tableName;
        lastAddPartitionField = change;
    }

    @Override
    public void dropPartitionField(String dbName, String tableName, PartitionFieldChange change) {
        log.add("dropPartitionField:" + dbName + "." + tableName + ":" + change.getPartitionFieldName());
        lastPartitionFieldDb = dbName;
        lastPartitionFieldTable = tableName;
        lastDropPartitionField = change;
    }

    @Override
    public void replacePartitionField(String dbName, String tableName, PartitionFieldChange change) {
        log.add("replacePartitionField:" + dbName + "." + tableName + ":" + change.getColumnName());
        lastPartitionFieldDb = dbName;
        lastPartitionFieldTable = tableName;
        lastReplacePartitionField = change;
    }

    @Override
    public void close() {
        log.add("close");
    }
}
