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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TMetaScanRange;
import org.apache.doris.thrift.TMetadataType;
import org.apache.doris.thrift.TPartitionValuesMetadataParams;
import org.apache.doris.thrift.TPartitionValuesSnapshot;
import org.apache.doris.thrift.TTypeDesc;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The Implement of table valued function
 * partition_values("catalog"="ctl1", "database" = "db1","table" = "table1").
 */
public class PartitionValuesTableValuedFunction extends MetadataTableValuedFunction {
    private static final Logger LOG = LogManager.getLogger(PartitionValuesTableValuedFunction.class);

    public static final String NAME = "partition_values";

    public static final String CATALOG = "catalog";
    public static final String DB = "database";
    public static final String TABLE = "table";

    private static final ImmutableSet<String> PROPERTIES_SET = ImmutableSet.of(CATALOG, DB, TABLE);

    private final String catalogName;
    private final String databaseName;
    private final String tableName;
    private final PluginDrivenExternalTable table;
    private Optional<TPartitionValuesSnapshot> partitionSnapshot = Optional.empty();
    private List<Column> schema;

    public PartitionValuesTableValuedFunction(Map<String, String> params) throws AnalysisException {
        Map<String, String> validParams = Maps.newHashMap();
        for (String key : params.keySet()) {
            if (!PROPERTIES_SET.contains(key.toLowerCase())) {
                throw new AnalysisException("'" + key + "' is invalid property");
            }
            // check ctl, db, tbl
            validParams.put(key.toLowerCase(), params.get(key));
        }
        String catalogName = validParams.get(CATALOG);
        String dbName = validParams.get(DB);
        String tableName = validParams.get(TABLE);
        if (StringUtils.isEmpty(catalogName) || StringUtils.isEmpty(dbName) || StringUtils.isEmpty(tableName)) {
            throw new AnalysisException("catalog, database and table are required");
        }
        this.table = analyzeAndGetTable(catalogName, dbName, tableName, true);
        this.catalogName = catalogName;
        this.databaseName = dbName;
        this.tableName = tableName;
        if (LOG.isDebugEnabled()) {
            LOG.debug("PartitionsTableValuedFunction() end");
        }
    }

    public TableIf getSourceTable() {
        return table;
    }

    public static PluginDrivenExternalTable analyzeAndGetTable(
            String catalogName, String dbName, String tableName, boolean checkAuth) {
        if (checkAuth) {
            // This method will be called at 2 places:
            // One is when planing the query, which should check the privilege of the user.
            // the other is when BE call FE to fetch partition values, which should not check the privilege.
            if (!Env.getCurrentEnv().getAccessManager()
                    .checkTblPriv(ConnectContext.get(), catalogName, dbName,
                            tableName, PrivPredicate.SHOW)) {
                String message = ErrorCode.ERR_TABLEACCESS_DENIED_ERROR.formatErrorMsg("SHOW PARTITIONS",
                        ConnectContext.get().getQualifiedUser(), ConnectContext.get().getRemoteIP(),
                        catalogName + ": " + dbName + ": " + tableName);
                throw new AnalysisException(message);
            }
        }
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogName);
        if (catalog == null) {
            throw new AnalysisException("can not find catalog: " + catalogName);
        }
        // disallow unsupported catalog
        if (!(catalog.isInternalCatalog() || catalog instanceof PluginDrivenExternalCatalog)) {
            throw new AnalysisException(String.format("Catalog of type '%s' is not allowed in ShowPartitionsStmt",
                    catalog.getType()));
        }

        Optional<DatabaseIf> db = catalog.getDb(dbName);
        if (!db.isPresent()) {
            throw new AnalysisException("can not find database: " + dbName);
        }
        TableIf table;
        try {
            table = db.get().getTableOrMetaException(tableName, TableType.OLAP,
                    TableType.PLUGIN_EXTERNAL_TABLE);
        } catch (MetaNotFoundException e) {
            throw new AnalysisException(e.getMessage(), e);
        }

        if (!(table instanceof PluginDrivenExternalTable)) {
            throw new AnalysisException("Currently only support hive table's partition values meta table");
        }
        return (PluginDrivenExternalTable) table;
    }

    @Override
    public TMetadataType getMetadataType() {
        return TMetadataType.PARTITION_VALUES;
    }

    public List<TTypeDesc> projectedTypes(List<SlotDescriptor> slots) {
        return PartitionValueProjection.plan(slots, catalogName + "." + databaseName + "." + tableName);
    }

    @Override
    public TMetaScanRange getMetaScanRange(List<String> requiredFileds) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("getMetaScanRange() start");
        }
        TMetaScanRange metaScanRange = new TMetaScanRange();
        metaScanRange.setMetadataType(TMetadataType.PARTITION_VALUES);
        TPartitionValuesMetadataParams partitionParam = new TPartitionValuesMetadataParams();
        partitionParam.setCatalog(catalogName);
        partitionParam.setDatabase(databaseName);
        partitionParam.setTable(tableName);
        partitionSnapshot.ifPresent(partitionParam::setSnapshot);
        metaScanRange.setPartitionValuesParams(partitionParam);
        return metaScanRange;
    }

    @Override
    public String getTableName() {
        return "PartitionsValuesTableValuedFunction";
    }

    @Override
    public List<Column> getTableColumns() throws AnalysisException {
        if (schema == null) {
            Optional<MvccSnapshot> pin = statementSnapshot();
            List<Column> partitionColumns = table.getPartitionColumns(pin);
            if (partitionColumns.isEmpty()) {
                throw new AnalysisException("Table " + tableName + " is not a partitioned table");
            }
            partitionSnapshot = pin.map(value -> ((PluginDrivenMvccSnapshot) value).getConnectorSnapshot())
                    .flatMap(PartitionValuesTableValuedFunction::toThrift);
            schema = Lists.newArrayList();
            for (Column column : partitionColumns) {
                schema.add(new Column(column));
            }
        }
        return schema;
    }

    private Optional<MvccSnapshot> statementSnapshot() {
        if (!(table instanceof PluginDrivenMvccExternalTable)) {
            return Optional.empty();
        }
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        if (statement == null) {
            return Optional.of(((PluginDrivenMvccExternalTable) table).loadSnapshot(
                    Optional.empty(), Optional.empty()));
        }
        // The TVF has no time-travel selector. Share the plain scan's pin, even if the only
        // other reference in the statement is a historical or branch read.
        statement.loadSnapshots(table, Optional.empty(), Optional.empty());
        return statement.getSnapshot(table, Optional.empty(), Optional.empty());
    }

    private static Optional<TPartitionValuesSnapshot> toThrift(ConnectorMvccSnapshot pin) {
        return pin.getPartitionValuesFingerprint().map(fingerprint -> new TPartitionValuesSnapshot()
                .setSnapshotId(pin.getSnapshotId()).setSchemaId(pin.getSchemaId()).setFingerprint(fingerprint));
    }
}
