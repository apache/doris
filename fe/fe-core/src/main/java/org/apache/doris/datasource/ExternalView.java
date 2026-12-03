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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIndexes;
import org.apache.doris.catalog.ViewIf;
import org.apache.doris.common.Pair;
import org.apache.doris.statistics.analysis.AnalysisInfo;
import org.apache.doris.statistics.analysis.BaseAnalysisTask;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.thrift.TTableDescriptor;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;

import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

public class ExternalView implements ViewIf {
    private final String viewText;
    private final ExternalTable externalTable;
    private final boolean invokerPrivileges;
    private final ImmutableSetMultimap<String, String> renamedOutputs;
    // The declared columns of the view version the statement binds; null when the table's schema applies.
    private final List<Column> declaredColumns;

    public ExternalView(ExternalTable externalTable, String viewText) {
        this(externalTable, viewText, List.of(), ImmutableSetMultimap.of());
    }

    /**
     * A view read through its connector's view metadata. The caller's privileges apply to what it reads, and its
     * schema is the declared columns of the version this statement binds, not the table's cached schema, which
     * can still describe an earlier version.
     */
    public ExternalView(ExternalTable externalTable, String viewText, List<Column> declaredColumns) {
        this.viewText = viewText;
        this.externalTable = externalTable;
        this.invokerPrivileges = true;
        this.renamedOutputs = ImmutableSetMultimap.of();
        this.declaredColumns = List.copyOf(declaredColumns);
    }

    /** Stored views use their own privileges and fall back to the table schema when no columns were supplied. */
    public ExternalView(ExternalTable externalTable, String viewText, List<Column> declaredColumns,
            ImmutableSetMultimap<String, String> renamedOutputs) {
        this.viewText = viewText;
        this.externalTable = externalTable;
        this.invokerPrivileges = false;
        this.renamedOutputs = renamedOutputs;
        this.declaredColumns = declaredColumns.isEmpty() ? null : List.copyOf(declaredColumns);
    }

    /** Previous labels to check for column masks, including labels forwarded from nested stored views. */
    public ImmutableSetMultimap<String, String> getRenamedOutputs() {
        return renamedOutputs;
    }

    /** Names that may have identified a different position before a nested view exposed its declared names. */
    public Set<String> reusedColumnNames() {
        if (renamedOutputs.isEmpty()) {
            return Set.of();
        }
        Set<String> oldNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        oldNames.addAll(renamedOutputs.values());
        return renamedOutputs.keySet().stream().filter(oldNames::contains).collect(ImmutableSet.toImmutableSet());
    }

    public boolean usesInvokerPrivileges() {
        return invokerPrivileges;
    }

    @Override
    public String getViewText() {
        return viewText;
    }

    public ExternalTable getExternalTable() {
        return externalTable;
    }


    @Override
    public long getId() {
        return externalTable.getId();
    }

    public String getName() {
        return externalTable.getName();
    }

    @Override
    public TableType getType() {
        return externalTable.getType();
    }

    @Override
    public List<Column> getFullSchema() {
        return declaredColumns != null ? declaredColumns : externalTable.getFullSchema();
    }

    @Override
    public List<Column> getBaseSchema() {
        return declaredColumns != null ? declaredColumns : externalTable.getBaseSchema();
    }

    @Override
    public List<Column> getBaseSchema(boolean full) {
        return getBaseSchema();
    }

    @Override
    public void setNewFullSchema(List<Column> newSchema) {
        externalTable.setNewFullSchema(newSchema);
    }

    @Override
    public Column getColumn(String name) {
        if (declaredColumns == null) {
            return externalTable.getColumn(name);
        }
        return declaredColumns.stream().filter(column -> name.equalsIgnoreCase(column.getName()))
                .findFirst().orElse(null);
    }

    @Override
    public String getMysqlType() {
        return externalTable.getMysqlType();
    }

    @Override
    public String getEngine() {
        return externalTable.getEngine();
    }

    @Override
    public String getComment() {
        return externalTable.getComment();
    }

    @Override
    public long getCreateTime() {
        return externalTable.getCreateTime();
    }

    @Override
    public long getUpdateTime() {
        return externalTable.getUpdateTime();
    }

    @Override
    public long getRowCount() {
        return externalTable.getRowCount();
    }

    @Override
    public long getCachedRowCount() {
        return externalTable.getCachedRowCount();
    }

    @Override
    public long fetchRowCount() {
        return externalTable.fetchRowCount();
    }

    @Override
    public long getDataLength() {
        return externalTable.getDataLength();
    }

    @Override
    public long getAvgRowLength() {
        return externalTable.getAvgRowLength();
    }

    @Override
    public long getIndexLength() {
        return externalTable.getIndexLength();
    }

    @Override
    public long getLastCheckTime() {
        return externalTable.getLastCheckTime();
    }

    @Override
    public String getComment(boolean escapeQuota) {
        return externalTable.getComment();
    }

    @Override
    public TTableDescriptor toThrift() {
        return externalTable.toThrift();
    }

    @Override
    public BaseAnalysisTask createAnalysisTask(AnalysisInfo info) {
        return externalTable.createAnalysisTask(info);
    }

    @Override
    public DatabaseIf getDatabase() {
        return externalTable.getDatabase();
    }

    @Override
    public Optional<ColumnStatistic> getColumnStatistic(String colName) {
        return externalTable.getColumnStatistic(colName);
    }

    @Override
    public Set<Pair<String, String>> getColumnIndexPairs(Set<String> columns) {
        return externalTable.getColumnIndexPairs(columns);
    }

    @Override
    public List<Long> getChunkSizes() {
        return externalTable.getChunkSizes();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        externalTable.write(out);
    }

    @Override
    public boolean autoAnalyzeEnabled() {
        return externalTable.autoAnalyzeEnabled();
    }

    @Override
    public TableIndexes getTableIndexes() {
        return externalTable.getTableIndexes();
    }

}
