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

package org.apache.doris.nereids.analyzer;

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Suppliers;

import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

/** A saved database used while binding the body of one connector view. */
public final class ViewDefaultDatabase implements Function<List<String>, List<String>> {
    private final ConnectContext context;
    private final PluginDrivenExternalCatalog catalog;
    private final String remoteName;
    private final Supplier<String> localName;

    private ViewDefaultDatabase(StatementContext statement, PluginDrivenExternalCatalog catalog, String remoteName) {
        this.context = statement.getConnectContext();
        this.catalog = catalog;
        this.remoteName = remoteName;
        // Share the lazy lookup across expansions. The lookup itself uses the same connector scope.
        this.localName = statement.getConnectorStatementScopeForNewSession().computeIfAbsentForPlanning(
                "view-db:" + catalog.getId() + ":" + remoteName,
                () -> Suppliers.memoize(() -> catalog.localDatabaseNameForView(remoteName)));
    }

    public static ViewDefaultDatabase forView(StatementContext statement, ExternalTable table,
            ConnectorViewDefinition definition) {
        return definition.getDefaultDatabase()
                .map(db -> new ViewDefaultDatabase(statement, (PluginDrivenExternalCatalog) table.getCatalog(), db))
                .orElse(null);
    }

    @Override
    public List<String> apply(List<String> name) {
        if (name.size() != 1) {
            return RelationUtil.getQualifierName(context, name);
        }
        if (remoteName.isEmpty()) {
            throw new AnalysisException("Saved view namespace in catalog '" + catalog.getName()
                    + "' does not resolve to a default database");
        }
        return List.of(catalog.getName(), localName.get(), name.get(0));
    }

    /** Validate the database of the table actually selected, including statement-cache hits. */
    public void checkTable(TableIf table) {
        DatabaseIf<?> actual = table.getDatabase();
        if (!(actual instanceof PluginDrivenExternalDatabase) || actual.getCatalog() != catalog
                || !remoteName.equals(((PluginDrivenExternalDatabase) actual).getRemoteName())) {
            throw new AnalysisException("Saved view namespace in catalog '" + catalog.getName()
                    + "' does not resolve to its physical database '" + remoteName + "'");
        }
    }
}
