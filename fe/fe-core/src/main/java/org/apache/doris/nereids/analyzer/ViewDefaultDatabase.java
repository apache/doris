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
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.nereids.exceptions.AnalysisException;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** A saved database used while binding the body of one connector view. */
public final class ViewDefaultDatabase {
    private final PluginDrivenExternalCatalog catalog;
    private final String remoteName;

    public ViewDefaultDatabase(PluginDrivenExternalCatalog catalog, String remoteName) {
        this.catalog = catalog;
        this.remoteName = remoteName;
    }

    public List<String> qualify(String tableName) {
        if (remoteName.isEmpty()) {
            throw new AnalysisException("Saved view namespace in catalog '" + catalog.getName()
                    + "' does not resolve to a default database");
        }
        return ImmutableList.of(catalog.getName(), catalog.localDatabaseNameForView(remoteName), tableName);
    }

    /** Validate the database of the table actually selected, including statement-cache hits. */
    public void checkTable(TableIf table) {
        DatabaseIf<?> database = table.getDatabase();
        if (!(database instanceof PluginDrivenExternalDatabase) || database.getCatalog() != catalog
                || !remoteName.equals(((PluginDrivenExternalDatabase) database).getRemoteName())) {
            throw new AnalysisException("Saved view namespace in catalog '" + catalog.getName()
                    + "' does not resolve to its physical database '" + remoteName + "'");
        }
    }
}
