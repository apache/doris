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
import org.apache.doris.catalog.ColumnNames;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;

/**
 * The cache value of schema cache entries.
 * Different external table type has different schema cache value.
 * For example, Hive table has HMSSchemaCacheValue, Paimon table has PaimonSchemaCacheValue.
 * All objects that should be refreshed along with schema should be put in this class.
 */
public class SchemaCacheValue {
    protected List<Column> schema;

    public SchemaCacheValue(List<Column> schema) {
        this.schema = schema;
    }

    /** A mixed catalog can discover the owning connector's schema TTL only after loading a table. */
    public OptionalLong schemaCacheTtlSecondOverride() {
        return OptionalLong.empty();
    }

    public List<Column> getSchema() {
        return schema;
    }

    /**
     * The column lists that grow with the table's width. The cache's size estimator walks them column by column, so
     * a wide table stays admissible to a weighted schema cache.
     */
    public List<List<Column>> getColumnLists() {
        return Collections.singletonList(schema);
    }

    public void validateSchema() throws IllegalArgumentException {
        // Refuses two columns whose names a query could not tell apart (see ColumnNames).
        Set<String> columnKeys = new HashSet<>();
        for (Column column : schema) {
            if (!columnKeys.add(ColumnNames.key(column.getName()))) {
                throw new IllegalArgumentException("Duplicate column name found: " + column.getName());
            }
            // Add more validation logic if needed
        }
    }
}
