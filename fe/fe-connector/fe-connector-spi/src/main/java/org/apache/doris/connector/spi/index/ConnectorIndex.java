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

package org.apache.doris.connector.spi.index;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * One index of a table as {@code SHOW INDEX} shows it; see {@link ConnectorIndexOps}. The engine shows one row per
 * column of the index, in the order of {@link #getColumns()}, with the column's 1-based position as
 * {@code Seq_in_index}.
 */
public final class ConnectorIndex {
    private final String name;
    private final List<String> columns;
    private final String indexType;
    private final String properties;

    /**
     * @throws IllegalArgumentException when the name or the index type is blank, or there is no column
     */
    public ConnectorIndex(String name, List<String> columns, String indexType, String properties) {
        this.name = Objects.requireNonNull(name, "name");
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        this.indexType = Objects.requireNonNull(indexType, "indexType");
        this.properties = Objects.requireNonNull(properties, "properties");
        if (name.trim().isEmpty() || indexType.trim().isEmpty() || this.columns.isEmpty()) {
            throw new IllegalArgumentException("An index has a name, a type and at least one column, but was name='"
                    + name + "', type='" + indexType + "', columns=" + this.columns);
        }
        for (String column : this.columns) {
            if (column == null || column.isEmpty()) {
                throw new IllegalArgumentException("Index '" + name + "' names an empty column: " + this.columns);
            }
        }
    }

    /** The index name, shown as {@code Key_name}. */
    public String getName() {
        return name;
    }

    /**
     * The indexed columns, shown as {@code Column_name}, as a user names them in SQL: a nested field is the path
     * from its top-level column, its parts joined with {@code .}, and a part that needs quoting is quoted by the
     * connector.
     */
    public List<String> getColumns() {
        return columns;
    }

    /** The index type as the connector names it, shown as {@code Index_type}. */
    public String getIndexType() {
        return indexType;
    }

    /**
     * The index's properties, shown as {@code Properties}: a JSON object, {@code {}} when there are none. At most
     * 400 bytes in UTF-8, the width of that column; the engine refuses a longer value.
     */
    public String getProperties() {
        return properties;
    }

    @Override
    public String toString() {
        return "ConnectorIndex{name=" + name + ", columns=" + columns + ", type=" + indexType + ", properties="
                + properties + "}";
    }
}
