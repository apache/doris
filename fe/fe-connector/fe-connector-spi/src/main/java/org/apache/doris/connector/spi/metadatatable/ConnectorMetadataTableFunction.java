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

package org.apache.doris.connector.spi.metadatatable;

import org.apache.doris.connector.spi.ConnectorColumn;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * A metadata table function a plugin declares through
 * {@link org.apache.doris.connector.spi.ConnectorProvider#getMetadataTableFunctions()}: a table function that reads
 * metadata of one table of a catalog the plugin serves, such as {@code my_index_entries("table" = "ctl.db.tbl")}.
 *
 * <p>The engine owns the calling convention. The {@code table} argument is required and names the table in full,
 * {@code catalog.database.table}; the function accepts no other argument than those {@link #getArguments()} names,
 * compared case-insensitively. The table's catalog must be one this plugin serves, with metadata that implements
 * {@link ConnectorMetadataTableOps}. The user needs the SHOW privilege on the table, which the engine checks before
 * it looks the table up, and again on the master FE, where it asks the connector for the rows while the query runs.
 * The relation's columns are {@link #getColumns()}, whatever the arguments.</p>
 */
public final class ConnectorMetadataTableFunction {
    /**
     * The column types a metadata table function returns, by {@link org.apache.doris.connector.spi.ConnectorType}
     * name. {@link ConnectorMetadataTableOps#listMetadataTableRows} gives each value as the Java type documented
     * there.
     */
    public static final Set<String> COLUMN_TYPES = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "CHAR", "VARCHAR", "STRING")));

    private final String name;
    private final List<ConnectorColumn> columns;
    private final Set<String> arguments;

    /**
     * @param name the function name, in lower case
     * @param columns the relation's columns, each of a type in {@link #COLUMN_TYPES}
     * @param arguments the names of the arguments the function accepts besides {@code table}, in lower case
     * @throws IllegalArgumentException when the name is blank or not in lower case, there is no column, a column
     *         has a type outside {@link #COLUMN_TYPES} or a name another column has, or an argument name is blank,
     *         not in lower case or {@code table}
     */
    public ConnectorMetadataTableFunction(String name, List<ConnectorColumn> columns, Set<String> arguments) {
        this.name = Objects.requireNonNull(name, "name");
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        this.arguments = Collections.unmodifiableSet(new LinkedHashSet<>(arguments));
        if (name.trim().isEmpty() || !name.equals(name.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("A metadata table function name is non-blank and in lower case, "
                    + "but was '" + name + "'");
        }
        if (this.columns.isEmpty()) {
            throw new IllegalArgumentException("Metadata table function " + name + "() has no column");
        }
        Set<String> columnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (ConnectorColumn column : this.columns) {
            if (!COLUMN_TYPES.contains(column.getType().getTypeName())) {
                throw new IllegalArgumentException("Metadata table function " + name + "() column '"
                        + column.getName() + "' has type " + column.getType().getTypeName() + ", not one of "
                        + COLUMN_TYPES);
            }
            if (!columnNames.add(column.getName())) {
                throw new IllegalArgumentException("Metadata table function " + name + "() has two columns named '"
                        + column.getName() + "'");
            }
        }
        for (String argument : this.arguments) {
            if (argument == null || argument.trim().isEmpty() || !argument.equals(argument.toLowerCase(Locale.ROOT))
                    || argument.equals("table")) {
                throw new IllegalArgumentException("Metadata table function " + name + "() declares argument '"
                        + argument + "': an argument other than 'table', non-blank and in lower case");
            }
        }
    }

    /** The function name, in lower case. */
    public String getName() {
        return name;
    }

    /** The relation's columns, in order; each row the connector returns has one value per column. */
    public List<ConnectorColumn> getColumns() {
        return columns;
    }

    /** The names of the arguments the function accepts besides {@code table}, in lower case; may be empty. */
    public Set<String> getArguments() {
        return arguments;
    }

    @Override
    public String toString() {
        return "ConnectorMetadataTableFunction{name=" + name + ", columns=" + columns + ", arguments=" + arguments
                + "}";
    }
}
