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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import java.util.List;
import java.util.Map;

/**
 * Serving the metadata table functions a plugin declares ({@link ConnectorMetadataTableFunction}) over a catalog's
 * tables.
 *
 * <p><b>Optional: implement this interface on the catalog's metadata, or do not.</b> The engine routes a call by the
 * catalog its {@code table} argument names; a catalog of the declaring plugin whose metadata does not implement this
 * interface does not support the function.</p>
 */
public interface ConnectorMetadataTableOps {

    /**
     * The rows of {@code function}, one of the functions this plugin declares, over {@code table}. Called on the
     * master FE while the query runs, after the engine has checked the user's SHOW privilege on the table again.
     *
     * <p>Each row holds one value per column of the declaration, in its order. A value is {@code null} only for a
     * nullable column, and otherwise of the Java type of its column: {@link Boolean} for BOOLEAN, {@link Byte} for
     * TINYINT, {@link Short} for SMALLINT, {@link Integer} for INT, {@link Long} for BIGINT, {@link Float} for FLOAT,
     * {@link Double} for DOUBLE and {@link String} for CHAR, VARCHAR and STRING. The engine fails the query on any
     * other value.</p>
     *
     * @param databaseName the resolved database name as exposed by Doris
     * @param tableName the resolved table name as exposed by Doris
     * @param arguments the arguments besides {@code table}, by their lower-case names, each one the declaration
     *        accepts; the values are as the user wrote them
     * @throws org.apache.doris.connector.spi.DorisConnectorException with a message for the user when an argument
     *         is invalid, the table cannot serve the function, or reading the metadata fails
     */
    List<List<Object>> listMetadataTableRows(ConnectorSession session, String function, ConnectorTableHandle table,
            String databaseName, String tableName, Map<String, String> arguments);
}
