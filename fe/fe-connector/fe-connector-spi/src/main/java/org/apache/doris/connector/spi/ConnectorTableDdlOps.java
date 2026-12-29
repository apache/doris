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

package org.apache.doris.connector.spi;

import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import java.util.List;
import java.util.Map;

/**
 * Table-level DDL: create, drop, rename, truncate, set properties.
 *
 * <p><b>The whole domain is optional</b> — a read-only connector implements nothing here and every default
 * fails loud with a "not supported" message, which is the correct answer for it.</p>
 *
 * <p>Minimum implementation set: to support {@code CREATE TABLE}, override
 * {@link #createTable(ConnectorSession, ConnectorCreateTableRequest)}. There is deliberately only ONE create
 * entry point: a narrower {@code (schema, properties)} overload used to exist and the request overload
 * degraded to it, silently dropping the partition spec, the bucket spec and {@code IF NOT EXISTS} — a
 * connector implementing only the narrow form reported success on a partitioned {@code CREATE TABLE} and
 * created an unpartitioned table. Nothing implemented it, so it is gone rather than documented.
 * {@link #dropTable}, {@link #renameTable}, {@link #truncateTable} and {@link #setTableProperties} are
 * independent and optional.</p>
 */
public interface ConnectorTableDdlOps {

    /**
     * Creates a table with full DDL semantics (partition, bucket, {@code IF NOT EXISTS}).
     *
     * <p>The request carries everything the statement said; a connector that cannot honor part of it must
     * reject that part rather than ignore it, because a {@code CREATE TABLE} reporting success after dropping
     * the partition spec is indistinguishable from one that worked.</p>
     *
     * @throws DorisConnectorException if the connector cannot create tables, or cannot honor the request
     */
    @ConnectorMustImplement(when = "the connector supports CREATE TABLE")
    default void createTable(ConnectorSession session,
            ConnectorCreateTableRequest request) {
        throw new DorisConnectorException(
                "CREATE TABLE not supported");
    }

    /** Drops the specified table. */
    default void dropTable(ConnectorSession session,
            ConnectorTableHandle handle) {
        throw new DorisConnectorException(
                "DROP TABLE not supported");
    }

    /** Renames the table identified by {@code handle} to {@code newName} within the same database. */
    default void renameTable(ConnectorSession session,
            ConnectorTableHandle handle, String newName) {
        throw new DorisConnectorException(
                "RENAME TABLE not supported");
    }

    /**
     * Truncates the table identified by {@code handle}. When {@code partitions} is non-empty only those
     * partitions are truncated; {@code null} / empty truncates the whole table.
     *
     * <p>Connectors that support {@code TRUNCATE TABLE} override this. The default throws, matching the
     * pre-flip behavior of the generic bridge (which had no truncate route for the SPI path).</p>
     *
     * @throws DorisConnectorException if the connector does not support truncate
     */
    default void truncateTable(ConnectorSession session,
            ConnectorTableHandle handle, List<String> partitions) {
        throw new DorisConnectorException(
                "TRUNCATE TABLE not supported");
    }

    /**
     * Sets connector-native properties on the table identified by {@code handle}, for
     * {@code ALTER TABLE ... SET ("key" = "value", ...)}. A key in {@code properties} is added or overwritten;
     * a key not in it keeps its current value.
     *
     * <p>The map is one change: the connector must commit every entry or none of them. A statement that
     * fails after committing part of the map would leave the table in a state the user never asked for.
     * Properties Doris owns itself, such as {@code auto_analyze_policy}, never reach this method.</p>
     *
     * @throws DorisConnectorException if the connector does not support it, or the remote catalog rejects
     *         the change
     */
    default void setTableProperties(ConnectorSession session,
            ConnectorTableHandle handle, Map<String, String> properties) {
        throw new DorisConnectorException(
                "SET TABLE PROPERTIES not supported");
    }

    /**
     * Atomically replace the ordered logical clustering keys. An empty list means CLUSTER BY NONE.
     * Implementations resolve names on the current table version and reject unsupported layouts.
     */
    default void setClusteringColumns(ConnectorSession session, ConnectorTableHandle handle, List<String> columns) {
        throw new DorisConnectorException("ALTER TABLE CLUSTER BY not supported");
    }
}
