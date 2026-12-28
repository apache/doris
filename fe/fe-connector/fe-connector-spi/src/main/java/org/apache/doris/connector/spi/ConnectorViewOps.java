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

import java.util.Collections;
import java.util.List;

/**
 * Views exposed by a connector.
 *
 * <p><b>The whole domain is optional</b> — a connector without views implements nothing here, and the engine
 * never enters this domain unless the connector declares {@link ConnectorCapability#SUPPORTS_VIEW} (it checks
 * the capability before merging view names into {@code SHOW TABLES}).</p>
 *
 * <p>Minimum implementation set, once {@code SUPPORTS_VIEW} is declared:</p>
 * <ul>
 * <li>{@link #viewExists} and {@link #getViewDefinition} — required; the latter's default throws.</li>
 * <li>{@link #listViewNames} — required only when {@link ConnectorTableMetadataOps#listTableNames} does NOT
 *     already include views. A metastore listing that returns views alongside tables needs nothing here; a
 *     catalog that keeps views in a separate namespace does.</li>
 * <li>{@link #dropView} — only for {@code DROP VIEW} support.</li>
 * <li>{@link #alterViewDialect} — only for {@code ALTER VIEW ... ADD/MODIFY DIALECT}, which the engine runs only for
 *     a connector declaring {@link ConnectorCapability#SUPPORTS_VIEW_DIALECT_WRITE}.</li>
 * </ul>
 */
public interface ConnectorViewOps {

    /**
     * Returns whether the named view exists in the given database. Connectors that expose views
     * (declaring {@link ConnectorCapability#SUPPORTS_VIEW}) override this; the default {@code false}
     * keeps view-less connectors reporting every object as a non-view.
     */
    @ConnectorMustImplement(when = "the connector declares SUPPORTS_VIEW")
    default boolean viewExists(ConnectorSession session, String dbName, String viewName) {
        return false;
    }

    /**
     * Lists all view names within the given database. Connectors that subtract views from
     * {@link ConnectorTableMetadataOps#listTableNames} (e.g. iceberg) expose them here so the catalog can
     * merge them back into {@code SHOW TABLES}; the default is empty (no view support).
     */
    @ConnectorMustImplement(when = "listTableNames does not already include views")
    default List<String> listViewNames(ConnectorSession session, String dbName) {
        return Collections.emptyList();
    }

    /**
     * Loads the {@link ConnectorViewDefinition stored SQL definition + dialect} of the named view. Connectors
     * that expose views (declaring {@link ConnectorCapability#SUPPORTS_VIEW}) override this; callers gate on
     * {@code SUPPORTS_VIEW} and {@code isView()} so the default — for view-less connectors — fails loud.
     *
     * @throws DorisConnectorException if the connector does not support views
     */
    @ConnectorMustImplement(when = "the connector declares SUPPORTS_VIEW")
    default ConnectorViewDefinition getViewDefinition(ConnectorSession session, String dbName, String viewName) {
        throw new DorisConnectorException("GET VIEW DEFINITION not supported");
    }

    /**
     * Loads a coherent view snapshot. The engine reads views through this method only when the connector
     * declares {@link ConnectorCapability#SUPPORTS_VIEW_METADATA}; the default wraps {@link #getViewDefinition},
     * so a connector that implements only the original SPI keeps its definition and name-resolution behavior.
     */
    default ConnectorViewMetadata getViewMetadata(ConnectorSession session, String dbName, String viewName) {
        return ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.LEGACY, dbName, viewName,
                getViewDefinition(session, dbName, viewName));
    }

    /**
     * Explains a relation lookup that found nothing, for a name that may be a view this catalog does not serve,
     * such as a Hive view its settings hide. To report a reason, throw a {@link DorisConnectorException} carrying
     * it; returning normally lets the engine report the name as not found. The engine calls it only for connectors
     * declaring {@link ConnectorCapability#SUPPORTS_VIEW_METADATA}, only where the miss is reported as an error,
     * and only for a caller with SHOW privilege on the name.
     *
     * @param dbName the remote name of the database that was searched
     * @param viewName the name as the statement looked it up, which need not exist remotely
     */
    default void checkViewLookupMiss(ConnectorSession session, String dbName, String viewName) {
    }

    /**
     * Drops the named view. Connectors that expose views (declaring {@link ConnectorCapability#SUPPORTS_VIEW})
     * override this; callers route a DROP through {@link #viewExists} so the default — for view-less
     * connectors — is unreachable and fails loud as a guard.
     *
     * @throws DorisConnectorException if the connector does not support views
     */
    @ConnectorMustImplement(when = "the connector supports DROP VIEW")
    default void dropView(ConnectorSession session, String dbName, String viewName) {
        throw new DorisConnectorException("DROP VIEW not supported");
    }

    /**
     * Writes one dialect's SQL into a new version of the named view, as {@link ConnectorViewDialectChange} describes.
     * The engine calls it only for connectors declaring {@link ConnectorCapability#SUPPORTS_VIEW_DIALECT_WRITE}, after
     * it has validated the SQL against {@code change.base()}. It fails with a {@link DorisConnectorException} that
     * says why when the catalog's configuration cannot protect the commit against other writers, when the view is no
     * longer at that version, when another engine changed the view while the commit ran, or when the outcome of the
     * commit is unknown; in none of these cases does it retry.
     *
     * @throws DorisConnectorException if the connector does not support it, or the view could not be changed
     */
    @ConnectorMustImplement(when = "the connector declares SUPPORTS_VIEW_DIALECT_WRITE")
    default void alterViewDialect(ConnectorSession session, String dbName, String viewName,
            ConnectorViewDialectChange change) {
        throw new DorisConnectorException("ALTER VIEW ... DIALECT not supported");
    }
}
