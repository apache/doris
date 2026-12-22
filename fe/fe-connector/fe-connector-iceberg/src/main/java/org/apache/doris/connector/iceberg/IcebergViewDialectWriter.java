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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorViewDialectChange;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.iceberg.EnvironmentContext;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewOperations;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Writes one dialect's SQL into a new version of an Iceberg view, for {@code ALTER VIEW ... ADD/MODIFY DIALECT}.
 *
 * <p>The new version is built from the {@link ViewMetadata} the view was just loaded with, and only when that is the
 * version the engine validated the SQL against ({@link ConnectorViewDialectChange#base()}: its UUID, version id and
 * metadata location). It is committed with {@link ViewOperations#commit}. Iceberg's Hive Metastore commit replaces the
 * metadata location only while it is still that version's, checked under the metastore lock, so it cannot overwrite a
 * version that another writer taking the lock committed meanwhile. The caller refuses a catalog whose configuration
 * disables that lock ({@code iceberg.engine.hive.lock-enabled=false}), where the commit leaves the check to the
 * metastore and can lose a version it made current ({@link IcebergConnectorMetadata#alterViewDialect}).
 * The SDK's {@code View.replaceVersion()} is not used: it
 * reloads the view and retries a rejected commit on whatever version is current then, which would store SQL that
 * nobody validated against that version. Here a rejected commit fails the statement.</p>
 *
 * <p>The new version keeps the current version's schema id, default catalog and namespace, and the other
 * representations in their order. Its version id, timestamp and summary follow the SDK's own replace: the next id,
 * the current time, and the SDK's environment with the writing engine's name and version. As in that replace, when
 * the view still keeps a version that differs from the new one only in its id and timestamp, such as after a MODIFY
 * back to SQL the view stored before, the SDK's builder makes that version current again instead of adding a copy.
 * Either way the builder records the change of the current version in the version log, expires old versions by the
 * view's settings, and refuses a version that loses a dialect.</p>
 */
final class IcebergViewDialectWriter {

    private IcebergViewDialectWriter() {
    }

    /**
     * Writes {@code change} into {@code view}, which the caller has just loaded. A MODIFY whose SQL equals the stored
     * one writes nothing.
     *
     * @param viewName the view's name for messages
     * @throws DorisConnectorException when the view is not at the validated version, has the dialect for an ADD or
     *         lacks it for a MODIFY, or when Iceberg rejected the commit or cannot tell whether it succeeded
     */
    static void write(View view, String viewName, ConnectorViewDialectChange change) {
        ViewOperations operations = ((BaseView) view).operations();
        ViewMetadata base = operations.current();
        ConnectorViewMetadata.Version validated = change.base();
        if (!base.uuid().equals(validated.uuid()) || base.currentVersionId() != validated.versionId()
                || !Objects.equals(base.metadataFileLocation(), validated.revision())) {
            throw new DorisConnectorException("View " + viewName + " changed after the query was validated against "
                    + "its version " + validated.versionId() + ": " + describeChange(base, validated)
                    + ". Run the statement again");
        }
        ViewVersion current = base.currentVersion();
        List<ViewRepresentation> representations = representations(viewName, current, change);
        if (representations == null) {
            return;
        }
        Map<String, String> summary = new HashMap<>(EnvironmentContext.get());
        summary.put(EnvironmentContext.ENGINE_NAME, change.engineName());
        summary.put(EnvironmentContext.ENGINE_VERSION, change.engineVersion());
        ViewVersion version = ImmutableViewVersion.builder()
                .versionId(base.versions().stream().mapToInt(ViewVersion::versionId).max().orElseThrow() + 1)
                .timestampMillis(System.currentTimeMillis())
                .schemaId(current.schemaId())
                .defaultNamespace(current.defaultNamespace())
                .defaultCatalog(current.defaultCatalog())
                .putAllSummary(summary)
                .addAllRepresentations(representations)
                .build();
        ViewMetadata updated = ViewMetadata.buildFrom(base).setCurrentVersion(version, base.schema()).build();
        try {
            operations.commit(base, updated);
        } catch (CommitFailedException e) {
            // Says what this statement did, not the view's state: the commit is refused mostly because another writer
            // advanced the view, and running the statement again validates against the version current then.
            throw new DorisConnectorException("Iceberg did not commit the new version of view " + viewName
                    + ", so this statement changed nothing: " + e.getMessage() + ". Run the statement again", e);
        } catch (CommitStateUnknownException e) {
            throw new DorisConnectorException("Cannot tell whether the new version of view " + viewName
                    + " was committed: " + e.getMessage() + ". Check its current version with SHOW VIEW DIALECTS "
                    + "before running the statement again", e);
        }
    }

    /**
     * How a view that is no longer at the validated version changed. The metadata locations are compared but not
     * named: the SPI keeps a version's revision out of what users read.
     */
    private static String describeChange(ViewMetadata base, ConnectorViewMetadata.Version validated) {
        if (!base.uuid().equals(validated.uuid())) {
            return "it is now at version " + base.currentVersionId() + " of a view that was created again";
        }
        if (base.currentVersionId() != validated.versionId()) {
            return "it is now at version " + base.currentVersionId();
        }
        return "another commit replaced its metadata, which is also at version " + base.currentVersionId();
    }

    /**
     * The representations of the new version: those of {@code current} with the change applied, or null when a MODIFY
     * would store the SQL its dialect already has. Dialects compare case-insensitively, as the SDK's builder does when
     * it refuses a dialect stored twice.
     */
    private static List<ViewRepresentation> representations(String viewName, ViewVersion current,
            ConnectorViewDialectChange change) {
        List<ViewRepresentation> representations = new ArrayList<>(current.representations());
        String dialect = change.dialect().toLowerCase(Locale.ROOT);
        int stored = -1;
        for (int i = 0; i < representations.size(); i++) {
            if (representations.get(i) instanceof SQLViewRepresentation sql
                    && sql.dialect().toLowerCase(Locale.ROOT).equals(dialect)) {
                stored = i;
                break;
            }
        }
        if (change.operation() == ConnectorViewDialectChange.Operation.ADD) {
            if (stored >= 0) {
                throw new DorisConnectorException("View " + viewName + " already has SQL for dialect '"
                        + ((SQLViewRepresentation) representations.get(stored)).dialect() + "'");
            }
            representations.add(ImmutableSQLViewRepresentation.builder()
                    .dialect(change.dialect()).sql(change.sql()).build());
            return representations;
        }
        if (stored < 0) {
            throw new DorisConnectorException("View " + viewName + " has no SQL for dialect '" + change.dialect()
                    + "'");
        }
        SQLViewRepresentation previous = (SQLViewRepresentation) representations.get(stored);
        if (previous.sql().equals(change.sql())) {
            return null;
        }
        representations.set(stored, ImmutableSQLViewRepresentation.builder()
                .dialect(previous.dialect()).sql(change.sql()).build());
        return representations;
    }
}
