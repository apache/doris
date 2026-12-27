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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureOps;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

final class DeltaLakeProcedureOps implements ConnectorProcedureOps {
    private static final List<String> PROCEDURES = List.of("optimize", "vacuum", "restore");
    private static final Set<String> RESTORE_ARGUMENTS = Set.of("version", "timestamp");
    private final DeltaLakeRuntime runtime;
    private final DeltaLakeCatalogProperties properties;
    private final CatalogMetaCache cache;

    DeltaLakeProcedureOps(DeltaLakeRuntime runtime, DeltaLakeCatalogProperties properties, CatalogMetaCache cache) {
        this.cache = cache;
        this.runtime = runtime;
        this.properties = properties;
    }

    @Override
    public List<String> getSupportedProcedures() {
        return PROCEDURES;
    }

    @Override
    public ConnectorProcedureResult execute(ConnectorSession session, ConnectorTableHandle handle, String name,
            Map<String, String> arguments, ConnectorPredicate where, List<String> partitions) {
        String procedure = name.toLowerCase(Locale.ROOT);
        if (!PROCEDURES.contains(procedure)) {
            throw new DorisConnectorException("Unknown Delta Lake procedure: " + name);
        }
        if (!(handle instanceof DeltaLakeTableHandle table) || table.kind() != DeltaLakeTableKind.DATA) {
            throw new DorisConnectorException("Delta Lake maintenance requires a data table, not a system table");
        }
        if (where != null || !partitions.isEmpty()) {
            throw new DorisConnectorException("Delta " + name + " does not support PARTITION or WHERE");
        }
        if (procedure.equals("restore")) {
            RestoreTarget target = restoreTarget(session, arguments);
            return runtime.execute(() -> DeltaRestoreAction.execute(runtime, table, target,
                    () -> cache.invalidateTable(table.getDatabase(), table.getTable())));
        }
        if (!arguments.isEmpty()) {
            throw new DorisConnectorException("Unsupported Delta " + name + " arguments: " + arguments.keySet());
        }
        return runtime.execute(() -> {
            boolean managed = table.reference().managed;
            boolean protocolManaged = DeltaKernelCompat.tableFeatures(table.snapshot(runtime))
                    .contains("catalogManaged");
            checkMaintenance(procedure, properties, managed, protocolManaged);
            throw new DorisConnectorException("Delta " + procedure + " is not implemented yet");
        });
    }

    static void checkMaintenance(String procedure, DeltaLakeCatalogProperties properties,
            boolean managed, boolean protocolManaged) {
        if (managed != protocolManaged || managed && properties.getCatalogType() != DeltaLakeCatalogType.UC) {
            throw new DorisConnectorException("Delta catalogManaged protocol does not match catalog registration");
        }
        if (managed && !procedure.equals("restore") && !properties.managedMaintenanceEnabled()) {
            throw new DorisConnectorException("Delta " + procedure + " is disabled for catalogManaged tables. "
                    + "For open-source Unity Catalog, set \"" + DeltaLakeCatalogProperties.MANAGED_MAINTENANCE
                    + "\" = \"true\" to enable maintenance");
        }
    }

    /**
     * Normalizes procedure arguments, accepting both canonical {@code snake_case} and Doris Iceberg-style
     * {@code kebab-case} spellings (case-insensitively), while rejecting mixed spellings and cross-style
     * duplicates (e.g. supplying both {@code dry-run} and {@code dry_run}).
     */
    static Map<String, String> normalizeArguments(
            String procedureLabel, Map<String, String> arguments, Set<String> canonicalSnakeKeys) {
        Map<String, String> aliases = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (String canonical : canonicalSnakeKeys) {
            aliases.put(canonical, canonical);
            if (canonical.indexOf('_') >= 0) {
                aliases.put(canonical.replace('_', '-'), canonical);
            }
        }
        Map<String, String> values = new HashMap<>();
        for (var entry : arguments.entrySet()) {
            String key = entry.getKey();
            String canonical = key == null ? null : aliases.get(key);
            if (canonical == null) {
                throw new DorisConnectorException("Unknown Delta " + procedureLabel + " argument: " + key);
            }
            if (values.put(canonical, entry.getValue()) != null) {
                throw new DorisConnectorException("Duplicate Delta " + procedureLabel + " argument: " + key);
            }
        }
        return values;
    }

    record RestoreTarget(ConnectorTimeTravelSpec.Kind kind, long coordinate) {
    }

    static RestoreTarget restoreTarget(ConnectorSession session, Map<String, String> arguments) {
        Map<String, String> values = normalizeArguments("RESTORE", arguments, RESTORE_ARGUMENTS);
        if (values.size() != 1) {
            throw new DorisConnectorException("Delta RESTORE requires exactly one of version or timestamp");
        }
        if (values.containsKey("version")) {
            String value = values.get("version");
            if (value.matches("[0-9]+")) {
                try {
                    return new RestoreTarget(ConnectorTimeTravelSpec.Kind.SNAPSHOT_ID, Long.parseLong(value));
                } catch (NumberFormatException overflow) {
                    throw new DorisConnectorException("Delta RESTORE version exceeds BIGINT", overflow);
                }
            }
            throw new DorisConnectorException("Delta RESTORE version must be a non-negative integer");
        }
        String value = values.get("timestamp");
        return new RestoreTarget(ConnectorTimeTravelSpec.Kind.TIMESTAMP, DeltaLakeTimeTravel.parseTimestampMillis(
                session, ConnectorTimeTravelSpec.timestamp(value, value.matches("[0-9]+"))));
    }
}
