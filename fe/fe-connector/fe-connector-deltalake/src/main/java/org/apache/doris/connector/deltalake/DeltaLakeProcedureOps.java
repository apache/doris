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
import org.apache.doris.connector.spi.handle.RewriteCapableTransaction;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureOps;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteStatistics;
import org.apache.doris.connector.spi.procedure.ProcedureExecutionMode;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

final class DeltaLakeProcedureOps implements ConnectorProcedureOps {
    private static final List<String> PROCEDURES = List.of("optimize", "vacuum", "restore", "export_iceberg");
    private static final Set<String> RESTORE_ARGUMENTS = Set.of("version", "timestamp");
    private static final Set<String> VACUUM_ARGUMENTS = Set.of(
            "retain_hours", "dry_run", "mode", "retention_check_enabled");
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
    public ProcedureExecutionMode getExecutionMode(String procedureName) {
        if (procedureName != null && "optimize".equalsIgnoreCase(procedureName)) {
            return ProcedureExecutionMode.DISTRIBUTED;
        }
        return "export_iceberg".equalsIgnoreCase(procedureName)
                ? ProcedureExecutionMode.SNAPSHOT_EXPORT : ProcedureExecutionMode.SINGLE_CALL;
    }

    @Override
    public List<ConnectorRewriteGroup> planRewrite(ConnectorSession session, ConnectorTableHandle handle,
            String procedureName, Map<String, String> arguments, ConnectorPredicate whereCondition,
            List<String> partitionNames) {
        if (procedureName == null || !"optimize".equalsIgnoreCase(procedureName)) {
            throw new DorisConnectorException("Delta DISTRIBUTED planning is only supported for optimize, got: "
                    + procedureName);
        }
        if (!(handle instanceof DeltaLakeTableHandle table) || table.kind() != DeltaLakeTableKind.DATA) {
            throw new DorisConnectorException("Delta Lake maintenance requires a data table, not a system table");
        }
        if (partitionNames != null && !partitionNames.isEmpty()) {
            throw new DorisConnectorException("Delta " + procedureName + " does not support PARTITION");
        }
        DeltaOptimizePlanner.OptimizeRequest request = DeltaOptimizePlanner.parseRequest(
                arguments == null ? Map.of() : arguments);
        return runtime.execute(() -> DeltaOptimizePlanner.plan(
                session, runtime, properties, table, request, whereCondition));
    }

    @Override
    public Optional<ConnectorProcedureResult> buildSessionRewriteResult(ConnectorSession session,
            ConnectorTableHandle table, String procedureName, ConnectorRewriteStatistics statistics,
            RewriteCapableTransaction transaction) {
        if (procedureName == null || !"optimize".equalsIgnoreCase(procedureName)) {
            throw new DorisConnectorException("Delta DISTRIBUTED result rendering is only supported for optimize, got: "
                    + procedureName);
        }
        if (transaction instanceof DeltaLakeConnectorTransaction deltaTx) {
            Optional<DeltaOptimizePlanner.OptimizeMetrics> committed = deltaTx.optimizeMetrics();
            if (committed.isPresent()) {
                return Optional.of(committed.get().toResult());
            }
        }
        Optional<ConnectorProcedureResult> stashed = DeltaOptimizePlanner.consumeStashedResult(session);
        if (stashed.isPresent()) {
            return stashed;
        }
        String fallbackPath = table instanceof DeltaLakeTableHandle delta ? delta.getPath() : "";
        return Optional.of(DeltaOptimizePlanner.OptimizeMetrics.zero(fallbackPath).toResult());
    }

    @Override
    public ConnectorProcedureResult buildRewriteResult(String procedureName, ConnectorRewriteStatistics statistics) {
        if (procedureName == null || !"optimize".equalsIgnoreCase(procedureName)) {
            throw new DorisConnectorException("Delta DISTRIBUTED result rendering is only supported for optimize, got: "
                    + procedureName);
        }
        return new DeltaOptimizePlanner.OptimizeMetrics(
                "",
                statistics.getAddedDataFileCount(),
                statistics.getDataFileCount(),
                0L,
                statistics.getTotalSizeBytes(),
                0L,
                statistics.getDeleteFileCount(),
                0L).toResult();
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
        if (procedure.equals("export_iceberg")) {
            normalizeArguments("EXPORT_ICEBERG", arguments, Set.of());
            return runtime.execute(() -> DeltaLakeIcebergExport.execute(runtime, table));
        }
        if (procedure.equals("restore")) {
            RestoreTarget target = restoreTarget(session, arguments);
            return runtime.execute(() -> DeltaRestoreAction.execute(runtime, table, target,
                    () -> cache.invalidateTable(table.getDatabase(), table.getTable())));
        }
        if (procedure.equals("vacuum")) {
            VacuumRequest request = vacuumRequest(arguments);
            return runtime.execute(() -> DeltaVacuumAction.execute(runtime, properties, table, request));
        }
        throw new DorisConnectorException("Delta " + procedure + " must be dispatched via DISTRIBUTED rewrite driver");
    }

    enum VacuumMode {
        FULL,
        LITE
    }

    record VacuumRequest(Double retainHours, boolean dryRun, VacuumMode mode, boolean retentionCheckEnabled) {
    }

    static VacuumRequest vacuumRequest(Map<String, String> arguments) {
        Map<String, String> values = normalizeArguments("VACUUM", arguments, VACUUM_ARGUMENTS);
        Double retainHours = null;
        if (values.containsKey("retain_hours")) {
            String raw = values.get("retain_hours");
            if (raw == null || raw.isBlank()) {
                throw new DorisConnectorException("Delta VACUUM retain_hours must be a non-negative number");
            }
            try {
                double parsed = Double.parseDouble(raw.trim());
                if (!Double.isFinite(parsed) || parsed < 0.0 || parsed > (double) (Long.MAX_VALUE / 3_600_000L)) {
                    throw new DorisConnectorException(
                            "Delta VACUUM retain_hours must be a finite non-negative number within range: " + raw);
                }
                retainHours = parsed;
            } catch (NumberFormatException e) {
                throw new DorisConnectorException("Delta VACUUM retain_hours must be a non-negative number: "
                        + raw, e);
            }
        }
        boolean dryRun = parseStrictBoolean("dry_run", values.get("dry_run"), false);
        boolean retentionCheck = parseStrictBoolean(
                "retention_check_enabled", values.get("retention_check_enabled"), true);
        VacuumMode mode = VacuumMode.FULL;
        if (values.containsKey("mode")) {
            String rawMode = values.get("mode");
            if (rawMode == null) {
                throw new DorisConnectorException("Delta VACUUM mode must be FULL or LITE");
            }
            String normalized = rawMode.trim().toUpperCase(Locale.ROOT);
            if ("FULL".equals(normalized)) {
                mode = VacuumMode.FULL;
            } else if ("LITE".equals(normalized)) {
                mode = VacuumMode.LITE;
            } else {
                throw new DorisConnectorException("Unsupported Delta VACUUM mode: " + rawMode
                        + " (expected FULL or LITE)");
            }
        }
        return new VacuumRequest(retainHours, dryRun, mode, retentionCheck);
    }

    private static boolean parseStrictBoolean(String name, String raw, boolean defaultValue) {
        if (raw == null) {
            return defaultValue;
        }
        String trimmed = raw.trim();
        if ("true".equalsIgnoreCase(trimmed)) {
            return true;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return false;
        }
        throw new DorisConnectorException("Delta VACUUM " + name + " must be 'true' or 'false': " + raw);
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
