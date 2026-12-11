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

package org.apache.doris.nereids;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Status;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable.ExternalScanSplitOutsideLockMode;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.base.Stopwatch;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Moves final scan preparation for eligible connectors outside Nereids' OLAP read locks. */
final class ExternalSplitPlanning {
    private static final Logger LOG = LogManager.getLogger(ExternalSplitPlanning.class);
    private static final long LOCK_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long TABLE_LOCK_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(1);

    static void finalizeScans(StatementContext statement, List<ScanNode> scans) {
        ExternalScanSplitOutsideLockMode mode =
                statement.getConnectContext().getSessionVariable().getExternalScanSplitOutsideLockMode();
        List<ScanNode> internal = new ArrayList<>();
        List<ScanNode> external = new ArrayList<>();
        if (!statement.hasTableLocks() || mode == ExternalScanSplitOutsideLockMode.OFF
                || !collectSupportedScans(statement, scans, internal, external)
                || internal.isEmpty() || external.isEmpty()) {
            PhysicalPlanTranslator.finalizeScanNodes(scans);
            return;
        }

        List<OlapBinding> bindings = collectOlapBindings(statement);
        if (bindings.isEmpty()) {
            PhysicalPlanTranslator.finalizeScanNodes(scans);
            return;
        }
        PhysicalPlanTranslator.finalizeScanNodes(internal);
        finalizeExternalScans(statement, external, bindings);
    }

    private static boolean collectSupportedScans(StatementContext statement, List<ScanNode> scans,
            List<ScanNode> internal, List<ScanNode> external) {
        for (ScanNode scan : scans) {
            if (scan instanceof OlapScanNode) {
                internal.add(scan);
            } else if (scan instanceof PluginDrivenScanNode externalScan
                    && externalScan.supportsSplitPlanningOutsideLocks(statement)) {
                external.add(scan);
            } else {
                return false;
            }
        }
        return true;
    }

    private static List<OlapBinding> collectOlapBindings(StatementContext statement) {
        if (!statement.getMtmvRelatedTables().isEmpty() || !statement.getInsertTargetTables().isEmpty()) {
            return List.of();
        }
        Map<OlapTable, Integer> lockCounts = new IdentityHashMap<>();
        for (TableIf table : statement.getTables().values()) {
            if (table.needReadLockWhenPlan()) {
                if (table.getClass() != OlapTable.class) {
                    return List.of();
                }
                lockCounts.merge((OlapTable) table, 1, Integer::sum);
            }
        }
        List<OlapBinding> bindings = new ArrayList<>(lockCounts.size());
        for (Map.Entry<OlapTable, Integer> entry : lockCounts.entrySet()) {
            OlapTable table = entry.getKey();
            if (table.isWriteLockHeldByCurrentThread() || table.getPlanningReadLockHoldCount() != entry.getValue()
                    || !(table.getDatabase() instanceof Database)) {
                return List.of();
            }
            bindings.add(new OlapBinding(table, (Database) table.getDatabase(), table.getName(),
                    table.observePlanningWriteLockVersion()));
        }
        return bindings;
    }

    private static void finalizeExternalScans(StatementContext statement, List<ScanNode> scans,
            List<OlapBinding> bindings) {
        ConnectContext context = statement.getConnectContext();
        SummaryProfile profile = context.getExecutor().getSummaryProfile();
        statement.releasePlannerTableLocks();
        long start = System.nanoTime();
        Stopwatch stopwatch = statement.getStopwatch();
        boolean stopwatchWasRunning = stopwatch.isRunning();
        boolean complete = false;
        try {
            if (stopwatchWasRunning) {
                stopwatch.stop();
            }
            try {
                remainingQueryMillis(context);
                PhysicalPlanTranslator.finalizeScanNodes(scans);
                remainingQueryMillis(context);
            } finally {
                if (stopwatchWasRunning) {
                    stopwatch.start();
                }
                profile.setExternalSplitOutsideLockTime(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            }
            long reacquireStart = System.nanoTime();
            try {
                lockWithinQueryDeadline(statement);
            } finally {
                profile.setOlapReadLockReacquireTimeMs(
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - reacquireStart));
            }
            for (OlapBinding binding : bindings) {
                if (!binding.isCurrent()) {
                    throw new NereidsPlanner.RetryExternalSplitPlanning();
                }
            }
            complete = true;
        } finally {
            if (!complete) {
                // A rejected or failed plan never gets a coordinator to own its batch sources.
                try {
                    statement.releasePlannerTableLocks();
                } finally {
                    for (ScanNode scan : scans) {
                        try {
                            scan.stop();
                        } catch (RuntimeException e) {
                            LOG.warn("Failed to stop abandoned external scan {}", scan.getId(), e);
                        }
                    }
                }
            }
        }
    }

    static void lockWithinQueryDeadline(StatementContext statement) {
        ConnectContext context = statement.getConnectContext();
        remainingQueryMillis(context);
        statement.lock(table -> tryReadLockWithinQueryDeadline(table, context));
        remainingQueryMillis(context);
    }

    private static boolean tryReadLockWithinQueryDeadline(TableIf table, ConnectContext context) {
        long tableDeadline = System.nanoTime() + TABLE_LOCK_TIMEOUT_NANOS;
        while (true) {
            long queryBudget = TimeUnit.MILLISECONDS.toNanos(remainingQueryMillis(context));
            long tableBudget = tableDeadline - System.nanoTime();
            if (tableBudget <= 0) {
                return false;
            }
            // Cancellation can be published without interrupting the planner thread.
            long waitNanos = Math.min(LOCK_POLL_NANOS, Math.min(queryBudget, tableBudget));
            try {
                boolean acquired = table instanceof Table catalogTable
                        ? catalogTable.tryReadLockInterruptibly(waitNanos, TimeUnit.NANOSECONDS)
                        : table.tryReadLock(waitNanos, TimeUnit.NANOSECONDS);
                if (acquired) {
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static long remainingQueryMillis(ConnectContext context) {
        Status reason = context.getExecutor().getPendingCancelReason();
        if (reason != null && reason.getErrorCode() == TStatusCode.TIMEOUT) {
            throw new AnalysisException("Query timed out during external split planning");
        }
        if (reason != null || context.isKilled() || Thread.currentThread().isInterrupted()) {
            throw new AnalysisException("Query cancelled during external split planning");
        }
        long timeoutMs = TimeUnit.SECONDS.toMillis(context.getExecTimeoutS());
        long startTime = context.getStartTime();
        if (timeoutMs <= 0 || startTime <= 0) {
            return Long.MAX_VALUE;
        }
        long remaining = timeoutMs - (System.currentTimeMillis() - startTime);
        if (remaining <= 0) {
            throw new AnalysisException("Query timed out during external split planning");
        }
        return remaining;
    }

    private record OlapBinding(OlapTable table, Database database, String name, long writeLockVersion) {
        private boolean isCurrent() {
            // Catalog bindings are concurrent-map reads. Taking a DB lock here would invert DDL's lock order.
            return Env.getCurrentInternalCatalog().getDbNullable(database.getId()) == database
                    && database.getTableNullable(name) == table
                    && !table.isDropped
                    && table.observePlanningWriteLockVersion() == writeLockVersion;
        }
    }
}
