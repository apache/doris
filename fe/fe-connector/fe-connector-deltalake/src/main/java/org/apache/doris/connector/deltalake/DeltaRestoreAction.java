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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** A single optimistic attempt. Replanning after a concurrent write belongs to the caller. */
final class DeltaRestoreAction {
    private DeltaRestoreAction() {
    }

    static ConnectorProcedureResult execute(DeltaLakeRuntime runtime, DeltaLakeTableHandle table,
            DeltaLakeProcedureOps.RestoreTarget request, Runnable invalidate) {
        try {
            var properties = runtime.properties;
            String path = runtime.resolver.writableTablePath(table);
            var storage = runtime.writeStorage(table.reference());
            Engine engine = storage.engine();
            var destination = new DeltaKernelCompat.AlterTarget(engine, path, table.getTableId(), () -> {
                runtime.resolver.writableTablePath(table);
                return table.loadLatest(runtime, engine);
            }, properties.getCatalogType(), table.reference().managed,
                    runtime.resolver.commitSource(table.getDatabase(), table.getTable(), table.reference()));
            Snapshot latest = table.loadLatest(runtime, engine);
            DeltaLakeProcedureOps.checkMaintenance("restore", properties, destination.managed(),
                    DeltaKernelCompat.tableFeatures(latest).contains("catalogManaged"));
            DeltaLakeCollations.checkAccess(latest, properties);
            DeltaKernelCompat.validateRestore(latest, destination.catalog(), true);
            Snapshot target = DeltaLakeTimeTravel.restoreSnapshot(engine, runtime.resolver, table, latest, request);
            // A dropped collated column can reappear when the historical schema becomes current.
            DeltaLakeCollations.checkAccess(target, properties);
            DeltaKernelCompat.validateRestore(target, destination.catalog(), false);
            var plan = DeltaLakeRestorePlan.build(engine, latest, target, request);
            if (latest.getVersion() == target.getVersion()) {
                return plan.result();
            }

            Set<String> paths = new HashSet<>();
            plan.additions().forEach(file -> DeltaKernelCompat.collectRestorePaths(path, file, paths));
            try (var guard = DeltaMaintenanceGuard.acquire(storage.io(), path, "RESTORE", latest.getVersion())) {
                checkFiles(runtime, engine, paths);
                Throwable failure = null;
                try {
                    if (DeltaKernelCompat.commitRestore(destination, plan)) {
                        runtime.resolver.afterRestore(engine, table, latest);
                    }
                } catch (IOException | RuntimeException | Error problem) {
                    failure = problem;
                    if (problem.getCause() instanceof SQLException sql && "08007".equals(sql.getSQLState())) {
                        guard.retainForRecovery();
                    }
                    throw problem;
                } finally {
                    // A failed invalidation must not hide an uncertain commit (SQLSTATE 08007).
                    try {
                        invalidate.run();
                    } catch (RuntimeException cacheFailure) {
                        if (failure == null) {
                            throw cacheFailure;
                        }
                        failure.addSuppressed(cacheFailure);
                    }
                }
            }
            return plan.result();
        } catch (DorisConnectorException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new DorisConnectorException("Delta RESTORE failed for " + table.getPath() + ": " + e.getMessage(), e);
        }
    }

    static void checkFiles(DeltaLakeRuntime runtime, Engine engine, Set<String> paths) throws IOException {
        if (paths.isEmpty()) {
            return;
        }
        List<String> files = List.copyOf(paths);
        int workers = Math.min(8, files.size());
        var pool = Executors.newFixedThreadPool(workers);
        AtomicInteger next = new AtomicInteger();
        var tasks = new ExecutorCompletionService<Void>(pool);
        AtomicInteger missing = new AtomicInteger();
        List<String> samples = new ArrayList<>();
        try {
            // One authenticated task per worker, independent of the number of objects.
            for (int i = 0; i < workers; i++) {
                tasks.submit(() -> runtime.execute(() -> {
                    for (int index = next.getAndIncrement(); index < files.size(); index = next.getAndIncrement()) {
                        if (Thread.currentThread().isInterrupted()) {
                            throw new InterruptedException();
                        }
                        String path = files.get(index);
                        try {
                            engine.getFileSystemClient().getFileStatus(path);
                        } catch (FileNotFoundException absent) {
                            if (missing.incrementAndGet() <= 5) {
                                synchronized (samples) {
                                    samples.add(path);
                                }
                            }
                        } catch (IOException failure) {
                            throw new DorisConnectorException("Cannot check Delta RESTORE file " + path
                                    + ": " + failure.getMessage(), failure);
                        }
                    }
                    return null;
                }));
            }
            for (int i = 0; i < workers; i++) {
                tasks.take().get();
            }
            if (missing.get() != 0) {
                throw new DorisConnectorException("Delta RESTORE found " + missing.get()
                        + " missing files, possibly deleted by VACUUM: " + samples);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DorisConnectorException("Delta RESTORE file check interrupted", e);
        } catch (ExecutionException e) {
            throw new IOException("Delta RESTORE file check failed: " + e.getCause().getMessage(), e.getCause());
        } finally {
            pool.shutdownNow();
        }
    }
}
