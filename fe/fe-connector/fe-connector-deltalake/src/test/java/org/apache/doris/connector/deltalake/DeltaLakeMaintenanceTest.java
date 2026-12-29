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

import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

class DeltaLakeMaintenanceTest extends DeltaLakeWriteTestBase {
    private static final String SOURCE = "source.parquet";
    private static final Map<String, String> TEN_DAYS = Map.of("retain_hours", "240");

    @BeforeEach
    void prepareRestorableVacuumCandidate() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.deletedFileRetentionDuration", "interval 30 days"), null);
        long old = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(20);
        var file = data(SOURCE, List.of());
        Files.setLastModifiedTime(table.resolve(SOURCE), FileTime.fromMillis(old));
        log(1, Map.of("add", Map.of("path", SOURCE, "size", file.getFileSize(), "modificationTime", old,
                "dataChange", true, "partitionValues", Map.of(), "stats", "{\"numRecords\":1}")));
        log(2, Map.of("remove", Map.of("path", SOURCE, "size", file.getFileSize(), "deletionTimestamp", old + 2,
                "dataChange", true, "partitionValues", Map.of())));
        for (int v = 0; v <= 2; v++) {
            Files.setLastModifiedTime(version(v), FileTime.fromMillis(old + v));
        }
    }

    private void restore(DeltaLakeRuntime catalog) {
        DeltaRestoreAction.execute(catalog, new DeltaLakeTableHandle("db", "t", latest()),
                DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", "1")), invalidations::incrementAndGet);
    }

    private ConnectorProcedureResult vacuum(DeltaLakeRuntime catalog, Map<String, String> arguments) {
        return DeltaVacuumAction.execute(catalog, catalog.properties, new DeltaLakeTableHandle("db", "t", latest()),
                DeltaLakeProcedureOps.vacuumRequest(arguments));
    }

    @Test
    void restoreBetweenDiscoveryAndDeletionInvalidatesVacuumPlan() throws Exception {
        interleave(Pause.LIST, other -> {
            var stale = Assertions.assertThrows(DorisConnectorException.class, () -> vacuum(other, TEN_DAYS));
            Assertions.assertTrue(stale.getMessage().contains("changed during VACUUM"), stale::getMessage);
        }, () -> restore(runtime));
        assertRestored();
    }

    @Test
    void vacuumCannotDeleteAfterRestoreChecksTheFile() throws Exception {
        interleave(Pause.STAT, this::restore, () -> {
            var busy = Assertions.assertThrows(DorisConnectorException.class, () -> vacuum(runtime, TEN_DAYS));
            Assertions.assertTrue(busy.getMessage().contains("Concurrent Delta maintenance"), busy::getMessage);
            Assertions.assertTrue(Files.exists(table.resolve(SOURCE)));
        });
        assertRestored();
    }

    private void assertRestored() throws Exception {
        Assertions.assertEquals(3L, latest().getVersion());
        Assertions.assertEquals(SOURCE, actions(3, "add").get(0).get("path").asText());
        Assertions.assertEquals("0", vacuum(runtime, TEN_DAYS).getRows().get(0).get(1));
        Assertions.assertTrue(Files.exists(table.resolve(SOURCE)));
    }

    @Test
    void restoreCannotPublishDuringDeletionAndRechecksFilesOnRetry() throws Exception {
        interleave(Pause.DELETE, other -> vacuum(other, TEN_DAYS), () -> {
            var busy = Assertions.assertThrows(DorisConnectorException.class, () -> restore(runtime));
            Assertions.assertTrue(busy.getMessage().contains("Concurrent Delta maintenance"), busy::getMessage);
        });
        Assertions.assertFalse(Files.exists(table.resolve(SOURCE)));
        var retry = Assertions.assertThrows(DorisConnectorException.class, () -> restore(runtime));
        Assertions.assertTrue(retry.getMessage().contains("missing files"), retry::getMessage);
        Assertions.assertEquals(2L, latest().getVersion());
        Assertions.assertEquals("0", vacuum(runtime, TEN_DAYS).getRows().get(0).get(1));
    }

    @Test
    void uncertainOwnerBlocksFurtherMutationsButPreviewStaysReadOnly() throws Exception {
        var directory = table.resolve("_delta_log/_doris_maintenance");
        var preview = Map.of("retain_hours", "240", "dry_run", "true");
        Assertions.assertEquals(1, vacuum(runtime, preview).getRows().size());
        Assertions.assertFalse(Files.exists(directory));
        try (var other = new DeltaLakeRuntime(runtime.properties, new RecordingConnectorContext(),
                io -> new DeltaLakeEngine(io) {
                    @Override
                    public JsonHandler getJsonHandler() {
                        return new DefaultJsonHandler(io) {
                            @Override
                            public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows,
                                    boolean overwrite) throws IOException {
                                // Simulate a transport failure with no readable receipt at v3.
                                try (rows) {
                                    throw new IOException("Lost RESTORE acknowledgement");
                                }
                            }
                        };
                    }
                })) {
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> restore(other));
            Assertions.assertEquals("08007", ((SQLException) failure.getCause()).getSQLState());
        }
        Assertions.assertEquals(1, vacuum(runtime, preview).getRows().size());
        for (int attempt = 0; attempt < 2; attempt++) {
            var busy = Assertions.assertThrows(DorisConnectorException.class, () -> vacuum(runtime, TEN_DAYS));
            Assertions.assertTrue(busy.getMessage().contains("active-RESTORE-v2-"), busy::getMessage);
        }
        try (var remaining = Files.list(directory)) {
            Assertions.assertEquals(1L, remaining.count());
        }
        Assertions.assertTrue(Files.exists(table.resolve(SOURCE)));
    }

    private void interleave(Pause pause, Consumer<DeltaLakeRuntime> first, Runnable second) throws Exception {
        var properties = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString(),
                "fs.file.impl", PausingFileSystem.class.getName()));
        try (var other = new DeltaLakeRuntime(properties, new RecordingConnectorContext())) {
            var fs = (PausingFileSystem) other.fileIO().fileSystem(new Path(location));
            fs.pause = pause;
            var pool = Executors.newSingleThreadExecutor();
            try {
                var task = pool.submit(() -> first.accept(other));
                try {
                    Assertions.assertTrue(fs.reached.await(30, TimeUnit.SECONDS), "Did not reach " + pause);
                    second.run();
                } finally {
                    fs.resume.countDown();
                }
                task.get(30, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }
        }
    }

    private enum Pause {
        LIST, STAT, DELETE
    }

    /** Pause one catalog's real filesystem call while another catalog operates on the same log. */
    public static class PausingFileSystem extends RawLocalFileSystem {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);
        private Pause pause;

        private void pauseAt(Pause point) throws IOException {
            if (pause == point) {
                reached.countDown();
                try {
                    if (!resume.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out at " + point);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
        }

        @Override
        public FileStatus[] listStatus(Path path) throws IOException {
            FileStatus[] entries = super.listStatus(path);
            if ("t".equals(path.getName())) {
                pauseAt(Pause.LIST);
            }
            return entries;
        }

        @Override
        public FileStatus getFileStatus(Path path) throws IOException {
            FileStatus status = super.getFileStatus(path);
            if (SOURCE.equals(path.getName())) {
                pauseAt(Pause.STAT);
            }
            return status;
        }

        @Override
        public boolean delete(Path path, boolean recursive) throws IOException {
            if (SOURCE.equals(path.getName())) {
                pauseAt(Pause.DELETE);
            }
            return super.delete(path, recursive);
        }
    }
}
