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

import io.delta.kernel.TableManager;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.Map;

class DeltaLakeCreateDirectoriesTest {
    @TempDir
    Path warehouse;

    private DeltaLakeEngine failingEngine(DeltaLakeFileIO io, Path log, String failure) {
        return new DeltaLakeEngine(io) {
            @Override
            public JsonHandler getJsonHandler() {
                return new DefaultJsonHandler(io) {
                    @Override
                    public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows,
                            boolean overwrite) throws IOException {
                        Assertions.assertTrue(Files.isDirectory(log.resolve("_sidecars")));
                        if (failure.equals("after_publish")) {
                            super.writeJsonFileAtomically(path, rows, overwrite);
                        } else {
                            try (rows) {
                                if (failure.equals("other_writer")) {
                                    Files.writeString(log.resolve(".inflight.tmp"), "concurrent");
                                }
                            }
                        }
                        throw new IOException("Injected publication failure");
                    }
                };
            }
        };
    }

    @ParameterizedTest
    @ValueSource(strings = {"before_publish", "other_writer"})
    void unknownPublicationPreservesReservedDirectories(String failure) throws Exception {
        Files.createDirectory(warehouse.resolve("db"));
        Path table = warehouse.resolve("db").resolve(failure);
        Path log = table.resolve("_delta_log");
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var resolver = new DeltaLakeFileSystemTableResolver(warehouse.toString(), io);
            var engine = failingEngine(io, log, failure);
            var unknown = Assertions.assertThrows(DorisConnectorException.class,
                    () -> resolver.createTable(engine, DeltaLakeDdlTest.table(failure)
                            .properties(Map.of("delta.checkpointPolicy", "v2")).build()));
            Assertions.assertEquals("08007", Assertions.assertInstanceOf(SQLException.class,
                    unknown.getCause()).getSQLState());
            Assertions.assertTrue(Files.isDirectory(table));
            Assertions.assertTrue(Files.isDirectory(log));
            Assertions.assertTrue(Files.isDirectory(log.resolve("_sidecars")));
            Assertions.assertFalse(Files.exists(log.resolve("00000000000000000000.json")));
            if (failure.equals("other_writer")) {
                Assertions.assertEquals("concurrent", Files.readString(log.resolve(".inflight.tmp")));
            }
        }
    }

    @Test
    void ownPublishedV0RecoversSuccessfullyInsteadOfRollingBack() throws Exception {
        Files.createDirectory(warehouse.resolve("db"));
        Path log = warehouse.resolve("db/after_publish/_delta_log");
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var resolver = new DeltaLakeFileSystemTableResolver(warehouse.toString(), io);
            var receipt = resolver.createTable(failingEngine(io, log, "after_publish"),
                    DeltaLakeDdlTest.table("after_publish").properties(Map.of("delta.checkpointPolicy", "v2"))
                            .build()).orElseThrow();
            var snapshot = TableManager.loadSnapshot(receipt.path()).build(DeltaLakeEngine.create(io));
            Assertions.assertEquals(0, snapshot.getVersion());
            Assertions.assertEquals(receipt.id(), DeltaKernelCompat.tableId(snapshot));
            Assertions.assertTrue(Files.isRegularFile(log.resolve("00000000000000000000.json")));
            Assertions.assertTrue(Files.isDirectory(log.resolve("_sidecars")));
            Assertions.assertFalse(Files.exists(log.resolve("00000000000000000001.json")));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"empty", "published", "foreign"})
    void knownFailureCleansOnlyUnpublishedEmptyReservations(String state) throws Exception {
        Files.createDirectory(warehouse.resolve("db"));
        Path table = warehouse.resolve("db").resolve(state);
        Path log = table.resolve("_delta_log");
        Path v0 = log.resolve("00000000000000000000.json");
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var delegate = DeltaLakeEngine.create(io);
            var cleaner = new DeltaLakeCreateDirectories(delegate, io, new org.apache.hadoop.fs.Path(table.toUri()));
            cleaner.mkdirs(log.toString());
            cleaner.mkdirs(log.resolve("_sidecars").toString());
            byte[] published = null;
            if (state.equals("published")) {
                var created = DeltaLakeDdl.createTable(delegate, table.toUri().toString(),
                        DeltaLakeDdlTest.table(state).properties(Map.of("delta.checkpointPolicy", "v2")).build());
                var snapshot = TableManager.loadSnapshot(table.toString()).build(delegate);
                Assertions.assertEquals(created.id(), DeltaKernelCompat.tableId(snapshot));
                Assertions.assertEquals(0, snapshot.getVersion());
                published = Files.readAllBytes(v0);
            } else if (state.equals("foreign")) {
                Files.writeString(log.resolve(".inflight.tmp"), "concurrent");
            }
            cleaner.rollback(new IOException("Known local failure"));
            if (state.equals("empty")) {
                Assertions.assertFalse(Files.exists(table));
            } else {
                Assertions.assertTrue(Files.isDirectory(table));
                Assertions.assertTrue(Files.isDirectory(log.resolve("_sidecars")));
                if (state.equals("published")) {
                    Assertions.assertArrayEquals(published, Files.readAllBytes(v0));
                } else {
                    Assertions.assertEquals("concurrent", Files.readString(log.resolve(".inflight.tmp")));
                }
            }
        }
    }
}
