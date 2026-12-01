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

import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

class DeltaLakeCreateDirectoriesTest {
    @TempDir
    Path warehouse;

    @Test
    void cleansReservedDirectoriesOnlyBeforePublication() throws Exception {
        Files.createDirectory(warehouse.resolve("db"));
        try (DeltaLakeFileIO io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            DeltaLakeFileSystemTableResolver resolver = new DeltaLakeFileSystemTableResolver(warehouse.toString(), io);
            for (String failure : List.of("before_publish", "after_publish", "other_writer")) {
                Path table = warehouse.resolve("db").resolve(failure);
                Path log = table.resolve("_delta_log");
                DefaultEngine engine = new DefaultEngine(io) {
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
                Assertions.assertThrows(MaxCommitRetryLimitReachedException.class,
                        () -> resolver.createTable(engine, DeltaLakeDdlTest.table(failure)
                                .properties(Map.of("delta.checkpointPolicy", "v2")).build()));
                if (failure.equals("before_publish")) {
                    Assertions.assertFalse(Files.exists(table));
                } else if (failure.equals("after_publish")) {
                    Assertions.assertTrue(Files.exists(log.resolve("00000000000000000000.json")));
                    Assertions.assertTrue(Files.isDirectory(log.resolve("_sidecars")));
                } else {
                    Assertions.assertEquals("concurrent", Files.readString(log.resolve(".inflight.tmp")));
                    Assertions.assertTrue(Files.isDirectory(log.resolve("_sidecars")));
                }
            }
        }
    }
}
