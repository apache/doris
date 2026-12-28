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

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DorisReadTableMetadata;
import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class IcebergV4FileIOFollowupTest {
    @ParameterizedTest
    @ValueSource(strings = {"stat", "open", "read", "denied", "truncated", "unchecked"})
    void encryptedCandidateProbeOnlySkipsMissingFiles(String failure) throws Exception {
        AtomicInteger closes = new AtomicInteger();
        InputFile missing = new InputFile() {
            @Override
            public long getLength() {
                if ("stat".equals(failure)) {
                    throw new NotFoundException("Candidate disappeared");
                }
                return 8;
            }

            @Override
            public SeekableInputStream newStream() {
                if ("open".equals(failure)) {
                    throw new NotFoundException("Candidate disappeared");
                }
                return new SeekableInputStream() {
                    @Override
                    public long getPos() {
                        return 0;
                    }

                    @Override
                    public void seek(long position) {
                        Assertions.assertEquals(0, position);
                    }

                    @Override
                    public int read() throws IOException {
                        if ("truncated".equals(failure)) {
                            return -1;
                        }
                        if ("denied".equals(failure)) {
                            throw new IOException("Access denied");
                        }
                        if ("unchecked".equals(failure)) {
                            throw new IllegalStateException("First block failed");
                        }
                        throw new FileNotFoundException("Candidate disappeared");
                    }

                    @Override
                    public void close() {
                        closes.incrementAndGet();
                    }
                };
            }

            @Override
            public String location() {
                return "memory://table/candidate.avro";
            }

            @Override
            public boolean exists() {
                return true;
            }
        };
        if ("unchecked".equals(failure)) {
            Method header = IcebergV4FileIO.class.getDeclaredMethod("readAvroHeader", InputFile.class);
            header.setAccessible(true);
            IllegalStateException error = Assertions.assertThrows(IllegalStateException.class,
                    () -> invoke(header, null, missing));
            Assertions.assertEquals("First block failed", error.getMessage());
            Assertions.assertEquals(1, closes.get());
            return;
        }
        IcebergV4FileIO io = new IcebergV4FileIO(fileIO(missing), "memory://table", null);
        Method probe = IcebergV4FileIO.class.getDeclaredMethod("checkEncryptedManifestHeader", String.class);
        probe.setAccessible(true);
        if ("denied".equals(failure) || "truncated".equals(failure)) {
            Assertions.assertThrows(RuntimeIOException.class, () -> invoke(probe, io, missing.location()));
        } else {
            Assertions.assertEquals(false, invoke(probe, io, missing.location()),
                    "Do not reopen a candidate that disappeared during the header probe");
        }
    }

    @Test
    void currentRelativeListUsesThePrivateSnapshotWithoutLoadingHistory() throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(4)) {
            Table table = fixture.queryTableWithRelativeManifestList(true);
            TableMetadata metadata = DorisReadTableMetadata.copy(((BaseTable) table).operations().current());
            IcebergV4FileIO io = new IcebergV4FileIO(table.io(), table.location(), metadata);
            String path = metadata.currentSnapshot().manifestListLocation();
            Assertions.assertTrue(path.startsWith("/"));
            java.lang.reflect.Field loaded = TableMetadata.class.getDeclaredField("snapshotsLoaded");
            loaded.setAccessible(true);
            Assertions.assertFalse(loaded.getBoolean(metadata));
            io.newInputFile(path);
            Assertions.assertFalse(loaded.getBoolean(metadata));
        }
    }

    @Test
    void unrelatedProvenanceUpdateDoesNotWaitForRemoteHeader() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        InputFile blocked = new InputFile() {
            @Override
            public long getLength() {
                return 8;
            }

            @Override
            public SeekableInputStream newStream() {
                attempts.incrementAndGet();
                reading.countDown();
                try {
                    if (!release.await(20, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Header read was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                throw new NotFoundException("Controlled header failure");
            }

            @Override
            public String location() {
                return "memory://table/Aa.avro";
            }

            @Override
            public boolean exists() {
                return true;
            }
        };
        IcebergV4FileIO io = new IcebergV4FileIO(fileIO(blocked), "memory://table", null);
        Method remember = IcebergV4FileIO.class.getDeclaredMethod(
                "remember", String.class, String.class, Long.class);
        remember.setAccessible(true);
        Assertions.assertEquals("Aa.avro".hashCode(), "BB.avro".hashCode());
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            Table table = fixture.queryTable();
            GenericManifestFile manifest = (GenericManifestFile) table.currentSnapshot()
                    .allManifests(table.io()).get(0).copy();
            manifest.put(0, "Aa.avro");
            Assertions.assertNotNull(manifest.keyMetadata());
            IcebergV4FileIO first = io.withDelegate(fileIO(blocked));
            IcebergV4FileIO second = io.withDelegate(fileIO(blocked));
            Future<?> header = workers.submit(() -> first.prepareManifest(manifest));
            try {
                Assertions.assertTrue(reading.await(10, TimeUnit.SECONDS));
                Future<Object> publication = workers.submit(() ->
                        invoke(remember, io, "BB.avro", "memory://table/BB.avro", 1L));
                Assertions.assertEquals("memory://table/BB.avro",
                        Assertions.assertDoesNotThrow(() -> publication.get(5, TimeUnit.SECONDS),
                                "Remote header IO must not hold the provenance map's hash-bin lock"));
                CountDownLatch started = new CountDownLatch(1);
                Future<?> waiter = workers.submit(() -> {
                    started.countDown();
                    second.prepareManifest(manifest);
                });
                Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
                Assertions.assertThrows(java.util.concurrent.TimeoutException.class,
                        () -> waiter.get(250, TimeUnit.MILLISECONDS));
                Assertions.assertEquals(1, attempts.get());
                release.countDown();
                Assertions.assertInstanceOf(NotFoundException.class,
                        Assertions.assertThrows(java.util.concurrent.ExecutionException.class,
                                () -> waiter.get(5, TimeUnit.SECONDS)).getCause());
                Assertions.assertThrows(NotFoundException.class, () -> io.prepareManifest(manifest));
                Assertions.assertEquals(2, attempts.get(), "A failed in-flight read must be retryable");
            } finally {
                release.countDown();
                Assertions.assertThrows(java.util.concurrent.ExecutionException.class,
                        () -> header.get(10, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
            workers.shutdownNow();
            Assertions.assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private static Object invoke(Method method, Object target, Object... arguments) throws Exception {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            if (failure.getCause() instanceof Exception) {
                throw (Exception) failure.getCause();
            }
            throw failure;
        }
    }

    private static FileIO fileIO(InputFile input) {
        return new FileIO() {
            @Override
            public InputFile newInputFile(String path) {
                return input;
            }

            @Override
            public InputFile newInputFile(org.apache.iceberg.ManifestFile file) {
                return input;
            }

            @Override
            public OutputFile newOutputFile(String path) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteFile(String path) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
