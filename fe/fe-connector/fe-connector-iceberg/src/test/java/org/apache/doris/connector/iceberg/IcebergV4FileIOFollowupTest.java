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

import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class IcebergV4FileIOFollowupTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void vanishedEncryptedCandidateIsTreatedAsMissing(boolean disappearsAtOpen) throws Exception {
        InputFile missing = new InputFile() {
            @Override
            public long getLength() {
                if (!disappearsAtOpen) {
                    throw new NotFoundException("Candidate disappeared");
                }
                return 8;
            }

            @Override
            public SeekableInputStream newStream() {
                throw new NotFoundException("Candidate disappeared");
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
        IcebergV4FileIO io = new IcebergV4FileIO(fileIO(missing), "memory://table", null);
        Method probe = IcebergV4FileIO.class.getDeclaredMethod("checkEncryptedManifestHeader", String.class);
        probe.setAccessible(true);
        Assertions.assertDoesNotThrow(() -> invoke(probe, io, missing.location()),
                "An existence probe cannot pin an unrelated relative candidate against deletion");
    }

    @Test
    void unrelatedProvenanceUpdateDoesNotWaitForRemoteHeader() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        InputFile blocked = new InputFile() {
            @Override
            public long getLength() {
                return 8;
            }

            @Override
            public SeekableInputStream newStream() {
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
            Future<?> header = workers.submit(() -> io.prepareManifest(manifest));
            try {
                Assertions.assertTrue(reading.await(10, TimeUnit.SECONDS));
                Future<Object> publication = workers.submit(() ->
                        invoke(remember, io, "BB.avro", "memory://table/BB.avro", 1L));
                Assertions.assertEquals("memory://table/BB.avro",
                        Assertions.assertDoesNotThrow(() -> publication.get(5, TimeUnit.SECONDS),
                                "Remote header IO must not hold the provenance map's hash-bin lock"));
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
