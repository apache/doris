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

package org.apache.doris.writer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

class LocalFileResourceCleanupTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void bufferedWriteFailureStillClosesDelegate(boolean failClose) throws Exception {
        IOException writeFailure = new IOException("write failed");
        IOException closeFailure = new IOException("close failed");
        int[] closes = {0};
        int[] writes = {0};
        BufferedWriter buffered = new BufferedWriter(new Writer() {
            @Override
            public void write(char[] chars, int offset, int length) throws IOException {
                writes[0]++;
                throw writeFailure;
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() throws IOException {
                closes[0]++;
                if (failClose) {
                    throw closeFailure;
                }
            }
        });
        buffered.write("buffered data");
        LocalFileJniWriter writer = writerWith(buffered);
        Assertions.assertSame(writeFailure, Assertions.assertThrows(IOException.class, writer::close));
        Assertions.assertArrayEquals(failClose ? new Throwable[] {closeFailure} : new Throwable[0],
                writeFailure.getSuppressed());
        writer.close();
        Assertions.assertEquals(1, writes[0], "close must flush the buffer only once");
        Assertions.assertEquals(1, closes[0]);
        Assertions.assertThrows(IOException.class, () -> buffered.write("closed"));
    }

    @Test
    void runtimeCloseFailureStillClearsWriter() throws Exception {
        RuntimeException failure = new IllegalStateException("close failed");
        int[] closes = {0};
        LocalFileJniWriter writer = writerWith(new BufferedWriter(new StringWriter()) {
            @Override
            public void close() {
                closes[0]++;
                throw failure;
            }
        });
        Assertions.assertSame(failure, Assertions.assertThrows(RuntimeException.class, writer::close));
        writer.close();
        Assertions.assertEquals(1, closes[0]);
    }

    @Test
    void successfulRealFileCloseCanBeRepeated(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("success.csv");
        BufferedWriter underlying = Files.newBufferedWriter(file);
        underlying.write("2,ok\n");
        LocalFileJniWriter writer = writerWith(underlying);
        writer.close();
        writer.close();
        Assertions.assertEquals("2,ok\n", Files.readString(file));
        Assertions.assertThrows(IOException.class, () -> underlying.write("closed"));
    }

    private static LocalFileJniWriter writerWith(BufferedWriter fileWriter) throws Exception {
        LocalFileJniWriter writer = new LocalFileJniWriter(1, Collections.emptyMap());
        Field field = LocalFileJniWriter.class.getDeclaredField("fileWriter");
        field.setAccessible(true);
        field.set(writer, fileWriter);
        return writer;
    }

}
