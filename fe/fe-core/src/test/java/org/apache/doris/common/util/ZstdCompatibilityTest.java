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

package org.apache.doris.common.util;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;

class ZstdCompatibilityTest {
    // zstd 1.5.7 output for "1\n". This is a standard frame, not a legacy frame.
    private static final byte[] STANDARD_FRAME = {
            0x28, (byte) 0xb5, 0x2f, (byte) 0xfd, 0x20, 0x02, 0x11, 0, 0, 0x31, 0x0a
    };
    // zstd 0.7 output for the same input. Decoding these pre-0.8 frames is disabled.
    private static final byte[] LEGACY_FRAME = {
            0x27, (byte) 0xb5, 0x2f, (byte) 0xfd, 0x20, 0x02, 0x40, 0, 0x02, 0x31, 0x0a,
            (byte) 0xc0, 0, 0
    };

    private URLClassLoader hostLoader() throws Exception {
        // Surefire also includes connector test dependencies with embedded codecs.
        // Use the runtime scope selected by fe-lib.xml to test the FE host provider.
        String classpath = Files.readString(Path.of(System.getProperty("fe.host.runtime.classpath"))).trim();
        List<URL> urls = new ArrayList<>();
        for (String entry : classpath.split(Pattern.quote(File.pathSeparator))) {
            urls.add(Path.of(entry).toUri().toURL());
        }
        return new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader());
    }

    @Test
    void usesOneManagedProvider() throws Exception {
        try (URLClassLoader loader = hostLoader()) {
            Class<?> version = loader.loadClass("com.github.luben.zstd.util.ZstdVersion");
            Assertions.assertEquals("1.6.0-1", version.getField("VERSION").get(null));
            Assertions.assertEquals(1, Collections.list(loader
                    .getResources("com/github/luben/zstd/Zstd.class")).size());
        }
    }

    @Test
    void readsStandardFramesAndRejectsLegacyFrames() throws Exception {
        try (URLClassLoader loader = hostLoader()) {
            byte[] expected = "1\n".getBytes(StandardCharsets.UTF_8);
            Assertions.assertArrayEquals(expected, decompress(loader, STANDARD_FRAME, expected.length));
            Assertions.assertArrayEquals(expected, streamDecompress(loader, STANDARD_FRAME));
            InvocationTargetException error = Assertions.assertThrows(InvocationTargetException.class,
                    () -> decompress(loader, LEGACY_FRAME, expected.length));
            Assertions.assertEquals("com.github.luben.zstd.ZstdException", error.getCause().getClass().getName());
            Assertions.assertThrows(IOException.class, () -> streamDecompress(loader, LEGACY_FRAME));
        }
    }

    @Test
    void readsMultipleBlocksThroughSmallOutputBuffers() throws Exception {
        try (URLClassLoader loader = hostLoader()) {
            byte[] input = new byte[512 * 1024 + 17];
            new Random(42).nextBytes(input);
            byte[] compressed = (byte[]) loader.loadClass("com.github.luben.zstd.Zstd")
                    .getMethod("compress", byte[].class).invoke(null, input);
            Assertions.assertArrayEquals(input, decompress(loader, compressed, input.length));
            Assertions.assertArrayEquals(input, streamDecompress(loader, compressed));
        }
    }

    private byte[] decompress(ClassLoader loader, byte[] frame, int size) throws Exception {
        return (byte[]) loader.loadClass("com.github.luben.zstd.Zstd")
                .getMethod("decompress", byte[].class, int.class).invoke(null, frame, size);
    }

    private byte[] streamDecompress(ClassLoader loader, byte[] frame) throws Exception {
        try (InputStream input = (InputStream) loader.loadClass("com.github.luben.zstd.ZstdInputStream")
                .getConstructor(InputStream.class).newInstance(new ByteArrayInputStream(frame));
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[37];
            int length;
            while ((length = input.read(buffer)) != -1) {
                output.write(buffer, 0, length);
            }
            return output.toByteArray();
        }
    }
}
