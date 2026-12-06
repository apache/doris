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

package org.apache.doris.thirdparty;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdException;
import com.github.luben.zstd.ZstdInputStream;
import com.github.luben.zstd.util.ZstdVersion;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Random;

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

    @Test
    void usesOneManagedProvider() throws Exception {
        // Reflection prevents javac from inlining the compile-time version constant.
        Assertions.assertEquals("1.6.0-1", ZstdVersion.class.getField("VERSION").get(null));
        Assertions.assertEquals(1, Collections.list(getClass().getClassLoader()
                .getResources("com/github/luben/zstd/Zstd.class")).size());
    }

    @Test
    void readsStandardFramesAndRejectsLegacyFrames() throws IOException {
        byte[] expected = "1\n".getBytes(StandardCharsets.UTF_8);
        Assertions.assertArrayEquals(expected, Zstd.decompress(STANDARD_FRAME, expected.length));
        Assertions.assertArrayEquals(expected, streamDecompress(STANDARD_FRAME));
        Assertions.assertThrows(ZstdException.class, () -> Zstd.decompress(LEGACY_FRAME, expected.length));
        Assertions.assertThrows(IOException.class, () -> streamDecompress(LEGACY_FRAME));
    }

    @Test
    void readsMultipleBlocksThroughSmallOutputBuffers() throws IOException {
        byte[] input = new byte[512 * 1024 + 17];
        new Random(42).nextBytes(input);
        byte[] compressed = Zstd.compress(input);
        Assertions.assertArrayEquals(input, Zstd.decompress(compressed, input.length));
        Assertions.assertArrayEquals(input, streamDecompress(compressed));
    }

    private byte[] streamDecompress(byte[] frame) throws IOException {
        try (ZstdInputStream input = new ZstdInputStream(new ByteArrayInputStream(frame));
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
