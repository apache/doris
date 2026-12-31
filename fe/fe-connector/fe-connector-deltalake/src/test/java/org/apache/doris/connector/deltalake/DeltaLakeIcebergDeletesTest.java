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
import org.apache.doris.thrift.TDeltaLakeDeletionVectorDesc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.RoaringBitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;

class DeltaLakeIcebergDeletesTest extends DeltaLakeWriteTestBase {
    private static byte[] encode(boolean portable, int secondKey) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(Integer.reverseBytes(portable ? 1681511377 : 1681511376));
            if (portable) {
                out.writeLong(Long.reverseBytes(2L));
            } else {
                out.writeInt(Integer.reverseBytes(2));
            }
            for (int key : List.of(0, secondKey)) {
                var bitmap = new RoaringBitmap();
                bitmap.add(7);
                bitmap.add(Integer.MIN_VALUE);
                bitmap.add(-1);
                out.writeInt(Integer.reverseBytes(portable ? key : bitmap.serializedSizeInBytes()));
                bitmap.serialize(out);
            }
        }
        return bytes.toByteArray();
    }

    private static TDeltaLakeDeletionVectorDesc inline(byte[] bytes) {
        return new TDeltaLakeDeletionVectorDesc().setInlineData(bytes).setSizeInBytes(bytes.length).setCardinality(6L);
    }

    private List<Long> positions(TDeltaLakeDeletionVectorDesc dv, long rows) throws IOException {
        List<Long> result = new ArrayList<>();
        DeltaLakeIcebergDeletes.visit(runtime.fileIO(), dv, rows, result::add);
        return result;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readsUnsignedPositionsAndSparseHighKeysFromInlineAndSharedFileFrames(boolean portable) throws Exception {
        int key = portable ? 3 : 1;
        byte[] payload = encode(portable, key);
        long base = (long) key << 32;
        long last = base + 0xffffffffL;
        var expected = List.of(7L, 0x80000000L, 0xffffffffL, base + 7L, base + 0x80000000L, last);
        Assertions.assertEquals(expected, positions(inline(payload), last + 1));
        Assertions.assertThrows(DorisConnectorException.class, () -> positions(inline(payload), last));

        var file = warehouse.resolve("positions.bin");
        CRC32 crc = new CRC32();
        crc.update(payload);
        var frame = ByteBuffer.allocate(payload.length + 17);
        frame.putInt(123).put((byte) 1).putInt(payload.length).put(payload).putInt((int) crc.getValue()).putInt(999);
        Files.write(file, frame.array());
        var disk = new TDeltaLakeDeletionVectorDesc().setPath(file.toUri().toString())
                .setOffset(5).setSizeInBytes(payload.length).setCardinality(6L);
        Assertions.assertEquals(expected, positions(disk, last + 1));
        frame.putInt(9 + payload.length, (int) crc.getValue() ^ 1);
        Files.write(file, frame.array());
        Assertions.assertThrows(DorisConnectorException.class, () -> positions(disk, last + 1));
        disk.setOffset(Long.MAX_VALUE);
        Assertions.assertThrows(DorisConnectorException.class, () -> positions(disk, last + 1));
    }

    @Test
    void rejectsAmbiguousArrayHeadersAndTrailingBytes() throws Exception {
        var valid = encode(true, 2);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> positions(inline(valid).setCardinality(7), Long.MAX_VALUE));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> positions(inline(valid).setCardinality(5), Long.MAX_VALUE));
        byte[] wrongLength = encode(false, 1);
        ByteBuffer.wrap(wrongLength).order(ByteOrder.LITTLE_ENDIAN).putInt(8, Integer.MAX_VALUE);
        for (byte[] broken : List.of(encode(true, 0), encode(true, -2), wrongLength,
                Arrays.copyOf(valid, valid.length + 1), new byte[16])) {
            Assertions.assertThrows(DorisConnectorException.class, () -> positions(inline(broken), Long.MAX_VALUE));
        }
    }
}
