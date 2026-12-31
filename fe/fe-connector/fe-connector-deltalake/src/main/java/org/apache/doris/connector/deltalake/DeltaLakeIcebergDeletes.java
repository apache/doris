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

import com.google.common.io.ByteStreams;
import com.google.common.io.CountingInputStream;
import org.roaringbitmap.RoaringBitmap;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.function.LongConsumer;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

/** Read the Delta DV array envelope one Roaring container group at a time for Iceberg export. */
final class DeltaLakeIcebergDeletes {
    private static final int NATIVE = 1681511376;
    private static final int PORTABLE = 1681511377;

    private DeltaLakeIcebergDeletes() {
    }

    static void visit(DeltaLakeFileIO io, TDeltaLakeDeletionVectorDesc vector, long records,
            LongConsumer consumer) throws IOException {
        int size = vector.getSizeInBytes();
        if (size < 8 || vector.getCardinality() <= 0 || vector.getCardinality() > records) {
            throw invalid("invalid size or cardinality");
        }
        if (vector.isSetInlineData()) {
            byte[] bytes = vector.getInlineData();
            if (bytes.length != size) {
                throw invalid("incorrect inline length");
            }
            positions(new ByteArrayInputStream(bytes), size, records, vector.getCardinality(), consumer);
            return;
        }
        String path = vector.getPath();
        long offset = vector.getOffset();
        long length = io.getFileStatus(path).getSize();
        if (offset < 0 || offset > length - size - 8L) {
            throw invalid("vector extends beyond its file");
        }
        try (var stream = io.newInputFile(path, length).newStream()) {
            stream.seek(offset);
            // Delta's on-disk frame has a big-endian length and CRC around a little-endian
            // payload. Limit the decoder so it cannot read the next vector in a shared file.
            var frame = new DataInputStream(stream);
            if (frame.readInt() != size) {
                throw invalid("incorrect frame length");
            }
            var checksum = new CRC32();
            var checked = new CheckedInputStream(ByteStreams.limit(frame, size), checksum);
            positions(new BufferedInputStream(checked), size, records, vector.getCardinality(), consumer);
            if (frame.readInt() != (int) checksum.getValue()) {
                throw invalid("checksum mismatch");
            }
        }
    }

    private static void positions(InputStream bytes, int size, long records, long cardinality,
            LongConsumer consumer) throws IOException {
        var counted = new CountingInputStream(bytes);
        var input = new DataInputStream(counted);
        int magic = Integer.reverseBytes(input.readInt());
        if (magic != PORTABLE && magic != NATIVE) {
            throw invalid("unrecognized encoding");
        }
        // Portable stores sparse high keys. The legacy native format uses consecutive keys
        // and stores the serialized length of each bitmap instead.
        long groups = magic == PORTABLE ? Long.reverseBytes(input.readLong()) : Integer.reverseBytes(input.readInt());
        if (groups < 1 || groups > (size - counted.getCount()) / 12) {
            throw invalid("invalid bitmap count");
        }
        long previous = -1;
        long actual = 0;
        for (int i = 0; i < groups; i++) {
            int header = Integer.reverseBytes(input.readInt());
            int high = magic == PORTABLE ? header : i;
            if (high <= previous || high == Integer.MAX_VALUE) {
                throw invalid("invalid or unordered bitmap key");
            }
            previous = high;
            var bitmap = new RoaringBitmap();
            long start = counted.getCount();
            bitmap.deserialize(input);
            long consumed = counted.getCount() - start;
            if (consumed != bitmap.serializedSizeInBytes() || magic == NATIVE && consumed != header) {
                throw invalid("incorrect bitmap length");
            }
            if (bitmap.getLongCardinality() > cardinality - actual) {
                throw invalid("excess positions");
            }
            var indices = bitmap.getIntIterator();
            long last = -1;
            while (indices.hasNext()) {
                if ((actual & 65535) == 0 && Thread.currentThread().isInterrupted()) {
                    throw new IOException("Delta Iceberg export interrupted");
                }
                long position = ((long) high << 32) | Integer.toUnsignedLong(indices.next());
                if (position <= last || position >= records || actual == cardinality) {
                    throw invalid("invalid or unordered row position");
                }
                last = position;
                consumer.accept(position);
                actual++;
            }
        }
        if (counted.getCount() != size || actual != cardinality) {
            throw invalid("payload length or cardinality mismatch");
        }
    }

    private static DorisConnectorException invalid(String reason) {
        return new DorisConnectorException("Invalid Delta deletion vector in Iceberg export: " + reason);
    }
}
