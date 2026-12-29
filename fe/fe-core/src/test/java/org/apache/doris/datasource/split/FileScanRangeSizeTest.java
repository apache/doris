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

package org.apache.doris.datasource.split;

import org.apache.doris.thrift.TExternalScanRange;
import org.apache.doris.thrift.TFetchSplitBatchResult;
import org.apache.doris.thrift.TFileEncryptionInfo;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TIOStreamTransport;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

class FileScanRangeSizeTest {
    @Test
    void largeBinaryPayloadIsMeasuredWithoutEnforcingATransportLimit() {
        // Share the backing bytes so the test exercises wire accounting without allocating a large message.
        ByteBuffer payload = ByteBuffer.allocate(1 << 20);
        Map<Integer, ByteBuffer> keys = new LinkedHashMap<>();
        for (int index = 0; index < 101; index++) {
            keys.put(index, payload);
        }
        TScanRangeLocations range = range("file");
        TFileEncryptionInfo info = new TFileEncryptionInfo().setVersion(2).setKey(new byte[32])
                .setAadPrefix(new byte[0]).setColumnKeys(keys);
        range.getScanRange().getExtScanRange().getFileScanRange().getRanges().get(0).setTableFormatParams(
                new TTableFormatFileDesc().setIcebergParams(new TIcebergFileDesc().setEncryptionInfo(info)));
        long bytes = FileScanRangeSize.bytes(range);
        Assertions.assertTrue(bytes > (100L << 20));
        keys.remove(100);
        Assertions.assertEquals((1L << 20) + 8, bytes - FileScanRangeSize.bytes(range));
    }

    @Test
    void binarySizeIncludesProtectedKeyMapsAndMatchesRealWireBytes() throws Exception {
        Map<Integer, ByteBuffer> keys = new LinkedHashMap<>();
        for (int group = 0; group < 256; group++) {
            for (int column = 0; column < 64; column++) {
                keys.put((group << 16) | column, ByteBuffer.wrap(new byte[32]));
            }
        }
        TFileEncryptionInfo key = new TFileEncryptionInfo().setVersion(2).setKey(new byte[32])
                .setAadPrefix(new byte[0]).setColumnKeys(keys);
        TScanRangeLocations range = range("file");
        range.getScanRange().getExtScanRange().getFileScanRange().getRanges().get(0).setTableFormatParams(
                new TTableFormatFileDesc().setIcebergParams(new TIcebergFileDesc().setEncryptionInfo(key)));
        Assertions.assertEquals(new TSerializer(new TBinaryProtocol.Factory()).serialize(range).length,
                FileScanRangeSize.bytes(range));
        Assertions.assertTrue(FileScanRangeSize.bytes(range) > (512L << 10),
                "Diagnostic serialization redacts keys and must never be used for a wire-size budget");
    }

    @Test
    void utf8CountingMatchesJdkEncodingIncludingMalformedSurrogates() throws Exception {
        Random random = new Random(7391);
        for (int sample = 0; sample < 100; sample++) {
            StringBuilder text = new StringBuilder("ASCII-中文-😀-")
                    .append((char) 0xD800).append('-').append((char) 0xDC00).append('-');
            for (int index = 0; index < 256; index++) {
                text.append((char) random.nextInt(65536));
            }
            TScanRangeLocations range = range(text.toString());
            Assertions.assertEquals(new TSerializer(new TBinaryProtocol.Factory()).serialize(range).length,
                    FileScanRangeSize.bytes(range));
        }
    }

    @Test
    void splitResponsePreservesBinaryWireAndBoundsIndividualStringWrites() throws Exception {
        String partition = "a".repeat(8191) + "😀" + "中文".repeat(65000) + (char) 0xD800;
        TScanRangeLocations range = range("file");
        TFileEncryptionInfo key = new TFileEncryptionInfo().setKey(new byte[32]).setAadPrefix(new byte[0]);
        range.getScanRange().getExtScanRange().getFileScanRange().getRanges().get(0).setTableFormatParams(
                new TTableFormatFileDesc().setIcebergParams(new TIcebergFileDesc()
                        .setPartitionDataJson(partition).setEncryptionInfo(key)));
        TFetchSplitBatchResult result = new SplitBatchResult().setStatus(new TStatus(TStatusCode.OK))
                .setSplits(List.of(range));
        ByteArrayOutputStream output = new ByteArrayOutputStream() {
            @Override
            public void write(byte[] bytes, int offset, int length) {
                Assertions.assertTrue(bytes.length <= 32 * 1024, "Unexpected full-field UTF-8 allocation");
                super.write(bytes, offset, length);
            }
        };
        result.write(new TBinaryProtocol(new TIOStreamTransport(output)));
        Assertions.assertArrayEquals(new TSerializer(new TBinaryProtocol.Factory())
                .serialize(new TFetchSplitBatchResult(result)), output.toByteArray());
    }

    private static TScanRangeLocations range(String path) {
        return new TScanRangeLocations().setLocations(List.of()).setScanRange(new TScanRange().setExtScanRange(
                new TExternalScanRange().setFileScanRange(new TFileScanRange().setRanges(
                        List.of(new TFileRangeDesc().setPath(path))))));
    }
}
