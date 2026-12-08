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

import org.apache.doris.common.Config;
import org.apache.doris.thrift.TExternalScanRange;
import org.apache.doris.thrift.TFileEncryptionInfo;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TIcebergDeleteFileDesc;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

class FileScanRangeSizeTest {
    @Test
    void plaintextSingletonCanUseAnExplicitLargerPlannerBudget() throws Exception {
        long original = Config.external_scan_max_single_range_bytes;
        TScanRangeLocations range = range("file");
        TIcebergDeleteFileDesc delete = new TIcebergDeleteFileDesc().setPath("x".repeat(1024));
        range.getScanRange().getExtScanRange().getFileScanRange().getRanges().get(0).setTableFormatParams(
                new TTableFormatFileDesc().setIcebergParams(new TIcebergFileDesc()
                        .setDeleteFiles(java.util.Collections.nCopies(105000, delete))));
        try {
            Config.external_scan_max_single_range_bytes = (100L << 20) - (64L << 10);
            Assertions.assertThrows(IllegalArgumentException.class, () -> FileScanRangeSize.bytes(range));
            Config.external_scan_max_single_range_bytes = (128L << 20) - (64L << 10);
            Assertions.assertTrue(FileScanRangeSize.bytes(range) > (100L << 20),
                    "A plaintext singleton may fit an operator-configured larger unframed transport");
        } finally {
            Config.external_scan_max_single_range_bytes = original;
        }
    }

    @Test
    void invalidSingletonBudgetsFailBeforeSerialization() {
        long original = Config.external_scan_max_single_range_bytes;
        try {
            for (long limit : new long[] {0, -1, Long.MAX_VALUE}) {
                Config.external_scan_max_single_range_bytes = limit;
                Assertions.assertThrows(IllegalArgumentException.class, () -> FileScanRangeSize.bytes(range("file")));
            }
        } finally {
            Config.external_scan_max_single_range_bytes = original;
        }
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

    private static TScanRangeLocations range(String path) {
        return new TScanRangeLocations().setLocations(List.of()).setScanRange(new TScanRange().setExtScanRange(
                new TExternalScanRange().setFileScanRange(new TFileScanRange().setRanges(
                        List.of(new TFileRangeDesc().setPath(path))))));
    }
}
