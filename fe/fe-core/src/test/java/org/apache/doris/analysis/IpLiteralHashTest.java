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

package org.apache.doris.analysis;

import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.AnalysisException;

import com.google.common.io.BaseEncoding;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

class IpLiteralHashTest {
    @ParameterizedTest
    @CsvSource({
            "0.0.0.0, 00000000, 558161692",
            "128.0.0.1, 01000080, 1950366553",
            "198.51.100.169, a96433c6, 3633703130",
            "255.255.255.255, ffffffff, 4294967295"
    })
    void testIpv4DistributionHash(String address, String bytes, long crc) throws AnalysisException {
        assertHash(new IPv4Literal(address), PrimitiveType.IPV4, bytes, crc);
    }

    @ParameterizedTest
    @CsvSource({
            "::, 00000000000000000000000000000000, 3971697493",
            "::1, 01000000000000000000000000000000, 1121180356",
            "2001:db8::1, 010000000000000000000000b80d0120, 2964864619",
            "2001:0DB8:0:0:0:0:0:1, 010000000000000000000000b80d0120, 2964864619",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff, ffffffffffffffffffffffffffffffff, 1068746266",
            "::ffff:192.0.2.1, 010200c0ffff00000000000000000000, 3683663142",
            "::ffff:c000:201, 010200c0ffff00000000000000000000, 3683663142"
    })
    void testIpv6DistributionHash(String address, String bytes, long crc) throws AnalysisException {
        assertHash(new IPv6Literal(address), PrimitiveType.IPV6, bytes, crc);
    }

    private static void assertHash(LiteralExpr literal, PrimitiveType type, String bytes, long expectedCrc) {
        // BE tablet routing hashes the little-endian 4/16-byte value with zlib CRC32.
        ByteBuffer buffer = literal.getHashValue(type);
        Assertions.assertEquals(0, buffer.position());
        Assertions.assertEquals(bytes.length() / 2, buffer.limit());
        Assertions.assertArrayEquals(BaseEncoding.base16().lowerCase().decode(bytes), buffer.array());
        CRC32 crc = new CRC32();
        crc.update(buffer.array(), 0, buffer.limit());
        Assertions.assertEquals(expectedCrc, crc.getValue());
    }
}
