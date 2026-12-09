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
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;

import com.google.common.io.BaseEncoding;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.stream.Stream;
import java.util.zip.CRC32;

class DistributionLiteralEncodingTest {
    @ParameterizedTest
    @MethodSource("distributionLiterals")
    void testMatchesBeRoutingBytes(LiteralExpr literal, PrimitiveType type, String bytes, long expectedCrc) {
        ByteBuffer buffer = literal.getHashValue(type);
        Assertions.assertEquals(bytes, BaseEncoding.base16().lowerCase().encode(buffer.array(), 0, buffer.limit()));
        CRC32 crc = new CRC32();
        crc.update(buffer.array(), 0, buffer.limit());
        Assertions.assertEquals(expectedCrc, crc.getValue());
    }

    private static Stream<Arguments> distributionLiterals() throws AnalysisException {
        // Fixed byte sequences follow RawValue::zlib_crc32, including its legacy date/decimal formats.
        return Stream.of(
                Arguments.of(new BoolLiteral(false), PrimitiveType.BOOLEAN, "00", 3523407757L),
                Arguments.of(new BoolLiteral(true), PrimitiveType.BOOLEAN, "01", 2768625435L),
                Arguments.of(new IntLiteral(-123), PrimitiveType.TINYINT, "85", 1339070498L),
                Arguments.of(new IntLiteral(-12345), PrimitiveType.SMALLINT, "c7cf", 3468266583L),
                Arguments.of(new IntLiteral(-123456789), PrimitiveType.INT, "eb32a4f8", 2128096024L),
                Arguments.of(new IntLiteral(-1234567890123L), PrimitiveType.BIGINT,
                        "35fb048ee0feffff", 2352131499L),
                Arguments.of(new LargeIntLiteral(BigInteger.ONE.shiftLeft(100).negate().add(BigInteger.valueOf(12345))),
                        PrimitiveType.LARGEINT, "393000000000000000000000f0ffffff", 2326237452L),
                Arguments.of(decimal(9), PrimitiveType.DECIMAL32, "c7cfffff", 3993750049L),
                Arguments.of(decimal(18), PrimitiveType.DECIMAL64, "c7cfffffffffffff", 3742315142L),
                Arguments.of(decimal(38), PrimitiveType.DECIMAL128, "c7cfffffffffffffffffffffffffffff", 1897905511L),
                Arguments.of(decimal(76), PrimitiveType.DECIMAL256,
                        "c7cfffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", 3529620757L),
                Arguments.of(new DecimalLiteral(new BigDecimal("-12.345"),
                        ScalarType.createDecimalType(PrimitiveType.DECIMALV2, 27, 9)),
                        PrimitiveType.DECIMALV2, "f4ffffffffffffffc0b76feb", 2001809772L),
                Arguments.of(new DateLiteral(2024, 2, 29, Type.DATEV2), PrimitiveType.DATEV2,
                        "5dd00f00", 305275292L),
                Arguments.of(new DateLiteral(2024, 2, 29, 12, 34, 56, 123456,
                        ScalarType.createDatetimeV2Type(6)), PrimitiveType.DATETIMEV2,
                        "40e2818bac0bfa01", 1508285625L),
                Arguments.of(new DateLiteral(2024, 2, 29, 12, 34, 56, 123456,
                        ScalarType.createTimeStampTzType(6)), PrimitiveType.TIMESTAMPTZ,
                        "40e2818bac0bfa01", 1508285625L),
                Arguments.of(new TimeStampNsLiteral(1969, 12, 31, 23, 59, 59, 123456789),
                        PrimitiveType.TIMESTAMP_NS, "1503c1cbffffffff", 4200320643L),
                Arguments.of(new StringLiteral("abc"), PrimitiveType.CHAR, "616263", 891568578L),
                Arguments.of(new StringLiteral("中文"), PrimitiveType.VARCHAR, "e4b8ade69687", 1510599991L),
                Arguments.of(new StringLiteral("中文"), PrimitiveType.STRING, "e4b8ade69687", 1510599991L),
                Arguments.of(new UuidLiteral("00112233-4455-6677-8899-aabbccddeeff"), PrimitiveType.UUID,
                        "ffeeddccbbaa99887766554433221100", 1460664532L),
                Arguments.of(new NullLiteral(), PrimitiveType.IPV4, "00000000", 558161692L),
                Arguments.of(new NullLiteral(), PrimitiveType.IPV6, "00000000", 558161692L));
    }

    private static DecimalLiteral decimal(int precision) {
        return new DecimalLiteral(new BigDecimal("-123.45"), ScalarType.createDecimalV3Type(precision, 2));
    }
}
