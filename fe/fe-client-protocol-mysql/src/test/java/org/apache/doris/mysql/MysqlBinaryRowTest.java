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

package org.apache.doris.mysql;

import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.qe.protocol.ProtocolSample;
import org.apache.doris.thrift.TPrimitiveType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Compares the column definitions that the frontend sends with a sample of the binary rows that the
 * backend sends after them, and reads each row as the definition says, like a client does. The
 * backend checks its side against the same file:
 * {@code be/test/exec/sink/writer/vmysql_result_writer_test.cpp}.
 */
public class MysqlBinaryRowTest {
    private static final String SAMPLE = "mysql-binary-rows.txt";

    /** These never are the type of a result column, except AGG_STATE, whose values only a backend can read. */
    private static final Set<TPrimitiveType> NOT_IN_THE_SAMPLE = EnumSet.of(TPrimitiveType.AGG_STATE,
            TPrimitiveType.INVALID_TYPE, TPrimitiveType.UNSUPPORTED, TPrimitiveType.ALL,
            TPrimitiveType.LAMBDA_FUNCTION, TPrimitiveType.BINARY, TPrimitiveType.DECIMAL_DEPRACTED,
            TPrimitiveType.UINT32, TPrimitiveType.UINT64, TPrimitiveType.FIXED_LENGTH_OBJECT);

    private static Stream<Arguments> sample() throws IOException {
        return ProtocolSample.readTable(SAMPLE).stream().map(row -> Arguments.of(row.toArray()));
    }

    @ParameterizedTest(name = "{0}: {2}")
    @MethodSource("sample")
    public void definitionFitsTheRow(String sqlType, String definition, String value, String row) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeField("c", ProtocolSample.typeOf(sqlType));
        ColumnDefinition column = new ColumnDefinition(serializer.toArray());
        Assertions.assertEquals(definition, column.toString());
        Assertions.assertEquals(value, column.read(parseBytes(row)));
    }

    @Test
    public void everyResultTypeIsInTheSample() throws IOException {
        Set<TPrimitiveType> missing = EnumSet.complementOf(EnumSet.copyOf(NOT_IN_THE_SAMPLE));
        for (String sqlType : sample().map(row -> (String) row.get()[0]).collect(Collectors.toList())) {
            missing.remove(ProtocolSample.typeOf(sqlType).getPrimitiveType().toThrift());
        }
        Assertions.assertTrue(missing.isEmpty(), "add " + missing + " to " + SAMPLE
                + ", with a row that the backend sends for them");
    }

    /** In the sample, {@code 03 'abc'} is the byte 03 and the text abc. */
    private static byte[] parseBytes(String cell) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        int text = cell.indexOf('\'');
        for (String hex : (text < 0 ? cell : cell.substring(0, text)).split(" ")) {
            bytes.write(Integer.parseInt(hex, 16));
        }
        if (text >= 0) {
            bytes.writeBytes(cell.substring(text + 1, cell.length() - 1).getBytes(StandardCharsets.UTF_8));
        }
        return bytes.toByteArray();
    }

    /** What a client knows of a column, and how it reads a value of it. */
    private static class ColumnDefinition {
        private final int charset;
        private final long length;
        private final MysqlColType type;
        private final int flags;
        private final int decimals;

        ColumnDefinition(byte[] packet) {
            ByteBuffer buffer = ByteBuffer.wrap(packet).order(ByteOrder.LITTLE_ENDIAN);
            // The catalog, and the names of the database, the table, and the column.
            for (int i = 0; i < 6; i++) {
                readText(buffer);
            }
            Assertions.assertEquals(12, buffer.get(), "length of the rest");
            charset = Short.toUnsignedInt(buffer.getShort());
            length = Integer.toUnsignedLong(buffer.getInt());
            type = MysqlColType.fromCode(Byte.toUnsignedInt(buffer.get()));
            flags = Short.toUnsignedInt(buffer.getShort());
            decimals = buffer.get();
        }

        @Override
        public String toString() {
            return String.join(" ", type.name().substring("MYSQL_TYPE_".length()), String.valueOf(charset),
                    String.valueOf(length), String.valueOf(flags), String.valueOf(decimals));
        }

        /** The value in a row that has only this column. */
        String read(byte[] packet) {
            ByteBuffer row = ByteBuffer.wrap(packet).order(ByteOrder.LITTLE_ENDIAN);
            Assertions.assertEquals(0, row.get(), "first byte");
            boolean isNull = (row.get() & 0x04) != 0;
            String value = isNull ? "NULL" : readValue(row);
            Assertions.assertEquals(0, row.remaining(), "bytes after the value " + value);
            return value;
        }

        private String readValue(ByteBuffer row) {
            switch (type) {
                case MYSQL_TYPE_TINY:
                    return String.valueOf(row.get());
                case MYSQL_TYPE_SHORT:
                    return String.valueOf(row.getShort());
                case MYSQL_TYPE_LONG:
                    return String.valueOf(row.getInt());
                case MYSQL_TYPE_LONGLONG:
                    return String.valueOf(row.getLong());
                case MYSQL_TYPE_FLOAT:
                    return String.valueOf(row.getFloat());
                case MYSQL_TYPE_DOUBLE:
                    return String.valueOf(row.getDouble());
                case MYSQL_TYPE_DATE:
                    return readDateTime(row).substring(0, "yyyy-MM-dd".length());
                case MYSQL_TYPE_DATETIME:
                    return readDateTime(row);
                case MYSQL_TYPE_TIME:
                    return readTime(row);
                default:
                    // Every other type travels as text, or as bytes in the character set binary.
                    byte[] bytes = readText(row);
                    return charset == 63 ? "0x" + toHex(bytes) : new String(bytes, StandardCharsets.UTF_8);
            }
        }

        private String readDateTime(ByteBuffer row) {
            int size = row.get();
            String date = String.format("%04d-%02d-%02d", row.getShort(), row.get(), row.get());
            String time = size < 7 ? "00:00:00" : String.format("%02d:%02d:%02d", row.get(), row.get(), row.get());
            return date + " " + time + fraction(size < 11 ? 0 : row.getInt());
        }

        private String readTime(ByteBuffer row) {
            int size = row.get();
            if (size == 0) {
                return "00:00:00" + fraction(0);
            }
            String sign = row.get() == 0 ? "" : "-";
            int days = row.getInt();
            return sign + String.format("%02d:%02d:%02d", days * 24 + row.get(), row.get(), row.get())
                    + fraction(size < 12 ? 0 : row.getInt());
        }

        // The definition says how many digits of the microseconds a client shows.
        private String fraction(int microseconds) {
            return decimals == 0 ? "" : "." + String.format("%06d", microseconds).substring(0, decimals);
        }

        private static byte[] readText(ByteBuffer buffer) {
            // Longer texts take more bytes for the length; the sample has none.
            byte[] bytes = new byte[Byte.toUnsignedInt(buffer.get())];
            buffer.get(bytes);
            return bytes;
        }

        private static String toHex(byte[] bytes) {
            StringBuilder hex = new StringBuilder();
            for (byte b : bytes) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        }
    }
}
