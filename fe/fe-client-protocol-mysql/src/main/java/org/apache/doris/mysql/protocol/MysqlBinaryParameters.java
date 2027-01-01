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

package org.apache.doris.mysql.protocol;

import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.common.Config;
import org.apache.doris.foundation.util.ByteBufferUtil;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Optional;

/** Reads the parameters of a COM_STMT_EXECUTE, which arrive in the binary format of the MySQL protocol. */
public final class MysqlBinaryParameters {
    private MysqlBinaryParameters() {
    }

    /**
    ** get paramter length, port from  mysql get_param_length
    **/
    private static int getParmLen(ByteBuffer data) {
        int maxLen = data.remaining();
        if (maxLen < 1) {
            return 0;
        }
        // get and advance 1 byte
        int len = MysqlProto.readInt1(data);
        if (len == 252) {
            if (maxLen < 3) {
                return 0;
            }
            // get and advance 2 bytes
            return MysqlProto.readInt2(data);
        } else if (len == 253) {
            if (maxLen < 4) {
                return 0;
            }
            // get and advance 3 bytes
            return MysqlProto.readInt3(data);
        } else if (len == 254) {
            /*
            In our client-server protocol all numbers bigger than 2^24
            stored as 8 bytes with uint8korr. Here we always know that
            parameter length is less than 2^4 so we don't look at the second
            4 bytes. But still we need to obey the protocol hence 9 in the
            assignment below.
            */
            if (maxLen < 9) {
                return 0;
            }
            len = MysqlProto.readInt4(data);
            MysqlProto.readFixedString(data, 4);
            return len;
        } else if (len == 255) {
            return 0;
        } else {
            return len;
        }
    }

    /**
     * Retrieves a Literal object based on the MySQL type and the data provided.
     *
     * @param mysqlType the MySQL type identifier
     * @param isUnsigned true if it is an unsigned type
     * @param data      the ByteBuffer containing the data
     * @return a Literal object corresponding to the MySQL type
     * @throws AnalysisException if the MySQL type is unsupported or if data conversion fails
     * @link  <a href="https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_binary_resultset.html">...</a>.
     */
    public static Literal getLiteralByMysqlType(MysqlColType mysqlType, boolean isUnsigned, ByteBuffer data)
            throws AnalysisException {
        Literal literal = null;
        // If this is an unsigned numeric type, we convert it by using larger data types. For example, we can use
        // small int to represent unsigned tiny int (0-255), big int to represent unsigned ints (0-2 ^ 32-1),
        // and so on.
        switch (mysqlType) {
            case MYSQL_TYPE_TINY:
                literal = !isUnsigned
                    ? new TinyIntLiteral(data.get()) :
                        new SmallIntLiteral(ByteBufferUtil.getUnsignedByte(data));
                break;
            case MYSQL_TYPE_SHORT:
                literal = !isUnsigned
                    ? new SmallIntLiteral((short) data.getChar()) :
                        new IntegerLiteral(ByteBufferUtil.getUnsignedShort(data));
                break;
            case MYSQL_TYPE_LONG:
                literal = !isUnsigned
                    ? new IntegerLiteral(data.getInt()) :
                        new BigIntLiteral(ByteBufferUtil.getUnsignedInt(data));
                break;
            case MYSQL_TYPE_LONGLONG:
                literal = !isUnsigned
                    ? new BigIntLiteral(data.getLong()) :
                        new LargeIntLiteral(new BigInteger(Long.toUnsignedString(data.getLong())));
                break;
            case MYSQL_TYPE_FLOAT:
                literal = new FloatLiteral(data.getFloat());
                break;
            case MYSQL_TYPE_DOUBLE:
                literal = new DoubleLiteral(data.getDouble());
                break;
            case MYSQL_TYPE_DECIMAL:
            case MYSQL_TYPE_NEWDECIMAL:
                literal = handleDecimalLiteral(data);
                break;
            case MYSQL_TYPE_DATE:
                literal = handleDateLiteral(data);
                break;
            case MYSQL_TYPE_DATETIME:
            case MYSQL_TYPE_TIMESTAMP:
            case MYSQL_TYPE_TIMESTAMP2:
                literal = handleDateTimeLiteral(data);
                break;
            case MYSQL_TYPE_TIME:
            case MYSQL_TYPE_TIME2:
                literal = handleTimeLiteral(data);
                break;
            case MYSQL_TYPE_STRING:
            case MYSQL_TYPE_VARSTRING:
            case MYSQL_TYPE_VARCHAR:
                literal = handleStringLiteral(mysqlType, data);
                break;
            case MYSQL_TYPE_TINY_BLOB:
            case MYSQL_TYPE_MEDIUM_BLOB:
            case MYSQL_TYPE_LONG_BLOB:
            case MYSQL_TYPE_BLOB:
                literal = new VarBinaryLiteral(MysqlProto.readLenEncodedString(data));
                break;
            default:
                throw new AnalysisException("Unsupported MySQL type: " + mysqlType);
        }
        return literal;
    }

    private static Literal handleDecimalLiteral(ByteBuffer data) throws AnalysisException {
        int len = getParmLen(data);
        byte[] bytes = new byte[len];
        data.get(bytes);
        try {
            String value = new String(bytes);
            BigDecimal v = new BigDecimal(value);
            if (Config.enable_decimal_conversion) {
                return DecimalV3Literal.createWithCheck256(v);
            }
            return new DecimalLiteral(v);
        } catch (NumberFormatException e) {
            throw new AnalysisException("Invalid decimal literal", e);
        }
    }

    private static Literal handleDateLiteral(ByteBuffer data) throws AnalysisException {
        if (!data.hasRemaining()) {
            throw new AnalysisException("Missing binary DATE parameter length");
        }
        int len = MysqlProto.readInt1(data);
        if (len != 0 && len != 4 && len != 7 && len != 11) {
            throw new AnalysisException("Invalid binary DATE parameter length: " + len);
        }
        if (data.remaining() < len) {
            throw new AnalysisException("Truncated binary DATE parameter");
        }
        int year = 0;
        int month = 1;
        int day = 1;
        if (len != 0) {
            int end = data.position() + len;
            year = data.getChar();
            month = data.get();
            day = data.get();
            // Some clients include time fields in DATE. Consume them before reading the next parameter.
            data.position(end);
        }
        if (Config.enable_date_conversion) {
            return new DateV2Literal(year, month, day);
        }
        return new DateLiteral(year, month, day);
    }

    private static Literal handleDateTimeLiteral(ByteBuffer data) {
        int len = getParmLen(data);
        if (len >= 4) {
            int year = (int) data.getChar();
            int month = (int) data.get();
            int day = (int) data.get();
            int hour = 0;
            int minute = 0;
            int second = 0;
            int microsecond = 0;
            if (len > 4) {
                hour = (int) data.get();
                minute = (int) data.get();
                second = (int) data.get();
            }
            if (len > 7) {
                microsecond = data.getInt();
            }
            if (Config.enable_date_conversion) {
                return new DateTimeV2Literal(DateTimeV2Type.MAX,
                        year, month, day, hour, minute, second, microsecond);
            }
            return new DateTimeLiteral(DateTimeType.INSTANCE, year, month, day, hour, minute, second, microsecond);
        } else {
            if (Config.enable_date_conversion) {
                return new DateTimeV2Literal(0, 1, 1, 0, 0, 0);
            }
            return new DateTimeLiteral(0, 1, 1, 0, 0, 0);
        }
    }

    // Protocol::MYSQL_TYPE_TIME: length 0 is 00:00:00; 8 carries is_negative, days, hours,
    // minutes, seconds; 12 adds microseconds.
    private static Literal handleTimeLiteral(ByteBuffer data) throws AnalysisException {
        if (!data.hasRemaining()) {
            throw new AnalysisException("Missing binary TIME parameter length");
        }
        int len = MysqlProto.readInt1(data);
        if (len != 0 && len != 8 && len != 12) {
            throw new AnalysisException("Invalid binary TIME parameter length: " + len);
        }
        if (data.remaining() < len) {
            throw new AnalysisException("Truncated binary TIME parameter");
        }
        if (len == 0) {
            return new TimeV2Literal(0, 0, 0, 0, 6, false);
        }
        int sign = MysqlProto.readInt1(data);
        if (sign != 0 && sign != 1) {
            throw new AnalysisException("Invalid binary TIME parameter sign: " + sign);
        }
        long days = Integer.toUnsignedLong(data.getInt());
        long hours = days * 24 + MysqlProto.readInt1(data);
        int minute = MysqlProto.readInt1(data);
        int second = MysqlProto.readInt1(data);
        int microsecond = len == 12 ? data.getInt() : 0;
        try {
            return new TimeV2Literal(Math.toIntExact(hours), minute, second, microsecond, 6, sign == 1);
        } catch (ArithmeticException e) {
            throw new AnalysisException("Binary TIME parameter is out of range", e);
        }
    }

    private static Literal handleStringLiteral(MysqlColType mysqlType, ByteBuffer data) {
        int strLen = getParmLen(data);
        strLen = Math.min(strLen, data.remaining());
        byte[] bytes = new byte[strLen];
        data.get(bytes);
        // Connector/J setBytes and Connector/ODBC binary bindings also use the string wire types.
        // Preserve bytes that cannot be represented as UTF-8 instead of replacing them with U+FFFD.
        // Valid UTF-8 retains the existing text type because the wire type cannot distinguish it
        // from a text binding.
        VarBinaryLiteral binary = new VarBinaryLiteral(bytes);
        Optional<String> text = binary.toUtf8String();
        if (!text.isPresent()) {
            return binary;
        }
        return mysqlType == MysqlColType.MYSQL_TYPE_VARCHAR
                ? new VarcharLiteral(text.get()) : new StringLiteral(text.get());
    }
}
