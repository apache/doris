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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MysqlColType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;

import com.google.common.base.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayOutputStream;
import java.io.UnsupportedEncodingException;
import java.nio.ByteBuffer;

// used for serialize memory data to byte stream of MySQL protocol
public class MysqlSerializer {
    private static final Logger LOG = LogManager.getLogger(MysqlSerializer.class);
    // ColumnDefinition41 flags: the column cannot be NULL (mysql_com.h NOT_NULL_FLAG).
    private static final int NOT_NULL_FLAG = 0x0001;
    // Charset index 33 (utf8_general_ci / utf8mb3) has mbmaxlen = 3 bytes per character.
    private static final int UTF8_MAX_BYTES_PER_CHAR = 3;
    private ByteArrayOutputStream out;
    private MysqlCapability capability;

    public static MysqlSerializer newInstance() {
        return new MysqlSerializer(new ByteArrayOutputStream(), MysqlCapability.DEFAULT_CAPABILITY);
    }

    public static MysqlSerializer newInstance(MysqlCapability capability) {
        return new MysqlSerializer(new ByteArrayOutputStream(), capability);
    }

    private MysqlSerializer(ByteArrayOutputStream out, MysqlCapability capability) {
        this.out = out;
        this.capability = capability;
    }

    // used after success handshake
    public void setCapability(MysqlCapability capability) {
        this.capability = capability;
    }

    public MysqlCapability getCapability() {
        return capability;
    }

    public void writeByte(byte value) {
        out.write(value);
    }

    public void writeNull() {
        writeByte((byte) (251 & 0xff));
    }

    public void writeBytes(byte[] value, int offset, int length) {
        out.write(value, offset, length);
    }

    public void reset() {
        out.reset();
    }

    public byte[] toArray() {
        return out.toByteArray();
    }

    public ByteBuffer toByteBuffer() {
        return ByteBuffer.wrap(out.toByteArray());
    }

    public void writeBytes(byte[] value) {
        writeBytes(value, 0, value.length);
    }

    public void writeInt1(int value) {
        writeByte((byte) (value & 0XFF));
    }

    public void writeInt2(int value) {
        writeByte((byte) value);
        writeByte((byte) (value >> 8));
    }

    public void writeInt3(int value) {
        writeByte((byte) value);
        writeByte((byte) (value >> 8));
        writeByte((byte) (value >> 16));
    }

    public void writeInt4(int value) {
        writeByte((byte) value);
        writeByte((byte) (value >> 8));
        writeByte((byte) (value >> 16));
        writeByte((byte) (value >> 24));
    }

    public void writeInt6(long value) {
        writeInt4((int) value);
        writeInt2((byte) (value >> 32));
    }

    public void writeInt8(long value) {
        writeInt4((int) value);
        writeInt4((int) (value >> 32));
    }

    public void writeVInt(long value) {
        if (value < 251) {
            writeByte((byte) value);
        } else if (value < 0x10000) {
            writeInt1(252);
            writeInt2((int) value);
        } else if (value < 0x1000000) {
            writeInt1(253);
            writeInt3((int) value);
        } else {
            writeInt1(254);
            writeInt8(value);
        }
    }

    public void writeLenEncodedString(String value) {
        try {
            byte[] buf = value.getBytes("UTF-8");
            writeVInt(buf.length);
            writeBytes(buf);
        } catch (UnsupportedEncodingException e) {
            LOG.warn("", e);
        }
    }

    // Write length-encoded raw bytes without any charset transcoding (for VARBINARY etc.)
    public void writeLenEncodedBytes(byte[] buf) {
        writeVInt(buf.length);
        writeBytes(buf);
    }

    public void writeEofString(String value) {
        try {
            byte[] buf = value.getBytes("UTF-8");
            writeBytes(buf);
        } catch (UnsupportedEncodingException e) {
            LOG.warn("", e);
        }
    }

    public void writeNulTerminateString(String value) {
        try {
            byte[] buf = value.getBytes("UTF-8");
            writeBytes(buf);
            writeByte((byte) 0);
        } catch (UnsupportedEncodingException e) {
            LOG.warn("", e);
        }
    }

    public void writeField(FieldInfo fieldInfo, Type type) {
        // Catalog Name: length encoded string
        writeLenEncodedString("def");
        // Schema: length encoded string
        writeLenEncodedString(fieldInfo.getSchema());
        // Table: length encoded string
        writeLenEncodedString(fieldInfo.getTable());
        // Origin Table: length encoded string
        writeLenEncodedString(fieldInfo.getOriginalTable());
        // Name: length encoded string
        writeLenEncodedString(fieldInfo.getName());
        // Original Name: length encoded string
        writeLenEncodedString(fieldInfo.getOriginalName());
        // length of the following fields(always 0x0c)
        writeVInt(0x0c);
        // Character set: two byte integer
        writeInt2(getMysqlResultSetFieldCharsetIndex(type));
        // Column length: four byte integer
        writeInt4(getMysqlTypeLength(type));
        // Column type: one byte integer
        writeInt1(getMysqlResultType(type).getCode());
        // Flags: two byte integer
        writeInt2(getMysqlFlags(type));
        // Decimals: one byte integer
        writeInt1(getMysqlDecimals(type));
        // filler: two byte integer
        writeInt2(0);
    }

    public void writeField(String db, String table, Column column, boolean sendDefault) {
        writeField(db, table, column, sendDefault, false);
    }

    /**
     * @param encodeNotNull whether ColumnDefinition41's NOT_NULL flag follows {@code column.isAllowNull()}.
     *        COM_FIELD_LIST passes true (the column is the display schema column this packet describes);
     *        prepared-statement output metadata does not encode this flag because its packet describes an
     *        OUTPUT slot whose nullability can differ from the original column (e.g. the nullable side of
     *        an outer join).
     */
    public void writeField(String db, String table, Column column, boolean sendDefault, boolean encodeNotNull) {
        // Catalog Name: length encoded string
        writeLenEncodedString("def");
        // Schema: length encoded string
        writeLenEncodedString(db);
        // Table: length encoded string
        writeLenEncodedString(table);
        // Origin Table: length encoded string
        writeLenEncodedString(table);
        // Name: length encoded string
        writeLenEncodedString(column.getName());
        // Original Name: length encoded string
        writeLenEncodedString(column.getName());
        // length of the following fields(always 0x0c)
        writeVInt(0x0c);
        // Character set: two byte integer
        writeInt2(getMysqlResultSetFieldCharsetIndex(column.getType()));
        // TODO(zhaochun): fix Column length: four byte integer
        writeInt4(getMysqlTypeLength(column.getType()));
        // Column type: one byte integer
        writeInt1(getMysqlResultType(column.getType()).getCode());
        // Flags: two byte integer
        int flags = getMysqlFlags(column.getType());
        if (encodeNotNull && !column.isAllowNull()) {
            flags |= NOT_NULL_FLAG;
        }
        writeInt2(flags);
        // Decimals: one byte integer
        writeInt1(getMysqlDecimals(column.getType()));
        // filler: two byte integer
        writeInt2(0);

        if (sendDefault) {
            // Sending default value.
            writeLenEncodedString(Strings.nullToEmpty(column.getDefaultValue()));
        }
    }

    // Format field with name and type.
    public void writeField(String colName, Type type) {
        // Catalog Name: length encoded string
        writeLenEncodedString("def");
        // Schema: length encoded string
        writeLenEncodedString("");
        // Table: length encoded string
        writeLenEncodedString("");
        // Origin Table: length encoded string
        writeLenEncodedString("");
        // Name: length encoded string
        writeLenEncodedString(colName);
        // Orignal Name: length encoded string
        writeLenEncodedString(colName);
        // length of the following fields(always 0x0c)
        writeVInt(0x0c);
        // Character set: two byte integer
        writeInt2(getMysqlResultSetFieldCharsetIndex(type));
        // Column length: four byte integer
        writeInt4(getMysqlTypeLength(type));
        // Column type: one byte integer
        writeInt1(getMysqlResultType(type).getCode());
        // Flags: two byte integer
        writeInt2(getMysqlFlags(type));
        // Decimals: one byte integer
        writeInt1(getMysqlDecimals(type));
        // filler: two byte integer
        writeInt2(0);
    }

    /**
     * Specify the display width of the returned data according to the MySQL type
     * todo:The driver determines the number of bytes per character according to
     * different character sets index
     *
     * @param type
     * @return
     */
    int getMysqlTypeLength(Type type) {
        switch (type.getPrimitiveType()) {
            // MySQL use Tinyint(1) to represent boolean
            case BOOLEAN:
                return 1;
            case TINYINT:
                return 4;
            case SMALLINT:
                return 6;
            case INT:
                return 11;
            case BIGINT:
                return 20;
            case FLOAT:
                return 12;
            case DOUBLE:
                return 22;
            case DATEV2:
            case DATE:
                return 10;
            case TIMESTAMPTZ:
                // yyyy-MM-dd HH:mm:ss[.ffffff]+HH:mm
                return 32;
            case TIMESTAMP_NS:
                // yyyy-MM-dd HH:mm:ss.nnnnnnnnn
                return 29;
            case DATETIME:
            case DATETIMEV2: {
                if (type.getPrimitiveType().isTimeType()) {
                    return 10;
                } else {
                    return 19;
                }
            }
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256: {
                // https://github.com/mysql/mysql-connector-j/blob/release/5.1/src/com/mysql/jdbc/ResultSetMetaData.java
                // in function: int getPrecision(int column)
                // f.getDecimals() > 0 ? clampedGetLength(f) - 1 + f.getPrecisionAdjustFactor()
                // :clampedGetLength(f) + f.getPrecisionAdjustFactor();
                // f.getDecimals() is return the value of scale, and precisionAdjustFactor = -1
                ScalarType decimalType = (ScalarType) type;
                int precision = decimalType.decimalPrecision();
                int scale = decimalType.decimalScale();
                if (scale > 0) {
                    precision += 2;
                } else {
                    precision += 1;
                }
                return precision;
            }
            case FILE:
                // Preserve the uint32 bit pattern for writeInt4, including lengths above INT_MAX.
                return (int) org.apache.doris.catalog.FileType.JSON_DISPLAY_LENGTH;
            case VARBINARY: {
                return type.getLength();
            }
            case CHAR: {
                int len = type.getLength();
                if (len < 0 || len > ScalarType.MAX_CHAR_LENGTH) {
                    len = ScalarType.MAX_CHAR_LENGTH;
                }
                return len * UTF8_MAX_BYTES_PER_CHAR;
            }
            case VARCHAR: {
                if (isTextCapacityVarchar(type)) {
                    return ScalarType.MAX_STRING_LENGTH;
                }
                int len = type.getLength();
                return (int) Math.min((long) len * UTF8_MAX_BYTES_PER_CHAR, Integer.MAX_VALUE);
            }
            case STRING: {
                // STRING maps to MYSQL_TYPE_BLOB (0xfc) and can hold up to MAX_STRING_LENGTH bytes.
                // Avoid multiplying by UTF8_MAX_BYTES_PER_CHAR, which would overflow int32.
                return ScalarType.MAX_STRING_LENGTH;
            }
            default:
                return 255;
        }
    }

    // this is used for decimal scale
    public int getMysqlDecimals(Type type) {
        if (isTimestampNs(type)) {
            return 0;
        }
        switch (type.getPrimitiveType()) {
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
            case DECIMAL256:
            case TIMEV2:
            case DATETIMEV2:
                return ((ScalarType) type).decimalScale();
            case FLOAT:
            case DOUBLE:
                return 31;
            default:
                return 0;
        }
    }

    private MysqlColType getMysqlResultType(Type type) {
        // MySQL's binary temporal value contains at most microseconds. TIMESTAMP_NS is
        // serialized by BE as a length-encoded string so the metadata must advertise a string too.
        if (isTimestampNs(type)) {
            return MysqlColType.MYSQL_TYPE_STRING;
        }
        // Unbounded VARCHAR expressions (len == -1) and VARCHAR values wider than MAX_VARCHAR_LENGTH
        // are not truncated at 65533 at runtime, so advertise text-capacity metadata (LONGTEXT).
        if (isTextCapacityVarchar(type)) {
            return MysqlColType.MYSQL_TYPE_BLOB;
        }
        return type.getPrimitiveType().toMysqlType();
    }

    private boolean isTextCapacityVarchar(Type type) {
        if (type.getPrimitiveType() != PrimitiveType.VARCHAR) {
            return false;
        }
        if (type instanceof ScalarType && ((ScalarType) type).isUnboundedVarchar()) {
            return true;
        }
        return type.getLength() > ScalarType.MAX_VARCHAR_LENGTH;
    }

    private boolean isTimestampNs(Type type) {
        return type.isTimeStampNs();
    }

    // see https://github.com/mysql/mysql-server/blob/trunk/include/mysql_com.h#L161
    private int getMysqlFlags(Type type) {
        int flags = 0;
        if (type.getPrimitiveType().isVarbinaryType()) {
            flags |= 128; //BINARY_FLAG
        }
        return flags;
    }

    /**
     * @return 33 (utf8_general_ci)
     * 63 (binary) others
     * https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_basic_character_set.html
     */
    private int getMysqlResultSetFieldCharsetIndex(Type type) {
        switch (type.getPrimitiveType()) {
            case VARBINARY:
                return 63; // binary
            default:
                return 33; // utf8_general_ci
        }
    }
}
