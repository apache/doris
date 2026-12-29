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

package org.apache.doris.jdbc;

import org.apache.doris.common.jni.vec.ColumnType;
import org.apache.doris.common.jni.vec.ColumnType.Type;
import org.apache.doris.common.jni.vec.ColumnValueConverter;
import org.apache.doris.common.jni.vec.VectorTable;

import com.google.common.collect.Lists;
import org.apache.log4j.Logger;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

public class PostgreSQLJdbcExecutor extends BaseJdbcExecutor {
    private static final Logger LOG = Logger.getLogger(PostgreSQLJdbcExecutor.class);
    private static final Instant MIN_TIMESTAMP = LocalDateTime.of(0, 1, 1, 0, 0).toInstant(ZoneOffset.UTC);
    private static final Instant MAX_TIMESTAMP = LocalDateTime.of(10000, 1, 1, 0, 0).toInstant(ZoneOffset.UTC);

    private static LocalDateTime toDorisTimestamp(Instant value) {
        // PostgreSQL supports BC years and infinities. Reject them before Timestamp/packed JNI
        // conversion can overflow into an unrelated date or emit an invalid offset-only value.
        if (value.isBefore(MIN_TIMESTAMP) || !value.isBefore(MAX_TIMESTAMP)) {
            return null;
        }
        return LocalDateTime.ofInstant(value, ZoneOffset.UTC);
    }

    public PostgreSQLJdbcExecutor(byte[] thriftParams) throws Exception {
        super(thriftParams);
    }

    @Override
    protected void setTimestampTz(int parameterIndex, LocalDateTime value) throws SQLException {
        // Declare the parameter as an instant so PostgreSQL never interprets UTC fields in its session zone.
        preparedStatement.setObject(parameterIndex, value.atOffset(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
    }

    @Override
    protected void initializeBlock(int columnCount, String[] replaceStringList, int batchSizeNum,
            VectorTable outputTable) {
        for (int i = 0; i < columnCount; ++i) {
            if (outputTable.getColumnType(i).getType() == Type.DATETIME
                    || outputTable.getColumnType(i).getType() == Type.DATETIMEV2
                    || outputTable.getColumnType(i).getType() == Type.TIMESTAMPTZ) {
                block.add(new Object[batchSizeNum]);
            } else if (outputTable.getColumnType(i).getType() == Type.STRING
                    || outputTable.getColumnType(i).getType() == Type.ARRAY) {
                block.add(new Object[batchSizeNum]);
            } else {
                block.add(outputTable.getColumn(i).newObjectContainerArray(batchSizeNum));
            }
        }
    }

    @Override
    protected Object getColumnValue(int columnIndex, ColumnType type, String[] replaceStringList) throws SQLException {
        switch (type.getType()) {
            case UUID: {
                // JNI requires UUID objects even when the driver exposes canonical text.
                String value = resultSet.getString(columnIndex + 1);
                return value == null ? null : java.util.UUID.fromString(value);
            }
            case BOOLEAN:
                return resultSet.getObject(columnIndex + 1, Boolean.class);
            case SMALLINT:
                return resultSet.getObject(columnIndex + 1, Short.class);
            case INT:
                return resultSet.getObject(columnIndex + 1, Integer.class);
            case BIGINT:
                return resultSet.getObject(columnIndex + 1, Long.class);
            case FLOAT:
                return resultSet.getObject(columnIndex + 1, Float.class);
            case DOUBLE:
                return resultSet.getObject(columnIndex + 1, Double.class);
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
                return resultSet.getObject(columnIndex + 1, BigDecimal.class);
            case DATE:
            case DATEV2:
                return resultSet.getObject(columnIndex + 1, LocalDate.class);
            case DATETIME:
            case DATETIMEV2:
            case CHAR:
            case VARCHAR:
            case STRING:
                return resultSet.getObject(columnIndex + 1);
            case VARBINARY:
                return resultSet.getBytes(columnIndex + 1);
            case TIMESTAMPTZ:
                OffsetDateTime offsetDateTime = resultSet.getObject(columnIndex + 1, OffsetDateTime.class);
                if (offsetDateTime == null) {
                    return null;
                } else {
                    return toDorisTimestamp(offsetDateTime.toInstant());
                }
            case ARRAY:
                Array array = resultSet.getArray(columnIndex + 1);
                if (array == null) {
                    return null;
                }
                try {
                    if (type.getChildTypes().get(0).getType() == Type.STRING) {
                        return readStringArray(array);
                    }
                    return convertArrayToList(array.getArray());
                } finally {
                    array.free();
                }
            default:
                throw new IllegalArgumentException("Unsupported column type: " + type.getType());
        }
    }

    private static List<?> readStringArray(Array array) throws SQLException {
        String baseType = array.getBaseTypeName();
        // pgJDBC already returns strings for these types. Avoid building a result row per element.
        int jdbcType = array.getBaseType();
        if (jdbcType == Types.CHAR || jdbcType == Types.VARCHAR
                || "json".equals(baseType) || "jsonb".equals(baseType)) {
            return convertArrayToList(array.getArray());
        }
        // For types mapped to STRING, getArray() can return non-String objects or fail
        // decoding values such as numeric NaN as BigDecimal. Read the driver text directly.
        List<String> values = new ArrayList<>();
        try (ResultSet elements = array.getResultSet()) {
            while (elements.next()) {
                values.add(elements.getString(2));
            }
        }
        return values;
    }

    @Override
    protected ColumnValueConverter getOutputConverter(ColumnType columnType, String replaceString) {
        switch (columnType.getType()) {
            case DATETIME:
            case DATETIMEV2:
                return createConverter(input -> {
                    if (input instanceof Timestamp) {
                        return ((Timestamp) input).toLocalDateTime();
                    } else if (input instanceof OffsetDateTime) {
                        return ((OffsetDateTime) input).toLocalDateTime();
                    } else {
                        return input;
                    }
                }, LocalDateTime.class);
            case TIMESTAMPTZ:
                return createConverter(input -> {
                    if (input instanceof Timestamp) {
                        return toDorisTimestamp(((Timestamp) input).toInstant());
                    } else {
                        return input;
                    }
                }, LocalDateTime.class);
            case CHAR:
                return createConverter(
                        input -> trimSpaces(input.toString()), String.class);
            case STRING:
                return createConverter(input -> {
                    if (input instanceof java.sql.Time) {
                        return timeToString((java.sql.Time) input);
                    } else if (input instanceof byte[]) {
                        return pgByteArrayToHexString((byte[]) input);
                    } else {
                        return input.toString();
                    }
                }, String.class);
            case ARRAY:
                return createConverter(
                        (Object input) -> convertArray((List<?>) input, columnType.getChildTypes().get(0)),
                        List.class);
            default:
                return null;
        }
    }

    private static String pgByteArrayToHexString(byte[] bytes) {
        StringBuilder hexString = new StringBuilder("\\x");
        for (byte b : bytes) {
            hexString.append(String.format("%02x", b & 0xff));
        }
        return hexString.toString();
    }

    private static List<Object> convertArrayToList(Object array) {
        if (array == null) {
            return null;
        }

        int length = java.lang.reflect.Array.getLength(array);
        List<Object> list = new ArrayList<>(length);

        for (int i = 0; i < length; i++) {
            Object element = java.lang.reflect.Array.get(array, i);
            list.add(element);
        }

        return list;
    }

    private List<?> convertArray(List<?> array, ColumnType type) {
        if (array == null) {
            return null;
        }
        switch (type.getType()) {
            case UUID: {
                List<java.util.UUID> result = new ArrayList<>(array.size());
                for (Object value : array) {
                    result.add(value == null ? null : java.util.UUID.fromString(value.toString()));
                }
                return result;
            }
            case DATE:
            case DATEV2: {
                List<LocalDate> result = new ArrayList<>();
                for (Object element : array) {
                    if (element == null) {
                        result.add(null);
                    } else {
                        result.add(((Date) element).toLocalDate());
                    }
                }
                return result;
            }
            case DATETIME:
            case DATETIMEV2: {
                List<LocalDateTime> result = new ArrayList<>();
                for (Object element : array) {
                    if (element == null) {
                        result.add(null);
                    } else {
                        if (element instanceof Timestamp) {
                            result.add(((Timestamp) element).toLocalDateTime());
                        } else if (element instanceof OffsetDateTime) {
                            result.add(((OffsetDateTime) element).toLocalDateTime());
                        } else {
                            result.add((LocalDateTime) element);
                        }
                    }
                }
                return result;
            }
            case TIMESTAMPTZ: {
                List<LocalDateTime> result = new ArrayList<>(array.size());
                for (Object element : array) {
                    // pgjdbc returns Timestamp[] even for timestamptz arrays. Preserve the instant
                    // before JNI materializes LocalDateTime[], including inside nested arrays.
                    result.add(element == null ? null
                            : toDorisTimestamp(((Timestamp) element).toInstant()));
                }
                return result;
            }
            case ARRAY:
                List<List<?>> resultArray = Lists.newArrayList();
                for (Object element : array) {
                    if (element == null) {
                        resultArray.add(null);
                    } else {
                        List<?> nestedList = convertArrayToList(element);
                        resultArray.add(convertArray(nestedList, type.getChildTypes().get(0)));
                    }
                }
                return resultArray;
            default:
                return array;
        }
    }
}
