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

import org.apache.doris.jni.spi.vec.ColumnType;
import org.apache.doris.jni.spi.vec.ColumnValueConverter;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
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

/**
 * PostgreSQL-specific type handler.
 * Key specializations:
 * - TIMESTAMPTZ: OffsetDateTime → LocalDateTime conversion
 * - ARRAY: PgArray handling
 * - CHAR trimming
 * - STRING: Time and byte[] conversion
 */
public class PostgreSQLTypeHandler extends DefaultTypeHandler {

    @Override
    public Object getColumnValue(ResultSet rs, int columnIndex, ColumnType type,
                                 ResultSetMetaData metadata) throws SQLException {
        switch (type.getType()) {
            case UUID: {
                // Driver UUID objects and textual GUIDs share the canonical JDBC string form.
                String value = rs.getString(columnIndex);
                return value == null ? null : java.util.UUID.fromString(value);
            }
            case BOOLEAN:
                return rs.getObject(columnIndex, Boolean.class);
            case SMALLINT:
                return rs.getObject(columnIndex, Short.class);
            case INT:
                return rs.getObject(columnIndex, Integer.class);
            case BIGINT:
                return rs.getObject(columnIndex, Long.class);
            case FLOAT:
                return rs.getObject(columnIndex, Float.class);
            case DOUBLE:
                return rs.getObject(columnIndex, Double.class);
            case DECIMALV2:
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
                return rs.getObject(columnIndex, BigDecimal.class);
            case DATE:
            case DATEV2:
                return rs.getObject(columnIndex, LocalDate.class);
            case DATETIME:
            case DATETIMEV2:
                return rs.getObject(columnIndex);
            case CHAR:
            case VARCHAR:
            case STRING:
                return rs.getObject(columnIndex);
            case VARBINARY:
                return rs.getBytes(columnIndex);
            case TIMESTAMPTZ: {
                OffsetDateTime odt = rs.getObject(columnIndex, OffsetDateTime.class);
                return odt == null ? null : toDorisTimestamp(odt.toInstant());
            }
            case ARRAY: {
                Array array = rs.getArray(columnIndex);
                if (array == null) {
                    return null;
                }
                try {
                    if (type.getChildTypes().get(0).getType() == ColumnType.Type.STRING) {
                        return readStringArray(array);
                    }
                    ColumnType leaf = type;
                    while (leaf.getType() == ColumnType.Type.ARRAY) {
                        leaf = leaf.getChildTypes().get(0);
                    }
                    return leaf.getType() == ColumnType.Type.TIMESTAMPTZ
                            ? readTimestampArray(array, type.getChildTypes().get(0))
                            : convertArrayToList(array.getArray());
                } finally {
                    array.free();
                }
            }
            default:
                throw new IllegalArgumentException("Unsupported column type: " + type.getType());
        }
    }

    @Override
    public ColumnValueConverter getOutputConverter(ColumnType columnType, String replaceString) {
        switch (columnType.getType()) {
            case DATE:
            case DATEV2:
                return createConverter(input -> {
                    if (input instanceof java.sql.Date) {
                        return ((java.sql.Date) input).toLocalDate();
                    }
                    return input;
                }, LocalDate.class);
            case DATETIME:
            case DATETIMEV2:
                return createConverter(input -> {
                    if (input instanceof Timestamp) {
                        return checkSubSecondFits(((Timestamp) input).toLocalDateTime(), columnType);
                    } else if (input instanceof OffsetDateTime) {
                        return checkSubSecondFits(((OffsetDateTime) input).toLocalDateTime(), columnType);
                    } else if (input instanceof java.sql.Date) {
                        return ((java.sql.Date) input).toLocalDate().atStartOfDay();
                    }
                    return input;
                }, LocalDateTime.class);
            case TIMESTAMPTZ:
                return createConverter(input -> {
                    LocalDateTime value = input instanceof Timestamp
                            ? toDorisTimestamp(((Timestamp) input).toInstant()) : (LocalDateTime) input;
                    // Out-of-range PostgreSQL instants become NULL before checking fractional precision.
                    return value == null ? null : checkSubSecondFits(value, columnType);
                }, LocalDateTime.class);
            case CHAR:
                return createConverter(input -> trimSpaces(input.toString()), String.class);
            case VARCHAR:
            case STRING:
                return createConverter(input -> {
                    if (input instanceof java.sql.Time) {
                        return timeToString((java.sql.Time) input);
                    } else if (input instanceof byte[]) {
                        return pgByteArrayToHexString((byte[]) input);
                    }
                    return input.toString();
                }, String.class);
            case ARRAY:
                return createConverter(
                        input -> convertArray((List<?>) input, columnType.getChildTypes().get(0)),
                        List.class);
            default:
                return null;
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
                // In binary transfer mode pgJDBC can stringify bytea as a Java array identity.
                if ("bytea".equals(baseType)) {
                    byte[] bytes = elements.getBytes(2);
                    values.add(bytes == null ? null : pgByteArrayToHexString(bytes));
                } else {
                    values.add(elements.getString(2));
                }
            }
        }
        return values;
    }

    private static List<?> readTimestampArray(Array array, ColumnType childType) throws SQLException {
        List<Object> values = new ArrayList<>();
        // getArray() materializes java.sql.Timestamp through a hybrid Julian calendar, shifting
        // ancient instants. Typed element reads use the same proleptic calendar as scalar reads.
        try (ResultSet elements = array.getResultSet()) {
            while (elements.next()) {
                if (childType.getType() == ColumnType.Type.ARRAY) {
                    Array nested = elements.getArray(2);
                    try {
                        values.add(nested == null ? null
                                : readTimestampArray(nested, childType.getChildTypes().get(0)));
                    } finally {
                        if (nested != null) {
                            nested.free();
                        }
                    }
                } else {
                    values.add(elements.getObject(2, OffsetDateTime.class));
                }
            }
        }
        return values;
    }

    /**
     * Convert a JDBC array object to a List.
     */
    private static List<?> convertArrayToList(Object array) {
        if (array == null) {
            return null;
        }
        List<Object> list = new ArrayList<>();
        if (array instanceof Object[]) {
            for (Object element : (Object[]) array) {
                list.add(element);
            }
        }
        return list;
    }

    /**
     * PostgreSQL byte[] → hex string (uses \\x prefix format with lowercase).
     * PostgreSQL native bytea format: \\xdeadbeef
     */
    private static String pgByteArrayToHexString(byte[] bytes) {
        StringBuilder hexString = new StringBuilder("\\x");
        for (byte b : bytes) {
            hexString.append(String.format("%02x", b & 0xff));
        }
        return hexString.toString();
    }

    /**
     * Recursively convert array elements for nested ARRAY types.
     * Handles DATE/DATETIME/TIMESTAMPTZ element conversion.
     */
    private List<?> convertArray(List<?> input, ColumnType childType) {
        if (input == null) {
            return null;
        }
        switch (childType.getType()) {
            case DATE:
            case DATEV2: {
                List<LocalDate> result = new ArrayList<>(input.size());
                for (Object element : input) {
                    if (element == null) {
                        result.add(null);
                    } else if (element instanceof java.sql.Date) {
                        result.add(((java.sql.Date) element).toLocalDate());
                    } else if (element instanceof LocalDate) {
                        result.add((LocalDate) element);
                    } else {
                        result.add(LocalDate.parse(element.toString()));
                    }
                }
                return result;
            }
            case DATETIME:
            case DATETIMEV2: {
                List<LocalDateTime> result = new ArrayList<>(input.size());
                for (Object element : input) {
                    if (element == null) {
                        result.add(null);
                    } else if (element instanceof Timestamp) {
                        result.add(((Timestamp) element).toLocalDateTime());
                    } else if (element instanceof OffsetDateTime) {
                        result.add(((OffsetDateTime) element).toLocalDateTime());
                    } else if (element instanceof java.sql.Date) {
                        result.add(((java.sql.Date) element).toLocalDate().atStartOfDay());
                    } else if (element instanceof LocalDateTime) {
                        result.add((LocalDateTime) element);
                    } else {
                        result.add(LocalDateTime.parse(element.toString()));
                    }
                }
                return result;
            }
            case TIMESTAMPTZ: {
                List<LocalDateTime> result = new ArrayList<>(input.size());
                for (Object element : input) {
                    result.add(element == null ? null : toDorisTimestamp(element instanceof OffsetDateTime
                            ? ((OffsetDateTime) element).toInstant() : ((Timestamp) element).toInstant()));
                }
                return result;
            }
            case ARRAY: {
                List<List<?>> result = new ArrayList<>(input.size());
                for (Object element : input) {
                    if (element == null) {
                        result.add(null);
                    } else {
                        List<?> nestedList = element instanceof List ? (List<?>) element : convertArrayToList(element);
                        result.add(convertArray(nestedList, childType.getChildTypes().get(0)));
                    }
                }
                return result;
            }
            default:
                return input;
        }
    }

    // A nanosecond value fits n sub-second digits when it divides SUB_SECOND_UNIT[n] evenly.
    // It stops at six because PostgreSQL keeps no more than that, so a column declared with six
    // can always hold what arrives.
    private static final int[] SUB_SECOND_UNIT = {
            1000000000, 100000000, 10000000, 1000000, 100000, 10000};

    /**
     * Fail when the value carries more sub-second digits than the column declares.
     *
     * <p>A PostgreSQL table is created with timestamp(0), so the schema cache holds datetime(0).
     * The column is then altered to timestamp(6), but the cache does not change. Fail here, so
     * the user sees it.
     *
     * <p>PostgreSQL only: other drivers report a column's precision less faithfully, and the same
     * check there would reject healthy rows.
     */
    private static LocalDateTime checkSubSecondFits(LocalDateTime v, ColumnType columnType) {
        int precision = columnType.getPrecision();
        if (precision < 0 || precision >= SUB_SECOND_UNIT.length) {
            return v;
        }
        if (v.getNano() % SUB_SECOND_UNIT[precision] != 0) {
            throw new RuntimeException(String.format(
                    "Column '%s' is datetime precision %d but the value carries more digits than"
                            + " that. The cached external schema may be stale -- refresh the catalog.",
                    columnType.getName(), precision));
        }
        return v;
    }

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

    @Override
    public void setTimestampTz(java.sql.PreparedStatement statement, int parameterIndex, LocalDateTime value)
            throws SQLException {
        // Declare the parameter as an instant so PostgreSQL never interprets UTC fields in its session zone.
        statement.setObject(parameterIndex, value.atOffset(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
    }

}
