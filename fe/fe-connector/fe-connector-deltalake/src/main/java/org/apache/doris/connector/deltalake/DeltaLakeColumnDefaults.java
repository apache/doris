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

import com.google.common.io.BaseEncoding;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Pattern;

/** Translate Spark defaults into a small set of typed literals and clock expressions. Never execute remote SQL. */
final class DeltaLakeColumnDefaults {
    static final String KEY = "CURRENT_DEFAULT";
    static final String FEATURE = "allowColumnDefaults";
    static final String PROPERTY = "delta.feature." + FEATURE;
    private static final Pattern NUMBER = Pattern.compile(
            "[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?");

    private DeltaLakeColumnDefaults() {
    }

    static boolean present(StructType schema) {
        return schema.fields().stream().anyMatch(field -> field.getMetadata().contains(KEY));
    }

    static StructType withoutDefaults(StructType schema) {
        return new StructType(schema.fields().stream().map(field -> field.getMetadata().contains(KEY)
                ? field.withNewMetadata(FieldMetadata.builder().fromMetadata(field.getMetadata()).remove(KEY).build())
                : field).toList());
    }

    static boolean isNumericLiteral(String sql) {
        return NUMBER.matcher(sql).matches();
    }

    static String fromDdl(StructField field, String value) {
        return literal(field, value, false);
    }

    static StructField set(StructField field, String value) {
        String expression = fromDdl(field, value);
        return field.withNewMetadata(FieldMetadata.builder().fromMetadata(field.getMetadata())
                .putString(KEY, expression).build());
    }

    static String forWrite(StructField field) {
        Object raw = field.getMetadata().get(KEY);
        if (!(raw instanceof String)) {
            throw invalid(field);
        }
        String sql = ((String) raw).trim();
        if ("NULL".equalsIgnoreCase(sql) && field.isNullable()) {
            return "NULL";
        }
        DataType type = field.getDataType();
        if (type instanceof DateType && sql.regionMatches(true, 0, "DATE ", 0, 5)) {
            sql = sql.substring(5).trim();
        } else if (type instanceof TimestampNTZType && sql.regionMatches(true, 0, "TIMESTAMP_NTZ ", 0, 14)) {
            sql = sql.substring(14).trim();
        }
        if (sql.length() >= 2 && (sql.charAt(0) == '\'' || sql.charAt(0) == '"')
                && sql.charAt(sql.length() - 1) == sql.charAt(0)) {
            String decoded;
            try {
                decoded = decodeString(sql);
            } catch (DorisConnectorException e) {
                throw invalid(field);
            }
            if (type instanceof StringType) {
                return quoteDoris(decoded);
            }
            // A quoted function name is a string, not a clock expression.
            if (decoded.regionMatches(true, 0, "CURRENT_", 0, 8) || "now()".equalsIgnoreCase(decoded)) {
                throw invalid(field);
            }
            sql = decoded;
        } else if (type instanceof StringType) {
            throw invalid(field);
        }
        return literal(field, sql, true);
    }

    private static String literal(StructField field, String value, boolean reading) {
        DataType type = field.getDataType();
        if (type instanceof StringType) {
            return quoteSpark(value);
        }
        String upper = value.toUpperCase(Locale.ROOT);
        if (type instanceof BooleanType) {
            if (upper.equals("TRUE") || upper.equals("1")) {
                return "TRUE";
            }
            if (upper.equals("FALSE") || upper.equals("0")) {
                return "FALSE";
            }
            throw invalid(field);
        }
        try {
            if (type instanceof DateType) {
                if (upper.equals("CURRENT_DATE") || upper.equals("CURRENT_DATE()")) {
                    return "CURRENT_DATE()";
                }
                return "'" + LocalDate.parse(value) + "'";
            }
            if (type instanceof TimestampType || type instanceof TimestampNTZType) {
                if (upper.equals("CURRENT_TIMESTAMP") || upper.equals("CURRENT_TIMESTAMP()") || upper.equals("NOW()")
                        || !reading && upper.equals("CURRENT_TIMESTAMP(6)")) {
                    return reading ? "NOW(6)" : "CURRENT_TIMESTAMP()";
                }
                LocalDateTime time = LocalDateTime.parse(value.replace(' ', 'T'));
                if (time.getNano() % 1000 != 0) {
                    throw invalid(field);
                }
                return "'" + value.replace('T', ' ') + "'";
            }
            if (!isNumericLiteral(value)) {
                throw invalid(field);
            }
            if (type instanceof ByteType) {
                return Byte.toString(Byte.parseByte(value));
            }
            if (type instanceof ShortType) {
                return Short.toString(Short.parseShort(value));
            }
            if (type instanceof IntegerType) {
                return Integer.toString(Integer.parseInt(value));
            }
            if (type instanceof LongType) {
                return Long.toString(Long.parseLong(value));
            }
            if (type instanceof FloatType && Float.isFinite(Float.parseFloat(value))) {
                return Float.toString(Float.parseFloat(value));
            }
            if (type instanceof DoubleType && Double.isFinite(Double.parseDouble(value))) {
                return Double.toString(Double.parseDouble(value));
            }
            if (type instanceof DecimalType decimal) {
                BigDecimal number = new BigDecimal(value).stripTrailingZeros();
                if (number.signum() == 0) {
                    return "0";
                }
                if (number.scale() <= decimal.getScale()
                        && (long) number.precision() - number.scale() <= decimal.getPrecision() - decimal.getScale()) {
                    return number.toPlainString();
                }
            }
        } catch (NumberFormatException | DateTimeParseException e) {
            throw invalid(field);
        }
        throw invalid(field);
    }

    static String quoteSpark(String value) {
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    static String decodeString(String sql) {
        StringBuilder result = new StringBuilder();
        for (int i = 1; i < sql.length() - 1; i++) {
            char c = sql.charAt(i);
            if (c == sql.charAt(0)) {
                throw new DorisConnectorException("Unsupported Spark string literal");
            }
            if (c == '\\') {
                if (++i == sql.length() - 1) {
                    throw new DorisConnectorException("Unsupported Spark string literal");
                }
                c = switch (sql.charAt(i)) {
                    case '\\', '\'', '"' -> sql.charAt(i);
                    case 'n' -> '\n';
                    case 'r' -> '\r';
                    case 't' -> '\t';
                    case 'b' -> '\b';
                    case '0' -> {
                        // Spark treats three octal digits as one character.
                        if (i + 2 < sql.length() && isOctal(sql.charAt(i + 1)) && isOctal(sql.charAt(i + 2))) {
                            throw new DorisConnectorException("Unsupported Spark octal escape");
                        }
                        yield '\0';
                    }
                    default -> throw new DorisConnectorException("Unsupported Spark string literal");
                };
            }
            result.append(c);
        }
        return result.toString();
    }

    private static boolean isOctal(char digit) {
        return digit >= '0' && digit <= '7';
    }

    private static String quoteDoris(String text) {
        if (text.indexOf('\\') >= 0 || text.chars().anyMatch(Character::isISOControl)) {
            return "UNHEX('" + BaseEncoding.base16().encode(text.getBytes(StandardCharsets.UTF_8)) + "')";
        }
        return "'" + text.replace("'", "''") + "'";
    }

    private static DorisConnectorException invalid(StructField field) {
        return new DorisConnectorException("Unsupported or invalid Delta Lake " + KEY + " for column "
                + field.getName() + " (" + field.getDataType() + ")");
    }
}
