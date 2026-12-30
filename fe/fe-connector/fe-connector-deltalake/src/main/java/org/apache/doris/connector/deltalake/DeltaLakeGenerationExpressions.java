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
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;

import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The closed subset of generation SQL shared by Spark and the native writer. */
final class DeltaLakeGenerationExpressions {
    private static final Pattern TOKEN = Pattern.compile(
            "\\s+|--[^\\r\\n]*|/\\*(?s:.*?)\\*/|[\\p{L}_][\\p{L}\\p{N}_]*"
                    + "|(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
                    + "|<=>|<=|>=|<>|!=|==|\\|\\||&&|.");
    private static final Set<String> COMPARISONS = Set.of("=", "==", "!=", "<>", "<", ">", "<=", ">=", "<=>");
    private static final Set<String> FUNCTIONS = Set.of("year", "month", "day", "dayofmonth");
    private static final Map<String, DataType> INTEGERS = Map.of("tinyint", ByteType.BYTE,
            "smallint", ShortType.SHORT, "int", IntegerType.INTEGER, "bigint", LongType.LONG);

    // A widened operand still has a signed 32-bit range. A BIGINT column does not.
    private enum Kind {
        SMALL, INT, LITERAL, WIDENED, LONG, INT_RESULT, LONG_RESULT, DATE_PART, OTHER;

        boolean arithmetic() {
            return this == INT_RESULT || this == LONG_RESULT;
        }

        boolean fitsInt() {
            return this == SMALL || this == INT || this == LITERAL || this == WIDENED;
        }
    }

    private enum Mode {
        CREATE, WRITE, REFERENCES
    }

    private final Mode mode;
    private final Map<String, StructField> columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private final Set<ConnectorColumnPath> references = new LinkedHashSet<>();
    private final List<String> tokens = new ArrayList<>();
    private final StringBuilder translated = new StringBuilder();
    private int position;

    private DeltaLakeGenerationExpressions(StructType schema, String sql, Mode mode) {
        this.mode = mode;
        schema.fields().forEach(field -> columns.put(field.getName(), field));
        scan(sql);
    }

    static String fromDdl(StructType schema, StructField target, String sql) {
        return new DeltaLakeGenerationExpressions(schema, sql, Mode.CREATE).translate(target);
    }

    static String forWrite(StructType schema, StructField target) {
        String sql = target.getMetadata().getString(DeltaLakeWriteRules.GENERATION);
        return new DeltaLakeGenerationExpressions(schema, sql, Mode.WRITE).translate(target);
    }

    static Set<ConnectorColumnPath> references(StructType schema, String sql) {
        // An old writer may have used arithmetic we cannot reproduce. Its references are still usable.
        var parser = new DeltaLakeGenerationExpressions(schema, sql, Mode.REFERENCES);
        parser.parse();
        return parser.references;
    }

    private String translate(StructField target) {
        Kind result = parse();
        DataType type = target.getDataType();
        if (result == Kind.INT_RESULT && !(type instanceof IntegerType)
                || result == Kind.LONG_RESULT && !(type instanceof LongType)) {
            throw unsafeArithmetic();
        }
        String sql = translated.toString().trim();
        if (mode == Mode.CREATE && !result.arithmetic()) {
            for (var entry : INTEGERS.entrySet()) {
                if (type.equals(entry.getValue())) {
                    // Spark validates the declared result type. This cast never widens an arithmetic operation.
                    return "CAST((" + sql + ") AS " + entry.getKey().toUpperCase(Locale.ROOT) + ")";
                }
            }
            if (type instanceof DecimalType decimal && DeltaLakeColumnDefaults.isNumericLiteral(sql)) {
                return "CAST(" + sql + " AS DECIMAL(" + decimal.getPrecision() + "," + decimal.getScale() + "))";
            }
        }
        return sql;
    }

    private Kind parse() {
        Kind result = expression();
        if (position != tokens.size()) {
            throw unsupported(peek());
        }
        return result;
    }

    private void scan(String sql) {
        Matcher matcher = TOKEN.matcher(sql);
        for (int i = 0; i < sql.length();) {
            char ch = sql.charAt(i);
            if (ch == '"') {
                // Spark can interpret double quotes as either identifiers or strings.
                throw unsupported("ambiguous double quote");
            }
            if (ch == '`' || ch == '\'') {
                int end = quotedEnd(sql, i, ch);
                String text = sql.substring(i, end);
                if (ch == '`') {
                    translated.append(text);
                    tokens.add(text);
                } else {
                    if (!tokens.isEmpty() && tokens.get(tokens.size() - 1).equals("'")) {
                        throw unsupported("adjacent string literals");
                    }
                    if (mode == Mode.CREATE) {
                        String value = text.substring(1, text.length() - 1).replace("''", "'").replace("\\\\", "\\");
                        translated.append(DeltaLakeColumnDefaults.quoteSpark(value));
                    } else {
                        String value = DeltaLakeColumnDefaults.decodeString(text);
                        translated.append("'").append(value.replace("\\", "\\\\").replace("'", "''")).append("'");
                    }
                    tokens.add("'");
                }
                i = end;
                continue;
            }
            matcher.region(i, sql.length());
            if (!matcher.lookingAt()) {
                throw unsupported("invalid token");
            }
            String token = matcher.group();
            i = matcher.end();
            if (token.startsWith("--") || token.startsWith("/*")) {
                if (token.indexOf("/*", 2) >= 0) {
                    throw unsupported("nested comment");
                }
                translated.append(' ');
            } else {
                translated.append(token);
                if (!token.isBlank()) {
                    tokens.add(token);
                }
            }
        }
    }

    private int quotedEnd(String sql, int start, char quote) {
        for (int i = start + 1; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\\' && quote != '`') {
                i++;
            } else if (c == quote) {
                if ((quote == '`' || mode == Mode.CREATE) && i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                    i++;
                } else {
                    return i + 1;
                }
            }
        }
        throw unsupported("unterminated quote");
    }

    private String peek() {
        return position == tokens.size() ? "" : tokens.get(position);
    }

    private String next() {
        if (position == tokens.size()) {
            throw unsupported("incomplete expression");
        }
        return tokens.get(position++);
    }

    private boolean take(String token) {
        if (!peek().equalsIgnoreCase(token)) {
            return false;
        }
        position++;
        return true;
    }

    private void expect(String token) {
        if (!take(token)) {
            throw unsupported("expected " + token);
        }
    }

    private Kind expression() {
        Kind value = predicate();
        while (take("and") || take("or")) {
            requireComparable(value);
            requireComparable(predicate());
            value = Kind.OTHER;
        }
        return value;
    }

    private Kind predicate() {
        if (take("not")) {
            requireComparable(predicate());
            return Kind.OTHER;
        }
        Kind value = arithmetic();
        if (take("is")) {
            take("not");
            expect("null");
            requireComparable(value);
            return Kind.OTHER;
        }
        if (COMPARISONS.contains(peek())) {
            next();
            requireComparable(value);
            requireComparable(arithmetic());
            return Kind.OTHER;
        }
        return value;
    }

    private void requireComparable(Kind value) {
        // Without a final INT assignment the engine would compare a promoted, possibly overflowing value.
        if (mode != Mode.REFERENCES && value == Kind.INT_RESULT) {
            throw unsafeArithmetic();
        }
    }

    private Kind arithmetic() {
        Kind left = primary();
        while (take("+") || take("-") || take("*") || mode == Mode.REFERENCES && take("||")) {
            Kind right = primary();
            if (mode == Mode.REFERENCES) {
                continue;
            }
            if (!left.fitsInt() || !right.fitsInt()) {
                throw unsafeArithmetic();
            }
            if (left == Kind.WIDENED || right == Kind.WIDENED) {
                left = Kind.LONG_RESULT;
            } else if (left == Kind.INT || right == Kind.INT) {
                left = Kind.INT_RESULT;
            } else {
                throw unsafeArithmetic();
            }
        }
        return left;
    }

    private Kind primary() {
        if (take("(")) {
            Kind value = expression();
            expect(")");
            return value;
        }
        String token = next();
        if (token.equals("-") || token.equals("+")) {
            if (!DeltaLakeColumnDefaults.isNumericLiteral(peek())) {
                if (mode == Mode.REFERENCES) {
                    return primary();
                }
                throw unsupported("unary " + token);
            }
            token += next();
        }
        if (DeltaLakeColumnDefaults.isNumericLiteral(token)) {
            if (token.matches("[+-]?[0-9]+")) {
                return new BigInteger(token).bitLength() <= 31 ? Kind.LITERAL : Kind.LONG;
            }
            if (mode != Mode.REFERENCES && (token.indexOf('e') >= 0 || token.indexOf('E') >= 0)) {
                throw unsupported("ambiguous exponent literal");
            }
            return Kind.OTHER;
        }
        String name = token.toLowerCase(Locale.ROOT);
        if (Set.of("'", "null", "true", "false").contains(name)) {
            return Kind.OTHER;
        }
        if (take("(")) {
            if (name.equals("cast")) {
                return cast();
            }
            if (!FUNCTIONS.contains(name) && mode != Mode.REFERENCES) {
                throw unsupported(name);
            }
            if (!take(")")) {
                requireComparable(expression());
                while (mode == Mode.REFERENCES && take(",")) {
                    expression();
                }
                expect(")");
            } else if (mode != Mode.REFERENCES) {
                throw unsupported(name);
            }
            return Kind.DATE_PART;
        }
        StructField field = columns.get(identifier(token));
        if (field == null || field.getMetadata().contains(DeltaLakeWriteRules.GENERATION)) {
            throw unsupported("unknown or generated column " + token);
        }
        List<String> parts = new ArrayList<>();
        parts.add(field.getName());
        while (mode == Mode.REFERENCES && take(".")) {
            parts.add(identifier(next()));
        }
        references.add(ConnectorColumnPath.of(parts));
        return kind(field.getDataType());
    }

    private static String identifier(String token) {
        return token.startsWith("`") ? token.substring(1, token.length() - 1).replace("``", "`") : token;
    }

    private Kind cast() {
        Kind value = expression();
        expect("as");
        String target = next().toLowerCase(Locale.ROOT);
        if (target.equals("decimal")) {
            expect("(");
            next();
            expect(",");
            next();
            expect(")");
        }
        expect(")");
        if (mode == Mode.REFERENCES) {
            return value;
        }
        if (value.arithmetic()) {
            if (value == Kind.INT_RESULT && target.equals("int")
                    || value == Kind.LONG_RESULT && target.equals("bigint")) {
                return value;
            }
            throw unsafeArithmetic();
        }
        if (target.equals("bigint") && value.fitsInt()) {
            return Kind.WIDENED;
        }
        if (INTEGERS.containsKey(target)) {
            if (value == Kind.OTHER) {
                throw unsupported("non-integral input to integer CAST");
            }
            // A narrowing cast may be the final conversion, never proof of a bounded arithmetic operand.
            return Kind.LONG;
        }
        if (target.equals("date") || target.equals("decimal")) {
            return Kind.OTHER;
        }
        throw unsupported("CAST AS " + target);
    }

    private static Kind kind(DataType type) {
        if (type instanceof IntegerType) {
            return Kind.INT;
        }
        if (type instanceof ShortType || type instanceof ByteType) {
            return Kind.SMALL;
        }
        return type instanceof LongType ? Kind.LONG : Kind.OTHER;
    }

    private static DorisConnectorException unsafeArithmetic() {
        return unsupported("unsafe integer arithmetic. Use one +, - or * on 32-bit inputs"
                + " and CAST an operand AS BIGINT before computing a BIGINT result");
    }

    private static DorisConnectorException unsupported(String reason) {
        return new DorisConnectorException("Unsupported connector write expression: " + reason);
    }
}
