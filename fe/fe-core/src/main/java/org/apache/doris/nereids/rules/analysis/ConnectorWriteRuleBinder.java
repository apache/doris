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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.Column;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.DorisLexer;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.BinaryArithmetic;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Length;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NumericLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.SqlLiteralUtils;
import org.apache.doris.qe.SqlModeHelper;

import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.TokenSource;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Bind connector rules to typed output slots, independently of source aliases and MERGE routing fields. */
public final class ConnectorWriteRuleBinder {
    private ConnectorWriteRuleBinder() {
    }

    static Plan apply(ConnectorWriteRules rules, CascadesContext context, Plan child,
            List<Column> columns, Set<String> supplied, boolean rowChange) {
        int offset = rowChange ? 2 : 0;
        if (columns.size() + offset != child.getOutput().size()) {
            throw new AnalysisException("Connector write expressions require a full target row");
        }
        Map<String, Integer> positions = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).isVisible()) {
                positions.put(columns.get(i).getName(), i + offset);
            }
        }
        Expression deleted = rowChange ? new EqualTo(child.getOutput().get(0),
                new TinyIntLiteral(MergeOperation.DELETE_OPERATION_NUMBER)) : null;
        if (!rules.getEmptyAsNullColumns().isEmpty()) {
            // Normalize the post-image before evaluating expressions. An expression on the original
            // empty value would disagree with the null persisted by the storage writer.
            List<NamedExpression> normalized = new ArrayList<>(child.getOutput());
            for (String name : rules.getEmptyAsNullColumns()) {
                int index = positions.get(name);
                Slot value = child.getOutput().get(index);
                Expression result = emptyAsNull(value);
                normalized.set(index, new Alias(deleted == null ? result : new If(deleted, value, result), name));
            }
            child = new LogicalProject<>(normalized, child);
        }
        List<Slot> input = child.getOutput();
        List<NamedExpression> output = new ArrayList<>(input);
        Set<Expression> assertions = new LinkedHashSet<>();
        Map<String, Slot> ordinary = slots(input, positions);
        rules.getGeneratedColumns().keySet().forEach(ordinary::remove);
        for (var entry : rules.getGeneratedColumns().entrySet()) {
            String name = entry.getKey();
            Integer index = positions.get(name);
            if (index == null) {
                throw new AnalysisException("Unknown generated column " + name);
            }
            Expression resolved = resolve(entry.getValue(), ordinary);
            Expression computed = analyze(resolved, child, context);
            DataType type = DataType.fromCatalogType(columns.get(index - offset).getType());
            validateGenerationType(name, resolved, computed.getDataType(), type);
            if (!computed.getDataType().equals(type)) {
                // An implicit narrowing must never turn a non-null expression into a null generated value.
                computed = new Cast(computed, type, true, true);
            }
            if (rules.getEmptyAsNullColumns().contains(name)) {
                // Reject a generated empty string: its stored null would violate the generation equation.
                Expression preserved = new NullSafeEqual(computed, emptyAsNull(computed));
                assertions.add(new AssertTrue(deleted == null ? preserved : new Or(deleted, preserved),
                        new VarcharLiteral("Empty generated partition value: " + name)));
            }
            if (supplied.contains(name)) {
                assertions.add(new AssertTrue(new NullSafeEqual(input.get(index), computed),
                        new VarcharLiteral("Generated column mismatch: " + name)));
            } else {
                Expression value = deleted == null ? computed : new If(deleted, input.get(index), computed);
                output.set(index, new Alias(value, name));
            }
        }
        Plan result = child;
        if (!assertions.isEmpty()) {
            result = new LogicalFilter<>(assertions, result);
        }
        if (!output.equals(input)) {
            result = new LogicalProject<>(output, result);
        }
        if (!rules.getChecks().isEmpty()) {
            Map<String, Slot> row = slots(result.getOutput(), positions);
            Set<Expression> checks = new LinkedHashSet<>();
            for (var entry : rules.getChecks().entrySet()) {
                Expression predicate = analyze(resolve(entry.getValue(), row), result, context);
                if (!predicate.getDataType().isBooleanType()) {
                    throw new AnalysisException("Connector check requires a boolean expression: " + entry.getKey());
                }
                // A deletion has no post-image. AssertTrue raises on FALSE and NULL and returns TRUE otherwise.
                Expression required = deleted == null ? predicate : new Or(deleted, predicate);
                checks.add(new AssertTrue(required, new VarcharLiteral("Check constraint failed: " + entry.getKey())));
            }
            result = new LogicalFilter<>(checks, result);
        }
        rules.markBound();
        return result;
    }

    private static Expression emptyAsNull(Expression value) {
        return new If(new EqualTo(new Length(value), new IntegerLiteral(0)),
                new NullLiteral(value.getDataType()), value);
    }

    private static Map<String, Slot> slots(List<Slot> input, Map<String, Integer> positions) {
        Map<String, Slot> slots = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        positions.forEach((name, index) -> slots.put(name, input.get(index)));
        return slots;
    }

    /** Reject definitions at CREATE time that the connector writer could never bind. */
    public static void validateGenerationType(String name, Expression resolved, DataType actual, DataType target) {
        // Persisted SQL has no implicit sink cast. Check it before Nereids widens arithmetic operands,
        // even when the wider Doris result happens to match the declared type.
        if (actual.isIntegralType()) {
            actual = integralResultType(resolved);
        }
        // A connector can expose CHAR and VARCHAR as STRING in the pinned write schema.
        if (!actual.equals(target) && !(actual.isStringLikeType() && target.isStringLikeType())) {
            throw new AnalysisException("Generated expression type does not match column " + name);
        }
    }

    private static DataType integralResultType(Expression expr) {
        if (expr instanceof BinaryArithmetic binary) {
            return binary.getDataTypeForOthers(integralResultType(binary.left()), integralResultType(binary.right()));
        }
        // The supported calendar functions return INT in Spark SQL. Unsuffixed integer literals
        // also start at INT there, whereas the Doris parser chooses the smallest fitting type.
        if (expr instanceof UnboundFunction || expr instanceof IntegerLikeLiteral
                && (expr.getDataType().isTinyIntType() || expr.getDataType().isSmallIntType())) {
            return IntegerType.INSTANCE;
        }
        return expr.getDataType();
    }

    /** Persist the validated expression in the SQL subset shared by the writers. */
    public static String generationSql(String sql, Expression expression, Set<String> ordinaryColumns) {
        validate(expression);
        String stored = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT, () -> portableGenerationSql(sql, true));
        if (!parseStoredExpression(stored).equals(expression)) {
            throw new AnalysisException("Generated expression changes meaning under the connector SQL mode");
        }
        expression.foreach(node -> {
            if (node instanceof UnboundSlot ref && !ordinaryColumns.contains(ref.getNameParts().get(0))) {
                throw new AnalysisException("Cannot reference another generated column: " + ref.getName());
            }
        });
        if (expression instanceof DecimalV3Literal decimal) {
            // Spark otherwise infers DOUBLE for 1E0, and INT for its plain spelling 1.
            DecimalV3Type type = (DecimalV3Type) decimal.getDataType();
            return "CAST(" + decimal.getStringValue() + " AS DECIMAL("
                    + type.getPrecision() + "," + type.getScale() + "))";
        }
        return stored;
    }

    // Rewrite only actual tokens, including literals inside predicates. Spark concatenates adjacent
    // quoted strings and interprets || as concatenation. Never reinterpret those forms in a remote log.
    private static String portableGenerationSql(String sql, boolean fromDdl) {
        if (!fromDdl && !sql.contains("||") && !sql.contains("&&") && !sql.contains("''") && !sql.contains("\"\"")) {
            return sql;
        }
        TokenSource tokens = NereidsParser.scan(sql);
        StringBuilder result = new StringBuilder(sql.length());
        for (Token token = tokens.nextToken(); token.getType() != Token.EOF; token = tokens.nextToken()) {
            String text = token.getText();
            int type = token.getType();
            if (type == DorisLexer.STRING_LITERAL && fromDdl) {
                String value = SqlLiteralUtils.parseStringLiteral(text);
                text = "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
            } else if (type == DorisLexer.DOUBLEPIPES || type == DorisLexer.LOGICALAND) {
                if (!fromDdl) {
                    throw new AnalysisException("Unsupported connector write expression: " + text);
                }
                text = type == DorisLexer.DOUBLEPIPES ? " OR " : " AND ";
            } else if (type == DorisLexer.STRING_LITERAL
                    && text.substring(1, text.length() - 1).contains(text.charAt(0) == '\'' ? "''" : "\"\"")) {
                throw new AnalysisException("Unsupported connector write expression: adjacent string literals");
            }
            result.append(text);
        }
        return result.toString();
    }

    private static Expression parseStoredExpression(String sql) {
        // Stored expressions outlive the session. Force the full grammar (e.g. 1E0 is not a column name).
        Expression parsed = SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT,
                () -> new NereidsParser().parseExpression("(" + sql + ")"));
        return parsed instanceof UnboundAlias ? parsed.child(0) : parsed;
    }

    private static Expression resolve(String sql, Map<String, Slot> slots) {
        Expression parsed = parseStoredExpression(portableGenerationSql(sql, false));
        validate(parsed);
        return parsed.rewriteDownShortCircuit(node -> {
            if (!(node instanceof UnboundSlot ref)) {
                return node;
            }
            Slot slot = slots.get(ref.getNameParts().get(0));
            if (slot == null) {
                throw new AnalysisException("Unknown or generated column in connector expression: " + ref.getName());
            }
            return slot;
        });
    }

    private static Expression analyze(Expression expression, Plan input, CascadesContext context) {
        return new ExpressionAnalyzer(input, new Scope(List.of()), context, false, false).analyze(expression);
    }

    // Restrict the parsed tree before function resolution. No subqueries, qualified references, variables,
    // arbitrary UDFs or non-deterministic functions from a remote schema may enter the plan.
    private static void validate(Expression expr) {
        if (expr instanceof Literal || expr instanceof UnboundSlot slot && slot.getNameParts().size() == 1) {
            return;
        }
        boolean supported = expr instanceof ComparisonPredicate || expr instanceof IsNull || expr instanceof And
                || expr instanceof Or || expr instanceof Not || expr instanceof Add || expr instanceof Subtract
                || expr instanceof Multiply || expr instanceof Cast cast && (cast.getDataType().isDateV2Type()
                || cast.getDataType().isDecimalV3Type() && cast.child(0) instanceof NumericLiteral);
        if (expr instanceof UnboundFunction function) {
            supported = function.getDbName() == null && !function.isDistinct() && function.arity() == 1
                    && Set.of("year", "month", "day", "dayofmonth").contains(
                            function.getName().toLowerCase(Locale.ROOT));
        }
        if (!supported) {
            throw new AnalysisException("Unsupported connector write expression: " + expr.getClass().getSimpleName());
        }
        expr.children().forEach(ConnectorWriteRuleBinder::validate);
    }
}
