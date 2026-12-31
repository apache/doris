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

package org.apache.doris.nereids.spm;

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIClassify;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIExtract;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIFilter;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIFixGrammar;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIGenerate;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIMask;
import org.apache.doris.nereids.trees.expressions.functions.ai.AISentiment;
import org.apache.doris.nereids.trees.expressions.functions.ai.AISimilarity;
import org.apache.doris.nereids.trees.expressions.functions.ai.AISummarize;
import org.apache.doris.nereids.trees.expressions.functions.ai.AITranslate;
import org.apache.doris.nereids.trees.expressions.functions.ai.Embed;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AesDecrypt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AesEncrypt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayAvg;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Concat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ConnectionId;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CurrentCatalog;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CurrentDate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CurrentTime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CurrentUser;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Database;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DayName;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromMicrosecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromMillisecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromSecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HourFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.LastQueryId;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MonthName;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Now;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SessionUser;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sm4Decrypt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Sm4Encrypt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ToUuidOrZero;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UnixTimestamp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.User;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UtcDate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UtcTime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UtcTimestamp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UuidV7ToDateTime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Version;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Builtin functions whose statement/session value must be computed by the replay, not the capture. */
public final class SPMContextFunctions {
    private static final Map<Class<?>, String> BUILTINS = Map.ofEntries(
            Map.entry(Now.class, "now"), Map.entry(CurrentDate.class, "current_date"),
            Map.entry(CurrentTime.class, "current_time"), Map.entry(UtcTimestamp.class, "utc_timestamp"),
            Map.entry(UtcDate.class, "utc_date"), Map.entry(UtcTime.class, "utc_time"),
            Map.entry(UnixTimestamp.class, "unix_timestamp"), Map.entry(ConnectionId.class, "connection_id"),
            Map.entry(LastQueryId.class, "last_query_id"), Map.entry(Database.class, "database"),
            Map.entry(CurrentCatalog.class, "current_catalog"), Map.entry(CurrentUser.class, "current_user"),
            Map.entry(SessionUser.class, "session_user"), Map.entry(User.class, "user"),
            Map.entry(Version.class, "version"));

    // These builtins have ordinary explicit arguments, but evaluate using the
    // statement's time zone, locale or decimal precision. Only concrete calls need extra protection:
    // ordinary parameterized calls and calls on columns already remain unevaluated.
    private static final Map<Class<?>, String> SESSION_VALUE_BUILTINS = Map.ofEntries(
            Map.entry(FromUnixtime.class, "from_unixtime"), Map.entry(DayName.class, "dayname"),
            Map.entry(MonthName.class, "monthname"), Map.entry(FromSecond.class, "from_second"),
            Map.entry(FromMillisecond.class, "from_millisecond"), Map.entry(FromMicrosecond.class, "from_microsecond"),
            Map.entry(HourFromUnixtime.class, "hour_from_unixtime"), Map.entry(UnixTimestamp.class, "unix_timestamp"),
            Map.entry(UuidV7ToDateTime.class, "uuid_v7_to_datetime"),
            Map.entry(ArrayAvg.class, "array_avg"), Map.entry(ArraySum.class, "array_sum"));

    private static final Map<Class<?>, String> CRYPTO_BUILTINS = Map.of(
            AesEncrypt.class, "aes_encrypt", AesDecrypt.class, "aes_decrypt",
            Sm4Encrypt.class, "sm4_encrypt", Sm4Decrypt.class, "sm4_decrypt");
    private static final Map<Class<?>, String> AI_BUILTINS = Map.ofEntries(
            Map.entry(AIClassify.class, "ai_classify"),
            Map.entry(AIExtract.class, "ai_extract"),
            Map.entry(AIFilter.class, "ai_filter"),
            Map.entry(AIFixGrammar.class, "ai_fixgrammar"),
            Map.entry(AIGenerate.class, "ai_generate"),
            Map.entry(AIMask.class, "ai_mask"),
            Map.entry(AISentiment.class, "ai_sentiment"),
            Map.entry(AISimilarity.class, "ai_similarity"),
            Map.entry(AISummarize.class, "ai_summarize"),
            Map.entry(AITranslate.class, "ai_translate"),
            Map.entry(Embed.class, "embed"));

    private SPMContextFunctions() {
    }

    private static String statementKind(Expression expression) {
        String name;
        if (expression instanceof UnboundFunction) {
            name = ((UnboundFunction) expression).getName().toLowerCase(Locale.ROOT);
            name = switch (name) {
                case "current_timestamp", "localtimestamp", "localtime" -> "now";
                case "curdate" -> "current_date";
                case "curtime" -> "current_time";
                case "schema", "current_database" -> "database";
                default -> name;
            };
            if (!BUILTINS.containsValue(name)) {
                return null;
            }
        } else {
            name = BUILTINS.get(expression.getClass());
            if (name == null) {
                return null;
            }
        }
        return expression.arity() == 0 || hasPrecision(name) && expression.arity() == 1 ? name : null;
    }

    private static boolean hasPrecision(String name) {
        return "now".equals(name) || "current_time".equals(name)
                || "utc_timestamp".equals(name) || "utc_time".equals(name);
    }

    /** Parsed candidate or actual bound builtin. An argument-taking UNIX_TIMESTAMP is not a clock. */
    public static boolean isCandidate(Expression expression) {
        return expression instanceof BoundFunction || expression instanceof UnboundFunction
                ? statementKind(expression) != null : false;
    }

    private static String sessionValueKind(Expression expression) {
        String name = expression instanceof UnboundFunction
                ? ((UnboundFunction) expression).getName().toLowerCase(Locale.ROOT)
                : SESSION_VALUE_BUILTINS.get(expression.getClass());
        if ("uuidv7todatetime".equals(name)) {
            name = "uuid_v7_to_datetime";
        }
        if (name == null || !SESSION_VALUE_BUILTINS.containsValue(name)) {
            return null;
        }
        if ("array_avg".equals(name) || "array_sum".equals(name)) {
            return expression.arity() == 1 && isFixedDecimalArray(expression.child(0)) ? name : null;
        }
        if (SPMPayloads.nestedContextPayload(expression) != null) {
            return name;
        }
        if (expression.arity() == 0 || !expression.children().stream().allMatch(
                SPMContextFunctions::isConcreteArgument)) {
            return null;
        }
        if ("unix_timestamp".equals(name)) {
            // The format-string overload and session-dependent type coercions are not
            // certified by the one-argument DATE/DATETIME proof.
            return expression.arity() == 1 && (expression.child(0) instanceof Literal
                    || expression.child(0) instanceof Cast)
                    && expression.child(0).getDataType().isDateLikeType() ? name : null;
        }
        if ("uuid_v7_to_datetime".equals(name) && expression.arity() != 1) {
            return null;
        }
        return name;
    }

    private static boolean isIntegerConstant(Expression expression) {
        if (expression instanceof Literal) {
            return expression.getDataType().isIntegerLikeType();
        }
        if (expression instanceof Cast) {
            return expression.getDataType().isIntegerLikeType() && isIntegerConstant(expression.child(0));
        }
        return (expression instanceof Add || expression instanceof Subtract || expression instanceof Multiply)
                && expression.children().stream().allMatch(SPMContextFunctions::isIntegerConstant);
    }

    private static boolean isUuidConstructor(Expression expression) {
        return expression instanceof ToUuidOrZero || expression instanceof UnboundFunction
                && "to_uuid_or_zero".equalsIgnoreCase(((UnboundFunction) expression).getName());
    }

    // Permit only explicitly certified session-independent compound inputs.
    private static boolean isConcreteArgument(Expression expression) {
        return expression instanceof Literal
                || expression instanceof Cast && isConcreteArgument(expression.child(0))
                || isIntegerConstant(expression)
                || isUuidConstructor(expression) && expression.arity() == 1
                    && isConcreteArgument(expression.child(0));
    }

    /** Whether the session-dependent value can be kept as a function call. */
    static boolean isDeferredSessionValue(Expression expression) {
        return sessionValueKind(expression) != null;
    }

    private static boolean isFixedDecimalArray(Expression expression) {
        if (!(expression instanceof Literal || expression instanceof Cast)
                || !(expression.getDataType() instanceof ArrayType)
                || !((ArrayType) expression.getDataType()).getItemType().isDecimalLikeType()) {
            return false;
        }
        Expression value = expression;
        while (value instanceof Cast) {
            value = value.child(0);
        }
        return value instanceof Literal || (value instanceof Array || value instanceof UnboundFunction
                    && "array".equalsIgnoreCase(((UnboundFunction) value).getName())
                    && (((UnboundFunction) value).getDbName() == null
                        || ((UnboundFunction) value).getDbName().isEmpty()))
                && value.children().stream().allMatch(SPMContextFunctions::isConcreteArgument);
    }

    /**
     * ARRAY_SUM widens a literal array to the session's accumulator precision. Keep the
     * original array for replay. A wider precision at the same scale fits every element.
     */
    static boolean isDecimalArrayWidening(Expression expression) {
        if (expression.getClass() != Cast.class || ((Cast) expression).isExplicitType()
                || !(expression.getDataType() instanceof ArrayType) || !isFixedDecimalArray(expression.child(0))) {
            return false;
        }
        DataType source = ((ArrayType) expression.child(0).getDataType()).getItemType();
        DataType target = ((ArrayType) expression.getDataType()).getItemType();
        return source instanceof DecimalV3Type && target instanceof DecimalV3Type
                && ((DecimalV3Type) source).getScale() == ((DecimalV3Type) target).getScale()
                && ((DecimalV3Type) source).getPrecision() < ((DecimalV3Type) target).getPrecision();
    }

    /** Only a fixed concatenation of string literals is certified as a compound zone conversion input. */
    private static boolean isConcreteStringConcat(Expression expression) {
        if (!(expression instanceof Concat) && (!(expression instanceof UnboundFunction)
                || !"concat".equalsIgnoreCase(((UnboundFunction) expression).getName())
                || ((UnboundFunction) expression).getDbName() != null
                    && !((UnboundFunction) expression).getDbName().isEmpty())) {
            return false;
        }
        return expression.arity() > 0 && expression.children().stream()
                .allMatch(child -> concreteStringArgument(child) != null);
    }

    private static StringLikeLiteral concreteStringArgument(Expression expression) {
        if (expression instanceof StringLikeLiteral) {
            return (StringLikeLiteral) expression;
        }
        if (expression instanceof Cast) {
            StringLikeLiteral value = concreteStringArgument(expression.child(0));
            DataType target = expression.getDataType();
            if (value != null && (target.isStringType() || target instanceof VarcharType
                    && (((VarcharType) target).getLen() < 0
                        || ((VarcharType) target).getLen()
                            >= StringLikeLiteral.sqlLiteralLength(value.getStringValue())))) {
                return value;
            }
        }
        return null;
    }

    /** Compound zone conversions are fixed values, but must execute in the caller's time zone. */
    public static boolean isFixedCompoundZoneCast(Expression expression) {
        if (expression.getClass() != Cast.class || !((Cast) expression).isExplicitType()
                || ((Cast) expression).isStrict()) {
            return false;
        }
        Expression input = expression.child(0);
        return expression.getDataType() instanceof TimeStampTzType && isConcreteStringConcat(input)
                || (expression.getDataType().isDateTimeType() || expression.getDataType().isDateTimeV2Type())
                    && input instanceof Cast && input.getDataType() instanceof TimeStampTzType
                    && isFixedCompoundZoneCast(input);
    }

    /** Explicit concrete time-zone or potentially failing integral conversion. */
    static boolean isDeferredCast(Expression expression) {
        if (isFixedCompoundZoneCast(expression)) {
            return true;
        }
        if (expression.getClass() != Cast.class || !((Cast) expression).isExplicitType()
                || !isConcreteArgument(expression.child(0))) {
            return false;
        }
        Expression input = expression.child(0);
        if (!(input instanceof Literal || input instanceof Cast)) {
            return false;
        }
        DataType source = input.getDataType();
        DataType target = expression.getDataType();
        return (source instanceof TimeStampTzType) != (target instanceof TimeStampTzType)
                || target.isIntegerLikeType() && !source.isDecimalLikeType()
                    && SPMPlanTreeSupport.castMayDependOnSession((Cast) expression, source);
    }

    private static String functionName(Expression expression, Map<Class<?>, String> builtins) {
        if (expression instanceof UnboundFunction) {
            String name = ((UnboundFunction) expression).getName().toLowerCase(Locale.ROOT);
            return builtins.containsValue(name) ? name : null;
        }
        return builtins.get(expression.getClass());
    }

    private static String aiKind(Expression expression) {
        String name = functionName(expression, AI_BUILTINS);
        return name == null ? null : "ai:" + name;
    }

    private static int aiOmittedArity(String name) {
        return switch (name) {
            case "ai:ai_classify", "ai:ai_extract", "ai:ai_mask", "ai:ai_similarity", "ai:ai_translate" -> 2;
            default -> 1;
        };
    }

    private static int originalArity(Expression expression) {
        return expression instanceof BoundFunction && ((BoundFunction) expression).getSpmOriginalArity() > 0
                ? ((BoundFunction) expression).getSpmOriginalArity() : expression.arity();
    }

    private static String defaultKind(Expression expression) {
        String name = functionName(expression, CRYPTO_BUILTINS);
        int arity = originalArity(expression);
        return name != null && (arity == 2 || arity == 3) ? "default:" + name : null;
    }

    /** Defaulted SQL forms whose constructors carry the original arity during capture. */
    static boolean isSupportedImplicitDefaultCall(Expression expression) {
        String ai = aiKind(expression);
        return defaultKind(expression) != null || ai != null && originalArity(expression) == aiOmittedArity(ai);
    }

    /** Resource names are binding operands, not interchangeable business values. */
    public static boolean isExplicitAiResourceArgument(Expression expression, int index) {
        String ai = aiKind(expression);
        return index == 0 && ai != null && originalArity(expression) == aiOmittedArity(ai) + 1;
    }

    /** Explicit UUID conversion time zones must be constants when the call is rebound. */
    public static boolean isExplicitUuidTimezoneArgument(Expression expression, int index) {
        if (index != 1 || expression.arity() != 2) {
            return false;
        }
        if (expression instanceof UuidV7ToDateTime) {
            return true;
        }
        if (expression instanceof UnboundFunction) {
            UnboundFunction call = (UnboundFunction) expression;
            return (call.getDbName() == null || call.getDbName().isEmpty())
                    && ("uuid_v7_to_datetime".equalsIgnoreCase(call.getName())
                        || "uuidv7todatetime".equalsIgnoreCase(call.getName()));
        }
        return false;
    }

    /** Restore the SQL argument form before binding inserted a default. */
    public static List<Expression> originalArguments(BoundFunction function) {
        int arity = function.getSpmOriginalArity();
        if (arity == 0) {
            return function.children();
        }
        if (aiKind(function) != null) {
            return function.children().subList(1, function.arity());
        }
        if (defaultKind(function) != null) {
            return function.children().subList(0, arity);
        }
        throw new UnsupportedOperationException("SPM cannot restore the original function arguments");
    }

    // AI execution is observable. Only a single direct root output invocation is
    // certified in this first path; predicates, sorts, nested calls and aggregates
    // reject capture rather than change evaluation position or multiplicity.
    static boolean supportsAiPositions(Plan plan) {
        List<Expression> aiCalls = calls(plan).stream().filter(call -> aiKind(call) != null)
                .collect(java.util.stream.Collectors.toList());
        if (aiCalls.isEmpty()) {
            return true;
        }
        if (aiCalls.size() != 1 || aiOutputPosition(plan) < 0) {
            return false;
        }
        Expression call = aiCalls.get(0);
        return !isExplicitAiResourceArgument(call, 0) || isConcreteArgument(call.child(0));
    }

    private static int aiOutputPosition(Plan plan) {
        Plan root = plan;
        while (root instanceof LogicalSink || root instanceof LogicalSelectHint) {
            root = root.child(0);
        }
        if (!(root instanceof LogicalProject || root instanceof LogicalOneRowRelation)) {
            return -1;
        }
        List<? extends Expression> outputs = root.getExpressions();
        for (int i = 0; i < outputs.size(); i++) {
            Expression expr = outputs.get(i);
            if (expr instanceof Alias || expr instanceof UnboundAlias) {
                expr = expr.child(0);
            }
            if (aiKind(expr) != null) {
                return i;
            }
        }
        return -1;
    }

    private static String kind(Expression expression) {
        String statement = statementKind(expression);
        if (statement != null) {
            return statement;
        }
        if (isDeferredCast(expression)) {
            return "cast:" + expression.getDataType().toSql();
        }
        String implicit = defaultKind(expression);
        if (implicit != null) {
            return implicit;
        }
        String ai = aiKind(expression);
        return ai != null ? ai : sessionValueKind(expression);
    }

    /** Precision supplies the function signature and is not a substitutable business value. */
    public static boolean isPrecisionCall(Expression expression) {
        return expression.arity() == 1 && hasPrecision(statementKind(expression));
    }

    /** Only a bound builtin may be protected from evaluation, and only in the freeze capture scope. */
    public static boolean shouldPreserve(Expression expression) {
        return SPMOptimizer.isCaptureInProgress()
                && (expression instanceof BoundFunction && kind(expression) != null
                        || isDeferredCast(expression)
                        || isDecimalArrayWidening(expression)
                        || expression instanceof Concat && isConcreteStringConcat(expression)
                        || expression instanceof ToUuidOrZero && isConcreteArgument(expression));
    }

    private static void collect(Expression expression, List<Expression> calls) {
        if (kind(expression) != null) {
            calls.add(expression);
        }
        if (expression instanceof UnboundStar) {
            for (Expression replacement : ((UnboundStar) expression).getReplacedAlias()) {
                collect(replacement, calls);
            }
        }
        for (Expression child : expression.children()) {
            collect(child, calls);
        }
    }

    private static List<Expression> calls(Plan plan) {
        List<Expression> calls = new ArrayList<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, node -> {
            for (Expression expression : node.getExpressions()) {
                collect(expression, calls);
            }
        });
        return calls;
    }

    /** Compares concrete function inputs in a manual bind/plan pair, including precision expressions. */
    static Map<String, Integer> structure(Plan plan) {
        Map<String, Integer> structures = new HashMap<>();
        for (Expression call : calls(plan)) {
            if (!isCandidate(call)) {
                continue;
            }
            String key = kind(call) + "(" + call.children().stream()
                    .map(Expression::toSql).collect(java.util.stream.Collectors.joining(",")) + ")";
            structures.merge(key, 1, Integer::sum);
        }
        return structures;
    }

    static Map<String, Integer> counts(Plan plan) {
        Map<String, Integer> counts = new HashMap<>();
        for (Expression call : calls(plan)) {
            counts.merge(kind(call) + "/" + originalArity(call), 1, Integer::sum);
        }
        return counts;
    }

    /** Resolves parsed candidates using the ordinary registry, not a name-based assumption. */
    private static BoundFunction resolve(Expression expression) {
        return resolve(expression, ConnectContext.get() != null
                && ConnectContext.get().getSessionVariable().preferUdfOverBuiltin);
    }

    private static BoundFunction resolve(Expression expression, boolean preferUdfOverBuiltin) {
        if (expression instanceof BoundFunction) {
            return (BoundFunction) expression;
        }
        UnboundFunction function = (UnboundFunction) expression;
        return checkedBuilder(function, preferUdfOverBuiltin).build(function.getName(), function.children()).second;
    }

    private static FunctionBuilder checkedBuilder(UnboundFunction function, boolean preferUdfOverBuiltin) {
        FunctionBuilder builder = Env.getCurrentEnv().getFunctionRegistry()
                .findFunctionBuilder(function.getDbName(), function.getName(), function.children(),
                        preferUdfOverBuiltin);
        String builtin = BUILTINS.get(builder.functionClass());
        if (builtin == null) {
            builtin = SESSION_VALUE_BUILTINS.get(builder.functionClass());
        }
        if (builtin == null && CRYPTO_BUILTINS.containsKey(builder.functionClass())) {
            builtin = "default:" + CRYPTO_BUILTINS.get(builder.functionClass());
        }
        if (builtin == null && AI_BUILTINS.containsKey(builder.functionClass())) {
            builtin = "ai:" + AI_BUILTINS.get(builder.functionClass());
        }
        SPMPayloads.NestedContextPayload nested = SPMPayloads.nestedContextPayload(function);
        if (nested != null && nested.inner() instanceof UnboundFunction) {
            UnboundFunction inner = (UnboundFunction) nested.inner();
            FunctionBuilder innerBuilder = Env.getCurrentEnv().getFunctionRegistry()
                    .findFunctionBuilder(inner.getDbName(), inner.getName(), inner.children(), preferUdfOverBuiltin);
            if (innerBuilder.functionClass() != nested.innerClass()) {
                throw new IllegalStateException("SPM payload call does not resolve to its builtin: " + inner);
            }
        }
        if (!kind(function).equals(builtin)) {
            throw new IllegalStateException("SPM context call does not resolve to its builtin: " + function);
        }
        return builder;
    }

    /** A same-name UDF must not be certified as an equivalent built-in. */
    static boolean resolvesToBuiltins(Plan plan) {
        try {
            for (Expression call : calls(plan)) {
                if (call instanceof UnboundFunction) {
                    checkedBuilder((UnboundFunction) call, ConnectContext.get() != null
                            && ConnectContext.get().getSessionVariable().preferUdfOverBuiltin);
                }
            }
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Validate using the exact SET_VAR order attached to the replay, without changing the live session. */
    static boolean replayResolvesToBuiltins(Plan replay, ConnectContext context) {
        List<Expression> contextCalls = calls(replay);
        if (contextCalls.isEmpty()) {
            return true;
        }
        boolean prefer = context.getSessionVariable().preferUdfOverBuiltin;
        try {
            if (replay instanceof LogicalSelectHint) {
                // attachCallerSetVarHints puts all the caller's SET_VAR hints in a single
                // outer node. EliminateLogicalSelectHint applies them in this order before binding.
                SessionVariable settings = new SessionVariable();
                settings.preferUdfOverBuiltin = prefer;
                for (SelectHint hint : ((LogicalSelectHint<?>) replay).getHints()) {
                    if (hint instanceof SelectHintSetVar) {
                        for (Map.Entry<String, Optional<String>> entry
                                : ((SelectHintSetVar) hint).getParameters().entrySet()) {
                            if (SessionVariable.PREFER_UDF_OVER_BUILTIN.equalsIgnoreCase(entry.getKey())
                                    && entry.getValue().isPresent()) {
                                VariableMgr.setVar(settings, new SetVar(entry.getKey(),
                                        new StringLiteral(entry.getValue().get())));
                            }
                        }
                    }
                }
                prefer = settings.preferUdfOverBuiltin;
            }
            for (Expression call : contextCalls) {
                if (call instanceof UnboundFunction) {
                    checkedBuilder((UnboundFunction) call, prefer);
                }
            }
            return true;
        } catch (DdlException | RuntimeException e) {
            return false;
        }
    }

    /** Bound function identity, precision and result type used for the round-trip proof. */
    static Set<String> signatures(Plan plan) {
        Set<String> signatures = new HashSet<>();
        if (!supportsAiPositions(plan)) {
            throw new UnsupportedOperationException("SPM cannot prove the AI call's output position");
        }
        for (Expression expression : calls(plan)) {
            String ai = aiKind(expression);
            if (ai != null) {
                // Compare the source resource operand only for an explicit form.
                // Omitted forms must not retain the capture session's default.
                String resource = "";
                if (isExplicitAiResourceArgument(expression, 0)) {
                    Expression name = FoldConstantRuleOnFE.evaluateWithoutContext(expression.child(0));
                    if (!(name instanceof StringLikeLiteral)) {
                        throw new UnsupportedOperationException("SPM cannot certify the AI resource operand");
                    }
                    resource = ((StringLikeLiteral) name).getStringValue();
                }
                signatures.add(ai + "/" + originalArity(expression) + "/"
                        + aiOutputPosition(plan) + "/" + resource);
                continue;
            }
            if (defaultKind(expression) != null) {
                signatures.add(defaultKind(expression) + "/" + originalArity(expression));
                continue;
            }
            if (expression instanceof Cast) {
                signatures.add(argumentIdentity(expression));
                continue;
            }
            SPMPayloads.NestedContextPayload nested = SPMPayloads.nestedContextPayload(expression);
            if (nested != null && nested.markerId() != null) {
                // The analyzed call has a certified integral/date overload. The rendered
                // call has an unbound marker instead of a typed value. Check its exact
                // nested call/marker identity; replay substitutes and binds the real value.
                signatures.add(kind(expression) + "/nested/" + nested.innerClass().getName()
                        + "/" + nested.markerId());
                continue;
            }
            BoundFunction function = resolve(expression);
            if (isDeferredSessionValue(expression)) {
                // The rendered literal can be represented by a typed CAST, and
                // analysis may insert a coercion to the selected overload. Compare
                // the actual bound, typed arguments after resolving these casts.
                if (expression instanceof UnboundFunction) {
                    function = (BoundFunction) ExpressionAnalyzer.analyzeFunction(null, null, expression);
                }
                signatures.add(kind(function) + "/" + function.arity() + "/"
                        + function.children().stream().map(SPMContextFunctions::argumentIdentity)
                                .collect(java.util.stream.Collectors.joining(","))
                        + "/" + function.getDataType());
                continue;
            }
            signatures.add(kind(function) + "/" + function.arity()
                    + "/" + function.children().stream().map(Expression::toSql)
                            .collect(java.util.stream.Collectors.joining(","))
                    + "/" + function.getDataType());
        }
        return signatures;
    }

    /** Verify a strict caller's concrete conversion is present in the stored SQL. */
    static boolean preservesConcreteCasts(Plan original, String frozenSql, Map<Long, Expression> values) {
        try {
            Map<String, Long> expected = concreteCastIdentities(original);
            SPMFrozenTreeReplacer replacer = new SPMFrozenTreeReplacer();
            Plan substituted = SPMPlanTreeSupport.transform(
                    SPMPlanTreeSupport.parseFrozenSqlWithoutSetVarSideEffects(frozenSql),
                    expr -> expr.accept(replacer, values));
            return !expected.isEmpty() && expected.equals(concreteCastIdentities(substituted));
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static Map<String, Long> concreteCastIdentities(Plan plan) {
        Map<String, Long> identities = new HashMap<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, node -> {
            for (Expression expression : node.getExpressions()) {
                collectConcreteCastIdentities(expression, identities);
            }
        });
        return identities;
    }

    private static void collectConcreteCastIdentities(Expression expression, Map<String, Long> identities) {
        if (isDeferredCast(expression) || SPMPayloads.isSensitiveLiteralCast(expression)) {
            String identity = isDeferredCast(expression) ? argumentIdentity(expression)
                    : "literal-cast:" + expression.getDataType().toSql()
                        + "(" + argumentIdentity(expression.child(0)) + ")";
            identities.merge(identity, 1L, Long::sum);
        }
        if (expression instanceof UnboundStar) {
            for (Expression replacement : ((UnboundStar) expression).getReplacedAlias()) {
                collectConcreteCastIdentities(replacement, identities);
            }
        }
        for (Expression child : expression.children()) {
            collectConcreteCastIdentities(child, identities);
        }
    }

    private static String argumentIdentity(Expression expression) {
        if (isDecimalArrayWidening(expression)) {
            return argumentIdentity(expression.child(0));
        }
        if (isDeferredCast(expression)) {
            return kind(expression) + "(" + argumentIdentity(expression.child(0)) + ")";
        }
        if (isConcreteStringConcat(expression)) {
            // Casts between unbounded character types in the bound CONCAT do not change its text.
            return "concat:" + expression.children().stream()
                    .map(child -> concreteStringArgument(child).getStringValue())
                    .collect(java.util.stream.Collectors.joining());
        }
        if (expression instanceof ToUuidOrZero) {
            return "to_uuid_or_zero(" + argumentIdentity(expression.child(0)) + ")";
        }
        // Safe coercion and integral arithmetic may be normalized by the optimizer.
        // Compare concrete arguments with ordinary folding on both sides. The capture
        // tree retains its protected coercions and deferred zone casts were handled above.
        Expression normalized = FoldConstantRuleOnFE.evaluateWithoutContext(SpmConstVar.forConstantCheck(expression));
        return normalized.getDataType() + ":" + normalized.toSql();
    }

    /** No input context call may disappear from the rendered SQL. Extra copies are harmless. */
    static boolean preservesCalls(Map<String, Integer> expected, Plan rendered) {
        Map<String, Integer> actual = counts(rendered);
        return expected.keySet().equals(actual.keySet())
                && expected.entrySet().stream().allMatch(e ->
                    e.getKey().startsWith("ai:") || e.getKey().startsWith("default:")
                            ? actual.get(e.getKey()).equals(e.getValue()) : actual.get(e.getKey()) >= e.getValue());
    }
}
