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

import org.apache.doris.catalog.Env;
import org.apache.doris.nereids.DorisLexer;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.SpmAliasCall;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NeedSessionVarGuard;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.generator.TableGeneratingFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContextUtil;

import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.TokenSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** Actual ALIAS bindings, not name-level overload candidates. */
public final class SPMAliasCalls {
    private static final ThreadLocal<Recording> ACTIVE = new ThreadLocal<>();
    private static final String PREFIX = "/* SPM_ALIASES:";
    private static final String CALL_PREFIX = "/* SPM_ALIAS_CALL:";

    private SPMAliasCalls() {
    }

    static Recording record(boolean capture) {
        return new Recording(capture);
    }

    /** Enter before expanding a definition; only calls outside the definition become opaque. */
    public static Call enter() {
        Recording recording = ACTIVE.get();
        return recording == null ? Call.NONE : new Call(recording);
    }

    // Persist the resolved names (including scope and multiplicity). Overload selection belongs
    // to the current analysis. Compare bindings as a multiset because projection merging can
    // change the order in which the analyzer visits calls.
    record Contract(String names, Map<String, Integer> bindings) {
        static final Contract EMPTY = new Contract("", Map.of());
    }

    static class Recording implements AutoCloseable {
        private final Recording previous = ACTIVE.get();
        private final boolean capture;
        private final Map<String, Integer> bindings = new HashMap<>();
        private final Map<String, Integer> names = new TreeMap<>();
        private final Set<Long> ids = new HashSet<>();
        private int depth;
        private boolean supported = true;

        Recording(boolean capture) {
            this.capture = capture;
            ACTIVE.set(this);
        }

        Contract contract() {
            if (!supported) {
                return null;
            }
            if (names.isEmpty()) {
                return Contract.EMPTY;
            }
            StringBuilder text = new StringBuilder();
            names.forEach((key, count) -> {
                append(text, key);
                append(text, count.toString());
            });
            String encoded = Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(text.toString().getBytes(StandardCharsets.UTF_8));
            return new Contract(encoded, Map.copyOf(bindings));
        }

        Set<Long> ids() {
            return Set.copyOf(ids);
        }

        @Override
        public void close() {
            if (previous == null) {
                ACTIVE.remove();
            } else {
                ACTIVE.set(previous);
            }
        }
    }

    /** Builder scope; nested invocations within the stored body keep ordinary expansion semantics. */
    public static final class Call implements AutoCloseable {
        private static final Call NONE = new Call();
        private final Recording recording;
        private final boolean outer;

        private Call() {
            recording = null;
            outer = false;
        }

        private Call(Recording recording) {
            this.recording = recording;
            outer = recording.depth++ == 0;
        }

        /** Preserve the bound invocation only in the freeze planner; record it in normal validation. */
        public Expression complete(AliasUdfBuilder builder, List<Expression> arguments,
                List<Expression> converted, Expression expanded) {
            if (!outer) {
                return expanded;
            }
            String db = builder.getDatabase();
            String name = builder.getAliasUdf().getName();
            StringBuilder identity = new StringBuilder();
            append(identity, db == null ? "" : db);
            append(identity, name);
            StringBuilder binding = new StringBuilder(identity);
            append(binding, Boolean.toString(builder.hasVarArguments()));
            for (DataType type : builder.getArgTypes()) {
                append(binding, type.toSql());
            }
            if (!supports(expanded, converted) || !guardedArgumentsCompatible(builder, arguments)) {
                recording.supported = false;
                if (recording.capture) {
                    throw new UnsupportedOperationException("SPM cannot certify this ALIAS invocation: " + name);
                }
                return expanded;
            }
            DataType result = expanded.getDataType();
            append(binding, result.toSql());
            recording.names.merge(identity.toString(), 1, Integer::sum);
            recording.bindings.merge(binding.toString(), 1, Integer::sum);
            if (!recording.capture) {
                return expanded;
            }
            // Keep the arguments before the declaration's implicit casts, as actual
            // children. The conversion targets are only admission evidence.
            List<Optional<DataType>> targets = new ArrayList<>(arguments.size());
            for (int i = 0; i < arguments.size(); i++) {
                DataType before = arguments.get(i).getDataType();
                DataType after = converted.get(i).getDataType();
                targets.add(before.equals(after) ? Optional.empty() : Optional.of(after));
            }
            long id = recording.ids.size() + 1L;
            recording.ids.add(id);
            String renderDb = db;
            if (db == null || db.equals(Env.getCurrentEnv().getFunctionRegistry().getGlobalFunctionDbName())) {
                renderDb = ConnectContext.get().getDatabase();
            }
            return new SpmAliasCall(id, renderDb, name, result, arguments, targets);
        }

        @Override
        public void close() {
            if (recording != null) {
                recording.depth--;
            }
        }
    }

    private static boolean supports(Expression expanded, List<Expression> arguments) {
        // An aggregate supplied by the caller remains a real child of the black box;
        // an aggregate introduced by the definition would be hidden from the analyzer.
        Set<AggregateFunction> argumentAggregates = new HashSet<>();
        for (Expression argument : arguments) {
            argument.foreach(e -> {
                if (e instanceof AggregateFunction) {
                    argumentAggregates.add((AggregateFunction) e);
                }
            });
        }
        return !expanded.anyMatch(e -> e instanceof Udf
                || (e instanceof AggregateFunction && !argumentAggregates.contains(e))
                || e instanceof WindowExpression || e instanceof TableGeneratingFunction
                || e instanceof SubqueryExpr || e instanceof Lambda || e instanceof NoneMovableFunction
                || ((Expression) e).isVolatile()
                || (!((Expression) e).isDeterministic() && !SPMContextFunctions.isCandidate((Expression) e)));
    }

    private static boolean guardedArgumentsCompatible(AliasUdfBuilder builder, List<Expression> arguments) {
        Map<String, String> definition = builder.getAliasUdf().getSessionVariables();
        if (definition == null || definition.isEmpty()) {
            return true;
        }
        // The native expansion applies the definition's guards to substituted argument
        // expressions too. The capture optimizer can remap or hoist an argument to a slot,
        // where those guards would no longer apply. Certify such arguments only when
        // the current settings agree, in capture AND in the caller's actual analysis.
        return arguments.stream().noneMatch(arg -> arg.anyMatch(NeedSessionVarGuard.class::isInstance))
                || definition.equals(ConnectContextUtil.getAffectQueryResultInPlanVariables(ConnectContext.get()));
    }

    private static void append(StringBuilder out, String field) {
        out.append(field.length()).append(':').append(field);
    }

    /** Non-executable provenance for each emitted call. */
    public static String callMarker(long id) {
        return CALL_PREFIX + id + " */";
    }

    /**
     * Count markers in the final SQL, not intermediate renderer invocations: a projection
     * can be rendered then discarded, or one rendered SQL fragment can be copied twice.
     * The SQL lexer distinguishes actual comments from identical text inside literals.
     */
    static boolean preservesCalls(String sql, Set<Long> ids) {
        if (ids.isEmpty()) {
            return true;
        }
        Set<String> remaining = new HashSet<>();
        ids.forEach(id -> remaining.add(callMarker(id)));
        TokenSource scanner = NereidsParser.scan(sql);
        for (Token token = scanner.nextToken(); token.getType() != Token.EOF; token = scanner.nextToken()) {
            if (token.getType() == DorisLexer.BRACKETED_COMMENT && token.getText().startsWith(CALL_PREFIX)
                    && !remaining.remove(token.getText())) {
                return false;
            }
        }
        return remaining.isEmpty();
    }

    static String annotate(String sql, Contract contract) {
        return contract.names().isEmpty() ? sql : PREFIX + contract.names() + " */ " + sql;
    }

    /** Validate the selected overloads against the caller and the resolved names against capture. */
    static boolean matches(String sql, Contract caller, Contract replay) {
        if (caller == null || !caller.equals(replay)) {
            return false;
        }
        return caller.names().isEmpty()
                ? !sql.startsWith(PREFIX)
                : sql.startsWith(PREFIX + caller.names() + " */ ");
    }
}
