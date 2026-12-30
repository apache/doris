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

package org.apache.doris.catalog;

import org.apache.doris.common.Config;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.annotation.Developing;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AggCombinerFunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.BuiltinFunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdafBuilder;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdfBuilder;
import org.apache.doris.nereids.trees.expressions.functions.udf.JavaUdtfBuilder;
import org.apache.doris.nereids.trees.expressions.functions.udf.UdfBuilder;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.concurrent.ThreadSafe;

/**
 * New function registry for nereids.
 *
 * this class is developing for more functions.
 */
@Developing
@ThreadSafe
public class FunctionRegistry {

    // to record the global alias function and other udf.
    private static final String GLOBAL_FUNCTION = "__GLOBAL_FUNCTION__";

    private final Map<String, List<FunctionBuilder>> name2BuiltinBuilders;
    private final Map<String, Map<String, List<FunctionBuilder>>> name2UdfBuilders;
    /** Monotonic version of the UDF definitions, guarded by {@link #name2UdfBuilders}. */
    private long udfModifyVersion;

    public FunctionRegistry() {
        name2BuiltinBuilders = new ConcurrentHashMap<>();
        name2UdfBuilders = new ConcurrentHashMap<>();
        registerBuiltinFunctions(name2BuiltinBuilders);
        afterRegisterBuiltinFunctions(name2BuiltinBuilders);
    }

    public Map<String, List<FunctionBuilder>> getName2BuiltinBuilders() {
        return name2BuiltinBuilders;
    }

    public String getGlobalFunctionDbName() {
        return GLOBAL_FUNCTION;
    }

    public Map<String, Map<String, List<FunctionBuilder>>> getName2UdfBuilders() {
        return name2UdfBuilders;
    }

    // this function is used to test.
    // for example, you can create child class of FunctionRegistry and clear builtin functions or add more functions
    // in this method
    @VisibleForTesting
    protected void afterRegisterBuiltinFunctions(Map<String, List<FunctionBuilder>> name2Builders) {}

    public FunctionBuilder findFunctionBuilder(String name, List<?> arguments) {
        return findFunctionBuilder(null, name, arguments);
    }

    public FunctionBuilder findFunctionBuilder(String name, Object argument) {
        return findFunctionBuilder(null, name, ImmutableList.of(argument));
    }

    public Optional<List<FunctionBuilder>> tryGetBuiltinBuilders(String name) {
        List<FunctionBuilder> builders = name2BuiltinBuilders.get(name);
        return name2BuiltinBuilders.get(name) == null
                ? Optional.empty()
                : Optional.of(ImmutableList.copyOf(builders));
    }

    public boolean isAggregateFunction(String dbName, String name) {
        name = name.toLowerCase();
        if (StringUtils.isEmpty(dbName)) {
            List<FunctionBuilder> functionBuilders = name2BuiltinBuilders.get(name);
            if (!CollectionUtils.isEmpty(functionBuilders)) {
                return containsAggregateFunction(functionBuilders);
            }
            if (isBuiltinAggStateCombinator(name)) {
                return !name.endsWith(AggCombinerFunctionBuilder.STATE_SUFFIX)
                        && !name.endsWith(AggCombinerFunctionBuilder.FINALIZE_SUFFIX);
            }
        }

        return containsAggregateFunction(findUdfBuilder(dbName, name));
    }

    /**
     * Whether the name is reserved for a dynamically synthesized built-in AggState combinator.
     */
    public boolean isBuiltinAggStateCombinator(String name) {
        name = name.toLowerCase();
        if (!AggCombinerFunctionBuilder.isAggStateCombinator(name)
                || !CollectionUtils.isEmpty(name2BuiltinBuilders.get(name))) {
            return false;
        }
        List<FunctionBuilder> nestedBuilders = name2BuiltinBuilders.get(
                AggCombinerFunctionBuilder.getNestedName(name).toLowerCase());
        return !CollectionUtils.isEmpty(nestedBuilders) && containsAggregateFunction(nestedBuilders);
    }

    private boolean containsAggregateFunction(List<FunctionBuilder> functionBuilders) {
        for (FunctionBuilder functionBuilder : functionBuilders) {
            if (isAggregateBuilder(functionBuilder)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isAggregateBuilder(FunctionBuilder builder) {
        return AggregateFunction.class.isAssignableFrom(builder.functionClass());
    }

    /** Resolve the aggregate named in an AggState signature independently of UDF precedence. */
    public FunctionBuilder findBuiltinAggregateBuilder(String name, List<?> arguments) {
        List<FunctionBuilder> aggregateBuilders = name2BuiltinBuilders.getOrDefault(name.toLowerCase(Locale.ROOT),
                ImmutableList.of()).stream().filter(FunctionRegistry::isAggregateBuilder).collect(Collectors.toList());
        return resolveFunctionBuilder(name, name, arguments, aggregateBuilders);
    }

    // currently we only find function by name and arity and args' types.
    public FunctionBuilder findFunctionBuilder(String dbName, String name, List<?> arguments) {
        boolean preferUdfOverBuiltin = ConnectContext.get() != null
                && ConnectContext.get().getSessionVariable().preferUdfOverBuiltin;
        return findFunctionBuilder(dbName, name, arguments, preferUdfOverBuiltin);
    }

    /** Resolve with the preference that will be in effect when a rewritten statement is analyzed. */
    public FunctionBuilder findFunctionBuilder(String dbName, String name, List<?> arguments,
            boolean preferUdfOverBuiltin) {
        List<FunctionBuilder> functionBuilders = null;
        String qualifiedName = StringUtils.isEmpty(dbName) ? name : dbName + "." + name;

        if (StringUtils.isEmpty(dbName) && isBuiltinAggStateCombinator(name)) {
            functionBuilders = findBuiltinFunctionBuilder(name, arguments);
        } else if (preferUdfOverBuiltin) {
            // find udf first, then find builtin function
            functionBuilders = findUdfBuilder(dbName, name);
            if (CollectionUtils.isEmpty(functionBuilders) && StringUtils.isEmpty(dbName)) {
                // if dbName is not empty, we should search builtin functions first
                functionBuilders = findBuiltinFunctionBuilder(name, arguments);
            }
        } else {
            // find builtin function first, then find udf
            if (StringUtils.isEmpty(dbName)) {
                functionBuilders = findBuiltinFunctionBuilder(name, arguments);
            }
            if (CollectionUtils.isEmpty(functionBuilders)) {
                functionBuilders = findUdfBuilder(dbName, name);
            }
        }

        return resolveFunctionBuilder(name, qualifiedName, arguments, functionBuilders);
    }

    private FunctionBuilder resolveFunctionBuilder(String name, String qualifiedName, List<?> arguments,
            List<FunctionBuilder> functionBuilders) {
        if (CollectionUtils.isEmpty(functionBuilders)) {
            throw new AnalysisException("Can not found function '" + qualifiedName + "'");
        }

        // check the arity and type
        List<FunctionBuilder> candidateBuilders = Lists.newArrayListWithCapacity(arguments.size());
        for (FunctionBuilder functionBuilder : functionBuilders) {
            if (functionBuilder.canApply(arguments)) {
                candidateBuilders.add(functionBuilder);
            }
        }
        if (candidateBuilders.isEmpty()) {
            String candidateHints = getCandidateHint(name, functionBuilders);
            throw new AnalysisException("Can not found function '" + qualifiedName
                    + "' which has " + arguments.size() + " arity. Candidate functions are: " + candidateHints);
        }
        if (!Config.enable_java_udf) {
            candidateBuilders = candidateBuilders.stream()
                    .filter(fb -> !(fb instanceof JavaUdfBuilder || fb instanceof JavaUdafBuilder
                            || fb instanceof JavaUdtfBuilder))
                    .collect(Collectors.toList());
            if (candidateBuilders.isEmpty()) {
                throw new AnalysisException("java_udf has been disabled.");
            }
        }
        if (candidateBuilders.size() > 1) {
            boolean needChooseOne = true;
            List<FunctionSignature> signatures = Lists.newArrayListWithCapacity(candidateBuilders.size());
            for (FunctionBuilder functionBuilder : candidateBuilders) {
                if (functionBuilder instanceof UdfBuilder) {
                    signatures.addAll(((UdfBuilder) functionBuilder).getSignatures());
                } else {
                    needChooseOne = false;
                    break;
                }
            }
            for (Object argument : arguments) {
                if (!(argument instanceof Expression)) {
                    needChooseOne = false;
                    break;
                }
            }
            if (needChooseOne) {
                FunctionSignature signature = new UdfSignatureSearcher(signatures, (List) arguments).getSignature();
                for (int i = 0; i < signatures.size(); i++) {
                    if (signatures.get(i).equals(signature)) {
                        return candidateBuilders.get(i);
                    }
                }
            }
            String candidateHints = getCandidateHint(name, candidateBuilders);
            throw new AnalysisException("Function '" + qualifiedName + "' is ambiguous: " + candidateHints);
        }
        return candidateBuilders.get(0);
    }

    public List<FunctionBuilder> findBuiltinFunctionBuilder(String name, List<?> arguments) {
        List<FunctionBuilder> functionBuilders;
        // search internal function only if dbName is empty
        functionBuilders = name2BuiltinBuilders.get(name.toLowerCase());
        if (CollectionUtils.isEmpty(functionBuilders) && AggCombinerFunctionBuilder.isAggStateCombinator(name)) {
            String nestedName = AggCombinerFunctionBuilder.getNestedName(name);
            String combinatorSuffix = AggCombinerFunctionBuilder.getCombinatorSuffix(name);
            functionBuilders = name2BuiltinBuilders.get(nestedName.toLowerCase());
            if (functionBuilders != null) {
                List<FunctionBuilder> candidateBuilders = Lists.newArrayListWithCapacity(functionBuilders.size());
                for (FunctionBuilder functionBuilder : functionBuilders) {
                    AggCombinerFunctionBuilder combinerBuilder
                            = new AggCombinerFunctionBuilder(combinatorSuffix, functionBuilder);
                    if (combinerBuilder.canApply(arguments)) {
                        candidateBuilders.add(combinerBuilder);
                    }
                }
                functionBuilders = candidateBuilders;
            }
        }
        return functionBuilders;
    }

    /**
     * public for test.
     */
    public List<FunctionBuilder> findUdfBuilder(String dbName, String name) {
        List<String> scopes = ImmutableList.of(GLOBAL_FUNCTION);
        // In the body of a view whose names resolve in the view's saved namespace, an unqualified function has no
        // database of the view to resolve in; the reader's current database would make it depend on who reads it.
        if (ConnectContext.get() != null && (dbName != null || ConnectContext.get().getStatementContext() == null
                || !ConnectContext.get().getStatementContext().inExternalViewScope())) {
            dbName = dbName == null ? ConnectContext.get().getDatabase() : dbName;
            if (dbName == null || !Env.getCurrentEnv().getAccessManager()
                    .checkDbPriv(ConnectContext.get(), InternalCatalog.INTERNAL_CATALOG_NAME, dbName,
                            PrivPredicate.SELECT)) {
                scopes = ImmutableList.of(GLOBAL_FUNCTION);
            } else {
                scopes = ImmutableList.of(dbName, GLOBAL_FUNCTION);
            }
        }

        synchronized (name2UdfBuilders) {
            for (String scope : scopes) {
                List<FunctionBuilder> candidate = name2UdfBuilders.getOrDefault(scope, ImmutableMap.of())
                        .get(name.toLowerCase());
                if (candidate != null && !candidate.isEmpty()) {
                    return candidate;
                }
            }
        }
        return ImmutableList.of();
    }

    private void registerBuiltinFunctions(Map<String, List<FunctionBuilder>> name2Builders) {
        FunctionHelper.addFunctions(name2Builders, BuiltinScalarFunctions.INSTANCE.scalarFunctions);
        FunctionHelper.addFunctions(name2Builders, BuiltinAggregateFunctions.INSTANCE.aggregateFunctions);
        FunctionHelper.addFunctions(name2Builders, BuiltinTableValuedFunctions.INSTANCE.tableValuedFunctions);
        FunctionHelper.addFunctions(name2Builders, BuiltinTableGeneratingFunctions.INSTANCE.tableGeneratingFunctions);
        FunctionHelper.addFunctions(name2Builders, BuiltinWindowFunctions.INSTANCE.windowFunctions);
    }

    public String getCandidateHint(String name, List<FunctionBuilder> candidateBuilders) {
        return candidateBuilders.stream()
                .filter(builder -> {
                    if (builder instanceof BuiltinFunctionBuilder) {
                        Constructor<BoundFunction> builderMethod
                                = ((BuiltinFunctionBuilder) builder).getBuilderMethod();
                        if (Modifier.isAbstract(builderMethod.getModifiers())
                                || !Modifier.isPublic(builderMethod.getModifiers())) {
                            return false;
                        }
                        for (Class<?> parameterType : builderMethod.getParameterTypes()) {
                            if (!Expression.class.isAssignableFrom(parameterType)
                                    && !(parameterType.isArray()
                                        && Expression.class.isAssignableFrom(parameterType.getComponentType()))) {
                                return false;
                            }
                        }
                    }
                    return true;
                })
                .map(builder -> name + builder.parameterDisplayString())
                .collect(Collectors.joining(", ", "[", "]"));
    }

    public void addUdf(String dbName, String name, UdfBuilder builder) {
        if (dbName == null) {
            dbName = GLOBAL_FUNCTION;
        }
        synchronized (name2UdfBuilders) {
            Map<String, List<FunctionBuilder>> builders = name2UdfBuilders
                    .computeIfAbsent(dbName, k -> Maps.newHashMap());
            builders.computeIfAbsent(name, k -> Lists.newArrayList()).add(builder);
            udfModifyVersion++;
        }
    }

    public void dropUdf(String dbName, String name, List<DataType> argTypes, boolean hasVarArgs) {
        if (dbName == null) {
            dbName = GLOBAL_FUNCTION;
        }
        synchronized (name2UdfBuilders) {
            Map<String, List<FunctionBuilder>> builders = name2UdfBuilders.getOrDefault(dbName, ImmutableMap.of());
            builders.getOrDefault(name, Lists.newArrayList())
                    .removeIf(builder -> {
                        UdfBuilder udfBuilder = (UdfBuilder) builder;
                        return udfBuilder.getArgTypes().equals(argTypes)
                                && udfBuilder.hasVarArguments() == hasVarArgs;
                    });

            // the name will be used when show functions, so remove the name when it's dropped
            if (builders.getOrDefault(name, Lists.newArrayList()).isEmpty()) {
                builders.remove(name);
            }
            udfModifyVersion++;
        }
    }

    public void dropUdfByDb(String dbName) {
        if (dbName == null) {
            dbName = GLOBAL_FUNCTION;
        }
        synchronized (name2UdfBuilders) {
            name2UdfBuilders.remove(dbName);
            udfModifyVersion++;
        }
    }

    /**
     * A MONOTONIC version of the UDF definitions of this registry, bumped by every
     * {@link #addUdf} / {@link #dropUdf} / {@link #dropUdfByDb}.
     *
     * SPM certifies a frozen baseline against the definitions its bind text resolved to: it
     * snapshots the derived entries before analysis and compares them afterwards. Two
     * snapshots that AGREE still do not prove nothing changed in between - a definition
     * re-created and then restored to the original body leaves both snapshots identical while
     * the expansion inlined the INTERMEDIATE one (round-79 #9). The version is the missing
     * "did anything move" signal: it needs no per-function comparison and cannot be fooled by
     * a redefinition that ends where it started.
     *
     * @return the current version (bumped under the same lock the definitions are mutated under)
     */
    public long getUdfModifyVersion() {
        synchronized (name2UdfBuilders) {
            return udfModifyVersion;
        }
    }

    /**
     * use for search appropriate signature for UDFs if candidate more than one.
     */
    static class UdfSignatureSearcher implements ExplicitlyCastableSignature {

        private final List<FunctionSignature> signatures;
        private final List<Expression> arguments;

        public UdfSignatureSearcher(List<FunctionSignature> signatures, List<Expression> arguments) {
            this.signatures = signatures;
            this.arguments = arguments;
        }

        @Override
        public List<FunctionSignature> getSignatures() {
            return signatures;
        }

        @Override
        public FunctionSignature getSignature() {
            return searchSignature(signatures);
        }

        @Override
        public boolean nullable() {
            throw new AnalysisException("could not call nullable on UdfSignatureSearcher");
        }

        @Override
        public List<Expression> children() {
            return arguments;
        }

        @Override
        public Expression child(int index) {
            return arguments.get(index);
        }

        @Override
        public int arity() {
            return arguments.size();
        }

        @Override
        public <T> Optional<T> getMutableState(String key) {
            return Optional.empty();
        }

        @Override
        public void setMutableState(String key, Object value) {
        }

        @Override
        public Expression withChildren(List<Expression> children) {
            throw new AnalysisException("could not call withChildren on UdfSignatureSearcher");
        }
    }
}
