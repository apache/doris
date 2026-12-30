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

package org.apache.doris.nereids.trees.expressions.functions.udf;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.ReflectionUtils;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.rules.analysis.SessionVarGuardRewriter.AddSessionVarGuardRewriter;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.spm.SPMAliasCalls;
import org.apache.doris.nereids.spm.SPMOptimizer;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.AutoCloseSessionVariable;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * alias function builder
 */
public class AliasUdfBuilder extends UdfBuilder {
    private final AliasUdf aliasUdf;
    private final String database;

    public AliasUdfBuilder(AliasUdf aliasUdf) {
        this(aliasUdf, null);
    }

    public AliasUdfBuilder(AliasUdf aliasUdf, String database) {
        this.aliasUdf = aliasUdf;
        this.database = database;
    }

    public String getDatabase() {
        return database;
    }

    /** The alias definition (body + saved session variables). Used by the SPM
     *  dependency fingerprint: a definition change (x+1 -&gt; x+2) must fail the replay
     *  check of an already-created baseline. */
    public AliasUdf getAliasUdf() {
        return aliasUdf;
    }

    @Override
    public List<DataType> getArgTypes() {
        return aliasUdf.getArgTypes();
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return aliasUdf.getSignatures();
    }

    @Override
    public Class<? extends BoundFunction> functionClass() {
        return AliasUdf.class;
    }

    @Override
    public boolean canApply(List<?> arguments) {
        if (arguments.size() != aliasUdf.arity()) {
            return false;
        }
        for (Object argument : arguments) {
            if (!(argument instanceof Expression)) {
                Optional<Class> primitiveType = ReflectionUtils.getPrimitiveType(argument.getClass());
                if (!primitiveType.isPresent() || !Expression.class.isAssignableFrom(primitiveType.get())) {
                    return false;
                }
            }
        }
        return true;
    }

    @Override
    public Pair<Expression, BoundFunction> build(String name, List<?> arguments) {
        try (SPMAliasCalls.Call spmCall = SPMAliasCalls.enter()) {
            return buildAlias(arguments, spmCall);
        }
    }

    private Pair<Expression, BoundFunction> buildAlias(List<?> arguments, SPMAliasCalls.Call spmCall) {
        SPMOptimizer.recordAliasExpansion(aliasUdf.getUnboundFunction());
        // use AliasFunction to process TypeCoercion
        BoundFunction boundAliasFunction = ((BoundFunction) aliasUdf.withChildren(arguments.stream()
                .map(Expression.class::cast).collect(Collectors.toList())));
        Map<String, String> sessionVariables = aliasUdf.getSessionVariables();
        ConnectContext ctx = ConnectContext.get();
        Expression analyzedExpression;
        List<Expression> inputs;
        try (AutoCloseSessionVariable autoClose = new AutoCloseSessionVariable(ctx, sessionVariables)) {
            Expression processedExpression = TypeCoercionUtils.processBoundFunction(boundAliasFunction);
            inputs = processedExpression.getArguments();

            // replace the placeholder slot to the input expressions.
            // adjust input, parameter and replaceMap to be corresponding.
            Map<String, UnboundSlot> slots = Maps.newLinkedHashMap();
            aliasUdf.getUnboundFunction().foreachUp(child -> {
                if (child instanceof UnboundSlot) {
                    slots.put(((UnboundSlot) child).getName(), (UnboundSlot) child);
                }
            });

            Map<UnboundSlot, Expression> paramSlotToRealInput = Maps.newHashMap();
            for (int i = 0; i < inputs.size(); ++i) {
                String parameter = aliasUdf.getParameters().get(i);
                Preconditions.checkArgument(slots.containsKey(parameter));
                paramSlotToRealInput.put(slots.get(parameter), inputs.get(i));
            }

            ExpressionAnalyzer udfAnalyzer = new ExpressionAnalyzer(
                    null, new Scope(ImmutableList.of()), null, false, false) {
                @Override
                public Expression visitUnboundSlot(UnboundSlot unboundSlot, ExpressionRewriteContext context) {
                    return paramSlotToRealInput.get(unboundSlot);
                }
            };
            analyzedExpression = udfAnalyzer.analyze(aliasUdf.getUnboundFunction());
            // The guard is the expansion's UDF DEPENDENCY MARKER, not only a runtime
            // patch: the body evaluates under the DEFINITION's saved variables, so every
            // expansion must keep the marker even when the creator's variables currently
            // equal them. Adding it only on a mismatch let SPM freeze the unguarded
            // arithmetic as ordinary SQL; a later caller with different enable_decimal256
            // / decimal_overflow_scale then matched the bind SQL and the frozen replay
            // re-analyzed it under the CALLER's settings, changing type, scale or value.
            if (sessionVariables != null && !sessionVariables.isEmpty()) {
                analyzedExpression = analyzedExpression.accept(
                        new AddSessionVarGuardRewriter(sessionVariables), Boolean.FALSE);
            }
        }
        return Pair.of(spmCall.complete(this, boundAliasFunction.children(), inputs, analyzedExpression),
                boundAliasFunction);
    }

    @Override
    public String parameterDisplayString() {
        return aliasUdf.getArgTypes().stream()
                .map(DataType::toString)
                .collect(Collectors.joining(", ", "(", ")"));
    }
}
