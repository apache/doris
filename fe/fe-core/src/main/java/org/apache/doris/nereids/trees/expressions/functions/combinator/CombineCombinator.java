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

package org.apache.doris.nereids.trees.expressions.functions.combinator;

import org.apache.doris.catalog.BuiltinAggregateFunctions;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.functions.AggCombinerFunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNotNullable;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.ExpressionTrait;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.RewriteWhenAnalyze;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunctionParams;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregatePhase;
import org.apache.doris.nereids.trees.expressions.functions.agg.RollUpTrait;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.MoreFieldsThread;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;

/**
 * Aggregate inputs into the nested function's serialized state.
 */
public class CombineCombinator extends AggregateFunction
        implements ExplicitlyCastableSignature, AlwaysNotNullable, Combinator, RollUpTrait, RewriteWhenAnalyze {

    private final AggregateFunction nested;
    private final AggStateType returnType;

    /** Constructor of CombineCombinator. */
    public CombineCombinator(List<Expression> arguments, AggregateFunction nested) {
        super(nested.getName() + AggCombinerFunctionBuilder.COMBINE_SUFFIX, arguments);
        checkArguments(arguments, nested);
        this.nested = Objects.requireNonNull(nested, "nested can not be null");
        this.returnType = createReturnType(arguments, nested, Config.be_exec_version);
    }

    private CombineCombinator(AggregateFunctionParams functionParams, AggregateFunction nested,
            AggStateType returnType) {
        super(functionParams);
        checkArguments(functionParams.arguments, nested);
        this.nested = Objects.requireNonNull(nested, "nested can not be null");
        this.returnType = returnType;
    }

    private static void checkArguments(List<Expression> arguments, AggregateFunction nested) {
        if (arguments.isEmpty()) {
            throw new AnalysisException(String.format(
                    "%s_combine requires at least one argument", nested.getName()));
        }
        for (Expression argument : arguments) {
            if (argument instanceof OrderExpression) {
                throw new AnalysisException(String.format(
                        "%s_combine doesn't support order by expression", nested.getName()));
            }
        }
    }

    private static AggStateType createReturnType(List<Expression> arguments, AggregateFunction nested,
            int beExecVersion) {
        return new AggStateType(nested.getName(),
                arguments.stream().map(ExpressionTrait::getDataType)
                        .collect(ImmutableList.toImmutableList()),
                arguments.stream().map(ExpressionTrait::nullable)
                        .collect(ImmutableList.toImmutableList()),
                BuiltinAggregateFunctions.INSTANCE.aggFuncNameNullableMap.get(nested.getName()),
                nested.getDataType(), beExecVersion);
    }

    @Override
    public CombineCombinator withChildren(List<Expression> children) {
        AggregateFunction rewrittenNested = nested.withChildren(children);
        return new CombineCombinator(getFunctionParams(children), rewrittenNested,
                createReturnType(children, rewrittenNested, returnType.getBeExecVersion()));
    }

    @Override
    public AggregateFunction withDistinctAndChildren(boolean distinct, List<Expression> children) {
        if (distinct) {
            throw new AnalysisException(getName() + " doesn't support DISTINCT");
        }
        AggregateFunction rewrittenNested = nested.withChildren(children);
        return new CombineCombinator(getFunctionParams(false, children), rewrittenNested,
                createReturnType(children, rewrittenNested, returnType.getBeExecVersion()));
    }

    /** Choose a storage codec before aggregating the raw inputs. */
    public CombineCombinator withBeExecVersion(int beExecVersion) {
        // Keep the analyzed argument layout, even if folding made a child non-nullable.
        // Replace the cached return signature: a version 20 signature must not override
        // a version 19 sink. Later child/distinct rewrites retain the chosen version.
        AggStateType target = ((AggStateType) getDataType()).withBeExecVersion(beExecVersion);
        return MoreFieldsThread.keepFunctionSignature(false,
                () -> new CombineCombinator(getFunctionParams(children()), nested, target));
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return nested.getSignatures().stream()
                .map(signature -> signature.withReturnType(returnType))
                .collect(ImmutableList.toImmutableList());
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitCombineCombinator(this, context);
    }

    @Override
    public DataType getDataType() {
        return getSignature().returnType;
    }

    @Override
    public boolean equals(Object other) {
        return super.equals(other) && getDataType().equals(((CombineCombinator) other).getDataType());
    }

    @Override
    public int computeHashCode() {
        return Objects.hash(super.computeHashCode(), getDataType());
    }

    @Override
    public AggregateFunction getNestedFunction() {
        return nested;
    }

    @Override
    public boolean supportAggregatePhase(AggregatePhase aggregatePhase) {
        return nested.supportAggregatePhase(aggregatePhase);
    }

    @Override
    protected List<DataType> intermediateTypes() {
        return nested.getIntermediateTypes().getIntermediateTypes();
    }

    @Override
    public Function constructRollUp(Expression param, Expression... varParams) {
        String nestedName = AggCombinerFunctionBuilder.getNestedName(getName());
        FunctionRegistry functionRegistry = Env.getCurrentEnv().getFunctionRegistry();
        String combinatorName = nestedName + AggCombinerFunctionBuilder.UNION_SUFFIX;
        FunctionBuilder functionBuilder = functionRegistry.findFunctionBuilder(combinatorName, param);
        Pair<? extends Expression, ? extends BoundFunction> targetExpressionPair =
                functionBuilder.build(combinatorName, param);
        return (Function) targetExpressionPair.key();
    }

    @Override
    public boolean canRollUp() {
        return true;
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        nested.checkLegalityBeforeTypeCoercion();
    }

    @Override
    public void checkLegalityAfterRewrite() {
        nested.withChildren(children()).checkLegalityAfterRewrite();
    }

    @Override
    public Expression rewriteWhenAnalyze() {
        AggregateFunction coercedNested = nested.withChildren(children());
        return coercedNested instanceof RewriteWhenAnalyze
                ? withChildren(((RewriteWhenAnalyze) coercedNested).rewriteWhenAnalyze().children())
                : this;
    }
}
