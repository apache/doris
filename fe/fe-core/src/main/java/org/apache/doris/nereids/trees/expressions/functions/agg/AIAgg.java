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

package org.apache.doris.nereids.trees.expressions.functions.agg;

import org.apache.doris.catalog.AIResource;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.Resource;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIFunction;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * AggregateFunction 'AI_AGG'.
 */
public class AIAgg extends NullableAggregateFunction
        implements ExplicitlyCastableSignature, NotSupportAggState, NullIgnoringAggregateFunction {

    public static final List<FunctionSignature> SIGNATURES = AIFunction.appendOptionSignatures(ImmutableList.of(
            FunctionSignature.ret(StringType.INSTANCE)
                .args(StringType.INSTANCE, StringType.INSTANCE, StringType.INSTANCE),
            FunctionSignature.ret(StringType.INSTANCE)
                .args(VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT)
    ));

    public AIAgg(Expression arg0, Expression arg1) {
        super("ai_agg", false, false, new StringLiteral(AIFunction.getResourceName()), arg0, arg1);
    }

    public AIAgg(Expression arg0, Expression arg1, Expression arg2) {
        super("ai_agg", false, false, AIFunction.prependDefaultResourceForJsonOption(SIGNATURES, arg0, arg1, arg2));
    }

    public AIAgg(Expression resource, Expression text, Expression task, Expression option) {
        super("ai_agg", false, false, resource, text, task, option);
    }

    /**
     * constructor for withChildren and reuse signature
     */
    private AIAgg(NullableAggregateFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public boolean isDeterministic() {
        return false;
    }

    @Override
    public void checkLegalityAfterRewrite() {
        if (!ExpressionUtils.foldConstantArgument(getArgument(2)).isLiteral()) {
            throw new AnalysisException("AI_AGG must accept literal for the task.");
        }
        checkResource();
        if (arity() == 4) {
            AIFunction.checkOption(getName(), getArgument(3), true);
        }
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (!getArgument(2).isConstant()) {
            throw new AnalysisException("AI_AGG must accept literal for the task.");
        }
        if (!getArgument(0).isConstant()) {
            throw new AnalysisException("AI_AGG must accept literal for the resource name.");
        }
        if (getArgument(0).isLiteral()) {
            checkResource();
        }
        if (arity() == 4) {
            AIFunction.checkOption(getName(), getArgument(3), false);
        }
    }

    private void checkResource() {
        AIResource resource = AIFunction.checkResourceArgument(getName(), getArgument(0));
        if (resource != null) {
            AIFunction.validateGeneralProperties(resource);
            Resource.registerUsedAIResourceName(resource.getName());
        }
    }

    @Override
    public AIAgg withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == arity());
        return new AIAgg(getFunctionParams(distinct, children));
    }

    @Override
    public NullableAggregateFunction withAlwaysNullable(boolean alwaysNullable) {
        return new AIAgg(getAlwaysNullableFunctionParams(alwaysNullable));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitAIAgg(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }
}
