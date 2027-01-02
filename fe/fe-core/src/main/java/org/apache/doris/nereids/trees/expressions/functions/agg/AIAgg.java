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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.Resource;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.VolatileExpression;
import org.apache.doris.nereids.trees.expressions.VolatileIdentity;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.ai.AIFunction;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * AggregateFunction 'AI_AGG'.
 */
public class AIAgg extends NullableAggregateFunction
        implements ExplicitlyCastableSignature, NotSupportAggState, NullIgnoringAggregateFunction,
        VolatileExpression {
    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(StringType.INSTANCE).args(StringType.INSTANCE, StringType.INSTANCE),
            FunctionSignature.ret(StringType.INSTANCE).args(VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT),
            FunctionSignature.ret(StringType.INSTANCE)
                .args(StringType.INSTANCE, StringType.INSTANCE, StringType.INSTANCE),
            FunctionSignature.ret(StringType.INSTANCE)
                .args(VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT)
    );

    private final VolatileIdentity volatileIdentity;

    /**
     * constructor with 1 argument.
     */
    public AIAgg(Expression arg0, Expression arg1) {
        this(new StringLiteral(getResourceName()), arg0, arg1);
    }

    /**
     * constructor with 2 argument.
     */
    public AIAgg(Expression arg0, Expression arg1, Expression arg2) {
        this(new AIAggParams(VolatileIdentity.newVolatileIdentity(), "ai_agg", false, false, false,
                ImmutableList.of(arg0, arg1, arg2)));
    }

    /**
     * constructor for withChildren and reuse signature
     */
    private AIAgg(AIAggParams functionParams) {
        super(functionParams);
        this.volatileIdentity = functionParams.volatileIdentity;
    }

    @Override
    public VolatileIdentity getVolatileIdentity() {
        return volatileIdentity;
    }

    @Override
    public AIAgg withIgnoreUniqueId(boolean ignoreUniqueId) {
        Preconditions.checkState(isVolatile(), "Only volatile AI aggregate can ignore unique id");
        return new AIAgg(new AIAggParams(volatileIdentity.withIgnoreUniqueId(ignoreUniqueId), this, getName(),
                isDistinct(), isSkew(), isAlwaysNullable(), children, isInferred()));
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof AIAgg)) {
            return false;
        }
        AIAgg other = (AIAgg) o;
        return volatileIdentity.equalsByIdentity(other.volatileIdentity, true) && super.equals(o);
    }

    @Override
    public int computeHashCode() {
        return volatileIdentity.hashCodeByIdentity(super.computeHashCode());
    }

    @Override
    public boolean isDeterministic() {
        return false;
    }

    @Override
    public void checkLegalityAfterRewrite() {
        // The rewrite has folded a constant task and resource name, unless constant folding is skipped
        // (debug_skip_fold_constant). The value FE can evaluate is validated like the literal, and BE reads the
        // value it evaluates from the first row.
        if (!ExpressionUtils.foldConstantArgument(child(arity() - 1)).isLiteral()) {
            throw new AnalysisException("AI_AGG must accept literal for the task.");
        }

        if (arity() == 3) {
            //The resource must be literal
            Expression resourceName = ExpressionUtils.foldConstantArgument(child(0));
            if (!resourceName.isLiteral()) {
                throw new AnalysisException("AI_AGG must accept literal for the resource name.");
            }
            checkResource(resourceName);
        }
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        // An aggregate function is not removed by constant folding, so a constant task or resource name only has
        // to be a literal in checkLegalityAfterRewrite, once the rewrite has folded it. A literal resource name
        // is already validated here.
        if (!child(arity() - 1).isConstant()) {
            throw new AnalysisException("AI_AGG must accept literal for the task.");
        }
        if (arity() == 3) {
            if (!child(0).isConstant()) {
                throw new AnalysisException("AI_AGG must accept literal for the resource name.");
            }
            if (child(0).isLiteral()) {
                checkResource(child(0));
            }
        }
    }

    private void checkResource(Expression resourceNameArgument) {
        //Check if the resource is valid
        String resourceName = resourceNameArgument.toString().replaceAll("^['\"]|['\"]$", "");
        AIFunction.checkResourceUsagePrivilege(resourceName);
        Resource resource = Env.getCurrentEnv().getResourceMgr().getResource(resourceName);
        if (!(resource instanceof AIResource)) {
            throw new AnalysisException("AI resource '" + resourceName + "' does not exist");
        }
        if (!((AIResource) resource).hasCompleteGeneralProperties()) {
            throw new AnalysisException("AI resource '" + resourceName
                    + "' does not contain complete general AI properties");
        }
        Resource.registerUsedAIResourceName(resourceName);
    }

    @Override
    public AIAgg withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == 3,
                "AI_AGG only accept two or three parameters");
        return new AIAgg(new AIAggParams(volatileIdentity, this, getName(), distinct, isSkew(), isAlwaysNullable(),
                children, isInferred()));
    }

    @Override
    public AIAgg withAlwaysNullable(boolean alwaysNullable) {
        return new AIAgg(new AIAggParams(volatileIdentity, this, getName(), isDistinct(), isSkew(), alwaysNullable,
                children, isInferred()));
    }

    /**
     *  If a user doesn't specify which resource to use when calling a function
     *  the current session variable will automatically allocate a resource.
     *  <p>
     *  1. First, attempt to use the user-specified argument passed to the function.
     *  2. If not available, try using the global default AI resource.
     */
    public static String getResourceName() throws AnalysisException {
        String resourceName = ConnectContext.get().getSessionVariable().defaultAIResource;
        if (Strings.isNullOrEmpty(resourceName)) {
            throw new AnalysisException("Please specify the AI Resource in argument "
                + "or session variable.");
        }
        return resourceName;
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitAIAgg(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }

    private static class AIAggParams extends NullableAggregateFunctionParams {
        private final VolatileIdentity volatileIdentity;

        AIAggParams(VolatileIdentity volatileIdentity, String functionName, boolean isDistinct, boolean isSkew,
                boolean alwaysNullable, List<Expression> arguments) {
            super(functionName, isDistinct, isSkew, alwaysNullable, arguments);
            this.volatileIdentity = volatileIdentity;
        }

        AIAggParams(VolatileIdentity volatileIdentity, AggregateFunction previousFunction, String functionName,
                boolean isDistinct, boolean isSkew, boolean alwaysNullable, List<Expression> arguments,
                boolean inferred) {
            super(previousFunction, functionName, isDistinct, isSkew, alwaysNullable, arguments, inferred);
            this.volatileIdentity = volatileIdentity;
        }
    }
}
