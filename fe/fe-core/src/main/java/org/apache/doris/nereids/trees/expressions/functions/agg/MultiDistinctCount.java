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

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.LinkedHashSet;
import java.util.List;

/** MultiDistinctCount */
public class MultiDistinctCount extends NotNullableAggregateFunction
        implements ExplicitlyCastableSignature, MultiDistinction, NullIgnoringAggregateFunction {
    // FOREACH wraps this signature in ARRAY and checks the item type during binding.
    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(BigIntType.INSTANCE).varArgs(AnyDataType.COUNT_DISTINCT_WITHOUT_INDEX)
    );
    private static final List<FunctionSignature> JSON_SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(BigIntType.INSTANCE).args(JsonType.INSTANCE)
    );

    // MultiDistinctCount is created in AggregateStrategies phase
    // can't change getSignatures to use type coercion rule to add a cast expr
    // because AggregateStrategies phase is after type coercion
    public MultiDistinctCount(Expression arg0, Expression... varArgs) {
        this(false, arg0, varArgs);
    }

    public MultiDistinctCount(boolean distinct, Expression arg0, Expression... varArgs) {
        this(false, ExpressionUtils.mergeArguments(arg0, varArgs));
    }

    private MultiDistinctCount(boolean distinct, List<Expression> children) {
        super("multi_distinct_count", false, new LinkedHashSet<>(children)
                .stream().collect(ImmutableList.toImmutableList()));
        if (super.children().size() > 1) {
            throw new AnalysisException("MultiDistinctCount's children size must be 1");
        }
    }

    /** constructor for withChildren and reuse signature */
    protected MultiDistinctCount(AggregateFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (getArgument(0).getDataType().toCatalogDataType().typeContainsSpatialType()) {
            throw new AnalysisException("multi_distinct_count does not support spatial arguments");
        }
    }

    @Override
    public void checkLegalityAfterRewrite() {
        checkLegalityBeforeTypeCoercion();
    }

    @Override
    public MultiDistinctCount withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1, "MultiDistinctCount's children size must be 1");
        return new MultiDistinctCount(getFunctionParams(false, children));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitMultiDistinctCount(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        // Direct JSON calls historically hash the JSONB bytes. Only offer this signature
        // for JSON itself, or the castable signature search could convert unsupported keys.
        return getArgumentType(0).isJsonType() ? JSON_SIGNATURES : SIGNATURES;
    }

    @Override
    public Expression resultForEmptyInput() {
        return new BigIntLiteral(0);
    }
}
