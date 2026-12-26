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
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * AggregateFunction 'counter_increase'.
 *
 * <p>{@code counter_increase(value, time)} is how much a counter grew over its samples, taken in
 * the order of time. A value lower than the previous one is a reset of the counter to zero, so it
 * counts in full: 100, 150, 20, 50 grew by 50 + 20 + 30 = 100.
 */
public class CounterIncrease extends NullableAggregateFunction
        implements ExplicitlyCastableSignature, NullIgnoringAggregateFunction {

    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(DoubleType.INSTANCE).args(DoubleType.INSTANCE, TimeStampTzType.WILDCARD),
            FunctionSignature.ret(DoubleType.INSTANCE).args(DoubleType.INSTANCE, TimeStampNsType.INSTANCE),
            FunctionSignature.ret(DoubleType.INSTANCE).args(DoubleType.INSTANCE, DateTimeV2Type.WILDCARD)
    );

    /**
     * constructor with 2 arguments.
     */
    public CounterIncrease(Expression value, Expression time) {
        this(false, value, time);
    }

    /**
     * constructor with 2 arguments.
     */
    public CounterIncrease(boolean distinct, Expression value, Expression time) {
        this(distinct, false, value, time);
    }

    public CounterIncrease(boolean distinct, boolean alwaysNullable, Expression value, Expression time) {
        super("counter_increase", distinct, alwaysNullable, value, time);
    }

    /** constructor for withChildren and reuse signature */
    private CounterIncrease(NullableAggregateFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (!getArgumentType(0).isNumericType()) {
            throw new AnalysisException("The value argument of " + getName() + " must be numeric");
        }
        if (!getArgumentType(1).isDateLikeType()) {
            throw new AnalysisException("The time argument of " + getName()
                    + " must be DATE, DATETIME, TIMESTAMP_NS or TIMESTAMPTZ");
        }
    }

    @Override
    public FunctionSignature computeSignature(FunctionSignature signature) {
        FunctionSignature functionSignature = super.computeSignature(signature);
        if (functionSignature.getArgType(1) instanceof DateV2Type) {
            return functionSignature.withArgumentTypes(functionSignature.hasVarArgs,
                    ImmutableList.of(functionSignature.getArgType(0), DateTimeV2Type.SYSTEM_DEFAULT));
        }
        return functionSignature;
    }

    /**
     * withDistinctAndChildren.
     */
    @Override
    public CounterIncrease withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == 2);
        return new CounterIncrease(getFunctionParams(distinct, children));
    }

    @Override
    public CounterIncrease withAlwaysNullable(boolean alwaysNullable) {
        return new CounterIncrease(getAlwaysNullableFunctionParams(alwaysNullable));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitCounterIncrease(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }
}
