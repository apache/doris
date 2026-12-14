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
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.window.SupportWindowAnalytic;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** count agg function. */
public class Count extends NotNullableAggregateFunction
        implements ExplicitlyCastableSignature, SupportWindowAnalytic, RollUpTrait, SupportMultiDistinct,
        NullIgnoringAggregateFunction, FixedLengthAggregateState {

    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            // count(*)
            FunctionSignature.ret(BigIntType.INSTANCE).args(),
            FunctionSignature.ret(BigIntType.INSTANCE).varArgs(AnyDataType.INSTANCE_WITHOUT_INDEX)
    );

    private final boolean isStar;

    public Count() {
        super("count");
        this.isStar = true;
    }

    /**
     * this constructor use for COUNT(c1, c2) to get correct error msg.
     */
    public Count(Expression child, Expression... varArgs) {
        this(false, child, varArgs);
    }

    public Count(boolean distinct, Expression arg0, Expression... varArgs) {
        this(distinct, false, arg0, varArgs);
    }

    public Count(boolean distinct, boolean isSkew, Expression arg0, Expression... varArgs) {
        super("count", distinct, isSkew, ExpressionUtils.mergeArguments(arg0, varArgs));
        this.isStar = false;
    }

    /** constructor for withChildren and reuse signature */
    private Count(boolean isStar, AggregateFunctionParams functionParams) {
        super(functionParams);
        this.isStar = isStar;
    }

    public boolean isCountStar() {
        return isStar
                || children.isEmpty()
                || (children.size() == 1 && child(0) instanceof Literal && !child(0).isNullLiteral());
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        // for multiple exprs count must be qualified with distinct
        if (arity() > 1 && !distinct) {
            throw new AnalysisException("COUNT must have DISTINCT for multiple arguments: " + this.toSql());
        }
        if (distinct) {
            for (Expression argument : getArguments()) {
                checkSpatialDistinctArgument(argument);
            }
        }
    }

    @Override
    public void checkLegalityAfterRewrite() {
        // after rewrite, count(distinct bitmap_column) should be rewritten to bitmap_union_count(bitmap_column)
        for (Expression argument : getArguments()) {
            if (distinct) {
                checkDistinctArgument(argument, this);
            }
        }
    }

    static void checkDistinctArgument(Expression argument, Expression function) {
        checkSpatialDistinctArgument(argument);
        DataType argumentType = argument.getDataType();
        if (isUnsupportedDistinctArgument(argumentType)) {
            throwDistinctArgumentException(function);
        }
    }

    private static void checkSpatialDistinctArgument(Expression argument) {
        if (argument.getDataType().toCatalogDataType().typeContainsSpatialType()) {
            throw new AnalysisException("COUNT DISTINCT does not support spatial arguments");
        }
    }

    private static boolean isUnsupportedDistinctArgument(DataType argumentType) {
        return argumentType.isComplexType()
                || argumentType.isObjectType()
                || argumentType.isJsonType()
                || !argumentType.allowsKeyUse(DataType.KeyUse.GROUP_EQUALITY);
    }

    private static void throwDistinctArgumentException(Expression function) {
        throw new AnalysisException("COUNT DISTINCT could not process type " + function.toSql());
    }

    public boolean isStar() {
        return isStar;
    }

    @Override
    public boolean isConstant() {
        return false;
    }

    @Override
    protected List<DataType> intermediateTypes() {
        return ImmutableList.of(BigIntType.INSTANCE);
    }

    @Override
    public Count withDistinctAndChildren(boolean distinct, List<Expression> children) {
        return withAttribute(distinct, isSkew, children);
    }

    @Override
    public Expression withIsSkew(boolean isSkew) {
        return withAttribute(distinct, isSkew, children);
    }

    private Count withAttribute(boolean distinct, boolean isSkew, List<Expression> children) {
        if (children.isEmpty()) {
            if (distinct) {
                throw new AnalysisException("Can not count distinct empty arguments");
            }
        }
        return new Count(isStar, getFunctionParams(distinct, isSkew, children));
    }

    @Override
    public String computeToSql() {
        if (isStar) {
            return "count(*)";
        }
        return super.computeToSql();
    }

    @Override
    public String toString() {
        if (isStar) {
            return "count(*)";
        }
        return super.toString();
    }

    @Override
    public String toDigest() {
        if (isStar) {
            return "count(*)";
        }
        return super.toDigest();
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitCount(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }

    @Override
    public Function constructRollUp(Expression param, Expression... varParams) {
        if (this.isDistinct()) {
            return new BitmapUnionCount(param);
        } else {
            // sum0, not sum: count returns 0 on empty input while sum returns NULL
            return new Sum0(param);
        }
    }

    @Override
    public boolean canRollUp() {
        return true;
    }

    @Override
    public Expression resultForEmptyInput() {
        return new BigIntLiteral(0);
    }

    @Override
    public AggregateFunction convertToMultiDistinct() {
        MultiDistinctCount function = new MultiDistinctCount(getArgument(0),
                getArguments().subList(1, arity()).toArray(new Expression[0]));
        // Physical aggregate strategies can create this function after the analysis checks.
        function.checkLegalityBeforeTypeCoercion();
        return function;
    }
}
