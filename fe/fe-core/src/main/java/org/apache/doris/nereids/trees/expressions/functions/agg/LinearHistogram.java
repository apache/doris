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
import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.SearchSignature;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.types.coercion.PrimitiveType;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * AggregateFunction 'linear_histogram'.
 */
public class LinearHistogram extends NotNullableAggregateFunction
        implements ExplicitlyCastableSignature, NullIgnoringAggregateFunction {

    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(VarcharType.SYSTEM_DEFAULT)
                .args(AnyDataType.INSTANCE_WITHOUT_INDEX, AnyDataType.INSTANCE_WITHOUT_INDEX),
            FunctionSignature.ret(VarcharType.SYSTEM_DEFAULT)
                .args(AnyDataType.INSTANCE_WITHOUT_INDEX, AnyDataType.INSTANCE_WITHOUT_INDEX,
                        AnyDataType.INSTANCE_WITHOUT_INDEX)
    );

    public LinearHistogram(Expression arg0, Expression arg1) {
        super("linear_histogram", arg0, arg1);
    }

    public LinearHistogram(Expression arg0, Expression arg1, Expression arg2) {
        super("linear_histogram", arg0, arg1, arg2);
    }

    public LinearHistogram(boolean distinct, Expression arg0, Expression arg1) {
        super("linear_histogram", distinct, arg0, arg1);
    }

    public LinearHistogram(boolean distinct, Expression arg0, Expression arg1, Expression arg2) {
        super("linear_histogram", distinct, arg0, arg1, arg2);
    }

    /** constructor for withChildren and reuse signature */
    private LinearHistogram(AggregateFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (!(getArgument(0).getDataType() instanceof PrimitiveType)) {
            SearchSignature.throwCanNotFoundFunctionException(this.getName(), getArguments());
        }
        // Exact aggregate states cannot be exchanged with the old DOUBLE-only implementation.
        if (Config.be_exec_version < Config.TYPED_LINEAR_HISTOGRAM_MIN_BE_EXEC_VERSION) {
            throw new AnalysisException("LINEAR_HISTOGRAM requires BE execution version "
                    + Config.TYPED_LINEAR_HISTOGRAM_MIN_BE_EXEC_VERSION + " or later");
        }
    }

    @Override
    public FunctionSignature computeSignature(FunctionSignature signature) {
        // Default precision promotion unifies DECIMAL inputs, e.g. width 0.1 and offset 0.05.
        // Each position must instead retain its own result type; untyped NULL needs a numeric
        // carrier so the backend's null-ignoring wrapper can handle it.
        return signature.withArgumentTypes(getArguments(), (index, targetType, argument) -> {
            if (!(targetType instanceof AnyDataType)) {
                return targetType;
            }
            return argument.getDataType().isNullType() ? IntegerType.INSTANCE : argument.getDataType();
        });
    }

    @Override
    public AggregateFunction withDistinctAndChildren(boolean distinct, List<Expression> children) {
        return new LinearHistogram(getFunctionParams(distinct, children));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitLinearHistogram(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        // Keep the old DOUBLE conversion for nonnumeric widths/offsets such as '0.1',
        // without casting a neighboring numeric parameter (e.g. DECIMAL offset 0.05).
        FunctionSignature signature = SIGNATURES.get(arity() - 2);
        return ImmutableList.of(signature.withArgumentTypes(getArguments(), (index, targetType, argument) ->
                index == 0 || argument.getDataType().isNumericType() || argument.getDataType().isBooleanType()
                        || argument.getDataType().isNullType() ? targetType : DoubleType.INSTANCE));
    }

    @Override
    public Expression resultForEmptyInput() {
        return new VarcharLiteral("{\"num_buckets\":0,\"buckets\":[]}");
    }
}
