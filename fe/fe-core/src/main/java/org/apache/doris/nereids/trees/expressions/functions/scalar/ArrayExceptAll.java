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

package org.apache.doris.nereids.trees.expressions.functions.scalar;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.PropagateNullable;
import org.apache.doris.nereids.trees.expressions.shape.BinaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.coercion.AnyDataType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/** Scalar function array_except_all. */
public class ArrayExceptAll extends ScalarFunction implements ExplicitlyCastableSignature,
        BinaryExpression, PropagateNullable {

    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.retArgType(0)
                    .args(ArrayType.of(new AnyDataType(0)), ArrayType.of(new AnyDataType(0)))
    );

    public ArrayExceptAll(Expression arg0, Expression arg1) {
        super("array_except_all", arg0, arg1);
    }

    private ArrayExceptAll(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public ArrayExceptAll withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 2);
        return new ArrayExceptAll(getFunctionParams(children));
    }

    /**
     * Returns whether {@code array_except_all} supports elements of the given data type.
     */
    public static boolean supportsElementType(DataType itemType) {
        return ArrayFunctionUtils.isSupportedByArrayEqualityFunctions(itemType);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        for (Expression argument : getArguments()) {
            DataType argumentType = argument.getDataType();
            if (!argumentType.isArrayType()) {
                continue;
            }
            DataType itemType = ((ArrayType) argumentType).getItemType();
            if (!supportsElementType(itemType)) {
                throw new AnalysisException("array_except_all does not support element type " + itemType.toSql());
            }
        }
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitArrayExceptAll(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }
}
