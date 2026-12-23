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
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNotNullable;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.shape.BinaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.StringType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.List;

/**
 * ScalarFunction 'multi_match'.
 */
public class MultiMatch extends ScalarFunction
        implements BinaryExpression, ExplicitlyCastableSignature, AlwaysNotNullable {

    public static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(BooleanType.INSTANCE).varArgs(StringType.INSTANCE)
    );

    public MultiMatch(Expression ...varArgs) {
        super("multi_match", varArgs);
    }

    /** constructor for withChildren and reuse signature */
    private MultiMatch(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public MultiMatch withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() >= 3);
        return new MultiMatch(getFunctionParams(children));
    }

    @Override
    public List<DataType> expectedInputTypes() {
        List<DataType> types = new ArrayList<>(super.expectedInputTypes());
        // Preserve root slots so the BE can read their values indexes without a STRING cast.
        for (int i = 0; i < arity() - 2; i++) {
            if (Match.isVariantRootSlot(child(i))) {
                types.set(i, child(i).getDataType());
            }
        }
        return types;
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        for (int i = 0; i < arity() - 2; i++) {
            if (!Match.isVariantRootSlot(child(i))) {
                continue;
            }
            if (!Match.hasVariantValuesIndex(child(i))) {
                throw new AnalysisException("multi_match requires a values index on " + child(i).toSql());
            }
            Expression mode = child(arity() - 2);
            if (!(mode instanceof Literal)
                    || !ImmutableList.of("any", "all").contains(((Literal) mode).getStringValue())) {
                throw new AnalysisException("multi_match on VARIANT supports only 'any' and 'all'");
            }
            if (!child(arity() - 1).isConstant()) {
                throw new AnalysisException("multi_match on VARIANT requires a constant query");
            }
        }
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitMultiMatch(this, context);
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }
}
