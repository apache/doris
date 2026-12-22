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

package org.apache.doris.nereids.trees.expressions.functions.ai;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunctionParams;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * AI function 'AI_Filter'
 */
public class AIFilter extends AIFunction {
    public static final List<FunctionSignature> SIGNATURES = appendOptionSignatures(ImmutableList.of(
            FunctionSignature.ret(BooleanType.INSTANCE)
                    .args(StringType.INSTANCE, StringType.INSTANCE),
            FunctionSignature.ret(BooleanType.INSTANCE)
                    .args(VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT)
    ));

    /**
     * constructor with 1 argument.
     */
    public AIFilter(Expression arg) {
        super("ai_filter", new StringLiteral(getResourceName()), arg);
    }

    /**
     * constructor with 2 argument.
     */
    public AIFilter(Expression arg0, Expression arg1) {
        super("ai_filter", prependDefaultResourceForJsonOption(SIGNATURES, arg0, arg1));
    }

    public AIFilter(Expression resource, Expression text, Expression option) {
        super("ai_filter", resource, text, option);
    }

    private AIFilter(ScalarFunctionParams params) {
        super(params);
    }

    @Override
    public AIFilter withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == arity());
        return new AIFilter(getFunctionParams(children));
    }

    @Override
    public int getCoreArgsNum() {
        return 1;
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitAIFilter(this, context);
    }
}
