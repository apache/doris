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

import org.apache.doris.catalog.AIResource;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunctionParams;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * AI function 'Embed'
 */
public class Embed extends AIFunction {
    public static final List<FunctionSignature> SIGNATURES = appendOptionSignatures(ImmutableList.of(
            FunctionSignature.ret(ArrayType.of(FloatType.INSTANCE))
                    .args(StringType.INSTANCE, StringType.INSTANCE),
            FunctionSignature.ret(ArrayType.of(FloatType.INSTANCE))
                    .args(VarcharType.SYSTEM_DEFAULT, VarcharType.SYSTEM_DEFAULT),
            FunctionSignature.ret(ArrayType.of(FloatType.INSTANCE))
                    .args(StringType.INSTANCE, JsonType.INSTANCE),
            FunctionSignature.ret(ArrayType.of(FloatType.INSTANCE))
                    .args(VarcharType.SYSTEM_DEFAULT, JsonType.INSTANCE),
            FunctionSignature.ret(ArrayType.of(FloatType.INSTANCE))
                    .args(StringType.INSTANCE, ArrayType.of(JsonType.INSTANCE)),
            FunctionSignature.ret(ArrayType.of(FloatType.INSTANCE))
                    .args(VarcharType.SYSTEM_DEFAULT, ArrayType.of(JsonType.INSTANCE))
    ));

    /**
     * constructor with 1 argument.
     */
    public Embed(Expression arg) {
        this(new StringLiteral(getResourceName()), arg);
    }

    /**
     * constructor with 2 argument.
     */
    public Embed(Expression arg0, Expression arg1) {
        super("embed", prependDefaultResourceForJsonOption(SIGNATURES, arg0, arg1));
    }

    public Embed(Expression resource, Expression input, Expression option) {
        super("embed", resource, input, option);
    }

    private Embed(ScalarFunctionParams params) {
        super(params);
    }

    @Override
    public Embed withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == arity());
        return new Embed(getFunctionParams(children));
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
        return visitor.visitEmbed(this, context);
    }

    @Override
    protected void validateAIResource(AIResource aiResource) {
        DataType argType = getArgument(1).getDataType();
        boolean isMultimodal = argType.isJsonType()
                || (argType.isArrayType() && ((ArrayType) argType).getItemType().isJsonType());
        boolean hasSupportedProperties = aiResource.hasCompleteEmbedProperties()
                || aiResource.hasCompleteGeneralProperties()
                || (isMultimodal && aiResource.hasCompleteMultimodalEmbedProperties());
        if (!hasSupportedProperties) {
            throw new AnalysisException("AI resource '" + aiResource.getName()
                    + "' does not have properties required by EMBED");
        }
    }

}
