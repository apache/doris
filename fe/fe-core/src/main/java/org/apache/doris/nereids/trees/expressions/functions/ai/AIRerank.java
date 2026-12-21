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
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunctionParams;
import org.apache.doris.nereids.trees.expressions.literal.JsonLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/** Rank documents by relevance to a query, preserving their original array indices. */
public class AIRerank extends AIFunction {
    public static final List<FunctionSignature> SIGNATURES;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final ArrayType RESULT = ArrayType.of(new StructType(ImmutableList.of(
            new StructField("index", IntegerType.INSTANCE, true, ""),
            new StructField("relevance_score", DoubleType.INSTANCE, true, ""))));

    static {
        ImmutableList.Builder<FunctionSignature> signatures = ImmutableList.builder();
        List<DataType> types = ImmutableList.of(StringType.INSTANCE, VarcharType.SYSTEM_DEFAULT, JsonType.INSTANCE);
        for (DataType query : types) {
            for (DataType item : types) {
                ArrayType documents = ArrayType.of(item);
                signatures.add(FunctionSignature.ret(RESULT).args(StringType.INSTANCE, query, documents));
                signatures.add(FunctionSignature.ret(RESULT)
                        .args(StringType.INSTANCE, query, documents, JsonType.INSTANCE));
            }
        }
        SIGNATURES = signatures.build();
    }

    public AIRerank(Expression query, Expression documents) {
        super("ai_rerank", new StringLiteral(getResourceName()), query, documents);
    }

    /** The documents array distinguishes the two three-argument forms. */
    public AIRerank(Expression arg0, Expression arg1, Expression arg2) {
        super("ai_rerank", arg1.getDataType().isArrayType()
                || (arg1.getDataType().isNullType()
                        && (arg2.getDataType().isJsonType() || arg2.getDataType().isStringLikeType()))
                ? new Expression[] {new StringLiteral(getResourceName()), arg0, arg1, arg2}
                : new Expression[] {arg0, arg1, arg2});
    }

    public AIRerank(Expression resource, Expression query, Expression documents, Expression option) {
        super("ai_rerank", resource, query, documents, option);
    }

    private AIRerank(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public AIRerank withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == arity());
        return new AIRerank(getFunctionParams(children));
    }

    @Override
    public int getMaxArgsNum() {
        return 4;
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitAIRerank(this, context);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        DataType query = getArgument(1).getDataType();
        DataType documents = getArgument(2).getDataType();
        if (!isInputType(query) || !(documents.isNullType()
                || (documents instanceof ArrayType && isInputType(((ArrayType) documents).getItemType())))) {
            throw new AnalysisException("ai_rerank requires a STRING or JSON query and an array of STRING or JSON");
        }
        if (arity() == 4) {
            checkOption(getArgument(3));
        }
        checkRerankResource();
    }

    private static boolean isInputType(DataType type) {
        return type.isStringLikeType() || type.isJsonType() || type.isNullType();
    }

    private static void checkOption(Expression option) {
        if (option instanceof Cast && option.getDataType().isJsonType()) {
            option = option.child(0);
        }
        option = ExpressionUtils.foldConstantArgument(option);
        if (option instanceof NullLiteral) {
            return;
        }
        if (!(option instanceof JsonLiteral || option instanceof StringLikeLiteral)) {
            throw new AnalysisException("ai_rerank option must be a literal JSON object");
        }
        try {
            if (!MAPPER.readTree(((Literal) option).getStringValue()).isObject()) {
                throw new AnalysisException("ai_rerank option must be a JSON object");
            }
        } catch (JsonProcessingException e) {
            throw new AnalysisException("Invalid ai_rerank option JSON", e);
        }
    }

    @Override
    public void checkLegalityAfterRewrite() {
        if (arity() == 4) {
            checkOption(getArgument(3));
        }
        checkRerankResource();
    }

    private void checkRerankResource() {
        Expression resource = ExpressionUtils.foldConstantArgument(getArgument(0));
        if (resource instanceof NullLiteral) {
            return;
        }
        if (!resource.getDataType().isStringLikeType()) {
            throw new AnalysisException("ai_rerank resource name must be a STRING literal");
        }
        checkResource(resource);
    }
}
