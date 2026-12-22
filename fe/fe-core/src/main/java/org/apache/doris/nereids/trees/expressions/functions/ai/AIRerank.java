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
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunctionParams;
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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/** Rank documents by relevance to a query, preserving their original array indices. */
public class AIRerank extends AIFunction {
    public static final List<FunctionSignature> SIGNATURES;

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
            }
        }
        SIGNATURES = appendOptionSignatures(signatures.build());
    }

    public AIRerank(Expression query, Expression documents) {
        super("ai_rerank", new StringLiteral(getResourceName()), query, documents);
    }

    /** The documents array distinguishes the two three-argument forms. */
    public AIRerank(Expression arg0, Expression arg1, Expression arg2) {
        super("ai_rerank", resolveArrayArguments(arg0, arg1, arg2));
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
    public int getCoreArgsNum() {
        return 2;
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
        super.checkLegalityBeforeTypeCoercion();
    }

    private static boolean isInputType(DataType type) {
        return type.isStringLikeType() || type.isJsonType() || type.isNullType();
    }
}
