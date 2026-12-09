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

package org.apache.doris.nereids.trees.expressions.functions;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.types.ArrayType;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** Standard lambda parameter binding contracts used by builtin higher-order functions. */
public final class LambdaBindingSpecs {

    public static final LambdaBindingSpec ARRAY_ZIP = LambdaBindingSpecs::bindArrayZip;
    public static final LambdaBindingSpec ARRAY_COMPARATOR = LambdaBindingSpecs::bindArrayComparator;

    private LambdaBindingSpecs() {
    }

    private static LambdaBinding bindArrayZip(
            String functionName, Lambda lambda, List<Expression> inputs) {
        if (inputs.size() != lambda.getLambdaArgumentNames().size()) {
            throw new AnalysisException(String.format(
                    "lambda %s arguments' size is not equal parameters' size", lambda.toSql()));
        }
        ImmutableList.Builder<ArrayItemReference> arguments = ImmutableList.builderWithExpectedSize(inputs.size());
        for (int i = 0; i < inputs.size(); i++) {
            Expression input = inputs.get(i);
            requireArrayInput(input);
            arguments.add(new ArrayItemReference(lambda.getLambdaArgumentName(i), input));
        }
        return new ArrayLambdaBinding(lambda, arguments.build());
    }

    private static LambdaBinding bindArrayComparator(
            String functionName, Lambda lambda, List<Expression> inputs) {
        if (inputs.size() != 1 || lambda.getLambdaArgumentNames().size() != 2) {
            throw new AnalysisException("the lambda must be a binary comparator lambda");
        }
        Expression input = inputs.get(0);
        requireArrayInput(input);
        return new ArrayLambdaBinding(lambda, ImmutableList.of(
                new ArrayItemReference(lambda.getLambdaArgumentName(0), input),
                new ArrayItemReference(lambda.getLambdaArgumentName(1), input)));
    }

    private static void requireArrayInput(Expression input) {
        if (!(input.getDataType() instanceof ArrayType)) {
            throw new AnalysisException(String.format("lambda argument must be array but is %s", input));
        }
    }

    private static final class ArrayLambdaBinding implements LambdaBinding {
        private final Lambda lambda;
        private final List<ArrayItemReference> arguments;
        private final List<Slot> analysisSlots;

        private ArrayLambdaBinding(Lambda lambda, List<ArrayItemReference> arguments) {
            this.lambda = lambda;
            this.arguments = arguments;
            this.analysisSlots = arguments.stream()
                    .map(ArrayItemReference::toSlot)
                    .collect(ImmutableList.toImmutableList());
        }

        @Override
        public List<Slot> getAnalysisSlots() {
            return analysisSlots;
        }

        @Override
        public Lambda close(Expression analyzedBody) {
            return lambda.withLambdaFunctionArguments(analyzedBody, arguments);
        }
    }
}
