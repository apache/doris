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

package org.apache.doris.nereids.trees.expressions.functions.combinator;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.trees.expressions.functions.CustomSignature;
import org.apache.doris.nereids.trees.expressions.functions.ExpressionTrait;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.DataType;

import java.util.List;

/**
 * Combinator interface which identify the expression is Combinator
 */
public interface Combinator extends ExpressionTrait {

    AggregateFunction getNestedFunction();

    /** Both _state and _combine take the inputs of the resolved nested aggregate. */
    interface StateProducer extends Combinator, CustomSignature {
        @Override
        default List<DataType> expectedInputTypes() {
            return getNestedFunction().expectedInputTypes();
        }

        @Override
        default FunctionSignature customSignature() {
            AggregateFunction nested = getNestedFunction();
            return nested.getSignature().withReturnType(AggStateType.fromAggregateFunction(nested));
        }

        @Override
        default FunctionSignature computeSignature(FunctionSignature signature) {
            // The nested aggregate has already applied its own precision rules.
            return signature;
        }
    }
}
