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
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class AIMaskTest {

    @Test
    void testThreeArgumentLabelsMustBeArray() {
        boolean hasThreeArgumentSignature = false;
        for (FunctionSignature signature : AIMask.SIGNATURES) {
            if (signature.arity != 3) {
                continue;
            }
            hasThreeArgumentSignature = true;
            Assertions.assertInstanceOf(ArrayType.class, signature.getArgType(2),
                    "AI_MASK labels must be an array: " + signature);
            ArrayType labelsType = (ArrayType) signature.getArgType(2);
            Assertions.assertTrue(labelsType.getItemType() instanceof StringType
                            || labelsType.getItemType() instanceof VarcharType,
                    "AI_MASK labels must be an array of strings: " + signature);
        }
        Assertions.assertTrue(hasThreeArgumentSignature,
                "AI_MASK must provide a three-argument signature with an explicit resource");
    }
}
