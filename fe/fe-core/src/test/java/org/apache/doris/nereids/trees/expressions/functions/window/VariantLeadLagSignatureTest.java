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

package org.apache.doris.nereids.trees.expressions.functions.window;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.types.VariantType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class VariantLeadLagSignatureTest {
    @Test
    void preservesVariantTypeWithNullDefault() {
        VariantType type = new VariantType(3);
        SlotReference slot = SlotReference.of("v", type);
        for (WindowFunction window : new WindowFunction[] {new Lag(slot), new Lead(slot)}) {
            FunctionSignature signature = window.getSignature();
            Assertions.assertTrue(signature.returnType.isVariantType());
            Assertions.assertTrue(signature.getArgType(0).isVariantType());
            Assertions.assertTrue(signature.getArgType(2).isVariantType());
            Assertions.assertEquals(type, window.getDataType());
        }
    }

    @Test
    void keepsStringSignatureForStringDefault() {
        SlotReference slot = SlotReference.of("v", VariantType.INSTANCE);
        BigIntLiteral offset = new BigIntLiteral(1L);
        StringLiteral defaultValue = new StringLiteral("fallback");
        for (WindowFunction window : new WindowFunction[] {
                new Lag(slot, offset, defaultValue), new Lead(slot, offset, defaultValue)}) {
            Assertions.assertTrue(window.getSignature().returnType.isStringLikeType());
        }
    }

    @Test
    void selectsVariantSignatureForNullInputWithVariantDefault() {
        SlotReference defaultValue = SlotReference.of("v", new VariantType(3));
        BigIntLiteral offset = new BigIntLiteral(1L);
        for (WindowFunction window : new WindowFunction[] {
                new Lag(NullLiteral.INSTANCE, offset, defaultValue),
                new Lead(NullLiteral.INSTANCE, offset, defaultValue)}) {
            Assertions.assertTrue(window.getSignature().returnType.isVariantType());
        }
    }
}
