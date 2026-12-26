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
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.VarcharType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Verifies CustomSignature functions that coerce string literals widen the common type
 * when a literal exceeds the candidate CHAR/VARCHAR width instead of truncating it.
 */
public class CharacterLiteralWideningTest {

    @Test
    public void testCoalesceAllStringLiteralsWiden() {
        Coalesce twoArgs = new Coalesce(new VarcharLiteral("ab"), new VarcharLiteral("abcdef"));
        Assertions.assertEquals(StringType.INSTANCE, twoArgs.customSignature().returnType);

        Coalesce threeArgs = new Coalesce(
                new VarcharLiteral("ab"), new VarcharLiteral("cd"), new VarcharLiteral("abcdef"));
        Assertions.assertEquals(StringType.INSTANCE, threeArgs.customSignature().returnType);
    }

    @Test
    public void testCoalesceExprAndLongerLiteralWiden() {
        Expression varcharExpr = new Cast(new IntegerLiteral(1), VarcharType.createVarcharType(4));
        Coalesce varcharFn = new Coalesce(varcharExpr, new VarcharLiteral("2026-10-22"));
        Assertions.assertEquals(StringType.INSTANCE, varcharFn.customSignature().returnType);

        Expression charExpr = new Cast(new IntegerLiteral(1), CharType.createCharType(2));
        Coalesce charFn = new Coalesce(charExpr, new VarcharLiteral("abcdef"));
        Assertions.assertEquals(StringType.INSTANCE, charFn.customSignature().returnType);

        Expression utf8OverflowExpr = new Cast(new IntegerLiteral(1), VarcharType.createVarcharType(4));
        Coalesce utf8Fn = new Coalesce(utf8OverflowExpr, new VarcharLiteral("你好", 6));
        Assertions.assertEquals(StringType.INSTANCE, utf8Fn.customSignature().returnType);
    }

    @Test
    public void testCoalesceLiteralPreservesTypeWhenItFits() {
        Coalesce numericFn = new Coalesce(new IntegerLiteral(1), new VarcharLiteral("2"));
        FunctionSignature numericSig = numericFn.customSignature();
        Assertions.assertEquals(IntegerType.INSTANCE, numericSig.returnType);

        Expression varchar10Expr = new Cast(new IntegerLiteral(1), VarcharType.createVarcharType(10));
        Coalesce fittingExprFn = new Coalesce(varchar10Expr, new VarcharLiteral("2026-10-22"));
        Assertions.assertEquals(VarcharType.createVarcharType(10), fittingExprFn.customSignature().returnType);

        Coalesce fittingLiteralsFn = new Coalesce(new VarcharLiteral("ab"), new VarcharLiteral("cd"));
        Assertions.assertEquals(VarcharType.createVarcharType(2), fittingLiteralsFn.customSignature().returnType);
    }

    @Test
    public void testGreatestWiden() {
        Greatest literalFn = new Greatest(new VarcharLiteral("ab"), new VarcharLiteral("abcdef"));
        Assertions.assertEquals(StringType.INSTANCE, literalFn.customSignature().returnType);

        Expression varcharExpr = new Cast(new IntegerLiteral(1), VarcharType.createVarcharType(4));
        Greatest exprFn = new Greatest(varcharExpr, new VarcharLiteral("2026-10-22"));
        Assertions.assertEquals(StringType.INSTANCE, exprFn.customSignature().returnType);

        Greatest numericFn = new Greatest(new IntegerLiteral(1), new VarcharLiteral("2"));
        Assertions.assertEquals(IntegerType.INSTANCE, numericFn.customSignature().returnType);
    }

    @Test
    public void testLeastWiden() {
        Least literalFn = new Least(new VarcharLiteral("ab"), new VarcharLiteral("abcdef"));
        Assertions.assertEquals(StringType.INSTANCE, literalFn.customSignature().returnType);

        Expression varcharExpr = new Cast(new IntegerLiteral(1), VarcharType.createVarcharType(4));
        Least exprFn = new Least(varcharExpr, new VarcharLiteral("2026-10-22"));
        Assertions.assertEquals(StringType.INSTANCE, exprFn.customSignature().returnType);

        Least numericFn = new Least(new IntegerLiteral(1), new VarcharLiteral("2"));
        Assertions.assertEquals(IntegerType.INSTANCE, numericFn.customSignature().returnType);
    }
}
