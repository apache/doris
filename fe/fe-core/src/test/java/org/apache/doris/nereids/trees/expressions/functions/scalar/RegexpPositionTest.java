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

import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class RegexpPositionTest {

    @Test
    void testPropertiesAndWithChildren() {
        StringLiteral source = new StringLiteral("abc");
        StringLiteral pattern = new StringLiteral("b");

        RegexpPosition twoArgs = new RegexpPosition(source, pattern);
        Assertions.assertEquals("regexp_position", twoArgs.getName());
        Assertions.assertEquals(2, twoArgs.arity());
        Assertions.assertEquals(RegexpPosition.SIGNATURES, twoArgs.getSignatures());
        Assertions.assertFalse(twoArgs.nullable());
        Assertions.assertTrue(twoArgs.getDataType().isIntegralType());

        RegexpPosition rewritten = twoArgs.withChildren(
                ImmutableList.of(new StringLiteral("xyz"), new StringLiteral("z")));
        Assertions.assertNotSame(twoArgs, rewritten);
        Assertions.assertEquals(new StringLiteral("z"), rewritten.child(1));

        RegexpPosition threeArgs = new RegexpPosition(source, pattern, new IntegerLiteral(2));
        Assertions.assertEquals(3, threeArgs.arity());
        Assertions.assertEquals(source, threeArgs.child(0));
        Assertions.assertEquals(new IntegerLiteral(2), threeArgs.child(2));
        Assertions.assertFalse(threeArgs.nullable());
        RegexpPosition rewrittenThree = threeArgs.withChildren(
                ImmutableList.of(source, pattern, new IntegerLiteral(3)));
        Assertions.assertEquals(new IntegerLiteral(3), rewrittenThree.child(2));

        RegexpPosition fourArgs = new RegexpPosition(
                source, pattern, new IntegerLiteral(2), new IntegerLiteral(3));
        Assertions.assertEquals(4, fourArgs.arity());
        Assertions.assertEquals(new IntegerLiteral(3), fourArgs.child(3));
        Assertions.assertFalse(fourArgs.nullable());
        RegexpPosition rewrittenFour = fourArgs.withChildren(
                ImmutableList.of(source, pattern, new IntegerLiteral(1), new IntegerLiteral(1)));
        Assertions.assertEquals(new IntegerLiteral(1), rewrittenFour.child(2));
        Assertions.assertEquals(new IntegerLiteral(1), rewrittenFour.child(3));
    }

    @Test
    void testNullablePropagation() {
        StringLiteral source = new StringLiteral("abc");
        StringLiteral pattern = new StringLiteral("b");
        IntegerLiteral start = new IntegerLiteral(1);

        Assertions.assertTrue(new RegexpPosition(NullLiteral.INSTANCE, pattern).nullable());
        Assertions.assertTrue(new RegexpPosition(source, NullLiteral.INSTANCE).nullable());
        Assertions.assertTrue(new RegexpPosition(source, pattern, NullLiteral.INSTANCE).nullable());
        Assertions.assertTrue(new RegexpPosition(source, pattern, start, NullLiteral.INSTANCE).nullable());
    }

    @Test
    void testWithChildrenRejectsInvalidArity() {
        StringLiteral source = new StringLiteral("abc");
        RegexpPosition twoArgs = new RegexpPosition(source, new StringLiteral("b"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> twoArgs.withChildren(ImmutableList.of(source)));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> twoArgs.withChildren(ImmutableList.of(
                        source, new StringLiteral("b"), new IntegerLiteral(1),
                        new IntegerLiteral(1), new IntegerLiteral(1))));
    }

    @Test
    void testVisitorDispatch() {
        RegexpPosition regexpPosition = new RegexpPosition(
                new StringLiteral("abc"), new StringLiteral("b"));
        ExpressionVisitor<String, Void> visitor = new ExpressionVisitor<String, Void>() {
            @Override
            public String visit(Expression expression, Void context) {
                return "expression";
            }

            @Override
            public String visitRegexpPosition(RegexpPosition function, Void context) {
                return function.getName();
            }
        };

        Assertions.assertEquals("regexp_position", regexpPosition.accept(visitor, null));
    }
}
