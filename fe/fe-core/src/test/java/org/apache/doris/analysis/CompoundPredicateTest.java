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

package org.apache.doris.analysis;

import org.apache.doris.persist.gson.GsonUtils;

import org.junit.Assert;
import org.junit.Test;

public class CompoundPredicateTest {
    private static Expr eq(String col) {
        return new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(null, col), new IntLiteral(1));
    }

    // A generated column's expression is printed and parsed again on every load, so its SQL
    // must keep the grouping parentheses after the FE reloads it from the image or edit log.
    @Test
    public void testToSqlKeepsParenthesesAfterSerde() {
        Expr[] exprs = {
                new CompoundPredicate(CompoundPredicate.Operator.AND, eq("a"),
                        new CompoundPredicate(CompoundPredicate.Operator.OR, eq("b"), eq("c"))),
                new CompoundPredicate(CompoundPredicate.Operator.NOT,
                        new CompoundPredicate(CompoundPredicate.Operator.OR, eq("a"), eq("b")), null),
        };
        for (Expr expr : exprs) {
            Expr read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(expr, Expr.class), Expr.class);
            Assert.assertEquals(expr.toSqlWithoutTbl(), read.toSqlWithoutTbl());
        }
    }
}
