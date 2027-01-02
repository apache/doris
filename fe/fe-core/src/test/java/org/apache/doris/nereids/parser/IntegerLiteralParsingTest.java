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

package org.apache.doris.nereids.parser;

import org.apache.doris.nereids.analyzer.UnboundInlineTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;

class IntegerLiteralParsingTest extends ParserTestBase {
    private final NereidsParser parser = new NereidsParser();

    @Test
    void chooseNarrowestSignedType() {
        check("0", TinyIntLiteral.class);
        check("-0", TinyIntLiteral.class);
        check("0000000000000000000000127", TinyIntLiteral.class);
        check("999999999999999999", BigIntLiteral.class);
        check("-999999999999999999", BigIntLiteral.class);
        check("1000000000000000000", BigIntLiteral.class);
        checkBoundary(8, TinyIntLiteral.class, SmallIntLiteral.class);
        checkBoundary(16, SmallIntLiteral.class, IntegerLiteral.class);
        checkBoundary(32, IntegerLiteral.class, BigIntLiteral.class);
        checkBoundary(64, BigIntLiteral.class, LargeIntLiteral.class);
        check("00009223372036854775808", LargeIntLiteral.class);
    }

    private void checkBoundary(int bits, Class<? extends Literal> narrow, Class<? extends Literal> wide) {
        BigInteger limit = BigInteger.ONE.shiftLeft(bits - 1);
        check(limit.negate().subtract(BigInteger.ONE).toString(), wide);
        check(limit.negate().toString(), narrow);
        check(limit.subtract(BigInteger.ONE).toString(), narrow);
        check(limit.toString(), wide);
    }

    @Test
    void preserveLargeIntRangeChecks() {
        BigInteger limit = BigInteger.ONE.shiftLeft(127);
        check(limit.negate().toString(), LargeIntLiteral.class);
        check(limit.subtract(BigInteger.ONE).toString(), LargeIntLiteral.class);
        for (String input : List.of(limit.toString(), limit.negate().subtract(BigInteger.ONE).toString())) {
            Assertions.assertThrows(AnalysisException.class, () -> parser.parseExpression(input));
            Assertions.assertThrows(AnalysisException.class, () -> insertValue(input));
        }
    }

    private void check(String input, Class<? extends Literal> type) {
        String expected = new BigInteger(input).toString();
        for (Expression expr : List.of(parser.parseExpression(input), insertValue(input),
                parser.parseExpression("k IN (" + input + ", 0)").child(1))) {
            Literal literal = Assertions.assertInstanceOf(type, expr, input);
            Assertions.assertEquals(expected, literal.getValue().toString(), input);
        }
    }

    private Expression insertValue(String input) {
        String sql = "INSERT INTO internal.db1.t VALUES (" + input + ")";
        InsertIntoTableCommand command = (InsertIntoTableCommand) parser.parseMultiple(sql).get(0).first;
        UnboundInlineTable table = (UnboundInlineTable) command.getLogicalQuery().child(0);
        return table.getConstantExprsList().get(0).get(0).child(0);
    }
}
