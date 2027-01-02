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

package org.apache.doris.sqlparser;

import org.apache.doris.nereids.DorisLexer;
import org.apache.doris.nereids.parser.CaseInsensitiveStream;

import org.antlr.v4.runtime.Token;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class DorisPlainDecimalTest {
    @Test
    void keepQualifiedNamesOnTheRegularPath() {
        DorisSqlParser parser = new DorisSqlParser();
        Assertions.assertFalse(parser.newLexer("SELECT db1.t2.c3 FROM db1.t2").getInterpreter()
                instanceof DecimalLexerATNSimulator);
        DorisLexer lexer = parser.newLexer("12.340");
        Assertions.assertInstanceOf(DecimalLexerATNSimulator.class, lexer.getInterpreter());
        Assertions.assertEquals(DorisLexer.DECIMAL_VALUE, lexer.nextToken().getType());
        Assertions.assertEquals("12.340", lexer.getText());
    }

    @Test
    void preserveTokenBoundariesAndPositions() {
        for (String value : List.of("0.0", "001.2000", "-0.012", ".125", "1.", "1.2e-3", "1.0E+9",
                "1.e4", "1.2e", "1.23BD", "1.2abc", "1.2_", "1.2.3", "1..2", "1.2$", "1.2中文",
                "12.3/* c */+2", "1.2-- comment\n", "1.0/2.0", "1.0<=3.5", "'12.34'", "`1.23`")) {
            compare("SELECT 9.1, " + value + ", 42.0 FROM db1.t2");
        }
        compare("INSERT INTO t VALUES (0.5, -1.25),\n (3.0, 2.00)");
        compare("SELECT '😀', 10.50, '甲乙'\nFROM t WHERE k IN (0.1, 2.3, 4.50)");
        compare("1.00");
    }

    private void compare(String sql) {
        for (boolean lean : List.of(false, true)) {
            DorisLexer expected = new DorisLexer(CaseInsensitiveStream.fromString(sql));
            DorisLexer actual = new DorisSqlParser().newLexer(sql);
            expected.isLeanTokenMode = lean;
            actual.isLeanTokenMode = lean;
            for (int pass = 0; pass < 2; pass++) {
                expected.reset();
                actual.reset();
                Token left;
                do {
                    left = expected.nextToken();
                    Token right = actual.nextToken();
                    Assertions.assertEquals(left.getType(), right.getType(), sql);
                    Assertions.assertEquals(left.getText(), right.getText(), sql);
                    Assertions.assertEquals(left.getStartIndex(), right.getStartIndex(), sql);
                    Assertions.assertEquals(left.getStopIndex(), right.getStopIndex(), sql);
                    Assertions.assertEquals(left.getLine(), right.getLine(), sql);
                    Assertions.assertEquals(left.getCharPositionInLine(), right.getCharPositionInLine(), sql);
                    Assertions.assertEquals(left.getChannel(), right.getChannel(), sql);
                } while (left.getType() != Token.EOF);
            }
        }
    }
}
