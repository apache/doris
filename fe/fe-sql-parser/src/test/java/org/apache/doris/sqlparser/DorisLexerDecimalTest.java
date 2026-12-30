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

import org.antlr.v4.runtime.RuleContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

class DorisLexerDecimalTest {
    @Test
    void boundsPredicateCallsPerValueRegardlessOfScale() {
        int rows = 128;
        for (int scale : new int[] {1, 7, 18, 38}) {
            String digits = "3".repeat(scale);
            String row = "(12." + digits + ", ." + digits + ", 1.2e+" + digits + ", 42.)";
            String sql = "INSERT INTO t VALUES " + row + ("," + row).repeat(rows - 1);
            CountingLexer lexer = new CountingLexer(sql);
            long numbers = lexer.getAllTokens().stream()
                    .filter(t -> t.getType() == DorisLexer.DECIMAL_VALUE || t.getType() == DorisLexer.EXPONENT_VALUE)
                    .count();
            Assertions.assertEquals(rows * 4, numbers);
            // One check per fraction, and at most one more for the exponent.
            Assertions.assertTrue(lexer.calls <= rows * 5,
                    () -> "scale=" + scale + ", predicate calls=" + lexer.calls);
        }
    }

    @Test
    void leavesOrdinaryDotsAndIntegersOnTheCachedPath() {
        CountingLexer lexer = new CountingLexer("SELECT db.tbl.col, 12345, ... FROM db.tbl");
        lexer.getAllTokens();
        Assertions.assertEquals(0, lexer.calls);
    }

    @Test
    void preservesDecimalAndIdentifierBoundaries() {
        assertTokens("12.00 .5 42. 1.e-6 .5E+02 1.2e3bd",
                "DECIMAL_VALUE:12.00", "DECIMAL_VALUE:.5", "DECIMAL_VALUE:42.",
                "EXPONENT_VALUE:1.e-6", "EXPONENT_VALUE:.5E+02", "BIGDECIMAL_LITERAL:1.2e3bd");
        assertTokens("2.3_ 2.33prefix .55d", "INTEGER_VALUE:2", "DOT:.", "IDENTIFIER:3_",
                "INTEGER_VALUE:2", "DOT:.", "IDENTIFIER:33prefix", "DOT:.", "IDENTIFIER:55d");
        assertTokens("1.0E 2.3e4X 2.3BD5", "INTEGER_VALUE:1", "DOT:.", "IDENTIFIER:0E",
                "INTEGER_VALUE:2", "DOT:.", "IDENTIFIER:3e4X", "INTEGER_VALUE:2", "DOT:.", "IDENTIFIER:3BD5");
        assertTokens("1.2.3 1..2 1.2中文", "DECIMAL_VALUE:1.2", "DECIMAL_VALUE:.3",
                "DECIMAL_VALUE:1.", "DECIMAL_VALUE:.2", "DECIMAL_VALUE:1.2", "IDENTIFIER:中文");
    }

    private static void assertTokens(String sql, String... expected) {
        DorisLexer lexer = new DorisSqlParser().newLexer(sql);
        lexer.isLeanTokenMode = true;
        Assertions.assertEquals(List.of(expected), lexer.getAllTokens().stream()
                .map(t -> DorisLexer.VOCABULARY.getSymbolicName(t.getType()) + ":" + t.getText())
                .collect(Collectors.toList()));
    }

    private static class CountingLexer extends DorisLexer {
        private int calls;

        CountingLexer(String sql) {
            super(CaseInsensitiveStream.fromString(sql));
        }

        @Override
        public boolean sempred(RuleContext ctx, int ruleIndex, int predIndex) {
            calls++;
            return super.sempred(ctx, ruleIndex, predIndex);
        }
    }
}
