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

import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.Lexer;
import org.antlr.v4.runtime.atn.LexerATNSimulator;

/** Recognize ordinary decimals without recomputing predicate-dependent lexer transitions. */
class DecimalLexerATNSimulator extends LexerATNSimulator {
    DecimalLexerATNSimulator(DorisLexer lexer) {
        super(lexer, lexer.getATN(), lexer.getInterpreter().decisionToDFA,
                lexer.getInterpreter().getSharedContextCache());
    }

    // Avoid installing a second simulator for queries that only have qualified names.
    static boolean hasDecimalCandidate(String sql) {
        for (int i = sql.indexOf('.', 1); i >= 0 && i + 1 < sql.length(); i = sql.indexOf('.', i + 1)) {
            if (digit(sql.charAt(i - 1)) && digit(sql.charAt(i + 1))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public int match(CharStream input, int mode) {
        if (mode == Lexer.DEFAULT_MODE && digit(input.LA(1))) {
            int length = decimalLength(input);
            if (length > 0) {
                // The matched span contains only ASCII digits and one dot, with no line breaks.
                startIndex = input.index();
                input.seek(startIndex + length);
                charPositionInLine += length;
                return DorisLexer.DECIMAL_VALUE;
            }
        }
        return super.match(input, mode);
    }

    // Look ahead without consuming input. Leave exponents, suffixes and ambiguous boundaries to ANTLR.
    private static int decimalLength(CharStream input) {
        int i = 2;
        while (digit(input.LA(i))) {
            i++;
        }
        if (input.LA(i) != '.' || !digit(input.LA(i + 1))) {
            return 0;
        }
        i += 2;
        int next = input.LA(i);
        while (digit(next)) {
            next = input.LA(++i);
        }
        return next == CharStream.EOF || ",) \n\r\t;=<>!*+-/".indexOf(next) >= 0 ? i - 1 : 0;
    }

    private static boolean digit(int c) {
        return c >= '0' && c <= '9';
    }
}
