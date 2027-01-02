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
import org.antlr.v4.runtime.atn.LexerATNSimulator;
import org.antlr.v4.runtime.dfa.DFAState;

/** Reuse ANTLR's ASCII transitions for ordinary characters inside quoted strings. */
class DorisLexerATNSimulator extends LexerATNSimulator {
    private boolean quotedString;

    DorisLexerATNSimulator(DorisLexer lexer) {
        super(lexer, lexer.getATN(), lexer.getInterpreter().decisionToDFA,
                lexer.getInterpreter().getSharedContextCache());
    }

    @Override
    public int match(CharStream input, int mode) {
        int first = input.LA(1);
        quotedString = first == '\'' || first == '"';
        return super.match(input, mode);
    }

    @Override
    protected DFAState computeTargetState(CharStream input, DFAState state, int symbol) {
        // ANTLR only caches edges up to MAX_DFA_EDGE. STRING_LITERAL distinguishes quotes and
        // backslashes, but a space and a non-ASCII character always take the same edge. Only
        // substitute the transition key: ANTLR still consumes the original code point.
        if (quotedString && symbol > MAX_DFA_EDGE) {
            DFAState target = getExistingTargetState(state, ' ');
            return target != null ? target : super.computeTargetState(input, state, ' ');
        }
        return super.computeTargetState(input, state, symbol);
    }
}
