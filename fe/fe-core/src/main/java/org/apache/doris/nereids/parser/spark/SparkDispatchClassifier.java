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

package org.apache.doris.nereids.parser.spark;

import org.apache.doris.nereids.parser.CaseInsensitiveStream;
import org.apache.doris.nereids.parser.spark.parser.SqlBaseLexer;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;

import java.util.List;
import java.util.Set;

/**
 * Query-only gating classifier for the SPARK dialect. Returns {@link SparkDispatch#SPARK_QUERY}
 * when the payload must be handled by the Spark dialect converter, and {@link SparkDispatch#NATIVE}
 * when it is safe for the native Doris parser.
 *
 * <p>A query must never be executed with Doris semantics, so a batch routes to Spark when any
 * top-level segment is a query; the single-statement converter then rejects such batches
 * fail-closed. Malformed input that cannot be lexed cleanly also routes to Spark and fails
 * closed. The one exception is a bare {@code @}: MySQL variable references are driver
 * housekeeping and can never be valid Spark SQL.
 *
 * <p>Structural decisions use the real lexer's token types. Semicolons and parentheses inside
 * strings, backquoted identifiers, or comments therefore cannot affect statement classification.
 */
public final class SparkDispatchClassifier {
    // Leading keywords that begin a Spark query at statement level (SqlBase grammar). Supported
    // INSERT INTO ... SELECT statements are classified separately; other statements are native.
    private static final Set<Integer> SPARK_QUERY_STARTER_TOKENS = ImmutableSet.of(
            SqlBaseLexer.SELECT, SqlBaseLexer.FROM, SqlBaseLexer.TABLE,
            SqlBaseLexer.VALUES, SqlBaseLexer.MAP, SqlBaseLexer.REDUCE);
    // Non-query statement keywords that may legally follow a WITH ... CTE envelope.
    private static final Set<Integer> WITH_NON_QUERY_FOLLOWER_TOKENS = ImmutableSet.of(
            SqlBaseLexer.INSERT, SqlBaseLexer.UPDATE, SqlBaseLexer.DELETE,
            SqlBaseLexer.MERGE, SqlBaseLexer.CREATE, SqlBaseLexer.REPLACE);
    // Spark explain modifiers; an EXPLAIN carrying one still routes to the converter so it can be
    // rejected fail-closed (Doris has no equivalent explain level), never silently native-parsed.
    private static final Set<Integer> EXPLAIN_MODIFIER_TOKENS = ImmutableSet.of(
            SqlBaseLexer.LOGICAL, SqlBaseLexer.FORMATTED, SqlBaseLexer.EXTENDED,
            SqlBaseLexer.CODEGEN, SqlBaseLexer.COST);

    private SparkDispatchClassifier() {
    }

    /** Routing decision for a payload under sql_dialect=spark. */
    public enum SparkDispatch {
        SPARK_QUERY,
        NATIVE
    }

    /** Classifies one sql payload: native only when every top-level segment is native. */
    public static SparkDispatch classify(String sql) {
        if (sql == null) {
            return SparkDispatch.NATIVE;
        }
        SparkLexResult lex = lexSparkTokens(sql);
        if (lex == null) {
            return SparkDispatch.SPARK_QUERY;
        }
        List<Token> tokens = lex.tokens;
        if (tokens.isEmpty()) {
            return SparkDispatch.NATIVE;
        }
        if (!lex.clean) {
            return containsBareAtToken(tokens) ? SparkDispatch.NATIVE : SparkDispatch.SPARK_QUERY;
        }
        // A batch is native only when every top-level segment is native. Any query segment
        // routes the whole batch to the single-statement converter, which rejects it
        // fail-closed instead of letting the query run with Doris semantics.
        for (List<Token> segment : splitTopLevelSegments(tokens)) {
            if (!segment.isEmpty() && classifySegment(segment) == SparkDispatch.SPARK_QUERY) {
                return SparkDispatch.SPARK_QUERY;
            }
        }
        return SparkDispatch.NATIVE;
    }

    /** Classifies one semicolon-free segment: Spark query vs native Doris statement. */
    private static SparkDispatch classifySegment(List<Token> tokens) {
        Token firstToken = tokens.get(0);
        int firstTokenType = firstToken.getType();
        if (firstTokenType == SqlBaseLexer.LEFT_PAREN) {
            return SparkDispatch.SPARK_QUERY;
        }
        if (firstTokenType == SqlBaseLexer.WITH) {
            return classifyAfterCteEnvelope(tokens, 0);
        }
        if (firstTokenType == SqlBaseLexer.EXPLAIN) {
            return classifyAfterExplain(tokens, 0);
        }
        if (firstTokenType == SqlBaseLexer.INSERT) {
            return classifyInsertIntoSelect(tokens, 0);
        }
        return SPARK_QUERY_STARTER_TOKENS.contains(firstTokenType)
                ? SparkDispatch.SPARK_QUERY : SparkDispatch.NATIVE;
    }

    /** Splits a cleanly lexed token stream at top-level semicolons; segments may be empty. */
    private static List<List<Token>> splitTopLevelSegments(List<Token> tokens) {
        List<List<Token>> segments = Lists.newArrayList();
        int depth = 0;
        int segmentStart = 0;
        for (int i = 0; i < tokens.size(); i++) {
            int tokenType = tokens.get(i).getType();
            if (tokenType == SqlBaseLexer.LEFT_PAREN) {
                depth++;
            } else if (tokenType == SqlBaseLexer.RIGHT_PAREN) {
                depth = Math.max(0, depth - 1);
            } else if (tokenType == SqlBaseLexer.SEMICOLON && depth == 0) {
                segments.add(tokens.subList(segmentStart, i));
                segmentStart = i + 1;
            }
        }
        segments.add(tokens.subList(segmentStart, tokens.size()));
        return segments;
    }

    /** Lexes Spark SQL once, retaining partial tokens when the input cannot be cleanly lexed. */
    private static SparkLexResult lexSparkTokens(String sql) {
        try {
            SqlBaseLexer lexer = new SqlBaseLexer(CaseInsensitiveStream.fromString(sql));
            lexer.has_unclosed_bracketed_comment = false;
            boolean[] hasLexerError = {false};
            lexer.removeErrorListeners();
            lexer.addErrorListener(new BaseErrorListener() {
                @Override
                public void syntaxError(Recognizer<?, ?> recognizer, Object offendingSymbol,
                        int line, int charPositionInLine, String msg, RecognitionException exception) {
                    hasLexerError[0] = true;
                }
            });

            List<Token> tokens = Lists.newArrayList();
            boolean hasUnrecognizedToken = false;
            for (Token token = lexer.nextToken(); token.getType() != Token.EOF; token = lexer.nextToken()) {
                if (token.getType() == SqlBaseLexer.UNRECOGNIZED) {
                    hasUnrecognizedToken = true;
                }
                if (token.getChannel() == Token.DEFAULT_CHANNEL) {
                    tokens.add(token);
                }
            }
            boolean clean = !hasLexerError[0] && !hasUnrecognizedToken
                    && !lexer.has_unclosed_bracketed_comment;
            return new SparkLexResult(tokens, clean);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Default-channel token stream of one Spark lex pass, with a clean-lex flag. */
    private static final class SparkLexResult {
        final List<Token> tokens;
        final boolean clean;

        SparkLexResult(List<Token> tokens, boolean booleanClean) {
            this.tokens = tokens;
            this.clean = booleanClean;
        }
    }

    /** Whether a token is a bare MySQL variable sigil rather than valid Spark syntax. */
    private static boolean containsBareAtToken(List<Token> tokens) {
        for (Token token : tokens) {
            if (token.getType() == SqlBaseLexer.UNRECOGNIZED && "@".equals(token.getText())) {
                return true;
            }
        }
        return false;
    }

    /** Classifies the statement following EXPLAIN using Spark lexer tokens. */
    private static SparkDispatch classifyAfterExplain(List<Token> tokens, int explainIndex) {
        int nextIndex = explainIndex + 1;
        if (nextIndex >= tokens.size()) {
            return SparkDispatch.NATIVE;
        }
        int nextType = tokens.get(nextIndex).getType();
        if (EXPLAIN_MODIFIER_TOKENS.contains(nextType) || nextType == SqlBaseLexer.LEFT_PAREN) {
            return SparkDispatch.SPARK_QUERY;
        }
        if (nextType == SqlBaseLexer.WITH) {
            return classifyAfterCteEnvelope(tokens, nextIndex);
        }
        if (nextType == SqlBaseLexer.INSERT) {
            return classifyInsertIntoSelect(tokens, nextIndex);
        }
        return SPARK_QUERY_STARTER_TOKENS.contains(nextType)
                ? SparkDispatch.SPARK_QUERY : SparkDispatch.NATIVE;
    }

    /** Routes INSERT INTO/OVERWRITE queries to Spark and preserves native VALUES and directory writes. */
    private static SparkDispatch classifyInsertIntoSelect(List<Token> tokens, int insertIndex) {
        if (tokens == null || insertIndex < 0 || insertIndex + 2 >= tokens.size()) {
            return SparkDispatch.SPARK_QUERY;
        }
        int modeIndex = insertIndex + 1;
        int mode = tokens.get(modeIndex).getType();
        if (mode != SqlBaseLexer.INTO && mode != SqlBaseLexer.OVERWRITE) {
            return SparkDispatch.NATIVE;
        }

        int queryStart = modeIndex + 1;
        if (tokens.get(queryStart).getType() == SqlBaseLexer.TABLE) {
            queryStart++;
        }
        if (mode == SqlBaseLexer.OVERWRITE) {
            // DIRECTORY writes have a different target shape and remain native even when they
            // contain a SELECT. Malformed table writes are conservatively sent to Spark.
            if (queryStart < tokens.size() && tokens.get(queryStart).getType() != SqlBaseLexer.IDENTIFIER) {
                return tokens.get(queryStart).getType() == SqlBaseLexer.BACKQUOTED_IDENTIFIER
                        ? SparkDispatch.SPARK_QUERY : SparkDispatch.NATIVE;
            }
        }
        // Skip a multipart table name before looking for PARTITION, column aliases, or the query.
        while (queryStart + 2 < tokens.size() && tokens.get(queryStart + 1).getType() == SqlBaseLexer.DOT
                && isInsertIdentifier(tokens.get(queryStart + 2).getType())) {
            queryStart += 2;
        }
        queryStart++;
        while (queryStart < tokens.size()) {
            int tokenType = tokens.get(queryStart).getType();
            if (tokenType == SqlBaseLexer.PARTITION) {
                int close = matchingParenTokenIndex(tokens, queryStart + 1);
                if (close < 0) {
                    return SparkDispatch.SPARK_QUERY;
                }
                queryStart = close + 1;
            } else if (tokenType == SqlBaseLexer.IF) {
                // IF NOT EXISTS may appear with or without a preceding PARTITION spec (SqlBase
                // insertIntoTable). Doris has no equivalent anywhere in INSERT, so route to Spark
                // instead of letting valid Spark input die as a Doris syntax error.
                return SparkDispatch.SPARK_QUERY;
            } else if (tokenType == SqlBaseLexer.LEFT_PAREN) {
                int close = matchingParenTokenIndex(tokens, queryStart);
                if (close < 0) {
                    return SparkDispatch.SPARK_QUERY;
                }
                if (close + 1 >= tokens.size()
                        || tokens.get(close + 1).getType() != SqlBaseLexer.VALUES) {
                    return SparkDispatch.SPARK_QUERY;
                }
                // A column list before VALUES: advance to the VALUES token and fall into the
                // shared VALUES tail scan below, so a trailing set operation over the VALUES
                // query primary still routes to Spark instead of executing natively.
                queryStart = close + 1;
                continue;
            } else if (tokenType == SqlBaseLexer.VALUES || tokenType == SqlBaseLexer.REPLACE) {
                if (tokenType == SqlBaseLexer.REPLACE) {
                    return SparkDispatch.NATIVE;
                }
                // VALUES is itself a Spark query primary. Only keep the simple INSERT VALUES form
                // native; a following set operation belongs to the Spark query body.
                queryStart++;
                while (queryStart < tokens.size()
                        && tokens.get(queryStart).getType() == SqlBaseLexer.LEFT_PAREN) {
                    int close = matchingParenTokenIndex(tokens, queryStart);
                    if (close < 0) {
                        return SparkDispatch.SPARK_QUERY;
                    }
                    queryStart = close + 1;
                    if (queryStart < tokens.size() && tokens.get(queryStart).getType() == SqlBaseLexer.COMMA) {
                        queryStart++;
                    } else {
                        break;
                    }
                }
                if (queryStart >= tokens.size()) {
                    return SparkDispatch.NATIVE;
                }
                return tokens.get(queryStart).getType() == SqlBaseLexer.SEMICOLON
                        ? SparkDispatch.NATIVE : SparkDispatch.SPARK_QUERY;
            } else {
                return SPARK_QUERY_STARTER_TOKENS.contains(tokenType) || tokenType == SqlBaseLexer.WITH
                        ? SparkDispatch.SPARK_QUERY : SparkDispatch.NATIVE;
            }
        }
        return SparkDispatch.NATIVE;
    }

    private static boolean isInsertIdentifier(int tokenType) {
        return tokenType == SqlBaseLexer.IDENTIFIER || tokenType == SqlBaseLexer.BACKQUOTED_IDENTIFIER;
    }

    /**
     * Walks past CTE definitions to identify the statement that follows the envelope.
     *
     * <p>Per SqlBase {@code namedQuery: name columnAliases? AS? ( query )}, a paren group before
     * the body may be a CTE column-alias list. When no AS has been seen yet, only a group
     * followed by AS is unambiguously such a list; every other group is taken as the CTE body,
     * which keeps ambiguous shapes failing closed. Any group after the body is the start of a
     * parenthesized follower query.
     */
    private static SparkDispatch classifyAfterCteEnvelope(List<Token> tokens, int withIndex) {
        boolean sawAs = false;
        boolean sawBody = false;
        int i = withIndex + 1;
        while (i < tokens.size()) {
            int tokenType = tokens.get(i).getType();
            if (tokenType == SqlBaseLexer.LEFT_PAREN) {
                if (sawBody) {
                    return SparkDispatch.SPARK_QUERY;
                }
                int close = matchingParenTokenIndex(tokens, i);
                if (close < 0) {
                    return SparkDispatch.SPARK_QUERY;
                }
                int afterClose = close + 1 < tokens.size()
                        ? tokens.get(close + 1).getType() : Token.INVALID_TYPE;
                if (!sawAs && afterClose == SqlBaseLexer.AS) {
                    // The group is the CTE column-alias list; the body follows the AS.
                    i = close + 1;
                    continue;
                }
                sawBody = true;
                i = close + 1;
            } else if (tokenType == SqlBaseLexer.COMMA) {
                sawAs = false;
                sawBody = false;
                i++;
            } else if (sawBody) {
                if (tokenType == SqlBaseLexer.INSERT) {
                    return classifyInsertIntoSelect(tokens, i);
                }
                return WITH_NON_QUERY_FOLLOWER_TOKENS.contains(tokenType)
                        ? SparkDispatch.NATIVE : SparkDispatch.SPARK_QUERY;
            } else {
                if (tokenType == SqlBaseLexer.AS) {
                    sawAs = true;
                }
                i++;
            }
        }
        return SparkDispatch.SPARK_QUERY;
    }

    /** Index of the RIGHT_PAREN matching the LEFT_PAREN token at {@code openIndex}, or -1. */
    private static int matchingParenTokenIndex(List<Token> tokens, int openIndex) {
        int depth = 0;
        for (int i = openIndex; i < tokens.size(); i++) {
            int tokenType = tokens.get(i).getType();
            if (tokenType == SqlBaseLexer.LEFT_PAREN) {
                depth++;
            } else if (tokenType == SqlBaseLexer.RIGHT_PAREN) {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }
}
