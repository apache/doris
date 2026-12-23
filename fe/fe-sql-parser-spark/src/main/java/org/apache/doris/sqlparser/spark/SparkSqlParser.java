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

package org.apache.doris.sqlparser.spark;

import org.antlr.v4.runtime.BailErrorStrategy;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.DefaultErrorStrategy;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.Trees;

/**
 * Thread-safe facade for parsing one Spark SQL statement with the vendored Spark 3.4.3 grammar.
 */
public final class SparkSqlParser {
    private SparkSqlParser() {
    }

    /**
     * Parses one Spark SQL statement.
     *
     * @throws SparkSyntaxException when the lexer or parser encounters invalid syntax
     */
    public static SparkParser.SingleStatementContext parse(String sql) {
        SparkSyntaxErrorListener errorListener = new SparkSyntaxErrorListener();
        try {
            SparkLexer lexer = new SparkLexer(
                    SparkUpperCaseCharStream.fromString(sql));
            lexer.has_unclosed_bracketed_comment = false;
            lexer.removeErrorListeners();
            lexer.addErrorListener(errorListener);

            CommonTokenStream tokenStream = new CommonTokenStream(lexer);
            tokenStream.fill();
            return parseTokenStream(tokenStream, lexer.has_unclosed_bracketed_comment, errorListener);
        } catch (SparkSyntaxErrorListener.ParseAbort error) {
            throw new SparkSyntaxException(error.getLine(), error.getColumn(), error.getMessage());
        }
    }

    /**
     * Parses a pre-filled {@link CommonTokenStream} without lexing the input a second time.
     *
     * @throws SparkSyntaxException when the parser encounters invalid syntax or an unclosed comment
     */
    static SparkParser.SingleStatementContext parseTokenStream(
            CommonTokenStream tokenStream, boolean hasUnclosedBracketedComment) {
        SparkSyntaxErrorListener errorListener = new SparkSyntaxErrorListener();
        try {
            tokenStream.seek(0);
            return parseTokenStream(tokenStream, hasUnclosedBracketedComment, errorListener);
        } catch (SparkSyntaxErrorListener.ParseAbort error) {
            throw new SparkSyntaxException(error.getLine(), error.getColumn(), error.getMessage());
        }
    }

    private static SparkParser.SingleStatementContext parseTokenStream(
            CommonTokenStream tokenStream, boolean hasUnclosedBracketedComment,
            SparkSyntaxErrorListener errorListener) {
        SparkParser parser = new SparkParser(tokenStream);
        parser.SQL_standard_keyword_behavior = false;
        parser.double_quoted_identifiers = false;
        parser.legacy_setops_precedence_enabled = false;
        parser.legacy_exponent_literal_as_decimal_enabled = false;
        parser.removeErrorListeners();

        // Try the faster SLL prediction mode first, falling back to full LL on ambiguity or
        // syntax failure so diagnostics still report the exact first error location.
        // The singleStatement rule requires EOF after optional trailing semicolons, so a
        // second statement cannot be accepted by this facade.
        SparkParser.SingleStatementContext statement;
        try {
            parser.setErrorHandler(new BailErrorStrategy());
            parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
            statement = parser.singleStatement();
        } catch (ParseCancellationException ex) {
            tokenStream.seek(0);
            parser.reset();
            parser.setErrorHandler(new DefaultErrorStrategy());
            parser.addErrorListener(errorListener);
            parser.getInterpreter().setPredictionMode(PredictionMode.LL);
            statement = parser.singleStatement();
        }

        // The lexer only flags an unterminated bracketed comment when the char stream ends;
        // Spark fails the statement there, so surface it as a syntax error instead of
        // silently accepting the truncated trailing comment.
        if (hasUnclosedBracketedComment) {
            Token comment = tokenStream.get(tokenStream.size() - 2);
            throw new SparkSyntaxException(comment.getLine(), comment.getCharPositionInLine(),
                    "unclosed bracketed comment");
        }

        // In Spark's non-ANSI keyword mode, FROM may be parsed as an identifier. Reject
        // the ambiguous shape where it masks a missing select expression.
        for (ParseTree query : Trees.findAllRuleNodes(
                statement, SparkParser.RULE_querySpecification)) {
            if (!(query instanceof SparkParser.RegularQuerySpecificationContext)) {
                continue;
            }
            SparkParser.RegularQuerySpecificationContext querySpecification =
                    (SparkParser.RegularQuerySpecificationContext) query;
            if (querySpecification.fromClause() != null) {
                continue;
            }
            for (SparkParser.NamedExpressionContext expression
                    : querySpecification.selectClause().namedExpressionSeq().namedExpression()) {
                Token expressionStart = expression.expression().getStart();
                // `SELECT from tbl` is Spark-legal: `from` is a non-reserved identifier used as
                // the projection column with `tbl` as its implicit alias. Only reject the shape
                // where `from` is the whole select item and no alias follows, because that is a
                // genuinely missing expression/relation rather than a column named "from".
                if (expressionStart.getType() == SparkParser.FROM
                        && expression.name == null) {
                    throw new SparkSyntaxException(expressionStart.getLine(),
                            expressionStart.getCharPositionInLine(),
                            "missing select expression before 'FROM'");
                }
            }
        }
        return statement;
    }
}
