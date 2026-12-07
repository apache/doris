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

import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.misc.Interval;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.RuleNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Parse-tree-first query-routing classifier for the SPARK dialect.
 *
 * <p>Statements whose leading token can form a Spark query or DML/EXPLAIN wrapper are parsed with
 * {@link SparkSqlParser} first and routed by the resulting ANTLR parse tree so non-reserved
 * keywords (such as {@code INSERT INTO db.user SELECT ...}), CTEs, and nested expressions are
 * never misclassified by ad-hoc token heuristics. Cleanly lexed statements whose leading token can
 * never start a Spark query (e.g. {@code SHOW}, {@code SET}, {@code USE}, {@code CREATE},
 * {@code ALTER}, {@code DROP}) short-circuit directly to {@link SparkDispatch#NATIVE} without
 * invoking ANTLR parsing.
 *
 * <p>The lexer token stream is used only for the two cases a single-statement parse tree cannot
 * handle on its own:
 * <ol>
 *   <li>Splitting multi-statement payloads at top-level semicolons before parsing, because Spark's
 *       {@code SET .*?} / {@code RESET .*?} rules otherwise swallow trailing statements.</li>
 *   <li>When parsing a segment fails, using the leading keyword (and minimal {@code INSERT}
 *       fail-closed check) to distinguish a malformed Spark query from Doris-only non-query
 *       syntax.</li>
 * </ol>
 */
public final class SparkDispatchClassifier {
    // Leading tokens that start a Spark query when parsing fails and falls back to token lookup.
    private static final Set<Integer> QUERY_FALLBACK_LEADING_TOKENS = Set.of(
            SparkLexer.SELECT, SparkLexer.FROM, SparkLexer.TABLE, SparkLexer.VALUES,
            SparkLexer.MAP, SparkLexer.REDUCE, SparkLexer.WITH, SparkLexer.LEFT_PAREN);
    // Complete set of leading tokens that can ever route to SPARK_QUERY in Spark grammar.
    private static final Set<Integer> POTENTIAL_SPARK_QUERY_LEADING_TOKENS = Set.of(
            SparkLexer.SELECT, SparkLexer.FROM, SparkLexer.TABLE, SparkLexer.VALUES,
            SparkLexer.MAP, SparkLexer.REDUCE, SparkLexer.WITH, SparkLexer.LEFT_PAREN,
            SparkLexer.INSERT, SparkLexer.EXPLAIN);
    // Spark explain modifiers; an EXPLAIN carrying one fails closed instead of running natively.
    private static final Set<Integer> EXPLAIN_MODIFIER_TOKENS = Set.of(
            SparkLexer.LOGICAL, SparkLexer.FORMATTED, SparkLexer.EXTENDED,
            SparkLexer.CODEGEN, SparkLexer.COST);
    // Doris-specific explain modifiers (planType / level / PROCESS) that Spark's lexer tokenizes
    // as identifiers; skipped in the EXPLAIN fallback so the underlying statement is still classified.
    private static final Set<String> DORIS_EXPLAIN_MODIFIER_KEYWORDS = Set.of(
            "PARSED", "ANALYZED", "REWRITTEN", "OPTIMIZED", "PHYSICAL",
            "SHAPE", "MEMO", "DISTRIBUTED", "VERBOSE", "TREE", "GRAPH",
            "PLAN", "DUMP", "PROCESS");
    // Non-query statement keywords that may legally follow a WITH ... CTE envelope when Spark
    // parsing fails on Doris-only DML syntax (e.g. DELETE ... USING, UPDATE ... FROM).
    private static final Set<Integer> WITH_NON_QUERY_FOLLOWER_TOKENS = Set.of(
            SparkLexer.DELETE, SparkLexer.UPDATE, SparkLexer.MERGE,
            SparkLexer.CREATE, SparkLexer.REPLACE);
    // Top-level tokens inside a failed INSERT that indicate a query or Spark-only clause.
    private static final Set<Integer> INSERT_QUERY_OR_SPARK_TOKENS = Set.of(
            SparkLexer.SELECT, SparkLexer.TABLE, SparkLexer.FROM, SparkLexer.REPLACE,
            SparkLexer.IF, SparkLexer.UNION, SparkLexer.INTERSECT, SparkLexer.EXCEPT,
            SparkLexer.SETMINUS);

    private SparkDispatchClassifier() {
    }

    /** Routing decision for a payload under sql_dialect=spark. */
    public enum SparkDispatch {
        SPARK_QUERY,
        NATIVE
    }

    /**
     * Combined routing decision and single-pass parse outcome so callers can reuse the parse tree
     * or syntax error produced during classification without parsing a second time.
     */
    public static final class Classification {
        private static final Classification NATIVE_ROUTE = new Classification(SparkDispatch.NATIVE, null, null);

        private final SparkDispatch dispatch;
        private final SparkParser.SingleStatementContext statement;
        private final SparkSyntaxException syntaxError;

        private Classification(SparkDispatch dispatch, SparkParser.SingleStatementContext statement,
                SparkSyntaxException syntaxError) {
            this.dispatch = dispatch;
            this.statement = statement;
            this.syntaxError = syntaxError;
        }

        static Classification nativeRoute() {
            return NATIVE_ROUTE;
        }

        static Classification sparkQuery(SparkParser.SingleStatementContext statement) {
            return new Classification(
                    SparkDispatch.SPARK_QUERY, Objects.requireNonNull(statement, "statement"), null);
        }

        static Classification sparkSyntaxError(SparkSyntaxException syntaxError) {
            return new Classification(
                    SparkDispatch.SPARK_QUERY, null, Objects.requireNonNull(syntaxError, "syntaxError"));
        }

        public SparkDispatch getDispatch() {
            return dispatch;
        }

        public Optional<SparkParser.SingleStatementContext> getStatement() {
            return Optional.ofNullable(statement);
        }

        public Optional<SparkSyntaxException> getSyntaxError() {
            return Optional.ofNullable(syntaxError);
        }
    }

    /** Classifies one sql payload: native only when every top-level segment is native. */
    public static SparkDispatch classify(String sql) {
        return classifyAndParse(sql).getDispatch();
    }

    /**
     * Classifies one sql payload parse-tree-first and retains the parsed statement or syntax error
     * for single-statement Spark queries so callers avoid reparsing.
     */
    public static Classification classifyAndParse(String sql) {
        if (sql == null) {
            return Classification.nativeRoute();
        }
        SparkLexResult lex = lexSparkTokens(sql);
        if (lex.firstLexerError != null) {
            return Classification.sparkSyntaxError(lex.firstLexerError);
        }
        if (lex.hasUnclosedBracketedComment) {
            try {
                SparkSqlParser.parseTokenStream(lex.tokenStream, true);
            } catch (SparkSyntaxException exception) {
                return Classification.sparkSyntaxError(exception);
            }
            throw new IllegalStateException(
                    "SparkSqlParser must reject an unclosed bracketed comment with SparkSyntaxException");
        }
        if (lex.tokens.isEmpty()) {
            return Classification.nativeRoute();
        }

        SplitResult split = splitTopLevelSegments(lex.tokens);
        if (split.segments.isEmpty()) {
            return Classification.nativeRoute();
        }
        if (split.segments.size() == 1) {
            return classifySingleSegment(null, lex.tokenStream, split.segments.get(0));
        }

        // A multi-statement batch is native only when every top-level segment is native. Any query
        // segment causes the whole batch to fail closed instead of running with Doris semantics.
        for (List<Token> segmentTokens : split.segments) {
            if (classifySingleSegment(lex.charStream, null, segmentTokens).getDispatch()
                    == SparkDispatch.SPARK_QUERY) {
                Token separator = split.firstSeparator;
                return Classification.sparkSyntaxError(new SparkSyntaxException(
                        separator.getLine(), separator.getCharPositionInLine(),
                        "multiple statements are not supported"));
            }
        }
        return Classification.nativeRoute();
    }

    private static Classification classifySingleSegment(
            CharStream charStream, CommonTokenStream reusableTokenStream, List<Token> tokens) {
        if (hasUnrecognizedTokens(tokens)) {
            // Bare `@` tokens are MySQL variable references (e.g. SELECT @@session...) that are
            // driver housekeeping and never valid Spark SQL. Any other unrecognized token fails
            // closed unless Spark grammar explicitly consumes it as a native command.
            if (allUnrecognizedAreBareAt(tokens)) {
                return Classification.nativeRoute();
            }
            try {
                SparkParser.SingleStatementContext statement =
                        parseSegment(charStream, reusableTokenStream, tokens);
                return classifyStatement(statement.statement()) == SparkDispatch.SPARK_QUERY
                        ? Classification.sparkQuery(statement) : Classification.nativeRoute();
            } catch (SparkSyntaxException exception) {
                return Classification.sparkSyntaxError(exception);
            }
        }

        // Cleanly lexed statements whose leading token cannot begin a Spark query, DML insert, or
        // EXPLAIN wrapper always route natively, avoiding unnecessary ANTLR SLL/LL parsing.
        if (!POTENTIAL_SPARK_QUERY_LEADING_TOKENS.contains(tokens.get(0).getType())) {
            return Classification.nativeRoute();
        }

        try {
            SparkParser.SingleStatementContext statement =
                    parseSegment(charStream, reusableTokenStream, tokens);
            if (classifyStatement(statement.statement()) == SparkDispatch.SPARK_QUERY) {
                return Classification.sparkQuery(statement);
            }
            return Classification.nativeRoute();
        } catch (SparkSyntaxException exception) {
            if (classifyFailedSegmentByLeadingKeyword(tokens, 0) == SparkDispatch.SPARK_QUERY) {
                return Classification.sparkSyntaxError(exception);
            }
            return Classification.nativeRoute();
        }
    }

    private static SparkParser.SingleStatementContext parseSegment(
            CharStream charStream, CommonTokenStream reusableTokenStream, List<Token> tokens) {
        if (reusableTokenStream != null) {
            return SparkSqlParser.parseTokenStream(reusableTokenStream, false);
        }
        Token start = tokens.get(0);
        Token stop = tokens.get(tokens.size() - 1);
        String segmentSql = charStream.getText(Interval.of(start.getStartIndex(), stop.getStopIndex()));
        return SparkSqlParser.parse(segmentSql);
    }

    /** Routes a successfully parsed Spark statement by its ANTLR parse-tree node type. */
    private static SparkDispatch classifyStatement(SparkParser.StatementContext statement) {
        if (statement instanceof SparkParser.StatementDefaultContext) {
            return SparkDispatch.SPARK_QUERY;
        }
        if (statement instanceof SparkParser.DmlStatementContext) {
            return classifyDmlStatement((SparkParser.DmlStatementContext) statement);
        }
        if (statement instanceof SparkParser.ExplainContext) {
            return classifyExplainStatement((SparkParser.ExplainContext) statement);
        }
        return SparkDispatch.NATIVE;
    }

    private static SparkDispatch classifyDmlStatement(SparkParser.DmlStatementContext dml) {
        SparkParser.DmlStatementNoWithContext body = dml.dmlStatementNoWith();
        if (body instanceof SparkParser.MultiInsertQueryContext) {
            return SparkDispatch.SPARK_QUERY;
        }
        if (!(body instanceof SparkParser.SingleInsertQueryContext)) {
            return SparkDispatch.NATIVE;
        }
        SparkParser.SingleInsertQueryContext singleInsert = (SparkParser.SingleInsertQueryContext) body;
        SparkParser.InsertIntoContext insertInto = singleInsert.insertInto();
        if (insertInto instanceof SparkParser.InsertOverwriteHiveDirContext
                || insertInto instanceof SparkParser.InsertOverwriteDirContext) {
            return SparkDispatch.NATIVE;
        }
        if (insertInto instanceof SparkParser.InsertIntoReplaceWhereContext) {
            return SparkDispatch.SPARK_QUERY;
        }
        if (insertInto instanceof SparkParser.InsertIntoTableContext) {
            if (((SparkParser.InsertIntoTableContext) insertInto).EXISTS() != null) {
                return SparkDispatch.SPARK_QUERY;
            }
        } else if (insertInto instanceof SparkParser.InsertOverwriteTableContext) {
            if (((SparkParser.InsertOverwriteTableContext) insertInto).EXISTS() != null) {
                return SparkDispatch.SPARK_QUERY;
            }
        }
        return isSimpleInsertValues(singleInsert.query()) ? SparkDispatch.NATIVE : SparkDispatch.SPARK_QUERY;
    }

    /**
     * Returns true only for plain {@code INSERT ... VALUES (...)} with no set operations,
     * query-level CTE, query organization clauses, table alias, or nested subqueries.
     */
    private static boolean isSimpleInsertValues(SparkParser.QueryContext query) {
        if (query == null || query.ctes() != null) {
            return false;
        }
        if (query.queryOrganization() != null && query.queryOrganization().getChildCount() > 0) {
            return false;
        }
        if (!(query.queryTerm() instanceof SparkParser.QueryTermDefaultContext)) {
            return false;
        }
        SparkParser.QueryTermDefaultContext term = (SparkParser.QueryTermDefaultContext) query.queryTerm();
        if (!(term.queryPrimary() instanceof SparkParser.InlineTableDefault1Context)) {
            return false;
        }
        SparkParser.InlineTableContext inlineTable =
                ((SparkParser.InlineTableDefault1Context) term.queryPrimary()).inlineTable();
        if (inlineTable.tableAlias() != null && inlineTable.tableAlias().getChildCount() > 0) {
            return false;
        }
        return !containsRule(inlineTable, SparkParser.RULE_query);
    }

    /** Short-circuiting iterative DFS to test whether {@code root} contains a rule node of {@code ruleIndex}. */
    private static boolean containsRule(ParseTree root, int ruleIndex) {
        Deque<ParseTree> stack = new ArrayDeque<>();
        stack.push(root);
        while (!stack.isEmpty()) {
            ParseTree node = stack.pop();
            if (node instanceof RuleNode && ((RuleNode) node).getRuleContext().getRuleIndex() == ruleIndex) {
                return true;
            }
            for (int i = node.getChildCount() - 1; i >= 0; i--) {
                ParseTree child = node.getChild(i);
                if (child instanceof RuleNode) {
                    stack.push(child);
                }
            }
        }
        return false;
    }

    private static SparkDispatch classifyExplainStatement(SparkParser.ExplainContext explain) {
        if (explain.LOGICAL() != null || explain.FORMATTED() != null || explain.EXTENDED() != null
                || explain.CODEGEN() != null || explain.COST() != null) {
            return SparkDispatch.SPARK_QUERY;
        }
        return classifyStatement(explain.statement());
    }

    /**
     * Token fallback used only when Spark parsing fails on a segment: inspects the leading keyword
     * (and EXPLAIN / WITH / INSERT forms) to decide between reporting a Spark syntax error and
     * handing Doris-only non-query syntax to the native parser.
     */
    private static SparkDispatch classifyFailedSegmentByLeadingKeyword(List<Token> tokens, int startIndex) {
        if (startIndex >= tokens.size()) {
            return SparkDispatch.NATIVE;
        }
        int firstType = tokens.get(startIndex).getType();
        if (firstType == SparkLexer.EXPLAIN) {
            return classifyFailedExplainSegment(tokens, startIndex);
        }
        if (firstType == SparkLexer.WITH) {
            return classifyFailedWithSegment(tokens, startIndex);
        }
        if (firstType == SparkLexer.INSERT) {
            return classifyFailedInsertSegment(tokens, startIndex);
        }
        return QUERY_FALLBACK_LEADING_TOKENS.contains(firstType)
                ? SparkDispatch.SPARK_QUERY : SparkDispatch.NATIVE;
    }

    private static SparkDispatch classifyFailedExplainSegment(List<Token> tokens, int explainIndex) {
        int i = explainIndex + 1;
        while (i < tokens.size() && tokens.get(i).getType() == SparkLexer.EXPLAIN) {
            i++;
        }
        if (i >= tokens.size()) {
            return SparkDispatch.NATIVE;
        }
        if (EXPLAIN_MODIFIER_TOKENS.contains(tokens.get(i).getType())) {
            return SparkDispatch.SPARK_QUERY;
        }
        while (i < tokens.size() && isDorisExplainModifier(tokens.get(i))) {
            i++;
        }
        if (i >= tokens.size()) {
            return SparkDispatch.NATIVE;
        }
        return classifyFailedSegmentByLeadingKeyword(tokens, i);
    }

    private static boolean isDorisExplainModifier(Token token) {
        int type = token.getType();
        if (type == SparkLexer.ALL) {
            return true;
        }
        return type == SparkLexer.IDENTIFIER
                && DORIS_EXPLAIN_MODIFIER_KEYWORDS.contains(token.getText().toUpperCase(Locale.ROOT));
    }

    /**
     * Walks past CTE definitions when Spark parsing fails on a {@code WITH}-prefixed statement so
     * Doris-only non-query DML (such as {@code WITH c AS (...) DELETE ... USING ...},
     * {@code UPDATE ... FROM ...}, or {@code INSERT INTO t WITH LABEL ... VALUES (...)}) stays
     * native while malformed or query-bodied CTE statements fail closed as Spark syntax errors.
     */
    private static SparkDispatch classifyFailedWithSegment(List<Token> tokens, int withIndex) {
        boolean sawAs = false;
        boolean sawBody = false;
        int i = withIndex + 1;
        while (i < tokens.size()) {
            int tokenType = tokens.get(i).getType();
            if (tokenType == SparkLexer.LEFT_PAREN) {
                if (sawBody) {
                    return SparkDispatch.SPARK_QUERY;
                }
                int close = matchingParenTokenIndex(tokens, i);
                if (close < 0) {
                    return SparkDispatch.SPARK_QUERY;
                }
                int afterClose = close + 1 < tokens.size()
                        ? tokens.get(close + 1).getType() : Token.INVALID_TYPE;
                if (!sawAs && afterClose == SparkLexer.AS) {
                    i = close + 1;
                    continue;
                }
                sawBody = true;
                i = close + 1;
            } else if (tokenType == SparkLexer.COMMA) {
                if (!sawBody) {
                    return SparkDispatch.SPARK_QUERY;
                }
                sawAs = false;
                sawBody = false;
                i++;
            } else if (sawBody) {
                if (tokenType == SparkLexer.INSERT) {
                    return classifyFailedInsertSegment(tokens, i);
                }
                return WITH_NON_QUERY_FOLLOWER_TOKENS.contains(tokenType)
                        ? SparkDispatch.NATIVE : SparkDispatch.SPARK_QUERY;
            } else {
                if (tokenType == SparkLexer.AS) {
                    sawAs = true;
                }
                i++;
            }
        }
        return SparkDispatch.SPARK_QUERY;
    }

    private static int matchingParenTokenIndex(List<Token> tokens, int openIndex) {
        int depth = 0;
        for (int i = openIndex; i < tokens.size(); i++) {
            int tokenType = tokens.get(i).getType();
            if (tokenType == SparkLexer.LEFT_PAREN) {
                depth++;
            } else if (tokenType == SparkLexer.RIGHT_PAREN) {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }

    /**
     * Conservative fail-closed fallback for an {@code INSERT} that failed Spark parsing.
     *
     * <p>Routes to {@link SparkDispatch#NATIVE} only for directory writes ({@code INSERT OVERWRITE
     * [LOCAL] DIRECTORY}) or Doris-only plain {@code VALUES} inserts (such as {@code INSERT INTO t
     * WITH LABEL l1 VALUES (1)}) that carry no query body or nested {@code SELECT}. Any query-like
     * or malformed {@code INSERT} fails closed as {@link SparkDispatch#SPARK_QUERY}.
     */
    private static SparkDispatch classifyFailedInsertSegment(List<Token> tokens, int insertIndex) {
        if (insertIndex + 1 >= tokens.size()) {
            return SparkDispatch.SPARK_QUERY;
        }
        int modeType = tokens.get(insertIndex + 1).getType();
        if (modeType == SparkLexer.OVERWRITE) {
            int dirIndex = insertIndex + 2;
            if (dirIndex < tokens.size() && tokens.get(dirIndex).getType() == SparkLexer.LOCAL) {
                dirIndex++;
            }
            if (dirIndex < tokens.size() && tokens.get(dirIndex).getType() == SparkLexer.DIRECTORY) {
                return SparkDispatch.NATIVE;
            }
        } else if (modeType != SparkLexer.INTO) {
            return SparkDispatch.SPARK_QUERY;
        }

        int i = insertIndex + 2;
        if (i < tokens.size() && tokens.get(i).getType() == SparkLexer.TABLE) {
            i++;
        }
        int depth = 0;
        while (i < tokens.size()) {
            int type = tokens.get(i).getType();
            if (type == SparkLexer.LEFT_PAREN) {
                depth++;
                i++;
                continue;
            }
            if (type == SparkLexer.RIGHT_PAREN) {
                if (depth == 0) {
                    return SparkDispatch.SPARK_QUERY;
                }
                depth--;
                i++;
                continue;
            }
            if (depth == 0) {
                if (i > insertIndex + 2 && tokens.get(i - 1).getType() == SparkLexer.DOT) {
                    i++;
                    continue;
                }
                if (type == SparkLexer.VALUES) {
                    return isPlainValuesTail(tokens, i + 1) ? SparkDispatch.NATIVE : SparkDispatch.SPARK_QUERY;
                }
                if (type == SparkLexer.WITH) {
                    // Allow Doris `WITH LABEL <name>` before VALUES; a CTE `WITH ...` fails closed.
                    if (i + 1 >= tokens.size() || !"LABEL".equalsIgnoreCase(tokens.get(i + 1).getText())) {
                        return SparkDispatch.SPARK_QUERY;
                    }
                    // Skip `WITH`, `LABEL`, and `<labelName>` so a keyword label name cannot be
                    // misread as a query clause or VALUES keyword.
                    i += Math.min(3, tokens.size() - i);
                    continue;
                }
                if (INSERT_QUERY_OR_SPARK_TOKENS.contains(type)) {
                    return SparkDispatch.SPARK_QUERY;
                }
            }
            i++;
        }
        return SparkDispatch.SPARK_QUERY;
    }

    /** Returns true iff {@code tokens[start..]} is one or more comma-separated row groups without subqueries. */
    private static boolean isPlainValuesTail(List<Token> tokens, int start) {
        if (start >= tokens.size() || tokens.get(start).getType() != SparkLexer.LEFT_PAREN) {
            return false;
        }
        int i = start;
        while (i < tokens.size()) {
            if (tokens.get(i).getType() != SparkLexer.LEFT_PAREN) {
                return false;
            }
            int depth = 1;
            i++;
            while (i < tokens.size() && depth > 0) {
                int type = tokens.get(i).getType();
                if (type == SparkLexer.LEFT_PAREN) {
                    depth++;
                } else if (type == SparkLexer.RIGHT_PAREN) {
                    depth--;
                } else if (type == SparkLexer.SELECT) {
                    return false;
                } else if (depth > 1 && type == SparkLexer.WITH
                        && tokens.get(i - 1).getType() == SparkLexer.LEFT_PAREN) {
                    return false;
                } else if (depth > 1 && type == SparkLexer.VALUES
                        && i + 1 < tokens.size() && tokens.get(i + 1).getType() == SparkLexer.LEFT_PAREN) {
                    return false;
                }
                i++;
            }
            if (depth != 0) {
                return false;
            }
            if (i < tokens.size()) {
                if (tokens.get(i).getType() != SparkLexer.COMMA) {
                    return false;
                }
                i++;
                if (i >= tokens.size()) {
                    return false;
                }
            }
        }
        return true;
    }

    /** Splits a cleanly lexed token stream into non-empty top-level semicolon segments. */
    private static SplitResult splitTopLevelSegments(List<Token> tokens) {
        List<List<Token>> segments = new ArrayList<>();
        Token firstSeparator = null;
        int depth = 0;
        int segmentStart = 0;
        for (int i = 0; i < tokens.size(); i++) {
            Token token = tokens.get(i);
            int tokenType = token.getType();
            if (tokenType == SparkLexer.LEFT_PAREN) {
                depth++;
            } else if (tokenType == SparkLexer.RIGHT_PAREN) {
                depth = Math.max(0, depth - 1);
            } else if (tokenType == SparkLexer.SEMICOLON && depth == 0) {
                if (i > segmentStart) {
                    segments.add(tokens.subList(segmentStart, i));
                }
                if (firstSeparator == null && !segments.isEmpty()) {
                    firstSeparator = token;
                }
                segmentStart = i + 1;
            }
        }
        if (segmentStart < tokens.size()) {
            segments.add(tokens.subList(segmentStart, tokens.size()));
        }
        return new SplitResult(segments, firstSeparator);
    }

    /** Lexes Spark SQL once and retains the filled {@link CommonTokenStream} for single-statement reuse. */
    private static SparkLexResult lexSparkTokens(String sql) {
        CharStream charStream = SparkUpperCaseCharStream.fromString(sql);
        SparkLexer lexer = new SparkLexer(charStream);
        lexer.has_unclosed_bracketed_comment = false;
        SparkSyntaxException[] firstLexerError = {null};
        lexer.removeErrorListeners();
        lexer.addErrorListener(new BaseErrorListener() {
            @Override
            public void syntaxError(Recognizer<?, ?> recognizer, Object offendingSymbol,
                    int line, int charPositionInLine, String msg, RecognitionException exception) {
                if (firstLexerError[0] == null) {
                    firstLexerError[0] = new SparkSyntaxException(line, charPositionInLine, msg);
                }
            }
        });

        CommonTokenStream tokenStream = new CommonTokenStream(lexer);
        tokenStream.fill();

        List<Token> tokens = new ArrayList<>();
        for (Token token : tokenStream.getTokens()) {
            if (token.getType() != Token.EOF && token.getChannel() == Token.DEFAULT_CHANNEL) {
                tokens.add(token);
            }
        }
        return new SparkLexResult(charStream, tokenStream, tokens,
                firstLexerError[0], lexer.has_unclosed_bracketed_comment);
    }

    private static boolean hasUnrecognizedTokens(List<Token> tokens) {
        for (Token token : tokens) {
            if (token.getType() == SparkLexer.UNRECOGNIZED) {
                return true;
            }
        }
        return false;
    }

    private static boolean allUnrecognizedAreBareAt(List<Token> tokens) {
        boolean foundBareAt = false;
        for (Token token : tokens) {
            if (token.getType() == SparkLexer.UNRECOGNIZED) {
                if (!"@".equals(token.getText())) {
                    return false;
                }
                foundBareAt = true;
            }
        }
        return foundBareAt;
    }

    private static final class SparkLexResult {
        final CharStream charStream;
        final CommonTokenStream tokenStream;
        final List<Token> tokens;
        final SparkSyntaxException firstLexerError;
        final boolean hasUnclosedBracketedComment;

        SparkLexResult(CharStream charStream, CommonTokenStream tokenStream, List<Token> tokens,
                SparkSyntaxException firstLexerError, boolean hasUnclosedBracketedComment) {
            this.charStream = charStream;
            this.tokenStream = tokenStream;
            this.tokens = tokens;
            this.firstLexerError = firstLexerError;
            this.hasUnclosedBracketedComment = hasUnclosedBracketedComment;
        }
    }

    private static final class SplitResult {
        final List<List<Token>> segments;
        final Token firstSeparator;

        SplitResult(List<List<Token>> segments, Token firstSeparator) {
            this.segments = segments;
            this.firstSeparator = firstSeparator;
        }
    }
}
