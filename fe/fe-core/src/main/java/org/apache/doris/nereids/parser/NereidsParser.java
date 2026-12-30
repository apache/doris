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

import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.DorisLexer;
import org.apache.doris.nereids.DorisParser;
import org.apache.doris.nereids.DorisParser.NonReservedContext;
import org.apache.doris.nereids.DorisParser.SelectHintContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.primitives.Ints;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.TokenSource;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.Interval;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.BitSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * Sql parser, convert sql DSL to logical plan.
 */
public class NereidsParser {
    public static final Logger LOG = LogManager.getLogger(NereidsParser.class);
    private static final ParseErrorListener PARSE_ERROR_LISTENER = new ParseErrorListener();

    private static final BitSet EXPLAIN_TOKENS = new BitSet();

    private static final Cache<StoredSyntaxKey, StoredSyntax> STORED_SYNTAX = Caffeine.newBuilder()
            .maximumWeight(16L * 1024 * 1024)
            .weigher((StoredSyntaxKey key, StoredSyntax syntax) -> syntax.weight())
            .build();

    private record StoredSyntaxKey(String sql, long sqlMode, boolean ansiSyntax) {
    }

    /** A read-only syntax template; logical plans and their ids are never shared. */
    private record StoredSyntax(ParserRuleContext tree, Map<Integer, ParserRuleContext> hints, int weight) {
    }

    private static final Set<String> NON_RESERVED_KEYWORDS;
    private static final Map<String, Integer> LITERAL_TOKENS;

    static {
        EXPLAIN_TOKENS.set(DorisLexer.EXPLAIN);
        EXPLAIN_TOKENS.set(DorisLexer.PARSED);
        EXPLAIN_TOKENS.set(DorisLexer.ANALYZED);
        EXPLAIN_TOKENS.set(DorisLexer.LOGICAL);
        EXPLAIN_TOKENS.set(DorisLexer.REWRITTEN);
        EXPLAIN_TOKENS.set(DorisLexer.PHYSICAL);
        EXPLAIN_TOKENS.set(DorisLexer.OPTIMIZED);
        EXPLAIN_TOKENS.set(DorisLexer.PLAN);
        EXPLAIN_TOKENS.set(DorisLexer.PROCESS);

        ImmutableSet.Builder<String> nonReserveds = ImmutableSet.builder();
        for (Method declaredMethod : NonReservedContext.class.getDeclaredMethods()) {
            if (TerminalNode.class.equals(declaredMethod.getReturnType())
                    && declaredMethod.getName().toUpperCase().equals(declaredMethod.getName())
                    && declaredMethod.getParameterTypes().length == 0) {
                String nonReserved = declaredMethod.getName();
                nonReserveds.add(nonReserved);
            }
        }
        NON_RESERVED_KEYWORDS = nonReserveds.build();

        ImmutableMap.Builder<String, Integer> literalToTokenType = ImmutableMap.builder();
        for (int tokenType = 0; tokenType <= DorisLexer.VOCABULARY.getMaxTokenType(); tokenType++) {
            String literalName = DorisLexer.VOCABULARY.getLiteralName(tokenType);
            if (literalName != null) {
                literalToTokenType.put(literalName.substring(1, literalName.length() - 1), tokenType);
            }
        }
        LITERAL_TOKENS = literalToTokenType.build();
    }

    /**
     * In MySQL protocol, client could send multi-statement in a single packet.
     * see <a href="https://dev.mysql.com/doc/internals/en/com-set-option.html">docs</a> for more information.
     */
    public List<StatementBase> parseSQL(String originStr) {
        return parseSQL(originStr, (LogicalPlanBuilder) null);
    }

    /**
     * ParseSQL with dialect.
     */
    public List<StatementBase> parseSQL(String sql, SessionVariable sessionVariable) {
        return parseSQLWithDialect(sql, sessionVariable);
    }

    /**
     * ParseSQL with logicalPlanBuilder.
     */
    public List<StatementBase> parseSQL(String originStr, @Nullable LogicalPlanBuilder logicalPlanBuilder) {
        List<Pair<LogicalPlan, StatementContext>> logicalPlans = parseMultiple(originStr, logicalPlanBuilder);
        List<StatementBase> statementBases = Lists.newArrayList();
        for (Pair<LogicalPlan, StatementContext> parsedPlanToContext : logicalPlans) {
            statementBases.add(new LogicalPlanAdapter(
                    parsedPlanToContext.first, parsedPlanToContext.second,
                    parsedPlanToContext.second.getParsedSqlMode(SqlModeHelper.MODE_DEFAULT)));
        }
        return statementBases;
    }

    /**
     * scan to token
     * for example: select id from tbl return Tokens: ['select', 'id', 'from', 'tbl']
     */
    public static TokenSource scan(String sql) {
        return new DorisLexer(CaseInsensitiveStream.fromString(sql));
    }

    /**
     * tryParseExplainPlan
     * @param sql sql
     * @return key: ExplainOptions, value: explain body
     */
    public static Optional<Pair<ExplainOptions, String>> tryParseExplainPlan(String sql) {
        try {
            TokenSource tokenSource = scan(sql);
            if (expect(tokenSource, DorisLexer.EXPLAIN) == null) {
                return Optional.empty();
            }

            Token token = readUntilNonComment(tokenSource);
            if (token == null) {
                return Optional.empty();
            }

            int tokenType = token.getType();
            ExplainLevel explainLevel = ExplainLevel.ALL_PLAN;
            if (tokenType == DorisLexer.PARSED) {
                explainLevel = ExplainLevel.PARSED_PLAN;
                token = readUntilNonComment(tokenSource);
            } else if (tokenType == DorisLexer.ANALYZED) {
                explainLevel = ExplainLevel.ANALYZED_PLAN;
                token = readUntilNonComment(tokenSource);
            } else if (tokenType == DorisLexer.LOGICAL || tokenType == DorisLexer.REWRITTEN) {
                explainLevel = ExplainLevel.REWRITTEN_PLAN;
                token = readUntilNonComment(tokenSource);
            } else if (tokenType == DorisLexer.PHYSICAL || tokenType == DorisLexer.OPTIMIZED) {
                explainLevel = ExplainLevel.OPTIMIZED_PLAN;
                token = readUntilNonComment(tokenSource);
            }

            if (token == null) {
                return Optional.empty();
            }
            tokenType = token.getType();
            if (tokenType != DorisLexer.PLAN) {
                return Optional.empty();
            }

            token = readUntilNonComment(tokenSource);
            Token explainPlanBody;
            boolean showPlanProcess = false;
            if (token.getType() == DorisLexer.PROCESS) {
                showPlanProcess = true;
                explainPlanBody = readUntilNonComment(tokenSource);
            } else {
                explainPlanBody = token;
            }

            if (explainPlanBody == null) {
                return Optional.empty();
            }
            ExplainOptions explainOptions = new ExplainOptions(explainLevel, showPlanProcess);
            // The parser counts a supplementary character such as an emoji as one character, while sql
            // counts it as two.
            return Optional.of(Pair.of(explainOptions,
                    sql.substring(sql.offsetByCodePoints(0, explainPlanBody.getStartIndex()))));
        } catch (Throwable t) {
            return Optional.empty();
        }
    }

    private static Token expect(TokenSource tokenSource, int tokenType) {
        Token nextToken = readUntilNonComment(tokenSource);
        if (nextToken == null) {
            return null;
        }
        return nextToken.getType() == tokenType ? nextToken : null;
    }

    private static Token readUntilNonComment(TokenSource tokenSource) {
        Token token = tokenSource.nextToken();
        while (token != null) {
            int tokenType = token.getType();
            if (tokenType == DorisLexer.BRACKETED_COMMENT
                    || tokenType == DorisLexer.SIMPLE_COMMENT
                    || tokenType == DorisLexer.WS) {
                token = tokenSource.nextToken();
                continue;
            }
            break;
        }
        return token;
    }

    private List<StatementBase> parseSQLWithDialect(String sql,
                                                    SessionVariable sessionVariable) {
        @Nullable Dialect sqlDialect = Dialect.getByName(sessionVariable.getSqlDialect());
        if (sqlDialect == null) {
            return parseSQL(sql);
        }

        PluginMgr pluginMgr = Env.getCurrentEnv().getPluginMgr();
        List<DialectConverterPlugin> plugins = pluginMgr.getActiveDialectPluginList(sqlDialect);
        for (DialectConverterPlugin plugin : plugins) {
            try {
                List<StatementBase> statementBases = plugin.parseSqlWithDialect(sql, sessionVariable);
                if (CollectionUtils.isNotEmpty(statementBases)) {
                    return statementBases;
                }
            } catch (Throwable throwable) {
                LOG.warn("Parse sql with dialect {} failed, plugin: {}, sql: {}.",
                            sqlDialect, plugin.getClass().getSimpleName(), sql, throwable);
            }
        }

        // fallback if any exception occurs before
        return parseSQL(sql);
    }

    /**
     * parse sql DSL string.
     *
     * @param sql sql string
     * @return logical plan
     */
    public LogicalPlan parseSingle(String sql) {
        return parseSingle(sql, null);
    }

    /**
     * parse sql DSL string.
     *
     * @param sql sql string
     * @return logical plan
     */
    public LogicalPlan parseSingle(String sql, @Nullable LogicalPlanBuilder logicalPlanBuilder) {
        return parse(sql, logicalPlanBuilder, DorisParser::singleStatement);
    }

    /**
     * Reuses bounded stored-text syntax while building fresh plans in the current statement context.
     * The caller supplies the stored SQL's parser mode and suppresses parse-time SET_VAR side effects.
     */
    public LogicalPlan parseSingleCached(String sql) {
        return parseSingleCached(sql, false);
    }

    /** Parses stored syntax with the logical builder for the given SQL source. */
    public LogicalPlan parseSingleCached(String sql, boolean preserveTypedCharacterLiterals) {
        StoredSyntaxKey key = new StoredSyntaxKey(sql, SqlModeHelper.currentMode(),
                GlobalVariable.enable_ansi_query_organization_behavior);
        return SqlModeHelper.withSqlMode(key.sqlMode(), () -> {
            StoredSyntax syntax = STORED_SYNTAX.get(key, NereidsParser::storedSyntax);
            return (LogicalPlan) new LogicalPlanBuilder(syntax.hints(), preserveTypedCharacterLiterals)
                    .visit(syntax.tree());
        });
    }

    private static StoredSyntax storedSyntax(StoredSyntaxKey key) {
        CommonTokenStream tokens = parseLeanTokens(key.sql());
        ParserRuleContext tree = toAst(tokens, DorisParser::singleStatement, key.ansiSyntax());
        Map<Integer, ParserRuleContext> hints = ImmutableMap.copyOf(
                getHintMap(tokens, DorisParser::selectHint));
        long nodes = 0;
        ArrayDeque<ParseTree> pending = new ArrayDeque<>();
        pending.push(tree);
        for (ParserRuleContext hint : hints.values()) {
            pending.push(hint);
        }
        while (!pending.isEmpty()) {
            ParseTree node = pending.pop();
            nodes++;
            for (int i = 0; i < node.getChildCount(); i++) {
                pending.push(node.getChild(i));
            }
        }
        int weight = Ints.saturatedCast(128L * nodes + 96L * tokens.size() + 8L * key.sql().length() + 128L);
        return new StoredSyntax(tree, hints, weight);
    }

    public LogicalPlan parseQuery(String sql) {
        return parse(sql, DorisParser::query);
    }

    public List<Pair<LogicalPlan, StatementContext>> parseMultiple(String sql) {
        return parseMultiple(sql, null);
    }

    /**
     * parse multiple sql statements.
     *
     * @param sql sql string
     * @param logicalPlanBuilder logical plan builder
     * @return logical plan
     */
    public List<Pair<LogicalPlan, StatementContext>> parseMultiple(String sql,
                                                                   @Nullable LogicalPlanBuilder logicalPlanBuilder) {
        // The plan builder applies SET_VAR hints after this token stream has been filled.
        long lexerSqlMode = SqlModeHelper.readingMode();
        List<Pair<LogicalPlan, StatementContext>> result = parse(parseTokens(sql, true, lexerSqlMode),
                logicalPlanBuilder, DorisParser::multiStatements);
        // ensure each StatementContext has complete OriginStatement information
        for (int i = 0; i < result.size(); i++) {
            Pair<LogicalPlan, StatementContext> pair = result.get(i);
            StatementContext statementContext = pair.second;
            statementContext.setParsedSqlMode(lexerSqlMode);
            if (statementContext.getOriginStatement() == null) {
                statementContext.setOriginStatement(new OriginStatement(sql, i));
            }
        }
        return result;
    }

    public Expression parseExpression(String expression) {
        if (isValidUnquotedIdentifier(expression)) {
            return new UnboundSlot(expression);
        }
        return parse(expression, DorisParser::expressionWithEof);
    }

    /** Return whether the text can be emitted as an unquoted Nereids identifier. */
    public static boolean isValidUnquotedIdentifier(String expression) {
        if (expression == null || expression.isEmpty()) {
            return false;
        }

        boolean hasLetter = false;
        for (int i = 0; i < expression.length(); i++) {
            char c = expression.charAt(i);
            if ((('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || c == '_' || c == '$')) {
                hasLetter = true;
            } else if (!('0' <= c && c <= '9')) {
                return false;
            }
        }
        if (!hasLetter) {
            return false;
        }
        String upperCase = expression.toUpperCase(Locale.ROOT);
        return (NON_RESERVED_KEYWORDS.contains(upperCase) || !LITERAL_TOKENS.containsKey(upperCase));
    }

    public DataType parseDataType(String dataType) {
        return parse(dataType, DorisParser::dataType);
    }

    public Map<String, String> parseProperties(String properties) {
        return parse(properties, parser -> parser.propertyItemListWithEof().propertyItemList());
    }

    private <T> T parse(String sql, Function<DorisParser, ParserRuleContext> parseFunction) {
        return parse(sql, null, parseFunction);
    }

    private <T> T parse(String sql, @Nullable LogicalPlanBuilder logicalPlanBuilder,
                        Function<DorisParser, ParserRuleContext> parseFunction) {
        return parse(parseLeanTokens(sql), logicalPlanBuilder, parseFunction);
    }

    private <T> T parse(CommonTokenStream tokenStream, @Nullable LogicalPlanBuilder logicalPlanBuilder,
            Function<DorisParser, ParserRuleContext> parseFunction) {
        // A nested block's SET_VAR can write the session before an outer expression is visited.
        // Keep the lexer and every expression builder on the mode in force when parsing started.
        // The hint still updates the real session for planning; statement cleanup restores that value.
        return SqlModeHelper.withSqlMode(SqlModeHelper.currentMode(), () -> {
            ParserRuleContext tree = toAst(tokenStream, parseFunction);
            LogicalPlanBuilder realLogicalPlanBuilder = logicalPlanBuilder == null
                        ? new LogicalPlanBuilder(getHintMap(tokenStream, DorisParser::selectHint))
                        : logicalPlanBuilder;
            return (T) realLogicalPlanBuilder.visit(tree);
        });
    }

    /** Parses view SQL and records source positions under one parser mode for all query blocks. */
    public LogicalPlan parseForCreateView(String sql) {
        return SqlModeHelper.withSqlMode(SqlModeHelper.currentMode(), () -> {
            CommonTokenStream tokenStream = parseLeanTokens(sql);
            ParserRuleContext tree = toAst(tokenStream, DorisParser::singleStatement);
            LogicalPlanBuilder realLogicalPlanBuilder = new LogicalPlanBuilderForCreateView(
                    getHintMap(tokenStream, DorisParser::selectHint));
            return (LogicalPlan) realLogicalPlanBuilder.visit(tree);
        });
    }

    /** Parse SQL for masking without applying execution hints; see the overload for the ranges. */
    public LogicalPlan parseForEncryption(String sql, Map<Pair<Integer, Integer>, String> indexInSqlToString) {
        return parseForEncryption(sql, indexInSqlToString, false);
    }

    /**
     * Parse SQL for masking, optionally preserving property-list layout. The replacement ranges are inclusive
     * code-point positions, as the parser reports them; BaseViewInfo.rewriteSql converts them to UTF-16 offsets.
     */
    public LogicalPlan parseForEncryption(String sql, Map<Pair<Integer, Integer>, String> indexInSqlToString,
            boolean preserveFormatting) {
        CommonTokenStream tokenStream = parseLeanTokens(sql);
        ParserRuleContext tree = toAst(tokenStream, DorisParser::singleStatement);
        // SQL masking must not apply SET_VAR hints to the current session.
        // The original SQL, including its hints, is preserved by the property replacements.
        LogicalPlanBuilder realLogicalPlanBuilder = new LogicalPlanBuilderForEncryption(
                ImmutableMap.of(), indexInSqlToString, preserveFormatting);
        return (LogicalPlan) realLogicalPlanBuilder.visit(tree);
    }

    /** Collect code-point masking ranges across an audit packet without applying its statement hints. */
    public void parseAuditStatementsForEncryption(String sql, Map<Pair<Integer, Integer>, String> ranges) {
        CommonTokenStream tokenStream = parseLeanTokens(sql);
        DorisParser.MultiStatementsContext tree =
                (DorisParser.MultiStatementsContext) toAst(tokenStream, DorisParser::multiStatements);
        ConnectContext caller = ConnectContext.get();
        if (caller == null) {
            collectAuditMaskRanges(tree, ranges);
        } else {
            // The production builder can set namespace and statement state even with no hints.
            ConnectContext auditContext = caller.createInternalQueryContext();
            auditContext.getSessionVariable().setEnableSqlCache(false);
            try (AutoCloseConnectContext scope = new AutoCloseConnectContext(auditContext);
                    StatementContext statementContext = new StatementContext(auditContext, null)) {
                scope.connectContext.setStatementContext(statementContext);
                collectAuditMaskRanges(tree, ranges);
            }
        }
    }

    private static void collectAuditMaskRanges(DorisParser.MultiStatementsContext tree,
            Map<Pair<Integer, Integer>, String> codePointRanges) {
        Map<Pair<Integer, Integer>, String> validationRanges = new TreeMap<>(new Pair.PairComparator<>());
        for (DorisParser.StatementContext statement : tree.statement()) {
            validationRanges.clear();
            try {
                // Keep the recovery path's per-statement checks. The shared visitor supplies the output ranges.
                LogicalPlanBuilder builder = new LogicalPlanBuilderForEncryption(ImmutableMap.of(), validationRanges) {
                    @Override
                    public LogicalPlan visitInsertTable(DorisParser.InsertTableContext insert) {
                        // Visit the INSERT expressions without constructing an executable command.
                        LogicalPlan query = visitQuery(insert.query());
                        parseInsertPartitionSpec(insert.partitionSpec());
                        return withCte(query, insert.cteContext);
                    }
                };
                ParserUtils.withOrigin(statement, () -> builder.visit(statement));
                AuditSqlRedactor.collectAuditRanges(statement, codePointRanges);
            } catch (RuntimeException e) {
                // Keep the other statements when one cannot be validated or masked.
                codePointRanges.put(Pair.of(statement.start.getStartIndex(), statement.stop.getStopIndex()),
                        NeedAuditEncryption.AUDIT_SQL_UNAVAILABLE);
            }
        }
    }

    /** parseForSyncMv */
    public Optional<String> parseForSyncMv(String sql) {
        return SqlModeHelper.withSqlMode(SqlModeHelper.currentMode(), () -> {
            CommonTokenStream tokenStream = parseLeanTokens(sql);
            ParserRuleContext tree = toAst(tokenStream, DorisParser::singleStatement);
            LogicalPlanBuilderForSyncMv logicalPlanBuilderForSyncMv = new LogicalPlanBuilderForSyncMv(
                    getHintMap(tokenStream, DorisParser::selectHint));
            logicalPlanBuilderForSyncMv.visit(tree);
            return logicalPlanBuilderForSyncMv.getQuerySql();
        });
    }

    /** get hint map */
    public static Map<Integer, ParserRuleContext> getHintMap(CommonTokenStream hintTokenStream,
                                                             Function<DorisParser, ParserRuleContext> parseFunction) {
        // parse hint first round
        // Repeated assignments in one query block must be applied in SQL text order.
        Map<Integer, ParserRuleContext> selectHintMap = Maps.newTreeMap();

        Iterator<Token> tokenIterator = hintTokenStream.getTokens().iterator();
        Token hintToken = tokenIterator.hasNext() ? tokenIterator.next() : null;
        while (hintToken != null && hintToken.getType() != DorisLexer.EOF) {
            // Token positions count a supplementary character such as an emoji as one character, so read
            // the hint from the token instead of cutting the SQL string.
            if (hintToken.getChannel() == 2 && hintToken.getText().startsWith("/*+")) {
                String hintSql = hintToken.getText().substring(3);
                DorisLexer newHintLexer = new DorisLexer(CaseInsensitiveStream.fromString(hintSql));
                CommonTokenStream newHintTokenStream = new CommonTokenStream(newHintLexer);
                DorisParser hintParser = new DorisParser(newHintTokenStream);
                ParserRuleContext hintContext = parseFunction.apply(hintParser);
                selectHintMap.put(hintToken.getStartIndex(), hintContext);
            }
            hintToken = tokenIterator.hasNext() ? tokenIterator.next() : null;
        }
        return selectHintMap;
    }

    /**
     * Parse a raw MTMV {@code refresh_hints} property value (e.g.
     * {@code "SET_VAR(query_timeout=600)"}) into ordered session variable overrides using the
     * same strict {@code SET_VAR} hint parser as {@code REFRESH /*+ SET_VAR(...) *\/ MATERIALIZED VIEW}.
     */
    public static Map<String, String> parseRefreshHints(String rawHints) {
        if (Strings.isNullOrEmpty(rawHints)) {
            return ImmutableMap.of();
        }
        // Always lex and decode stored refresh_hints under the default SQL mode so CREATE, ALTER,
        // and refresh interpret string literals identically regardless of session SQL mode.
        return SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT, () -> {
            boolean[] hasSyntaxError = new boolean[] {false};
            BaseErrorListener errorRecorder = new BaseErrorListener() {
                @Override
                public void syntaxError(Recognizer<?, ?> recognizer, Object offendingSymbol, int line,
                        int charPositionInLine, String msg, RecognitionException e) {
                    hasSyntaxError[0] = true;
                }
            };
            String hintSql = rawHints + "\n*/";
            DorisLexer hintLexer = new DorisLexer(CaseInsensitiveStream.fromString(hintSql));
            hintLexer.isNoBackslashEscapes = false;
            hintLexer.removeErrorListeners();
            hintLexer.addErrorListener(errorRecorder);
            CommonTokenStream hintTokenStream = new CommonTokenStream(hintLexer);
            hintTokenStream.fill();
            if (hasSyntaxError[0]) {
                throw new AnalysisException("Invalid hint syntax in refresh_hints: " + rawHints);
            }
            for (Token token : hintTokenStream.getTokens()) {
                if (token.getChannel() == 2 && token.getText().startsWith("/*+")) {
                    throw new AnalysisException("Invalid hint syntax in refresh_hints: " + rawHints);
                }
            }
            DorisParser hintParser = new DorisParser(hintTokenStream);
            hintParser.removeErrorListeners();
            hintParser.addErrorListener(errorRecorder);
            SelectHintContext selectHintContext = hintParser.selectHint();
            int expectedHintEndStart = rawHints.codePointCount(0, rawHints.length()) + 1;
            if (hasSyntaxError[0] || selectHintContext.HINT_END() == null
                    || selectHintContext.HINT_END().getSymbol().getStartIndex() != expectedHintEndStart
                    || hintTokenStream.LA(1) != Token.EOF) {
                throw new AnalysisException("Invalid hint syntax in refresh_hints: " + rawHints);
            }
            return new LogicalPlanBuilder(ImmutableMap.of()).extractStrictSetVarHints(selectHintContext);
        });
    }

    public static ParserRuleContext toAst(
            String sql, Function<DorisParser, ParserRuleContext> parseFunction) {
        return toAst(parseAllTokens(sql), parseFunction);
    }

    /** toAst */
    public static ParserRuleContext toAst(
            CommonTokenStream tokenStream, Function<DorisParser, ParserRuleContext> parseFunction) {
        return toAst(tokenStream, parseFunction, GlobalVariable.enable_ansi_query_organization_behavior);
    }

    private static ParserRuleContext toAst(CommonTokenStream tokenStream,
            Function<DorisParser, ParserRuleContext> parseFunction, boolean ansiSyntax) {
        DorisParser parser = new DorisParser(tokenStream);
        parser.ansiSQLSyntax = ansiSyntax;
        parser.removeErrorListeners();
        parser.addErrorListener(PARSE_ERROR_LISTENER);

        ParserRuleContext tree;
        try {
            // first, try parsing with potentially faster SLL mode
            parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
            tree = parseFunction.apply(parser);
        } catch (ParseCancellationException ex) {
            // if we fail, parse with LL mode
            tokenStream.seek(0); // rewind input stream
            parser.reset();

            parser.getInterpreter().setPredictionMode(PredictionMode.LL);
            tree = parseFunction.apply(parser);
        }
        return tree;
    }

    /**
     * removeCommentAndTrimBlank
     *
     * for example: select   \/*+SET_VAR(key=value)*\/ \/* trace_id: 1234 *\/ *,   a, \n b from table
     *
     * will be normalized to: select \/*+SET_VAR(key=value)*\/ * , a, b from table
     */
    public static String removeCommentAndTrimBlank(String sql) {
        CommonTokenStream tokenStream = parseAllTokens(sql);

        // maybe add more space char
        StringBuilder newSql = new StringBuilder((int) (sql.length() * 1.2));

        for (Token token : tokenStream.getTokens()) {
            int tokenType = token.getType();
            switch (tokenType) {
                case DorisLexer.SIMPLE_COMMENT:
                case DorisLexer.WS:
                case Recognizer.EOF:
                    break;
                case DorisLexer.BRACKETED_COMMENT:
                    String bracketedComment = token.getText();
                    // append hint
                    if (bracketedComment.startsWith("/*+")) {
                        newSql.append(bracketedComment);
                        newSql.append(" ");
                    }
                    break;
                default:
                    newSql.append(token.getText());
                    newSql.append(" ");
            }
        }
        return newSql.toString().trim();
    }

    private static CommonTokenStream parseAllTokens(String sql) {
        return parseTokens(sql, false);
    }

    private static CommonTokenStream parseLeanTokens(String sql) {
        return parseTokens(sql, true);
    }

    private static CommonTokenStream parseTokens(String sql, boolean leanTokenMode) {
        return parseTokens(sql, leanTokenMode, SqlModeHelper.readingMode());
    }

    private static CommonTokenStream parseTokens(String sql, boolean leanTokenMode, long lexerSqlMode) {
        DorisLexer lexer = new DorisLexer(CaseInsensitiveStream.fromString(sql));
        lexer.isNoBackslashEscapes = (lexerSqlMode & SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES) != 0;
        lexer.isLeanTokenMode = leanTokenMode;
        CommonTokenStream tokenStream = leanTokenMode
                ? new LeanTokenStream(lexer)
                : new CommonTokenStream(lexer);
        tokenStream.fill();
        return tokenStream;
    }

    /** Preserve source text used by ANTLR diagnostics without allocating hidden tokens. */
    private static final class LeanTokenStream extends CommonTokenStream {
        private LeanTokenStream(TokenSource tokenSource) {
            super(tokenSource);
        }

        @Override
        public String getText(Token start, Token stop) {
            if (start == null || stop == null || start.getType() == Token.EOF) {
                return "";
            }
            return getTokenSource().getInputStream().getText(
                    Interval.of(start.getStartIndex(), stop.getStopIndex()));
        }
    }
}
