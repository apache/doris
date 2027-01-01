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

import org.apache.doris.common.Pair;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.common.util.SqlUtils;
import org.apache.doris.load.routineload.kafka.KafkaConfiguration;
import org.apache.doris.load.routineload.kinesis.KinesisConfiguration;
import org.apache.doris.nereids.DorisParser;
import org.apache.doris.nereids.DorisParserBaseVisitor;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo;
import org.apache.doris.nereids.util.SqlLiteralUtils;
import org.apache.doris.qe.SqlModeHelper;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Collects credential ranges from SQL syntax, including property lists nested inside other clauses. */
public final class AuditSqlRedactor extends DorisParserBaseVisitor<Void> {
    private static final Pattern CREDENTIAL_CLAUSE = Pattern.compile(
            "PROPERTY|IDENTIFIED|PASSWORD|ENCRYPTKEY|LOCATION|PLUGIN|OUTFILE",
            Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE);

    private final TreeMap<Pair<Integer, Integer>, String> replacements = new TreeMap<>(new Pair.PairComparator<>());
    private final boolean normalizeProperties;
    private boolean hasCredentials;
    private boolean usesDynamicPropertyMasking;

    private AuditSqlRedactor(boolean normalizeProperties) {
        this.normalizeProperties = normalizeProperties;
    }

    /** SQL safe for the audit event, with the credential flag used to suppress unsafe error details. */
    public record RedactedCommand(String sql, boolean hasCredentials, boolean usesDynamicPropertyMasking) {
        public RedactedCommand(String sql, boolean hasCredentials) {
            this(sql, hasCredentials, false);
        }
    }

    /** Collect credential ranges from the parsed statement and apply them to the original SQL. */
    public static RedactedCommand redactCommand(String sql, boolean normalizeProperties) {
        return redact(sql, normalizeProperties, false);
    }

    /** Mask a packet that can contain multiple statements. */
    public static RedactedCommand redactStatements(String sql, boolean normalizeProperties) {
        return redact(sql, normalizeProperties, true);
    }

    static void collectAuditRanges(DorisParser.StatementContext statement, Map<Pair<Integer, Integer>, String> ranges) {
        AuditSqlRedactor redactor = new AuditSqlRedactor(true);
        redactor.visit(statement);
        ranges.putAll(redactor.replacements);
    }

    /** Fast precheck for already parsed SQL. Unknown or invalid SQL must go through the parser. */
    public static boolean mayContainCredentials(String sql) {
        // propertyItem requires an equals sign and is enclosed in parentheses, except for SET PROPERTY.
        // The remaining credential forms require one of the keywords above (PASSWORD also covers LDAP_ADMIN_PASSWORD).
        return sql != null && ((sql.indexOf('=') >= 0 && sql.indexOf('(') >= 0)
                || CREDENTIAL_CLAUSE.matcher(sql).find());
    }

    private static RedactedCommand redact(String sql, boolean normalizeProperties, boolean multiStatement) {
        if (sql == null || sql.isEmpty()) {
            return new RedactedCommand(sql, false);
        }
        AuditSqlRedactor redactor = new AuditSqlRedactor(normalizeProperties);
        ParserRuleContext tree = NereidsParser.toAst(sql,
                multiStatement ? DorisParser::multiStatements : DorisParser::singleStatement);
        redactor.visit(tree);
        String rendered = redactor.replacements.isEmpty() ? sql : BaseViewInfo.rewriteSql(redactor.replacements, sql);
        return new RedactedCommand(rendered, redactor.hasCredentials, redactor.usesDynamicPropertyMasking);
    }

    @Override
    public Void visitPropertyItemList(DorisParser.PropertyItemListContext ctx) {
        if (!normalizeProperties || !usesNormalizedPropertyList(ctx)
                || ctx.properties.stream().anyMatch(AuditSqlRedactor::hasPropertyPlaceholder)) {
            return visitChildren(ctx);
        }

        // Render established audit property lists directly from syntax. Consuming the whole list here
        // also prevents overlapping per-value replacements and avoids rebuilding an execution plan.
        Map<String, String> properties = new LinkedHashMap<>();
        for (DorisParser.PropertyItemContext item : ctx.properties) {
            String key = LogicalPlanBuilder.decodePropertyKey(item.key);
            String value = LogicalPlanBuilder.decodePropertyValue(item.value);
            String masked = maskProperty(key, value);
            properties.put(key, masked == null ? value : masked);
            hasCredentials |= masked != null;
        }
        usesDynamicPropertyMasking = true;
        String rendered = new DatasourcePrintableMap<>(properties, "=", true, false).toString();
        replace(ctx.start, ctx.stop, rendered);
        return null;
    }

    private static boolean usesNormalizedPropertyList(DorisParser.PropertyItemListContext ctx) {
        ParserRuleContext parent = ctx.getParent();
        if (parent instanceof DorisParser.PropertyClauseContext) {
            parent = parent.getParent();
            return parent instanceof DorisParser.OutFileClauseContext
                    || parent instanceof DorisParser.CreateCatalogContext
                    || parent instanceof DorisParser.StorageBackendContext
                    || parent instanceof DorisParser.AlterRepositoryContext
                    || parent instanceof DorisParser.CreateTableContext
                    || parent instanceof DorisParser.CreateStorageVaultContext
                    || parent instanceof DorisParser.AlterStorageVaultContext
                    || parent instanceof DorisParser.CreateAuthenticationIntegrationContext
                    || parent instanceof DorisParser.AlterAuthenticationIntegrationPropertiesContext
                    || parent instanceof DorisParser.CreateResourceContext
                    || parent instanceof DorisParser.AlterResourceContext;
        }
        return parent instanceof DorisParser.WithRemoteStorageSystemContext
                || parent instanceof DorisParser.AlterCatalogPropertiesContext
                || parent instanceof DorisParser.TableValuedFunctionContext
                || (parent instanceof DorisParser.JobFromToClauseContext
                        && ((DorisParser.JobFromToClauseContext) parent).sourceProperties == ctx);
    }

    @Override
    public Void visitPropertyItem(DorisParser.PropertyItemContext ctx) {
        if (hasPropertyPlaceholder(ctx)) {
            // The template alone cannot determine whether a bound property contains a credential.
            maskPropertyValue(ctx, DatasourcePrintableMap.PASSWORD_MASK);
            return null;
        }
        String key = LogicalPlanBuilder.decodePropertyKey(ctx.key);
        String value = LogicalPlanBuilder.decodePropertyValue(ctx.value);
        String masked = maskProperty(key, value);
        if (masked != null) {
            maskPropertyValue(ctx, masked);
        }
        return null;
    }

    private static boolean hasPropertyPlaceholder(DorisParser.PropertyItemContext ctx) {
        return ctx.key.constant() instanceof DorisParser.PlaceholderContext
                || ctx.value.constant() instanceof DorisParser.PlaceholderContext;
    }

    private String maskProperty(String key, String value) {
        usesDynamicPropertyMasking = true;
        if (isAdditionalCredentialProperty(key) || DatasourcePrintableMap.HIDDEN_KEY.contains(key)) {
            return DatasourcePrintableMap.PASSWORD_MASK;
        }
        String masked = DatasourcePrintableMap.redactProperty(key, value);
        if (!masked.equals(value)) {
            return masked;
        }
        return DatasourcePrintableMap.PASSWORD_MASK.equals(value) && DatasourcePrintableMap.isSensitiveKey(key)
                ? masked : null;
    }

    private void maskPropertyValue(DorisParser.PropertyItemContext ctx, String masked) {
        String literal = ctx.value.start.getText().startsWith("'")
                ? SqlUtils.quoteSingleQuotedStringLiteral(masked, SqlModeHelper.hasNoBackSlashEscapes())
                : SqlLiteralUtils.quoteStringLiteral(masked);
        hasCredentials = true;
        replace(ctx.value.start, ctx.value.stop, literal);
    }

    static boolean isAdditionalCredentialProperty(String key) {
        // The short names are used by stage and KMS commands. Routine Load uses pass-through property.* and aws.* keys.
        String lowerKey = key.toLowerCase(Locale.ROOT);
        return "ak".equals(lowerKey) || "sk".equals(lowerKey)
                || (lowerKey.startsWith("property.") && KafkaConfiguration.isSensitiveProperty(key))
                || KinesisConfiguration.isSensitiveProperty(key);
    }

    @Override
    public Void visitGrantUserIdentify(DorisParser.GrantUserIdentifyContext ctx) {
        if (ctx.pwd != null) {
            maskPassword(ctx.pwd);
        }
        return null;
    }

    @Override
    public Void visitSetPassword(DorisParser.SetPasswordContext ctx) {
        maskPassword(ctx.pwd);
        return null;
    }

    @Override
    public Void visitSetLdapAdminPassword(DorisParser.SetLdapAdminPasswordContext ctx) {
        maskPassword(ctx.pwd);
        return null;
    }

    @Override
    public Void visitCreateEncryptkey(DorisParser.CreateEncryptkeyContext ctx) {
        Token token = ctx.STRING_LITERAL().getSymbol();
        hasCredentials = true;
        replace(token, token, SqlLiteralUtils.quoteStringLiteral(DatasourcePrintableMap.PASSWORD_MASK));
        return null;
    }

    @Override
    public Void visitStorageBackend(DorisParser.StorageBackendContext ctx) {
        redactLocation(ctx.STRING_LITERAL().getSymbol());
        return visitChildren(ctx);
    }

    @Override
    public Void visitInstallPlugin(DorisParser.InstallPluginContext ctx) {
        DorisParser.IdentifierOrTextContext source = ctx.source;
        String value = source.identifier() == null ? decode(source.start.getText()) : source.identifier().getText();
        redactLocation(source.start, value);
        return visitChildren(ctx);
    }

    @Override
    public Void visitOutFileClause(DorisParser.OutFileClauseContext ctx) {
        if (ctx.filePath instanceof DorisParser.StringLiteralContext) {
            DorisParser.StringLiteralContext path = (DorisParser.StringLiteralContext) ctx.filePath;
            redactLocation(path.STRING_LITERAL().getSymbol());
        }
        return visitChildren(ctx);
    }

    private void redactLocation(Token location) {
        redactLocation(location, decode(location.getText()));
    }

    private void redactLocation(Token location, String value) {
        usesDynamicPropertyMasking = true;
        String masked = DatasourcePrintableMap.redactProperty("location", value);
        if (!value.equals(masked)) {
            hasCredentials = true;
            replace(location, location, SqlLiteralUtils.quoteStringLiteral(masked));
        }
    }

    private void replace(Token first, Token last, String value) {
        replacements.put(Pair.of(first.getStartIndex(), last.getStopIndex()), value);
    }

    private void maskPassword(Token token) {
        hasCredentials = true;
        replace(token, token, "'*XXX'");
    }

    private static String decode(String token) {
        return token.startsWith("'") || token.startsWith("\"") ? SqlLiteralUtils.parseStringLiteral(token) : token;
    }
}
