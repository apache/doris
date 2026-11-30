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
import org.apache.doris.load.routineload.kafka.KafkaConfiguration;
import org.apache.doris.nereids.DorisParser;
import org.apache.doris.nereids.DorisParserBaseVisitor;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo;
import org.apache.doris.nereids.util.SqlLiteralUtils;

import com.google.common.collect.ImmutableMap;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;

import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/** Collects credential ranges from command syntax, including property lists nested inside other clauses. */
public final class AuditSqlRedactor extends DorisParserBaseVisitor<Void> {
    private final TreeMap<Pair<Integer, Integer>, String> replacements = new TreeMap<>(new Pair.PairComparator<>());
    private boolean hasCredentials;

    private AuditSqlRedactor() {
    }

    /** SQL safe for the audit event, with the credential flag used to suppress unsafe error details. */
    public record RedactedCommand(String sql, boolean hasCredentials) {
    }

    /** Collect credential ranges from the parsed statement and apply them to the original SQL. */
    public static RedactedCommand redactCommand(String sql, boolean normalizeProperties) {
        if (sql == null || sql.isEmpty()) {
            return new RedactedCommand(sql, false);
        }
        AuditSqlRedactor redactor = new AuditSqlRedactor();
        ParserRuleContext tree = NereidsParser.toAst(sql, DorisParser::singleStatement);
        if (normalizeProperties) {
            // Keep existing audit formatting when the command has a property-list renderer.
            try {
                new LogicalPlanBuilderForEncryption(ImmutableMap.of(), redactor.replacements).visit(tree);
            } catch (RuntimeException e) {
                // A syntax walk also works for commands that cannot be rebuilt in the audit context.
                redactor.replacements.clear();
            }
        }
        redactor.visit(tree);
        return new RedactedCommand(BaseViewInfo.rewriteSql(redactor.replacements, sql), redactor.hasCredentials);
    }

    @Override
    public Void visitPropertyItem(DorisParser.PropertyItemContext ctx) {
        if (ctx.key.constant() instanceof DorisParser.PlaceholderContext
                || ctx.value.constant() instanceof DorisParser.PlaceholderContext) {
            // The template alone cannot determine whether a bound property contains a credential.
            replace(ctx.value.start, ctx.value.stop, DatasourcePrintableMap.PASSWORD_MASK);
            return null;
        }
        String key = LogicalPlanBuilder.decodePropertyKey(ctx.key);
        String value = LogicalPlanBuilder.decodePropertyValue(ctx.value);
        boolean sensitive = isAdditionalCredentialProperty(key) || DatasourcePrintableMap.HIDDEN_KEY.contains(key);
        String masked = sensitive ? DatasourcePrintableMap.PASSWORD_MASK
                : DatasourcePrintableMap.redactProperty(key, value);
        if (sensitive || !masked.equals(value)) {
            replace(ctx.value.start, ctx.value.stop, masked);
        }
        return null;
    }

    static boolean isAdditionalCredentialProperty(String key) {
        // The short names are used by stage and KMS commands. Routine Load uses a pass-through namespace.
        String lowerKey = key.toLowerCase(Locale.ROOT);
        return "ak".equals(lowerKey) || "sk".equals(lowerKey)
                || (lowerKey.startsWith("property.") && KafkaConfiguration.isSensitiveProperty(
                        key.substring("property.".length())));
    }

    @Override
    public Void visitGrantUserIdentify(DorisParser.GrantUserIdentifyContext ctx) {
        if (ctx.pwd != null) {
            mask(ctx.pwd);
        }
        return null;
    }

    @Override
    public Void visitSetPassword(DorisParser.SetPasswordContext ctx) {
        mask(ctx.pwd);
        return null;
    }

    @Override
    public Void visitSetLdapAdminPassword(DorisParser.SetLdapAdminPasswordContext ctx) {
        mask(ctx.pwd);
        return null;
    }

    @Override
    public Void visitCreateEncryptkey(DorisParser.CreateEncryptkeyContext ctx) {
        mask(ctx.STRING_LITERAL().getSymbol());
        return null;
    }

    @Override
    public Void visitStorageBackend(DorisParser.StorageBackendContext ctx) {
        redactLocation(ctx.STRING_LITERAL().getSymbol());
        return visitChildren(ctx);
    }

    @Override
    public Void visitInstallPlugin(DorisParser.InstallPluginContext ctx) {
        redactLocation(ctx.source.start);
        return visitChildren(ctx);
    }

    private void redactLocation(Token location) {
        String value = decode(location.getText());
        String masked = DatasourcePrintableMap.redactProperty("location", value);
        if (!value.equals(masked)) {
            replace(location, location, masked);
        }
    }

    private void replace(Token first, Token last, String value) {
        hasCredentials = true;
        Pair<Integer, Integer> range = Pair.of(first.getStartIndex(), last.getStopIndex());
        Map.Entry<Pair<Integer, Integer>, String> enclosing = replacements.ceilingEntry(range);
        if (enclosing == null || enclosing.getKey().first > range.first) {
            replacements.put(range, SqlLiteralUtils.quoteStringLiteral(value));
        }
    }

    private void mask(Token token) {
        replace(token, token, DatasourcePrintableMap.PASSWORD_MASK);
    }

    private static String decode(String token) {
        return token.startsWith("'") || token.startsWith("\"") ? SqlLiteralUtils.parseStringLiteral(token) : token;
    }
}
