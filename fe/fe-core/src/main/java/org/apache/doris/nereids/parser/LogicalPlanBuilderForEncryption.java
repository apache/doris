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

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.UserDesc;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.nereids.DorisParser;
import org.apache.doris.nereids.DorisParser.JobFromToClauseContext;
import org.apache.doris.nereids.trees.plans.commands.info.SetVarOp;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.SqlModeHelper;

import org.antlr.v4.runtime.ParserRuleContext;
import org.apache.commons.collections4.MapUtils;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**LogicalPlanBuilderForEncryption*/
public class LogicalPlanBuilderForEncryption extends LogicalPlanBuilder {
    private final Map<Pair<Integer, Integer>, String> indexInSqlToString;
    private final boolean preserveFormatting;

    public LogicalPlanBuilderForEncryption(Map<Integer, ParserRuleContext> selectHintMap,
                                           Map<Pair<Integer, Integer>, String> indexInSqlToString) {
        this(selectHintMap, indexInSqlToString, false);
    }

    public LogicalPlanBuilderForEncryption(Map<Integer, ParserRuleContext> selectHintMap,
            Map<Pair<Integer, Integer>, String> indexInSqlToString, boolean preserveFormatting) {
        super(selectHintMap);
        this.indexInSqlToString = Objects.requireNonNull(indexInSqlToString, "indexInSqlToString is null");
        this.preserveFormatting = preserveFormatting;
    }

    @Override
    public LogicalPlan visitCreateView(DorisParser.CreateViewContext ctx) {
        // The execution builder stores the query as text for deferred analysis.
        visitQuery(ctx.query());
        return super.visitCreateView(ctx);
    }

    @Override
    public LogicalPlan visitAlterView(DorisParser.AlterViewContext ctx) {
        // ALTER VIEW ... MODIFY COMMENT has no query body.
        if (ctx.query() != null) {
            visitQuery(ctx.query());
        }
        return super.visitAlterView(ctx);
    }

    @Override
    public Map<String, String> visitPropertyItemList(DorisParser.PropertyItemListContext ctx) {
        Map<String, String> properties = super.visitPropertyItemList(ctx);
        if (preserveFormatting && ctx != null) {
            for (DorisParser.PropertyItemContext property : ctx.properties) {
                String key = parsePropertyKey(property.key);
                String value = properties.get(key);
                // Ordinary keys such as driver_url can carry credentials inside their URL values.
                String redacted = DatasourcePrintableMap.HIDDEN_KEY.contains(key)
                        ? DatasourcePrintableMap.PASSWORD_MASK : DatasourcePrintableMap.redactProperty(key, value);
                if (!redacted.equals(value)) {
                    // Keep whitespace, comments, key spelling and the surrounding SQL unchanged.
                    String quote = property.value.getText().startsWith("\"") ? "\"" : "'";
                    String escaped = SqlModeHelper.hasNoBackSlashEscapes()
                            ? redacted : redacted.replace("\\", "\\\\");
                    indexInSqlToString.put(Pair.of(property.value.start.getStartIndex(),
                            property.value.stop.getStopIndex()), quote + escaped.replace(quote, quote + quote) + quote);
                }
            }
        }
        return properties;
    }

    // select into outfile clause
    @Override
    public LogicalPlan visitExplainableStatement(DorisParser.ExplainableStatementContext ctx) {
        if (ctx.outFileClause() != null && ctx.outFileClause().propertyClause() != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.outFileClause().propertyClause();
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitExplainableStatement(ctx);
    }

    // export into outfile clause
    @Override
    public BrokerDesc visitWithRemoteStorageSystem(DorisParser.WithRemoteStorageSystemContext ctx) {
        Map<String, String> properties = visitPropertyItemList(ctx.brokerProperties);
        encryptProperty(properties, ctx.brokerProperties.start.getStartIndex(),
                ctx.brokerProperties.stop.getStopIndex());
        return super.visitWithRemoteStorageSystem(ctx);
    }

    // load into outfile clause
    @Override
    public LogicalPlan visitLoad(DorisParser.LoadContext ctx) {
        if (ctx.withRemoteStorageSystem() != null) {
            Map<String, String> properties =
                    new HashMap<>(visitPropertyItemList(ctx.withRemoteStorageSystem().brokerProperties));
            encryptProperty(properties, ctx.withRemoteStorageSystem().brokerProperties.start.getStartIndex(),
                    ctx.withRemoteStorageSystem().brokerProperties.stop.getStopIndex());
        }
        return super.visitLoad(ctx);
    }

    // set password clause
    @Override
    public SetVarOp visitSetPassword(DorisParser.SetPasswordContext ctx) {
        encryptPassword(ctx.pwd.getStartIndex(), ctx.pwd.getStopIndex());
        return super.visitSetPassword(ctx);
    }

    // grant user identity clause
    @Override
    public UserDesc visitGrantUserIdentify(DorisParser.GrantUserIdentifyContext ctx) {
        if (ctx.pwd != null) {
            encryptPassword(ctx.pwd.getStartIndex(), ctx.pwd.getStopIndex());
        }
        return super.visitGrantUserIdentify(ctx);
    }

    // set ldap password clause
    @Override
    public SetVarOp visitSetLdapAdminPassword(DorisParser.SetLdapAdminPasswordContext ctx) {
        encryptPassword(ctx.pwd.getStartIndex(), ctx.pwd.getStopIndex());
        return super.visitSetLdapAdminPassword(ctx);
    }

    // create catalog clause
    @Override
    public LogicalPlan visitCreateCatalog(DorisParser.CreateCatalogContext ctx) {
        if (ctx.propertyClause() != null) {
            DorisParser.PropertyClauseContext context = ctx.propertyClause();
            encryptProperty(visitPropertyClause(context), context.fileProperties.start.getStartIndex(),
                    context.fileProperties.stop.getStopIndex());
        }
        return super.visitCreateCatalog(ctx);
    }

    // alter catalog clause (ALTER CATALOG ... SET PROPERTIES(...))
    @Override
    public LogicalPlan visitAlterCatalogProperties(DorisParser.AlterCatalogPropertiesContext ctx) {
        DorisParser.PropertyItemListContext properties = ctx.propertyItemList();
        encryptProperty(visitPropertyItemList(properties), properties.start.getStartIndex(),
                properties.stop.getStopIndex());
        return super.visitAlterCatalogProperties(ctx);
    }

    // create repository clause (CREATE [READ ONLY] REPOSITORY ... WITH <backend> ... PROPERTIES(...))
    @Override
    public LogicalPlan visitCreateRepository(DorisParser.CreateRepositoryContext ctx) {
        if (ctx.storageBackend() != null && ctx.storageBackend().properties != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.storageBackend().properties;
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitCreateRepository(ctx);
    }

    // alter repository clause (ALTER REPOSITORY ... PROPERTIES(...))
    @Override
    public LogicalPlan visitAlterRepository(DorisParser.AlterRepositoryContext ctx) {
        if (ctx.propertyClause() != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.propertyClause();
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitAlterRepository(ctx);
    }

    // create table clause
    @Override
    public LogicalPlan visitCreateTable(DorisParser.CreateTableContext ctx) {
        // property or ext property
        if (ctx.propertyClause() != null) {
            List<DorisParser.PropertyClauseContext> propertyClauseContexts = ctx.propertyClause();
            for (DorisParser.PropertyClauseContext propertyClauseContext : propertyClauseContexts) {
                if (propertyClauseContext != null) {
                    encryptProperty(visitPropertyClause(propertyClauseContext),
                            propertyClauseContext.fileProperties.start.getStartIndex(),
                            propertyClauseContext.fileProperties.stop.getStopIndex());
                }
            }
        }
        return super.visitCreateTable(ctx);
    }

    // create storage vault clause
    @Override
    public LogicalPlan visitCreateStorageVault(DorisParser.CreateStorageVaultContext ctx) {
        if (ctx.properties != null && ctx.properties.fileProperties != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.properties;
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitCreateStorageVault(ctx);
    }

    // create authentication integration clause
    @Override
    public LogicalPlan visitCreateAuthenticationIntegration(DorisParser.CreateAuthenticationIntegrationContext ctx) {
        if (ctx.properties != null && ctx.properties.fileProperties != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.properties;
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitCreateAuthenticationIntegration(ctx);
    }

    // alter storage vault clause
    @Override
    public LogicalPlan visitAlterStorageVault(DorisParser.AlterStorageVaultContext ctx) {
        if (ctx.properties != null && ctx.properties.fileProperties != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.properties;
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitAlterStorageVault(ctx);
    }

    // alter authentication integration properties clause
    @Override
    public LogicalPlan visitAlterAuthenticationIntegrationProperties(
            DorisParser.AlterAuthenticationIntegrationPropertiesContext ctx) {
        if (ctx.properties != null && ctx.properties.fileProperties != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.properties;
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitAlterAuthenticationIntegrationProperties(ctx);
    }

    @Override
    public LogicalPlan visitAlterResource(DorisParser.AlterResourceContext ctx) {
        if (ctx.propertyClause() != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.propertyClause();
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitAlterResource(ctx);
    }

    // select from tvf
    @Override
    public LogicalPlan visitTableValuedFunction(DorisParser.TableValuedFunctionContext ctx) {
        DorisParser.PropertyItemListContext properties = ctx.properties;
        if (properties != null) {
            encryptProperty(visitPropertyItemList(properties), properties.start.getStartIndex(),
                    properties.stop.getStopIndex());
        }
        return super.visitTableValuedFunction(ctx);
    }

    @Override
    public LogicalPlan visitInsertTable(DorisParser.InsertTableContext ctx) {
        // Mask query properties without constructing an execution sink that requires a session.
        // A CTE before INSERT is outside ctx.query(), so visit its queries explicitly.
        if (ctx.cteContext != null) {
            for (DorisParser.AliasQueryContext aliasQuery : ctx.cteContext.aliasQuery()) {
                visit(aliasQuery.query());
            }
        }
        // Static partition values can contain subqueries, even if sink analysis later rejects them.
        if (ctx.partitionSpec() != null) {
            for (DorisParser.PartitionKeyValueContext partitionKeyValue : ctx.partitionSpec().partitionKeyValue()) {
                visit(partitionKeyValue.expression());
            }
        }
        return visitQuery(ctx.query());
    }

    // INSERT INTO TVF has its own target properties, separate from source TVFs.
    @Override
    public LogicalPlan visitInsertIntoTVF(DorisParser.InsertIntoTVFContext ctx) {
        DorisParser.PropertyItemListContext properties = ctx.tvfProperties;
        encryptProperty(visitPropertyItemList(properties), properties.start.getStartIndex(),
                properties.stop.getStopIndex());
        return super.visitInsertIntoTVF(ctx);
    }

    // create job select tvf
    @Override
    public LogicalPlan visitCreateScheduledJob(DorisParser.CreateScheduledJobContext ctx) {
        if (ctx.dmlStatement() != null) {
            visit(ctx.dmlStatement());
        } else if (ctx.jobFromToClause() != null) {
            JobFromToClauseContext jobFromToClauseContext = ctx.jobFromToClause();
            encryptProperty(visitPropertyItemList(jobFromToClauseContext.sourceProperties),
                    jobFromToClauseContext.sourceProperties.start.getStartIndex(),
                    jobFromToClauseContext.sourceProperties.stop.getStopIndex());

        }
        return super.visitCreateScheduledJob(ctx);
    }

    // alter job select tvf
    @Override
    public LogicalPlan visitAlterJob(DorisParser.AlterJobContext ctx) {
        if (ctx.dmlStatement() != null) {
            visit(ctx.dmlStatement());
        } else if (ctx.jobFromToClause() != null) {
            JobFromToClauseContext jobFromToClauseContext = ctx.jobFromToClause();
            encryptProperty(visitPropertyItemList(jobFromToClauseContext.sourceProperties),
                    jobFromToClauseContext.sourceProperties.start.getStartIndex(),
                    jobFromToClauseContext.sourceProperties.stop.getStopIndex());

        }
        return super.visitAlterJob(ctx);
    }

    @Override
    public LogicalPlan visitCreateResource(DorisParser.CreateResourceContext ctx) {
        if (ctx.properties != null) {
            DorisParser.PropertyClauseContext propertyClauseContext = ctx.properties;
            encryptProperty(visitPropertyClause(propertyClauseContext),
                    propertyClauseContext.fileProperties.start.getStartIndex(),
                    propertyClauseContext.fileProperties.stop.getStopIndex());
        }
        return super.visitCreateResource(ctx);
    }

    private void encryptProperty(Map<String, String> properties, int start, int stop) {
        if (!preserveFormatting && MapUtils.isNotEmpty(properties)) {
            Map<String, String> masked = new LinkedHashMap<>(properties);
            masked.replaceAll((key, value) -> AuditSqlRedactor.isAdditionalCredentialProperty(key)
                    ? DatasourcePrintableMap.PASSWORD_MASK : value);
            DatasourcePrintableMap<String, String> printableMap = new DatasourcePrintableMap<>(masked, "=",
                    true, false, true);
            indexInSqlToString.put(Pair.of(start, stop), printableMap.toString());
        }
    }

    private void encryptPassword(int start, int stop) {
        indexInSqlToString.put(Pair.of(start, stop), "'*XXX'");
    }
}
