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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.StmtType;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Pair;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.base.JobExecuteType;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.extensions.insert.streaming.DataSourceConfigValidator;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingJobProperties;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.nereids.DorisLexer;
import org.apache.doris.nereids.DorisParser;
import org.apache.doris.nereids.analyzer.UnboundTVFRelation;
import org.apache.doris.nereids.parser.LogicalPlanBuilder;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.tablefunction.CdcStreamTableValuedFunction;

import com.google.common.base.Preconditions;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.Token;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * alter job command.
 */
public class AlterJobCommand extends AlterCommand implements ForwardWithSync, NeedAuditEncryption {
    // exclude job name prefix, which is used by inner job
    private static final String excludeJobNamePrefix = "inner_";
    private final String jobName;
    private final Map<String, String> properties;
    private final String sql;
    private final String sourceType;
    private final String targetDb;
    private final Map<String, String> sourceProperties;
    private final Map<String, String> targetProperties;

    /**
     * AlterJobCommand constructor.
     */
    public AlterJobCommand(String jobName,
            Map<String, String> properties,
            String sql,
            String sourceType,
            String targetDb,
            Map<String, String> sourceProperties,
            Map<String, String> targetProperties) {
        super(PlanType.ALTER_JOB_COMMAND);
        this.jobName = jobName;
        this.properties = properties;
        this.sql = sql;
        this.sourceType = sourceType;
        this.targetDb = targetDb;
        this.sourceProperties = sourceProperties;
        this.targetProperties = targetProperties;
    }

    public String getJobName() {
        return jobName;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public String getSql() {
        return sql;
    }

    public String getSourceType() {
        return sourceType;
    }

    public String getTargetDb() {
        return targetDb;
    }

    public Map<String, String> getSourceProperties() {
        return sourceProperties;
    }

    public Map<String, String> getTargetProperties() {
        return targetProperties;
    }

    @Override
    public StmtType stmtType() {
        return StmtType.ALTER;
    }

    @Override
    public void doRun(ConnectContext ctx, StmtExecutor executor) throws Exception {
        validate();
        AbstractJob job = ctx.getEnv().getJobManager().getJobByName(jobName);
        if (job instanceof StreamingInsertJob) {
            ((StreamingInsertJob) job).prepareIncludeTables(this);
        }
        ctx.getEnv().getJobManager().alterJob(this);
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitAlterJobCommand(this, context);
    }

    private void validate() throws Exception {
        if (jobName.startsWith(excludeJobNamePrefix)) {
            throw new AnalysisException("Can't alter inner job");
        }
        AbstractJob job = Env.getCurrentEnv().getJobManager().getJobByName(jobName);
        if (!JobStatus.PAUSED.equals(job.getJobStatus())) {
            throw new AnalysisException("Only PAUSED job can be altered");
        }
        if (job.getJobConfig().getExecuteType().equals(JobExecuteType.STREAMING)
                && job instanceof StreamingInsertJob) {
            StreamingInsertJob streamingJob = (StreamingInsertJob) job;
            streamingJob.checkPrivilege(ConnectContext.get());

            if (sourceType == null) {
                boolean propModified =
                        isPropertiesModified(streamingJob.getProperties(), this.getProperties());
                if (propModified) {
                    validateProps(streamingJob);
                }
                boolean sqlModified = isSqlModified(streamingJob.getExecuteSql());
                if (sqlModified) {
                    checkUnmodifiableProperties(streamingJob);
                }
                if (!propModified && !sqlModified) {
                    throw new AnalysisException("No properties or sql changed in ALTER JOB");
                }
            } else {
                if (!sourceType.toUpperCase().equals(streamingJob.getDataSourceType().name())) {
                    throw new AnalysisException("source type can't be modified in ALTER JOB");
                }

                if (StringUtils.isNotEmpty(targetDb) && !targetDb.equals(streamingJob.getTargetDb())) {
                    throw new AnalysisException("target database can't be modified in ALTER JOB");
                }

                boolean propModified = isPropertiesModified(streamingJob.getProperties(), this.getProperties());
                if (propModified) {
                    validateProps(streamingJob);
                }

                boolean sourcePropModified =
                        isPropertiesModified(streamingJob.getSourceProperties(), this.getSourceProperties());
                if (sourcePropModified) {
                    checkUnmodifiableSourceProperties(streamingJob.getSourceProperties());
                    Map<String, String> propertiesToValidate = new HashMap<>(this.getSourceProperties());
                    // Source identity checks above ensure the persisted URL is unchanged.
                    propertiesToValidate.remove(DataSourceConfigKeys.JDBC_URL);
                    DataSourceConfigValidator.validateSource(propertiesToValidate,
                            streamingJob.getDataSourceType().name());
                }

                boolean targetPropModified =
                        isPropertiesModified(streamingJob.getTargetProperties(), this.getTargetProperties());
                if (targetPropModified) {
                    DataSourceConfigValidator.validateTarget(this.getTargetProperties());
                }
                if (!propModified && !targetPropModified && !sourcePropModified
                        && !sourceProperties.containsKey(DataSourceConfigKeys.INCLUDE_TABLES)) {
                    throw new AnalysisException("No properties or source or target properties changed in ALTER JOB");
                }
            }
        } else {
            throw new AnalysisException("Unsupported job type for ALTER:" + job.getJobType());
        }
    }

    /** Return the requested table set, or null when include_tables is unchanged. */
    public List<String> getIncludeTables() throws AnalysisException {
        if (!sourceProperties.containsKey(DataSourceConfigKeys.INCLUDE_TABLES)) {
            return null;
        }
        String tables = StreamingJobUtils.normalizeSourceTableProperties(sourceProperties)
                .get(DataSourceConfigKeys.INCLUDE_TABLES);
        if (StringUtils.isBlank(tables)) {
            throw new AnalysisException("include_tables cannot be empty");
        }
        List<String> result = new ArrayList<>(new LinkedHashSet<>(Arrays.asList(tables.split(","))));
        if (result.isEmpty()) {
            throw new AnalysisException("include_tables cannot be empty");
        }
        return result;
    }

    private void checkUnmodifiableSourceProperties(Map<String, String> originSourceProperties) {
        if (sourceProperties.containsKey(DataSourceConfigKeys.JDBC_URL)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.JDBC_URL),
                    sourceProperties.get(DataSourceConfigKeys.JDBC_URL)),
                    "The jdbc_url property cannot be modified in ALTER JOB");
        }

        if (sourceProperties.containsKey(DataSourceConfigKeys.DATABASE)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.DATABASE),
                    sourceProperties.get(DataSourceConfigKeys.DATABASE)),
                    "The database property cannot be modified in ALTER JOB");
        }

        if (sourceProperties.containsKey(DataSourceConfigKeys.SCHEMA)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.SCHEMA),
                    sourceProperties.get(DataSourceConfigKeys.SCHEMA)),
                    "The schema property cannot be modified in ALTER JOB");
        }

        if (sourceProperties.containsKey(DataSourceConfigKeys.EXCLUDE_TABLES)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.EXCLUDE_TABLES),
                    sourceProperties.get(DataSourceConfigKeys.EXCLUDE_TABLES)),
                    "The exclude_tables property cannot be modified in ALTER JOB");
        }

        if (sourceProperties.containsKey(DataSourceConfigKeys.OFFSET)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.OFFSET),
                    sourceProperties.get(DataSourceConfigKeys.OFFSET)),
                    "The offset in source properties cannot be modified in ALTER JOB. "
                    + "Use PROPERTIES('offset'='{...}') to alter offset");
        }

        String tablePrefix = DataSourceConfigKeys.TABLE + ".";
        for (String key : sourceProperties.keySet()) {
            if (!key.startsWith(tablePrefix)) {
                continue;
            }
            if (key.endsWith("." + DataSourceConfigKeys.TABLE_EXCLUDE_COLUMNS_SUFFIX)
                    || key.endsWith("." + DataSourceConfigKeys.TABLE_TARGET_TABLE_SUFFIX)) {
                Preconditions.checkArgument(Objects.equals(
                        originSourceProperties.get(key),
                        sourceProperties.get(key)),
                        "The " + key + " property cannot be modified in ALTER JOB");
            }
        }

        // slot_name / publication_name decide Doris-vs-user ownership at create time; flipping
        // them afterwards would orphan Doris-created resources or let Doris drop user-owned ones.
        if (sourceProperties.containsKey(DataSourceConfigKeys.SLOT_NAME)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.SLOT_NAME),
                    sourceProperties.get(DataSourceConfigKeys.SLOT_NAME)),
                    "The slot_name property cannot be modified in ALTER JOB");
        }

        if (sourceProperties.containsKey(DataSourceConfigKeys.PUBLICATION_NAME)) {
            Preconditions.checkArgument(Objects.equals(
                    originSourceProperties.get(DataSourceConfigKeys.PUBLICATION_NAME),
                    sourceProperties.get(DataSourceConfigKeys.PUBLICATION_NAME)),
                    "The publication_name property cannot be modified in ALTER JOB");
        }
    }

    private void validateProps(StreamingInsertJob streamingJob) throws Exception {
        StreamingJobProperties originJobProperties =
                new StreamingJobProperties(streamingJob.getProperties());
        Map<String, String> mergedProperties = new HashMap<>(streamingJob.getProperties());
        mergedProperties.putAll(properties);
        StreamingJobProperties updatedJobProperties = new StreamingJobProperties(mergedProperties);
        updatedJobProperties.validate();
        if (streamingJob.isTvfJob()
                && originJobProperties.getSessionVariable(VariableMgr.newSessionVariable()).getSqlMode()
                        != updatedJobProperties.getSessionVariable(VariableMgr.newSessionVariable()).getSqlMode()) {
            throw new AnalysisException("session.sql_mode cannot be modified in ALTER JOB");
        }
        if (!originJobProperties.getS3IngestionMode().equals(updatedJobProperties.getS3IngestionMode())
                || !StringUtils.equalsIgnoreCase(originJobProperties.getS3EventSource(),
                        updatedJobProperties.getS3EventSource())
                || !Objects.equals(originJobProperties.getS3SqsQueueUrl(),
                        updatedJobProperties.getS3SqsQueueUrl())) {
            throw new AnalysisException("s3.ingestion_mode, s3.event.source and s3.sqs.queue_url cannot be altered");
        }
        String offset = properties.get(StreamingJobProperties.OFFSET_PROPERTY);
        if (offset != null) {
            streamingJob.validateAlterOffset(offset);
            streamingJob.validateOffset(offset);
        }
    }

    /**
     * Check if there are any unmodifiable properties in TVF
     * and keep the query outside TVF properties unchanged.
     */
    private void checkUnmodifiableProperties(StreamingInsertJob job) throws AnalysisException {
        long sqlMode = job.getSqlMode();
        Pair<List<Pair<Integer, String>>, UnboundTVFRelation> origin = SqlModeHelper.withSqlMode(sqlMode,
                () -> getQueryAndTvf(job.getExecuteSql()));
        Pair<List<Pair<Integer, String>>, UnboundTVFRelation> input = SqlModeHelper.withSqlMode(sqlMode,
                () -> getQueryAndTvf(sql));
        Preconditions.checkArgument(origin.first.equals(input.first),
                "The query outside TVF properties cannot be modified in ALTER JOB");

        Map<String, String> originProperties = origin.second.getProperties().getMap();
        Map<String, String> inputProperties = input.second.getProperties().getMap();
        Map<String, String> originIgnoreCase = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        originIgnoreCase.putAll(originProperties);
        Map<String, String> inputIgnoreCase = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        inputIgnoreCase.putAll(inputProperties);
        Preconditions.checkArgument(originIgnoreCase.size() == originProperties.size()
                        && inputIgnoreCase.size() == inputProperties.size(),
                "Duplicate TVF property names differing only in case are not supported in ALTER JOB");
        switch (origin.second.getFunctionName().toLowerCase(Locale.ROOT)) {
            case "s3":
                Preconditions.checkArgument(Objects.equals(originIgnoreCase.get("uri"), inputIgnoreCase.get("uri")),
                        "The uri property cannot be modified in ALTER JOB");
                break;
            case "cdc_stream":
                // type, jdbc_url, database, schema, and table identify the source and cannot be changed.
                // snapshot_split_key determines persisted split boundaries and cannot be changed.
                // slot_name / publication_name are fixed at create time to keep ownership stable.
                // user, password, driver_url, driver_class, etc. are modifiable (credential rotation).
                for (String unmodifiable : new String[] {
                        DataSourceConfigKeys.TYPE,
                        DataSourceConfigKeys.JDBC_URL,
                        DataSourceConfigKeys.DATABASE,
                        DataSourceConfigKeys.SCHEMA,
                        DataSourceConfigKeys.TABLE,
                        DataSourceConfigKeys.SNAPSHOT_SPLIT_KEY,
                        DataSourceConfigKeys.SLOT_NAME,
                        DataSourceConfigKeys.PUBLICATION_NAME}) {
                    Preconditions.checkArgument(Objects.equals(originProperties.get(unmodifiable),
                                    inputProperties.get(unmodifiable)),
                            "The '%s' property cannot be modified in ALTER JOB for cdc_stream", unmodifiable);
                }
                // Resolve certificates in the job's database while retaining the ALTER caller's identity.
                new CdcStreamTableValuedFunction(inputProperties, false, job.getDbId())
                        .checkAuth(ConnectContext.get());
                break;
            default:
                throw new IllegalArgumentException("Unsupported tvf type:" + origin.second.getFunctionName());
        }
    }

    private Pair<List<Pair<Integer, String>>, UnboundTVFRelation> getQueryAndTvf(String sql) {
        DorisLexer lexer = (DorisLexer) NereidsParser.scan(sql);
        lexer.isNoBackslashEscapes = SqlModeHelper.hasNoBackSlashEscapes();
        CommonTokenStream tokens = new CommonTokenStream(lexer);
        tokens.fill();
        Map<UnboundTVFRelation, Pair<Integer, Integer>> propertyRanges = new IdentityHashMap<>();
        LogicalPlanBuilder builder = new LogicalPlanBuilder(Collections.emptyMap()) {
            @Override
            public LogicalPlan visitTableValuedFunction(DorisParser.TableValuedFunctionContext ctx) {
                LogicalPlan relation = super.visitTableValuedFunction(ctx);
                UnboundTVFRelation tvf = relation.<UnboundTVFRelation>collectToList(
                        UnboundTVFRelation.class::isInstance).get(0);
                propertyRanges.put(tvf, Pair.of(ctx.LEFT_PAREN().getSymbol().getTokenIndex(),
                        ctx.RIGHT_PAREN().getSymbol().getTokenIndex()));
                return relation;
            }
        };
        LogicalPlan plan = (LogicalPlan) builder.visit(NereidsParser.toAst(tokens, DorisParser::singleStatement));
        Preconditions.checkArgument(plan instanceof InsertIntoTableCommand,
                "Streaming jobs only support INSERT statements");
        List<UnboundTVFRelation> relations = ((InsertIntoTableCommand) plan).getAllTVFRelation();
        Preconditions.checkArgument(relations.size() == 1, "Only support one source in insert streaming job");
        Pair<Integer, Integer> range = propertyRanges.get(relations.get(0));
        // Keep hints everywhere; only the main source's property tokens may change.
        List<Pair<Integer, String>> query = tokens.getTokens().stream()
                .filter(token -> token.getType() != Token.EOF)
                .filter(token -> token.getChannel() == Token.DEFAULT_CHANNEL
                        || token.getType() == DorisLexer.BRACKETED_COMMENT && token.getText().startsWith("/*+"))
                .filter(token -> token.getTokenIndex() <= range.first || token.getTokenIndex() >= range.second
                        || token.getType() == DorisLexer.BRACKETED_COMMENT)
                .map(token -> Pair.of(token.getType(), token.getText()))
                .collect(Collectors.toList());
        return Pair.of(query, relations.get(0));
    }

    private boolean isPropertiesModified(Map<String, String> originProps, Map<String, String> modifiedProps) {
        if (modifiedProps == null || modifiedProps.isEmpty()) {
            return false;
        }
        if (!Objects.equals(modifiedProps, originProps)) {
            return true;
        }
        return false;
    }

    private boolean isSqlModified(String originSql) {
        if (originSql == null || originSql.isEmpty() || sql == null || sql.isEmpty()) {
            return false;
        }
        if (!originSql.equals(this.sql)) {
            return true;
        }
        return false;
    }

    @Override
    public boolean needAuditEncryption() {
        return true;
    }
}
