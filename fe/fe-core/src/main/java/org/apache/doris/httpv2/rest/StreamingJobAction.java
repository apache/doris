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

package org.apache.doris.httpv2.rest;

import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.httpv2.entity.ResponseEntityBuilder;
import org.apache.doris.httpv2.exception.BadRequestException;
import org.apache.doris.httpv2.exception.UnauthorizedException;
import org.apache.doris.job.base.AbstractJob;
import org.apache.doris.job.cdc.request.AlterTableRequest;
import org.apache.doris.job.cdc.request.CommitOffsetRequest;
import org.apache.doris.job.cdc.request.TaskFailureRequest;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.StmtExecutor;

import com.google.common.base.Strings;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collections;
import java.util.Map;

@RestController
public class StreamingJobAction extends RestBaseController {
    private static final Logger LOG = LogManager.getLogger(StreamingJobAction.class);

    private final TableSchemaAction tableSchemaAction;

    public StreamingJobAction(TableSchemaAction tableSchemaAction) {
        this.tableSchemaAction = tableSchemaAction;
    }

    @RequestMapping(path = "/api/streaming/schema/{" + DB_KEY + "}/{" + TABLE_KEY + "}",
            method = RequestMethod.GET)
    public Object getTableSchema(@PathVariable(value = DB_KEY) String dbName,
            @PathVariable(value = TABLE_KEY) String tblName, HttpServletRequest request) {
        checkAuth(request);
        if (!Env.getCurrentEnv().isMaster()) {
            return ResponseEntityBuilder.okWithCommonError("Table schema must be queried on the master FE");
        }
        StreamingInsertJob job = getStreamingJob(request);
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(createJobContext(job, request))) {
            return tableSchemaAction.getSchema(
                    InternalCatalog.INTERNAL_CATALOG_NAME, dbName, tblName, PrivPredicate.SHOW);
        }
    }

    @RequestMapping(path = "/api/streaming/commit_offset", method = RequestMethod.PUT)
    public Object commitOffset(@RequestBody CommitOffsetRequest offsetRequest, HttpServletRequest request) {
        checkAuth(request);
        return updateOffset(offsetRequest);
    }

    @RequestMapping(path = "/api/streaming/report_task_failure", method = RequestMethod.PUT)
    public Object reportTaskFailure(@RequestBody TaskFailureRequest failureRequest, HttpServletRequest request) {
        checkAuth(request);
        return failTask(failureRequest);
    }

    @RequestMapping(path = "/api/streaming/schema_change", method = RequestMethod.POST)
    public Object executeSchemaChange(@RequestBody AlterTableRequest body, HttpServletRequest request) {
        checkAuth(request);
        if (!Env.getCurrentEnv().isMaster()) {
            return ResponseEntityBuilder.okWithCommonError("Schema change must be executed on the master FE");
        }
        StreamingInsertJob job = getStreamingJob(request);
        ConnectContext ctx = createJobContext(job, request);
        AlterTableCommand command;
        try {
            if (Strings.isNullOrEmpty(job.getTargetDb()) || job.getSyncTables() == null) {
                throw new IllegalArgumentException("Schema change requires a FROM-TO streaming job");
            }
            command = StreamingJobUtils.toCdcAlterTableCommand(job.getTargetDb(), body);
            Map<String, String> properties = job.getSourceProperties() == null
                    ? Collections.emptyMap() : job.getSourceProperties();
            String target = command.getTbl().getTbl();
            boolean inScope = job.getSyncTables().stream()
                    .map(source -> StreamingJobUtils.resolveTargetTableName(job.getTargetDb(), properties, source))
                    .anyMatch(target::equals);
            if (!inScope) {
                throw new IllegalArgumentException("Table is outside streaming job scope: " + body.getTableName());
            }
        } catch (IllegalArgumentException e) {
            return ResponseEntityBuilder.badRequest(e.getMessage());
        }

        String sql = command.toSql();
        LOG.info("Executing schema change for job {}: {}", job.getJobId(), sql);
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(ctx)) {
            ctx.setDatabase(job.getTargetDb());
            command.run(ctx, new StmtExecutor(ctx, sql));
            if (ctx.getState().getStateType() == QueryState.MysqlStateType.ERR) {
                return ResponseEntity.ok(new SchemaChangeError(sql, ctx.getState().getErrorMessage()));
            }
            return ResponseEntityBuilder.ok();
        } catch (Exception e) {
            LOG.warn("Failed to execute schema change for job {}, SQL: {}", job.getJobId(), sql, e);
            return ResponseEntity.ok(new SchemaChangeError(sql, e.getMessage()));
        }
    }

    /** Keeps diagnostic SQL out of the error text used by existing CDC clients for idempotence. */
    public static final class SchemaChangeError extends ResponseBody<String> {
        private final String sql;

        private SchemaChangeError(String sql, String reason) {
            this.sql = sql;
            code(RestApiStatusCode.COMMON_ERROR);
            msg("Error");
            data(reason);
        }

        public String getSql() {
            return sql;
        }
    }

    private void checkAuth(HttpServletRequest request) {
        String authToken = request.getHeader("token");
        if (Strings.isNullOrEmpty(authToken)) {
            throw new UnauthorizedException("Missing token");
        }
        if (!checkClusterToken(authToken)) {
            throw new UnauthorizedException("Invalid token");
        }
    }

    // Call only after validating the internal token.
    private static StreamingInsertJob getStreamingJob(HttpServletRequest request) {
        String jobIdHeader = request.getHeader("jobId");
        if (Strings.isNullOrEmpty(jobIdHeader)) {
            throw new BadRequestException("Missing jobId header; CDC client must send the streaming job ID");
        }
        long jobId;
        try {
            jobId = Long.parseLong(jobIdHeader);
        } catch (NumberFormatException e) {
            throw new BadRequestException("Invalid jobId header: " + jobIdHeader);
        }
        AbstractJob job = Env.getCurrentEnv().getJobManager().getJob(jobId);
        if (!(job instanceof StreamingInsertJob)) {
            throw new BadRequestException("Job " + jobId + " is not a streaming job or does not exist");
        }
        if (job.getCreateUser() == null) {
            throw new BadRequestException("Streaming job " + jobId + " has no creator identity");
        }
        return (StreamingInsertJob) job;
    }

    // The caller owns the context's scope.
    private static ConnectContext createJobContext(StreamingInsertJob job, HttpServletRequest request) {
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setRemoteIP(request.getRemoteAddr());
        ctx.setCurrentUserIdentity(job.getCreateUser());
        if (!Strings.isNullOrEmpty(job.getCurrentDbName())) {
            ctx.setDatabase(job.getCurrentDbName());
        }
        ctx.getState().setInternal(true);
        return ctx;
    }

    private Object failTask(TaskFailureRequest failureRequest) {
        AbstractJob job = Env.getCurrentEnv().getJobManager().getJob(failureRequest.getJobId());
        if (!(job instanceof StreamingInsertJob)) {
            return ResponseEntityBuilder
                    .okWithCommonError("Job " + failureRequest.getJobId() + " is not a streaming job");
        }
        try {
            LOG.info("Reporting task failure with {}", failureRequest.toString());
            ((StreamingInsertJob) job).reportTaskFailure(failureRequest);
            return ResponseEntityBuilder.ok("Task failure reported successfully");
        } catch (Exception e) {
            LOG.warn("Failed to report task failure for job {}: {}", failureRequest.getJobId(), e.getMessage());
            return ResponseEntityBuilder.okWithCommonError(e.getMessage());
        }
    }

    private Object updateOffset(CommitOffsetRequest offsetRequest) {
        AbstractJob job = Env.getCurrentEnv().getJobManager().getJob(offsetRequest.getJobId());
        if (job == null) {
            String errMsg = "Job " + offsetRequest.getJobId() + " not found";
            return ResponseEntityBuilder.okWithCommonError(errMsg);
        }
        if (!(job instanceof StreamingInsertJob)) {
            return ResponseEntityBuilder
                    .okWithCommonError("Job " + offsetRequest.getJobId() + " is not a streaming job");
        }

        StreamingInsertJob streamingJob = (StreamingInsertJob) job;
        try {
            LOG.info("Committing offset with {}", offsetRequest.toString());
            streamingJob.commitOffset(offsetRequest);
            return ResponseEntityBuilder.ok("Offset committed successfully");
        } catch (Exception e) {
            LOG.warn("Failed to commit offset for job {}, offset {}: {}", offsetRequest.getJobId(),
                    offsetRequest.getOffset(), e.getMessage());
            return ResponseEntityBuilder.okWithCommonError(e.getMessage());
        }
    }
}
