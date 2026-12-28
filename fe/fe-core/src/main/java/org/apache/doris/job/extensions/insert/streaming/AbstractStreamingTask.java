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

package org.apache.doris.job.extensions.insert.streaming;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.job.common.FailureReason;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.offset.Offset;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TRow;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

@Log4j2
@Getter
public abstract class AbstractStreamingTask {
    private static final int MAX_RETRY = 3;
    private static final String LABEL_SPLITTER = "_";
    private int retryCount = 0;
    // in-place retry would reuse this taskId, breaking ownership-based zombie isolation
    protected volatile boolean noRetry;
    protected String labelName;
    protected Offset runningOffset;
    protected UserIdentity userIdentity;
    private volatile TaskStatus status = TaskStatus.PENDING;
    @Setter
    protected String errMsg;
    protected long jobId;
    protected long taskId;
    protected Long createTimeMs;
    protected volatile Long startTimeMs;
    protected Long finishTimeMs;
    @Getter
    private AtomicBoolean isCanceled = new AtomicBoolean(false);

    public AbstractStreamingTask(long jobId, long taskId, UserIdentity userIdentity) {
        this.jobId = jobId;
        this.taskId = taskId;
        this.userIdentity = userIdentity;
        this.labelName = getJobId() + LABEL_SPLITTER + getTaskId();
        this.createTimeMs = System.currentTimeMillis();
    }

    public abstract void before() throws Exception;

    public abstract void run() throws JobException;

    /**
     * Returns the IDs of backends that ran the scan node for this task.
     * Subclasses backed by a TVF query (e.g. StreamingInsertTask) override this
     * to return the actual scan backend IDs from the coordinator.
     */
    public List<Long> getScanBackendIds() {
        return Collections.emptyList();
    }

    public abstract boolean onSuccess() throws JobException;

    public abstract void closeOrReleaseResources();

    // Release the remote cdc reader (keep slot). No-op for tasks without a cdc reader (e.g. TVF).
    public void releaseRemoteReader() {
    }

    public long getRunningBackendId() {
        return -1;
    }

    private synchronized boolean tryStart() {
        if (status != TaskStatus.PENDING) {
            return false;
        }
        status = TaskStatus.RUNNING;
        return true;
    }

    public void execute() throws JobException {
        if (!tryStart()) {
            return;
        }
        while (retryCount <= MAX_RETRY && status == TaskStatus.RUNNING) {
            try {
                before();
                run();
                onSuccess();
                return;
            } catch (Exception e) {
                TaskStatus currentStatus = status;
                if (!TaskStatus.isRunning(currentStatus)) {
                    if (currentStatus == TaskStatus.FAILED) {
                        // A concurrent pause recorded the failure, but CDC dispatch may have started a reader.
                        releaseRemoteReader();
                    }
                    return;
                }
                retryCount++;
                if (noRetry || retryCount > MAX_RETRY) {
                    log.error("Task execution failed, job id {}, task id {}, noRetry {}, retry {}.",
                            jobId, taskId, noRetry, retryCount, e);
                    onFail(e.getMessage());
                    return;
                }
                log.warn("execute streaming task error, job id is {}, task id is {}, retrying {}/{}: {}",
                        jobId, taskId, retryCount, MAX_RETRY, e.getMessage());
            } finally {
                // The cancel logic will call the closeOrReleased Resources method by itself.
                // If it is also called here,
                // it may result in the inability to obtain relevant information when canceling the task
                if (!TaskStatus.CANCELED.equals(status) && !TaskStatus.FAILED.equals(status)) {
                    closeOrReleaseResources();
                }
            }
        }
    }

    protected void onFail(String errMsg) throws JobException {
        if (getIsCanceled().get()) {
            return;
        }
        StreamingInsertJob job = (StreamingInsertJob) Env.getCurrentEnv().getJobManager().getJob(jobId);
        if (job != null) {
            job.onStreamTaskFail(this, errMsg);
        }
    }

    synchronized boolean tryMarkSuccess() {
        if (status != TaskStatus.RUNNING || isCanceled.get()) {
            return false;
        }
        finishTimeMs = System.currentTimeMillis();
        status = TaskStatus.SUCCESS;
        return true;
    }

    protected boolean isCallable() {
        if (status.equals(TaskStatus.CANCELED)) {
            return false;
        }
        if (null != Env.getCurrentEnv().getJobManager().getJob(jobId)) {
            return true;
        }
        return false;
    }

    public void cancel(boolean needWaitCancelComplete) {
        cancel(needWaitCancelComplete, null);
    }

    // Only the caller that moves an active task to a terminal state may count it.
    synchronized boolean cancel(boolean needWaitCancelComplete, FailureReason taskFailure) {
        // Flip isCanceled even on terminal states so late BE callbacks short-circuit.
        if (isCanceled.getAndSet(true) || !TaskStatus.isRunning(status)) {
            return false;
        }
        if (taskFailure == null) {
            errMsg = "task cancelled";
            status = TaskStatus.CANCELED;
        } else {
            errMsg = taskFailure.getMsg();
            finishTimeMs = System.currentTimeMillis();
            status = TaskStatus.FAILED;
        }
        return true;
    }

    /**
     * show streaming insert task info detail
     */
    public TRow getTvfInfo(String jobName) {
        TRow trow = new TRow();
        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(this.getTaskId())));
        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(this.getJobId())));
        trow.addToColumnValue(new TCell().setStringVal(jobName));
        trow.addToColumnValue(new TCell().setStringVal(this.getLabelName()));
        trow.addToColumnValue(new TCell().setStringVal(this.getStatus().name()));
        // err msg
        trow.addToColumnValue(new TCell().setStringVal(StringUtils.isNotBlank(errMsg)
                ? errMsg : FeConstants.null_string));

        // create time
        trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(this.getCreateTimeMs())));
        trow.addToColumnValue(new TCell().setStringVal(null == getStartTimeMs() ? FeConstants.null_string
                : TimeUtils.longToTimeString(this.getStartTimeMs())));
        // load end time
        trow.addToColumnValue(new TCell().setStringVal(TimeUtils.longToTimeString(this.getFinishTimeMs())));
        return trow;
    }
}
