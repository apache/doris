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

package org.apache.doris.qe.runtime;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.MarkedCountDownLatch;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.datasource.hive.HMSTransaction;
import org.apache.doris.datasource.iceberg.IcebergTransaction;
import org.apache.doris.datasource.maxcompute.MCTransaction;
import org.apache.doris.datasource.paimon.PaimonTransaction;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.AbstractJobProcessor;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.qe.LoadContext;
import org.apache.doris.thrift.TFragmentInstanceReport;
import org.apache.doris.thrift.TReportExecStatusParams;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public class LoadProcessor extends AbstractJobProcessor {
    private static final Logger LOG = LogManager.getLogger(LoadProcessor.class);

    public final LoadContext loadContext;
    public final long jobId;

    // this latch is used to wait finish for load, for example, insert into statement
    // MarkedCountDownLatch:
    //  key: fragmentId, value: backendId
    private volatile Optional<MarkedCountDownLatch<Integer, Long>> latch;
    private volatile Optional<MarkedCountDownLatch<Integer, Long>> topFragmentLatch;

    public LoadProcessor(CoordinatorContext coordinatorContext, long jobId) {
        super(coordinatorContext);

        this.loadContext = new LoadContext();
        this.latch = Optional.empty();
        this.backendFragmentTasks = Optional.empty();

        // only we set is report success, then the backend would report the fragment status,
        // then we can not the fragment is finished, and we can return in the NereidsCoordinator::join
        coordinatorContext.queryOptions.setIsReportSuccess(true);
        // the insert into statement isn't a job
        this.jobId = jobId;
        TUniqueId queryId = coordinatorContext.queryId;
        Env.getCurrentEnv().getLoadManager().initJobProgress(
                jobId, queryId, coordinatorContext.instanceIds.get(),
                Utils.fastToImmutableList(coordinatorContext.backends.get().values())
        );
        Env.getCurrentEnv().getProgressManager().addTotalScanNums(
                String.valueOf(jobId), coordinatorContext.scanRangeNum.get()
        );

        LOG.info("dispatch load job: {} to {}",
                DebugUtil.printId(queryId), coordinatorContext.backends.get().keySet()
        );
    }

    @Override
    protected void afterSetPipelineExecutionTask(PipelineExecutionTask pipelineExecutionTask) {
        Map<BackendFragmentId, SingleFragmentPipelineTask> backendFragmentTasks = this.backendFragmentTasks.get();
        MarkedCountDownLatch<Integer, Long> latch = new MarkedCountDownLatch<>(backendFragmentTasks.size());
        for (BackendFragmentId backendFragmentId : backendFragmentTasks.keySet()) {
            latch.addMark(backendFragmentId.fragmentId, backendFragmentId.backendId);
        }
        this.latch = Optional.of(latch);

        int topFragmentId = coordinatorContext.topDistributedPlan
                .getFragmentJob()
                .getFragment()
                .getFragmentId()
                .asInt();
        List<SingleFragmentPipelineTask> topFragmentTasks = Lists.newArrayList();
        for (MultiFragmentsPipelineTask multiFragmentPipelineTask : pipelineExecutionTask.childrenTasks.allTasks()) {
            for (SingleFragmentPipelineTask fragmentTask : multiFragmentPipelineTask.childrenTasks.allTasks()) {
                if (fragmentTask.getFragmentId() == topFragmentId) {
                    topFragmentTasks.add(fragmentTask);
                }
            }
        }
        // only wait top fragments
        MarkedCountDownLatch<Integer, Long> topFragmentLatch = new MarkedCountDownLatch<>(topFragmentTasks.size());
        for (SingleFragmentPipelineTask topFragmentTask : topFragmentTasks) {
            topFragmentLatch.addMark(topFragmentTask.getFragmentId(), topFragmentTask.getBackend().getId());
        }
        this.topFragmentLatch = Optional.of(topFragmentLatch);
    }

    @Override
    public void cancel(Status cancelReason) {
        if (executionTask.isPresent()) {
            for (MultiFragmentsPipelineTask fragmentsTask : executionTask.get().getChildrenTasks().values()) {
                fragmentsTask.cancelExecute(cancelReason);
            }
            // setPipelineExecutionTask publishes this task before afterSetPipelineExecutionTask builds the
            // latch. A cancel that crosses that publication must not throw from an empty latch, which would
            // escape the coordinator's cleanup scope and skip the queue/scan teardown.
            latch.ifPresent(l -> l.countDownToZero(new Status()));
        }
    }

    public boolean isDone() {
        return latch.map(l -> l.getCount() == 0).orElse(false);
    }

    public boolean join(int timeoutS) {
        PipelineExecutionTask pipelineExecutionTask = this.executionTask.orElse(null);
        if (pipelineExecutionTask == null) {
            return true;
        }

        long fixedMaxWaitTime = 30;

        long leftTimeoutS = timeoutS;
        while (leftTimeoutS > 0) {
            long waitTime = Math.min(leftTimeoutS, fixedMaxWaitTime);
            boolean awaitRes = false;
            try {
                awaitRes = await(waitTime, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // Do nothing
            }
            if (awaitRes) {
                return true;
            }

            if (!checkHealthy()) {
                return true;
            }

            leftTimeoutS -= waitTime;
        }
        return false;
    }

    public boolean await(long timeout, TimeUnit unit) throws InterruptedException {
        if (!latch.isPresent()) {
            return false;
        }
        return latch.get().await(timeout, unit);
    }


    @Override
    protected boolean acceptReportExecStatus(TReportExecStatusParams params, SingleFragmentPipelineTask fragmentTask) {
        if (params.isSetLoadedRows() && jobId != -1) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("acceptReportExecStatus: forwarding load progress to LoadManager, "
                                + "jobId={}, beId={}, queryId={}, loadedRows={}, loadedBytes={}, isDone={}",
                        jobId, params.getBackendId(), DebugUtil.printId(params.getQueryId()),
                        params.getLoadedRows(), params.getLoadedBytes(), params.isDone());
            }
            if (params.isSetFragmentInstanceReports()) {
                for (TFragmentInstanceReport report : params.getFragmentInstanceReports()) {
                    Env.getCurrentEnv().getLoadManager().updateJobProgress(
                            jobId, params.getBackendId(), params.getQueryId(), report.getFragmentInstanceId(),
                            report.getLoadedRows(), report.getLoadedBytes(), params.isDone());
                    Env.getCurrentEnv().getProgressManager().updateProgress(String.valueOf(jobId),
                            params.getQueryId(), report.getFragmentInstanceId(), report.getNumFinishedRange());
                }
            } else {
                Env.getCurrentEnv().getLoadManager().updateJobProgress(
                        jobId, params.getBackendId(), params.getQueryId(), params.getFragmentInstanceId(),
                        params.getLoadedRows(), params.getLoadedBytes(), params.isDone());
                Env.getCurrentEnv().getProgressManager().updateProgress(String.valueOf(jobId),
                        params.getQueryId(), params.getFragmentInstanceId(), params.getFinishedScanRanges());
            }
        }

        if (!fragmentTask.processReportExecStatus(params)) {
            LOG.debug("Fragment {} is not done, ignore report status: {}",
                    params.getFragmentId(), params.toString());
            return false;
        }
        acceptFinalReport(params);
        return true;
    }

    @Override
    protected void completeReportExecStatus(TReportExecStatusParams params, SingleFragmentPipelineTask fragmentTask) {
        if (fragmentTask.isDone()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Query {} fragment {} is marked done",
                        DebugUtil.printId(coordinatorContext.queryId), params.getFragmentId());
            }
            MarkedCountDownLatch<Integer, Long> latch = this.latch.get();
            latch.markedCountDown(params.getFragmentId(), params.getBackendId());

            int topFragmentId = coordinatorContext.topDistributedPlan
                    .getFragmentJob().getFragment().getFragmentId().asInt();
            if (topFragmentId == params.getFragmentId()) {
                MarkedCountDownLatch<Integer, Long> topFragmentLatch = this.topFragmentLatch.get();
                topFragmentLatch.markedCountDown(params.getFragmentId(), params.getBackendId());
                if (topFragmentLatch.getCount() == 0) {
                    tryFinishSchedule();
                }
            }
        }
    }

    private void acceptFinalReport(TReportExecStatusParams params) {
        LoadContext loadContext = coordinatorContext.asLoadProcessor().loadContext;
        if (params.isSetDeltaUrls()) {
            loadContext.updateDeltaUrls(params.getDeltaUrls());
        }
        if (params.isSetLoadCounters()) {
            loadContext.updateLoadCounters(params.getLoadCounters());
        }
        if (params.isSetTrackingUrl()) {
            loadContext.updateTrackingUrl(params.getTrackingUrl());
        }
        if (params.isSetFirstErrorMsg()) {
            loadContext.updateFirstErrorMsg(params.getFirstErrorMsg());
        }
        if (params.isSetTxnId()) {
            loadContext.updateTransactionId(params.getTxnId());
        }
        if (params.isSetLabel()) {
            loadContext.updateLabel(params.getLabel());
        }
        if (params.isSetExportFiles()) {
            loadContext.addExportFiles(params.getExportFiles());
        }
        if (params.isSetCommitInfos()) {
            loadContext.updateCommitInfos(params.getCommitInfos());
        }
        if (params.isSetErrorTabletInfos()) {
            loadContext.updateErrorTabletInfos(params.getErrorTabletInfos());
        }
        long txnId = loadContext.getTransactionId();
        if (params.isSetHivePartitionUpdates()) {
            ((HMSTransaction) Env.getCurrentEnv().getGlobalExternalTransactionInfoMgr().getTxnById(txnId))
                    .updateHivePartitionUpdates(params.getHivePartitionUpdates());
        }
        if (params.isSetIcebergCommitDatas()) {
            ((IcebergTransaction) Env.getCurrentEnv().getGlobalExternalTransactionInfoMgr().getTxnById(txnId))
                    .updateIcebergCommitData(params.getIcebergCommitDatas());
        }
        if (params.isSetMcCommitDatas()) {
            ((MCTransaction) Env.getCurrentEnv().getGlobalExternalTransactionInfoMgr().getTxnById(txnId))
                    .updateMCCommitData(params.getMcCommitDatas());
        }
        if (params.isSetPaimonCommitMessages()) {
            ((PaimonTransaction) Env.getCurrentEnv().getGlobalExternalTransactionInfoMgr()
                    .getTxnById(txnId))
                    .updateCommitMessages(params.getPaimonCommitMessages());
        }
    }

    // Check backend health for every unfinished load fragment task.
    private boolean checkHealthy() {
        for (SingleFragmentPipelineTask fragmentTask : backendFragmentTasks.get().values()) {
            if (fragmentTask.isDone()) {
                continue;
            }
            Status unhealthyStatus = fragmentTask.getBackendHealthStatus(jobId);
            if (!unhealthyStatus.ok()) {
                coordinatorContext.updateStatusIfOk(unhealthyStatus);
                return false;
            }
        }
        return true;
    }
}
