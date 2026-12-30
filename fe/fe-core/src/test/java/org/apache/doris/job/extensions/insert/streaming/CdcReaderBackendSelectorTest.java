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

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.extensions.insert.streaming.CdcReaderBackendSelector.BackendLoad;
import org.apache.doris.system.Backend;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

class CdcReaderBackendSelectorTest {
    private final List<StreamingInsertJob> jobs = new ArrayList<>();
    private final CdcReaderBackendSelector selector = new CdcReaderBackendSelector(jobs);
    private final List<Backend> candidates = List.of(new Backend(3, "c", 9050),
            new Backend(1, "a", 9050), new Backend(2, "b", 9050));

    private StreamingInsertJob addJob(long binding, long running, boolean snapshot, DataSourceType source) {
        long id = jobs.size() + 1;
        StreamingInsertJob job = new StreamingInsertJob();
        job.setJobId(id);
        job.setJobStatus(JobStatus.RUNNING);
        Deencapsulation.setField(job, "boundBackendId", binding);
        if (running > 0) {
            StreamingMultiTblTask task = new StreamingMultiTblTask(id, id, source, null, null, null,
                    null, null, null);
            task.setStatus(TaskStatus.RUNNING);
            Deencapsulation.setField(task, "snapshotPhase", snapshot);
            Deencapsulation.setField(task, "runningBackendId", running);
            job.runningStreamTask = task;
        }
        jobs.add(job);
        return job;
    }

    @Test
    void countSnapshotTasksAndIncrementalBindingsAcrossSources() {
        addJob(1, 3, true, DataSourceType.MYSQL);
        addJob(0, 3, true, DataSourceType.POSTGRES);
        addJob(0, 3, true, DataSourceType.OCEANBASE);
        addJob(1, 0, false, DataSourceType.MYSQL).setJobStatus(JobStatus.PENDING);
        addJob(2, 2, false, DataSourceType.POSTGRES);
        addJob(4, 4, false, DataSourceType.MYSQL);
        StreamingInsertJob tvf = addJob(1, 3, true, DataSourceType.MYSQL);
        Deencapsulation.setField(tvf, "tvfType", "cdc_stream");
        Map<Long, BackendLoad> loads = selector.collectBackendLoads(candidates);
        Assertions.assertEquals(3, loads.size());
        Assertions.assertEquals(2, loads.get(1L).incrementalBindingCount);
        Assertions.assertEquals(0, loads.get(1L).snapshotTaskCount);
        Assertions.assertEquals(1, loads.get(2L).incrementalBindingCount);
        Assertions.assertEquals(0, loads.get(2L).snapshotTaskCount);
        Assertions.assertEquals(3, loads.get(3L).snapshotTaskCount);
        Assertions.assertEquals(0, loads.get(3L).incrementalBindingCount);
    }

    @Test
    void countAcceptedBatchUntilCompletionAndIgnoreInactiveJobs() throws Exception {
        StreamingInsertJob job = addJob(1, 1, true, DataSourceType.MYSQL);
        Assertions.assertFalse(job.getRunningStreamTask().onSuccess());
        Assertions.assertEquals(1, selector.collectBackendLoads(candidates).get(1L).snapshotTaskCount);
        for (TaskStatus status : List.of(TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.CANCELED)) {
            job.getRunningStreamTask().setStatus(status);
            Assertions.assertEquals(0, selector.collectBackendLoads(candidates).get(1L).snapshotTaskCount);
        }
        job.getRunningStreamTask().setStatus(TaskStatus.RUNNING);
        job.getRunningStreamTask().getIsCanceled().set(true);
        Assertions.assertEquals(0, selector.collectBackendLoads(candidates).get(1L).snapshotTaskCount);
        job.setJobStatus(JobStatus.PAUSED);
        Assertions.assertEquals(0, selector.collectBackendLoads(candidates).get(1L).incrementalBindingCount);
        job.setJobStatus(JobStatus.RUNNING);
        Assertions.assertEquals(1, selector.collectBackendLoads(candidates).get(1L).incrementalBindingCount);
    }

    @Test
    void skipJobScanForSingleCandidate() {
        CdcReaderBackendSelector single = new CdcReaderBackendSelector(() -> {
            throw new AssertionError("A single candidate needs no job scan");
        });
        Backend backend = candidates.get(0);
        Assertions.assertSame(backend, single.selectBackend(List.of(backend), true));
        Assertions.assertSame(backend, single.selectBackend(List.of(backend), false));
    }

    @Test
    void preferFewerTasksForSnapshotsAndFewerBindingsForIncrementalReads() {
        List<Backend> pair = candidates.subList(1, 3);
        addJob(1, 2, true, DataSourceType.MYSQL);
        Assertions.assertEquals(1, selector.selectBackend(pair, true).getId());
        Assertions.assertEquals(2, selector.selectBackend(pair, false).getId());
    }

    @Test
    void useOtherPhaseToBreakTies() {
        List<Backend> pair = candidates.subList(1, 3);
        addJob(0, 1, true, DataSourceType.POSTGRES);
        Assertions.assertEquals(2, selector.selectBackend(pair, false).getId());
        addJob(1, 2, true, DataSourceType.MYSQL);
        Assertions.assertEquals(2, selector.selectBackend(pair, true).getId());
    }
}
