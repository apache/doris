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

import org.apache.doris.job.base.Job;
import org.apache.doris.system.Backend;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Selects backends for CDC readers across active FROM TO jobs.
 *
 * <p>Snapshots favor fewer running snapshot tasks, then fewer incremental bindings.
 * Incremental jobs reuse a valid binding. New bindings use the reverse priority.
 * Backends with equal counts are chosen at random.
 *
 * <p>Jobs synchronize on this selector across selection and assignment so the next worker
 * sees the updated load.
 */
public final class CdcReaderBackendSelector {
    static final class BackendLoad {
        final Backend backend;
        int snapshotTaskCount;
        int incrementalBindingCount;

        BackendLoad(Backend backend) {
            this.backend = backend;
        }
    }

    private static final Comparator<BackendLoad> SNAPSHOT_ORDER =
            Comparator.comparingInt((BackendLoad load) -> load.snapshotTaskCount)
                    .thenComparingInt(load -> load.incrementalBindingCount);
    private static final Comparator<BackendLoad> INCREMENTAL_ORDER =
            Comparator.comparingInt((BackendLoad load) -> load.incrementalBindingCount)
                    .thenComparingInt(load -> load.snapshotTaskCount);

    private final Iterable<? extends Job<?, ?>> allJobs;

    public CdcReaderBackendSelector(Iterable<? extends Job<?, ?>> allJobs) {
        this.allJobs = allJobs;
    }

    Backend selectBackend(List<Backend> candidates, boolean snapshot) {
        if (candidates.size() == 1) {
            return candidates.get(0);
        }
        List<BackendLoad> loads = new ArrayList<>(collectBackendLoads(candidates).values());
        Collections.shuffle(loads);
        return Collections.min(loads, snapshot ? SNAPSHOT_ORDER : INCREMENTAL_ORDER).backend;
    }

    // Placements are serialized, but completions may race with this advisory snapshot.
    Map<Long, BackendLoad> collectBackendLoads(List<Backend> candidates) {
        Map<Long, BackendLoad> loads = new HashMap<>();
        for (Backend candidate : candidates) {
            loads.put(candidate.getId(), new BackendLoad(candidate));
        }
        for (Job<?, ?> entry : allJobs) {
            if (!(entry instanceof StreamingInsertJob job) || job.isTvfJob() || !job.isActive()) {
                continue;
            }
            // A snapshot of newly added tables can run away from the retained binlog reader.
            BackendLoad boundLoad = loads.get(job.getBoundBackendId());
            if (boundLoad != null) {
                boundLoad.incrementalBindingCount++;
            }
            if (!(job.getRunningStreamTask() instanceof StreamingMultiTblTask task) || !task.isRunning()) {
                continue;
            }
            BackendLoad runningLoad = loads.get(task.getRunningBackendId());
            if (runningLoad != null && task.isSnapshotPhase()) {
                runningLoad.snapshotTaskCount++;
            }
        }
        return loads;
    }
}
