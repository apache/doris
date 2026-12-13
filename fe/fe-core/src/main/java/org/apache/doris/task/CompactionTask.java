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

package org.apache.doris.task;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TCompactionReq;
import org.apache.doris.thrift.TTaskType;

public class CompactionTask extends AgentTask {

    private final int schemaHash;
    private final String type;
    private final Integer maxSegmentsPerRowset;

    public CompactionTask(long backendId, long dbId, long tableId, long partitionId, long indexId,
                          long tabletId, int schemaHash, String type, Integer maxSegmentsPerRowset)
            throws DdlException {
        super(null, backendId, TTaskType.COMPACTION, dbId, tableId, partitionId, indexId, tabletId);
        this.schemaHash = schemaHash;
        this.type = type;
        this.maxSegmentsPerRowset = maxSegmentsPerRowset;
        if (maxSegmentsPerRowset != null) {
            Backend backend = Env.getCurrentSystemInfo().getBackend(backendId);
            if (backend == null || !backend.isCompactionSegmentLimitSupported()) {
                throw new DdlException("Backend " + backendId + " does not support max_segments_per_rowset");
            }
        }
    }

    public int getSchemaHash() {
        return schemaHash;
    }

    public TCompactionReq toThrift() {
        TCompactionReq request = new TCompactionReq();
        request.setTabletId(tabletId);
        request.setSchemaHash(schemaHash);
        request.setType(type);
        if (maxSegmentsPerRowset != null) {
            request.setMaxSegmentsPerRowset(maxSegmentsPerRowset);
        }

        return request;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("tablet id: ").append(tabletId).append(", schema hash: ").append(schemaHash);
        sb.append(", backend: ").append(backendId).append(", type: ").append(type);
        if (maxSegmentsPerRowset != null) {
            sb.append(", max_segments_per_rowset: ").append(maxSegmentsPerRowset);
        }
        return sb.toString();
    }
}
