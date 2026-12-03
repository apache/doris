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

package org.apache.doris.catalog.stream;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.tso.TSOService;

import com.google.common.annotations.VisibleForTesting;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Keeps the offsets of idle caught-up partitions of OLAP table streams from expiring under
 * {@code changelog.ttl_seconds}.
 *
 * <p>A stream's offset advances only when a consumer reads new changes, so an idle partition keeps its last
 * consumed offset. Once idle longer than {@code changelog.ttl_seconds}, the next write would make a strict read
 * treat the offset as expired even though no change occurred in the expired window. This daemon traverses all
 * registered OLAP streams directly via {@link TableStreamManager#copyDbStreamMap()} and records a proven safe
 * keep-alive watermark bound to the partition's current offset, without moving the offset or skipping any data.
 */
public class StreamKeepAliveDaemon extends MasterDaemon {
    // Poll every second so dynamic changes to stream_keepalive_interval_second take effect immediately.
    private static final long CHECK_INTERVAL_MS = 1000L;

    // Only read and written by the daemon thread.
    private long lastRoundMs = 0L;

    public StreamKeepAliveDaemon() {
        super("stream-keepalive", CHECK_INTERVAL_MS);
    }

    @Override
    protected void runAfterCatalogReady() {
        if (!Config.enable_table_stream || !Config.enable_stream_keepalive) {
            return;
        }
        TSOService tsoService = Env.getCurrentEnv().getTSOService();
        TSOService.TSOStatusSnapshot tsoStatus = tsoService == null ? null : tsoService.getStatusSnapshot();
        if (tsoStatus == null || !tsoStatus.isInitialized()) {
            return;
        }
        long now = System.currentTimeMillis();
        long intervalMs = Math.max(1, Config.stream_keepalive_interval_second) * 1000L;
        if (now - lastRoundMs < intervalMs) {
            return;
        }
        lastRoundMs = now;
        keepAliveIdlePartitions();
    }

    @VisibleForTesting
    public void keepAliveIdlePartitions() {
        TableStreamManager tableStreamManager = Env.getCurrentEnv().getTableStreamManager();
        if (tableStreamManager == null) {
            return;
        }
        List<OlapTableStream> streams = new ArrayList<>();
        for (Map.Entry<Long, Set<Long>> entry : tableStreamManager.copyDbStreamMap().entrySet()) {
            Optional<Database> db = Env.getCurrentInternalCatalog().getDb(entry.getKey());
            if (db.isEmpty()) {
                continue;
            }
            for (Long streamId : entry.getValue()) {
                Optional<Table> table = db.get().getTable(streamId);
                if (table.isPresent() && table.get() instanceof OlapTableStream) {
                    streams.add((OlapTableStream) table.get());
                }
            }
        }
        if (streams.isEmpty()) {
            return;
        }
        List<EditLogItem> editLogItems = new ArrayList<>();
        if (Config.isCloudMode()) {
            editLogItems.addAll(tableStreamManager.keepAliveIdleCloudPartitions(streams));
        } else {
            for (OlapTableStream stream : streams) {
                tableStreamManager.keepAliveIdlePartitions(stream).ifPresent(editLogItems::add);
            }
        }
        editLogItems.forEach(EditLogItem::await);
    }
}
