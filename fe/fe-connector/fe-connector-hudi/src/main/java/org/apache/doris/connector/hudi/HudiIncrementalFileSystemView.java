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

package org.apache.doris.connector.hudi;

import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePathInfo;

import java.util.List;
import java.util.Objects;

/** Keep Hudi 1.0.2's native delta application, sharing its filtered timeline within one sync. */
final class HudiIncrementalFileSystemView extends HoodieTableFileSystemView {
    private HoodieTimeline deltaTimeline;
    // Concurrent readers can load different partitions. Only the exclusive sync clears this flag.
    private volatile boolean hasUncommittedBaseFiles;

    HudiIncrementalFileSystemView(HoodieTableMetadata metadata, HoodieTableMetaClient client,
            HoodieTimeline timeline) {
        super(metadata, client, timeline, true);
    }

    @Override
    protected void maySyncIncrementally() {
        // Hudi holds the view write lock here, including on the full-rebuild fallback path.
        try {
            HoodieTimeline previous = getTimeline();
            super.maySyncIncrementally();
            // Compare the actual generations on either side of replay. Both clients may already
            // agree on the latest timeline even though the retained groups came from an older one.
            if (hasUncommittedBaseFiles || requiresRebuild(previous, getTimeline())) {
                clear();
                init(metaClient, getTimeline());
                hasUncommittedBaseFiles = false;
            }
        } finally {
            deltaTimeline = null;
        }
    }

    private static boolean requiresRebuild(HoodieTimeline previous, HoodieTimeline current) {
        // Active timelines are ordered by requested time. Walk them once without retaining a second index.
        List<HoodieInstant> before = previous.getInstants();
        int i = 0;
        for (HoodieInstant instant : current.getInstants()) {
            if (!instant.isCompleted()) {
                continue;
            }
            while (i < before.size() && before.get(i).compareTo(instant) < 0) {
                if (completedReplace(before.get(i++))) {
                    return true;
                }
            }
            if (i < before.size() && instant.equals(before.get(i))) {
                // Hudi's diff ignores completion time when a writer reuses a requested instant.
                if (!Objects.equals(instant.getCompletionTime(), before.get(i++).getCompletionTime())) {
                    return true;
                }
            } else if (HoodieTimeline.ROLLBACK_ACTION.equals(instant.getAction())
                    || HoodieTimeline.RESTORE_ACTION.equals(instant.getAction())) {
                // Native rollback removes paths but can leave replaced file groups hidden.
                return true;
            }
        }
        // Native incremental sync only adds replacement IDs on ordinary writes and archival.
        // Rebuild from the remaining active replaces if the old timeline lost one, even at the tail.
        while (i < before.size()) {
            if (completedReplace(before.get(i++))) {
                return true;
            }
        }
        return false;
    }

    private static boolean completedReplace(HoodieInstant instant) {
        return instant.isCompleted() && HoodieTimeline.REPLACE_COMMIT_ACTION.equals(instant.getAction());
    }

    @Override
    protected List<HoodieFileGroup> buildFileGroups(String partition, List<StoragePathInfo> statuses,
            HoodieTimeline timeline, boolean addPendingCompactionFileSlice) {
        // Only the ADD/REMOVE delta builders pass false in 1.0.2. Each filters the same new
        // timeline per partition. Hudi retains that argument in the rebuilt groups. Leave
        // normal listings and the separate pending-compaction timeline untouched.
        if (addPendingCompactionFileSlice) {
            List<HoodieFileGroup> groups = super.buildFileGroups(partition, statuses, timeline, true);
            // A writer can start after timeline resolution. A COW retry can then delete a listed
            // attempt without a rollback. Native replay merges by path and may retain the loser.
            if (!hasUncommittedBaseFiles && metaClient.getTableType() == HoodieTableType.COPY_ON_WRITE
                    && groups.stream().flatMap(HoodieFileGroup::getAllRawFileSlices)
                            .anyMatch(slice -> slice.getBaseFile().isPresent()
                                    && !timeline.containsOrBeforeTimelineStarts(slice.getBaseInstantTime()))) {
                hasUncommittedBaseFiles = true;
            }
            return groups;
        }
        if (deltaTimeline == null) {
            // Match normal listings: an old rollback must not move the archival boundary.
            deltaTimeline = timeline.getWriteTimeline();
        }
        return super.buildFileGroups(partition, statuses, deltaTimeline, false);
    }
}
