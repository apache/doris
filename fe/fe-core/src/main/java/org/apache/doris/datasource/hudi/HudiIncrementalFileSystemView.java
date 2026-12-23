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

package org.apache.doris.datasource.hudi;

import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.HoodieFileGroup;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.metadata.FileSystemBackedTableMetadata;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePathInfo;

import java.util.List;

/** Keep Hudi 1.0.2's native delta application, sharing its filtered timeline within one sync. */
final class HudiIncrementalFileSystemView extends HoodieTableFileSystemView {
    private HoodieTimeline deltaTimeline;

    static HoodieTableFileSystemView create(HoodieLocalEngineContext context, HoodieTableMetaClient client,
            HoodieMetadataConfig config) {
        HoodieTimeline timeline = client.getActiveTimeline().filterCompletedAndCompactionInstants();
        if (client.getMetaserverConfig().isMetaserverEnabled()) {
            return FileSystemViewManager.createInMemoryFileSystemViewWithTimeline(context, client, config, timeline);
        }
        String path = client.getBasePath().toString();
        HoodieTableMetadata metadata = config.isEnabled() && client.getTableConfig().isMetadataTableAvailable()
                ? HoodieTableMetadata.create(context, client.getStorage(), config, path)
                : new FileSystemBackedTableMetadata(context, client.getTableConfig(), client.getStorage(), path);
        return new HudiIncrementalFileSystemView(metadata, client, timeline);
    }

    private HudiIncrementalFileSystemView(HoodieTableMetadata metadata, HoodieTableMetaClient client,
            HoodieTimeline timeline) {
        super(metadata, client, timeline, true);
    }

    @Override
    protected void maySyncIncrementally() {
        // Hudi holds the view write lock here, including on the full-rebuild fallback path.
        try {
            super.maySyncIncrementally();
        } finally {
            deltaTimeline = null;
        }
    }

    @Override
    protected List<HoodieFileGroup> buildFileGroups(String partition, List<StoragePathInfo> statuses,
            HoodieTimeline timeline, boolean addPendingCompactionFileSlice) {
        // Only the ADD/REMOVE delta builders pass false in 1.0.2. Each filters the same new
        // timeline per partition. Hudi retains that argument in the rebuilt groups. Leave
        // normal listings and the separate pending-compaction timeline untouched.
        if (addPendingCompactionFileSlice) {
            return super.buildFileGroups(partition, statuses, timeline, true);
        }
        if (deltaTimeline == null) {
            deltaTimeline = timeline;
        }
        return super.buildFileGroups(partition, statuses, deltaTimeline, false);
    }
}
