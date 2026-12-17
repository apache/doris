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

import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.versioning.v2.InstantGeneratorV2;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class HudiFsViewCacheValueTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testReusePartitionUntilLateCommitCompletes() throws Exception {
        HoodieTableMetaClient client = HoodieTableMetaClient.newTableBuilder()
                .setTableType(HoodieTableType.COPY_ON_WRITE).setTableName("reuse_view")
                .initTable(new HadoopStorageConfiguration(new Configuration()),
                        folder.newFolder().toURI().toString());
        String latest = "20260101120000000";
        client.getActiveTimeline().createCompleteInstant(client.createNewInstant(
                HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, latest, "20260101120001000"));
        HoodieTableMetadata metadata = Mockito.mock(HoodieTableMetadata.class);
        HoodieTableFileSystemView view = new HoodieTableFileSystemView(metadata, client, client.reloadActiveTimeline());
        HudiFsViewCacheValue value = new HudiFsViewCacheValue(view, client);
        try {
            scanPartition(value, latest);
            scanPartition(value, latest);
            Mockito.verify(metadata).getAllFilesInPartition(Mockito.any(StoragePath.class));

            // An earlier requested instant finishes late. The latest requested instant stays the same.
            client.getActiveTimeline().createCompleteInstant(client.createNewInstant(
                    HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION,
                    "20260101115900000", "20260101120002000"));
            scanPartition(value, latest);
            scanPartition(value, latest);
            Mockito.verify(metadata, Mockito.times(2)).getAllFilesInPartition(Mockito.any(StoragePath.class));
        } finally {
            value.retire();
        }
    }

    private void scanPartition(HudiFsViewCacheValue value, String instant) throws Exception {
        try (HudiFsViewCacheValue.Lease lease = value.tryAcquire()) {
            lease.syncIfNeeded();
            lease.get().getLatestBaseFilesBeforeOrOn("p=1", instant).count();
        }
    }

    private HudiFsViewCacheValue cachedView(HoodieTableFileSystemView view, HoodieActiveTimeline active) {
        HoodieTableMetaClient client = Mockito.mock(HoodieTableMetaClient.class);
        Mockito.when(client.getActiveTimeline()).thenReturn(active);
        Mockito.when(client.reloadActiveTimeline()).thenReturn(active);
        return new HudiFsViewCacheValue(view, client);
    }

    private HoodieActiveTimeline completedTimeline(String completionTime) {
        HoodieActiveTimeline timeline = Mockito.mock(HoodieActiveTimeline.class);
        HoodieInstant instant = new InstantGeneratorV2().createNewInstant(
                HoodieInstant.State.COMPLETED, HoodieTimeline.COMMIT_ACTION, "20260101120000000", completionTime);
        Mockito.when(timeline.getInstants()).thenReturn(Collections.singletonList(instant));
        return timeline;
    }

    @Test
    public void testChangedCompletionAndFailedSyncPreventReuse() throws Exception {
        HoodieTableFileSystemView view = Mockito.mock(HoodieTableFileSystemView.class);
        HoodieActiveTimeline active = completedTimeline("20260101120001000");
        Mockito.when(view.getTimeline()).thenReturn(active);
        HudiFsViewCacheValue value = cachedView(view, active);
        try (HudiFsViewCacheValue.Lease lease = value.tryAcquire()) {
            lease.syncIfNeeded();
            HoodieActiveTimeline different = completedTimeline("20260101120002000");
            Mockito.when(view.getTimeline()).thenReturn(different);
            Mockito.doThrow(new IllegalStateException("sync failed")).doNothing().when(view).sync();
            Assert.assertThrows(IllegalStateException.class, lease::syncIfNeeded);

            // Even matching instants cannot validate a view partially reset by a failed sync.
            Mockito.when(view.getTimeline()).thenReturn(active);
            lease.syncIfNeeded();
            lease.syncIfNeeded();
            Mockito.verify(view, Mockito.times(3)).sync();
        } finally {
            value.retire();
        }
    }

    @Test
    public void testPendingCompactionAlwaysSyncs() throws Exception {
        HoodieTableFileSystemView view = Mockito.mock(HoodieTableFileSystemView.class);
        HoodieActiveTimeline active = Mockito.mock(HoodieActiveTimeline.class);
        HoodieInstant pending = new InstantGeneratorV2().createNewInstant(
                HoodieInstant.State.REQUESTED, HoodieTimeline.COMPACTION_ACTION, "20260101120000000");
        Mockito.when(active.getInstants()).thenReturn(Collections.singletonList(pending));
        Mockito.when(view.getTimeline()).thenReturn(active);
        HudiFsViewCacheValue value = cachedView(view, active);
        try (HudiFsViewCacheValue.Lease lease = value.tryAcquire()) {
            lease.syncIfNeeded();
            lease.syncIfNeeded();
            Mockito.verify(view, Mockito.times(2)).sync();
        } finally {
            value.retire();
        }
    }

    @Test
    public void testConcurrentLeasesShareSyncWithoutBlockingEviction() throws Exception {
        HoodieTableFileSystemView view = Mockito.mock(HoodieTableFileSystemView.class);
        HoodieActiveTimeline active = completedTimeline("20260101120001000");
        Mockito.when(view.getTimeline()).thenReturn(active);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            entered.countDown();
            Assert.assertTrue(resume.await(10, TimeUnit.SECONDS));
            return null;
        }).when(view).sync();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        HudiFsViewCacheValue value = cachedView(view, active);
        try (HudiFsViewCacheValue.Lease first = value.tryAcquire();
                HudiFsViewCacheValue.Lease second = value.tryAcquire()) {
            Future<?> one = workers.submit(() -> {
                first.syncIfNeeded();
                return null;
            });
            Assert.assertTrue(entered.await(5, TimeUnit.SECONDS));
            Future<?> two = workers.submit(() -> {
                second.syncIfNeeded();
                return null;
            });
            value.retire();
            Mockito.verify(view, Mockito.never()).close();
            resume.countDown();
            one.get(5, TimeUnit.SECONDS);
            two.get(5, TimeUnit.SECONDS);
            Mockito.verify(view).sync();
        } finally {
            resume.countDown();
            workers.shutdownNow();
            value.retire();
        }
        Mockito.verify(view).close();
    }

    @Test
    public void testEvictionClosesAfterExactLeaseRelease() {
        HoodieTableFileSystemView view = Mockito.mock(HoodieTableFileSystemView.class);
        HudiFsViewCacheValue value = new HudiFsViewCacheValue(view);
        HudiFsViewCacheValue.Lease lease = value.tryAcquire();

        Assert.assertNotNull(lease);
        Assert.assertSame(view, lease.get());
        value.releaseLoaderReference();
        value.releaseCacheReference();
        Mockito.verify(view, Mockito.never()).close();
        Assert.assertNull(value.tryAcquire());

        lease.close();
        Mockito.verify(view).close();
        lease.close();
        Mockito.verify(view, Mockito.times(1)).close();
    }

    @Test
    public void testEvictionBeforeLoaderReferenceHandoff() {
        HoodieTableFileSystemView view = Mockito.mock(HoodieTableFileSystemView.class);
        HudiFsViewCacheValue value = new HudiFsViewCacheValue(view);

        value.releaseCacheReference();

        Mockito.verify(view, Mockito.never()).close();
        HudiFsViewCacheValue.Lease lease = value.tryAcquire();
        Assert.assertNotNull(lease);
        value.releaseLoaderReference();
        Mockito.verify(view, Mockito.never()).close();
        lease.close();
        Mockito.verify(view).close();
    }

    @Test
    public void testRepeatedLeaseAcquisition() {
        HoodieTableFileSystemView view = Mockito.mock(HoodieTableFileSystemView.class);
        HudiFsViewCacheValue value = new HudiFsViewCacheValue(view);
        HudiFsViewCacheValue.Lease firstLease = value.tryAcquire();
        value.releaseLoaderReference();

        Assert.assertNotNull(firstLease);
        firstLease.close();
        HudiFsViewCacheValue.Lease secondLease = value.tryAcquire();
        Assert.assertNotNull(secondLease);
        secondLease.close();

        Mockito.verify(view, Mockito.never()).sync();
    }
}
