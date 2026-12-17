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

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Reference-counted wrapper around a shared {@link HoodieTableFileSystemView}.
 *
 * <p>The underlying fs view is cached per table and shared by concurrent scan nodes. Closing it while
 * another thread is still planning splits is unsafe, so the wrapper only closes the view after its cache
 * and loader owners have retired and all acquired leases have been released.
 */
public class HudiFsViewCacheValue {
    private final HoodieTableFileSystemView fsView;
    private final HoodieTableMetaClient metaClient;
    // Do not hold the lifetime monitor across timeline I/O: eviction must be able to retire this view.
    private final ReentrantLock syncLock = new ReentrantLock();
    private boolean reusable;

    // Cache and loader ownership are independent so an asynchronous removal callback cannot close
    // a rejected value before getFsView has handed it to the caller that performed the load.
    private int refCount = 2;
    private boolean cacheReferenceReleased;
    private boolean loaderReferenceReleased;
    private boolean closed = false;

    public HudiFsViewCacheValue(HoodieTableFileSystemView fsView) {
        this(fsView, null);
    }

    HudiFsViewCacheValue(HoodieTableFileSystemView fsView, HoodieTableMetaClient metaClient) {
        this.fsView = fsView;
        this.metaClient = metaClient;
    }

    private void syncIfNeeded() throws InterruptedException {
        syncLock.lockInterruptibly();
        try {
            // Hudi 1.0.2's non-incremental sync clears every loaded partition, even on a hot view.
            // Compare against the timeline Hudi actually installed, not a pre-sync observation.
            if (reusable && matchesView(metaClient.reloadActiveTimeline())) {
                return;
            }
            // A failed sync can leave a partially reset view. Force a full retry in that case.
            reusable = false;
            fsView.sync();
            reusable = metaClient != null && matchesView(metaClient.getActiveTimeline());
        } finally {
            syncLock.unlock();
        }
    }

    private boolean matchesView(HoodieTimeline active) {
        List<HoodieInstant> current = active.getInstants();
        List<HoodieInstant> visible = fsView.getTimeline().getInstants();
        if (current.isEmpty() || current.size() != visible.size()) {
            return false;
        }
        // A late completion can leave the latest requested instant unchanged. Hudi's instant
        // equality and timeline hash both omit completion time. Keep pending operations on full sync.
        for (int i = 0; i < current.size(); i++) {
            HoodieInstant instant = current.get(i);
            HoodieInstant previous = visible.get(i);
            if (!instant.isCompleted() || !instant.equals(previous)
                    || !Objects.equals(instant.getCompletionTime(), previous.getCompletionTime())) {
                return false;
            }
        }
        return true;
    }

    public Lease tryAcquire() {
        synchronized (this) {
            if (cacheReferenceReleased && loaderReferenceReleased) {
                return null;
            }
            refCount++;
            return new Lease(this, fsView);
        }
    }

    public synchronized void releaseCacheReference() {
        if (!cacheReferenceReleased) {
            cacheReferenceReleased = true;
            releaseReference();
        }
    }

    public synchronized void releaseLoaderReference() {
        if (!loaderReferenceReleased) {
            loaderReferenceReleased = true;
            releaseReference();
        }
    }

    public synchronized void retire() {
        releaseCacheReference();
        releaseLoaderReference();
    }

    private synchronized void release() {
        releaseReference();
    }

    private void releaseReference() {
        if (refCount <= 0) {
            throw new IllegalStateException("Hudi fs view released without a matching acquisition");
        }
        refCount--;
        maybeClose();
    }

    private void maybeClose() {
        if (!closed && refCount == 0) {
            closed = true;
            fsView.close();
        }
    }

    /** A lease pins the exact cache generation until split planning has finished using it. */
    public static class Lease implements AutoCloseable {
        private HudiFsViewCacheValue owner;
        private final HoodieTableFileSystemView fsView;

        private Lease(HudiFsViewCacheValue owner, HoodieTableFileSystemView fsView) {
            this.owner = owner;
            this.fsView = fsView;
        }

        public HoodieTableFileSystemView get() {
            return fsView;
        }

        void syncIfNeeded() throws InterruptedException {
            owner.syncIfNeeded();
        }

        @Override
        public synchronized void close() {
            if (owner != null) {
                owner.release();
                owner = null;
            }
        }
    }
}
