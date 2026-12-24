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

package org.apache.doris.nereids;

import com.google.common.base.FinalizablePhantomReference;
import com.google.common.base.FinalizableReferenceQueue;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Reports abandoned planner resources without retaining the statement's plan graph. */
final class PlannerLockLeakTracker extends FinalizablePhantomReference<PlannerResourceGuard> {
    private static final Logger LOG = LogManager.getLogger(PlannerLockLeakTracker.class);
    private static final Set<PlannerLockLeakTracker> PENDING = ConcurrentHashMap.newKeySet();
    private static final FinalizableReferenceQueue QUEUE = new FinalizableReferenceQueue();

    private final String resourceName;
    private final String ownerThread;
    private final String queryId;

    private PlannerLockLeakTracker(PlannerResourceGuard owner, String resourceName, String queryId) {
        super(owner, QUEUE);
        this.resourceName = resourceName;
        this.ownerThread = Thread.currentThread().getName();
        this.queryId = queryId;
    }

    static PlannerLockLeakTracker register(PlannerResourceGuard owner, String resourceName, String queryId) {
        PlannerLockLeakTracker reference = new PlannerLockLeakTracker(owner, resourceName, queryId);
        // Keep the phantom reference itself alive until the resource scope is released or reported.
        PENDING.add(reference);
        return reference;
    }

    void unregister() {
        PENDING.remove(this);
        clear();
    }

    @Override
    public void finalizeReferent() {
        if (PENDING.remove(this)) {
            // Table read locks must be released on the owning thread.
            LOG.error("Resources leak: planner lock scope abandoned for table {}, thread {}, query {}",
                    resourceName, ownerThread, queryId);
        }
    }
}
