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

import com.google.common.base.Throwables;

import java.io.Closeable;
import java.util.Stack;
import javax.annotation.concurrent.GuardedBy;

/**
 * Guards planner-scoped closeable resources and binds leak tracking to resource registration
 * without holding any reference back to {@link StatementContext}.
 */
final class PlannerResourceGuard {
    @GuardedBy("this")
    private final Stack<CloseableResource> resources = new Stack<>();
    @GuardedBy("this")
    private PlannerLockLeakTracker leakTracker;

    synchronized boolean isEmpty() {
        return resources.isEmpty();
    }

    synchronized void add(Closeable resource, String resourceName, String queryId) {
        resources.push(new CloseableResource(resource));
        if (leakTracker == null) {
            leakTracker = PlannerLockLeakTracker.register(this, resourceName, queryId);
        }
    }

    synchronized void releaseAll() {
        Throwable throwable = null;
        try {
            while (!resources.isEmpty()) {
                try {
                    resources.pop().close();
                } catch (Throwable t) {
                    if (throwable == null) {
                        throwable = t;
                    }
                }
            }
        } finally {
            if (resources.isEmpty() && leakTracker != null) {
                leakTracker.unregister();
                leakTracker = null;
            }
        }
        if (throwable != null) {
            Throwables.throwIfInstanceOf(throwable, RuntimeException.class);
            throw new IllegalStateException("Release resource failed", throwable);
        }
    }

    synchronized PlannerLockLeakTracker getLeakTrackerForTest() {
        return leakTracker;
    }

    private static final class CloseableResource implements Closeable {
        private final Closeable resource;
        private boolean closed;

        private CloseableResource(Closeable resource) {
            this.resource = resource;
        }

        @Override
        public void close() {
            if (!closed) {
                try {
                    resource.close();
                } catch (Throwable t) {
                    Throwables.throwIfInstanceOf(t, RuntimeException.class);
                    throw new IllegalStateException("Close resource failed: " + t.getMessage(), t);
                }
                closed = true;
            }
        }
    }
}
