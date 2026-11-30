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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.mysql.authenticate.TestLogAppender;

import org.apache.logging.log4j.Level;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

class StatementContextPlannerLockTest {
    @Test
    void statementContextDoesNotParticipateInFinalization() {
        // Finalization holds the full graph alive even after all table locks have been released.
        Assertions.assertThrows(NoSuchMethodException.class,
                () -> StatementContext.class.getDeclaredMethod("finalize"));
    }

    @Test
    void releasesLocksInReverseOrderAndCanAcquireThemAgain() {
        StatementContext context = new StatementContext(0);
        TableIf first = addTable(context, 1, "t1", true);
        TableIf second = addTable(context, 2, "t2", true);

        for (int cycle = 0; cycle < 2; cycle++) {
            context.lock();
            context.close();
            context.close();
        }

        InOrder order = Mockito.inOrder(first, second);
        for (int cycle = 0; cycle < 2; cycle++) {
            order.verify(first).tryReadLock(1, TimeUnit.MINUTES);
            order.verify(second).tryReadLock(1, TimeUnit.MINUTES);
            order.verify(second).readUnlock();
            order.verify(first).readUnlock();
        }
        Mockito.verify(first, Mockito.times(2)).readUnlock();
        Mockito.verify(second, Mockito.times(2)).readUnlock();
    }

    @Test
    void releasesPreviouslyAcquiredLockWhenNextAcquireFails() {
        StatementContext context = new StatementContext(0);
        TableIf first = addTable(context, 1, "t1", true);
        TableIf second = addTable(context, 2, "t2", false);

        try {
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class, context::lock);
            Assertions.assertTrue(failure.getMessage().contains("t2"));
            Mockito.verify(first).readUnlock();
            Mockito.verify(second, Mockito.never()).readUnlock();
        } finally {
            context.close();
        }
    }

    @Test
    void reportsAbandonedScopeOnlyOnce() throws ReflectiveOperationException {
        StatementContext context = new StatementContext(0);
        TableIf table = addTable(context, 1, "abandoned", true);
        context.lock();
        try {
            PlannerLockLeakTracker tracker = getTracker(context);
            String message = "planner lock scope abandoned for table internal.db.abandoned";
            try (TestLogAppender log = TestLogAppender.attach(PlannerLockLeakTracker.class)) {
                Assertions.assertTrue(tracker.enqueue());
                Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> log.contains(Level.ERROR, message));
            }
            try (TestLogAppender log = TestLogAppender.attach(PlannerLockLeakTracker.class)) {
                tracker.finalizeReferent();
                Assertions.assertFalse(log.contains(Level.ERROR, message));
            }
            Mockito.verify(table, Mockito.never()).readUnlock();
        } finally {
            context.close();
        }
    }

    @Test
    void releasedScopeCannotReportALeak() throws ReflectiveOperationException {
        StatementContext context = new StatementContext(0);
        addTable(context, 1, "released", true);
        context.lock();
        PlannerLockLeakTracker tracker = getTracker(context);
        context.close();

        try (TestLogAppender log = TestLogAppender.attach(PlannerLockLeakTracker.class)) {
            tracker.finalizeReferent();
            Assertions.assertFalse(log.contains(Level.ERROR,
                    "planner lock scope abandoned for table internal.db.released"));
        }
    }

    private PlannerLockLeakTracker getTracker(StatementContext context) throws ReflectiveOperationException {
        // Control reference-queue delivery without relying on when GC runs.
        Field field = StatementContext.class.getDeclaredField("plannerLockLeakTracker");
        field.setAccessible(true);
        return (PlannerLockLeakTracker) field.get(context);
    }

    private TableIf addTable(StatementContext context, long tableId, String name, boolean acquired) {
        TableIf table = Mockito.mock(TableIf.class);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(table.getName()).thenReturn(name);
        Mockito.when(table.getNameWithFullQualifiers()).thenReturn("internal.db." + name);
        Mockito.when(table.needReadLockWhenPlan()).thenReturn(true);
        Mockito.when(table.tryReadLock(1, TimeUnit.MINUTES)).thenReturn(acquired);
        context.getTables().put(Arrays.asList("internal", "db", name), table);
        return table;
    }
}
