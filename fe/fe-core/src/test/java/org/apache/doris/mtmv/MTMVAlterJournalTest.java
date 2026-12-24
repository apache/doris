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

package org.apache.doris.mtmv;

import org.apache.doris.alter.Alter;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.OperationType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class MTMVAlterJournalTest {
    private MTMV createMv() {
        MTMV mv = new MTMV();
        mv.setStatus(new MTMVStatus());
        MTMVRefreshInfo initial = new MTMVRefreshInfo();
        initial.setRefreshMethod(RefreshMethod.AUTO);
        mv.setRefreshInfo(initial);
        return mv;
    }

    private void verifyJournalBoundary(MTMVAlterOpType type) throws Exception {
        MTMV mv = createMv();
        AlterMTMV alter = new AlterMTMV(new TableNameInfo("db", "mv"), type);
        MTMVRefreshInfo update = new MTMVRefreshInfo();
        update.setRefreshMethod(RefreshMethod.COMPLETE);
        alter.setRefreshInfo(update);
        alter.setStatus(new MTMVStatus(MTMVState.SCHEMA_CHANGE, "changed"));
        ReentrantReadWriteLock lock = Deencapsulation.getField(mv, "mvRwLock");
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        Mockito.when(catalog.getDbOrDdlException("db")).thenReturn(db);
        Mockito.when(db.getTableOrMetaException("mv", TableType.MATERIALIZED_VIEW)).thenReturn(mv);
        EditLog log = Mockito.mock(EditLog.class);
        EditLogItem item = Mockito.mock(EditLogItem.class);
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getMtmvCacheManager()).thenReturn(Mockito.mock(MTMVCacheManager.class));
        Mockito.when(env.getMtmvService()).thenReturn(Mockito.mock(MTMVService.class));
        Mockito.when(log.submitEdit(OperationType.OP_ALTER_MTMV, alter)).thenAnswer(invocation -> {
            Assertions.assertTrue(lock.isWriteLockedByCurrentThread());
            if (type == MTMVAlterOpType.ALTER_STATUS) {
                Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mv.getStatus().getState());
            } else {
                Assertions.assertEquals(RefreshMethod.COMPLETE, mv.getRefreshInfo().getRefreshMethod());
            }
            return item;
        });
        CountDownLatch waiting = new CountDownLatch(1);
        CountDownLatch durable = new CountDownLatch(1);
        Mockito.when(item.await()).thenAnswer(invocation -> {
            Assertions.assertFalse(lock.isWriteLocked());
            waiting.countDown();
            Assertions.assertTrue(durable.await(10, TimeUnit.SECONDS));
            return 1L;
        });

        // Static mocks are thread-local. Exercise the caller on the thread that will wait for durability.
        FutureTask<Void> live = new FutureTask<>(() -> {
            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(env);
                envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                Alter caller = Mockito.mock(Alter.class, Mockito.CALLS_REAL_METHODS);
                caller.processAlterMTMV(alter, false);
                Assertions.assertEquals(0L, durable.getCount());
                caller.processAlterMTMV(alter, true);
            }
            return null;
        });
        Thread worker = new Thread(live, "mtmv-alter-journal");
        worker.setDaemon(true);
        worker.start();
        try {
            Assertions.assertTrue(waiting.await(10, TimeUnit.SECONDS));
            Assertions.assertFalse(live.isDone());
            Assertions.assertFalse(lock.isWriteLocked());
        } finally {
            durable.countDown();
            live.get(10, TimeUnit.SECONDS);
        }
        // Replaying the same change must neither enqueue another edit nor wait on it.
        Mockito.verify(log).submitEdit(OperationType.OP_ALTER_MTMV, alter);
        Mockito.verify(item).await();
    }

    @Test
    public void testRefreshJournalBoundary() throws Exception {
        verifyJournalBoundary(MTMVAlterOpType.ALTER_REFRESH_INFO);
    }

    @Test
    public void testStatusJournalBoundary() throws Exception {
        verifyJournalBoundary(MTMVAlterOpType.ALTER_STATUS);
    }
}
