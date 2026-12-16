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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.OperationType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.locks.ReentrantReadWriteLock;

public class MTMVAlterJournalTest {
    private MTMV createMv() {
        MTMV mv = new MTMV();
        mv.setStatus(new MTMVStatus());
        mv.setRefreshInfo(new MTMVRefreshInfo());
        return mv;
    }

    private void verifyJournalBoundary(MTMVAlterOpType type) {
        MTMV mv = createMv();
        AlterMTMV alter = new AlterMTMV(new TableNameInfo("db", "mv"), type);
        alter.setRefreshInfo(new MTMVRefreshInfo());
        alter.setStatus(new MTMVStatus(MTMVState.SCHEMA_CHANGE, "changed"));
        ReentrantReadWriteLock lock = Deencapsulation.getField(mv, "mvRwLock");
        Env env = Mockito.mock(Env.class);
        EditLog log = Mockito.mock(EditLog.class);
        EditLogItem item = Mockito.mock(EditLogItem.class);
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getMtmvCacheManager()).thenReturn(Mockito.mock(MTMVCacheManager.class));
        Mockito.when(env.getMtmvService()).thenReturn(Mockito.mock(MTMVService.class));
        Mockito.when(log.submitEdit(OperationType.OP_ALTER_MTMV, alter)).thenAnswer(invocation -> {
            Assertions.assertTrue(lock.isWriteLockedByCurrentThread());
            if (type == MTMVAlterOpType.ALTER_STATUS) {
                Assertions.assertEquals(MTMVState.SCHEMA_CHANGE, mv.getStatus().getState());
            }
            return item;
        });
        Mockito.when(item.await()).thenAnswer(invocation -> {
            Assertions.assertFalse(lock.isWriteLockedByCurrentThread());
            return 1L;
        });
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            boolean status = type == MTMVAlterOpType.ALTER_STATUS;
            EditLogItem pending = status ? mv.alterStatus(alter, false) : mv.alterRefreshInfo(alter, false);
            pending.await();
            Assertions.assertNull(status ? mv.alterStatus(alter, true) : mv.alterRefreshInfo(alter, true));
            Mockito.verify(log).submitEdit(OperationType.OP_ALTER_MTMV, alter);
            Mockito.verify(item).await();
        }
    }

    @Test
    public void testRefreshJournalBoundary() {
        verifyJournalBoundary(MTMVAlterOpType.ALTER_REFRESH_INFO);
    }

    @Test
    public void testStatusJournalBoundary() {
        verifyJournalBoundary(MTMVAlterOpType.ALTER_STATUS);
    }
}
