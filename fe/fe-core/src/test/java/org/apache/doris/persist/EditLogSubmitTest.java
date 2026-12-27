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

package org.apache.doris.persist;

import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.Journal;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.persist.EditLog.EditLogItem;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public class EditLogSubmitTest {
    @Test
    public void testQueueOrderAndAwaitCompletion() throws Exception {
        boolean batch = Config.enable_batch_editlog;
        int maxItems = Config.batch_edit_log_max_item_num;
        long maxBytes = Config.batch_edit_log_max_byte_size;
        try {
            Config.enable_batch_editlog = true;
            Config.batch_edit_log_max_item_num = 2;
            Config.batch_edit_log_max_byte_size = 1024 * 1024;
            EditLog log = Mockito.mock(EditLog.class, Mockito.CALLS_REAL_METHODS);
            Journal journal = Mockito.mock(Journal.class);
            BlockingQueue<EditLogItem> queue = new LinkedBlockingQueue<>();
            Deencapsulation.setField(log, "logEditQueue", queue);
            Deencapsulation.setField(log, "journal", journal);
            Deencapsulation.setField(log, "lastEditLogRollTimeMs", System.currentTimeMillis());
            Mockito.doReturn(1).when(log).getNumEditStreams();
            Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenReturn(42L);
            EditLogItem first = log.submitEdit(OperationType.OP_ALTER_MTMV, new Text("first"));
            EditLogItem second = log.submitEdit(OperationType.OP_ALTER_MTMV, new Text("second"));
            FutureTask<Long> firstResult = new FutureTask<>(first::await);
            FutureTask<Long> secondResult = new FutureTask<>(second::await);
            Thread firstWaiter = startWaiter(firstResult, "first-edit-waiter");
            Thread secondWaiter = startWaiter(secondResult, "second-edit-waiter");
            try {
                // Block both callers before the real flusher assigns consecutive IDs and wakes them.
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() ->
                        firstWaiter.getState() == Thread.State.WAITING
                                && secondWaiter.getState() == Thread.State.WAITING);
            } finally {
                Deencapsulation.invoke(log, "flushEditLog");
            }
            Assertions.assertEquals(42L, firstResult.get(10, TimeUnit.SECONDS));
            Assertions.assertEquals(43L, secondResult.get(10, TimeUnit.SECONDS));
            Assertions.assertTrue(queue.isEmpty());
            ArgumentCaptor<JournalBatch> written = ArgumentCaptor.forClass(JournalBatch.class);
            Mockito.verify(journal).write(written.capture());
            Assertions.assertEquals(2, written.getValue().getJournalEntities().size());
            Assertions.assertSame(first.entity, written.getValue().getJournalEntities().get(0));
            Assertions.assertSame(second.entity, written.getValue().getJournalEntities().get(1));
        } finally {
            Config.enable_batch_editlog = batch;
            Config.batch_edit_log_max_item_num = maxItems;
            Config.batch_edit_log_max_byte_size = maxBytes;
        }
    }

    private static Thread startWaiter(FutureTask<Long> result, String name) {
        Thread thread = new Thread(result, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    @Test
    public void testDirectSubmissionIsAlreadyDurable() throws Exception {
        boolean batch = Config.enable_batch_editlog;
        int rollNum = Config.edit_log_roll_num;
        Config.enable_batch_editlog = false;
        Config.edit_log_roll_num = Integer.MAX_VALUE;
        try {
            EditLog log = Mockito.mock(EditLog.class, Mockito.CALLS_REAL_METHODS);
            Journal journal = Mockito.mock(Journal.class);
            Deencapsulation.setField(log, "journal", journal);
            Deencapsulation.setField(log, "lastEditLogRollTimeMs", System.currentTimeMillis());
            Text record = new Text("delta");
            Mockito.when(journal.write(OperationType.OP_ALTER_MTMV, record)).thenReturn(7L);
            EditLogItem item = log.submitEdit(OperationType.OP_ALTER_MTMV, record);
            Assertions.assertTrue(item.finished);
            Assertions.assertEquals(7L, item.await());
            Mockito.verify(journal).write(OperationType.OP_ALTER_MTMV, record);
        } finally {
            Config.enable_batch_editlog = batch;
            Config.edit_log_roll_num = rollNum;
        }
    }
}
