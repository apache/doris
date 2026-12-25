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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Optional;

class InsertIntoTableCommandTest {
    @Test
    void testRunInternalSkipsExecutionWhenCancelled() throws Exception {
        LogicalPlan logicalPlan = Mockito.mock(LogicalPlan.class);
        LogicalPlan source = Mockito.mock(LogicalPlan.class);
        Mockito.when(logicalPlan.child(0)).thenReturn(source);
        Mockito.when(source.toDigest()).thenReturn("SELECT a FROM src");
        InsertIntoTableCommand command = Mockito.spy(new InsertIntoTableCommand(
                logicalPlan, Optional.empty(), Optional.empty(), Optional.empty()));
        Assertions.assertTrue(command.getSelectDigest().isPresent());

        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getPendingCancelReason()).thenReturn(Status.CANCELLED);
        Assertions.assertThrows(UserException.class, () -> command.runWithUpdateInfo(ctx, executor, null));
        Mockito.verify(command, Mockito.never()).initPlan(ctx, executor);
        Assertions.assertFalse(command.getSelectDigest().isPresent());
    }
}
