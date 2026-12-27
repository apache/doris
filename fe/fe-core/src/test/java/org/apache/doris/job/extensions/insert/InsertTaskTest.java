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

package org.apache.doris.job.extensions.insert;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class InsertTaskTest {
    @Test
    public void testMakeConnection() {
        ConnectContext ctx = InsertTask.makeConnectContext(null, null);
        Assertions.assertTrue(ctx.getState().isNereids());
        ConnectContext.remove();
    }

    @Test
    public void testBeforePreservesOriginStatement() throws Exception {
        String sql = "insert into target_table select 1";
        InsertTask task = new InsertTask("label", "test_db", sql, UserIdentity.ROOT);
        task.setJobId(1L);
        try {
            task.before();
            StatementContext context = ConnectContext.get().getStatementContext();
            Assertions.assertEquals(sql, context.getOriginStatement().originStmt);
            Assertions.assertSame(context.getOriginStatement(), context.getParsedStatement().getOrigStmt());
        } finally {
            ConnectContext.remove();
        }
    }
}
