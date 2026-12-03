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

package org.apache.doris.job.extensions.mtmv;

import org.apache.doris.common.ErrorCode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.transaction.TransactionStatus;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class MTMVTaskCommittedRowsTest {

    @Test
    public void testExtractCommittedLoadedRowsCoversVisibleTimeoutAndAborted() {
        Assertions.assertEquals(0L, MTMVTask.extractCommittedLoadedRows(null));

        // 1. Committed and visible insert.
        ConnectContext visibleCtx = new ConnectContext();
        visibleCtx.setOrUpdateInsertResult(1L, "lbl1", "db", "mv", TransactionStatus.VISIBLE, 42L, 0);
        visibleCtx.getState().setOk(42L, 0, "");
        Assertions.assertEquals(42L, MTMVTask.extractCommittedLoadedRows(visibleCtx));

        // 2. Committed insert that timed out waiting for visibility with insert_visible_timeout_return_mode=error.
        ConnectContext timeoutErrCtx = new ConnectContext();
        timeoutErrCtx.setOrUpdateInsertResult(2L, "lbl2", "db", "mv", TransactionStatus.COMMITTED, 17L, 0);
        timeoutErrCtx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR,
                "transaction commit successfully, BUT data did not become visible");
        Assertions.assertEquals(17L, MTMVTask.extractCommittedLoadedRows(timeoutErrCtx));

        // 3. Aborted insert must not be counted.
        ConnectContext abortedCtx = new ConnectContext();
        abortedCtx.setOrUpdateInsertResult(3L, "lbl3", "db", "mv", TransactionStatus.ABORTED, 99L, 0);
        abortedCtx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "aborted");
        Assertions.assertEquals(0L, MTMVTask.extractCommittedLoadedRows(abortedCtx));

        // 4. Fallback to QueryState affectedRows only when state is OK.
        ConnectContext okFallbackCtx = new ConnectContext();
        okFallbackCtx.getState().setOk(8L, 0, "");
        Assertions.assertEquals(8L, MTMVTask.extractCommittedLoadedRows(okFallbackCtx));

        ConnectContext errFallbackCtx = new ConnectContext();
        errFallbackCtx.getState().setOk(8L, 0, "");
        errFallbackCtx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "failed");
        Assertions.assertEquals(0L, MTMVTask.extractCommittedLoadedRows(errFallbackCtx));
    }
}
