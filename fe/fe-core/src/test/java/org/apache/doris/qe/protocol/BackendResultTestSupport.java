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

package org.apache.doris.qe.protocol;

import org.apache.doris.analysis.Expr;
import org.apache.doris.common.Status;
import org.apache.doris.proto.InternalService.PCancelPlanFragmentResult;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.util.concurrent.Futures;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;

/** Results that queries left on backends, for tests of what becomes of them. */
public final class BackendResultTestSupport {
    /** What a result stops and releases: stands in for the executor of its query. */
    public interface Query {
        void cancel(Status reason);

        void release();
    }

    private BackendResultTestSupport() {
    }

    /** The result of {@code query}, in one part. */
    public static BackendResult resultOf(Query query, TUniqueId queryId, TUniqueId resultId, boolean needsFrontend) {
        return new BackendResult(queryId, Collections.singletonList(part(resultId, "127.0.0.1", 8070, 8060)),
                Collections.emptyList(), 0L, 0, needsFrontend, query::cancel, query::release);
    }

    /** The result of a query that started then, runs with that timeout, and still needs this frontend. */
    public static BackendResult deferredResultOf(Query query, long startTimeMs, int execTimeoutS) {
        TUniqueId queryId = new TUniqueId(startTimeMs, execTimeoutS);
        return new BackendResult(queryId, Collections.singletonList(part(queryId, "127.0.0.1", 8070, 8060)),
                Collections.emptyList(), startTimeMs, execTimeoutS, true, query::cancel, query::release);
    }

    /** A result in these parts, which nothing needs to be released for. */
    public static BackendResult resultIn(List<BackendResult.Part> parts, List<Expr> outputExprs) {
        return new BackendResult(new TUniqueId(1, 1), parts, outputExprs, 0L, 0, false, reason -> { }, () -> { });
    }

    /** A part of a result on the backend at {@code host}. */
    public static BackendResult.Part part(TUniqueId resultId, String host, int arrowFlightPort, int brpcPort) {
        Backend backend = new Backend(1L, host, 9050);
        backend.setArrowFlightSqlPort(arrowFlightPort);
        backend.setBrpcPort(brpcPort);
        return new BackendResult.Part(resultId, backend);
    }

    /** Backends that all do as they are told when {@code queryId} is cancelled on them. */
    public static BackendServiceProxy cancellingProxy(TUniqueId queryId) throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.cancelPipelineXPlanFragmentAsync(Mockito.any(), Mockito.eq(queryId), Mockito.any()))
                .thenReturn(Futures.immediateFuture(answer(TStatusCode.OK)));
        return proxy;
    }

    /** What a backend answers a cancellation with. */
    public static PCancelPlanFragmentResult answer(TStatusCode status) {
        return PCancelPlanFragmentResult.newBuilder()
                .setStatus(PStatus.newBuilder().setStatusCode(status.getValue())).build();
    }
}
