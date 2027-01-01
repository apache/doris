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

import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TResultSinkType;

/**
 * Stands in for the Arrow Flight SQL adapter in the tests of the kernel, which cannot see it: the protocol is in a
 * module that depends on this one. It answers the kernel as the real one does, keeps the result a query left on the
 * backends, and has no client.
 *
 * <p>FlightProtocolAdapterTest in the module of the protocol compares the two, so a trait that changes there has to
 * change here.
 */
public final class FakeFlightProtocolAdapter implements ProtocolAdapter {
    private final String sessionKey;
    private BackendResult requestResult;

    public FakeFlightProtocolAdapter(String sessionKey) {
        this.sessionKey = sessionKey;
    }

    /** The result that the last query left on the backends, or null. */
    public BackendResult getRequestResult() {
        return requestResult;
    }

    @Override
    public ConnectType type() {
        return ConnectType.ARROW_FLIGHT_SQL;
    }

    @Override
    public String sessionKey() {
        return sessionKey;
    }

    @Override
    public String remoteHostPortString(ConnectContext ctx) {
        return ctx.getRemoteIP();
    }

    @Override
    public TResultSinkType resultSinkType() {
        return TResultSinkType.ARROW_FLIGHT_PROTOCOL;
    }

    @Override
    public ResultDelivery resultDelivery() {
        return ResultDelivery.PULLED;
    }

    @Override
    public boolean supportsSqlCacheReplay() {
        return false;
    }

    @Override
    public boolean canReplayForwardedQueryResult() {
        return false;
    }

    @Override
    public boolean supportsFeSideResult() {
        return false;
    }

    @Override
    public boolean supportsShortCircuitPointQuery() {
        return false;
    }

    @Override
    public boolean canRetryQuery(ConnectContext ctx) {
        return false;
    }

    @Override
    public ResultSender resultSender(ConnectContext ctx) {
        throw new UnsupportedOperationException("no client to send a result to");
    }

    @Override
    public void beforeStatement(ConnectContext ctx) {
    }

    @Override
    public void acceptBackendResult(ConnectContext ctx, BackendResult result) {
        requestResult = result;
    }

    @Override
    public void fillForwardRequest(ConnectContext ctx, TMasterOpRequest request) {
    }

    @Override
    public boolean finishStatement(ConnectContext ctx, StmtExecutor executor, int stmtIndex, int stmtCount) {
        return true;
    }

    @Override
    public void afterStatement(ConnectContext ctx) {
    }

    @Override
    public void releaseSession(ConnectContext ctx) {
    }

    @Override
    public void closeConnection(ConnectContext ctx) {
        ctx.getConnectScheduler().getConnectPoolMgr().unregisterConnection(ctx);
    }
}
