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

import org.apache.doris.catalog.Type;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TResultSinkType;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * A session that this frontend makes for itself, e.g. to collect statistics, to refresh a materialized view or to run a
 * scheduled job. It has no client. The code that made the session reads the rows of a query from the executor, which
 * takes them in the text format of MySQL; a result that is sent to the client all the same goes nowhere.
 *
 * <p>So the session counts as a MySQL one: that is what the audit log shows, and what decides how a query is planned.
 */
public final class InternalProtocolAdapter implements ProtocolAdapter {
    private static final ResultSender DISCARD = new ResultSender() {
        @Override
        public void sendResultSet(ResultSet resultSet, List<ResultColumn> fieldInfos, boolean binaryRows) {
        }

        @Override
        public void sendFields(List<String> colNames, List<ResultColumn> fieldInfos, List<Type> types) {
        }

        @Override
        public void sendRow(ByteBuffer row) {
        }

        @Override
        public void reset() {
        }
    };

    @Override
    public ConnectType type() {
        return ConnectType.MYSQL;
    }

    @Override
    public TResultSinkType resultSinkType() {
        return TResultSinkType.MYSQL_PROTOCOL;
    }

    @Override
    public ResultDelivery resultDelivery() {
        return ResultDelivery.RELAYED;
    }

    @Override
    public boolean supportsSqlCacheReplay() {
        return true;
    }

    @Override
    public boolean canReplayForwardedQueryResult() {
        return true;
    }

    @Override
    public boolean supportsFeSideResult() {
        return true;
    }

    @Override
    public boolean supportsShortCircuitPointQuery() {
        return true;
    }

    @Override
    public ResultSender resultSender(ConnectContext ctx) {
        return DISCARD;
    }

    @Override
    public boolean canRetryQuery(ConnectContext ctx) {
        return true;
    }

    @Override
    public void beforeStatement(ConnectContext ctx) {
    }

    /** The master needs to know nothing: there is no client that its answer has to suit. */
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
    public String remoteHostPortString(ConnectContext ctx) {
        return "";
    }

    @Override
    public void releaseSession(ConnectContext ctx) {
    }

    @Override
    public void closeConnection(ConnectContext ctx) {
    }
}
