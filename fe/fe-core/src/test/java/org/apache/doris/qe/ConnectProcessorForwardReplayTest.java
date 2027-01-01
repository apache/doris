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

package org.apache.doris.qe;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.protocol.ClientProtocols;
import org.apache.doris.qe.protocol.FakeFlightProtocolAdapter;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/** Replays forwarded statements with a processor that has no encoding of its own for requests and results. */
public class ConnectProcessorForwardReplayTest extends TestWithFeService {
    @Test
    public void testTheOtherFrontendGetsTheStatusAndTheResultSet() throws Exception {
        TMasterOpResult done = replay(request("drop database if exists nope"));
        Assertions.assertEquals(MysqlStateType.OK.name(), done.getStatus(), done.getErrMessage());
        Assertions.assertEquals(0, done.getPacket().length);
        Assertions.assertFalse(done.isSetQueryResultBufList());

        TMasterOpResult failed = replay(request("drop database nope"));
        Assertions.assertEquals(MysqlStateType.ERR.name(), failed.getStatus());
        Assertions.assertTrue(failed.getErrMessage().contains("nope"), failed.getErrMessage());

        TMasterOpResult shown = replay(request("show proc '/'"));
        Assertions.assertFalse(shown.getResultSet().getResultRows().isEmpty());
        Assertions.assertFalse(shown.isSetQueryResultBufList());
    }

    @Test
    public void testAPreparedStatementIsRefused() throws Exception {
        TMasterOpResult refused = replay(request("drop database if exists nope").setPrepareExecuteBuffer(new byte[0]));

        Assertions.assertEquals(MysqlStateType.ERR.name(), refused.getStatus());
        Assertions.assertTrue(refused.getErrMessage().contains("cannot be decoded"), refused.getErrMessage());
    }

    @Test
    public void testTheServiceTakesTheProcessorFromTheClientProtocols() throws Exception {
        List<ConnectContext> replays = new ArrayList<>();
        ExecuteEnv execEnv = ExecuteEnv.getInstance();
        ClientProtocols original = execEnv.getClientProtocols();
        execEnv.setClientProtocols(new ClientProtocols(List.of(), sessionId -> {
            replays.add(newContext(sessionId));
            return new ConnectProcessor(replays.get(0)) {
            };
        }));
        SystemInfoService.HostInfo self = Env.getCurrentEnv().getSelfNode();
        try {
            TMasterOpResult shown = new FrontendServiceImpl(execEnv).forward(request("show proc '/'")
                    .setSessionId("session-2").setClientNodeHost(self.getHost()).setClientNodePort(self.getPort())
                    .setConnectingFeLocalResourceGroup("group-1"));
            Assertions.assertFalse(shown.getResultSet().getResultRows().isEmpty());
        } finally {
            execEnv.setClientProtocols(original);
            connectContext.setThreadLocalInfo();
        }
        Assertions.assertEquals(1, replays.size());
        ConnectContext ctx = replays.get(0);
        Assertions.assertEquals("session-2", ctx.getSessionId());
        // What the request says about the frontend that sent it.
        Assertions.assertEquals(self.getHost(), ctx.getCurrentConnectedFEIp());
        Assertions.assertEquals("group-1", ctx.getConnectingFeLocalResourceGroup());
    }

    private static TMasterOpRequest request(String sql) {
        return new TMasterOpRequest().setUser("root").setDb("").setSql(sql)
                .setCurrentUserIdent(UserIdentity.ROOT.toThrift());
    }

    private static ConnectContext newContext(String sessionId) {
        return ConnectContext.forProxy(new FakeFlightProtocolAdapter(null), sessionId);
    }

    private TMasterOpResult replay(TMasterOpRequest request) throws Exception {
        try {
            TMasterOpResult result = new ConnectProcessor(newContext("session-1")) {
            }.proxyExecute(request);
            // Fails if a required field is missing.
            TMasterOpResult received = new TMasterOpResult();
            new TDeserializer().deserialize(received, new TSerializer().serialize(result));
            return received;
        } finally {
            connectContext.setThreadLocalInfo();
        }
    }
}
