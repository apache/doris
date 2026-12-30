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
import org.apache.doris.common.AnalysisException;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TNetworkAddress;

import com.google.common.collect.ImmutableMap;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Arrays;

public class FEOpExecutorMysqlProtocolTest {
    @Test
    public void testForwardRequestCarriesMysqlProtocolContext() throws Exception {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            ConnectContext context = createContext();
            context.getMysqlChannel().setClientDeprecatedEOF();
            context.setCommand(MysqlCommand.COM_STMT_EXECUTE);
            context.setCursorFetchRequested(true);
            context.setConnectAttributes(ImmutableMap.of(
                    "_client_name", "MySQL Connector/J", "_client_version", "8.2.0"));

            TMasterOpRequest request = new TestFEOpExecutor(context).build();

            Assertions.assertTrue(request.isClientDeprecatedEOF());
            Assertions.assertTrue(request.isCursorFetchRequested());
            Assertions.assertTrue(request.isEmptyCursorSupported());
            Assertions.assertEquals("8.2.0", request.getConnectAttributes().get("_client_version"));

            for (byte[] payload : Arrays.asList(new byte[0], new byte[] {0, 1, 3, 0, 42, 0, 0, 0})) {
                context.setPrepareExecuteBuffer(ByteBuffer.wrap(payload));
                request = new TestFEOpExecutor(context).build();
                TMasterOpRequest restored = new TMasterOpRequest();
                new TDeserializer().deserialize(restored, new TSerializer().serialize(request));
                // Presence, including a zero-length payload, selects COM_STMT_EXECUTE on the master.
                Assertions.assertTrue(restored.isSetPrepareExecuteBuffer());
                Assertions.assertArrayEquals(payload, restored.getPrepareExecuteBuffer());
                Assertions.assertTrue(restored.isCursorFetchRequested());
                Assertions.assertTrue(restored.isEmptyCursorSupported());
            }
        }
    }

    @Test
    public void testMysqlSessionKeepsCarryingDeprecatedEof() throws Exception {
        try (MockedStatic<Env> mockedEnv = mockSelfNode()) {
            ConnectContext context = createContext();
            context.getMysqlChannel().setClientDeprecatedEOF();

            TMasterOpRequest request = new TestFEOpExecutor(context).build();

            Assertions.assertTrue(request.isSetClientDeprecatedEOF());
            Assertions.assertTrue(request.isClientDeprecatedEOF());
        }
    }

    @Test
    public void testMysqlSessionWithoutDeprecatedEof() throws Exception {
        try (MockedStatic<Env> mockedEnv = mockSelfNode()) {
            ConnectContext context = createContext();
            context.setCapability(new MysqlCapability(MysqlCapability.DEFAULT_CAPABILITY.getFlags()
                    & ~MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit()));

            TMasterOpRequest request = new TestFEOpExecutor(context).build();

            Assertions.assertTrue(request.isSetClientDeprecatedEOF());
            Assertions.assertFalse(request.isClientDeprecatedEOF());
        }
    }

    @Test
    public void testForwardedCapabilityAndMissingCursorFlag() throws Exception {
        int legacyFlags = MysqlCapability.DEFAULT_CAPABILITY.getFlags()
                & ~MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
        TMasterOpRequest request = new TMasterOpRequest();
        request.setMysqlCapability(legacyFlags);
        ConnectContext context = createContext();
        MysqlProtocolAdapter.of(context).restoreFromForwardRequest(context, request);
        Assertions.assertEquals(legacyFlags, context.getCapability().getFlags());
        Assertions.assertFalse(context.getMysqlChannel().getSerializer().getCapability().isDeprecatedEOF());

        request = new TMasterOpRequest();
        request.setClientDeprecatedEOF(true);
        request.setPrepareExecuteBuffer(new byte[] {0});
        context = createContext();
        context.setConnectAttributes(ImmutableMap.of("_client_name", "MySQL Connector/J", "_client_version", "8.2.0"));
        MysqlProtocolAdapter.of(context).restoreFromForwardRequest(context, request);
        Assertions.assertFalse(context.isCursorFetchRequested());
        Assertions.assertTrue(context.getCapability().isDeprecatedEOF());
        request.setCursorFetchRequested(true);
        MysqlProtocolAdapter.of(context).restoreFromForwardRequest(context, request);
        Assertions.assertTrue(context.isCursorFetchRequested());
        request.setCursorFetchRequested(false);
        MysqlProtocolAdapter.of(context).restoreFromForwardRequest(context, request);
        Assertions.assertFalse(context.isCursorFetchRequested());
    }

    private static MockedStatic<Env> mockSelfNode() {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSelfNode()).thenReturn(new SystemInfoService.HostInfo("127.0.0.1", 9010));
        MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        return mockedEnv;
    }

    private ConnectContext createContext() {
        ConnectContext context = new ConnectContext();
        context.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("alice", "%"));
        context.setRemoteIP("127.0.0.1");
        context.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        return context;
    }

    private static class TestFEOpExecutor extends FEOpExecutor {
        private TestFEOpExecutor(ConnectContext context) {
            super(new TNetworkAddress("127.0.0.1", 9010), new OriginStatement("select 1", 0), context, true);
        }

        private TMasterOpRequest build() throws AnalysisException {
            return buildStmtForwardParams();
        }
    }
}
