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

package org.apache.doris.mysql.protocol;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.mysql.DummyMysqlChannel;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ExternalCatalogLookupFailureTestBase;
import org.apache.doris.qe.QueryState.MysqlStateType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class MysqlFieldListLookupFailureTest extends ExternalCatalogLookupFailureTestBase {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFieldListReturnsErrorAndKeepsSessionUsable(boolean failInitialization) throws Exception {
        RecordingChannel channel = new RecordingChannel();
        ConnectContext context = new ConnectContext(new MysqlProtocolAdapter(channel));
        context.setEnv(Env.getCurrentEnv());
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.changeDefaultCatalog(CATALOG);
        context.setDatabase(DATABASE);
        context.setThreadLocalInfo();
        catalog.resetToUninitialized(false);
        initializationUnavailable = failInitialization;
        FailingProvider.unavailable = true;
        channel.request = ByteBuffer.wrap(new byte[] {4, 't', 0, 0});
        MysqlConnectProcessor processor = new MysqlConnectProcessor(context);

        Assertions.assertDoesNotThrow(processor::processOnce);
        Assertions.assertEquals(MysqlStateType.ERR, context.getState().getStateType());
        Assertions.assertEquals(0xFF, Byte.toUnsignedInt(channel.response.get(0)));
        Assertions.assertTrue(StandardCharsets.UTF_8.decode(channel.response.duplicate()).toString().contains(FAILURE));
        Assertions.assertFalse(context.isKilled());

        channel.request = ByteBuffer.wrap(new byte[] {14});
        processor.processOnce();
        Assertions.assertEquals(0, channel.response.get(0));
        Assertions.assertFalse(context.isKilled());
    }

    private static class RecordingChannel extends DummyMysqlChannel {
        private ByteBuffer request;
        private ByteBuffer response;

        @Override
        public ByteBuffer fetchOnePacket() {
            return request;
        }

        @Override
        public void sendAndFlush(ByteBuffer packet) {
            response = packet.duplicate();
        }
    }
}
