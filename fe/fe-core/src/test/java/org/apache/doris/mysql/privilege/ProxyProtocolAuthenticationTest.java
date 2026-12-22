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

package org.apache.doris.mysql.privilege;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.mysql.MysqlAuthPacket;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlPassword;
import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.mysql.authenticate.DefaultAuthenticator;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.xnio.StreamConnection;

import java.net.InetSocketAddress;

class ProxyProtocolAuthenticationTest {
    @ParameterizedTest
    @ValueSource(strings = {Auth.ROOT_USER, Auth.ADMIN_USER})
    void testDefaultAuthenticatorPreservesProxyIdentityDuringLocalRecovery(String userName) throws Exception {
        boolean previousRecovery = Config.skip_localhost_auth_check;
        Config.skip_localhost_auth_check = true;
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Auth auth = new Auth();
            Mockito.when(env.getAuth()).thenReturn(auth);
            UserIdentity identity = UserIdentity.createAnalyzedUserIdentWithIp(userName, "%");
            auth.getUserManager().setPassword(identity, MysqlPassword.makeScrambledPassword("test-password"), true);

            StreamConnection connection = Mockito.mock(StreamConnection.class);
            Mockito.when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 23456));
            ConnectContext context = new ConnectContext();
            MysqlChannel channel = new MysqlChannel(connection, context);
            MysqlHandshakePacket handshake = new MysqlHandshakePacket(1);
            MysqlAuthPacket packet = Mockito.mock(MysqlAuthPacket.class);
            Mockito.when(packet.getAuthResponse()).thenReturn(new byte[0]);
            Mockito.when(packet.getCapability()).thenReturn(new MysqlCapability(0));

            DefaultAuthenticator authenticator = new DefaultAuthenticator();
            AuthenticateRequest directRequest = authenticator.getPasswordResolver()
                    .resolveAuthenticateRequest(userName, context, channel, channel.getSerializer(), packet, handshake)
                    .orElseThrow(AssertionError::new);
            Assertions.assertTrue(authenticator.authenticate(directRequest).isSuccess());

            channel.markProxiedConnection();
            AuthenticateRequest proxiedRequest = authenticator.getPasswordResolver()
                    .resolveAuthenticateRequest(userName, context, channel, channel.getSerializer(), packet, handshake)
                    .orElseThrow(AssertionError::new);
            Assertions.assertFalse(authenticator.authenticate(proxiedRequest).isSuccess());
        } finally {
            Config.skip_localhost_auth_check = previousRecovery;
        }
    }
}
