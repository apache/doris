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
import org.apache.doris.common.Config;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlAuthPacket;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.mysql.authenticate.DefaultAuthenticator;
import org.apache.doris.mysql.authenticate.password.MysqlPassword;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.xnio.StreamConnection;

import java.net.InetSocketAddress;

/**
 * Who a client is that connects through a proxy on the machine of the frontend. BootstrapAuthenticationTest covers the
 * rules for the first logins and for a lost password in the kernel.
 */
class MysqlProxiedLoginTest {
    private final Auth auth = new Auth();
    private MockedStatic<Env> envStatic;
    private MockedStatic<MetricRepo> metrics;
    private boolean previousRecovery;

    @BeforeEach
    void setUp() {
        previousRecovery = Config.skip_localhost_auth_check;
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
        envStatic = Mockito.mockStatic(Env.class);
        envStatic.when(Env::getCurrentEnv).thenReturn(env);
        metrics = Mockito.mockStatic(MetricRepo.class);
    }

    @AfterEach
    void tearDown() {
        envStatic.close();
        metrics.close();
        Config.skip_localhost_auth_check = previousRecovery;
    }

    @Test
    void testDefaultAuthenticatorPreservesProxyIdentityDuringLocalRecovery() throws Exception {
        auth.setPassword(UserIdentity.ROOT, MysqlPassword.makeScrambledPassword("root-password"));
        Config.skip_localhost_auth_check = true;

        StreamConnection connection = Mockito.mock(StreamConnection.class);
        Mockito.when(connection.getPeerAddress()).thenReturn(new InetSocketAddress("127.0.0.1", 23456));
        MysqlChannel channel = new MysqlChannel(connection, new ConnectContext());
        ConnectContext login = new ConnectContext(new MysqlProtocolAdapter(channel));
        MysqlAuthPacket packet = Mockito.mock(MysqlAuthPacket.class);
        Mockito.when(packet.getAuthResponse()).thenReturn(new byte[0]);
        Mockito.when(packet.getCapability()).thenReturn(new MysqlCapability(0));
        MysqlCredentialExchange exchange = new MysqlCredentialExchange(login, packet, new MysqlHandshakePacket(1));

        DefaultAuthenticator authenticator = new DefaultAuthenticator();
        AuthenticateRequest directRequest = authenticator.getPasswordResolver()
                .resolveAuthenticateRequest(Auth.ROOT_USER, exchange).orElseThrow();
        Assertions.assertTrue(authenticator.authenticate(directRequest).isSuccess());

        channel.markProxiedConnection();
        AuthenticateRequest proxiedRequest = authenticator.getPasswordResolver()
                .resolveAuthenticateRequest(Auth.ROOT_USER, exchange).orElseThrow();
        Assertions.assertFalse(authenticator.authenticate(proxiedRequest).isSuccess());
    }
}
