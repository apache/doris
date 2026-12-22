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

package org.apache.doris.mysql;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.mysql.authenticate.DefaultAuthenticator;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.QueryState;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.xnio.StreamConnection;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

class ProxyProtocolTrustedNetworksTest {
    private static final String FORWARDED_IP = "192.0.2.1";
    private static final String HEADER = "PROXY TCP4 " + FORWARDED_IP + " 192.0.2.2 12345 9030\r\n";

    private final ConnectContext context = Mockito.mock(ConnectContext.class);
    private final StreamConnection connection = Mockito.mock(StreamConnection.class);
    private final ConnectScheduler scheduler = Mockito.mock(ConnectScheduler.class);
    private final QueryState state = new QueryState();
    private boolean previousEnabled;
    private String previousNetworks;

    @BeforeEach
    void setUp() {
        previousEnabled = Config.enable_proxy_protocol;
        previousNetworks = Config.proxy_protocol_networks;
        Config.enable_proxy_protocol = true;
        Config.proxy_protocol_networks = "";
        Mockito.when(context.getState()).thenReturn(state);
    }

    @AfterEach
    void tearDown() {
        Config.enable_proxy_protocol = previousEnabled;
        Config.proxy_protocol_networks = previousNetworks;
    }

    @Test
    void rejectsHeaderFromPeerOutsideAllowlist() throws Exception {
        Config.proxy_protocol_networks = "198.51.100.0/24";
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            TestChannel channel = handleConnection("203.0.113.5", HEADER);
            Assertions.assertEquals("203.0.113.5", channel.getRemoteIp());
            Assertions.assertFalse(channel.isProxiedConnection());
            Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR, state.getErrorCode());
            mysql.verify(() -> MysqlProto.sendResponsePacket(context));
            mysql.verify(() -> MysqlProto.negotiate(context), Mockito.never());
        }
    }

    @Test
    void emptyAllowlistAcceptsHeadersAndMarksConnectionsAsProxied() throws Exception {
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            TestChannel forwarded = handleConnection("198.51.100.7", HEADER);
            Assertions.assertEquals(FORWARDED_IP, forwarded.getRemoteIp());
            Assertions.assertTrue(forwarded.isProxiedConnection());

            TestChannel unknown = handleConnection("127.0.0.1", "PROXY UNKNOWN\r\n");
            Assertions.assertEquals("127.0.0.1", unknown.getRemoteIp());
            Assertions.assertTrue(unknown.isProxiedConnection());
            mysql.verify(() -> MysqlProto.negotiate(context), Mockito.times(2));
        }
    }

    @Test
    void acceptsForwardedAddressFromTrustedPeer() throws Exception {
        Config.proxy_protocol_networks = "2001:db8::/32; 198.51.100.0/24";
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            TestChannel channel = handleConnection("198.51.100.7", HEADER);
            Assertions.assertEquals(FORWARDED_IP, channel.getRemoteIp());
            Assertions.assertTrue(channel.isProxiedConnection());
            mysql.verify(() -> MysqlProto.negotiate(context));
        }
    }

    @Test
    void acceptsUnscopedIpv6Network() throws Exception {
        Config.proxy_protocol_networks = "2001:db8::/32";
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            Assertions.assertTrue(handleConnection("2001:db8::7", HEADER).isProxiedConnection());
            Assertions.assertFalse(handleConnection("2001:db9::7", HEADER).isProxiedConnection());
            Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR, state.getErrorCode());
            mysql.verify(() -> MysqlProto.negotiate(context));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fe80::1%1", "fe80::1%1/64"})
    void rejectsScopedIpv6AllowlistEntries(String network) {
        Config.proxy_protocol_networks = network;
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new AcceptListener(scheduler));
        Assertions.assertTrue(error.getMessage().contains("proxy_protocol_networks"));
        Assertions.assertTrue(error.getCause().getMessage().contains("zone identifier"));
    }

    @Test
    void mappedIpv6SubnetMatchesOnlyItsIpv4Range() throws Exception {
        Config.proxy_protocol_networks = "::ffff:198.51.100.0/120";
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            TestChannel trusted = handleConnection("198.51.100.7", HEADER);
            Assertions.assertEquals(FORWARDED_IP, trusted.getRemoteIp());
            Assertions.assertTrue(trusted.isProxiedConnection());

            TestChannel untrusted = handleConnection("203.0.113.5", HEADER);
            Assertions.assertEquals("203.0.113.5", untrusted.getRemoteIp());
            Assertions.assertFalse(untrusted.isProxiedConnection());
            Assertions.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR, state.getErrorCode());
            mysql.verify(() -> MysqlProto.negotiate(context));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"::ffff:198.51.100.7", "::ffff:c633:6407/128"})
    void mappedIpv6HostMatchesItsIpv4Address(String network) throws Exception {
        Config.proxy_protocol_networks = network;
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            Assertions.assertTrue(handleConnection("198.51.100.7", HEADER).isProxiedConnection());
            Assertions.assertFalse(handleConnection("198.51.100.8", HEADER).isProxiedConnection());
            mysql.verify(() -> MysqlProto.negotiate(context));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"::ffff:198.51.100.0/95", "::ffff:198.51.100.0/129"})
    void rejectsMappedIpv6PrefixOutsideSupportedRange(String network) {
        Config.proxy_protocol_networks = network;
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new AcceptListener(scheduler));
        Assertions.assertTrue(error.getMessage().contains("proxy_protocol_networks"));
        Assertions.assertTrue(error.getCause().getMessage().contains("96 and 128"));
    }

    @Test
    void distinguishesHeaderlessProxyFromDirectConnection() throws Exception {
        Config.proxy_protocol_networks = "127.0.0.1";
        try (MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            Assertions.assertTrue(handleConnection("127.0.0.1", "").isProxiedConnection());
            Assertions.assertFalse(handleConnection("203.0.113.5", "").isProxiedConnection());
            mysql.verify(() -> MysqlProto.negotiate(context), Mockito.times(2));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {Auth.ROOT_USER, Auth.ADMIN_USER})
    void defaultAuthenticatorOnlyAllowsLocalRecoveryForDirectConnections(String userName) throws Exception {
        boolean previousRecovery = Config.skip_localhost_auth_check;
        Config.skip_localhost_auth_check = true;
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<MetricRepo> metrics = Mockito.mockStatic(MetricRepo.class);
                MockedStatic<MysqlProto> mysql = Mockito.mockStatic(MysqlProto.class)) {
            Env env = Mockito.mock(Env.class);
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
            Auth auth = new Auth();
            Mockito.when(env.getAuth()).thenReturn(auth);
            UserIdentity user = Auth.ROOT_USER.equals(userName) ? UserIdentity.ROOT : UserIdentity.ADMIN;
            auth.setPassword(user, MysqlPassword.makeScrambledPassword("test-password"));

            MysqlHandshakePacket handshake = new MysqlHandshakePacket(1);
            MysqlAuthPacket packet = Mockito.mock(MysqlAuthPacket.class);
            Mockito.when(packet.getAuthResponse()).thenReturn(new byte[0]);
            Mockito.when(packet.getCapability()).thenReturn(new MysqlCapability(0));
            DefaultAuthenticator authenticator = new DefaultAuthenticator();

            MysqlChannel direct = handleConnection("127.0.0.1", "");
            AuthenticateRequest directRequest = authenticator.getPasswordResolver().resolveAuthenticateRequest(
                    userName, context, direct, direct.getSerializer(), packet, handshake).orElseThrow(AssertionError::new);
            Assertions.assertTrue(authenticator.authenticate(directRequest).isSuccess());

            MysqlChannel proxied = handleConnection("127.0.0.1", "PROXY UNKNOWN\r\n");
            AuthenticateRequest proxiedRequest = authenticator.getPasswordResolver().resolveAuthenticateRequest(
                    userName, context, proxied, proxied.getSerializer(), packet, handshake).orElseThrow(AssertionError::new);
            Assertions.assertFalse(authenticator.authenticate(proxiedRequest).isSuccess());
        } finally {
            Config.skip_localhost_auth_check = previousRecovery;
        }
    }

    @Test
    void validatesNetworksOnlyWhenProxyProtocolIsEnabled() {
        Config.proxy_protocol_networks = "localhost/32";
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new AcceptListener(scheduler));
        Assertions.assertTrue(error.getMessage().contains("proxy_protocol_networks"));
        Config.enable_proxy_protocol = false;
        Assertions.assertDoesNotThrow(() -> new AcceptListener(scheduler));
    }

    private TestChannel handleConnection(String peerIp, String header) {
        TestChannel channel = new TestChannel(peerIp, header);
        Mockito.when(context.getMysqlChannel()).thenReturn(channel);
        Mockito.when(connection.getPeerAddress()).thenReturn(new InetSocketAddress(peerIp, 23456));
        new AcceptListener(scheduler).handleConnection(context, connection);
        return channel;
    }

    private static class TestChannel extends DummyMysqlChannel {
        private final ByteBuffer input;

        TestChannel(String peerIp, String header) {
            remoteIp = peerIp;
            remoteHostPortString = peerIp + ":23456";
            input = ByteBuffer.wrap(header.getBytes(StandardCharsets.US_ASCII));
        }

        @Override
        public String getRemoteIp() {
            return remoteIp;
        }

        @Override
        public String getRemoteHostPortString() {
            return remoteHostPortString;
        }

        @Override
        public int testReadWithTimeout(ByteBuffer buffer, long timeoutMs) {
            return read(buffer);
        }

        @Override
        public int read(ByteBuffer buffer) {
            int length = Math.min(buffer.remaining(), input.remaining());
            for (int i = 0; i < length; i++) {
                buffer.put(input.get());
            }
            return length;
        }
    }
}
