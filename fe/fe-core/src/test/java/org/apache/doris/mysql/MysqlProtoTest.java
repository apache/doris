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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.mysql.authenticate.AuthenticatorManager;
import org.apache.doris.mysql.authenticate.ldap.LdapAuthenticator;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

import mockit.Delegate;
import mockit.Expectations;
import mockit.Mocked;
import mockit.Verifications;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.xnio.StreamConnection;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.nio.ByteBuffer;

public class MysqlProtoTest {
    private static final Logger LOG = org.slf4j.LoggerFactory.getLogger(MysqlProtoTest.class);
    private static final String PASSWORD_CLEAR_TEXT = "123456";

    @Mocked
    private MysqlChannel channel;
    @Mocked
    private MysqlPassword password;
    @Mocked
    private Env env;
    @Mocked
    private InternalCatalog catalog;
    @Mocked
    private Auth auth;
    @Mocked
    private AccessControllerManager accessManager;
    @Mocked
    private LdapManager ldapManager;
    @Mocked
    private MysqlClearTextPacket clearTextPacket;
    @Mocked
    private StreamConnection streamConnection;
    @Mocked
    private LdapAuthenticator ldapAuthenticator;
    @Mocked
    private AuthenticatorManager authenticatorManager;

    @Before
    public void setUp() throws DdlException, IOException {
        FeConstants.runningUnitTest = true;

        // mock auth
        new Expectations() {
            {
                accessManager.checkGlobalPriv((ConnectContext) any, (PrivPredicate) any);
                minTimes = 0;
                result = true;

                env.getInternalCatalog();
                minTimes = 0;
                result = catalog;

                env.getAuthenticatorManager();
                minTimes = 0;
                result = authenticatorManager;

                authenticatorManager.authenticate((ConnectContext) any, anyString, (MysqlChannel) any,
                        (MysqlSerializer) any, (MysqlAuthPacket) any, (MysqlHandshakePacket) any);
                minTimes = 0;
                result = true;

                catalog.getDbNullable(anyString);
                minTimes = 0;
                result = new Database();

                env.getAccessManager();
                minTimes = 0;
                result = accessManager;

                env.getAuth();
                minTimes = 0;
                result = auth;

                env.changeDb((ConnectContext) any, anyString);
                minTimes = 0;
            }
        };

        new Expectations(env) {
            {
                Env.getCurrentEnv();
                minTimes = 0;
                result = env;

                Env.getCurrentEnv();
                minTimes = 0;
                result = env;
            }
        };

    }

    private void mockChannel(String user, boolean sendOk) throws Exception {
        mockChannel(user, sendOk, MysqlCapability.DEFAULT_CAPABILITY.getFlags());
    }

    private void mockChannel(String user, boolean sendOk, int clientCapabilityFlags) throws Exception {
        mockChannel(user, sendOk, clientCapabilityFlags, "database");
    }

    private void mockChannel(String user, boolean sendOk, int clientCapabilityFlags, String database)
            throws Exception {
        // mock channel
        new Expectations() {
            {
                channel.sendAndFlush((ByteBuffer) any);
                minTimes = 0;
                result = new Delegate() {
                    void sendAndFlush(ByteBuffer packet) throws IOException {
                        if (!sendOk) {
                            throw new IOException();
                        }
                    }
                };
            }
        };

        // mock auth packet
        MysqlSerializer serializer = MysqlSerializer.newInstance();

        // capability
        serializer.writeInt4(clientCapabilityFlags);
        // max packet size
        serializer.writeInt4(1024000);
        // character set
        serializer.writeInt1(33);
        // reserved
        serializer.writeBytes(new byte[23]);
        // user name
        serializer.writeNulTerminateString(user);
        // plugin data
        serializer.writeInt1(20);
        byte[] buf = new byte[20];
        for (int i = 0; i < 20; ++i) {
            buf[i] = (byte) ('a' + i);
        }
        serializer.writeBytes(buf);
        // database
        serializer.writeNulTerminateString(database);

        ByteBuffer buffer = serializer.toByteBuffer();
        new Expectations() {
            {
                channel.fetchOnePacket();
                minTimes = 0;
                result = buffer;

                channel.getRemoteIp();
                minTimes = 0;
                result = "192.168.1.1";
            }
        };
    }

    private void mockMysqlClearTextPacket(String password) throws IOException {
        new Expectations() {
            {
                clearTextPacket.getPassword();
                minTimes = 0;
                result = password;

                clearTextPacket.readFrom((ByteBuffer) any);
                minTimes = 0;
                result = true;
            }
        };
    }

    private void mockPassword(boolean res) {
        // mock password
        new Expectations(password) {
            {
                MysqlPassword.checkScramble((byte[]) any, (byte[]) any, (byte[]) any);
                minTimes = 0;
                result = res;

                MysqlPassword.createRandomString(20);
                minTimes = 0;
                result = new byte[20];

                MysqlPassword.getSaltFromPassword((byte[]) any);
                minTimes = 0;
                result = new byte[20];
            }
        };
    }

    private void mockAccess() throws Exception {
    }

    private void mockLdap(boolean userExist) throws IOException {
        Config.authentication_type = "ldap";

        new Expectations() {
            {
                ldapAuthenticator.authenticate((AuthenticateRequest) any);
                minTimes = 0;
                result = true;

                ldapManager.checkUserPasswd(anyString, anyString);
                minTimes = 0;
                result = userExist;

                ldapManager.doesUserExist(anyString);
                minTimes = 0;
                result = userExist;
            }
        };
    }

    private void mockInitCatalog(@Mocked CatalogMgr catalogMgr, ConnectContext context, String initCatalog)
            throws Exception {
        new Expectations() {
            {
                auth.getInitCatalog(anyString);
                minTimes = 0;
                result = initCatalog;

                env.getCatalogMgr();
                minTimes = 0;
                result = catalogMgr;

                catalogMgr.getCatalog(anyString);
                minTimes = 0;
                result = catalog;

                env.changeCatalog(context, anyString);
                minTimes = 0;
            }
        };
    }

    @Test
    public void testNegotiate() throws Exception {
        mockChannel("user", true);
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        Assert.assertTrue(MysqlProto.negotiate(context));
    }

    @Test
    public void testNegotiateSetsClientMultiStatementsWhenTheClientAsksForIt() throws Exception {
        // The client echoes the advertised capabilities, which carry CLIENT_MULTI_STATEMENTS: what
        // Connector/J 8 and 9 with allowMultiQueries send, since they mask the flags they ask for
        // with the advertised ones.
        mockChannel("user", true);
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        Assert.assertTrue(MysqlProto.negotiate(context));
        Assert.assertTrue(context.getCapability().isClientMultiStatements());
        new Verifications() {
            {
                channel.setClientMultiStatements();
                times = 1;
            }
        };
    }

    @Test
    public void testNegotiateLeavesClientMultiStatementsWhenTheClientDoesNotAskForIt() throws Exception {
        int clientFlags = MysqlCapability.DEFAULT_CAPABILITY.getFlags()
                & ~MysqlCapability.Flag.CLIENT_MULTI_STATEMENTS.getFlagBit();
        mockChannel("user", true, clientFlags);
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        Assert.assertTrue(MysqlProto.negotiate(context));
        Assert.assertFalse(context.getCapability().isClientMultiStatements());
        new Verifications() {
            {
                channel.setClientMultiStatements();
                times = 0;
            }
        };
    }

    @Test
    public void testNegotiateUsesClientServerCapabilityIntersection() throws Exception {
        int clientFlags = MysqlCapability.DEFAULT_CAPABILITY.getFlags()
                & ~MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
        mockChannel("user", true, clientFlags);
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        new Expectations() {
            {
                channel.getSerializer();
                minTimes = 0;
                result = serializer;
            }
        };
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        Assert.assertTrue(MysqlProto.negotiate(context));
        Assert.assertEquals(clientFlags, context.getCapability().getFlags());
        Assert.assertEquals(clientFlags, serializer.getCapability().getFlags());
        new Verifications() {
            {
                channel.setClientDeprecatedEOF();
                times = 0;
            }
        };
        serializer.reset();
        new MysqlOkPacket(context.getState()).writeTo(serializer);
        Assert.assertEquals(7, serializer.toByteBuffer().remaining());
    }

    @Test
    public void testNegotiateInitCatalog(@Mocked CatalogMgr catalogMgr) throws Exception {
        mockChannel("user", true);
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        String initCatalog = "external_catalog";
        mockInitCatalog(catalogMgr, context, initCatalog);
        Assert.assertTrue(MysqlProto.negotiate(context));

        new Verifications() {
            {
                env.changeCatalog(context, initCatalog);
                times = 1;
            }
        };
    }

    @Test
    public void testBootstrapHandshakeWithoutDatabase(@Mocked CatalogMgr catalogMgr) throws Exception {
        assertBootstrapHandshake(catalogMgr, "");
    }

    @Test
    public void testBootstrapHandshakeWithDatabase(@Mocked CatalogMgr catalogMgr) throws Exception {
        assertBootstrapHandshake(catalogMgr, "database");
    }

    private void assertBootstrapHandshake(CatalogMgr catalogMgr, String database) throws Exception {
        mockChannel("root", true, MysqlCapability.DEFAULT_CAPABILITY.getFlags(), database);
        mockPassword(true);
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        mockInitCatalog(catalogMgr, context, "external_catalog");

        // Supply the session state normally set by the mocked authenticator on success.
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setPasswordResetRequired(true);

        Assert.assertEquals(database.isEmpty(), MysqlProto.negotiate(context));
        if (!database.isEmpty()) {
            Assert.assertEquals(ErrorCode.ERR_MUST_CHANGE_PASSWORD, context.getState().getErrorCode());
        }
        Assert.assertTrue(context.isPasswordResetRequired());
        new Verifications() {
            {
                auth.getInitCatalog(anyString);
                times = 0;
                env.changeCatalog((ConnectContext) any, anyString);
                times = 0;
                env.changeDb((ConnectContext) any, anyString);
                times = 0;
            }
        };
    }

    @Test
    public void testNegotiateSendFail() throws Exception {
        mockChannel("user", false);
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        MysqlProto.negotiate(context);
        Assert.assertFalse(MysqlProto.negotiate(context));
    }

    @Test
    public void testNegotiateNoUser() throws Exception {
        mockChannel("", true);
        mockPassword(true);
        mockAccess();
        ConnectContext context = new ConnectContext(streamConnection);
        Assert.assertFalse(MysqlProto.negotiate(context));
    }

    @Test
    public void testNegotiateClientClosedConnectionDuringHandshake() throws Exception {
        new Expectations() {
            {
                channel.sendAndFlush((ByteBuffer) any);
                minTimes = 0;

                channel.fetchOnePacket();
                minTimes = 0;
                result = null;
            }
        };

        ConnectContext context = new ConnectContext(streamConnection);
        Assert.assertFalse(MysqlProto.negotiate(context));
        Assert.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, context.getState().getErrorCode());
        Assert.assertEquals("Client closed connection during handshake", context.getState().getErrorMessage());
    }

    @Test
    public void testNegotiateRejectsSslRequestWhenServerSslDisabled() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt4(MysqlCapability.SSL_CAPABILITY.getFlags());

        new Expectations() {
            {
                channel.sendAndFlush((ByteBuffer) any);
                minTimes = 0;

                channel.fetchOnePacket();
                minTimes = 0;
                result = serializer.toByteBuffer();
            }
        };

        ConnectContext context = new ConnectContext(streamConnection);
        Assert.assertFalse(MysqlProto.negotiate(context));
        Assert.assertEquals(ErrorCode.ERR_UNKNOWN_ERROR, context.getState().getErrorCode());
        Assert.assertEquals("Client requested TLS/SSL, but Doris FE MySQL SSL is disabled",
                context.getState().getErrorMessage());
    }

    @Test
    public void testNegotiateSendsAuthenticatorErrorWhenResponseNotSent() throws Exception {
        mockChannel("user", true);
        mockPassword(true);
        mockAccess();

        new Expectations() {
            {
                authenticatorManager.authenticate((ConnectContext) any, anyString, (MysqlChannel) any,
                        (MysqlSerializer) any, (MysqlAuthPacket) any, (MysqlHandshakePacket) any);
                minTimes = 0;
                result = new Delegate() {
                    boolean authenticate(ConnectContext context, String qualifiedUser, MysqlChannel mysqlChannel,
                            MysqlSerializer mysqlSerializer, MysqlAuthPacket mysqlAuthPacket,
                            MysqlHandshakePacket mysqlHandshakePacket) {
                        context.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "Authentication failed.");
                        return false;
                    }
                };

                channel.isSend();
                minTimes = 0;
                result = false;
            }
        };

        ConnectContext context = new ConnectContext(streamConnection);
        Assert.assertFalse(MysqlProto.negotiate(context));
        Assert.assertEquals(ErrorCode.ERR_ACCESS_DENIED_ERROR, context.getState().getErrorCode());

        new Verifications() {
            {
                channel.sendAndFlush((ByteBuffer) any);
                times = 2;
            }
        };
    }

    @Test
    public void testNegotiateDoesNotResendAuthenticatorErrorWhenResponseAlreadySent() throws Exception {
        mockChannel("user", true);
        mockPassword(true);
        mockAccess();

        new Expectations() {
            {
                authenticatorManager.authenticate((ConnectContext) any, anyString, (MysqlChannel) any,
                        (MysqlSerializer) any, (MysqlAuthPacket) any, (MysqlHandshakePacket) any);
                minTimes = 0;
                result = new Delegate() {
                    boolean authenticate(ConnectContext context, String qualifiedUser, MysqlChannel mysqlChannel,
                            MysqlSerializer mysqlSerializer, MysqlAuthPacket mysqlAuthPacket,
                            MysqlHandshakePacket mysqlHandshakePacket) {
                        context.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, "Authentication failed.");
                        return false;
                    }
                };

                channel.isSend();
                minTimes = 0;
                result = true;
            }
        };

        ConnectContext context = new ConnectContext(streamConnection);
        Assert.assertFalse(MysqlProto.negotiate(context));

        new Verifications() {
            {
                channel.sendAndFlush((ByteBuffer) any);
                times = 1;
            }
        };
    }

    @Test
    public void testNegotiateLdap() throws Exception {
        mockChannel("user", true);
        mockPassword(true);
        mockAccess();
        mockMysqlClearTextPacket(PASSWORD_CLEAR_TEXT);
        mockLdap(true);
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        Assert.assertTrue(MysqlProto.negotiate(context));
        Config.authentication_type = "default";
    }

    @Test
    public void testNegotiateLdapRoot() throws Exception {
        mockChannel("root", true);
        mockPassword(true);
        mockAccess();
        mockLdap(false);
        mockMysqlClearTextPacket("654321");
        ConnectContext context = new ConnectContext(streamConnection);
        context.setEnv(env);
        context.setThreadLocalInfo();
        Assert.assertTrue(MysqlProto.negotiate(context));
        Config.authentication_type = "default";
    }

    @Test
    public void testRead() throws UnsupportedEncodingException {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(200);
        serializer.writeInt2(65535);
        serializer.writeInt3(65537);
        serializer.writeInt4(123456789);
        serializer.writeInt6(1234567896);
        serializer.writeInt8(1234567898);
        serializer.writeVInt(1111123452);
        // string
        serializer.writeBytes("hello".getBytes("utf-8"));
        serializer.writeLenEncodedString("world");
        serializer.writeNulTerminateString("i have dream");
        serializer.writeEofString("you have dream too");

        ByteBuffer buffer = serializer.toByteBuffer();
        Assert.assertEquals(200, MysqlProto.readInt1(buffer));
        Assert.assertEquals(65535, MysqlProto.readInt2(buffer));
        Assert.assertEquals(65537, MysqlProto.readInt3(buffer));
        Assert.assertEquals(123456789, MysqlProto.readInt4(buffer));
        Assert.assertEquals(1234567896, MysqlProto.readInt6(buffer));
        Assert.assertEquals(1234567898, MysqlProto.readInt8(buffer));
        Assert.assertEquals(1111123452, MysqlProto.readVInt(buffer));

        Assert.assertEquals("hello", new String(MysqlProto.readFixedString(buffer, 5)));
        Assert.assertEquals("world", new String(MysqlProto.readLenEncodedString(buffer)));
        Assert.assertEquals("i have dream", new String(MysqlProto.readNulTerminateString(buffer)));
        Assert.assertEquals("you have dream too", new String(MysqlProto.readEofString(buffer)));
    }
}
