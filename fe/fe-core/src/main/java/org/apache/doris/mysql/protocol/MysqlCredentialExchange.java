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

import org.apache.doris.authentication.CredentialType;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.mysql.CachingSha2PasswordExchange;
import org.apache.doris.mysql.MysqlAuthPacket;
import org.apache.doris.mysql.MysqlAuthSwitchPacket;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlClearTextPacket;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.mysql.authenticate.CredentialExchange;
import org.apache.doris.mysql.authenticate.password.ClearPassword;
import org.apache.doris.mysql.authenticate.password.MysqlPassword;
import org.apache.doris.mysql.authenticate.password.NativePassword;
import org.apache.doris.mysql.authenticate.password.NativePasswordResolver;
import org.apache.doris.qe.ConnectContext;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.util.Optional;

/**
 * Gets the credentials of a MySQL client. Some come with the packet that it logs in with, see {@link MysqlAuthPacket}.
 * For others it is told to use another authentication plugin.
 */
public class MysqlCredentialExchange implements CredentialExchange {
    private static final Logger LOG = LogManager.getLogger(MysqlCredentialExchange.class);

    private final MysqlAuthPacketCredentialExtractor credentialExtractor = new MysqlAuthPacketCredentialExtractor();
    private final ConnectContext context;
    private final MysqlChannel channel;
    private final MysqlSerializer serializer;
    private final MysqlAuthPacket authPacket;
    private final MysqlHandshakePacket handshakePacket;

    public MysqlCredentialExchange(ConnectContext context, MysqlAuthPacket authPacket,
            MysqlHandshakePacket handshakePacket) {
        this.context = context;
        this.channel = MysqlProtocolAdapter.of(context).getChannel();
        this.serializer = channel.getSerializer();
        this.authPacket = authPacket;
        this.handshakePacket = handshakePacket;
    }

    @Override
    public String remoteIp() {
        return channel.getRemoteIp();
    }

    @Override
    public boolean isSecure() {
        return channel.isSslMode();
    }

    @Override
    public boolean isProxied() {
        return channel.isProxiedConnection();
    }

    @Override
    public X509Certificate clientCertificate() {
        return channel.getClientCertificate();
    }

    @Override
    public Optional<AuthenticateRequest> nativePassword(String userName) throws IOException {
        return resolveNativePassword().map(nativePassword -> AuthenticateRequest.builder()
                .userName(userName)
                .password(nativePassword)
                .remoteHost(channel.getRemoteIp())
                .clientType("mysql")
                .credentialType(CredentialType.MYSQL_NATIVE_PASSWORD)
                .credential(nativePassword.getRemotePasswd())
                .property(NativePasswordResolver.MYSQL_RANDOM_STRING_PROPERTY, nativePassword.getRandomString())
                .property("proxyProtocol", channel.isProxiedConnection())
                .build());
    }

    private Optional<NativePassword> resolveNativePassword() throws IOException {
        byte[] authResponse = authPacket.getAuthResponse();
        // Starting with MySQL 8.0.4, MySQL changed the default authentication plugin for MySQL client
        // from mysql_native_password to caching_sha2_password.
        // ref: https://mysqlserverteam.com/mysql-8-0-4-new-default-authentication-plugin-caching_sha2_password/
        // So, User use mysql client or ODBC Driver after 8.0.4 have problem to connect to Doris
        // with password.
        // So Doris support the Protocol::AuthSwitchRequest to tell client to keep the default password plugin
        // which Doris is using now.
        // Note: Check the authPacket whether support plugin auth firstly,
        // before we check AuthPlugin between doris and client to compatible with older version: like mysql 5.1
        // NOTE: when we behind proxy, we need random string sent by proxy.
        byte[] randomString = handshakePacket.getAuthPluginData();
        if (Config.proxy_auth_enable && authPacket.getRandomString() != null) {
            randomString = authPacket.getRandomString();
        }
        if (authPacket.getCapability().isPluginAuth()
                && !handshakePacket.checkAuthPluginSameAsDoris(authPacket.getPluginName())) {
            if (CachingSha2PasswordExchange.serves(authPacket.getPluginName(), authPacket.getConnectAttributes())) {
                // Complete caching_sha2_password full authentication for this client, then check
                // the plaintext the native way so stored hashes, the proxy nonce and every check
                // below stay as they are.
                String plainPassword;
                try {
                    plainPassword = CachingSha2PasswordExchange.exchange(channel, serializer,
                            handshakePacket.getAuthPluginData(), channel.isSslMode());
                } catch (CachingSha2PasswordExchange.Rejected e) {
                    LOG.warn("caching_sha2_password exchange rejected for client {}: {}", channel.getRemoteIp(),
                            e.getMessage());
                    context.getState().setError(ErrorCode.ERR_NOT_SUPPORTED_AUTH_MODE,
                            ErrorCode.ERR_NOT_SUPPORTED_AUTH_MODE.formatErrorMsg());
                    MysqlProto.sendResponsePacket(context);
                    return Optional.empty();
                }
                if (plainPassword == null) {
                    // the client went away, as with the native switch below
                    return Optional.empty();
                }
                return Optional.of(new NativePassword(nativeScramble(plainPassword, randomString), randomString));
            }
            // 1. clear the serializer
            serializer.reset();
            // 2. build the auth switch request and send to the client
            handshakePacket.buildAuthSwitchRequest(serializer);
            channel.sendAndFlush(serializer.toByteBuffer());
            // Server receive auth switch response packet from client.
            ByteBuffer authSwitchResponse = channel.fetchOnePacket();
            if (authSwitchResponse == null) {
                // receive response failed.
                return Optional.empty();
            }
            // 3. the client use default password plugin of Doris to dispose
            // password
            authResponse = MysqlProto.readEofString(authSwitchResponse);
        }

        return Optional.of(new NativePassword(authResponse, randomString));
    }

    // What a mysql_native_password client would have sent for this password: an empty auth
    // response for an empty password, the SHA-1 scramble over the nonce otherwise.
    public static byte[] nativeScramble(String plainPassword, byte[] nonce) {
        return plainPassword.isEmpty() ? new byte[0] : MysqlPassword.scramble(nonce, plainPassword);
    }

    @Override
    public Optional<AuthenticateRequest> clearPassword(String userName) throws IOException {
        // server send authentication switch packet to request password clear text.
        // https://dev.mysql.com/doc/internals/en/authentication-method-change.html
        serializer.reset();
        MysqlAuthSwitchPacket mysqlAuthSwitchPacket = new MysqlAuthSwitchPacket();
        mysqlAuthSwitchPacket.writeTo(serializer);
        channel.sendAndFlush(serializer.toByteBuffer());

        // Server receive password clear text.
        ByteBuffer authSwitchResponse = channel.fetchOnePacket();
        if (authSwitchResponse == null) {
            return Optional.empty();
        }
        MysqlClearTextPacket clearTextPacket = new MysqlClearTextPacket();
        if (!clearTextPacket.readFrom(authSwitchResponse)) {
            ErrorReport.report(ErrorCode.ERR_NOT_SUPPORTED_AUTH_MODE);
            MysqlProto.sendResponsePacket(context);
            return Optional.empty();
        }
        ClearPassword clearPassword = new ClearPassword(clearTextPacket.getPassword());
        return Optional.of(AuthenticateRequest.builder()
                .userName(userName)
                .password(clearPassword)
                .remoteHost(channel.getRemoteIp())
                .clientType("mysql")
                .credentialType(CredentialType.CLEAR_TEXT_PASSWORD)
                .credential(clearPassword.getPassword().getBytes(StandardCharsets.UTF_8))
                .build());
    }

    @Override
    public Optional<AuthenticateRequest> volunteeredToken(String userName) {
        return credentialExtractor.extractAuthenticateRequest(userName, channel, authPacket);
    }

    @Override
    public boolean offersToken() {
        return MysqlAuthPacketCredentialExtractor.OIDC_CLIENT_PLUGIN_NAME.equals(authPacket.getPluginName());
    }

    @Override
    public void sendOutcome() throws IOException {
        MysqlProto.sendResponsePacket(context);
    }
}
