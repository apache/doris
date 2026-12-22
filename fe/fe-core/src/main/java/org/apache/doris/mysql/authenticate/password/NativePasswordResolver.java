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

package org.apache.doris.mysql.authenticate.password;

import org.apache.doris.authentication.CredentialType;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.mysql.CachingSha2PasswordExchange;
import org.apache.doris.mysql.MysqlAuthPacket;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlHandshakePacket;
import org.apache.doris.mysql.MysqlPassword;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.authenticate.AuthenticateRequest;
import org.apache.doris.qe.ConnectContext;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;

public class NativePasswordResolver implements PasswordResolver {
    private static final Logger LOG = LogManager.getLogger(NativePasswordResolver.class);
    public static final String MYSQL_RANDOM_STRING_PROPERTY = "mysql.random_string";
    public static final String PROXIED_CONNECTION_PROPERTY = "proxyProtocol";

    @Override
    public Optional<Password> resolvePassword(ConnectContext context, MysqlChannel channel, MysqlSerializer serializer,
            MysqlAuthPacket authPacket,
            MysqlHandshakePacket handshakePacket) throws IOException {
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
    public Optional<AuthenticateRequest> resolveAuthenticateRequest(String userName, ConnectContext context,
            MysqlChannel channel, MysqlSerializer serializer, MysqlAuthPacket authPacket,
            MysqlHandshakePacket handshakePacket) throws IOException {
        Optional<Password> password = resolvePassword(context, channel, serializer, authPacket, handshakePacket);
        if (!password.isPresent()) {
            return Optional.empty();
        }
        NativePassword nativePassword = (NativePassword) password.get();
        return Optional.of(AuthenticateRequest.builder()
                .userName(userName)
                .password(nativePassword)
                .remoteHost(channel.getRemoteIp())
                .clientType("mysql")
                .credentialType(CredentialType.MYSQL_NATIVE_PASSWORD)
                .credential(nativePassword.getRemotePasswd())
                .property(MYSQL_RANDOM_STRING_PROPERTY, nativePassword.getRandomString())
                .property(PROXIED_CONNECTION_PROPERTY, channel.isProxiedConnection())
                .build());
    }

}
