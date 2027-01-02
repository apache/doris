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

package org.apache.doris.cdcclient.source.reader.mysql;

import java.io.IOException;
import java.util.Arrays;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.github.shyiko.mysql.binlog.io.ByteArrayOutputStream;
import com.github.shyiko.mysql.binlog.network.AuthenticationException;
import com.github.shyiko.mysql.binlog.network.protocol.ErrorPacket;
import com.github.shyiko.mysql.binlog.network.protocol.GreetingPacket;
import com.github.shyiko.mysql.binlog.network.protocol.PacketChannel;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateNativePasswordCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateSHA2Command;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateSHA2RSAPasswordCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateSecurityPasswordCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.ByteArrayCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.Command;

/**
 * Logs the binlog connection in to the server. {@code BinaryLogClient.connect()} calls it.
 *
 * <p>Copied from {@code com.github.shyiko.mysql.binlog.network.Authenticator} in
 * com.zendesk:mysql-binlog-connector-java:0.27.2, which supports only {@code mysql_native_password}
 * and {@code caching_sha2_password}.
 *
 * <p>Modified: {@link #switchAuthentication} also accepts {@code mysql_clear_password}, which some
 * PAM and LDAP server plugins ask for, through {@link #sendClearPassword}. The rest is unchanged.
 */
public class BinlogAuthenticator {
    private enum AuthMethod {
        NATIVE,
        CACHING_SHA2
    }

    static final String SHA2_PASSWORD = "caching_sha2_password";
    static final String MYSQL_NATIVE = "mysql_native_password";
    static final String MYSQL_CLEAR = "mysql_clear_password";

    private final GreetingPacket greetingPacket;
    private String scramble;
    private final PacketChannel channel;
    private final String schema;
    private final String username;
    private final String password;

    private final Logger logger = Logger.getLogger(getClass().getName());

    private AuthMethod authMethod = AuthMethod.NATIVE;

    public BinlogAuthenticator(
            GreetingPacket greetingPacket,
            PacketChannel channel,
            String schema,
            String username,
            String password) {
        this.greetingPacket = greetingPacket;
        this.scramble = greetingPacket.getScramble();
        this.channel = channel;
        this.schema = schema;
        this.username = username;
        this.password = password;
    }

    public void authenticate() throws IOException {
        logger.log(Level.FINE, "Begin auth for " + username);
        int collation = greetingPacket.getServerCollation();

        Command authenticateCommand;
        if (SHA2_PASSWORD.equals(greetingPacket.getPluginProvidedData())) {
            authMethod = AuthMethod.CACHING_SHA2;
            authenticateCommand =
                    new AuthenticateSHA2Command(schema, username, password, scramble, collation);
        } else {
            authMethod = AuthMethod.NATIVE;
            authenticateCommand =
                    new AuthenticateSecurityPasswordCommand(
                            schema, username, password, scramble, collation);
        }

        channel.write(authenticateCommand);
        readResult();
        logger.log(Level.FINE, "Auth complete " + username);
    }

    private void readResult() throws IOException {
        byte[] authenticationResult = channel.read();
        switch (authenticationResult[0]) {
            case (byte) 0x00:
                // success
                return;
            case (byte) 0xFF:
                // error
                byte[] bytes =
                        Arrays.copyOfRange(authenticationResult, 1, authenticationResult.length);
                ErrorPacket errorPacket = new ErrorPacket(bytes);
                throw new AuthenticationException(
                        errorPacket.getErrorMessage(),
                        errorPacket.getErrorCode(),
                        errorPacket.getSqlState());
            case (byte) 0xFE:
                switchAuthentication(authenticationResult);
                return;
            default:
                if (authMethod == AuthMethod.NATIVE) {
                    throw new AuthenticationException(
                            "Unexpected authentication result (" + authenticationResult[0] + ")");
                } else {
                    processCachingSHA2Result(authenticationResult);
                }
        }
    }

    private void processCachingSHA2Result(byte[] authenticationResult) throws IOException {
        if (authenticationResult.length < 2) {
            throw new AuthenticationException("caching_sha2_password response too short!");
        }

        ByteArrayInputStream stream = new ByteArrayInputStream(authenticationResult);
        stream.readPackedInteger(); // throw away length, always 1

        switch (stream.read()) {
            case 0x03:
                logger.log(Level.FINE, "cached sha2 auth successful");
                // successful fast authentication
                readResult();
                return;
            case 0x04:
                logger.log(Level.FINE, "cached sha2 auth not successful, moving to full auth path");
                continueCachingSHA2Authentication();
        }
    }

    private void continueCachingSHA2Authentication() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        if (channel.isSSL()) {
            // over SSL we simply send the password in cleartext.

            buffer.writeZeroTerminatedString(password);

            Command c = new ByteArrayCommand(buffer.toByteArray());
            channel.write(c);
            readResult();
        } else {
            // try to download an RSA key
            buffer.write(0x02);
            channel.write(new ByteArrayCommand(buffer.toByteArray()));

            ByteArrayInputStream stream = new ByteArrayInputStream(channel.read());
            int result = stream.read();
            switch (result) {
                case 0x01:
                    byte[] rsaKey = new byte[stream.available()];
                    stream.read(rsaKey);

                    logger.log(Level.FINE, "received RSA key: " + rsaKey);
                    Command c =
                            new AuthenticateSHA2RSAPasswordCommand(
                                    new String(rsaKey), password, scramble);
                    channel.write(c);

                    readResult();
                    return;
                default:
                    throw new AuthenticationException(
                            "Unkown response fetching RSA key in caching_sha2_pasword auth: "
                                    + result);
            }
        }
    }

    private void switchAuthentication(byte[] authenticationResult) throws IOException {
        /*
            Azure-MySQL likes to tell us to switch authentication methods, even though
            we haven't advertised that we support any.  It uses this for some-odd
            reason to send the real password scramble.
        */
        ByteArrayInputStream buffer = new ByteArrayInputStream(authenticationResult);
        buffer.read(1);

        String authName = buffer.readZeroTerminatedString();
        if (MYSQL_NATIVE.equals(authName)) {
            authMethod = AuthMethod.NATIVE;

            this.scramble = buffer.readZeroTerminatedString();

            Command switchCommand = new AuthenticateNativePasswordCommand(scramble, password);
            channel.write(switchCommand);
        } else if (SHA2_PASSWORD.equals(authName)) {
            authMethod = AuthMethod.CACHING_SHA2;

            this.scramble = buffer.readZeroTerminatedString();
            Command authCommand = new AuthenticateSHA2Command(scramble, password);
            channel.write(authCommand);
        } else if (MYSQL_CLEAR.equals(authName)) {
            sendClearPassword();
        } else {
            throw new AuthenticationException("unsupported authentication method: " + authName);
        }

        readResult();
    }

    /**
     * Answers a switch to {@code mysql_clear_password}: the password itself, ended by a zero byte.
     * The server, or whoever answers in its place, chooses this method, so the password is never
     * sent over a connection that is not encrypted.
     */
    private void sendClearPassword() throws IOException {
        if (!channel.isSSL()) {
            throw new AuthenticationException(MYSQL_CLEAR + " requires a TLS connection");
        }
        ByteArrayOutputStream clearPassword = new ByteArrayOutputStream();
        clearPassword.writeZeroTerminatedString(password);
        channel.write(new ByteArrayCommand(clearPassword.toByteArray()));
    }
}
