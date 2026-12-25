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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.shyiko.mysql.binlog.network.AuthenticationException;
import com.github.shyiko.mysql.binlog.network.protocol.GreetingPacket;
import com.github.shyiko.mysql.binlog.network.protocol.PacketChannel;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateNativePasswordCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateSHA2Command;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateSHA2RSAPasswordCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.AuthenticateSecurityPasswordCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.ByteArrayCommand;
import com.github.shyiko.mysql.binlog.network.protocol.command.Command;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.crypto.Cipher;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Deque;
import java.util.List;

/**
 * Every login path of the binlog connection, with the server played by a scripted channel: what
 * the server answers decides the path, and the test checks what the client sends back.
 */
class BinlogAuthenticatorTest {

    private static final String PASSWORD = "secret-password";
    private static final String SCRAMBLE = "abcdefgh" + "ijklmnopqrst";
    private static final String SWITCH_SCRAMBLE = "ABCDEFGHIJKLMNOPQRST";
    private static final byte[] OK = {0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00};

    private ServerSocket server;
    private Socket socket;

    @BeforeEach
    void openSocket() throws IOException {
        // PacketChannel wraps a connected socket. The test never sends anything over it.
        server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        socket = new Socket(InetAddress.getLoopbackAddress(), server.getLocalPort());
    }

    @AfterEach
    void closeSocket() throws IOException {
        socket.close();
        server.close();
    }

    @Test
    void nativePasswordLogsIn() throws Exception {
        ScriptedChannel channel = channel(false, OK);

        authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel);

        assertThat(channel.commands).hasSize(1);
        assertThat(channel.commands.get(0)).isInstanceOf(AuthenticateSecurityPasswordCommand.class);
    }

    @Test
    void cachingSha2FastPathLogsIn() throws Exception {
        // 0x03: the server had the password hash cached.
        ScriptedChannel channel = channel(false, new byte[] {0x01, 0x03}, OK);

        authenticate(BinlogAuthenticator.SHA2_PASSWORD, channel);

        assertThat(channel.commands).hasSize(1);
        assertThat(channel.commands.get(0)).isInstanceOf(AuthenticateSHA2Command.class);
    }

    @Test
    void cachingSha2FullAuthenticationOverTlsSendsThePassword() throws Exception {
        // 0x04: no cached hash, so the client must prove the password itself.
        ScriptedChannel channel = channel(true, new byte[] {0x01, 0x04}, OK);

        authenticate(BinlogAuthenticator.SHA2_PASSWORD, channel);

        assertThat(channel.commands).hasSize(2);
        assertThat(channel.written.get(1)).isEqualTo(zeroTerminated(PASSWORD));
    }

    @Test
    void cachingSha2FullAuthenticationWithoutTlsEncryptsWithTheServerKey() throws Exception {
        KeyPair keys = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        byte[] keyReply = concat(new byte[] {0x01}, pem(keys).getBytes(StandardCharsets.US_ASCII));
        ScriptedChannel channel = channel(false, new byte[] {0x01, 0x04}, keyReply, OK);

        authenticate(BinlogAuthenticator.SHA2_PASSWORD, channel);

        assertThat(channel.commands).hasSize(3);
        // 0x02 asks for the server's public key, and the password is never sent as it is.
        assertThat(channel.written.get(1)).isEqualTo(new byte[] {0x02});
        assertThat(channel.commands.get(2)).isInstanceOf(AuthenticateSHA2RSAPasswordCommand.class);
        assertThat(new String(channel.written.get(2), StandardCharsets.ISO_8859_1))
                .doesNotContain(PASSWORD);
        Cipher cipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-1AndMGF1Padding");
        cipher.init(Cipher.DECRYPT_MODE, keys.getPrivate());
        assertThat(xor(cipher.doFinal(channel.written.get(2)), SCRAMBLE))
                .isEqualTo(zeroTerminated(PASSWORD));
    }

    @Test
    void switchToNativePasswordLogsIn() throws Exception {
        ScriptedChannel channel =
                channel(false, switchRequest(BinlogAuthenticator.MYSQL_NATIVE, SWITCH_SCRAMBLE), OK);

        authenticate(BinlogAuthenticator.SHA2_PASSWORD, channel);

        assertThat(channel.commands).hasSize(2);
        assertThat(channel.commands.get(1)).isInstanceOf(AuthenticateNativePasswordCommand.class);
    }

    @Test
    void switchToCachingSha2LogsIn() throws Exception {
        ScriptedChannel channel =
                channel(
                        false,
                        switchRequest(BinlogAuthenticator.SHA2_PASSWORD, SWITCH_SCRAMBLE),
                        new byte[] {0x01, 0x03},
                        OK);

        authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel);

        assertThat(channel.commands).hasSize(2);
        assertThat(channel.commands.get(1)).isInstanceOf(AuthenticateSHA2Command.class);
    }

    @Test
    void switchToClearPasswordOverTlsSendsThePassword() throws Exception {
        ScriptedChannel channel =
                channel(true, switchRequest(BinlogAuthenticator.MYSQL_CLEAR, ""), OK);

        authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel);

        assertThat(channel.commands).hasSize(2);
        assertThat(channel.commands.get(1)).isInstanceOf(ByteArrayCommand.class);
        assertThat(channel.written.get(1)).isEqualTo(zeroTerminated(PASSWORD));
    }

    @Test
    void switchToClearPasswordWithoutTlsNeverSendsThePassword() throws Exception {
        ScriptedChannel channel =
                channel(false, switchRequest(BinlogAuthenticator.MYSQL_CLEAR, ""), OK);

        assertThatThrownBy(() -> authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel))
                .isInstanceOf(AuthenticationException.class)
                .hasMessage("mysql_clear_password requires a TLS connection");
        // Only the first, scrambled answer went out.
        assertThat(channel.commands).hasSize(1);
        for (byte[] bytes : channel.written) {
            assertThat(new String(bytes, StandardCharsets.ISO_8859_1)).doesNotContain(PASSWORD);
        }
    }

    @Test
    void switchToAnotherMethodIsRefused() throws Exception {
        ScriptedChannel channel = channel(true, switchRequest("dialog", ""), OK);

        assertThatThrownBy(() -> authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel))
                .isInstanceOf(AuthenticationException.class)
                .hasMessage("unsupported authentication method: dialog");
        assertThat(channel.commands).hasSize(1);
    }

    @Test
    void refusedLoginReportsTheServerError() throws Exception {
        ScriptedChannel channel =
                channel(false, error(1045, "28000", "Access denied for user 'cdc'@'%'"));

        assertThatThrownBy(() -> authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel))
                .isInstanceOfSatisfying(
                        AuthenticationException.class,
                        e -> {
                            assertThat(e.getErrorCode()).isEqualTo(1045);
                            assertThat(e.getSqlState()).isEqualTo("28000");
                        })
                .hasMessage("Access denied for user 'cdc'@'%'");
    }

    @Test
    void unexpectedAnswerToNativePasswordIsRefused() throws Exception {
        ScriptedChannel channel = channel(false, new byte[] {0x01, 0x03});

        assertThatThrownBy(() -> authenticate(BinlogAuthenticator.MYSQL_NATIVE, channel))
                .isInstanceOf(AuthenticationException.class)
                .hasMessage("Unexpected authentication result (1)");
    }

    private static void authenticate(String greetingPlugin, ScriptedChannel channel)
            throws IOException {
        new BinlogAuthenticator(greeting(greetingPlugin), channel, null, "cdc", PASSWORD)
                .authenticate();
        assertThat(channel.replies).as("unread server replies").isEmpty();
    }

    private ScriptedChannel channel(boolean ssl, byte[]... replies) throws IOException {
        return new ScriptedChannel(socket, ssl, replies);
    }

    /** The server's first packet, which names the method it expects first. */
    private static GreetingPacket greeting(String plugin) throws IOException {
        ByteArrayOutputStream packet = new ByteArrayOutputStream();
        packet.write(10); // protocol version
        packet.write(zeroTerminated("8.0.36"));
        packet.write(new byte[] {0x01, 0x00, 0x00, 0x00}); // thread id
        packet.write(zeroTerminated(SCRAMBLE.substring(0, 8)));
        packet.write(new byte[] {(byte) 0xff, (byte) 0xff}); // capabilities
        packet.write(0x21); // collation
        packet.write(new byte[] {0x02, 0x00}); // status
        packet.write(new byte[13]); // capabilities, scramble length and reserved bytes
        packet.write(zeroTerminated(SCRAMBLE.substring(8)));
        packet.write(zeroTerminated(plugin));
        return new GreetingPacket(packet.toByteArray());
    }

    private static byte[] switchRequest(String plugin, String scramble) throws IOException {
        ByteArrayOutputStream packet = new ByteArrayOutputStream();
        packet.write(0xFE);
        packet.write(zeroTerminated(plugin));
        packet.write(zeroTerminated(scramble));
        return packet.toByteArray();
    }

    private static byte[] error(int code, String sqlState, String message) throws IOException {
        ByteArrayOutputStream packet = new ByteArrayOutputStream();
        packet.write(0xFF);
        packet.write(code & 0xFF);
        packet.write((code >> 8) & 0xFF);
        packet.write('#');
        packet.write(sqlState.getBytes(StandardCharsets.US_ASCII));
        packet.write(message.getBytes(StandardCharsets.UTF_8));
        return packet.toByteArray();
    }

    private static String pem(KeyPair keys) {
        return "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
                        .encodeToString(keys.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
    }

    private static byte[] zeroTerminated(String value) {
        return concat(value.getBytes(StandardCharsets.UTF_8), new byte[] {0x00});
    }

    private static byte[] xor(byte[] value, String scramble) {
        byte[] key = scramble.getBytes(StandardCharsets.US_ASCII);
        byte[] result = new byte[value.length];
        for (int i = 0; i < value.length; i++) {
            result[i] = (byte) (value[i] ^ key[i % key.length]);
        }
        return result;
    }

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] result = Arrays.copyOf(first, first.length + second.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        return result;
    }

    /** Answers with the given packets in order, and records every command the client writes. */
    private static final class ScriptedChannel extends PacketChannel {
        private final boolean ssl;
        private final Deque<byte[]> replies;
        private final List<Command> commands = new ArrayList<>();
        private final List<byte[]> written = new ArrayList<>();

        ScriptedChannel(Socket socket, boolean ssl, byte[]... replies) throws IOException {
            super(socket);
            this.ssl = ssl;
            this.replies = new ArrayDeque<>(Arrays.asList(replies));
        }

        @Override
        public byte[] read() {
            assertThat(replies).as("the client read more than the server sent").isNotEmpty();
            return replies.removeFirst();
        }

        @Override
        public void write(Command command) throws IOException {
            commands.add(command);
            written.add(command.toByteArray());
        }

        @Override
        public boolean isSSL() {
            return ssl;
        }
    }
}
