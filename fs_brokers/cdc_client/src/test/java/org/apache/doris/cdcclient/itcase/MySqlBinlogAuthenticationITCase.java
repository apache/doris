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

package org.apache.doris.cdcclient.itcase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.network.AuthenticationException;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The binlog connection logs in to a real MySQL 8.0 with each method it supports, with and without
 * TLS. {@code mysql_clear_password} needs a PAM server and is covered by {@link
 * MySqlBinlogClearPasswordITCase}.
 */
@Testcontainers
class MySqlBinlogAuthenticationITCase {

    private static final String ROOT_PASSWORD = "123456";
    private static final String NATIVE_USER = "native_user";
    private static final String SHA2_USER = "sha2_user";
    private static final String PASSWORD = "binlog-auth-secret";
    private static final AtomicLong SERVER_ID = new AtomicLong(920_000);

    /** Greets with caching_sha2_password, the default of MySQL 8.0. */
    @Container
    static final MySQLContainer<?> SHA2_DEFAULT = server();

    /** Greets with mysql_native_password, so a caching_sha2_password account is switched. */
    @Container
    static final MySQLContainer<?> NATIVE_DEFAULT =
            server().withCommand("--default-authentication-plugin=mysql_native_password");

    @BeforeAll
    static void createUsers() throws Exception {
        for (MySQLContainer<?> mysql : new MySQLContainer<?>[] {SHA2_DEFAULT, NATIVE_DEFAULT}) {
            try (Connection conn = rootConnection(mysql);
                    Statement st = conn.createStatement()) {
                st.execute(
                        "CREATE USER '"
                                + NATIVE_USER
                                + "'@'%' IDENTIFIED WITH mysql_native_password BY '"
                                + PASSWORD
                                + "'");
                st.execute(
                        "CREATE USER '"
                                + SHA2_USER
                                + "'@'%' IDENTIFIED WITH caching_sha2_password BY '"
                                + PASSWORD
                                + "'");
                for (String user : new String[] {NATIVE_USER, SHA2_USER}) {
                    st.execute(
                            "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '" + user + "'@'%'");
                }
            }
        }
    }

    @Test
    void nativePasswordAccountIsSwitchedToNativeWithoutTls() throws Exception {
        assertLogsIn(SHA2_DEFAULT, NATIVE_USER, SSLMode.DISABLED);
    }

    @Test
    void nativePasswordAccountIsSwitchedToNativeOverTls() throws Exception {
        assertLogsIn(SHA2_DEFAULT, NATIVE_USER, SSLMode.REQUIRED);
    }

    @Test
    void cachingSha2FullAuthenticationOverTls() throws Exception {
        clearSha2Cache(SHA2_DEFAULT);
        assertLogsIn(SHA2_DEFAULT, SHA2_USER, SSLMode.REQUIRED);
    }

    @Test
    void cachingSha2FullAuthenticationWithoutTlsUsesTheServerKey() throws Exception {
        clearSha2Cache(SHA2_DEFAULT);
        assertLogsIn(SHA2_DEFAULT, SHA2_USER, SSLMode.DISABLED);
    }

    @Test
    void cachingSha2FastAuthenticationWithACachedPassword() throws Exception {
        clearSha2Cache(SHA2_DEFAULT);
        // The first login caches the hash, so the server lets the second one in on the fast path.
        // BinlogAuthenticatorTest checks which packets that path exchanges.
        assertLogsIn(SHA2_DEFAULT, SHA2_USER, SSLMode.REQUIRED);
        assertLogsIn(SHA2_DEFAULT, SHA2_USER, SSLMode.REQUIRED);
    }

    @Test
    void nativePasswordAccountOnANativeServerWithoutTls() throws Exception {
        assertLogsIn(NATIVE_DEFAULT, NATIVE_USER, SSLMode.DISABLED);
    }

    @Test
    void cachingSha2AccountIsSwitchedToCachingSha2OverTls() throws Exception {
        clearSha2Cache(NATIVE_DEFAULT);
        assertLogsIn(NATIVE_DEFAULT, SHA2_USER, SSLMode.REQUIRED);
    }

    @Test
    void cachingSha2AccountIsSwitchedToCachingSha2WithoutTls() throws Exception {
        clearSha2Cache(NATIVE_DEFAULT);
        assertLogsIn(NATIVE_DEFAULT, SHA2_USER, SSLMode.DISABLED);
    }

    @Test
    void wrongPasswordIsRefusedWithTheServerError() {
        for (MySQLContainer<?> mysql : new MySQLContainer<?>[] {SHA2_DEFAULT, NATIVE_DEFAULT}) {
            for (String user : new String[] {NATIVE_USER, SHA2_USER}) {
                BinaryLogClient client = client(mysql, user, "wrong-password", SSLMode.REQUIRED);

                assertThatThrownBy(() -> client.connect(10_000L))
                        .isInstanceOf(AuthenticationException.class)
                        .hasMessageContaining("Access denied for user '" + user + "'");
                assertThat(client.isConnected()).isFalse();
            }
        }
    }

    private static void assertLogsIn(MySQLContainer<?> mysql, String user, SSLMode sslMode)
            throws Exception {
        BinaryLogClient client = client(mysql, user, PASSWORD, sslMode);
        try {
            client.connect(10_000L);
            assertThat(client.isConnected()).isTrue();
        } finally {
            client.disconnect();
        }
    }

    private static BinaryLogClient client(
            MySQLContainer<?> mysql, String user, String password, SSLMode sslMode) {
        BinaryLogClient client =
                new BinaryLogClient(
                        mysql.getHost(),
                        mysql.getMappedPort(MySQLContainer.MYSQL_PORT),
                        user,
                        password);
        client.setSSLMode(sslMode);
        client.setKeepAlive(false);
        client.setServerId(SERVER_ID.incrementAndGet());
        return client;
    }

    /** Makes the next caching_sha2_password login take the full authentication path. */
    private static void clearSha2Cache(MySQLContainer<?> mysql) throws Exception {
        try (Connection conn = rootConnection(mysql);
                Statement st = conn.createStatement()) {
            st.execute("FLUSH PRIVILEGES");
        }
    }

    private static MySQLContainer<?> server() {
        return new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                .withUsername("cdc")
                .withPassword(ROOT_PASSWORD)
                .withEnv("MYSQL_ROOT_PASSWORD", ROOT_PASSWORD);
    }

    private static Connection rootConnection(MySQLContainer<?> mysql) throws Exception {
        return DriverManager.getConnection(
                "jdbc:mysql://"
                        + mysql.getHost()
                        + ":"
                        + mysql.getMappedPort(MySQLContainer.MYSQL_PORT)
                        + "/?sslMode=REQUIRED&serverTimezone=UTC",
                "root",
                ROOT_PASSWORD);
    }
}
