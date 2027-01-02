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

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.split.SnapshotSplit;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Covers accounts whose server plugin asks for {@code mysql_clear_password}, such as PAM and LDAP.
 * The snapshot goes through Connector/J, which supports it over TLS, but the binlog goes through
 * mysql-binlog-connector-java, so a job could finish its snapshot and then never stream.
 *
 * <p>Percona Server's PAM plugin stands in for such a server.
 */
@Testcontainers
class MySqlBinlogClearPasswordITCase {

    private static final String ROOT_PASSWORD = "123456";
    private static final String USER = "token_user";
    private static final String TOKEN = "token-checked-by-pam";
    private static final AtomicLong JOB_ID_SEQ = new AtomicLong(910_000);

    @Container
    static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(
                            DockerImageName.parse("percona/percona-server:8.0")
                                    .asCompatibleSubstituteFor("mysql"))
                    .withDatabaseName("cdc_test")
                    .withUsername("cdc")
                    .withPassword(ROOT_PASSWORD)
                    .withEnv("MYSQL_ROOT_PASSWORD", ROOT_PASSWORD)
                    .withCopyToContainer(
                            Transferable.of(
                                    "auth required pam_exec.so quiet expose_authtok"
                                            + " /usr/local/bin/check-token.sh\n"
                                            + "account required pam_permit.so\n",
                                    0644),
                            "/etc/pam.d/cdc_token")
                    .withCopyToContainer(
                            Transferable.of(
                                    "#!/bin/sh\nread -r token || true\n[ \"$token\" = \""
                                            + TOKEN
                                            + "\" ]\n",
                                    0755),
                            "/usr/local/bin/check-token.sh");

    private String jobId;
    private String database;

    @BeforeAll
    static void createTokenUser() throws Exception {
        try (Connection conn = rootConnection();
                Statement st = conn.createStatement()) {
            st.execute("INSTALL PLUGIN auth_pam_compat SONAME 'auth_pam_compat.so'");
            st.execute(
                    "CREATE USER '"
                            + USER
                            + "'@'%' IDENTIFIED WITH auth_pam_compat AS 'cdc_token'");
            st.execute(
                    "GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT"
                            + " ON *.* TO '"
                            + USER
                            + "'@'%'");
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        jobId = String.valueOf(JOB_ID_SEQ.incrementAndGet());
        database = "clear_password_db_" + jobId;
        try (Connection conn = rootConnection();
                Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE " + database);
            st.execute("CREATE TABLE " + database + ".t_user (id INT PRIMARY KEY, name VARCHAR(50))");
            st.execute("INSERT INTO " + database + ".t_user VALUES (1,'alice'), (2,'bob')");
        }
    }

    @AfterEach
    void tearDown() {
        Env.getCurrentEnv().close(jobId);
    }

    @Test
    void streamsBinlogAfterSnapshotForClearPasswordUser() throws Exception {
        try (MockDorisServer mock = new MockDorisServer();
                CdcClientWriteHarness harness =
                        CdcClientWriteHarness.mysql(
                                        jobId,
                                        MYSQL.getHost(),
                                        MYSQL.getMappedPort(MySQLContainer.MYSQL_PORT),
                                        USER,
                                        TOKEN,
                                        database,
                                        "t_user",
                                        "initial",
                                        "doris_target_db",
                                        mock)
                                .withSourceProperty(
                                        DataSourceConfigKeys.SSL_MODE,
                                        DataSourceConfigKeys.SSL_MODE_REQUIRE)) {

            List<SnapshotSplit> splits = harness.fetchAllSnapshotSplits("t_user");
            harness.writeSnapshot(splits);
            assertThat(mock.loadedRecords()).hasSize(2);

            harness.enterBinlog(splits);
            try (Connection conn = rootConnection();
                    Statement st = conn.createStatement()) {
                st.execute("INSERT INTO " + database + ".t_user VALUES (3,'carol')");
            }
            List<String> streamed = harness.continueBinlog(1, Duration.ofSeconds(30));
            assertThat(streamed).hasSize(1);
            assertThat(streamed.get(0)).contains("carol");
        }
    }

    /** The server would accept the password without TLS, so only the client can protect it. */
    @Test
    void neverSendsClearPasswordWithoutTls() {
        BinaryLogClient client =
                new BinaryLogClient(
                        MYSQL.getHost(),
                        MYSQL.getMappedPort(MySQLContainer.MYSQL_PORT),
                        USER,
                        TOKEN);
        client.setSSLMode(SSLMode.DISABLED);
        client.setKeepAlive(false);

        assertThatThrownBy(() -> client.connect(10_000L)).hasMessageContaining("mysql_clear_password");
        assertThat(client.isConnected()).isFalse();
    }

    private static Connection rootConnection() throws Exception {
        return DriverManager.getConnection(
                "jdbc:mysql://"
                        + MYSQL.getHost()
                        + ":"
                        + MYSQL.getMappedPort(MySQLContainer.MYSQL_PORT)
                        + "/?sslMode=REQUIRED&serverTimezone=UTC",
                "root",
                ROOT_PASSWORD);
    }
}
