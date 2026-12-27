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

package org.apache.doris.plugin;

import org.apache.doris.common.Config;
import org.apache.doris.plugin.dialect.HttpDialectUtils;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLSocketFactory;

public class HttpDialectUtilsTest {

    private static final String ORIGIN_SQL = "select * from t1 where \"k1\" = 1";
    private static final String EXPECTED_SQL = "select * from t1 where `k1` = 1";
    private static final String SUCCESS_RESPONSE =
            "{\"version\": \"v1\", \"data\": \"" + EXPECTED_SQL + "\", \"code\": 0, \"message\": \"\"}";
    private static final String[] FEATURES = new String[] {"ctas"};

    @TempDir
    static Path certificates;

    private int port;
    private SimpleHttpServer server;
    private HttpsServer httpsServer;
    private String originalCertPath;
    private String originalTrustStorePassword;
    private String originalTrustStoreType;

    @BeforeAll
    public static void generateCertificates() throws Exception {
        Path script = Path.of(System.getProperty("user.dir"))
                .resolve("../../regression-test/suites/rpc_p0/tls/generate-tls-fixture.sh")
                .normalize();
        Process generation = new ProcessBuilder("bash", script.toString(), certificates.toString())
                .redirectErrorStream(true).redirectOutput(certificates.resolve("generation.log").toFile()).start();
        try {
            Assertions.assertTrue(generation.waitFor(60, TimeUnit.SECONDS));
            Assertions.assertEquals(0, generation.exitValue(),
                    Files.readString(certificates.resolve("generation.log")));
        } finally {
            if (generation.isAlive()) {
                generation.destroyForcibly();
                generation.waitFor();
            }
        }
    }

    @BeforeEach
    public void setUp() throws Exception {
        originalCertPath = Config.sql_converter_ca_cert_path;
        originalTrustStorePassword = Config.sql_converter_trust_store_password;
        originalTrustStoreType = Config.sql_converter_trust_store_type;
        Config.sql_converter_ca_cert_path = "";
        Config.sql_converter_trust_store_password = "";
        Config.sql_converter_trust_store_type = "";
        HttpDialectUtils.clearSslSocketFactoryCache();

        port = findValidPort();
        server = new SimpleHttpServer(port);
        server.start("/api/v1/convert");
    }

    @AfterEach
    public void tearDown() {
        if (server != null) {
            server.stop();
        }
        if (httpsServer != null) {
            httpsServer.stop(0);
            httpsServer = null;
        }
        Config.sql_converter_ca_cert_path = originalCertPath;
        Config.sql_converter_trust_store_password = originalTrustStorePassword;
        Config.sql_converter_trust_store_type = originalTrustStoreType;
        HttpDialectUtils.clearSslSocketFactoryCache();
    }

    @Test
    public void testGetCustomSslSocketFactoryEmpty() throws Exception {
        Config.sql_converter_ca_cert_path = "";
        Assertions.assertNull(HttpDialectUtils.getCustomSslSocketFactory());

        Config.sql_converter_ca_cert_path = "   ";
        Assertions.assertNull(HttpDialectUtils.getCustomSslSocketFactory());
    }

    @Test
    public void testGetCustomSslSocketFactoryNonExistent() {
        Config.sql_converter_ca_cert_path = "/non/existent/path/ca.pem";
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            HttpDialectUtils.getCustomSslSocketFactory();
        });

        // convertSql on https should fail gracefully and return originSql
        String originSql = "select 1";
        String res = HttpDialectUtils.convertSql("https://127.0.0.1:" + port + "/api/v1/convert",
                originSql, "presto", null, "{}");
        Assertions.assertEquals(originSql, res);
    }

    @Test
    public void testHttpsConvertWithPemCaAndRejection() throws Exception {
        String targetUrl = startHttpsServer("fe");

        // Default JVM truststore must reject the self-signed test CA.
        Assertions.assertEquals(ORIGIN_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        // An unrelated CA must also reject the server certificate.
        Config.sql_converter_ca_cert_path = certificates.resolve("untrusted-ca.pem").toString();
        Assertions.assertEquals(ORIGIN_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        // Configuring the signing CA allows the TLS handshake and SQL conversion to succeed.
        Config.sql_converter_ca_cert_path = certificates.resolve("ca.pem").toString();
        Assertions.assertEquals(EXPECTED_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        SSLSocketFactory factory1 = HttpDialectUtils.getCustomSslSocketFactory();
        SSLSocketFactory factory2 = HttpDialectUtils.getCustomSslSocketFactory();
        Assertions.assertNotNull(factory1);
        Assertions.assertSame(factory1, factory2);

        HttpDialectUtils.clearSslSocketFactoryCache();
        SSLSocketFactory factory3 = HttpDialectUtils.getCustomSslSocketFactory();
        Assertions.assertNotNull(factory3);
        Assertions.assertNotSame(factory1, factory3);
    }

    @Test
    public void testHttpsConvertWithPkcs12AndJksTrustStores() throws Exception {
        String targetUrl = startHttpsServer("fe");
        Path caPem = certificates.resolve("ca.pem");
        Path p12Path = certificates.resolve("ca.p12");
        Path jksPath = certificates.resolve("ca.jks");
        String password = "changeit";
        writeTrustStore("PKCS12", password, caPem, p12Path);
        writeTrustStore("JKS", password, caPem, jksPath);

        // Explicit PKCS12 type with password.
        Config.sql_converter_ca_cert_path = p12Path.toString();
        Config.sql_converter_trust_store_password = password;
        Config.sql_converter_trust_store_type = "PKCS12";
        Assertions.assertEquals(EXPECTED_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        // Auto-detected PKCS12 type with password.
        Config.sql_converter_trust_store_type = "";
        Assertions.assertEquals(EXPECTED_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        // Explicit JKS type with password.
        Config.sql_converter_ca_cert_path = jksPath.toString();
        Config.sql_converter_trust_store_type = "JKS";
        Assertions.assertEquals(EXPECTED_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        // Auto-detected JKS type with password.
        Config.sql_converter_trust_store_type = "";
        Assertions.assertEquals(EXPECTED_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));

        // Wrong password fails gracefully and returns the original SQL.
        Config.sql_converter_ca_cert_path = p12Path.toString();
        Config.sql_converter_trust_store_password = "wrong-password";
        Config.sql_converter_trust_store_type = "PKCS12";
        Assertions.assertEquals(ORIGIN_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));
    }

    @Test
    public void testHttpsConvertRejectsWrongHostname() throws Exception {
        String targetUrl = startHttpsServer("wrong-name");
        Config.sql_converter_ca_cert_path = certificates.resolve("ca.pem").toString();

        // Certificate chain is trusted by ca.pem, but SAN (DNS:wrong.invalid) does not match 127.0.0.1.
        Assertions.assertEquals(ORIGIN_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));
    }

    @Test
    public void testHttpsConvertReloadsOnCertFileModification() throws Exception {
        String targetUrl = startHttpsServer("fe");
        Path reloadCa = certificates.resolve("reload-ca.pem");
        Files.copy(certificates.resolve("untrusted-ca.pem"), reloadCa, StandardCopyOption.REPLACE_EXISTING);

        Config.sql_converter_ca_cert_path = reloadCa.toString();
        Assertions.assertEquals(ORIGIN_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));
        SSLSocketFactory untrustedFactory = HttpDialectUtils.getCustomSslSocketFactory();
        FileTime oldMtime = Files.getLastModifiedTime(reloadCa);

        Files.copy(certificates.resolve("ca.pem"), reloadCa, StandardCopyOption.REPLACE_EXISTING);
        Files.setLastModifiedTime(reloadCa, FileTime.fromMillis(oldMtime.toMillis() + 2000));

        Assertions.assertEquals(EXPECTED_SQL,
                HttpDialectUtils.convertSql(targetUrl, ORIGIN_SQL, "presto", FEATURES, "{}"));
        Assertions.assertNotSame(untrustedFactory, HttpDialectUtils.getCustomSslSocketFactory());
    }

    private String startHttpsServer(String identity) throws Exception {
        JdkSslContext serverContext = (JdkSslContext) SslContextBuilder.forServer(
                certificates.resolve(identity + ".pem").toFile(),
                certificates.resolve(identity + ".key").toFile())
                .sslProvider(SslProvider.JDK)
                .build();
        httpsServer = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpsServer.setHttpsConfigurator(new HttpsConfigurator(serverContext.context()));
        httpsServer.createContext("/api/v1/convert", exchange -> {
            try (InputStream requestBody = exchange.getRequestBody()) {
                requestBody.readAllBytes();
            }
            byte[] responseBytes = SUCCESS_RESPONSE.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, responseBytes.length);
            try (OutputStream responseBody = exchange.getResponseBody()) {
                responseBody.write(responseBytes);
            }
        });
        httpsServer.setExecutor(null);
        httpsServer.start();
        return "https://127.0.0.1:" + httpsServer.getAddress().getPort() + "/api/v1/convert";
    }

    private static void writeTrustStore(String type, String password, Path caPem, Path outPath) throws Exception {
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        Collection<? extends Certificate> certs;
        try (InputStream in = Files.newInputStream(caPem)) {
            certs = cf.generateCertificates(in);
        }
        KeyStore ks = KeyStore.getInstance(type);
        ks.load(null, null);
        int idx = 0;
        for (Certificate cert : certs) {
            ks.setCertificateEntry("ca-" + (idx++), cert);
        }
        try (OutputStream out = Files.newOutputStream(outPath)) {
            ks.store(out, password.toCharArray());
        }
    }

    @Test
    public void testSqlConvert() {
        String originSql = "select * from t1 where \"k1\" = 1";
        String expectedSql = "select * from t1 where `k1` = 1";
        String[] features = new String[] {"ctas"};
        String targetURL = "http://127.0.0.1:" + port + "/api/v1/convert";
        String res = HttpDialectUtils.convertSql(targetURL, originSql, "presto", features, "{}");
        Assertions.assertEquals(originSql, res);
        // test presto
        server.setResponse("{\"version\": \"v1\", \"data\": \"" + expectedSql + "\", \"code\": 0, \"message\": \"\"}");
        res = HttpDialectUtils.convertSql(targetURL, originSql, "presto", features, "{}");
        Assertions.assertEquals(expectedSql, res);
        // test response version error
        server.setResponse("{\"version\": \"v2\", \"data\": \"" + expectedSql + "\", \"code\": 0, \"message\": \"\"}");
        res = HttpDialectUtils.convertSql(targetURL, originSql, "presto", features, "{}");
        Assertions.assertEquals(originSql, res);
        // test response code error
        server.setResponse(
                "{\"version\": \"v1\", \"data\": \"" + expectedSql + "\", \"code\": 400, \"message\": \"\"}");
        res = HttpDialectUtils.convertSql(targetURL, originSql, "presto", features, "{}");
        Assertions.assertEquals(originSql, res);
    }

    private static int findValidPort() {
        int port;
        while (true) {
            try (ServerSocket socket = new ServerSocket(0)) {
                socket.setReuseAddress(true);
                port = socket.getLocalPort();
                try (DatagramSocket datagramSocket = new DatagramSocket(port)) {
                    datagramSocket.setReuseAddress(true);
                    break;
                } catch (SocketException e) {
                    System.out.println("The port " + port + " is invalid and try another port.");
                }
            } catch (IOException e) {
                throw new IllegalStateException("Could not find a free TCP/IP port to start HTTP Server on");
            }
        }
        return port;
    }
}
