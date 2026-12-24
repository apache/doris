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

package org.apache.doris.http;

import org.apache.doris.common.Config;
import org.apache.doris.httpv2.config.WebConfigurer;
import org.apache.doris.httpv2.config.WebServerFactoryCustomizerConfig;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

/**
 * Starts the FE web configuration with https on the embedded Jetty, using a certificate that names only
 * {@link #CERT_HOST}, and sends requests by IP without SNI, as a local metrics agent does.
 */
public class HttpsSniHostCheckTest {
    private static final String CERT_HOST = "doris-sni-test.example";
    private static final String KEY_ALIAS = "doris-sni-test";

    @TempDir
    static Path tempDir;
    private static Path keyStorePath;
    private static String keyStorePassword;
    private static SSLContext clientSslContext;

    private final String originalSniHostCheck = Config.https_sni_host_check;
    private ServletWebServerApplicationContext applicationContext;

    @BeforeAll
    static void createCertificate() throws Exception {
        byte[] passwordBytes = new byte[16];
        new SecureRandom().nextBytes(passwordBytes);
        keyStorePassword = Base64.getUrlEncoder().withoutPadding().encodeToString(passwordBytes);
        keyStorePath = tempDir.resolve("server.p12");

        Path keytool = Paths.get(System.getProperty("java.home"), "bin", "keytool");
        // Output goes to a file so that waitFor's timeout starts right away; reading the pipe to EOF first
        // would block forever on a stuck keytool.
        Path keytoolLog = tempDir.resolve("keytool.log");
        Process process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-noprompt",
                "-alias", KEY_ALIAS, "-keyalg", "RSA", "-keysize", "2048", "-validity", "2",
                "-dname", "CN=" + CERT_HOST, "-ext", "SAN=dns:" + CERT_HOST,
                "-storetype", "PKCS12", "-keystore", keyStorePath.toString(),
                "-storepass", keyStorePassword, "-keypass", keyStorePassword)
                .redirectErrorStream(true)
                .redirectOutput(keytoolLog.toFile())
                .start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor();
            Assertions.fail("keytool timed out");
        }
        Assertions.assertEquals(0, process.exitValue(),
                new String(Files.readAllBytes(keytoolLog), StandardCharsets.UTF_8));

        // The client trusts only the generated certificate.
        KeyStore serverKeyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keyStorePath)) {
            serverKeyStore.load(in, keyStorePassword.toCharArray());
        }
        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        trustStore.setCertificateEntry(KEY_ALIAS, serverKeyStore.getCertificate(KEY_ALIAS));
        TrustManagerFactory trustManagerFactory =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagerFactory.init(trustStore);
        clientSslContext = SSLContext.getInstance("TLS");
        clientSslContext.init(null, trustManagerFactory.getTrustManagers(), new SecureRandom());
    }

    @AfterEach
    void stopServer() {
        if (applicationContext != null) {
            applicationContext.close();
        }
        Config.https_sni_host_check = originalSniHostCheck;
    }

    @Test
    void rejectsHostNotInCertificateByDefault() throws Exception {
        Assertions.assertEquals("default", Config.https_sni_host_check);
        int port = startHttpsServer();
        Assertions.assertEquals(400, requestStatus(port, "127.0.0.1:" + port));
        // The same connection by IP passes when the Host names the certificate's host, so the 400 above
        // comes from the Host check and not from the TLS setup.
        Assertions.assertEquals(200, requestStatus(port, CERT_HOST + ":" + port));
    }

    @Test
    void acceptsHostNotInCertificateWhenCheckDisabled() throws Exception {
        Config.https_sni_host_check = "false";
        int port = startHttpsServer();
        Assertions.assertEquals(200, requestStatus(port, "127.0.0.1:" + port));
        Assertions.assertEquals(200, requestStatus(port, CERT_HOST + ":" + port));
    }

    @Test
    void rejectsHostNotInCertificateWhenCheckExplicitlyEnabled() throws Exception {
        Config.https_sni_host_check = "true";
        int port = startHttpsServer();
        Assertions.assertEquals(400, requestStatus(port, "127.0.0.1:" + port));
        Assertions.assertEquals(200, requestStatus(port, CERT_HOST + ":" + port));
    }

    private int startHttpsServer() {
        applicationContext = (ServletWebServerApplicationContext) new SpringApplicationBuilder(TestApplication.class)
                .web(WebApplicationType.SERVLET)
                .properties("server.address=127.0.0.1", "server.port=0", "spring.main.banner-mode=off",
                        "server.ssl.enabled=true",
                        "server.ssl.key-store=file:" + keyStorePath,
                        "server.ssl.key-store-password=" + keyStorePassword,
                        "server.ssl.key-store-type=PKCS12",
                        "server.ssl.key-alias=" + KEY_ALIAS)
                .run();
        return applicationContext.getWebServer().getPort();
    }

    // Connects by IP, so the client sends no SNI, and returns the HTTP status code.
    private static int requestStatus(int port, String hostHeader) throws Exception {
        try (SSLSocket socket = (SSLSocket) clientSslContext.getSocketFactory().createSocket("127.0.0.1", port)) {
            socket.setSoTimeout(10_000);
            socket.startHandshake();
            OutputStream out = socket.getOutputStream();
            out.write(("GET / HTTP/1.1\r\nHost: " + hostHeader + "\r\nConnection: close\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
            out.flush();
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            String statusLine = reader.readLine();
            Assertions.assertNotNull(statusLine);
            // "HTTP/1.1 200 OK"
            return Integer.parseInt(statusLine.split(" ")[1]);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import({WebConfigurer.class, WebServerFactoryCustomizerConfig.class, SniTestController.class})
    public static class TestApplication {
    }

    @RestController
    public static class SniTestController {
        @GetMapping("/")
        public String root() {
            return "ok";
        }
    }
}
