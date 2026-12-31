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

package org.apache.doris.cdcclient.utils;

import org.apache.doris.cdcclient.CdcClientApplication;
import org.apache.doris.cdcclient.common.Env;

import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.utils.ObjectUtils;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffset;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.RollingFileAppender;
import org.apache.logging.log4j.core.appender.rolling.DefaultRolloverStrategy;
import org.apache.logging.log4j.core.appender.rolling.SizeBasedTriggeringPolicy;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnection.MySqlConnectionConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CdcClientPackagedITCase {
    @TempDir Path tempDir;

    @Test
    void testExecutableJarHealth() throws Exception {
        Path jar = copyJar();
        Path log = tempDir.resolve("cdc-client.log");
        Path output = tempDir.resolve("startup.out");
        Process process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin/java").toString(),
                "-Dlog.path=" + tempDir, "-jar", jar.toString(),
                "--server.address=127.0.0.1", "--server.port=0")
                .directory(tempDir.toFile()).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            HttpClient client = HttpClient.newHttpClient();
            Pattern port = Pattern.compile("Jetty started on port (\\d+)");
            await().atMost(60, TimeUnit.SECONDS).failFast(() -> !process.isAlive()).untilAsserted(() -> {
                assertTrue(Files.exists(log));
                var match = port.matcher(Files.readString(log));
                assertTrue(match.find());
                URI health = URI.create("http://127.0.0.1:" + match.group(1) + "/actuator/health");
                var request = HttpRequest.newBuilder(health).timeout(Duration.ofSeconds(5)).build();
                var response = client.send(request, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode());
                assertEquals("UP", new ObjectMapper().readTree(response.body()).path("status").asText());
            });
        } finally {
            process.destroyForcibly();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "CDC client did not exit");
        }
    }

    @Test
    void testUploadedCaDownloadAndCacheBesidePackagedJar() throws Exception {
        Path jar = copyJar();
        Files.writeString(tempDir.resolve("ca.pem"), SmallFileMgrTest.CA_PEM);
        runProbe(jar, "download");
        runProbe(jar, "cache");
    }

    @Test
    void testPackagedLoggingUsesConfiguredDirectoryAndRotates() throws Exception {
        runProbe(copyJar(), "logging");
    }

    @Test
    void testPackagedMySqlConnectorConfig() throws Exception {
        runProbe(copyJar(), "mysql");
    }

    @Test
    void testPackagedPostgresOffset() throws Exception {
        runProbe(copyJar(), "postgres");
    }

    private Path copyJar() throws Exception {
        Path directory = Files.createDirectory(tempDir.resolve("packaged cdc 中文"));
        return Files.copy(Path.of("target/cdc-client.jar"), directory.resolve("cdc-client.jar"));
    }

    private void runProbe(Path jar, String mode) throws Exception {
        Path output = tempDir.resolve(mode + ".out");
        Path probeClasses = Files.createDirectories(tempDir.resolve(mode + "-classes"));
        String probeResource = Probe.class.getName().replace('.', '/') + ".class";
        Path probeClass = probeClasses.resolve(probeResource);
        Files.createDirectories(probeClass.getParent());
        try (InputStream in = Probe.class.getResourceAsStream("/" + probeResource)) {
            Files.copy(in, probeClass);
        }
        Process process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin/java").toString(),
                "-Dlog.path=" + tempDir.resolve("logs"),
                "-Dloader.path=" + probeClasses,
                "-Dloader.main=" + Probe.class.getName(),
                "-cp", jar.toString(), "org.springframework.boot.loader.launch.PropertiesLauncher",
                mode, jar.getParent().toString(), tempDir.toString())
                .directory(tempDir.toFile()).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(process.waitFor(90, TimeUnit.SECONDS), "Packaged probe timed out: " + output);
            assertEquals(0, process.exitValue(), Files.readString(output));
        } finally {
            process.destroyForcibly();
        }
    }

    /** Runs production classes through the packaged Boot loader, outside the Maven classpath. */
    public static class Probe {
        public static void main(String[] args) throws Exception {
            if ("mysql".equals(args[0])) {
                // Only the Flink CDC copy provides the constructor used when opening a reader.
                MySqlConnectionConfiguration.class.getConstructor(Configuration.class, Properties.class);
                require(Integer.valueOf(2003).equals(ObjectUtils.plus((short) 2001, 2)),
                        "MySQL splitter must use the patched YEAR arithmetic");
                var config = new MySqlSourceConfigFactory()
                        .hostname("127.0.0.1").username("test").password("test")
                        .databaseList("test").tableList("test.orders").createConfig(0);
                require(config.getDbzConfiguration().getString("database.hostname").equals("127.0.0.1"),
                        "MySQL connector config lost its hostname");
            } else if ("postgres".equals(args[0])) {
                require(PostgresOffset.INITIAL_OFFSET.compareTo(PostgresOffset.NO_STOPPING_OFFSET) < 0,
                        "PostgreSQL offset bounds are invalid");
            } else if ("logging".equals(args[0])) {
                checkLogging(Path.of(args[2], "logs"));
            } else {
                checkSmallFile(args[0], Path.of(args[1]), Path.of(args[2], "ca.pem"));
            }
        }

        private static void checkSmallFile(String mode, Path jarDirectory, Path ca) throws Exception {
            require(SmallFileMgr.class.getProtectionDomain().getCodeSource().getLocation()
                    .toString().startsWith("jar:nested:"), "Production class must use nested JAR loader");
            byte[] pem = Files.readAllBytes(ca);
            String md5 = DigestUtils.md5Hex(pem);
            AtomicInteger requests = new AtomicInteger();
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/api/get_small_file", exchange -> {
                requests.incrementAndGet();
                require("file_id=123&token=test-token".equals(exchange.getRequestURI().getQuery()),
                        "Unexpected download request");
                exchange.sendResponseHeaders(200, pem.length);
                try (var body = exchange.getResponseBody()) {
                    body.write(pem);
                }
            });
            server.start();
            try {
                Env.getCurrentEnv().setFeMasterAddress("127.0.0.1:"
                        + ("download".equals(mode) ? server.getAddress().getPort() : 1));
                Env.getCurrentEnv().setClusterToken("test-token");
                String reference = "FILE:123:" + md5;
                Path cached = Path.of(SmallFileMgr.getFilePath(reference));
                require(cached.equals(jarDirectory.resolve("123." + md5)), "Wrong cache directory: " + cached);
                require(Files.readString(cached).equals(Files.readString(ca)), "Downloaded CA differs");
                require(cached.toString().equals(SmallFileMgr.getFilePath(reference)), "Memory cache differs");
                KeyStore store = KeyStore.getInstance("PKCS12");
                try (InputStream in = Files.newInputStream(Path.of(SmallFileMgr.getPkcs12TruststorePath(reference)))) {
                    store.load(in, SmallFileMgr.TRUSTSTORE_PASSWORD.toCharArray());
                }
                require(store.size() == 1 && store.containsAlias("ca0"), "CA missing from truststore");
                require(requests.get() == ("download".equals(mode) ? 1 : 0), "Unexpected repeated download");
            } finally {
                server.stop(0);
            }
        }

        private static void checkLogging(Path logDirectory) throws Exception {
            try (var context = SpringApplication.run(CdcClientApplication.class,
                    "--server.address=127.0.0.1", "--server.port=0")) {
                LoggerContext logging = (LoggerContext) LogManager.getContext(false);
                var appender = logging.getConfiguration().getAppender("FILE");
                require(appender instanceof RollingFileAppender, "Rolling FILE appender missing");
                RollingFileAppender file = (RollingFileAppender) appender;
                Path log = logDirectory.resolve("cdc-client.log");
                require(Path.of(file.getFileName()).equals(log), "log.path ignored");
                Logger logger = LoggerFactory.getLogger("cdc.packaged.probe");
                logger.info("PACKAGED_SLF4J_MARKER");
                Class<?> legacy = Class.forName("org.apache.log4j.Logger");
                Object oldLogger = legacy.getMethod("getLogger", String.class).invoke(null, "cdc.legacy.probe");
                legacy.getMethod("info", Object.class).invoke(oldLogger, "PACKAGED_LEGACY_MARKER");
                org.apache.commons.logging.LogFactory.getLog("cdc.commons.probe").info("PACKAGED_JCL_MARKER");
                String content = Files.readString(log);
                require(content.contains("PACKAGED_SLF4J_MARKER"), "SLF4J log missing");
                require(content.contains("PACKAGED_LEGACY_MARKER"), "Legacy log missing");
                require(content.contains("PACKAGED_JCL_MARKER"), "Commons Logging log missing");
                SizeBasedTriggeringPolicy policy = file.getTriggeringPolicy();
                require(policy.getMaxFileSize() == 50L * 1024 * 1024, "Expected 50MB rotation");
                require(((DefaultRolloverStrategy) file.getManager().getRolloverStrategy()).getMaxIndex() == 10,
                        "Expected ten backups");
                String block = "x".repeat(1024 * 1024);
                for (int i = 0; i < 51; i++) {
                    logger.info(block);
                }
                logger.info("AFTER_SIZE_ROLLOVER");
                require(Files.readString(logDirectory.resolve("cdc-client.log.1"))
                        .contains("PACKAGED_SLF4J_MARKER"), "Size threshold did not rotate original log");
                require(Files.readString(log).contains("AFTER_SIZE_ROLLOVER"), "New log missing");
                for (int i = 0; i < 11; i++) {
                    logger.info("BACKUP_{}", i);
                    file.getManager().rollover();
                }
                require(Files.exists(logDirectory.resolve("cdc-client.log.10")), "Tenth backup missing");
                require(!Files.exists(logDirectory.resolve("cdc-client.log.11")), "Too many backups");
                require(Files.readString(logDirectory.resolve("cdc-client.log.1")).contains("BACKUP_10"),
                        "Newest backup missing");
            }
        }

        private static void require(boolean condition, String message) {
            if (!condition) {
                throw new AssertionError(message);
            }
        }
    }
}
