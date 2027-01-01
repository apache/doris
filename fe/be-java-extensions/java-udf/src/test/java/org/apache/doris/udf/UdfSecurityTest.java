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

package org.apache.doris.udf;

import org.apache.doris.catalog.Type;
import org.apache.doris.jni.bootstrap.DorisPluginClassLoader;
import org.apache.doris.jni.spi.ThreadContextClassLoader;
import org.apache.doris.jni.spi.utils.OffHeap;
import org.apache.doris.jni.spi.vec.VectorTable;
import org.apache.doris.thrift.TAggregateFunction;
import org.apache.doris.thrift.TFunction;
import org.apache.doris.thrift.TFunctionBinaryType;
import org.apache.doris.thrift.TFunctionName;
import org.apache.doris.thrift.TJavaUdfExecutorCtorParams;
import org.apache.doris.thrift.TScalarFunction;

import com.sun.net.httpserver.HttpServer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.AccessControlException;
import java.security.AllPermission;
import java.security.Policy;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

/** A fresh JVM per configuration, exercising the actual scalar/UDAF loaders and callbacks. */
@SuppressWarnings("removal")
public class UdfSecurityTest {
    private static final String FACTORY = "org.apache.doris.jni.bootstrap.DorisForkJoinWorkerThreadFactory";

    @TempDir
    Path home;

    @Test
    public void restrictedUserCodeAndTrustedScanners() throws Exception {
        runProbe("allow_all_permissions=false\n", "restricted", true, "");
    }

    @Test
    public void explicitGrantsApplyToCallbacksAndAsyncCode() throws Exception {
        runProbe("allow_all_permissions=false\nallow_environment_variables=DORIS_HOME\n"
                + "allow_network_access=true\nallow_system_property_reads=java.version\nallow_file_read_paths="
                + home.resolve("readable.txt") + "\n", "granted", true, "");
    }

    @Test
    public void networkIpTargetsRestrictSocketsHttpRedirectsAndProxies() throws Exception {
        verifyNetworkTargets("127.0.0.1");
    }

    @Test
    public void networkHostnameTargetsSupportResolvedConnections() throws Exception {
        verifyNetworkTargets("localhost");
    }

    private void verifyNetworkTargets(String host) throws Exception {
        try (NetworkServer allowed = new NetworkServer(); NetworkServer denied = new NetworkServer()) {
            allowed.server.createContext("/redirect", exchange -> {
                exchange.getResponseHeaders().add("Location", "http://" + host + ":" + denied.port() + "/");
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
            });
            runProbe("allow_all_permissions=false\nallow_network_access=false\nallow_network_connect_targets="
                    + host + ":" + allowed.port() + "\n",
                    "network:" + host + ":" + allowed.port() + ":" + denied.port(), true, "custom_lib");
            // Only the trusted preinstalled function may reach the non-whitelisted HTTP server.
            Assertions.assertEquals(1, denied.requests.get());
        }
    }

    private static class NetworkServer implements AutoCloseable {
        private final HttpServer server;
        private final AtomicInteger requests = new AtomicInteger();

        private NetworkServer() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                requests.incrementAndGet();
                byte[] body = (exchange.getRequestURI().isAbsolute() ? "proxy" : "direct")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                try (java.io.OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                } finally {
                    exchange.close();
                }
            });
            server.start();
        }

        private int port() {
            return server.getAddress().getPort();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    @Test
    public void missingFilePreservesCompatibility() throws Exception {
        runProbe(null, "unrestricted", true, "");
    }

    @Test
    public void emptyFilePreservesCompatibility() throws Exception {
        runProbe("", "unrestricted", true, "");
    }

    @Test
    public void explicitAllPermissionsPreservesCompatibility() throws Exception {
        runProbe("allow_all_permissions=true\n", "unrestricted", true, "");
    }

    @Test
    public void missingConfigurationNeedsNoWorkerFactory() throws Exception {
        runProbe(null, "compatibility", false, "");
    }

    @Test
    public void allPermissionsNeedsNoWorkerFactory() throws Exception {
        runProbe("allow_all_permissions=true\n", "compatibility", false, "");
    }

    @Test
    public void allPermissionsWorksWhenManagerInstallationIsDisabled() throws Exception {
        runProbe("allow_all_permissions=true\n", "compatibilityDisallow", true, "");
    }

    @Test
    public void preinstalledPluginJarStaysTrustedAndCacheCanBeReused() throws Exception {
        runProbe("allow_all_permissions=false\n", "restricted", true, "plugins/java_extensions");
    }

    @Test
    public void legacyCustomLibJarStaysTrustedAndCacheCanBeReused() throws Exception {
        runProbe("allow_all_permissions=false\n", "restricted", true, "custom_lib");
    }

    @Test
    public void preinstalledPluginIgnoresUdfConfigurationAndWorkerFactory() throws Exception {
        runProbe("allow_all_permissions=invalid\n", "preinstalledOnly", false, "plugins/java_extensions");
    }

    @Test
    public void legacyCustomLibIgnoresUdfConfigurationAndWorkerFactory() throws Exception {
        runProbe("allow_all_permissions=invalid\n", "preinstalledOnly", false, "custom_lib");
    }

    @Test
    public void invalidCachedConfigurationDoesNotDisablePreinstalledFunctions() throws Exception {
        runProbe("allow_all_permissions=invalid\n", "invalidCached", true, "custom_lib");
    }

    @Test
    public void preinstalledJarLoadedAfterRestrictedFunctionStaysTrusted() throws Exception {
        runProbe("allow_all_permissions=false\n", "preinstalledAfter", true, "plugins/java_extensions");
    }

    @Test
    public void missingWorkerFactoryFailsBeforeUserCode() throws Exception {
        runProbe("allow_all_permissions=false\n", "factory", false, "");
    }

    @Test
    public void bundledResourcesStayReadableWithoutGrantingOtherFiles() throws Exception {
        runProbe("allow_all_permissions=false\n", "resource", true, "");
    }

    @Test
    public void bundledReflectasmUsesFrameworkAccessorTypesWithProductionOpens() throws Exception {
        runProbe("allow_all_permissions=false\n", "reflectasm", true, "");
    }

    @Test
    public void secondaryDomainsDoNotAcquireAllPermissions() throws Exception {
        runProbe("allow_all_permissions=false\nallow_classloader_creation=true\nallow_classloader_access=true\n", "child", true, "");
    }

    @Test
    public void preinstalledOrderPreservesExistingBePrecedence() throws Exception {
        runProbe("allow_all_permissions=false\n", "precedence", true, "custom_lib");
    }

    @Test
    public void stalePreinstalledEntriesDoNotDisableValidFunctions() throws Exception {
        runProbe("allow_all_permissions=false\n", "stale", true, "custom_lib");
    }

    @Test
    public void initializationFailuresCloseOwnedJarHandles() throws Exception {
        runProbe("allow_all_permissions=false\n", "handles", true, "");
    }

    @Test
    public void classInitializationFailuresCloseOwnedJarHandles() throws Exception {
        runProbe("allow_all_permissions=false\n", "handlesClass", true, "");
    }

    @Test
    public void unpublishedStaticCacheClosesJarOnAssertionError() throws Exception {
        runProbe("allow_all_permissions=false\n", "handlesAssertion", true, "");
    }

    @Test
    public void prepareFailuresCloseOwnedJarHandles() throws Exception {
        runProbe("allow_all_permissions=false\n", "handlesPrepare", true, "");
    }

    @Test
    public void commonPoolClearsUserThreadLocalStateAfterABatch() throws Exception {
        runProbe("allow_all_permissions=false\n", "threadlocals", true, "");
    }

    @Test
    public void policyAlsoWorksFromAnIsolatedUdfPlugin() throws Exception {
        runProbe("allow_all_permissions=false\n", "plugin", true, "plugins/java_extensions");
    }

    private void runProbe(String config, String mode, boolean factory, String preinstalledDir) throws Exception {
        if (mode.startsWith("handles")) {
            Assumptions.assumeTrue(Files.isDirectory(Paths.get("/proc/self/fd")),
                    "JAR descriptor ownership requires Linux procfs");
        }
        Files.createDirectories(home.resolve("conf"));
        if (config != null) {
            Files.write(home.resolve("conf/java_udf_security.properties"), config.getBytes(StandardCharsets.UTF_8));
        }
        Path jar = Files.createDirectories(home.resolve("lib/udf")).resolve("user.jar");
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
            addClass(out, SecurityTestUdf.class);
            out.putNextEntry(new JarEntry("udf-config.txt"));
            out.write("embedded config".getBytes(StandardCharsets.UTF_8));
            out.closeEntry();
            if ("reflectasm".equals(mode)) {
                Path dependency = Paths.get(com.esotericsoftware.reflectasm.MethodAccess.class
                        .getProtectionDomain().getCodeSource().getLocation().toURI());
                try (ZipFile zip = new ZipFile(dependency.toFile())) {
                    java.util.Enumeration<? extends ZipEntry> entries = zip.entries();
                    while (entries.hasMoreElements()) {
                        ZipEntry entry = entries.nextElement();
                        if (entry.getName().startsWith("com/esotericsoftware/reflectasm/") && !entry.isDirectory()) {
                            out.putNextEntry(new JarEntry(entry.getName()));
                            try (InputStream in = zip.getInputStream(entry)) {
                                copy(in, out);
                            }
                            out.closeEntry();
                        }
                    }
                }
            }
        }
        if (!preinstalledDir.isEmpty()) {
            Path directory = Files.createDirectories(home.resolve(preinstalledDir));
            Files.copy(jar, directory.resolve("user.jar"));
        }
        if ("precedence".equals(mode)) {
            Files.copy(jar, Files.createDirectories(home.resolve("plugins/java_extensions")).resolve("user.jar"));
        }
        if ("stale".equals(mode)) {
            Files.createDirectory(home.resolve("custom_lib/old.jar"));
            Files.createSymbolicLink(home.resolve("custom_lib/missing.jar"), home.resolve("absent.jar"));
        }
        Files.write(home.resolve("readable.txt"), "file content".getBytes(StandardCharsets.UTF_8));
        Files.write(home.resolve("other.txt"), "other".getBytes(StandardCharsets.UTF_8));
        Path log = home.resolve("probe.log");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        String java = System.getProperty("udf.security.test.java",
                Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        ProcessBuilder builder = new ProcessBuilder(java,
                "-ea", "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.net=ALL-UNNAMED",
                "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
                "-Djava.util.concurrent.ForkJoinPool.common.parallelism=" + ("threadlocals".equals(mode) ? "1" : "2"),
                "-Djava.util.concurrent.ForkJoinPool.common.threadFactory=" + (factory ? FACTORY : ""),
                "-cp", classpath, Probe.class.getName(), jar.toString(), mode,
                Boolean.toString(!preinstalledDir.isEmpty()));
        if ("compatibility".equals(mode)) {
            builder.command().remove("--add-opens=java.base/java.net=ALL-UNNAMED");
            builder.command().remove("--add-opens=java.base/java.util.concurrent=ALL-UNNAMED");
        }
        builder.command().add(1, "-Djava.security.manager="
                + ("compatibilityDisallow".equals(mode) ? "disallow" : "allow"));
        builder.environment().put("DORIS_HOME", home.toString());
        Process process = builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
        boolean finished = process.waitFor(45, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
        }
        String output = new String(Files.readAllBytes(log), StandardCharsets.UTF_8);
        Assertions.assertTrue(finished, output);
        Assertions.assertEquals(0, process.exitValue(), output);
        Assertions.assertTrue(output.contains("UDF_SECURITY_PROBE_PASSED"), output);
    }

    private static void copy(InputStream in, java.io.OutputStream out) throws Exception {
        byte[] buffer = new byte[4096];
        int count;
        while ((count = in.read(buffer)) != -1) {
            out.write(buffer, 0, count);
        }
    }

    private static void addClass(JarOutputStream out, Class<?> type) throws Exception {
        String resource = type.getName().replace('.', '/') + ".class";
        out.putNextEntry(new JarEntry(resource));
        try (InputStream in = type.getClassLoader().getResourceAsStream(resource)) {
            Assertions.assertNotNull(in, resource);
            byte[] buffer = new byte[4096];
            int count;
            while ((count = in.read(buffer)) != -1) {
                out.write(buffer, 0, count);
            }
        }
        out.closeEntry();
        for (Class<?> nested : type.getDeclaredClasses()) {
            addClass(out, nested);
        }
    }

    public static class Probe {
        private static String jar;
        private static long nextId;
        private static final Map<String, String> OUTPUT = tableParams("result");

        public static void main(String[] args) throws Exception {
            jar = args[0];
            String mode = args[1];
            OffHeap.setTesting();
            if (mode.startsWith("network:")) {
                verifyNetworkTargets(mode);
                System.out.println("UDF_SECURITY_PROBE_PASSED");
                return;
            }
            if (mode.startsWith("compatibility")) {
                Policy previous = Policy.getPolicy();
                try (UdfExecutorHandle first = new UdfExecutorHandle(
                        scalar(SecurityTestUdf.class, false, true, 1))) {
                    Assertions.assertEquals(System.getenv("DORIS_HOME"), evaluate(first.executor, "environment"));
                    Assertions.assertNull(System.getSecurityManager());
                    Assertions.assertSame(previous, Policy.getPolicy());
                    // A successful all-permissions initialization also freezes the BE snapshot.
                    Files.write(Paths.get(System.getenv("DORIS_HOME"), "conf/java_udf_security.properties"),
                            "allow_all_permissions=false\n".getBytes(StandardCharsets.UTF_8));
                    try (UdfExecutorHandle second = new UdfExecutorHandle(
                            scalar(SecurityTestUdf.class, false, false, 2))) {
                        Assertions.assertEquals(System.getenv("DORIS_HOME"),
                                evaluate(second.executor, "environment"));
                        Assertions.assertNull(System.getSecurityManager());
                        Assertions.assertSame(previous, Policy.getPolicy());
                    }
                }
                System.out.println("UDF_SECURITY_PROBE_PASSED");
                return;
            }
            if ("plugin".equals(mode)) {
                verifyIsolatedPolicy();
                System.out.println("UDF_SECURITY_PROBE_PASSED");
                return;
            }
            if ("preinstalledOnly".equals(mode) || "invalidCached".equals(mode)) {
                try (UdfExecutorHandle handle = new UdfExecutorHandle(
                        scalar(SecurityTestUdf.class, true, true, 1))) {
                    Assertions.assertEquals(System.getenv("DORIS_HOME"), evaluate(handle.executor, "environment"));
                    Assertions.assertEquals(System.getenv("DORIS_HOME"), evaluate(handle.executor, "async"));
                    Assertions.assertEquals("embedded config", evaluate(handle.executor, "resource"));
                    verifyAggregate(true, true);
                    Assertions.assertNull(System.getSecurityManager());
                    if ("invalidCached".equals(mode)) {
                        Exception error = Assertions.assertThrows(Exception.class,
                                () -> scalar(SecurityTestUdf.class, false, false, 2));
                        Assertions.assertTrue(causes(error).contains("allow_all_permissions must be true or false"),
                                causes(error));
                        Assertions.assertNull(System.getSecurityManager());
                        Assertions.assertEquals(System.getenv("DORIS_HOME"),
                                evaluate(handle.executor, "environment"));
                    }
                }
                System.out.println("UDF_SECURITY_PROBE_PASSED");
                return;
            }
            if ("factory".equals(mode)) {
                Exception error = Assertions.assertThrows(Exception.class,
                        () -> scalar(SecurityTestUdf.class, false, false, 1));
                Assertions.assertTrue(causes(error).contains("common.threadFactory"), causes(error));
            } else {
                verifyScanners(false);
                boolean preinstalled = Boolean.parseBoolean(args[2]);
                boolean unrestricted = preinstalled || "unrestricted".equals(mode);
                boolean allowed = unrestricted || "granted".equals(mode);
                if ("preinstalledAfter".equals(mode)) {
                    verifyCachedFunctionRestricted();
                }
                try (UdfExecutorHandle handle = new UdfExecutorHandle(
                        scalar(SecurityTestUdf.class, preinstalled, true, 1))) {
                    UdfExecutor executor = handle.executor;
                    if (preinstalled) {
                        if (!"preinstalledAfter".equals(mode)) {
                            Assertions.assertNull(System.getSecurityManager());
                        }
                        verifyCachedFunctionRestricted();
                        Assertions.assertFalse(executor.udfClassLoader() instanceof UserFunctionClassLoader);
                        Assertions.assertTrue(executor.objCache.udfClass.getProtectionDomain()
                                .implies(new AllPermission()));
                    } else {
                        Assertions.assertInstanceOf(UserFunctionClassLoader.class, executor.udfClassLoader());
                    }
                    Assertions.assertEquals("value", evaluate(executor, "value"));
                    if ("resource".equals(mode)) {
                        Assertions.assertEquals("embedded config", evaluate(executor, "resource"));
                    }
                    if ("child".equals(mode)) {
                        String resource = SecurityTestUdf.ChildAction.class.getName().replace('.', '/') + ".class";
                        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                        try (InputStream in = UdfSecurityTest.class.getClassLoader().getResourceAsStream(resource)) {
                            copy(in, bytes);
                        }
                        String operation = "child:" + Base64.getEncoder().encodeToString(bytes.toByteArray());
                        denied(() -> evaluate(executor, operation), "getenv.DORIS_HOME");
                        try (DorisPluginClassLoader registered = new DorisPluginClassLoader("identity-test",
                                Collections.emptyList(), UdfSecurityTest.class.getClassLoader())) {
                            String lying = "lyingChild:" + System.identityHashCode(registered) + ":"
                                    + Base64.getEncoder().encodeToString(bytes.toByteArray());
                            denied(() -> evaluate(executor, lying), "getenv.DORIS_HOME");
                        }
                        denied(() -> evaluate(executor, "urlChild:" + jar), "getenv.DORIS_HOME");
                        denied(() -> evaluate(executor, "urlGenerated:" + jar), "getenv.DORIS_HOME");
                        denied(() -> evaluate(executor, "forgedPlugin:" + jar), "doris.registerTrustedClassLoader");
                    }
                    if ("precedence".equals(mode)) {
                        Assertions.assertTrue(executor.objCache.udfClass.getProtectionDomain().getCodeSource()
                                .getLocation().toString().contains("/plugins/java_extensions/"));
                    }
                    if ("threadlocals".equals(mode)) {
                        Assertions.assertNull(evaluate(executor, "inheritedOnFirstTask"));
                        Assertions.assertEquals("set", evaluate(executor, "threadLocalSet"));
                        Thread worker = (Thread) executor.objCache.udfClass.getField("worker").get(null);
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (!idle(worker) && System.nanoTime() < deadline) {
                            Thread.yield();
                        }
                        Assertions.assertTrue(idle(worker), "common-pool worker did not reach an idle boundary");
                        Assertions.assertNull(evaluate(executor, "threadLocalRead"));
                    }
                    // Load a dependency lazily with no blanket file-read grant.
                    Assertions.assertEquals("lazy dependency", evaluate(executor, "helper"));
                    for (String operation : Arrays.asList("environment", "async", "thread")) {
                        if (allowed) {
                            Assertions.assertEquals(System.getenv("DORIS_HOME"), evaluate(executor, operation));
                        } else {
                            denied(() -> evaluate(executor, operation), "getenv.DORIS_HOME");
                        }
                    }
                    Path home = Paths.get(System.getenv("DORIS_HOME"));
                    if (allowed) {
                        Assertions.assertEquals(System.getProperty("java.version"), evaluate(executor, "property"));
                        Assertions.assertEquals("file content",
                                evaluate(executor, "read:" + home.resolve("readable.txt")));
                    } else {
                        denied(() -> evaluate(executor, "property"), "java.version");
                        denied(() -> evaluate(executor, "read:" + home.resolve("readable.txt")), "readable.txt");
                    }
                    if (!unrestricted) {
                        denied(() -> evaluate(executor, "read:" + home.resolve("other.txt")), "other.txt");
                        denied(() -> evaluate(executor, "write:" + home.resolve("written.txt")), "written.txt");
                        denied(() -> evaluate(executor, "exit"), "exitVM");
                        denied(() -> evaluate(executor, "replaceManager"), "setSecurityManager");
                        denied(() -> evaluate(executor, "process"), "execute");
                    } else {
                        Assertions.assertEquals("0", evaluate(executor, "process"));
                    }
                    try (ServerSocket server = new ServerSocket(0)) {
                        if (allowed) {
                            Assertions.assertEquals("connected",
                                    evaluate(executor, "connect:" + server.getLocalPort()));
                        } else {
                            denied(() -> evaluate(executor, "connect:" + server.getLocalPort()), "SocketPermission");
                        }
                    }
                    Exception dependency = Assertions.assertThrows(Exception.class,
                            () -> evaluate(executor, "framework"));
                    Assertions.assertTrue(causes(dependency).contains("org.apache.doris.udf.BaseExecutor"),
                            causes(dependency));
                    if (!preinstalled) {
                        Assertions.assertTrue(causes(dependency).contains("Bundle this class"), causes(dependency));
                    }
                    UdfExecutor cached = scalar(SecurityTestUdf.class, preinstalled, true, 1);
                    Assertions.assertSame(executor.objCache, cached.objCache);
                    cached.close();
                    Assertions.assertEquals("value", evaluate(executor, "value"));
                }
                UdfExecutor hive = scalar(SecurityTestUdf.HiveEcho.class, preinstalled, false, 101);
                Assertions.assertSame(org.apache.hadoop.hive.ql.exec.UDF.class, hive.objCache.udfClass.getSuperclass());
                Assertions.assertSame(org.joda.time.LocalDate.class,
                        hive.udfClassLoader().loadClass("org.joda.time.LocalDate"));
                Assertions.assertEquals("hive value", evaluate(hive, "hive value"));
                hive.close();
                for (Class<?> type : Arrays.asList(SecurityTestUdf.StaticRead.class,
                        SecurityTestUdf.ConstructorRead.class, SecurityTestUdf.PrepareRead.class)) {
                    if (allowed) {
                        scalar(type, preinstalled, false, ++nextId + 10).close();
                    } else {
                        denied(() -> scalar(type, preinstalled, false, ++nextId + 10), "getenv.DORIS_HOME");
                    }
                }
                if (mode.startsWith("handles")) {
                    String original = jar;
                    Class<?> type = "handlesClass".equals(mode) ? SecurityTestUdf.StaticRead.class
                            : "handlesPrepare".equals(mode) ? SecurityTestUdf.PrepareRead.class
                            : SecurityTestUdf.ConstructorRead.class;
                    for (int i = 0; i < 3; i++) {
                        // JarFile shares a ZIP descriptor for equal paths. Unique archives make
                        // each failed initialization's ownership observable independently of caches.
                        jar = Files.copy(Paths.get(original), Paths.get(original + ".failed-" + i)).toString();
                        if ("handlesAssertion".equals(mode)) {
                            AssertionError error = Assertions.assertThrows(AssertionError.class,
                                    () -> scalar(SecurityTestUdf.StaticAssertion.class, false, true, ++nextId));
                            Assertions.assertEquals("static initialization failed", error.getMessage());
                        } else {
                            denied(() -> scalar(type, false, false, ++nextId), "getenv.DORIS_HOME");
                        }
                        Assertions.assertEquals(0, jarHandles(), mode + " retained a JAR descriptor");
                    }
                    jar = original;
                }
                verifyAggregate(preinstalled, allowed);
                verifyScanners(true);
                // Editing the file in a live BE does not weaken existing or new function domains.
                Files.write(Paths.get(System.getenv("DORIS_HOME"), "conf/java_udf_security.properties"),
                        "allow_all_permissions=true\n".getBytes(StandardCharsets.UTF_8));
                if (!allowed) {
                    UdfExecutor executor = scalar(SecurityTestUdf.class, preinstalled, false, 100);
                    denied(() -> evaluate(executor, "environment"), "getenv.DORIS_HOME");
                    executor.close();
                }
            }
            System.out.println("UDF_SECURITY_PROBE_PASSED");
        }

        private static UdfExecutor scalar(Class<?> type, boolean preinstalled, boolean cached, long id)
                throws Exception {
            return new UdfExecutor(params(type, preinstalled, cached, id, false));
        }

        private static void verifyNetworkTargets(String mode) throws Exception {
            String[] parts = mode.split(":");
            String allowed = parts[1] + ":" + parts[2];
            String rejected = parts[1] + ":" + parts[3];
            String url = "http://" + allowed;
            String other = "http://" + rejected + "/";
            try (UdfExecutorHandle handle = new UdfExecutorHandle(scalar(SecurityTestUdf.class, false, false, 1))) {
                UdfExecutor executor = handle.executor;
                Assertions.assertEquals("connected", evaluate(executor, "connectTo:" + allowed));
                denied(() -> evaluate(executor, "connectTo:" + rejected), "SocketPermission");
                denied(() -> evaluate(executor, "connectTo:127.0.0.2:" + parts[2]), "SocketPermission");
                denied(() -> evaluate(executor, "listen"), "SocketPermission");
                for (String client : Arrays.asList("http:", "httpClient:", "httpAsync:")) {
                    Assertions.assertEquals("direct", evaluate(executor, client + url));
                    Assertions.assertEquals("direct", evaluate(executor, client + url + "/a/b"));
                    denied(() -> evaluate(executor, client + other), "Permission");
                    denied(() -> evaluate(executor, client + url + "/redirect"), "Permission");
                }
                Assertions.assertEquals("proxy", evaluate(executor,
                        "httpProxy:" + allowed + ":" + url + "/"));
                denied(() -> evaluate(executor, "httpProxy:" + rejected + ":" + url + "/"), "URLPermission");
                denied(() -> evaluate(executor, "httpProxy:" + allowed + ":" + other), "URLPermission");
            }
            try (UdfExecutorHandle trusted = new UdfExecutorHandle(scalar(SecurityTestUdf.class, true, false, 2))) {
                Assertions.assertEquals("direct", evaluate(trusted.executor, "http:" + other));
            }
        }

        private static void verifyCachedFunctionRestricted() throws Exception {
            try (UdfExecutorHandle handle = new UdfExecutorHandle(
                    scalar(SecurityTestUdf.class, false, false, 9000))) {
                Assertions.assertInstanceOf(UserFunctionClassLoader.class, handle.executor.udfClassLoader());
                denied(() -> evaluate(handle.executor, "environment"), "getenv.DORIS_HOME");
            }
        }

        private static byte[] params(Class<?> type, boolean preinstalled, boolean cached, long id, boolean aggregate)
                throws Exception {
            TFunction fn = new TFunction(new TFunctionName("security_test"), TFunctionBinaryType.JAVA_UDF,
                    Collections.singletonList(Type.STRING.toThrift()), Type.STRING.toThrift(), false);
            fn.setId(id);
            fn.setSignature(type.getName());
            fn.setIsStaticLoad(cached);
            if (aggregate) {
                fn.setAggregateFn(new TAggregateFunction(Type.STRING.toThrift()).setSymbol(type.getName()));
            } else {
                fn.setScalarFn(new TScalarFunction(type.getName()));
            }
            return new TSerializer(new TBinaryProtocol.Factory()).serialize(new TJavaUdfExecutorCtorParams()
                    .setFn(fn).setLocation(preinstalled ? "" : jar));
        }

        private static Map<String, String> tableParams(String name) {
            Map<String, String> params = new HashMap<>();
            params.put("required_fields", name);
            params.put("columns_types", "string");
            return params;
        }

        private static class InputTable implements AutoCloseable {
            private final VectorTable table;
            private final long metadata;

            InputTable(String value, Map<String, String> params) {
                table = VectorTable.createWritableTable(params, 1);
                table.appendData(0, new String[] {value}, true);
                // BE -> Java metadata includes a const flag; Java -> BE output metadata does not.
                // Build the native input layout: row count, const flag, null map, offsets, string bytes.
                long outputMetadata = table.getMetaAddress();
                metadata = OffHeap.allocateMemory(5L * Long.BYTES);
                OffHeap.putLong(null, metadata, 1);
                OffHeap.putLong(null, metadata + Long.BYTES, 0);
                OffHeap.copyMemory(null, outputMetadata + Long.BYTES, null,
                        metadata + 2L * Long.BYTES, 3L * Long.BYTES);
                params.put("meta_address", Long.toString(metadata));
            }

            @Override
            public void close() {
                OffHeap.freeMemory(metadata);
                table.close();
            }
        }

        private static String evaluate(UdfExecutor executor, String value) throws Exception {
            ClassLoader previous = Thread.currentThread().getContextClassLoader();
            Map<String, String> params = tableParams("input");
            InputTable input = new InputTable(value, params);
            try {
                executor.evaluate(params, OUTPUT);
                return (String) executor.outputTable.getMaterializedData()[0][0];
            } finally {
                input.close();
                Assertions.assertSame(previous, Thread.currentThread().getContextClassLoader());
            }
        }

        private static void verifyAggregate(boolean preinstalled, boolean allowed) throws Exception {
            UdafExecutor create = new UdafExecutor(params(SecurityTestUdf.CreateRead.class, preinstalled,
                    false, 200, true));
            if (allowed) {
                Assertions.assertNotNull(create.createAggState());
            } else {
                denied(create::createAggState, "getenv.DORIS_HOME");
            }
            create.close();
            for (String callback : Arrays.asList("add", "serialize", "deserialize", "merge", "reset",
                    "getValue", "destroy")) {
                UdafExecutor executor = new UdafExecutor(params(SecurityTestUdf.Aggregate.class,
                        preinstalled, false, 201, true));
                Executable call = () -> {
                    Map<String, String> params = tableParams("input");
                    InputTable input = new InputTable(callback, params);
                    try {
                        executor.addBatch(true, 0, 1, 1, 0, params);
                    } finally {
                        input.close();
                    }
                    switch (callback) {
                        case "serialize":
                            executor.serialize(1);
                            break;
                        case "deserialize":
                        case "merge": {
                            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                            new DataOutputStream(bytes).writeUTF(callback);
                            executor.merge(1, bytes.toByteArray());
                            break;
                        }
                        case "reset":
                            executor.reset(1);
                            break;
                        case "getValue":
                            executor.getValue(1, OUTPUT);
                            break;
                        case "destroy":
                            executor.destroy();
                            break;
                        default:
                            break;
                    }
                };
                ClassLoader previous = Thread.currentThread().getContextClassLoader();
                if (allowed) {
                    Assertions.assertDoesNotThrow(call);
                } else {
                    denied(call, "getenv.DORIS_HOME");
                }
                Assertions.assertSame(previous, Thread.currentThread().getContextClassLoader());
                executor.close();
            }
        }

        private static void verifyIsolatedPolicy() throws Exception {
            java.util.List<URL> urls = new java.util.ArrayList<>();
            for (String entry : System.getProperty("java.class.path").split(java.io.File.pathSeparator)) {
                urls.add(Paths.get(entry).toUri().toURL());
            }
            try (DorisPluginClassLoader plugin = new DorisPluginClassLoader("java-udf-test", urls,
                    UdfSecurityTest.class.getClassLoader())) {
                Class<?> loaders = plugin.loadClass("org.apache.doris.udf.UserFunctionLoaders");
                java.lang.reflect.Method create = loaders.getDeclaredMethod("forJar", String.class);
                create.setAccessible(true);
                try (java.net.URLClassLoader user = (java.net.URLClassLoader) create.invoke(null, jar);
                        ThreadContextClassLoader ignored = new ThreadContextClassLoader(user)) {
                    Class<?> type = Class.forName(SecurityTestUdf.class.getName(), true, user);
                    Object instance = type.getConstructor().newInstance();
                    denied(() -> type.getMethod("evaluate", String.class).invoke(instance, "environment"),
                            "getenv.DORIS_HOME");
                    Assertions.assertEquals("embedded config",
                            type.getMethod("evaluate", String.class).invoke(instance, "resource"));
                }
                java.lang.reflect.Method preinstalled = loaders.getDeclaredMethod("preinstalled");
                preinstalled.setAccessible(true);
                ClassLoader trusted = (ClassLoader) preinstalled.invoke(null);
                try (ThreadContextClassLoader ignored = new ThreadContextClassLoader(trusted)) {
                    Class<?> type = Class.forName(SecurityTestUdf.class.getName(), true, trusted);
                    Object instance = type.getConstructor().newInstance();
                    Assertions.assertEquals(System.getenv("DORIS_HOME"),
                            type.getMethod("evaluate", String.class).invoke(instance, "environment"));
                    Assertions.assertTrue(type.getProtectionDomain().implies(new AllPermission()));
                }
                verifyScanners(true);
            }
        }

        private static void verifyScanners(boolean async) throws Exception {
            try (DorisPluginClassLoader scanner = new DorisPluginClassLoader("security-test",
                    Collections.singletonList(new URL("file", "", jar)),
                    UdfSecurityTest.class.getClassLoader())) {
                Class<?> type;
                Object instance;
                try (ThreadContextClassLoader ignored = new ThreadContextClassLoader(scanner)) {
                    type = Class.forName(SecurityTestUdf.class.getName(), true, scanner);
                    instance = type.getConstructor().newInstance();
                    Assertions.assertEquals(System.getenv("DORIS_HOME"),
                            type.getMethod("evaluate", String.class).invoke(instance, "environment"));
                    Assertions.assertEquals(System.getenv("DORIS_HOME"),
                            type.getMethod("evaluate", String.class).invoke(instance, "urlChild:" + jar));
                    Assertions.assertEquals(System.getenv("DORIS_HOME"),
                            type.getMethod("evaluate", String.class).invoke(instance, "urlGenerated:" + jar));
                }
                if (async) {
                    String home = CompletableFuture.supplyAsync(() -> {
                        try (ThreadContextClassLoader ignored = new ThreadContextClassLoader(scanner)) {
                            return (String) type.getMethod("evaluate", String.class).invoke(instance, "environment");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }).get(10, TimeUnit.SECONDS);
                    Assertions.assertEquals(System.getenv("DORIS_HOME"), home);
                }
            }
        }

        private static boolean idle(Thread worker) {
            return worker.getState() == Thread.State.WAITING || worker.getState() == Thread.State.TIMED_WAITING;
        }

        private static long jarHandles() throws Exception {
            try (Stream<Path> descriptors = Files.list(Paths.get("/proc/self/fd"))) {
                return descriptors.filter(path -> {
                    try {
                        return Files.readSymbolicLink(path).toString().equals(jar);
                    } catch (NoSuchFileException e) {
                        // JVM background threads may close an unrelated descriptor during the listing.
                        return false;
                    } catch (java.io.IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }).count();
            }
        }

        private static void denied(Executable operation, String permission) {
            Throwable error = Assertions.assertThrows(Throwable.class, operation);
            Throwable cause = error;
            while (!(cause instanceof AccessControlException) && cause.getCause() != null) {
                cause = cause.getCause();
            }
            Assertions.assertInstanceOf(AccessControlException.class, cause, causes(error));
            Assertions.assertTrue(cause.getMessage().contains(permission), causes(error));
        }

        private static String causes(Throwable error) {
            StringBuilder result = new StringBuilder();
            for (Throwable cause = error; cause != null; cause = cause.getCause()) {
                result.append(cause).append('\n');
            }
            return result.toString();
        }
    }

    private static class UdfExecutorHandle implements AutoCloseable {
        private final UdfExecutor executor;

        UdfExecutorHandle(UdfExecutor executor) {
            this.executor = executor;
        }

        @Override
        public void close() {
            executor.close();
        }
    }
}
