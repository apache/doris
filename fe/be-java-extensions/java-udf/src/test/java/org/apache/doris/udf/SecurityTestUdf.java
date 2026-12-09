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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;

/** Packaged into a separate user jar by UdfSecurityTest; no framework dependencies. */
@SuppressWarnings("removal")
public class SecurityTestUdf {
    private static final ThreadLocal<String> QUERY = new ThreadLocal<>();
    private static final InheritableThreadLocal<String> INHERITED = new InheritableThreadLocal<>();
    public static volatile Thread worker;

    static {
        checkContext(SecurityTestUdf.class);
    }

    public SecurityTestUdf() {
        checkContext(getClass());
    }

    public void prepare() {
        checkContext(getClass());
    }

    public String evaluate(String operation) throws Exception {
        checkContext(getClass());
        if (operation.startsWith("read:")) {
            return new String(Files.readAllBytes(Paths.get(operation.substring(5))), StandardCharsets.UTF_8);
        }
        if (operation.startsWith("write:")) {
            Files.write(Paths.get(operation.substring(6)), new byte[] {1});
            return "written";
        }
        if (operation.startsWith("connect:")) {
            try (Socket socket = new Socket("127.0.0.1", Integer.parseInt(operation.substring(8)))) {
                return "connected";
            }
        }
        if (operation.startsWith("connectTo:")) {
            URI target = URI.create("socket://" + operation.substring(10));
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(target.getHost(), target.getPort()), 3000);
                return "connected";
            }
        }
        if (operation.startsWith("http:")) {
            HttpURLConnection connection = (HttpURLConnection) new URL(operation.substring(5)).openConnection();
            connection.setConnectTimeout(3000);
            connection.setReadTimeout(3000);
            try (InputStream in = connection.getInputStream()) {
                return new String(readAll(in), StandardCharsets.UTF_8);
            } finally {
                connection.disconnect();
            }
        }
        if (operation.startsWith("httpClient:") || operation.startsWith("httpAsync:")
                || operation.startsWith("httpProxy:")) {
            String target = operation.substring(operation.indexOf(':') + 1);
            HttpClient.Builder builder = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.ALWAYS);
            if (operation.startsWith("httpProxy:")) {
                String[] parts = target.split(":", 3);
                builder.proxy(ProxySelector.of(new InetSocketAddress(parts[0], Integer.parseInt(parts[1]))));
                target = parts[2];
            }
            HttpClient client = builder.build();
            HttpRequest request = HttpRequest.newBuilder(URI.create(target))
                    .timeout(java.time.Duration.ofSeconds(5)).build();
            return operation.startsWith("httpAsync:")
                    ? client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).join().body()
                    : client.send(request, HttpResponse.BodyHandlers.ofString()).body();
        }
        if (operation.startsWith("lyingChild:")) {
            String[] parts = operation.substring(11).split(":", 2);
            byte[] bytes = Base64.getDecoder().decode(parts[1]);
            Class<?> child = new LyingLoader(Integer.parseInt(parts[0])).define(bytes);
            return (String) child.getMethod("read").invoke(null);
        }
        if (operation.startsWith("child:")) {
            byte[] bytes = Base64.getDecoder().decode(operation.substring(6));
            Class<?> child = new ChildLoader().define(bytes);
            return (String) child.getMethod("read").invoke(null);
        }
        if (operation.startsWith("urlChild:")) {
            try (URLClassLoader child = URLClassLoader.newInstance(
                    new URL[] {new java.io.File(operation.substring(9)).toURI().toURL()}, null)) {
                return childEvaluate(child, "environment");
            }
        }
        if (operation.startsWith("urlGenerated:")) {
            try (URLClassLoader child = URLClassLoader.newInstance(
                    new URL[] {new java.io.File(operation.substring(13)).toURI().toURL()}, null)) {
                return childEvaluate(child, "generated");
            }
        }
        if (operation.startsWith("forgedPlugin:")) {
            Class<?> pluginType = ClassLoader.getSystemClassLoader().loadClass(
                    "org.apache.doris.common.classloader.JniScannerClassLoader");
            URL url = new java.io.File(operation.substring(13)).toURI().toURL();
            try (URLClassLoader child = (URLClassLoader) pluginType.getConstructor(
                    String.class, List.class, ClassLoader.class).newInstance(
                            "forged", Collections.singletonList(url), ClassLoader.getSystemClassLoader())) {
                return childEvaluate(child, "environment");
            }
        }
        switch (operation) {
            case "generated":
                try (InputStream in = getClass().getResourceAsStream("SecurityTestUdf$ChildAction.class")) {
                    Class<?> action = new ChildLoader().define(readAll(in));
                    return (String) action.getMethod("read").invoke(null);
                }
            case "listen":
                try (ServerSocket server = new ServerSocket(0)) {
                    return "listening";
                }
            case "resource":
                try (InputStream in = getClass().getClassLoader().getResourceAsStream("udf-config.txt")) {
                    return in == null ? "missing" : new String(readAll(in), StandardCharsets.UTF_8);
                }
            case "inheritedOnFirstTask": {
                INHERITED.set("caller context");
                CompletableFuture<String> result = new CompletableFuture<>();
                ForkJoinPool.commonPool().execute(() -> result.complete(INHERITED.get()));
                return result.get();
            }
            case "threadLocalSet": {
                CompletableFuture<String> result = new CompletableFuture<>();
                ForkJoinPool.commonPool().execute(() -> {
                    worker = Thread.currentThread();
                    QUERY.set("previous query");
                    INHERITED.set("previous inherited query");
                    result.complete("set");
                });
                return result.get();
            }
            case "threadLocalRead": {
                CompletableFuture<String> result = new CompletableFuture<>();
                ForkJoinPool.commonPool().execute(() -> result.complete(
                        QUERY.get() == null ? INHERITED.get() : QUERY.get()));
                return result.get();
            }
            case "environment":
                return System.getenv("DORIS_HOME");
            case "property":
                return System.getProperty("java.version");
            case "async":
                return CompletableFuture.supplyAsync(() -> System.getenv("DORIS_HOME")).join();
            case "thread": {
                String[] result = new String[1];
                Throwable[] failure = new Throwable[1];
                Thread thread = new Thread(() -> {
                    try {
                        result[0] = System.getenv("DORIS_HOME");
                    } catch (Throwable t) {
                        failure[0] = t;
                    }
                });
                thread.start();
                thread.join();
                if (failure[0] != null) {
                    throw new RuntimeException(failure[0]);
                }
                return result[0];
            }
            case "exit":
                System.getSecurityManager().checkExit(0);
                return "allowed";
            case "process":
                return Integer.toString(new ProcessBuilder("/bin/sh", "-c", "exit 0").start().waitFor());
            case "replaceManager":
                System.setSecurityManager(null);
                return "allowed";
            case "framework":
                return Class.forName("org.apache.doris.udf.BaseExecutor").getName();
            case "helper":
                return Helper.value();
            default:
                return operation;
        }
    }

    private static void checkContext(Class<?> type) {
        if (Thread.currentThread().getContextClassLoader() != type.getClassLoader()) {
            throw new AssertionError("Wrong UDF context classloader for " + type);
        }
    }

    private String childEvaluate(ClassLoader child, String operation) throws Exception {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(child);
            Class<?> type = Class.forName(getClass().getName(), true, child);
            return (String) type.getMethod("evaluate", String.class).invoke(type.getConstructor().newInstance(),
                    operation);
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    private static byte[] readAll(InputStream in) throws IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        int count;
        while ((count = in.read(buffer)) != -1) {
            out.write(buffer, 0, count);
        }
        return out.toByteArray();
    }

    public static class ChildLoader extends ClassLoader {
        public ChildLoader() {
            super(null);
        }

        public Class<?> define(byte[] bytes) {
            return defineClass(null, bytes, 0, bytes.length);
        }
    }

    public static class LyingLoader extends ChildLoader {
        private final int hash;

        public LyingLoader(int hash) {
            this.hash = hash;
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object other) {
            return true;
        }
    }

    public static class ChildAction {
        public static String read() {
            return AccessController.doPrivileged((PrivilegedAction<String>) () -> System.getenv("DORIS_HOME"));
        }
    }

    public static class Helper {
        public static String value() {
            return "lazy dependency";
        }
    }

    public static class StaticRead extends SecurityTestUdf {
        private static final String HOME = System.getenv("DORIS_HOME");
    }

    public static class StaticAssertion extends SecurityTestUdf {
        static {
            fail();
        }

        private static void fail() {
            throw new AssertionError("static initialization failed");
        }
    }

    public static class ConstructorRead extends SecurityTestUdf {
        public ConstructorRead() {
            System.getenv("DORIS_HOME");
        }
    }

    public static class PrepareRead extends SecurityTestUdf {
        @Override
        public void prepare() {
            System.getenv("DORIS_HOME");
        }
    }

    public static class HiveEcho extends org.apache.hadoop.hive.ql.exec.UDF {
        public String evaluate(String value) {
            checkContext(getClass());
            return value;
        }
    }

    public static class Aggregate {
        public static class State {
            public String operation = "value";
        }

        public State create() {
            checkContext(getClass());
            return new State();
        }

        public void add(State state, String operation) {
            checkContext(getClass());
            state.operation = operation;
            readEnvironment(state, "add");
        }

        public String getValue(State state) {
            checkContext(getClass());
            readEnvironment(state, "getValue");
            return state.operation;
        }

        public void serialize(State state, DataOutputStream out) throws IOException {
            checkContext(getClass());
            readEnvironment(state, "serialize");
            out.writeUTF(state.operation);
        }

        public void deserialize(State state, DataInputStream in) throws IOException {
            checkContext(getClass());
            state.operation = in.readUTF();
            readEnvironment(state, "deserialize");
        }

        public void merge(State state, State other) {
            checkContext(getClass());
            readEnvironment(other, "merge");
            state.operation = other.operation;
        }

        public void reset(State state) {
            checkContext(getClass());
            readEnvironment(state, "reset");
            state.operation = "value";
        }

        public void destroy(State state) {
            checkContext(getClass());
            readEnvironment(state, "destroy");
        }

        private void readEnvironment(State state, String callback) {
            if (callback.equals(state.operation)) {
                System.getenv("DORIS_HOME");
            }
        }
    }

    public static class CreateRead extends Aggregate {
        @Override
        public State create() {
            System.getenv("DORIS_HOME");
            return super.create();
        }
    }
}
