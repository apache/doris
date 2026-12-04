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
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.CompletableFuture;

/** Packaged into a separate user jar by UdfSecurityTest; no framework dependencies. */
@SuppressWarnings("removal")
public class SecurityTestUdf {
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
        switch (operation) {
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
                return Integer.toString(new ProcessBuilder("/bin/true").start().waitFor());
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

    public static class Helper {
        public static String value() {
            return "lazy dependency";
        }
    }

    public static class StaticRead extends SecurityTestUdf {
        private static final String HOME = System.getenv("DORIS_HOME");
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
