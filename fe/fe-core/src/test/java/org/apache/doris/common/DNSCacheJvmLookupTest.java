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

package org.apache.doris.common;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * DNSCache against the JVM's own lookup cache, which caches an answer for 30 seconds and a failure for 10.
 * The JVM fixes its name service at startup, so the scenario runs in a JVM started the way start_fe.sh starts
 * FE (JDK 17, --add-opens=java.base/java.net=ALL-UNNAMED) and resolving from a hosts file it rewrites.
 */
public class DNSCacheJvmLookupTest {

    @Test
    public void testLiteralsNewIpAndFailedLookup(@TempDir Path dir) throws Exception {
        Path hosts = dir.resolve("hosts");
        Path output = dir.resolve("output");
        Process process = new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.net=ALL-UNNAMED",
                "-Djdk.net.hosts.file=" + hosts,
                "-cp", System.getProperty("java.class.path"),
                DNSCacheJvmLookupProbe.class.getName(), hosts.toString())
                .redirectErrorStream(true)
                .redirectOutput(output.toFile())
                .start();
        boolean exited = process.waitFor(60, TimeUnit.SECONDS);
        if (!exited) {
            process.destroyForcibly();
        }
        String log = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
        Assertions.assertTrue(exited, log);
        Assertions.assertEquals(0, process.exitValue(), log);
        List<String> steps = new BufferedReader(new StringReader(log)).lines()
                .filter(line -> line.startsWith("PROBE ")).collect(Collectors.toList());
        Assertions.assertEquals(Arrays.asList(
                "PROBE first 10.0.0.1 10.0.0.1",
                // IP literals are parsed, not looked up in the hosts file.
                "PROBE literals 10.0.0.1 0:0:0:0:0:0:0:1",
                // The JVM still answers with the old IP from its cache.
                "PROBE moved 10.0.0.1",
                // DNSCache sees the new IP, and the JVM drops its old answer for connections that dial by name.
                "PROBE refreshed 10.0.0.2 10.0.0.2",
                // A failed lookup keeps the cached IP and leaves the JVM's valid answer in place.
                "PROBE failed 10.0.0.2 10.0.0.2"), steps, log);
    }
}
