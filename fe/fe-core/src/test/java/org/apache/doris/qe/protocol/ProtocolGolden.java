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

package org.apache.doris.qe.protocol;

import org.junit.jupiter.api.Assertions;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Compares recorded protocol traffic, rendered as text, with a checked-in golden file.
 *
 * <p>Run with -Ddoris.protocol.golden.regenerate=true to rewrite the golden files from the current
 * behavior. Every rewritten byte is a behavior change that has to be justified in review, which is
 * the whole point of the file: the session and result layers are being refactored protocol by
 * protocol, and these bytes are the contract that must not move while they are.
 */
public final class ProtocolGolden {
    public static final String REGENERATE_PROPERTY = "doris.protocol.golden.regenerate";

    private static final String GOLDEN_DIR = "src/test/resources/protocol-golden";

    private ProtocolGolden() {
    }

    /**
     * Compare the rendered traffic with the golden file of that name, or rewrite it when
     * regeneration is requested.
     */
    public static void verify(String goldenName, String actual) throws IOException {
        Path golden = resolve(goldenName);
        if (Boolean.getBoolean(REGENERATE_PROPERTY)) {
            Files.createDirectories(golden.getParent());
            Files.write(golden, actual.getBytes(StandardCharsets.UTF_8));
            System.out.println("regenerated golden file " + golden.toAbsolutePath());
            return;
        }
        Assertions.assertTrue(Files.exists(golden),
                "golden file " + golden.toAbsolutePath() + " is missing, regenerate it with -D"
                        + REGENERATE_PROPERTY + "=true");
        String expected = new String(Files.readAllBytes(golden), StandardCharsets.UTF_8);
        if (expected.equals(actual)) {
            return;
        }
        Path dump = Paths.get("target", "protocol-golden", goldenName);
        Files.createDirectories(dump.getParent());
        Files.write(dump, actual.getBytes(StandardCharsets.UTF_8));
        Assertions.fail("protocol golden " + goldenName + " changed. " + firstDifference(expected, actual)
                + "\nEvery difference is a change in what a client receives, not a test artifact."
                + " The current traffic was written to " + dump.toAbsolutePath()
                + "; copy it over " + GOLDEN_DIR + "/" + goldenName
                + " (or rerun with -D" + REGENERATE_PROPERTY + "=true) once every changed byte is"
                + " explained and intended.");
    }

    static Path resolve(String goldenName) throws IOException {
        Path fromModule = Paths.get(GOLDEN_DIR, goldenName);
        if (Files.isDirectory(fromModule.getParent())) {
            return fromModule;
        }
        // Surefire runs with the module directory as the working directory, but an IDE may use the
        // repository root instead.
        try (DirectoryStream<Path> modules = Files.newDirectoryStream(Paths.get("fe"), "fe-*")) {
            for (Path module : modules) {
                Path golden = module.resolve(fromModule);
                if (Files.exists(golden)) {
                    return golden;
                }
            }
        }
        return fromModule;
    }

    private static String firstDifference(String expected, String actual) {
        String[] expectedLines = expected.split("\n", -1);
        String[] actualLines = actual.split("\n", -1);
        for (int i = 0; i < Math.max(expectedLines.length, actualLines.length); i++) {
            String expectedLine = i < expectedLines.length ? expectedLines[i] : "<end of file>";
            String actualLine = i < actualLines.length ? actualLines[i] : "<end of file>";
            if (!expectedLine.equals(actualLine)) {
                return "First difference at line " + (i + 1) + ":\n  golden: " + expectedLine
                        + "\n  actual: " + actualLine;
            }
        }
        return "Files differ but no differing line was found.";
    }
}
