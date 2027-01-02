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

package org.apache.doris.filesystem.obs;

import com.obs.services.internal.security.SecurityKey;
import com.obs.services.internal.utils.JSONChange;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

/**
 * Checks what is in the repackaged jar. A successful build doesn't show that the old libraries are gone: an
 * update of Huawei's jar, for example, might bring them in under another package name.
 */
public class EsdkObsJavaBundleShadeTest {
    /** Package of each replaced library, and the package it has in Huawei's jar. */
    private static final Map<String, String> RELOCATIONS = Map.of(
            "com/fasterxml/jackson/", "shade/fasterxml/jackson/",
            "okhttp3/", "shade/okhttp3/",
            "okio/", "shade/okio/",
            "kotlin/", "shade/kotlin/");

    private final Map<String, Long> repackaged = classesIn(System.getProperty("repackaged.jar"));

    @Test
    public void huaweiClassesAreUnchanged() {
        Map<String, Long> expected = classesIn(System.getProperty("huawei.jar"));
        expected.keySet().removeIf(EsdkObsJavaBundleShadeTest::isReplaced);
        Map<String, Long> actual = new TreeMap<>(repackaged);
        actual.keySet().removeIf(EsdkObsJavaBundleShadeTest::isReplaced);
        assertSame(expected.entrySet(), actual.entrySet());
    }

    @Test
    public void librariesAreTheDeclaredOnes() {
        Set<String> expected = new TreeSet<>();
        for (String jar : System.getProperty("library.jars").split(File.pathSeparator)) {
            for (String name : classesIn(jar).keySet()) {
                RELOCATIONS.forEach((from, to) -> {
                    if (name.startsWith(from)) {
                        expected.add(to + name.substring(from.length()));
                    }
                });
            }
        }
        Set<String> actual = new TreeSet<>(repackaged.keySet());
        actual.removeIf(name -> !isReplaced(name));
        assertSame(expected, actual);
        for (String name : List.of("/ObjectMapper.class", "/OkHttpClient.class", "/okio/Buffer.class")) {
            Assertions.assertEquals(1, repackaged.keySet().stream().filter(n -> n.endsWith(name)).count(), name);
        }
    }

    /** Vulnerability scanners recognize the libraries inside a jar by these files. */
    @Test
    public void metadataNamesTheDeclaredVersions() throws IOException {
        Map<String, String> versions = new TreeMap<>();
        try (ZipFile jar = new ZipFile(System.getProperty("repackaged.jar"))) {
            for (ZipEntry entry : Collections.list(jar.entries())) {
                if (entry.getName().endsWith("/pom.properties")) {
                    Properties properties = new Properties();
                    properties.load(jar.getInputStream(entry));
                    versions.put(properties.getProperty("artifactId"), properties.getProperty("version"));
                }
            }
        }
        Assertions.assertEquals(System.getProperty("jackson.version"), versions.get("jackson-core"));
        Assertions.assertEquals(System.getProperty("jackson.version"), versions.get("jackson-databind"));
        Assertions.assertEquals(System.getProperty("okhttp.version"), versions.get("okhttp"));
        Assertions.assertEquals(System.getProperty("okio.version"), versions.get("okio-jvm"));
        Assertions.assertEquals(System.getProperty("kotlin.version"), versions.get("kotlin-stdlib"));
        Assertions.assertFalse(versions.containsKey("okio"), versions.toString());
    }

    /** The SDK uses the Jackson inside the jar to read the temporary keys of a cloud server. */
    @Test
    public void readsTemporaryKeys() {
        SecurityKey key = (SecurityKey) JSONChange.jsonToObj(new SecurityKey(), "{\"credential\":"
                + "{\"access\":\"ak\",\"secret\":\"sk\",\"securitytoken\":\"token\",\"unknown\":[1]}}");
        Assertions.assertEquals("ak", key.getBean().getAccessKey());
        Assertions.assertEquals("sk", key.getBean().getSecretKey());
        Assertions.assertEquals("token", key.getBean().getSecurityToken());
    }

    private static boolean isReplaced(String name) {
        return RELOCATIONS.values().stream().anyMatch(name::startsWith)
                // Annotations of the old Kotlin.
                || name.startsWith("shade/intellij/") || name.startsWith("shade/jetbrains/");
    }

    /** Names only what differs. Each set has hundreds of elements. */
    private static <T> void assertSame(Set<T> expected, Set<T> actual) {
        Set<T> missing = new HashSet<>(expected);
        missing.removeAll(actual);
        Set<T> unexpected = new HashSet<>(actual);
        unexpected.removeAll(expected);
        Assertions.assertEquals(Set.of(), missing, "missing");
        Assertions.assertEquals(Set.of(), unexpected, "unexpected");
    }

    /** The class files of a jar with their checksums, without the variants for newer Java versions. */
    private static Map<String, Long> classesIn(String path) {
        Map<String, Long> classes = new TreeMap<>();
        try (ZipFile jar = new ZipFile(path)) {
            for (ZipEntry entry : Collections.list(jar.entries())) {
                String name = entry.getName();
                if (name.endsWith(".class") && !name.startsWith("META-INF/") && !name.equals("module-info.class")) {
                    classes.put(name, entry.getCrc());
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + path, e);
        }
        return classes;
    }
}
