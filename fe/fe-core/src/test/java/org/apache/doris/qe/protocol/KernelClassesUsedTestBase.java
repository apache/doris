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

import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.spi.ToolProvider;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Pins what the module of a client protocol uses of the kernel, which is fe-core.
 *
 * <p>fe-core declares no API: such a module can use each of its public classes, and one more import does not stand out
 * in a review. So kernel-classes-used.txt of the module lists the classes in use, and a change of this set has to
 * change the file.
 */
public abstract class KernelClassesUsedTestBase {
    private static final Path KERNEL = locationOf(ConnectContext.class);
    /** A line of jdeps: a class, and a class that it uses. The group is the top-level class of the latter. */
    private static final Pattern USE = Pattern.compile("(?m)^ +\\S+ +-> (org\\.apache\\.doris\\.[^\\s$]+)");

    private final Class<?> classOfTheModule;
    private final Path module;

    protected KernelClassesUsedTestBase(Class<?> classOfTheModule) {
        this.classOfTheModule = classOfTheModule;
        module = locationOf(classOfTheModule);
    }

    @Test
    public void testTheKernelClassesInUseAreTheListedOnes() throws Exception {
        StringWriter dependencies = new StringWriter();
        PrintWriter out = new PrintWriter(dependencies);
        int exitCode = ToolProvider.findFirst("jdeps").orElseThrow()
                .run(out, out, "-verbose:class", module.toString());
        Assertions.assertEquals(0, exitCode, dependencies.toString());

        Set<String> used = new TreeSet<>();
        Matcher use = USE.matcher(dependencies.toString());
        while (use.find()) {
            // The modules below fe-core, such as fe-common, are for everyone to use.
            if (locationOf(Class.forName(use.group(1), false, getClass().getClassLoader())).equals(KERNEL)) {
                used.add(use.group(1));
            }
        }
        Set<String> listed;
        try (InputStream in = getClass().getResourceAsStream("/kernel-classes-used.txt")) {
            listed = new String(in.readAllBytes(), StandardCharsets.UTF_8).lines()
                    .filter(line -> !line.startsWith("#")).collect(Collectors.toCollection(TreeSet::new));
        }

        String added = String.join("\n", Sets.difference(used, listed));
        String removed = String.join("\n", Sets.difference(listed, used));
        Assertions.assertTrue(added.isEmpty(), "This module uses more classes of fe-core. If it can do without them,"
                + " for example through org.apache.doris.qe.protocol, that is better. If not, add them to"
                + " src/test/resources/kernel-classes-used.txt:\n" + added + "\n");
        Assertions.assertTrue(removed.isEmpty(), "This module no longer uses these classes of fe-core. Remove them from"
                + " src/test/resources/kernel-classes-used.txt:\n" + removed + "\n");
    }

    // Two jars with the same package reach each other's package-private members, which no import shows.
    @Test
    public void testThisModuleSharesNoPackageWithTheKernel() throws Exception {
        Set<String> packages = packagesIn(module);
        Assertions.assertTrue(packages.contains(classOfTheModule.getPackageName().replace('.', '/')), packages.toString());
        Assertions.assertEquals(Set.of(), Sets.intersection(packages, packagesIn(KERNEL)));
    }

    /** The directory or the jar that a class is loaded from. */
    private static Path locationOf(Class<?> type) {
        try {
            return Paths.get(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Set<String> packagesIn(Path location) throws IOException {
        if (!Files.isDirectory(location)) {
            try (FileSystem jar = FileSystems.newFileSystem(location)) {
                return packagesIn(jar.getPath("/"));
            }
        }
        try (Stream<Path> files = Files.walk(location)) {
            return files.filter(file -> file.toString().endsWith(".class"))
                    .map(file -> location.relativize(file.getParent()).toString())
                    .collect(Collectors.toSet());
        }
    }
}
