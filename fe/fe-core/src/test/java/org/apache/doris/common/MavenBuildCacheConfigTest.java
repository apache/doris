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
import org.w3c.dom.Document;
import org.w3c.dom.NodeList;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.xml.parsers.DocumentBuilderFactory;

/**
 * The Maven build cache restores a module whose key did not change. fe/.mvn/maven-build-cache-config.xml has
 * to put the POM of every module and of all its parents into that key. Otherwise, after an upgrade of a library
 * that a module only gets through another one, the build restores the old package, with the old jar inside, and
 * is still green.
 *
 * <p>The configuration names the POMs by paths relative to the module, and the cache skips a path that does not
 * exist. So nothing but this test notices a module that is nested deeper than the paths reach.
 */
public class MavenBuildCacheConfigTest {

    private static final String CONFIG = ".mvn/maven-build-cache-config.xml";

    @Test
    public void everyModuleHasItsPomAndAllParentPomsInTheCacheKey() throws Exception {
        Path fe = feDirectory();
        List<String> includes = texts(fe.resolve(CONFIG), "include");
        List<Path> modules = new ArrayList<>();
        collectModules(fe, modules);
        Assertions.assertTrue(modules.contains(fe.resolve("fe-core")), "fe-core is not in " + modules);

        List<String> missing = new ArrayList<>();
        for (Path module : modules) {
            Set<Path> inputs = includes.stream()
                    .map(include -> module.resolve(include).normalize())
                    .collect(Collectors.toSet());
            for (Path dir = module; dir.startsWith(fe); dir = dir.getParent()) {
                if (!inputs.contains(dir.resolve("pom.xml"))) {
                    missing.add(fe.relativize(module) + " lacks " + module.relativize(dir.resolve("pom.xml")));
                }
            }
        }
        Assertions.assertEquals(List.of(), missing, "add the paths to <includes> in fe/" + CONFIG);
    }

    private static void collectModules(Path parent, List<Path> modules) throws Exception {
        for (String name : texts(parent.resolve("pom.xml"), "module")) {
            Path module = parent.resolve(name).normalize();
            modules.add(module);
            collectModules(module, modules);
        }
    }

    private static List<String> texts(Path xml, String tag) throws Exception {
        Document document = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(xml.toFile());
        NodeList nodes = document.getElementsByTagName(tag);
        List<String> texts = new ArrayList<>();
        for (int i = 0; i < nodes.getLength(); i++) {
            texts.add(nodes.item(i).getTextContent().trim());
        }
        return texts;
    }

    /** Walks up from the working directory, which surefire sets to the module. */
    private static Path feDirectory() {
        Path dir = Path.of("").toAbsolutePath();
        while (!Files.isRegularFile(dir.resolve(CONFIG))) {
            dir = dir.getParent();
        }
        return dir;
    }
}
