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

package org.apache.doris.hudi;

import org.apache.doris.common.classloader.JniScannerClassLoader;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Paths;
import java.util.Collections;

class HudiScannerAssemblyIT {
    @Test
    void addMetadataFieldsWithPackagedAvro() throws Exception {
        try (URLClassLoader loader = scannerLoader(ClassLoader.getSystemClassLoader().getParent())) {
            assertMetadataFields(loader, loader);
        }
    }

    @Test
    void addMetadataFieldsWithPreloadedAvro() throws Exception {
        URL preload = Paths.get(System.getProperty("preload.jar")).toUri().toURL();
        // BE loads the shared JAR first. Keep Maven's standalone Avro out of both loaders.
        try (URLClassLoader parent = new URLClassLoader(new URL[] {preload},
                ClassLoader.getSystemClassLoader().getParent());
                URLClassLoader loader = scannerLoader(parent)) {
            assertMetadataFields(loader, parent);
        }
    }

    private static JniScannerClassLoader scannerLoader(ClassLoader parent) throws MalformedURLException {
        URL scanner = Paths.get(System.getProperty("scanner.jar")).toUri().toURL();
        return new JniScannerClassLoader("hadoop-hudi-scanner", Collections.singletonList(scanner), parent);
    }

    private static void assertMetadataFields(ClassLoader loader, ClassLoader avroLoader) throws Exception {
        Class<?> schema = loader.loadClass("org.apache.avro.Schema");
        Assertions.assertSame(avroLoader, schema.getClassLoader());
        Class<?> parser = loader.loadClass("org.apache.avro.Schema$Parser");
        Object input = parser.getMethod("parse", String.class).invoke(parser.getConstructor().newInstance(),
                "{\"type\":\"record\",\"name\":\"row\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}");

        Class<?> utils = loader.loadClass("org.apache.hudi.avro.HoodieAvroUtils");
        Assertions.assertSame(loader, utils.getClassLoader());
        Object result = utils.getMethod("addMetadataFields", schema, boolean.class).invoke(null, input, false);
        Assertions.assertNotNull(schema.getMethod("getField", String.class).invoke(result, "_hoodie_commit_time"));
        Assertions.assertNotNull(schema.getMethod("getField", String.class).invoke(result, "id"));
        Assertions.assertEquals(System.getProperty("avro.version"), schema.getPackage().getImplementationVersion());
    }
}
