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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Paths;

class HudiScannerAssemblyIT {
    @Test
    void addMetadataFieldsWithPackagedAvro() throws Exception {
        URL scanner = Paths.get(System.getProperty("scanner.jar")).toUri().toURL();
        // Keep Maven's standalone Avro jar out of the loader: it still has its original manifest.
        try (URLClassLoader loader = new URLClassLoader(new URL[] {scanner},
                ClassLoader.getSystemClassLoader().getParent())) {
            Class<?> schema = loader.loadClass("org.apache.avro.Schema");
            Class<?> parser = loader.loadClass("org.apache.avro.Schema$Parser");
            Object input = parser.getMethod("parse", String.class).invoke(parser.getConstructor().newInstance(),
                    "{\"type\":\"record\",\"name\":\"row\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}");

            Class<?> utils = loader.loadClass("org.apache.hudi.avro.HoodieAvroUtils");
            Object result = utils.getMethod("addMetadataFields", schema, boolean.class).invoke(null, input, false);
            Assertions.assertNotNull(schema.getMethod("getField", String.class).invoke(result, "_hoodie_commit_time"));
            Assertions.assertNotNull(schema.getMethod("getField", String.class).invoke(result, "id"));
            Assertions.assertEquals(System.getProperty("avro.version"), schema.getPackage().getImplementationVersion());
        }
    }
}
