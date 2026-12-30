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

package org.apache.doris.filesystem.hdfs.properties;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

/** Loads only XML resources provisioned beneath the operator's Hadoop configuration directory. */
public final class HdfsConfigFileLoader {

    private HdfsConfigFileLoader() {
    }

    static Map<String, String> load(String resourcesPath, boolean loadDefaults) {
        Map<String, String> result = new HashMap<>();
        if (StringUtils.isBlank(resourcesPath)) {
            return result;
        }
        String configDir = System.getProperty("doris.hadoop.config.dir");
        if (StringUtils.isBlank(configDir)) {
            throw new IllegalArgumentException("Hadoop configuration directory is not configured");
        }
        Configuration conf = new Configuration(loadDefaults);
        try {
            java.nio.file.Path root = Paths.get(configDir).toRealPath();
            String[] resources = resourcesPath.split(",");
            if (resources.length == 0) {
                throw new IllegalArgumentException("Expected a relative Hadoop XML resource");
            }
            for (String resource : resources) {
                java.nio.file.Path name = Paths.get(resource.trim());
                if (name.isAbsolute() || !name.toString().endsWith(".xml")) {
                    throw new IllegalArgumentException("Expected a relative Hadoop XML resource");
                }
                java.nio.file.Path file = root.resolve(name).toRealPath();
                if (!file.startsWith(root) || !Files.isRegularFile(file)) {
                    throw new IllegalArgumentException("Invalid Hadoop XML resource");
                }
                conf.addResource(new Path(file.toUri()));
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot resolve Hadoop XML resource in hadoop_config_dir", e);
        }
        for (Map.Entry<String, String> entry : conf) {
            result.put(entry.getKey(), entry.getValue());
        }
        return result;
    }
}
