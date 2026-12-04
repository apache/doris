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

package org.apache.doris.filesystem.spi;

import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.foundation.property.ConnectorPropertiesUtils;
import org.apache.doris.foundation.property.ConnectorProperty;

import java.lang.reflect.Field;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Applies storage overrides using each provider's declared aliases, without copying alias tables. */
public final class StoragePropertyLayers {
    private StoragePropertyLayers() {
    }

    public static Map<String, String> overlay(Map<String, String> base, Map<String, String> overrides,
            List<StorageProperties> schemas) {
        Map<String, String> result = new LinkedHashMap<>(base);
        // Only Hadoop configuration passes through without a declared typed property.
        overrides.forEach((key, value) -> {
            if (key.startsWith("fs.") || key.startsWith("dfs.") || key.startsWith("hadoop.")
                    || key.startsWith("ipc.") || key.startsWith("hdfs.")) {
                result.put(key, value);
            }
        });
        for (StorageProperties schema : schemas) {
            for (Field field : ConnectorPropertiesUtils.getConnectorProperties(schema.getClass())) {
                String matched = ConnectorPropertiesUtils.getMatchedPropertyName(field, overrides);
                if (matched != null) {
                    String[] aliases = field.getAnnotation(ConnectorProperty.class).names();
                    // e.g. table s3.access-key must replace catalog AWS_ACCESS_KEY, irrespective of
                    // the binder's alias priority within a single configuration layer.
                    for (String alias : aliases) {
                        result.remove(alias);
                    }
                    result.put(aliases[0], overrides.get(matched));
                }
            }
        }
        return result;
    }
}
