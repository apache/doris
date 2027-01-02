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

package org.apache.doris.filesystem.hdfs;

import org.apache.doris.filesystem.hdfs.properties.HdfsCompatibleProperties;
import org.apache.doris.filesystem.spi.FileSystemProvider;

import org.apache.hadoop.conf.Configuration;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** All Hadoop providers keep operator XML separate from the SQL inputs they validate. */
public interface HdfsCompatibleProvider<P extends HdfsCompatibleProperties> extends FileSystemProvider<P> {
    P newProperties(Map<String, String> properties, String destination);

    @Override
    default P bind(Map<String, String> properties) {
        return bindForExport(properties, null);
    }

    @Override
    default P bindForExport(Map<String, String> properties, String destination) {
        P bound = newProperties(properties, destination);
        bound.initNormalizeAndCheckProps();
        return bound;
    }

    @Override
    default Map<String, String> storagePolicyOverrides(Map<String, String> resource) {
        Map<String, String> clientProperties = newProperties(resource, null).storagePolicyConfig();
        // The task does not send the XML variables referenced by these flags. Resolve booleans
        // with Hadoop, but leave socket path variables for the process that opens the socket.
        String enabled = "dfs.client.read.shortcircuit";
        if (!clientProperties.containsKey(enabled)) {
            return Map.of();
        }
        Configuration config = HdfsConfigBuilder.build(clientProperties);
        if (!config.getBoolean(enabled, false)) {
            return Map.of(enabled, "false");
        }
        Map<String, String> overrides = new HashMap<>();
        overrides.put(enabled, "true");
        String socket = clientProperties.get("dfs.domain.socket.path");
        if (socket != null && !socket.isBlank()) {
            overrides.put("dfs.domain.socket.path", socket);
        }
        String legacy = "dfs.client.use.legacy.blockreader.local";
        if (config.getBoolean(legacy, false)) {
            overrides.put(legacy, "true");
        }
        return overrides;
    }

    @Override
    default P rebindForExport(Map<String, String> properties, String destination, P original) {
        P bound = newProperties(properties, destination);
        bound.initForExport(original);
        return bound;
    }

    @Override
    default P bindForCatalog(Map<String, String> properties, Set<String> inheritedKeys) {
        // Only this private copy can lose retired names. Never mutate persisted catalog metadata.
        P bound = newProperties(new HashMap<>(properties), null);
        bound.initForCatalog(inheritedKeys);
        return bound;
    }
}
