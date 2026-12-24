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

import org.apache.doris.filesystem.FileSystemType;
import org.apache.doris.foundation.property.ConnectorProperty;
import org.apache.doris.foundation.property.NoPathTraversalValidator;

import com.google.common.collect.ImmutableSet;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Plain HDFS storage properties for fe-filesystem.
 *
 * <p>Self-contained port of the kernel {@code HdfsProperties} chain, sitting on the shared
 * {@link HdfsCompatibleProperties} base. It binds {@code @ConnectorProperty} fields via
 * fe-foundation, translates the typed authentication parameters into Hadoop configuration keys,
 * loads xml resources, and injects defaults — with zero fe-core / fe-common dependency.</p>
 */
public class HdfsProperties extends HdfsCompatibleProperties {

    private static final Set<String> SUPPORT_SCHEMA = ImmutableSet.of("hdfs", "viewfs");

    @ConnectorProperty(names = {"fs.defaultFS"}, required = false, description = "")
    private String fsDefaultFS = "";

    @ConnectorProperty(names = {"hadoop.config.resources"},
            required = false,
            validator = NoPathTraversalValidator.class,
            description = "The xml files of Hadoop configuration.")
    private String hadoopConfigResources = "";

    private String dfsNameServices = "";

    private final String exportPath;

    public HdfsProperties(Map<String, String> origProps) {
        this(origProps, null);
    }

    public HdfsProperties(Map<String, String> origProps, String exportPath) {
        super(origProps);
        this.exportPath = exportPath;
    }

    @Override
    public String providerName() {
        return "HDFS";
    }

    @Override
    public FileSystemType type() {
        return FileSystemType.HDFS;
    }

    @Override
    public Set<String> getSupportedSchemes() {
        return SUPPORT_SCHEMA;
    }

    @Override
    public String validateAndNormalizeUri(String uri) {
        return HdfsPropertiesUtils.convertUrlToFilePath(uri, dfsNameServices, fsDefaultFS, SUPPORT_SCHEMA);
    }

    @Override
    public String validateAndGetUri(Map<String, String> loadProperties) {
        try {
            return HdfsPropertiesUtils.validateAndGetUri(loadProperties, dfsNameServices, fsDefaultFS,
                    SUPPORT_SCHEMA);
        } catch (UserException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    @Override
    protected void doInitNormalizeAndCheckProps() {
        Map<String, String> props = loadHadoopConfig(hadoopConfigResources, exportPath);
        if (StringUtils.isBlank(fsDefaultFS)) {
            this.fsDefaultFS = HdfsPropertiesUtils.extractDefaultFsFromUri(origProps, SUPPORT_SCHEMA);
            // A named site default takes precedence over an unnamed mount. Hadoop's built-in
            // file:/// default is not a ViewFS configuration.
            if ("viewfs:///".equalsIgnoreCase(fsDefaultFS)
                    && StringUtils.startsWithIgnoreCase(props.get(HDFS_DEFAULT_FS_NAME), "viewfs:")) {
                this.fsDefaultFS = props.get(HDFS_DEFAULT_FS_NAME);
            }
        }
        if (StringUtils.isNotBlank(fsDefaultFS)) {
            props.put(HDFS_DEFAULT_FS_NAME, fsDefaultFS);
        }
        applyAuthBackendConfig(props);
        if (StringUtils.isNotBlank(hadoopConfigResources)
                && props.containsKey(HdfsClientConfigKeys.Read.ShortCircuit.KEY)) {
            resolveShortCircuitRead(props);
        }
        this.dfsNameServices = props.getOrDefault("dfs.nameservices", "");
        if (StringUtils.isBlank(fsDefaultFS)) {
            this.fsDefaultFS = props.getOrDefault(HDFS_DEFAULT_FS_NAME, "");
        }
        HdfsPropertiesUtils.checkHaConfig(props);
        this.backendConfigProperties = props;
    }

    private static void resolveShortCircuitRead(Map<String, String> props) {
        // Hadoop iterates raw XML values. Expand only the reader settings after applying SQL overrides.
        Configuration merged = new Configuration(false);
        props.forEach(merged::set);
        String flag = HdfsClientConfigKeys.Read.ShortCircuit.KEY;
        String legacy = HdfsClientConfigKeys.DFS_CLIENT_USE_LEGACY_BLOCKREADERLOCAL;
        String socket = HdfsClientConfigKeys.DFS_DOMAIN_SOCKET_PATH_KEY;
        for (String key : List.of(flag, legacy, socket)) {
            props.computeIfPresent(key, (name, value) -> merged.getTrimmed(name));
        }
        // Only the modern short-circuit reader requires a domain socket.
        if (Boolean.parseBoolean(props.get(flag)) && !Boolean.parseBoolean(props.get(legacy))
                && StringUtils.isBlank(props.get(socket))) {
            props.put(flag, "false");
        }
    }
}
