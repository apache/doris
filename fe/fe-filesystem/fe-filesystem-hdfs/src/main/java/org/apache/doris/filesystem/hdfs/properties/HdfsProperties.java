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
import org.apache.doris.filesystem.hdfs.HdfsConfigBuilder;
import org.apache.doris.filesystem.properties.HadoopClientOptions;
import org.apache.doris.foundation.property.ConnectorProperty;
import org.apache.doris.foundation.property.NoPathTraversalValidator;

import com.google.common.collect.ImmutableSet;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.viewfs.ConfigUtil;
import org.apache.hadoop.fs.viewfs.Constants;
import org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.ViewDistributedFileSystem;

import java.net.URI;
import java.util.HashMap;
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

    // These provider options come from persisted configuration. Raw file statements filter
    // their own options before an authorized resource is merged.
    private static final Set<String> VIEWFS_SETTINGS = Set.of(
            Constants.CONFIG_VIEWFS_DEFAULT_MOUNT_TABLE_NAME_KEY,
            Constants.CONFIG_NESTED_MOUNT_POINT_SUPPORTED,
            Constants.CONFIG_VIEWFS_RENAME_STRATEGY,
            Constants.CONFIG_VIEWFS_ENABLE_INNER_CACHE,
            Constants.CONFIG_VIEWFS_MOUNT_LINKS_AS_SYMLINKS,
            Constants.CONFIG_VIEWFS_IGNORE_PORT_IN_MOUNT_TABLE_NAME,
            Constants.CONFIG_VIEWFS_TRASH_FORCE_INSIDE_MOUNT_POINT);
    private static final Map<String, Set<String>> HDFS_IMPLEMENTATIONS = Map.of(
            "fs.hdfs.impl", Set.of(DistributedFileSystem.class.getName(), ViewFileSystemOverloadScheme.class.getName(),
                    ViewDistributedFileSystem.class.getName()),
            "fs.viewfs.overload.scheme.target.hdfs.impl", Set.of(DistributedFileSystem.class.getName()));

    @ConnectorProperty(names = {"fs.defaultFS"}, required = false, description = "")
    private String fsDefaultFS = "";

    @ConnectorProperty(names = {"hadoop.config.resources"},
            required = false,
            validator = NoPathTraversalValidator.class,
            description = "The xml files of Hadoop configuration.")
    private String hadoopConfigResources = "";

    private String dfsNameServices = "";

    public HdfsProperties(Map<String, String> origProps) {
        super(origProps);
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
        if (StringUtils.isBlank(fsDefaultFS)) {
            this.fsDefaultFS = HdfsPropertiesUtils.extractDefaultFsFromUri(origProps, SUPPORT_SCHEMA);
        }
        initBackendConfigProperties();
        HdfsPropertiesUtils.checkHaConfig(backendConfigProperties);
    }

    private String viewFsTable(Configuration conf) {
        URI uri = HadoopClientOptions.fileSystemUri(origProps, conf.getTrimmed(HDFS_DEFAULT_FS_NAME));
        String defaultTable = ConfigUtil.getDefaultMountTableName(conf);
        if (uri == null) {
            return defaultTable;
        }
        boolean overload = "hdfs".equalsIgnoreCase(uri.getScheme());
        if (overload) {
            String impl = conf.getTrimmed("fs.hdfs.impl");
            if (!ViewFileSystemOverloadScheme.class.getName().equals(impl)
                    && !ViewDistributedFileSystem.class.getName().equals(impl)) {
                return defaultTable;
            }
            if (uri.getAuthority() == null) {
                // HdfsPropertiesUtils qualifies hdfs:/// with the HA nameservice.
                return StringUtils.defaultIfEmpty(conf.getTrimmed("dfs.nameservices"), defaultTable);
            }
        }
        // Hadoop uses the decoded authority. The two HDFS overloads ignore ports by default.
        if (uri.getPort() != -1 && conf.getBoolean(Constants.CONFIG_VIEWFS_IGNORE_PORT_IN_MOUNT_TABLE_NAME, overload)) {
            return uri.getHost();
        }
        return StringUtils.defaultIfEmpty(uri.getAuthority(), defaultTable);
    }

    private static boolean isHdfsProviderOption(String key, String value) {
        Set<String> implementations = HDFS_IMPLEMENTATIONS.get(key);
        if (implementations != null) {
            if (!implementations.contains(StringUtils.trimToEmpty(value))) {
                throw new IllegalArgumentException("Unsupported filesystem implementation for property: " + key);
            }
            return true;
        }
        return VIEWFS_SETTINGS.contains(key) || HadoopClientOptions.isHdfsOption(key, value);
    }

    private void initBackendConfigProperties() {
        Map<String, String> props = loadConfigFromFile(hadoopConfigResources);
        Map<String, String> mounts = new HashMap<>();
        origProps.forEach((key, value) -> {
            if (HadoopClientOptions.isViewFsMountKey(key)) {
                mounts.put(key, value);
            } else if (isHdfsProviderOption(key, value)) {
                props.put(key, value);
            }
        });
        if (StringUtils.isNotBlank(fsDefaultFS)) {
            props.put(HDFS_DEFAULT_FS_NAME, fsDefaultFS);
        }
        applyAuthBackendConfig(props);
        if (!mounts.isEmpty()) {
            // Resolve substitutions against the same overrides as DFSFileSystem. Keep the
            // original XML expressions and mount values in the configuration sent to the BE.
            String table = viewFsTable(HdfsConfigBuilder.build(props));
            mounts.forEach((key, value) -> {
                if (HadoopClientOptions.isHdfsOption(key, value, table)) {
                    props.put(key, value);
                }
            });
        }
        this.dfsNameServices = props.getOrDefault("dfs.nameservices", "");
        if (StringUtils.isBlank(fsDefaultFS)) {
            this.fsDefaultFS = props.getOrDefault(HDFS_DEFAULT_FS_NAME, "");
        }
        this.backendConfigProperties = props;
    }
}
