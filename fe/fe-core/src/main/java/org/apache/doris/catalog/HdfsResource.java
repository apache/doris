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

package org.apache.doris.catalog;

import org.apache.doris.common.DdlException;
import org.apache.doris.common.proc.BaseProcResult;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.rpc.HdfsParams;
import org.apache.doris.thrift.THdfsParams;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

/**
 * HDFS resource
 * <p>
 * Syntax:
 * CREATE RESOURCE "remote_hdfs"
 * PROPERTIES
 * (
 * "type" = "hdfs",
 * "fs.defaultFS" = "hdfs://10.220.147.151:8020",
 * "hadoop.username" = "root"
 * );
 */
public class HdfsResource extends Resource {
    public static final String HADOOP_FS_PREFIX = "dfs.";
    public static String HADOOP_FS_NAME = "fs.defaultFS";
    public static String HADOOP_FS_ROOT_PATH = "root_path";
    public static String HADOOP_SHORT_CIRCUIT = "dfs.client.read.shortcircuit";
    public static String HADOOP_SOCKET_PATH = "dfs.domain.socket.path";
    public static String DSF_NAMESERVICES = "dfs.nameservices";
    public static final String HDFS_PREFIX = "hdfs:";
    public static final String HDFS_FILE_PREFIX = "hdfs://";

    @SerializedName(value = "properties")
    private Map<String, String> properties;

    public HdfsResource() {
        super();
    }

    public HdfsResource(String name) {
        super(name, Resource.ResourceType.HDFS);
        properties = Maps.newHashMap();
    }

    @Override
    public void modifyProperties(Map<String, String> properties) throws DdlException {
        for (Map.Entry<String, String> kv : properties.entrySet()) {
            replaceIfEffectiveValue(this.properties, kv.getKey(), kv.getValue());
        }
        super.modifyProperties(properties);
    }

    @Override
    protected void setProperties(ImmutableMap<String, String> newProperties) throws DdlException {
        // XML may supply the socket path and the flag. Resolve the pair after merging SQL and XML.
        this.properties = Maps.newHashMap(newProperties);
        if (StringUtils.isBlank(properties.get("hadoop.config.resources")) && !enableShortCircuitRead(properties)) {
            this.properties.put(HADOOP_SHORT_CIRCUIT, "false");
        }
    }

    @Override
    public Map<String, String> getCopiedProperties() {
        return Maps.newHashMap(properties);
    }

    @Override
    protected void getProcNodeData(BaseProcResult result) {
        String lowerCaseType = type.name().toLowerCase();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            result.addRow(Lists.newArrayList(name, lowerCaseType, entry.getKey(), entry.getValue()));
        }
    }

    public static boolean enableShortCircuitRead(Map<String, String> properties) {
        return "true".equalsIgnoreCase(properties.getOrDefault(HADOOP_SHORT_CIRCUIT, "false"))
                    && properties.containsKey(HADOOP_SOCKET_PATH);
    }

    /** Resolve FE-only XML after releasing the resource lock. Leave BE-local socket settings intact. */
    public static THdfsParams storagePolicyParams(Map<String, String> snapshot) {
        if (StringUtils.isNotBlank(snapshot.get("hadoop.config.resources"))) {
            // Older resources could store a socket path inline. Only an operator's XML may
            // supply its replacement. Otherwise let a fresh backend connect over TCP.
            boolean inlineSocket = snapshot.remove(HADOOP_SOCKET_PATH) != null;
            snapshot.putAll(StorageAdapter.hdfsStoragePolicyOverrides(snapshot));
            if (!snapshot.containsKey(HADOOP_SOCKET_PATH)
                    && !snapshot.containsKey("dfs.client.use.legacy.blockreader.local")) {
                if (inlineSocket) {
                    snapshot.put(HADOOP_SHORT_CIRCUIT, "false");
                } else {
                    // A lone true breaks fresh clients without a socket. Keep the BE's own
                    // short-circuit configuration unless the resource explicitly disables it.
                    snapshot.remove(HADOOP_SHORT_CIRCUIT, "true");
                }
            }
        }
        return generateHdfsParam(snapshot);
    }

    // Will be removed after BE unified storage params
    public static THdfsParams generateHdfsParam(Map<String, String> properties) {
        return HdfsParams.fromProperties(properties);
    }
}
