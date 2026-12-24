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

package org.apache.doris.cloud.common.util;

import org.apache.doris.cloud.proto.Cloud;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Strips cloud_unique_id node credentials from cloud protobufs before writing them to logs.
 */
public final class CloudLogSanitizer {

    private static final String[] SENSITIVE_CLUSTER_PROPERTY_KEYS = {
        "cloud_unique_id", "cloud_unique_ids", "cloudUniqueId", "cloudUniqueIds"
    };

    private CloudLogSanitizer() {
    }

    public static Cloud.NodeInfoPB sanitize(Cloud.NodeInfoPB node) {
        if (node == null) {
            return null;
        }
        return sanitizeBuilder(node.toBuilder()).build();
    }

    public static List<Cloud.NodeInfoPB> sanitizeNodes(List<Cloud.NodeInfoPB> nodes) {
        if (nodes == null) {
            return null;
        }
        List<Cloud.NodeInfoPB> result = new ArrayList<>(nodes.size());
        for (Cloud.NodeInfoPB node : nodes) {
            result.add(sanitize(node));
        }
        return result;
    }

    public static Cloud.ClusterPB sanitize(Cloud.ClusterPB cluster) {
        if (cluster == null) {
            return null;
        }
        return sanitizeBuilder(cluster.toBuilder()).build();
    }

    public static Map<String, Cloud.ClusterPB> sanitizeClusters(Map<String, Cloud.ClusterPB> clusters) {
        if (clusters == null) {
            return null;
        }
        Map<String, Cloud.ClusterPB> result = new LinkedHashMap<>(clusters.size());
        for (Map.Entry<String, Cloud.ClusterPB> entry : clusters.entrySet()) {
            result.put(entry.getKey(), sanitize(entry.getValue()));
        }
        return result;
    }

    public static Cloud.GetClusterResponse sanitize(Cloud.GetClusterResponse response) {
        if (response == null) {
            return null;
        }
        Cloud.GetClusterResponse.Builder builder = response.toBuilder();
        for (int i = 0; i < builder.getClusterCount(); i++) {
            sanitizeBuilder(builder.getClusterBuilder(i));
        }
        return builder.build();
    }

    public static Cloud.GetInstanceRequest sanitize(Cloud.GetInstanceRequest request) {
        if (request == null) {
            return null;
        }
        return request.toBuilder().clearCloudUniqueId().build();
    }

    public static Cloud.GetInstanceResponse sanitize(Cloud.GetInstanceResponse response) {
        if (response == null) {
            return null;
        }
        if (!response.hasInstance()) {
            return response;
        }
        Cloud.GetInstanceResponse.Builder builder = response.toBuilder();
        Cloud.InstanceInfoPB.Builder instanceBuilder = builder.getInstanceBuilder();
        for (int i = 0; i < instanceBuilder.getClustersCount(); i++) {
            sanitizeBuilder(instanceBuilder.getClustersBuilder(i));
        }
        return builder.build();
    }

    public static Cloud.AlterClusterRequest sanitize(Cloud.AlterClusterRequest request) {
        if (request == null) {
            return null;
        }
        Cloud.AlterClusterRequest.Builder builder = request.toBuilder().clearCloudUniqueId();
        if (builder.hasCluster()) {
            sanitizeBuilder(builder.getClusterBuilder());
        }
        return builder.build();
    }

    public static Cloud.GetDeleteBitmapUpdateLockRequest sanitize(Cloud.GetDeleteBitmapUpdateLockRequest request) {
        if (request == null) {
            return null;
        }
        return request.toBuilder().clearCloudUniqueId().build();
    }

    public static Cloud.RemoveDeleteBitmapUpdateLockRequest sanitize(
            Cloud.RemoveDeleteBitmapUpdateLockRequest request) {
        if (request == null) {
            return null;
        }
        return request.toBuilder().clearCloudUniqueId().build();
    }

    public static Cloud.BeginSubTxnRequest sanitize(Cloud.BeginSubTxnRequest request) {
        if (request == null) {
            return null;
        }
        return request.toBuilder().clearCloudUniqueId().build();
    }

    public static Cloud.AbortSubTxnRequest sanitize(Cloud.AbortSubTxnRequest request) {
        if (request == null) {
            return null;
        }
        return request.toBuilder().clearCloudUniqueId().build();
    }

    private static Cloud.NodeInfoPB.Builder sanitizeBuilder(Cloud.NodeInfoPB.Builder builder) {
        builder.clearCloudUniqueId();
        builder.clearPreviousCloudUniqueId();
        builder.clearPreviousCloudUniqueIdExpireAtMs();
        return builder;
    }

    private static Cloud.ClusterPB.Builder sanitizeBuilder(Cloud.ClusterPB.Builder builder) {
        for (int i = 0; i < builder.getNodesCount(); i++) {
            sanitizeBuilder(builder.getNodesBuilder(i));
        }
        for (String key : SENSITIVE_CLUSTER_PROPERTY_KEYS) {
            builder.removeProperties(key);
        }
        return builder;
    }
}
