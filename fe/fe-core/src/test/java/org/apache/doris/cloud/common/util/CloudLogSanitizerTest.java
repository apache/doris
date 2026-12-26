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
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CloudLogSanitizerTest {

    private static final String SECRET_UID = "1:inst-123:super-secret-node-token";
    private static final String PREV_SECRET_UID = "1:inst-123:old-secret-node-token";

    private static Cloud.NodeInfoPB buildNode() {
        return Cloud.NodeInfoPB.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setPreviousCloudUniqueId(PREV_SECRET_UID)
                .setPreviousCloudUniqueIdExpireAtMs(123456789L)
                .setIp("10.0.0.1")
                .setHost("be-1.internal")
                .setHeartbeatPort(9050)
                .build();
    }

    private static Cloud.ClusterPB buildCluster() {
        return Cloud.ClusterPB.newBuilder()
                .setClusterId("cid-1")
                .setClusterName("cg-1")
                .addNodes(buildNode())
                .putProperties("cloud_unique_id", SECRET_UID)
                .putProperties("cloudUniqueId", SECRET_UID)
                .putProperties("keep_key", "keep_val")
                .build();
    }

    @Test
    public void testSanitizeNodeAndCluster() {
        Cloud.NodeInfoPB node = buildNode();
        Cloud.NodeInfoPB sanitizedNode = CloudLogSanitizer.sanitize(node);
        Assertions.assertFalse(sanitizedNode.hasCloudUniqueId());
        Assertions.assertFalse(sanitizedNode.hasPreviousCloudUniqueId());
        Assertions.assertFalse(sanitizedNode.hasPreviousCloudUniqueIdExpireAtMs());
        Assertions.assertEquals("10.0.0.1", sanitizedNode.getIp());
        Assertions.assertEquals("be-1.internal", sanitizedNode.getHost());
        Assertions.assertEquals(9050, sanitizedNode.getHeartbeatPort());
        // Original protobuf must remain unchanged.
        Assertions.assertEquals(SECRET_UID, node.getCloudUniqueId());

        Cloud.ClusterPB cluster = buildCluster();
        Cloud.ClusterPB sanitizedCluster = CloudLogSanitizer.sanitize(cluster);
        String rendered = sanitizedCluster.toString();
        Assertions.assertFalse(rendered.contains(SECRET_UID));
        Assertions.assertFalse(rendered.contains(PREV_SECRET_UID));
        Assertions.assertEquals("keep_val", sanitizedCluster.getPropertiesMap().get("keep_key"));
        Assertions.assertFalse(sanitizedCluster.getPropertiesMap().containsKey("cloud_unique_id"));
        Assertions.assertFalse(sanitizedCluster.getPropertiesMap().containsKey("cloudUniqueId"));

        List<Cloud.NodeInfoPB> sanitizedNodes = CloudLogSanitizer.sanitizeNodes(Collections.singletonList(node));
        Assertions.assertEquals(1, sanitizedNodes.size());
        Assertions.assertFalse(sanitizedNodes.get(0).toString().contains(SECRET_UID));

        Map<String, Cloud.ClusterPB> sanitizedMap =
                CloudLogSanitizer.sanitizeClusters(Collections.singletonMap("cid-1", cluster));
        Assertions.assertFalse(sanitizedMap.toString().contains(SECRET_UID));
        Assertions.assertTrue(sanitizedMap.toString().contains("cid-1"));
    }

    @Test
    public void testSanitizeResponsesAndRequests() {
        Cloud.ClusterPB cluster = buildCluster();

        Cloud.GetClusterResponse clusterResp = Cloud.GetClusterResponse.newBuilder()
                .addCluster(cluster)
                .build();
        String sanitizedClusterResp = CloudLogSanitizer.sanitize(clusterResp).toString();
        Assertions.assertFalse(sanitizedClusterResp.contains(SECRET_UID));
        Assertions.assertFalse(sanitizedClusterResp.contains(PREV_SECRET_UID));
        Assertions.assertTrue(sanitizedClusterResp.contains("cid-1"));

        Cloud.GetInstanceRequest instReq = Cloud.GetInstanceRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setRequestIp("10.0.0.2")
                .build();
        String sanitizedInstReq = CloudLogSanitizer.sanitize(instReq).toString();
        Assertions.assertFalse(sanitizedInstReq.contains(SECRET_UID));
        Assertions.assertTrue(sanitizedInstReq.contains("10.0.0.2"));

        Cloud.GetInstanceResponse instResp = Cloud.GetInstanceResponse.newBuilder()
                .setInstance(Cloud.InstanceInfoPB.newBuilder()
                        .setInstanceId("inst-123")
                        .addClusters(cluster)
                        .build())
                .build();
        String sanitizedInstResp = CloudLogSanitizer.sanitize(instResp).toString();
        Assertions.assertFalse(sanitizedInstResp.contains(SECRET_UID));
        Assertions.assertFalse(sanitizedInstResp.contains(PREV_SECRET_UID));
        Assertions.assertTrue(sanitizedInstResp.contains("inst-123"));

        Cloud.AlterClusterRequest alterReq = Cloud.AlterClusterRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setCluster(cluster)
                .build();
        String sanitizedAlterReq = CloudLogSanitizer.sanitize(alterReq).toString();
        Assertions.assertFalse(sanitizedAlterReq.contains(SECRET_UID));
        Assertions.assertFalse(sanitizedAlterReq.contains(PREV_SECRET_UID));
        Assertions.assertTrue(sanitizedAlterReq.contains("cid-1"));

        Cloud.GetDeleteBitmapUpdateLockRequest getLockReq = Cloud.GetDeleteBitmapUpdateLockRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setTableId(42L)
                .build();
        Assertions.assertFalse(CloudLogSanitizer.sanitize(getLockReq).toString().contains(SECRET_UID));

        Cloud.RemoveDeleteBitmapUpdateLockRequest rmLockReq = Cloud.RemoveDeleteBitmapUpdateLockRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setTableId(42L)
                .build();
        Assertions.assertFalse(CloudLogSanitizer.sanitize(rmLockReq).toString().contains(SECRET_UID));

        Cloud.BeginSubTxnRequest beginSubReq = Cloud.BeginSubTxnRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setTxnId(99L)
                .build();
        Assertions.assertFalse(CloudLogSanitizer.sanitize(beginSubReq).toString().contains(SECRET_UID));

        Cloud.AbortSubTxnRequest abortSubReq = Cloud.AbortSubTxnRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setTxnId(99L)
                .build();
        Assertions.assertFalse(CloudLogSanitizer.sanitize(abortSubReq).toString().contains(SECRET_UID));
    }

    @Test
    public void testNullInputs() {
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.NodeInfoPB) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.ClusterPB) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.GetClusterResponse) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.GetInstanceRequest) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.GetInstanceResponse) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.AlterClusterRequest) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.GetDeleteBitmapUpdateLockRequest) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.RemoveDeleteBitmapUpdateLockRequest) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.BeginSubTxnRequest) null));
        Assertions.assertNull(CloudLogSanitizer.sanitize((Cloud.AbortSubTxnRequest) null));
        Assertions.assertNull(CloudLogSanitizer.sanitizeNodes(null));
        Assertions.assertNull(CloudLogSanitizer.sanitizeClusters(null));
    }

    @Test
    public void testBackendToStringOmitsCloudUniqueId() {
        Backend be = new Backend(1001L, "10.0.0.1", 9050);
        Map<String, String> tags = new HashMap<>();
        tags.put(Tag.TYPE_LOCATION, Tag.VALUE_DEFAULT_TAG);
        tags.put(Tag.CLOUD_CLUSTER_ID, "cid-1");
        tags.put(Tag.CLOUD_UNIQUE_ID, SECRET_UID);
        be.setTagMap(tags);

        String logged = be.toString();
        Assertions.assertFalse(logged.contains(SECRET_UID));
        Assertions.assertFalse(logged.contains(Tag.CLOUD_UNIQUE_ID));
        Assertions.assertTrue(logged.contains("cid-1"));
        // Operational getters must still preserve cloud_unique_id for heartbeats and SHOW BACKENDS.
        Assertions.assertEquals(SECRET_UID, be.getCloudUniqueId());
        Assertions.assertEquals(SECRET_UID, be.getTagMap().get(Tag.CLOUD_UNIQUE_ID));
        Assertions.assertTrue(be.getTagMapString().contains(SECRET_UID));
    }
}
