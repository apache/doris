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

package org.apache.doris.common;

import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class LogUtilsCloudUniqueIdMaskTest {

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
    public void testMaskCloudUniqueIdString() {
        Assertions.assertNull(LogUtils.maskCloudUniqueId(null));
        Assertions.assertEquals("", LogUtils.maskCloudUniqueId(""));
        Assertions.assertEquals("******", LogUtils.maskCloudUniqueId(SECRET_UID));
    }

    @Test
    public void testMaskCloudUniqueIdInProtoLogs() {
        Assertions.assertNull(LogUtils.maskCloudUniqueIdInLog(null));

        Cloud.NodeInfoPB node = buildNode();
        String maskedNode = LogUtils.maskCloudUniqueIdInLog(node);
        Assertions.assertFalse(maskedNode.contains(SECRET_UID));
        Assertions.assertFalse(maskedNode.contains(PREV_SECRET_UID));
        Assertions.assertTrue(maskedNode.contains("cloud_unique_id: \"******\""));
        Assertions.assertTrue(maskedNode.contains("previous_cloud_unique_id: \"******\""));
        Assertions.assertTrue(maskedNode.contains("previous_cloud_unique_id_expire_at_ms: 123456789"));
        Assertions.assertTrue(maskedNode.contains("10.0.0.1"));
        // Original protobuf remains unchanged.
        Assertions.assertEquals(SECRET_UID, node.getCloudUniqueId());

        // Empty cloud_unique_id stays empty; unrelated text returns same instance without copying.
        Cloud.NodeInfoPB emptyUidNode = Cloud.NodeInfoPB.newBuilder()
                .setCloudUniqueId("")
                .setIp("10.0.0.9")
                .build();
        String maskedEmptyNode = LogUtils.maskCloudUniqueIdInLog(emptyUidNode);
        Assertions.assertTrue(maskedEmptyNode.contains("cloud_unique_id: \"\""));
        Assertions.assertFalse(maskedEmptyNode.contains("******"));

        String plain = "cluster_id: \"cid-1\"";
        Assertions.assertSame(plain, LogUtils.maskCloudUniqueIdInLog(plain));

        String escaped = "cloud_unique_id: \"1:inst:\\\"quoted\\\"\\end\" ip: \"1.2.3.4\"";
        Assertions.assertEquals("cloud_unique_id: \"******\" ip: \"1.2.3.4\"",
                LogUtils.maskCloudUniqueIdInLog(escaped));

        Cloud.ClusterPB cluster = buildCluster();
        String maskedCluster = LogUtils.maskCloudUniqueIdInLog(cluster);
        Assertions.assertFalse(maskedCluster.contains(SECRET_UID));
        Assertions.assertFalse(maskedCluster.contains(PREV_SECRET_UID));
        Assertions.assertTrue(maskedCluster.contains("keep_val"));
        Assertions.assertTrue(maskedCluster.contains("value: \"******\""));

        String maskedClusterMap = LogUtils.maskCloudUniqueIdInLog(Collections.singletonMap("cid-1", cluster));
        Assertions.assertFalse(maskedClusterMap.contains(SECRET_UID));
        Assertions.assertTrue(maskedClusterMap.contains("******"));

        Cloud.GetClusterResponse clusterResp = Cloud.GetClusterResponse.newBuilder()
                .addCluster(cluster)
                .build();
        String maskedClusterResp = LogUtils.maskCloudUniqueIdInLog(clusterResp);
        Assertions.assertFalse(maskedClusterResp.contains(SECRET_UID));
        Assertions.assertTrue(maskedClusterResp.contains("cloud_unique_id: \"******\""));

        Cloud.GetInstanceRequest instReq = Cloud.GetInstanceRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setRequestIp("10.0.0.2")
                .build();
        String maskedInstReq = LogUtils.maskCloudUniqueIdInLog(instReq);
        Assertions.assertFalse(maskedInstReq.contains(SECRET_UID));
        Assertions.assertTrue(maskedInstReq.contains("cloud_unique_id: \"******\""));

        Cloud.GetInstanceResponse instResp = Cloud.GetInstanceResponse.newBuilder()
                .setInstance(Cloud.InstanceInfoPB.newBuilder()
                        .setInstanceId("inst-123")
                        .addClusters(cluster)
                        .build())
                .build();
        String maskedInstResp = LogUtils.maskCloudUniqueIdInLog(instResp);
        Assertions.assertFalse(maskedInstResp.contains(SECRET_UID));
        Assertions.assertTrue(maskedInstResp.contains("inst-123"));

        Cloud.AlterClusterRequest alterReq = Cloud.AlterClusterRequest.newBuilder()
                .setCloudUniqueId(SECRET_UID)
                .setCluster(cluster)
                .build();
        String maskedAlterReq = LogUtils.maskCloudUniqueIdInLog(alterReq);
        Assertions.assertFalse(maskedAlterReq.contains(SECRET_UID));
        Assertions.assertTrue(maskedAlterReq.contains("cloud_unique_id: \"******\""));
    }

    @Test
    public void testBackendToStringMasksCloudUniqueId() {
        Backend be = new Backend(1001L, "10.0.0.1", 9050);
        Map<String, String> tags = new HashMap<>();
        tags.put(Tag.TYPE_LOCATION, Tag.VALUE_DEFAULT_TAG);
        tags.put(Tag.CLOUD_CLUSTER_ID, "cid-1");
        tags.put(Tag.CLOUD_UNIQUE_ID, SECRET_UID);
        be.setTagMap(tags);

        String logged = be.toString();
        Assertions.assertFalse(logged.contains(SECRET_UID));
        Assertions.assertTrue(logged.contains(Tag.CLOUD_UNIQUE_ID + "=******"));
        Assertions.assertTrue(logged.contains("cid-1"));
        // Operational getters must still preserve cloud_unique_id for heartbeats and SHOW BACKENDS.
        Assertions.assertEquals(SECRET_UID, be.getCloudUniqueId());
        Assertions.assertEquals(SECRET_UID, be.getTagMap().get(Tag.CLOUD_UNIQUE_ID));
        Assertions.assertTrue(be.getTagMapString().contains(SECRET_UID));
    }
}
