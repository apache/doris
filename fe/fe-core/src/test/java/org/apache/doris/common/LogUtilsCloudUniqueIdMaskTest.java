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

import org.apache.doris.cloud.datasource.CloudInternalCatalog;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.cloud.transaction.CloudGlobalTransactionMgr;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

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

    @Test
    public void testCallSitesMaskCloudUniqueIdInRealLogs() throws Exception {
        String originalCloudUniqueId = Config.cloud_unique_id;
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(mockProxy.getCurrentMaxTxnId(Mockito.any())).thenReturn(
                Cloud.GetCurrentMaxTxnResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK)
                                .build())
                        .setCurrentMaxTxnId(100L)
                        .build());
        Mockito.when(mockProxy.createTablets(Mockito.any())).thenReturn(
                Cloud.CreateTabletsResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK)
                                .build())
                        .build());
        Mockito.when(mockProxy.getInstance(Mockito.any())).thenReturn(
                Cloud.GetInstanceResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK)
                                .build())
                        .setInstance(Cloud.InstanceInfoPB.newBuilder()
                                .setInstanceId("inst-123")
                                .addClusters(buildCluster())
                                .build())
                        .build());

        try (MockedStatic<MetaServiceProxy> proxyStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            proxyStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Config.cloud_unique_id = SECRET_UID;

            try (TestLogAppender txnLogs = TestLogAppender.attach(CloudGlobalTransactionMgr.class)) {
                long nextTxnId = new CloudGlobalTransactionMgr().getNextTransactionId();
                Assertions.assertEquals(100L, nextTxnId);
                ArgumentCaptor<Cloud.GetCurrentMaxTxnRequest> captor =
                        ArgumentCaptor.forClass(Cloud.GetCurrentMaxTxnRequest.class);
                Mockito.verify(mockProxy).getCurrentMaxTxnId(captor.capture());
                Assertions.assertEquals(SECRET_UID, captor.getValue().getCloudUniqueId());
                Assertions.assertTrue(txnLogs.contains(Level.INFO, "GetCurrentMaxTxnRequest:"));
                Assertions.assertTrue(txnLogs.contains(Level.INFO, "cloud_unique_id: \"******\""));
                Assertions.assertFalse(txnLogs.contains(Level.INFO, SECRET_UID));
            }

            try (TestLogAppender catalogLogs = TestLogAppender.attach(CloudInternalCatalog.class)) {
                Cloud.CreateTabletsRequest.Builder reqBuilder = Cloud.CreateTabletsRequest.newBuilder()
                        .setDbId(10001L);
                new CloudInternalCatalog().sendCreateTabletsRpc(reqBuilder);
                ArgumentCaptor<Cloud.CreateTabletsRequest> captor =
                        ArgumentCaptor.forClass(Cloud.CreateTabletsRequest.class);
                Mockito.verify(mockProxy).createTablets(captor.capture());
                Assertions.assertEquals(SECRET_UID, captor.getValue().getCloudUniqueId());
                Assertions.assertTrue(catalogLogs.contains(Level.DEBUG, "send create tablets rpc"));
                Assertions.assertTrue(catalogLogs.contains(Level.DEBUG, "cloud_unique_id: \"******\""));
                Assertions.assertFalse(catalogLogs.contains(Level.DEBUG, SECRET_UID));
            }

            try (TestLogAppender sysInfoLogs = TestLogAppender.attach(CloudSystemInfoService.class)) {
                String instanceId = new CloudSystemInfoService().getInstanceId(SECRET_UID);
                Assertions.assertEquals("inst-123", instanceId);
                ArgumentCaptor<Cloud.GetInstanceRequest> captor =
                        ArgumentCaptor.forClass(Cloud.GetInstanceRequest.class);
                Mockito.verify(mockProxy).getInstance(captor.capture());
                Assertions.assertEquals(SECRET_UID, captor.getValue().getCloudUniqueId());
                Assertions.assertTrue(sysInfoLogs.contains(Level.INFO, "get instance info"));
                Assertions.assertTrue(sysInfoLogs.contains(Level.INFO, "cloud_unique_id: \"******\""));
                Assertions.assertFalse(sysInfoLogs.contains(Level.INFO, SECRET_UID));
                Assertions.assertFalse(sysInfoLogs.contains(Level.INFO, PREV_SECRET_UID));
            }
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
        }
    }
}
