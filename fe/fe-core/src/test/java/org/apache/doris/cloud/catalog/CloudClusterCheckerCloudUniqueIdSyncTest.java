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

package org.apache.doris.cloud.catalog;

import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.EditLog;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;

public class CloudClusterCheckerCloudUniqueIdSyncTest {

    @Test
    public void testBackendCloudUniqueIdSyncedAndLoggedOnRotation() {
        CloudSystemInfoService systemInfoService = Mockito.mock(CloudSystemInfoService.class);
        CloudClusterChecker checker = new CloudClusterChecker(systemInfoService);

        Backend be = new Backend(1001L, "be-1.internal", 9050);
        Map<String, String> tags = Tag.DEFAULT_BACKEND_TAG.toMap();
        tags.put(Tag.CLOUD_CLUSTER_ID, "cg_1");
        tags.put(Tag.CLOUD_CLUSTER_NAME, "cg_name");
        tags.put(Tag.CLOUD_UNIQUE_ID, "1:inst1:be-A");
        tags.put(Tag.PUBLIC_ENDPOINT, "pub-1");
        tags.put(Tag.PRIVATE_ENDPOINT, "priv-1");
        be.setTagMap(tags);

        Cloud.ClusterPB clusterPb = Cloud.ClusterPB.newBuilder()
                .setClusterId("cg_1")
                .setClusterName("cg_name")
                .setPublicEndpoint("pub-1")
                .setPrivateEndpoint("priv-1")
                .build();
        Cloud.NodeInfoPB rotatedNode = Cloud.NodeInfoPB.newBuilder()
                .setHost("be-1.internal")
                .setHeartbeatPort(9050)
                .setCloudUniqueId("1:inst1:be-B")
                .build();

        Env mockEnv = Mockito.mock(Env.class);
        EditLog mockEditLog = Mockito.mock(EditLog.class);
        Mockito.when(mockEnv.getEditLog()).thenReturn(mockEditLog);

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);

            checker.updateIfComputeNodeEndpointChanged(clusterPb, rotatedNode, be);
            Assertions.assertNotSame(tags, be.getTagMap());
            Assertions.assertEquals("1:inst1:be-B", be.getCloudUniqueId());
            Mockito.verify(mockEditLog, Mockito.times(1)).logModifyBackend(be);

            // Second tick with unchanged ID does not emit redundant edit logs.
            checker.updateIfComputeNodeEndpointChanged(clusterPb, rotatedNode, be);
            Mockito.verify(mockEditLog, Mockito.times(1)).logModifyBackend(be);

            // Endpoint-only changes must also use copy-on-write without mutating the previously published map.
            Map<String, String> tagsAfterRotation = be.getTagMap();
            Cloud.ClusterPB updatedEndpointsCluster = Cloud.ClusterPB.newBuilder()
                    .setClusterId("cg_1")
                    .setClusterName("cg_name")
                    .setPublicEndpoint("pub-2")
                    .setPrivateEndpoint("priv-2")
                    .build();
            checker.updateIfComputeNodeEndpointChanged(updatedEndpointsCluster, rotatedNode, be);
            Assertions.assertNotSame(tagsAfterRotation, be.getTagMap());
            Assertions.assertEquals("pub-1", tagsAfterRotation.get(Tag.PUBLIC_ENDPOINT));
            Assertions.assertEquals("priv-1", tagsAfterRotation.get(Tag.PRIVATE_ENDPOINT));
            Assertions.assertEquals("pub-2", be.getTagMap().get(Tag.PUBLIC_ENDPOINT));
            Assertions.assertEquals("priv-2", be.getTagMap().get(Tag.PRIVATE_ENDPOINT));
            Mockito.verify(mockEditLog, Mockito.times(2)).logModifyBackend(be);
        }
    }

    @Test
    public void testFrontendCloudUniqueIdSyncedAndLoggedOnRotation() {
        boolean oldFqdn = Config.enable_fqdn_mode;
        Config.enable_fqdn_mode = true;
        try {
            Frontend fe = new Frontend(FrontendNodeType.FOLLOWER, "fe_1", "fe-1.internal", 9010);
            fe.setCloudUniqueId("1:inst1:fe-A");

            Cloud.NodeInfoPB rotatedNode = Cloud.NodeInfoPB.newBuilder()
                    .setHost("fe-1.internal")
                    .setEditLogPort(9010)
                    .setCloudUniqueId("1:inst1:fe-B")
                    .build();

            Env mockEnv = Mockito.mock(Env.class);
            EditLog mockEditLog = Mockito.mock(EditLog.class);
            Mockito.when(mockEnv.getEditLog()).thenReturn(mockEditLog);

            try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
                envStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);

                CloudClusterChecker.syncFrontendCloudUniqueIds(
                        Collections.singletonList(fe), Collections.singletonList(rotatedNode));
                Assertions.assertEquals("1:inst1:fe-B", fe.getCloudUniqueId());
                Mockito.verify(mockEditLog, Mockito.times(1)).logModifyFrontend(fe);

                // Second tick with unchanged ID does not emit redundant edit logs.
                CloudClusterChecker.syncFrontendCloudUniqueIds(
                        Collections.singletonList(fe), Collections.singletonList(rotatedNode));
                Mockito.verify(mockEditLog, Mockito.times(1)).logModifyFrontend(fe);
            }
        } finally {
            Config.enable_fqdn_mode = oldFqdn;
        }
    }
}
