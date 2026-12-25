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

import org.apache.doris.catalog.ColocateTableIndex;
import org.apache.doris.catalog.ColocateTableIndex.GroupId;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Replica;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.Backend;

import com.google.common.testing.GcFinalization;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CloudReplicaTest {

    private static final long DB_ID = 10001L;
    private static final long TABLE_ID = 20001L;
    private static final long PARTITION_ID = 30001L;
    private static final long INDEX_ID = 40001L;
    private static final long REPLICA_ID = 50001L;
    private static final long IDX = 0;
    private static final int BUCKET_NUM = 128;

    private static final String CLUSTER_ID_1 = "cluster_id_1";
    private static final String CLUSTER_ID_2 = "cluster_id_2";
    private static final String CLUSTER_NAME_1 = "cluster_1";

    private MockedStatic<Env> envMockedStatic;
    private Env mockEnv;
    private ColocateTableIndex mockColocateIndex;
    private CloudSystemInfoService mockInfoService;

    private int savedRehashSeconds;
    private boolean savedEnableCloudMultiReplica;
    private int savedCloudReplicaNum;
    private String savedCloudUniqueId;
    private boolean savedEnableCloudColocateConsistentHash;
    private boolean savedEnableImmediateBeAssign;
    private boolean savedEnableCloudFailoverConsistentHash;

    @BeforeEach
    public void setUp() {
        savedRehashSeconds = Config.rehash_tablet_after_be_dead_seconds;
        savedEnableCloudMultiReplica = Config.enable_cloud_multi_replica;
        savedCloudReplicaNum = Config.cloud_replica_num;
        savedCloudUniqueId = Config.cloud_unique_id;
        savedEnableCloudColocateConsistentHash = Config.enable_cloud_colocate_consistent_hash;
        savedEnableImmediateBeAssign = Config.enable_immediate_be_assign;
        savedEnableCloudFailoverConsistentHash = Config.enable_cloud_failover_consistent_hash;
        Config.enable_cloud_colocate_consistent_hash = true;
        Config.cloud_unique_id = "test_cloud_unique_id";

        mockEnv = Mockito.mock(Env.class);
        mockColocateIndex = Mockito.mock(ColocateTableIndex.class);
        mockInfoService = Mockito.mock(CloudSystemInfoService.class);

        envMockedStatic = Mockito.mockStatic(Env.class);
        envMockedStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);
        envMockedStatic.when(Env::getCurrentColocateIndex).thenReturn(mockColocateIndex);
        envMockedStatic.when(Env::getCurrentSystemInfo).thenReturn(mockInfoService);

        Mockito.when(mockInfoService.getCloudColocateBucketsNum(Mockito.any(GroupId.class))).thenReturn(BUCKET_NUM);
        Mockito.when(mockInfoService.getCloudColocateHrwBeId(Mockito.any(GroupId.class), Mockito.anyString(),
                Mockito.anyList(), Mockito.anyLong())).thenAnswer(invocation -> {
                    GroupId groupId = invocation.getArgument(0);
                    List<Long> candidateBeIds = invocation.getArgument(2);
                    long bucketIdx = invocation.getArgument(3);
                    return CloudColocatePlacement.pickBackendId(groupId.grpId, bucketIdx,
                            candidateBeIds.stream().mapToLong(Long::longValue).toArray());
                });
    }

    @AfterEach
    public void tearDown() {
        envMockedStatic.close();
        Config.rehash_tablet_after_be_dead_seconds = savedRehashSeconds;
        Config.enable_cloud_multi_replica = savedEnableCloudMultiReplica;
        Config.cloud_replica_num = savedCloudReplicaNum;
        Config.cloud_unique_id = savedCloudUniqueId;
        Config.enable_cloud_colocate_consistent_hash = savedEnableCloudColocateConsistentHash;
        Config.enable_immediate_be_assign = savedEnableImmediateBeAssign;
        Config.enable_cloud_failover_consistent_hash = savedEnableCloudFailoverConsistentHash;
    }

    private CloudReplica createReplica() {
        return new CloudReplica(REPLICA_ID, -1L, Replica.ReplicaState.NORMAL, 1, 0,
                DB_ID, TABLE_ID, PARTITION_ID, INDEX_ID, IDX);
    }

    private Backend createBackend(long id, boolean alive, boolean decommissioned) {
        return createBackend(id, alive, false, decommissioned);
    }

    private Backend createBackend(long id, boolean alive, boolean decommissioning, boolean decommissioned) {
        Backend be = Mockito.mock(Backend.class);
        Mockito.when(be.getId()).thenReturn(id);
        Mockito.when(be.isAlive()).thenReturn(alive);
        Mockito.when(be.isDecommissioning()).thenReturn(decommissioning);
        Mockito.when(be.isDecommissioned()).thenReturn(decommissioned);
        Mockito.when(be.isQueryAvailable()).thenReturn(alive);
        Mockito.when(be.getLastUpdateMs()).thenReturn(System.currentTimeMillis());
        return be;
    }

    private void setupColocateTable() {
        Mockito.when(mockColocateIndex.isColocateTableNoLock(TABLE_ID)).thenReturn(true);
        Mockito.when(mockColocateIndex.getGroupNoLock(TABLE_ID)).thenReturn(new GroupId(DB_ID, TABLE_ID));
    }

    // ---------------------------------------------------------------
    // Tests for getColocatedBeId: dead BEs stay in hash ring
    // ---------------------------------------------------------------

    @Test
    public void testGetColocatedBeId_deadBeStaysInHashRing() throws ComputeGroupException {
        // Verify that a recently-dead BE stays in the hash ring (grace period),
        // preventing full rehash of all tablets.
        setupColocateTable();
        Config.rehash_tablet_after_be_dead_seconds = 600; // 10 min grace

        Backend be1 = createBackend(1001L, true, false);
        Backend be2 = createBackend(1002L, true, false);
        Backend be3 = createBackend(1003L, false, false); // dead recently
        Mockito.when(be3.getLastUpdateMs()).thenReturn(System.currentTimeMillis()); // just died

        List<Backend> allBes = Arrays.asList(be1, be2, be3);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(allBes));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long pickedBeId = replica.getColocatedBeId(CLUSTER_ID_1);

        // The picked BE must be alive (dead BE won't be returned), but
        // the hash ring should include the dead BE to avoid full rehash.
        Assertions.assertTrue(pickedBeId == 1001L || pickedBeId == 1002L,
                "Should pick an alive BE, got: " + pickedBeId);
    }

    @Test
    public void testGetColocatedBeId_hashRingStableWithRecentlyDeadBe() throws ComputeGroupException {
        // When a BE dies recently, the hash result for a tablet should be the same
        // as when all BEs were alive (if the tablet was on an alive BE).
        setupColocateTable();
        Config.rehash_tablet_after_be_dead_seconds = 600;

        Backend be1 = createBackend(1001L, true, false);
        Backend be2 = createBackend(1002L, true, false);
        Backend be3 = createBackend(1003L, true, false);

        // First: all alive - get baseline
        List<Backend> allAlive = Arrays.asList(be1, be2, be3);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(allAlive));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long baselineBeId = replica.getColocatedBeId(CLUSTER_ID_1);

        // Now: be3 dies recently - hash ring includes it in grace period
        Backend be3Dead = createBackend(1003L, false, false);
        Mockito.when(be3Dead.getLastUpdateMs()).thenReturn(System.currentTimeMillis());
        List<Backend> withDeadBe = Arrays.asList(be1, be2, be3Dead);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(withDeadBe));

        long afterDeathBeId = replica.getColocatedBeId(CLUSTER_ID_1);

        // If baseline was on be1 or be2 (alive), it should stay there
        if (baselineBeId == 1001L || baselineBeId == 1002L) {
            Assertions.assertEquals(baselineBeId, afterDeathBeId,
                    "Hash ring should be stable for tablets on alive BEs during grace period");
        }
        // If baseline was on be3 (now dead), it will rehash to an alive BE - that's OK
    }

    @Test
    public void testGetColocatedBeId_longDeadBeCausesRehash() throws ComputeGroupException {
        // After grace period expires, dead BE should not be in hash ring.
        setupColocateTable();
        Config.rehash_tablet_after_be_dead_seconds = 600;

        Backend be1 = createBackend(1001L, true, false);
        Backend be2 = createBackend(1002L, true, false);
        Backend be3Dead = createBackend(1003L, false, false);
        // Dead long ago - past grace period
        Mockito.when(be3Dead.getLastUpdateMs()).thenReturn(
                System.currentTimeMillis() - (Config.rehash_tablet_after_be_dead_seconds + 100) * 1000L);

        List<Backend> bes = Arrays.asList(be1, be2, be3Dead);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(bes));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long pickedBeId = replica.getColocatedBeId(CLUSTER_ID_1);

        // Should pick from only alive BEs (be1 or be2), rehashed on 2-node ring
        Assertions.assertTrue(pickedBeId == 1001L || pickedBeId == 1002L,
                "Should pick an alive BE after grace period, got: " + pickedBeId);
    }

    @Test
    public void testGetColocatedBeId_allDeadThrowsException() {
        setupColocateTable();

        Backend be1Dead = createBackend(1001L, false, false);
        Backend be2Dead = createBackend(1002L, false, false);

        List<Backend> bes = Arrays.asList(be1Dead, be2Dead);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(bes));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        ComputeGroupException ex = Assertions.assertThrows(ComputeGroupException.class,
                () -> replica.getColocatedBeId(CLUSTER_ID_1));
        Assertions.assertTrue(ex.toString().contains(
                ComputeGroupException.FailedTypeEnum.COMPUTE_GROUPS_NO_ALIVE_BE.name()));
    }

    @Test
    public void testGetColocatedBeId_emptyClusterThrowsException() {
        setupColocateTable();

        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>());
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        ComputeGroupException ex = Assertions.assertThrows(ComputeGroupException.class,
                () -> replica.getColocatedBeId(CLUSTER_ID_1));
        Assertions.assertTrue(ex.toString().contains(
                ComputeGroupException.FailedTypeEnum.CURRENT_COMPUTE_GROUP_NO_BE.name()));
    }

    @Test
    public void testGetColocatedBeId_decommissionedBeUsedAsFallback() throws ComputeGroupException {
        setupColocateTable();

        Backend beDecommissioned = createBackend(1001L, true, true);
        List<Backend> bes = Arrays.asList(beDecommissioned);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(bes));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long pickedBeId = replica.getColocatedBeId(CLUSTER_ID_1);
        Assertions.assertEquals(1001L, pickedBeId,
                "Should fall back to decommissioned BE when no normal alive BE");
    }

    @Test
    public void testGetColocatedBeId_decommissioningBeExcludedFromNormalHashRing() throws ComputeGroupException {
        setupColocateTable();

        Backend be1 = createBackend(1001L, true, false);
        Backend be2Decommissioning = createBackend(1002L, true, true, false);

        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                .thenReturn(new ArrayList<>(Arrays.asList(be1, be2Decommissioning)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long pickedBeId = replica.getColocatedBeId(CLUSTER_ID_1);

        Assertions.assertEquals(1001L, pickedBeId,
                "Should exclude decommissioning BE from normal colocate hash ring");
    }

    @Test
    public void testHashReplicaToBe_decommissioningBeExcludedFromNormalHashRing() throws ComputeGroupException {
        Backend be1 = createBackend(1001L, true, false);
        Backend be2Decommissioning = createBackend(1002L, true, true, false);

        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                .thenReturn(new ArrayList<>(Arrays.asList(be1, be2Decommissioning)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long pickedBeId = replica.pickBackend(CLUSTER_ID_1, false);

        Assertions.assertEquals(1001L, pickedBeId,
                "Should exclude decommissioning BE from normal replica hash ring");
    }

    @Test
    public void testGetBackendId_multiReplicaDecommissioningBeExcludedFromNormalHashRing()
            throws ComputeGroupException {
        Mockito.when(mockColocateIndex.isColocateTableNoLock(TABLE_ID)).thenReturn(false);
        Config.enable_cloud_multi_replica = true;
        Config.cloud_replica_num = 2;

        Backend be1 = createBackend(1001L, true, false);
        Backend be2Decommissioning = createBackend(1002L, true, true, false);

        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                .thenReturn(new ArrayList<>(Arrays.asList(be1, be2Decommissioning)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        long pickedBeId = replica.getBackendIdWithClusterId(CLUSTER_ID_1);

        Assertions.assertEquals(1001L, pickedBeId,
                "Should exclude decommissioning BE from normal multi-replica hash ring");
    }

    @Test
    public void testGetBackendId_decommissioningPrimaryBeTriggersRehash() throws ComputeGroupException {
        Mockito.when(mockColocateIndex.isColocateTableNoLock(TABLE_ID)).thenReturn(false);

        Backend be1 = createBackend(1001L, true, false);
        Backend be2Decommissioning = createBackend(1002L, true, true, false);
        Mockito.when(mockInfoService.getBackend(1002L)).thenReturn(be2Decommissioning);
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                .thenReturn(new ArrayList<>(Arrays.asList(be1, be2Decommissioning)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);

        CloudReplica replica = createReplica();
        replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 1002L);

        long pickedBeId = replica.getBackendIdWithClusterId(CLUSTER_ID_1);

        Assertions.assertEquals(1001L, pickedBeId,
                "Should rehash instead of returning cached decommissioning primary BE");
    }

    // ---------------------------------------------------------------
    // Tests for getAllPrimaryBes: colocate table support
    // ---------------------------------------------------------------

    @Test
    public void testGetAllPrimaryBes_colocateTable_dynamicCompute() throws ComputeGroupException {
        // For colocate tables, primaryClusterToBackends is empty.
        // getAllPrimaryBes() should dynamically compute backends via getColocatedBeId().
        setupColocateTable();

        Backend be1 = createBackend(1001L, true, false);
        Backend be2 = createBackend(2001L, true, false);

        // Two clusters
        Mockito.when(mockInfoService.getCloudClusterIds())
                .thenReturn(Arrays.asList(CLUSTER_ID_1, CLUSTER_ID_2));

        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                .thenReturn(new ArrayList<>(Arrays.asList(be1)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn("cluster_1");

        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_2))
                .thenReturn(new ArrayList<>(Arrays.asList(be2)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_2)).thenReturn("cluster_2");

        Mockito.when(mockInfoService.getBackend(1001L)).thenReturn(be1);
        Mockito.when(mockInfoService.getBackend(2001L)).thenReturn(be2);

        CloudReplica replica = createReplica();
        // primaryClusterToBackends is empty by default (ConcurrentHashMap)

        List<Backend> primaryBes = replica.getAllPrimaryBes();

        Assertions.assertEquals(2, primaryBes.size(),
                "Colocate table should return one BE per cluster");
    }

    @Test
    public void testGetAllPrimaryBes_colocateTable_clusterWithAllDeadBes() {
        // If one cluster has all dead BEs, it should be silently skipped.
        setupColocateTable();

        Backend be1 = createBackend(1001L, true, false);
        Backend be2Dead = createBackend(2001L, false, false);

        Mockito.when(mockInfoService.getCloudClusterIds())
                .thenReturn(Arrays.asList(CLUSTER_ID_1, CLUSTER_ID_2));

        // Cluster 1: has alive BE
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                .thenReturn(new ArrayList<>(Arrays.asList(be1)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn("cluster_1");
        Mockito.when(mockInfoService.getBackend(1001L)).thenReturn(be1);

        // Cluster 2: all dead
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_2))
                .thenReturn(new ArrayList<>(Arrays.asList(be2Dead)));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_2)).thenReturn("cluster_2");

        CloudReplica replica = createReplica();
        List<Backend> primaryBes = replica.getAllPrimaryBes();

        // Cluster 2 throws ComputeGroupException, should be caught and skipped
        Assertions.assertEquals(1, primaryBes.size(),
                "Should only return BE from cluster with alive backends");
        Assertions.assertEquals(1001L, primaryBes.get(0).getId());
    }

    @Test
    public void testGetAllPrimaryBes_nonColocateTable_usesPrimaryMap() {
        // For non-colocate tables, should use primaryClusterToBackends as before.
        Mockito.when(mockColocateIndex.isColocateTableNoLock(TABLE_ID)).thenReturn(false);

        Backend be1 = createBackend(1001L, true, false);
        Mockito.when(mockInfoService.getBackend(1001L)).thenReturn(be1);

        CloudReplica replica = createReplica();
        // Manually populate primaryClusterToBackends
        replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 1001L);

        List<Backend> primaryBes = replica.getAllPrimaryBes();
        Assertions.assertEquals(1, primaryBes.size());
        Assertions.assertEquals(1001L, primaryBes.get(0).getId());
    }

    @Test
    public void testGetAllPrimaryBes_colocateTable_emptyClusterList() {
        // If no clusters exist, should return empty list.
        setupColocateTable();
        Mockito.when(mockInfoService.getCloudClusterIds()).thenReturn(new ArrayList<>());

        CloudReplica replica = createReplica();
        List<Backend> primaryBes = replica.getAllPrimaryBes();
        Assertions.assertTrue(primaryBes.isEmpty());
    }

    // ---------------------------------------------------------------
    private void stubBackend(long id, Backend be) {
        Mockito.when(mockInfoService.getBackend(id)).thenReturn(be);
        Mockito.when(mockInfoService.getBackendByIdWithBoxedId(id)).thenReturn(be);
    }

    // Tests for removeInvalidRoutes: routes of dropped compute groups
    // ---------------------------------------------------------------

    @Test
    public void testRemoveInvalidRoutes() {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            FeConstants.runningUnitTest = false;
            Backend liveBe = createBackend(1001L, true, false);
            stubBackend(1001L, liveBe);
            // 2001 belongs to a compute group that has been dropped, so it no longer resolves
            stubBackend(2001L, null);

            CloudReplica replica = createReplica();
            replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 1001L);
            replica.updateClusterToPrimaryBe(CLUSTER_ID_2, 2001L);
            replica.updateClusterToSecondaryBe(CLUSTER_ID_2, 2001L);

            // one primary entry plus one secondary entry, both pointing at the dropped backend
            Assertions.assertEquals(2, replica.removeInvalidRoutes(mockInfoService));

            Assertions.assertEquals(1, replica.getPrimaryComputeGroupIds().size());
            Assertions.assertTrue(replica.getPrimaryComputeGroupIds().contains(CLUSTER_ID_1));
            // if the compute group id is reused later, the stale entry must not come back to life
            Backend revivedBe = createBackend(2001L, true, false);
            stubBackend(2001L, revivedBe);
            Assertions.assertNull(replica.getSecondaryBackend(CLUSTER_ID_2));
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    @Test
    public void testRemoveInvalidRoutes_disabled() {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        try {
            Config.enable_cloud_replica_stale_route_clean = false;
            FeConstants.runningUnitTest = false;
            stubBackend(2001L, null);

            CloudReplica replica = createReplica();
            replica.updateClusterToPrimaryBe(CLUSTER_ID_2, 2001L);
            replica.updateClusterToSecondaryBe(CLUSTER_ID_2, 2001L);

            Assertions.assertEquals(0, replica.removeInvalidRoutes(mockInfoService));

            Assertions.assertTrue(replica.getPrimaryComputeGroupIds().contains(CLUSTER_ID_2));
            Backend revivedBe = createBackend(2001L, true, false);
            stubBackend(2001L, revivedBe);
            Assertions.assertNotNull(replica.getSecondaryBackend(CLUSTER_ID_2));
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    @Test
    public void testRemoveInvalidRoutes_keepsDeadPrimaryWithLiveSecondary() {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            FeConstants.runningUnitTest = false;
            Backend liveBe = createBackend(1001L, true, false);
            stubBackend(1001L, liveBe);
            stubBackend(2001L, null);

            // the normal failover state with enable_immediate_be_assign=false: primary still points at the
            // old backend while the secondary holds the rehashed live one
            CloudReplica replica = createReplica();
            replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 2001L);
            replica.updateClusterToSecondaryBe(CLUSTER_ID_1, 1001L);

            Assertions.assertEquals(0, replica.removeInvalidRoutes(mockInfoService));

            // FrontendServiceImpl's lazy fetch reaches the secondary through the primary key set
            Assertions.assertTrue(replica.getPrimaryComputeGroupIds().contains(CLUSTER_ID_1));
            Assertions.assertNotNull(replica.getSecondaryBackend(CLUSTER_ID_1));
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    private CloudReplica gsonRoundTrip(CloudReplica replica, boolean legacyBesFormat) {
        JsonObject json = GsonUtils.GSON.toJsonTree(replica, Replica.class).getAsJsonObject();
        if (legacyBesFormat) {
            // rewrite the scalar `be` map back into the pre-#59932 `bes` map of single element lists
            JsonObject be = json.remove("be").getAsJsonObject();
            JsonObject bes = new JsonObject();
            for (String cg : be.keySet()) {
                JsonArray beIds = new JsonArray();
                beIds.add(be.get(cg).getAsLong());
                bes.add(cg, beIds);
            }
            json.add("bes", bes);
        }
        return (CloudReplica) GsonUtils.GSON.fromJson(json, Replica.class);
    }

    private void assertPrimaryRouteObjectsShared(CloudReplica first, CloudReplica second) {
        Assertions.assertSame(first.getPrimaryComputeGroupIds().iterator().next(),
                second.getPrimaryComputeGroupIds().iterator().next());
        Assertions.assertSame(first.getNonColocatedPrimaryBackendId(CLUSTER_ID_1),
                second.getNonColocatedPrimaryBackendId(CLUSTER_ID_1));
    }

    @Test
    public void testRouteObjectsSharedOnUpdate() {
        CloudReplica first = createReplica();
        CloudReplica second = createReplica();

        first.updateClusterToPrimaryBe(new String(CLUSTER_ID_1), 1001L);
        second.updateClusterToPrimaryBe(new String(CLUSTER_ID_1), 1001L);

        assertPrimaryRouteObjectsShared(first, second);
    }

    @Test
    public void testUnusedRouteObjectsCanBeCollected() {
        List<WeakReference<?>> references = createAndClearRouteReferences();

        references.forEach(GcFinalization::awaitClear);
    }

    private List<WeakReference<?>> createAndClearRouteReferences() {
        String clusterId = new String("collectable_cluster_id");
        long backendId = 9_000_000_000_001L;
        CloudReplica replica = createReplica();
        replica.updateClusterToPrimaryBe(clusterId, backendId);
        WeakReference<String> clusterReference = new WeakReference<>(
                replica.getPrimaryComputeGroupIds().iterator().next());
        WeakReference<Long> backendReference = new WeakReference<>(
                replica.getNonColocatedPrimaryBackendId(clusterId));

        replica.clearClusterToBe(clusterId);
        return Arrays.asList(clusterReference, backendReference);
    }

    @Test
    public void testRouteObjectsSharedOnImageLoad() {
        stubBackend(1001L, createBackend(1001L, true, false));
        CloudReplica replica = createReplica();
        replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 1001L);
        JsonObject originalJson = GsonUtils.GSON.toJsonTree(replica, Replica.class).getAsJsonObject();

        CloudReplica first = gsonRoundTrip(replica, false);
        CloudReplica second = gsonRoundTrip(replica, false);
        assertPrimaryRouteObjectsShared(first, second);
        Assertions.assertEquals(originalJson,
                GsonUtils.GSON.toJsonTree(first, Replica.class).getAsJsonObject());

        assertPrimaryRouteObjectsShared(gsonRoundTrip(replica, true), gsonRoundTrip(replica, true));
    }

    @Test
    public void testRemoveInvalidRoutes_onImageLoad() {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            FeConstants.runningUnitTest = false;
            Backend liveBe = createBackend(1001L, true, false);
            stubBackend(1001L, liveBe);
            stubBackend(2001L, null);

            CloudReplica replica = createReplica();
            replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 1001L);
            replica.updateClusterToPrimaryBe(CLUSTER_ID_2, 2001L);

            // both the current `be` format and the legacy `bes` format must be cleaned on load,
            // so the cleanup has to sit outside the bes -> be migration branch of gsonPostProcess()
            for (boolean legacy : new boolean[] {false, true}) {
                CloudReplica loaded = gsonRoundTrip(replica, legacy);
                Assertions.assertEquals(1, loaded.getPrimaryComputeGroupIds().size(), "legacy=" + legacy);
                Assertions.assertTrue(loaded.getPrimaryComputeGroupIds().contains(CLUSTER_ID_1), "legacy=" + legacy);
            }
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    @Test
    public void testRouteDiscardedWhenBackendVanishesDuringAssign() throws ComputeGroupException {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        boolean savedImmediate = Config.enable_immediate_be_assign;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            Config.enable_immediate_be_assign = true;
            FeConstants.runningUnitTest = false;
            Mockito.when(mockColocateIndex.isColocateTableNoLock(TABLE_ID)).thenReturn(false);

            // the compute group still lists be 1001, so pickBackend() picks it ...
            Backend be = createBackend(1001L, true, false);
            Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1))
                    .thenReturn(new ArrayList<>(Arrays.asList(be)));
            Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);
            // ... but by the time the route is published the group has been dropped and 1001 is gone
            stubBackend(1001L, null);

            CloudReplica replica = createReplica();
            replica.getBackendIdWithClusterId(CLUSTER_ID_1);

            // the write must not survive: nothing else would ever clean it, the sweep already ran
            Assertions.assertTrue(replica.getPrimaryComputeGroupIds().isEmpty());
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            Config.enable_immediate_be_assign = savedImmediate;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    @Test
    public void testDiscardRouteReportsWhetherTheRouteSurvived() {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        boolean savedUnitTest = FeConstants.runningUnitTest;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            FeConstants.runningUnitTest = false;
            Backend liveBe = createBackend(1001L, true, false);
            stubBackend(1001L, liveBe);
            stubBackend(2001L, null);

            CloudReplica replica = createReplica();
            replica.updateClusterToPrimaryBe(CLUSTER_ID_1, 1001L);
            replica.updateClusterToPrimaryBe(CLUSTER_ID_2, 2001L);

            // backend still registered: the drop can only come later, so the sweep it triggers covers us
            Assertions.assertTrue(replica.discardRouteIfBackendVanished(1001L));
            // backend already gone: the caller must not persist this route, and it is dropped here
            Assertions.assertFalse(replica.discardRouteIfBackendVanished(2001L));
            Assertions.assertFalse(replica.getPrimaryComputeGroupIds().contains(CLUSTER_ID_2));
            Assertions.assertTrue(replica.getPrimaryComputeGroupIds().contains(CLUSTER_ID_1));

            // with the switch off the legacy behaviour is kept: nothing is discarded or reported
            Config.enable_cloud_replica_stale_route_clean = false;
            replica.updateClusterToPrimaryBe(CLUSTER_ID_2, 2001L);
            Assertions.assertTrue(replica.discardRouteIfBackendVanished(2001L));
            Assertions.assertTrue(replica.getPrimaryComputeGroupIds().contains(CLUSTER_ID_2));
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            FeConstants.runningUnitTest = savedUnitTest;
        }
    }

    private static final int PLACEMENT_BE_NUM = 23;
    private static final long FIRST_BE_ID = 1001L;
    private static final long DRAINED_BE_ID = 1006L;
    private static final int PARTITION_NUM = 4;
    private static final int TABLET_NUM_PER_PARTITION = 256;

    private List<Backend> createAliveBackends(int num) {
        List<Backend> backends = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            backends.add(createBackend(FIRST_BE_ID + i, true, false));
        }
        return backends;
    }

    private void setupClusterWithLookup(List<Backend> backends) {
        Mockito.when(mockInfoService.getBackendsByClusterId(CLUSTER_ID_1)).thenReturn(new ArrayList<>(backends));
        Mockito.when(mockInfoService.getClusterNameByClusterId(CLUSTER_ID_1)).thenReturn(CLUSTER_NAME_1);
        Mockito.when(mockInfoService.getBackend(Mockito.anyLong())).thenAnswer(invocation -> {
            long beId = invocation.getArgument(0);
            return backends.stream().filter(be -> be.getId() == beId).findFirst().orElse(null);
        });
        Mockito.when(mockInfoService.getBackendByIdWithBoxedId(Mockito.any())).thenAnswer(invocation -> {
            Long beId = invocation.getArgument(0);
            return backends.stream().filter(be -> beId != null && be.getId() == beId).findFirst().orElse(null);
        });
    }

    private List<Backend> drainBackend(List<Backend> backends, long drainedBeId) {
        List<Backend> result = new ArrayList<>();
        for (Backend be : backends) {
            result.add(be.getId() == drainedBeId
                    ? createBackend(drainedBeId, false, false) : be);
        }
        return result;
    }

    private CloudReplica createReplica(long replicaId, long partitionId, long idx) {
        return new CloudReplica(replicaId, -1L, Replica.ReplicaState.NORMAL, 1, 0,
                DB_ID, TABLE_ID, partitionId, INDEX_ID, idx);
    }

    private List<CloudReplica> placeTabletsOverBackends(List<Backend> placementBes) throws ComputeGroupException {
        setupClusterWithLookup(placementBes);
        List<CloudReplica> replicas = new ArrayList<>();
        long replicaId = REPLICA_ID;
        for (int p = 0; p < PARTITION_NUM; p++) {
            long partitionId = PARTITION_ID + p * 1031L;
            for (int i = 0; i < TABLET_NUM_PER_PARTITION; i++) {
                CloudReplica replica = createReplica(replicaId++, partitionId, i);
                replica.updateClusterToPrimaryBe(CLUSTER_ID_1, replica.pickBackend(CLUSTER_ID_1, false));
                replicas.add(replica);
            }
        }
        return replicas;
    }

    private Map<Long, Integer> repickTabletsOfDrainedBackend(boolean consistentHash) throws ComputeGroupException {
        Config.enable_cloud_multi_replica = false;
        Config.enable_immediate_be_assign = false;
        Config.enable_cloud_failover_consistent_hash = consistentHash;
        List<Backend> backends = createAliveBackends(PLACEMENT_BE_NUM + 1);
        List<CloudReplica> replicas = placeTabletsOverBackends(backends.subList(0, PLACEMENT_BE_NUM));
        setupClusterWithLookup(drainBackend(backends, DRAINED_BE_ID));

        Map<Long, Integer> picks = new HashMap<>();
        for (CloudReplica replica : replicas) {
            if (replica.getClusterPrimaryBackendId(CLUSTER_ID_1) == DRAINED_BE_ID) {
                picks.merge(replica.getBackendIdWithClusterId(CLUSTER_ID_1), 1, Integer::sum);
            }
        }
        Assertions.assertFalse(picks.isEmpty());
        Assertions.assertFalse(picks.containsKey(DRAINED_BE_ID));
        return picks;
    }

    @Test
    public void testModuloFailoverSendsDrainedBackendTabletsToOneBackend() throws ComputeGroupException {
        Map<Long, Integer> picks = repickTabletsOfDrainedBackend(false);

        Assertions.assertEquals(1, picks.size(),
                "tablets placed over 23 backends all rehash to the same backend once one of 24 drains");
    }

    @Test
    public void testFailoverConsistentHashSpreadsDrainedBackendTablets() throws ComputeGroupException {
        Map<Long, Integer> picks = repickTabletsOfDrainedBackend(true);

        int total = picks.values().stream().mapToInt(Integer::intValue).sum();
        int top = picks.values().stream().mapToInt(Integer::intValue).max().getAsInt();
        Assertions.assertTrue(picks.size() >= 15, "picked backends: " + picks);
        Assertions.assertTrue(top * 5 <= total, "top backend got " + top + " of " + total + ": " + picks);
    }

    @Test
    public void testFailoverConsistentHashPickIsSharedAcrossFrontendsAndStable() throws ComputeGroupException {
        Config.enable_cloud_multi_replica = false;
        Config.enable_immediate_be_assign = false;
        Config.enable_cloud_failover_consistent_hash = true;
        List<Backend> backends = drainBackend(createAliveBackends(PLACEMENT_BE_NUM + 1), DRAINED_BE_ID);
        setupClusterWithLookup(backends);

        for (int i = 0; i < 64; i++) {
            CloudReplica onFirstFe = createReplica(REPLICA_ID + i, PARTITION_ID, i);
            onFirstFe.updateClusterToPrimaryBe(CLUSTER_ID_1, DRAINED_BE_ID);
            CloudReplica onSecondFe = createReplica(REPLICA_ID + i, PARTITION_ID, i);
            onSecondFe.updateClusterToPrimaryBe(CLUSTER_ID_1, DRAINED_BE_ID);
            long picked = onFirstFe.getBackendIdWithClusterId(CLUSTER_ID_1);
            Assertions.assertEquals(picked, onSecondFe.getBackendIdWithClusterId(CLUSTER_ID_1));

            long unrelatedBeId = picked == FIRST_BE_ID ? FIRST_BE_ID + 1 : FIRST_BE_ID;
            setupClusterWithLookup(drainBackend(backends, unrelatedBeId));
            CloudReplica afterUnrelatedDrain = createReplica(REPLICA_ID + i, PARTITION_ID, i);
            afterUnrelatedDrain.updateClusterToPrimaryBe(CLUSTER_ID_1, DRAINED_BE_ID);
            Assertions.assertEquals(picked, afterUnrelatedDrain.getBackendIdWithClusterId(CLUSTER_ID_1));
            setupClusterWithLookup(backends);
        }
    }

    @Test
    public void testFailoverConsistentHashKeepsModuloForInitialPlacement() throws ComputeGroupException {
        Config.enable_cloud_multi_replica = false;
        Config.enable_immediate_be_assign = false;
        setupClusterWithLookup(createAliveBackends(PLACEMENT_BE_NUM + 1));

        for (int i = 0; i < 64; i++) {
            Config.enable_cloud_failover_consistent_hash = false;
            long legacy = createReplica(REPLICA_ID + i, PARTITION_ID, i).getBackendIdWithClusterId(CLUSTER_ID_1);
            Config.enable_cloud_failover_consistent_hash = true;
            Assertions.assertEquals(legacy,
                    createReplica(REPLICA_ID + i, PARTITION_ID, i).getBackendIdWithClusterId(CLUSTER_ID_1));
        }
    }

    @Test
    public void testFailoverConsistentHashKeysOnBucketIndexOrReplicaId() throws ComputeGroupException {
        Config.enable_cloud_multi_replica = false;
        Config.enable_immediate_be_assign = false;
        Config.enable_cloud_failover_consistent_hash = true;
        List<Backend> backends = drainBackend(createAliveBackends(PLACEMENT_BE_NUM + 1), DRAINED_BE_ID);
        setupClusterWithLookup(backends);
        long[] candidateBeIds = backends.stream().filter(Backend::isQueryAvailable)
                .mapToLong(Backend::getId).toArray();

        for (int i = 0; i < 64; i++) {
            CloudReplica withBucket = createReplica(REPLICA_ID + i, PARTITION_ID, i);
            withBucket.updateClusterToPrimaryBe(CLUSTER_ID_1, DRAINED_BE_ID);
            Assertions.assertEquals(CloudRendezvousHash.pickBackendId(PARTITION_ID, i, candidateBeIds),
                    withBucket.getBackendIdWithClusterId(CLUSTER_ID_1));

            CloudReplica withoutBucket = createReplica(REPLICA_ID + 1000 + i, PARTITION_ID, -1);
            withoutBucket.updateClusterToPrimaryBe(CLUSTER_ID_1, DRAINED_BE_ID);
            Assertions.assertEquals(
                    CloudRendezvousHash.pickBackendId(PARTITION_ID, REPLICA_ID + 1000 + i, candidateBeIds),
                    withoutBucket.getBackendIdWithClusterId(CLUSTER_ID_1));
        }
    }
}
