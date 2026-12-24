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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.TabletSlidingWindowAccessStats;
import org.apache.doris.cloud.datasource.CloudInternalCatalog;
import org.apache.doris.cloud.persist.UpdateCloudReplicaInfo;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;

import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public class CloudTabletRebalancerTest {

    private boolean oldEnableActiveScheduling;
    private long oldActiveTabletIdsRefreshIntervalSecond;
    private int oldForceInactiveAfterRounds;
    private int oldWarmupBatchSize;

    @BeforeEach
    public void setUp() {
        oldEnableActiveScheduling = Config.enable_cloud_active_tablet_priority_scheduling;
        oldActiveTabletIdsRefreshIntervalSecond = Config.cloud_active_tablet_ids_refresh_interval_second;
        oldForceInactiveAfterRounds = Config.cloud_active_unbalanced_force_inactive_after_rounds;
        oldWarmupBatchSize = Config.cloud_warm_up_batch_size;
        Config.enable_cloud_active_tablet_priority_scheduling = true;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_cloud_active_tablet_priority_scheduling = oldEnableActiveScheduling;
        Config.cloud_active_tablet_ids_refresh_interval_second = oldActiveTabletIdsRefreshIntervalSecond;
        Config.cloud_active_unbalanced_force_inactive_after_rounds = oldForceInactiveAfterRounds;
        Config.cloud_warm_up_batch_size = oldWarmupBatchSize;
    }

    private static class TestRebalancer extends CloudTabletRebalancer {
        private final Set<Long> internalDbIds = new HashSet<>();

        TestRebalancer() {
            this(null);
        }

        TestRebalancer(CloudSystemInfoService cloudSystemInfoService) {
            super(cloudSystemInfoService);
        }

        void setInternalDbIds(Set<Long> ids) {
            internalDbIds.clear();
            internalDbIds.addAll(ids);
        }

        @Override
        protected boolean isInternalDbId(Long dbId) {
            return dbId != null && internalDbIds.contains(dbId);
        }
    }

    private static class CapacityTrackingRebalancer extends TestRebalancer {
        private final List<Integer> globalTabletSetInitialCapacities = new ArrayList<>();
        private final List<Integer> routeInfoListInitialCapacities = new ArrayList<>();

        @Override
        protected Set<Long> newGlobalTabletSet(int initialCapacity) {
            globalTabletSetInitialCapacities.add(initialCapacity);
            return super.newGlobalTabletSet(initialCapacity);
        }

        @Override
        protected <T> List<T> newRouteInfoList(int initialCapacity) {
            routeInfoListInitialCapacities.add(initialCapacity);
            return super.newRouteInfoList(initialCapacity);
        }
    }

    private static class SnapshotCapacityTrackingRebalancer extends TestRebalancer {
        private final List<Integer> snapshotTabletSetInitialCapacities = new ArrayList<>();

        @Override
        protected Set<Long> newSnapshotTabletSet(int expectedSize) {
            snapshotTabletSetInitialCapacities.add(expectedSize);
            return super.newSnapshotTabletSet(expectedSize);
        }
    }

    private static class CountingConcurrentHashMap<K, V> extends ConcurrentHashMap<K, V> {
        private int computeIfAbsentCalls;
        private int getCalls;
        private int putIfAbsentCalls;

        @Override
        public V computeIfAbsent(K key, Function<? super K, ? extends V> mappingFunction) {
            computeIfAbsentCalls++;
            return super.computeIfAbsent(key, mappingFunction);
        }

        @Override
        public V get(Object key) {
            getCalls++;
            return super.get(key);
        }

        @Override
        public V putIfAbsent(K key, V value) {
            putIfAbsentCalls++;
            return super.putIfAbsent(key, value);
        }
    }

    private static class IteratorRejectingList<E> extends AbstractList<E> {
        private final E element;

        IteratorRejectingList(E element) {
            this.element = element;
        }

        @Override
        public E get(int index) {
            if (index != 0) {
                throw new IndexOutOfBoundsException(String.valueOf(index));
            }
            return element;
        }

        @Override
        public int size() {
            return 1;
        }

        @Override
        public java.util.Iterator<E> iterator() {
            throw new AssertionError("replica traversal must not allocate an iterator");
        }
    }

    private static class EmptyLookupRejectingMap<K, V> extends ConcurrentHashMap<K, V> {
        @Override
        public V get(Object key) {
            throw new AssertionError("an empty inflight map must not allocate and probe a composite key");
        }
    }

    private static void setField(Object obj, String name, Object value) throws Exception {
        Field f = CloudTabletRebalancer.class.getDeclaredField(name);
        f.setAccessible(true);
        f.set(obj, value);
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object obj, String name) throws Exception {
        Field f = CloudTabletRebalancer.class.getDeclaredField(name);
        f.setAccessible(true);
        return (T) f.get(obj);
    }

    @SuppressWarnings("unchecked")
    private static <T> T invokePrivate(Object obj, String method, Class<?>[] types, Object[] args) throws Exception {
        Method m = CloudTabletRebalancer.class.getDeclaredMethod(method, types);
        m.setAccessible(true);
        return (T) m.invoke(obj, args);
    }

    @SuppressWarnings("unchecked")
    private static <T> T invokePrivate(Object obj, String method, int parameterCount, Object[] args)
            throws Exception {
        Method target = null;
        for (Method candidate : CloudTabletRebalancer.class.getDeclaredMethods()) {
            if (candidate.getName().equals(method) && candidate.getParameterCount() == parameterCount) {
                target = candidate;
                break;
            }
        }
        Assertions.assertNotNull(target, "Cannot find method " + method);
        target.setAccessible(true);
        return (T) target.invoke(obj, args);
    }

    private static class RouteMaps {
        private final ConcurrentHashMap<Long, Set<Long>> global = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> byTable =
                new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                byPartition = new ConcurrentHashMap<>();
    }

    private static LongOpenHashSet tableTablets(
            Map<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> byTable, long tableId, long beId) {
        Long2ObjectOpenHashMap<LongOpenHashSet> beToTablets = byTable.get(tableId);
        LongOpenHashSet tablets = beToTablets == null ? null : beToTablets.get(beId);
        return tablets == null ? new LongOpenHashSet() : tablets;
    }

    private static LongArrayList partitionTablets(
            Map<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>> byPartition,
            long partitionId, long indexId, long beId) {
        Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>> indexToTablets = byPartition.get(partitionId);
        Long2ObjectOpenHashMap<LongArrayList> beToTablets = indexToTablets == null ? null
                : indexToTablets.get(indexId);
        LongArrayList tablets = beToTablets == null ? null : beToTablets.get(beId);
        return tablets == null ? new LongArrayList() : tablets;
    }

    @Test
    public void testInfightTabletIsStaticAndPreservesHashCode() throws Exception {
        long tabletId = 50_001L;
        String clusterId = "cluster-a";
        Class<?> infightTabletClass = null;
        for (Class<?> nestedClass : CloudTabletRebalancer.class.getDeclaredClasses()) {
            if (nestedClass.getSimpleName().equals("InfightTablet")) {
                infightTabletClass = nestedClass;
                break;
            }
        }
        Assertions.assertNotNull(infightTabletClass);
        Assertions.assertTrue(Modifier.isStatic(infightTabletClass.getModifiers()));
        Constructor<?> constructor = infightTabletClass.getDeclaredConstructor(long.class, String.class);
        constructor.setAccessible(true);
        Object infightTablet = constructor.newInstance(tabletId, clusterId);

        int expectedHashCode = 31 * (31 + Long.hashCode(tabletId)) + clusterId.hashCode();
        Assertions.assertEquals(expectedHashCode, infightTablet.hashCode());
    }

    @Test
    public void testMissingBackendCleanupPreservesSameTabletInOtherCluster() throws Exception {
        CloudSystemInfoService systemInfoService = Mockito.mock(CloudSystemInfoService.class);
        Backend recentlyDeadBackend = Mockito.mock(Backend.class);
        Mockito.when(systemInfoService.getComputeGroupById(Mockito.anyString())).thenReturn(null);
        Mockito.when(systemInfoService.getBackend(10L)).thenReturn(null);
        Mockito.when(systemInfoService.getBackend(20L)).thenReturn(recentlyDeadBackend);
        Mockito.when(recentlyDeadBackend.isAlive()).thenReturn(false);
        Mockito.when(recentlyDeadBackend.getLastUpdateMs()).thenReturn(System.currentTimeMillis());

        TestRebalancer rebalancer = new TestRebalancer(systemInfoService);
        setField(rebalancer, "clusterToBes", Collections.emptyMap());
        setField(rebalancer, "globalBalanceTypeEnum", BalanceTypeEnum.ASYNC_WARMUP);
        Class<?> tabletClass = Arrays.stream(CloudTabletRebalancer.class.getDeclaredClasses())
                .filter(nestedClass -> nestedClass.getSimpleName().equals("InfightTablet"))
                .findFirst().orElseThrow();
        Constructor<?> tabletConstructor = tabletClass.getDeclaredConstructor(long.class, String.class);
        tabletConstructor.setAccessible(true);
        Class<?> taskClass = Arrays.stream(CloudTabletRebalancer.class.getDeclaredClasses())
                .filter(nestedClass -> nestedClass.getSimpleName().equals("InfightTask"))
                .findFirst().orElseThrow();
        Constructor<?> taskConstructor = taskClass.getDeclaredConstructor(CloudTabletRebalancer.class);
        taskConstructor.setAccessible(true);
        Object missingClusterKey = tabletConstructor.newInstance(50_001L, "missing-cluster");
        Object existingClusterKey = tabletConstructor.newInstance(50_001L, "existing-cluster");
        Object missingBackendTask = taskConstructor.newInstance(rebalancer);
        Object existingBackendTask = taskConstructor.newInstance(rebalancer);
        Field destBeField = taskClass.getDeclaredField("destBe");
        destBeField.setAccessible(true);
        destBeField.setLong(missingBackendTask, 10L);
        destBeField.setLong(existingBackendTask, 20L);
        Field tabletIdField = taskClass.getDeclaredField("pickedTabletId");
        tabletIdField.setAccessible(true);
        tabletIdField.set(missingBackendTask, 50_001L);
        tabletIdField.set(existingBackendTask, 50_001L);
        Map<Object, Object> inflightTasks = new ConcurrentHashMap<>();
        inflightTasks.put(missingClusterKey, missingBackendTask);
        inflightTasks.put(existingClusterKey, existingBackendTask);
        setField(rebalancer, "tabletToInfightTask", inflightTasks);

        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            rebalancer.checkInflightWarmUpCacheAsync();
        }

        Assertions.assertFalse(inflightTasks.containsKey(missingClusterKey));
        Assertions.assertTrue(inflightTasks.containsKey(existingClusterKey));
    }

    @Test
    public void testCloudReplicaReturnsStoredBoxedPrimaryBackendId() throws Exception {
        CloudReplica replica = new CloudReplica();
        String clusterId = "cluster-a";
        long backendId = 60_001L;
        replica.updateClusterToPrimaryBe(clusterId, backendId);

        Method method = CloudReplica.class.getDeclaredMethod(
                "getNonColocatedPrimaryBackendId", String.class);
        method.setAccessible(true);
        Long first = (Long) method.invoke(replica, clusterId);
        Long second = (Long) method.invoke(replica, clusterId);

        Assertions.assertEquals(backendId, first);
        Assertions.assertSame(first, second);
    }

    @Test
    public void testSystemInfoServiceLooksUpBackendWithBoxedId() throws Exception {
        SystemInfoService systemInfoService = new SystemInfoService();
        Long backendId = Long.valueOf(60_001L);
        Backend backend = new Backend(backendId, "127.0.0.1", 9050);
        systemInfoService.addBackend(backend);

        Method method = SystemInfoService.class.getDeclaredMethod("getBackendByIdWithBoxedId", Long.class);
        Backend actual = (Backend) method.invoke(systemInfoService, backendId);

        Assertions.assertSame(backend, actual);
    }

    @Test
    public void testRouteRebuildDoesNotUsePrimitivePrimaryBackendPath() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";
        Tablet tablet = mockTablet(tabletId);
        CloudReplica replica = (CloudReplica) tablet.getReplicas().get(0);
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tablet, clusterId, beId)) {
            boolean completed = invokePrivate(rebalancer, "completeRouteInfo",
                    new Class<?>[] {}, new Object[] {});
            Assertions.assertTrue(completed);
            rebalancer.statRouteInfo();
        }

        Mockito.verify(replica, Mockito.never()).getPrimaryBackend(clusterId, false);
    }

    @Test
    public void testStatRouteInfoTraversesReplicasWithoutIterator() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";
        Tablet tablet = mockTablet(tabletId);
        CloudReplica replica = (CloudReplica) tablet.getReplicas().get(0);
        Mockito.when(tablet.getReplicas()).thenReturn(new IteratorRejectingList<Replica>(replica));
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tablet, clusterId, beId)) {
            rebalancer.statRouteInfo();
        }
    }

    @Test
    public void testStatRouteInfoSkipsCompositeKeyForEmptyInflightMap() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";
        Tablet tablet = mockTablet(tabletId);
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));
        setField(rebalancer, "tabletToInfightTask", new EmptyLookupRejectingMap<>());

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tablet, clusterId, beId)) {
            rebalancer.statRouteInfo();
        }
    }

    @Test
    public void testCompleteRouteInfoPresizesRouteListsFromIndexTablets() throws Exception {
        CapacityTrackingRebalancer rebalancer = new CapacityTrackingRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, beId, 3)) {
            boolean completed = invokePrivate(rebalancer, "completeRouteInfo",
                    new Class<?>[] {}, new Object[] {});

            Assertions.assertTrue(completed);
            Assertions.assertEquals(List.of(3, 3), rebalancer.routeInfoListInitialCapacities);
        }
    }

    @Test
    public void testCompleteRouteInfoDoesNotPresizeUnusedColocateRouteLists() throws Exception {
        CapacityTrackingRebalancer rebalancer = new CapacityTrackingRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, beId, 3, true)) {
            boolean completed = invokePrivate(rebalancer, "completeRouteInfo",
                    new Class<?>[] {}, new Object[] {});

            Assertions.assertTrue(completed);
            Assertions.assertEquals(List.of(0, 0), rebalancer.routeInfoListInitialCapacities);
        }
    }

    @Test
    public void testSnapshotTabletSetsUseOnePresizedResultPerRequest() throws Exception {
        SnapshotCapacityTrackingRebalancer rebalancer = new SnapshotCapacityTrackingRebalancer();
        Long beId = 60_001L;
        ConcurrentHashMap<Long, Set<Long>> primary = new ConcurrentHashMap<>();
        primary.put(beId, Set.of(50_001L, 50_002L));
        ConcurrentHashMap<Long, Set<Long>> colocate = new ConcurrentHashMap<>();
        colocate.put(beId, Set.of(50_002L, 50_003L));
        ConcurrentHashMap<Long, Set<Long>> secondary = new ConcurrentHashMap<>();
        secondary.put(beId, Set.of(50_003L, 50_004L));
        setField(rebalancer, "beToTabletsGlobal", primary);
        setField(rebalancer, "beToColocateTabletsGlobal", colocate);
        setField(rebalancer, "beToTabletsGlobalInSecondary", secondary);

        Assertions.assertEquals(Set.of(50_001L, 50_002L, 50_003L),
                rebalancer.getSnapshotTabletsInPrimaryByBeId(beId));
        Assertions.assertEquals(Set.of(50_003L, 50_004L),
                rebalancer.getSnapshotTabletsInSecondaryByBeId(beId));
        Assertions.assertEquals(Set.of(50_001L, 50_002L, 50_003L, 50_004L),
                rebalancer.getSnapshotTabletsInPrimaryAndSecondaryByBeId(beId));

        Assertions.assertEquals(List.of(4, 2, 6),
                rebalancer.snapshotTabletSetInitialCapacities);
        Assertions.assertInstanceOf(LongOpenHashSet.class, rebalancer.getSnapshotTabletsInPrimaryByBeId(beId));
    }

    @Test
    public void testSnapshotTabletSetsRemainEmptyForUnknownBackend() {
        SnapshotCapacityTrackingRebalancer rebalancer = new SnapshotCapacityTrackingRebalancer();
        Long unknownBeId = 60_001L;

        Assertions.assertTrue(rebalancer.getSnapshotTabletsInPrimaryByBeId(unknownBeId).isEmpty());
        Assertions.assertTrue(rebalancer.getSnapshotTabletsInSecondaryByBeId(unknownBeId).isEmpty());
        Assertions.assertTrue(rebalancer.getSnapshotTabletsInPrimaryAndSecondaryByBeId(unknownBeId).isEmpty());
        Assertions.assertEquals(List.of(0, 0, 0),
                rebalancer.snapshotTabletSetInitialCapacities);
    }

    @Test
    public void testGetTabletNumByBackendIdCountsPublishedPrimaryAndColocateSets() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        long beId = 10_001L;
        ConcurrentHashMap<Long, Set<Long>> current = new ConcurrentHashMap<>();
        current.put(beId, new LongOpenHashSet(new long[] {1L, 2L, 3L}));
        ConcurrentHashMap<Long, Set<Long>> colocate = new ConcurrentHashMap<>();
        colocate.put(beId, new HashSet<>(Set.of(3L, 4L)));
        setField(rebalancer, "beToTabletsGlobal", current);
        setField(rebalancer, "beToColocateTabletsGlobal", colocate);

        Assertions.assertEquals(5, rebalancer.getTabletNumByBackendId(beId));
        Assertions.assertEquals(0, rebalancer.getTabletNumByBackendId(10_002L));

        ConcurrentHashMap<Long, Set<Long>> future = new ConcurrentHashMap<>();
        future.put(beId, new LongOpenHashSet(new long[] {1L, 2L}));
        setField(rebalancer, "futureBeToTabletsGlobal", future);
        Assertions.assertEquals(4, rebalancer.getTabletNumByBackendId(beId));
    }

    @Test
    public void testFillBeToTabletsReusesBoxedIdsAcrossIndexes() {
        TestRebalancer rebalancer = new TestRebalancer();
        Long beId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;

        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();

        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, tabletId,
                current.global, current.byTable, current.byPartition);
        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, tabletId,
                future.global, future.byTable, future.byPartition);

        assertSameRouteIds(beId, tableId, partitionId, indexId, tabletId, current);
        assertSameRouteIds(beId, tableId, partitionId, indexId, tabletId, future);
    }

    @Test
    public void testFillBeToTabletsAddsDuplicateRouteOnce() {
        TestRebalancer rebalancer = new TestRebalancer();
        long beId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;
        RouteMaps routes = new RouteMaps();

        // e.g. two replicas of the same tablet routed to the same backend
        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, 5L,
                routes.global, routes.byTable, routes.byPartition);
        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, 5L,
                routes.global, routes.byTable, routes.byPartition);
        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, 6L,
                routes.global, routes.byTable, routes.byPartition);

        Assertions.assertEquals(Set.of(5L, 6L), routes.global.get(beId));
        Assertions.assertEquals(Set.of(5L, 6L), tableTablets(routes.byTable, tableId, beId));
        Assertions.assertEquals(List.of(5L, 6L), partitionTablets(routes.byPartition, partitionId, indexId, beId));
    }

    @Test
    public void testTransferTabletReusesSelectedBoxedIdsAcrossCurrentAndFutureIndexes() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long srcBe = 10_001L;
        Long destBe = 10_002L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();
        initializeRouteMaps(rebalancer, current, future, srcBe, tableId, partitionId, indexId, tabletId);

        try (MockedStatic<Env> ignored = mockTabletMeta(tabletId, tableId, partitionId, indexId)) {
            boolean moved = invokePrivate(rebalancer, "transferTablet", 6,
                    new Object[] {tabletId, srcBe, destBe, "cluster-a",
                            CloudTabletRebalancer.BalanceType.GLOBAL, new ArrayList<UpdateCloudReplicaInfo>()});

            Assertions.assertTrue(moved);
            assertSameRouteIds(destBe, tableId, partitionId, indexId, tabletId, current);
            assertSameRouteIds(destBe, tableId, partitionId, indexId, tabletId, future);
            assertNotRouted(srcBe, tableId, partitionId, indexId, tabletId, current);
            assertNotRouted(srcBe, tableId, partitionId, indexId, tabletId, future);
        }
    }

    @Test
    public void testPreheatTabletReusesSelectedBoxedIdsInFutureIndexes() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long srcBe = 10_001L;
        Long destBe = 10_002L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();
        initializeRouteMaps(rebalancer, current, future, srcBe, tableId, partitionId, indexId, tabletId);
        setField(rebalancer, "cloudSystemInfoService", mockBackendService(srcBe, destBe));
        Config.cloud_warm_up_batch_size = 10;

        try (MockedStatic<Env> ignored = mockTabletMeta(tabletId, tableId, partitionId, indexId)) {
            boolean moved = invokePrivate(rebalancer, "preheatAndUpdateTablet", 5,
                    new Object[] {tabletId, srcBe, destBe, "cluster-a", CloudTabletRebalancer.BalanceType.GLOBAL});

            Assertions.assertTrue(moved);
            assertSameRouteIds(destBe, tableId, partitionId, indexId, tabletId, future);
        }
    }

    @Test
    public void testWarmupRollbackRestoresSelectedBoxedIdsInFutureIndexes() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long srcBe = 10_001L;
        Long destBe = 10_002L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();
        initializeRouteMaps(rebalancer, current, future, srcBe, tableId, partitionId, indexId, tabletId);
        setField(rebalancer, "cloudSystemInfoService", mockBackendService(srcBe, destBe));
        Config.cloud_warm_up_batch_size = 10;

        try (MockedStatic<Env> ignored = mockTabletMeta(tabletId, tableId, partitionId, indexId)) {
            boolean moved = invokePrivate(rebalancer, "preheatAndUpdateTablet", 5,
                    new Object[] {tabletId, srcBe, destBe, "cluster-a", CloudTabletRebalancer.BalanceType.GLOBAL});
            Assertions.assertTrue(moved);

            Map<?, ?> warmupBatches = getField(rebalancer, "warmupBatches");
            Object batch = warmupBatches.values().iterator().next();
            Field tasksField = batch.getClass().getDeclaredField("tasks");
            tasksField.setAccessible(true);
            Object task = ((List<?>) tasksField.get(batch)).get(0);
            invokePrivate(rebalancer, "revertWarmupState", new Class<?>[] {task.getClass()}, new Object[] {task});

            assertSameRouteIds(srcBe, tableId, partitionId, indexId, tabletId, future);
            assertNotRouted(destBe, tableId, partitionId, indexId, tabletId, future);
        }
    }

    @Test
    public void testWarmupRollbackReusesInflightBoxedTabletIdAfterRouteRebuild() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long srcBe = 10_001L;
        Long destBe = 10_002L;
        Long dbId = 15_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        String clusterId = "cluster-a";
        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();
        initializeRouteMaps(rebalancer, current, future, srcBe, tableId, partitionId, indexId, tabletId);
        setField(rebalancer, "cloudSystemInfoService", mockBackendService(srcBe, destBe));
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(srcBe, destBe)));
        setField(rebalancer, "allBes", Set.of(srcBe, destBe));
        Config.cloud_warm_up_batch_size = 10;

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, srcBe)) {
            boolean moved = invokePrivate(rebalancer, "preheatAndUpdateTablet", 5,
                    new Object[] {tabletId, srcBe, destBe, clusterId,
                            CloudTabletRebalancer.BalanceType.GLOBAL});
            Assertions.assertTrue(moved);

            Map<?, ?> warmupBatches = getField(rebalancer, "warmupBatches");
            Object batch = warmupBatches.values().iterator().next();
            Field tasksField = batch.getClass().getDeclaredField("tasks");
            tasksField.setAccessible(true);
            Object task = ((List<?>) tasksField.get(batch)).get(0);

            rebalancer.statRouteInfo();
            invokePrivate(rebalancer, "handleWarmupBatchFailure",
                    new Class<?>[] {List.class, Exception.class},
                    new Object[] {Collections.singletonList(task), null});
            invokePrivate(rebalancer, "processFailedWarmupTasks", new Class<?>[] {}, new Object[] {});

            ConcurrentHashMap<Long, Set<Long>> rebuiltCurrentGlobal = getField(rebalancer, "beToTabletsGlobal");
            ConcurrentHashMap<Long, Set<Long>> rebuiltFutureGlobal = getField(
                    rebalancer, "futureBeToTabletsGlobal");
            ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> rebuiltCurrentByTable = getField(
                    rebalancer, "beToTabletsInTable");
            ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> rebuiltFutureByTable = getField(
                    rebalancer, "futureBeToTabletsInTable");
            ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                    rebuiltCurrentByPartition = getField(rebalancer, "partitionToTablets");
            ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                    rebuiltFutureByPartition = getField(rebalancer, "futurePartitionToTablets");
            Assertions.assertEquals(Set.of(tabletId), rebuiltCurrentGlobal.get(srcBe));
            Assertions.assertEquals(Set.of(tabletId), rebuiltFutureGlobal.get(srcBe));
            Assertions.assertFalse(rebuiltFutureGlobal.getOrDefault(destBe, Set.of()).contains(tabletId));
            Assertions.assertEquals(Set.of(tabletId), tableTablets(rebuiltCurrentByTable, tableId, srcBe));
            Assertions.assertEquals(Set.of(tabletId), tableTablets(rebuiltFutureByTable, tableId, srcBe));
            Assertions.assertEquals(List.of(tabletId),
                    partitionTablets(rebuiltCurrentByPartition, partitionId, indexId, srcBe));
            Assertions.assertEquals(List.of(tabletId),
                    partitionTablets(rebuiltFutureByPartition, partitionId, indexId, srcBe));
            Assertions.assertTrue(tableTablets(rebuiltFutureByTable, tableId, destBe).isEmpty());
            Assertions.assertTrue(partitionTablets(rebuiltFutureByPartition, partitionId, indexId, destBe).isEmpty());
        }
    }

    @Test
    public void testStatRouteInfoPresizesGlobalTabletSetsFromPreviousRoute() throws Exception {
        CapacityTrackingRebalancer rebalancer = new CapacityTrackingRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";

        ConcurrentHashMap<Long, Set<Long>> previousCurrent = new ConcurrentHashMap<>();
        previousCurrent.put(beId, Set.of(1L, 2L, 3L));
        ConcurrentHashMap<Long, Set<Long>> previousFuture = new ConcurrentHashMap<>();
        previousFuture.put(beId, Set.of(1L, 2L, 3L, 4L, 5L));
        setField(rebalancer, "beToTabletsGlobal", previousCurrent);
        setField(rebalancer, "futureBeToTabletsGlobal", previousFuture);
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, beId)) {
            rebalancer.statRouteInfo();
        }

        Assertions.assertEquals(List.of(3, 5), rebalancer.globalTabletSetInitialCapacities);
        ConcurrentHashMap<Long, Set<Long>> current = getField(rebalancer, "beToTabletsGlobal");
        ConcurrentHashMap<Long, Set<Long>> future = getField(rebalancer, "futureBeToTabletsGlobal");
        Assertions.assertEquals(Set.of(tabletId), current.get(beId));
        Assertions.assertEquals(Set.of(tabletId), future.get(beId));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testStatRouteInfoPresizesLargeGlobalTabletSetsWithoutBound() throws Exception {
        CapacityTrackingRebalancer rebalancer = new CapacityTrackingRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";

        // larger than the 65536 bound used by the concurrent sets, an open hash set must not grow by rehashing
        Set<Long> largePreviousTablets = Mockito.mock(Set.class);
        Mockito.when(largePreviousTablets.size()).thenReturn(100_000);
        ConcurrentHashMap<Long, Set<Long>> previousCurrent = new ConcurrentHashMap<>();
        previousCurrent.put(beId, largePreviousTablets);
        ConcurrentHashMap<Long, Set<Long>> previousFuture = new ConcurrentHashMap<>();
        previousFuture.put(beId, largePreviousTablets);
        setField(rebalancer, "beToTabletsGlobal", previousCurrent);
        setField(rebalancer, "futureBeToTabletsGlobal", previousFuture);
        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, beId)) {
            rebalancer.statRouteInfo();
        }

        Assertions.assertEquals(List.of(100_000, 100_000),
                rebalancer.globalTabletSetInitialCapacities);
        ConcurrentHashMap<Long, Set<Long>> current = getField(rebalancer, "beToTabletsGlobal");
        ConcurrentHashMap<Long, Set<Long>> future = getField(rebalancer, "futureBeToTabletsGlobal");
        Assertions.assertInstanceOf(LongOpenHashSet.class, current.get(beId));
        Assertions.assertInstanceOf(LongOpenHashSet.class, future.get(beId));
        Assertions.assertEquals(Set.of(tabletId), current.get(beId));
        Assertions.assertEquals(Set.of(tabletId), future.get(beId));
    }

    @Test
    public void testSnapshotDoesNotMissUnmovedTabletsWhileTabletsAreMoving() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        long beA = 10_001L;
        long beB = 10_002L;
        long tableId = 20_001L;
        long stablePartitionId = 30_001L;
        long movingPartitionId = 30_002L;
        long indexId = 40_001L;
        int stableNum = 20_000;
        int movingNum = 2_000;
        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();
        // tablets 0 .. stableNum - 1 stay on beA, the others keep moving between beA and beB
        for (long tabletId = 0; tabletId < stableNum + movingNum; tabletId++) {
            long partitionId = tabletId < stableNum ? stablePartitionId : movingPartitionId;
            rebalancer.fillBeToTablets(beA, tableId, partitionId, indexId, tabletId,
                    current.global, current.byTable, current.byPartition);
            rebalancer.fillBeToTablets(beA, tableId, partitionId, indexId, tabletId,
                    future.global, future.byTable, future.byPartition);
        }
        setField(rebalancer, "beToTabletsGlobal", current.global);
        setField(rebalancer, "beToTabletsInTable", current.byTable);
        setField(rebalancer, "partitionToTablets", current.byPartition);
        setField(rebalancer, "futureBeToTabletsGlobal", future.global);
        setField(rebalancer, "futureBeToTabletsInTable", future.byTable);
        setField(rebalancer, "futurePartitionToTablets", future.byPartition);

        AtomicBoolean writerDone = new AtomicBoolean(false);
        AtomicReference<Throwable> readerError = new AtomicReference<>();
        AtomicInteger snapshots = new AtomicInteger();
        CountDownLatch readerStarted = new CountDownLatch(1);
        Thread reader = new Thread(() -> {
            try {
                readerStarted.countDown();
                // do-while: take at least one snapshot even if the writer finishes first
                do {
                    Set<Long> snapshot = rebalancer.getSnapshotTabletsInPrimaryAndSecondaryByBeId(beA);
                    for (long tabletId = 0; tabletId < stableNum; tabletId++) {
                        if (!snapshot.contains(tabletId)) {
                            throw new AssertionError("snapshot misses unmoved tablet " + tabletId);
                        }
                    }
                    int tabletNum = rebalancer.getTabletNumByBackendId(beA);
                    if (tabletNum < stableNum || tabletNum > stableNum + movingNum) {
                        throw new AssertionError("tablet num " + tabletNum + " is outside the published range");
                    }
                    snapshots.incrementAndGet();
                } while (!writerDone.get() && readerError.get() == null);
            } catch (Throwable t) {
                readerError.set(t);
            }
        }, "snapshot-reader");

        // updateBeToTablets looks up the tablet meta from Env, the static mock only works in this thread
        try (MockedStatic<Env> ignored = mockAnyTabletMeta(tableId, movingPartitionId, indexId)) {
            reader.start();
            Method update = null;
            for (Method method : CloudTabletRebalancer.class.getDeclaredMethods()) {
                if (method.getName().equals("updateBeToTablets") && method.getParameterCount() == 6) {
                    update = method;
                }
            }
            Assertions.assertNotNull(update);
            update.setAccessible(true);
            // start writing only after the reader is running, so that they overlap
            Assertions.assertTrue(readerStarted.await(30, TimeUnit.SECONDS));
            for (int round = 0; round < 20 && readerError.get() == null; round++) {
                long src = round % 2 == 0 ? beA : beB;
                long dest = round % 2 == 0 ? beB : beA;
                for (long tabletId = stableNum; tabletId < stableNum + movingNum; tabletId++) {
                    update.invoke(rebalancer, tabletId, src, dest, current.global, current.byTable,
                            current.byPartition);
                    update.invoke(rebalancer, tabletId, src, dest, future.global, future.byTable,
                            future.byPartition);
                }
            }
        } finally {
            writerDone.set(true);
            reader.join(30_000L);
        }

        Assertions.assertNull(readerError.get(), () -> "reader failed: " + readerError.get());
        Assertions.assertTrue(snapshots.get() > 0);
        Assertions.assertEquals(stableNum + movingNum, current.global.get(beA).size());
        Assertions.assertTrue(current.global.get(beB).isEmpty());
        Assertions.assertEquals(stableNum + movingNum, rebalancer.getTabletNumByBackendId(beA));
        Assertions.assertEquals(0, rebalancer.getTabletNumByBackendId(beB));
    }

    private static MockedStatic<Env> mockAnyTabletMeta(Long tableId, Long partitionId, Long indexId) {
        Env env = Mockito.mock(Env.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        TabletMeta tabletMeta = Mockito.mock(TabletMeta.class);
        Mockito.when(env.getTabletInvertedIndex()).thenReturn(invertedIndex);
        Mockito.when(invertedIndex.getTabletMeta(Mockito.anyLong())).thenReturn(tabletMeta);
        Mockito.when(tabletMeta.getTableId()).thenReturn(tableId);
        Mockito.when(tabletMeta.getPartitionId()).thenReturn(partitionId);
        Mockito.when(tabletMeta.getIndexId()).thenReturn(indexId);
        MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        return mockedEnv;
    }

    @Test
    public void testStatRouteInfoUsesZeroCapacityForNewBackend() throws Exception {
        CapacityTrackingRebalancer rebalancer = new CapacityTrackingRebalancer();
        Long dbId = 10_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        Long beId = 60_001L;
        String clusterId = "cluster-a";

        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(beId)));
        setField(rebalancer, "allBes", Set.of(beId));

        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, beId)) {
            rebalancer.statRouteInfo();
        }

        Assertions.assertEquals(List.of(0, 0), rebalancer.globalTabletSetInitialCapacities);
    }

    @Test
    public void testReleaseSchedulingIndexesKeepsGlobalRoutesAndAllowsNextRebuild() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        Long srcBe = 10_001L;
        Long dbId = 15_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        String clusterId = "cluster-a";
        RouteMaps current = new RouteMaps();
        RouteMaps future = new RouteMaps();
        initializeRouteMaps(rebalancer, current, future, srcBe, tableId, partitionId, indexId, tabletId);

        invokePrivate(rebalancer, "releaseSchedulingIndexes", new Class<?>[] {}, new Object[] {});

        ConcurrentHashMap<Long, Set<Long>> currentGlobal = getField(rebalancer, "beToTabletsGlobal");
        ConcurrentHashMap<Long, Set<Long>> futureGlobal = getField(rebalancer, "futureBeToTabletsGlobal");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> releasedCurrentByTable =
                getField(rebalancer, "beToTabletsInTable");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> releasedFutureByTable =
                getField(rebalancer, "futureBeToTabletsInTable");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                releasedCurrentByPartition = getField(rebalancer, "partitionToTablets");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                releasedFutureByPartition = getField(rebalancer, "futurePartitionToTablets");
        Assertions.assertSame(current.global, currentGlobal);
        Assertions.assertSame(future.global, futureGlobal);
        Assertions.assertNotSame(current.byTable, releasedCurrentByTable);
        Assertions.assertNotSame(future.byTable, releasedFutureByTable);
        Assertions.assertNotSame(current.byPartition, releasedCurrentByPartition);
        Assertions.assertNotSame(future.byPartition, releasedFutureByPartition);
        Assertions.assertTrue(releasedCurrentByTable.isEmpty());
        Assertions.assertTrue(releasedFutureByTable.isEmpty());
        Assertions.assertTrue(releasedCurrentByPartition.isEmpty());
        Assertions.assertTrue(releasedFutureByPartition.isEmpty());

        setField(rebalancer, "clusterToBes", Collections.singletonMap(clusterId, List.of(srcBe)));
        setField(rebalancer, "allBes", Set.of(srcBe));
        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, srcBe)) {
            rebalancer.statRouteInfo();
        }

        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> rebuiltCurrentByTable =
                getField(rebalancer, "beToTabletsInTable");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> rebuiltFutureByTable =
                getField(rebalancer, "futureBeToTabletsInTable");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                rebuiltCurrentByPartition = getField(rebalancer, "partitionToTablets");
        ConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                rebuiltFutureByPartition = getField(rebalancer, "futurePartitionToTablets");
        Assertions.assertEquals(Set.of(tabletId), tableTablets(rebuiltCurrentByTable, tableId, srcBe));
        Assertions.assertEquals(Set.of(tabletId), tableTablets(rebuiltFutureByTable, tableId, srcBe));
        Assertions.assertEquals(List.of(tabletId),
                partitionTablets(rebuiltCurrentByPartition, partitionId, indexId, srcBe));
        Assertions.assertEquals(List.of(tabletId),
                partitionTablets(rebuiltFutureByPartition, partitionId, indexId, srcBe));
    }

    @Test
    public void testRunAfterCatalogReadyReleasesSchedulingIndexesWhenMigrationFails() throws Exception {
        Long srcBe = 10_001L;
        Long destBe = 10_002L;
        Long dbId = 15_001L;
        Long tableId = 20_001L;
        Long partitionId = 30_001L;
        Long indexId = 40_001L;
        Long tabletId = 50_001L;
        String clusterId = "cluster-a";
        CloudSystemInfoService systemInfoService = Mockito.mock(CloudSystemInfoService.class);
        Backend srcBackend = Mockito.mock(Backend.class);
        Mockito.when(systemInfoService.getAllBackendIds()).thenReturn(List.of(srcBe));
        Mockito.when(systemInfoService.getBackend(srcBe)).thenReturn(srcBackend);
        Mockito.when(srcBackend.getCloudClusterId()).thenReturn(clusterId);
        TestRebalancer rebalancer = new TestRebalancer(systemInfoService);
        rebalancer.addTabletMigrationTask(srcBe, destBe);

        boolean oldEnableCloudMultiReplica = Config.enable_cloud_multi_replica;
        Config.enable_cloud_multi_replica = false;
        try (MockedStatic<Env> ignored = mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, srcBe)) {
            TabletInvertedIndex invertedIndex = Env.getCurrentEnv().getTabletInvertedIndex();
            Mockito.when(invertedIndex.getTabletMeta(tabletId))
                    .thenThrow(new RuntimeException("injected migration failure"));

            RuntimeException exception = Assertions.assertThrows(
                    RuntimeException.class, rebalancer::runAfterCatalogReady);

            Assertions.assertEquals("injected migration failure", exception.getMessage());
            ConcurrentHashMap<Long, Set<Long>> currentGlobal = getField(rebalancer, "beToTabletsGlobal");
            Assertions.assertEquals(Set.of(tabletId), currentGlobal.get(srcBe));
            Assertions.assertTrue(((Map<?, ?>) getField(rebalancer, "beToTabletsInTable")).isEmpty());
            Assertions.assertTrue(((Map<?, ?>) getField(rebalancer, "futureBeToTabletsInTable")).isEmpty());
            Assertions.assertTrue(((Map<?, ?>) getField(rebalancer, "partitionToTablets")).isEmpty());
            Assertions.assertTrue(((Map<?, ?>) getField(rebalancer, "futurePartitionToTablets")).isEmpty());
        } finally {
            Config.enable_cloud_multi_replica = oldEnableCloudMultiReplica;
        }
    }

    private static void initializeRouteMaps(TestRebalancer rebalancer, RouteMaps current, RouteMaps future,
            Long srcBe, Long tableId, Long partitionId, Long indexId, Long tabletId) throws Exception {
        rebalancer.fillBeToTablets(srcBe, tableId, partitionId, indexId, tabletId,
                current.global, current.byTable, current.byPartition);
        rebalancer.fillBeToTablets(srcBe, tableId, partitionId, indexId, tabletId,
                future.global, future.byTable, future.byPartition);
        setField(rebalancer, "beToTabletsGlobal", current.global);
        setField(rebalancer, "beToTabletsInTable", current.byTable);
        setField(rebalancer, "partitionToTablets", current.byPartition);
        setField(rebalancer, "futureBeToTabletsGlobal", future.global);
        setField(rebalancer, "futureBeToTabletsInTable", future.byTable);
        setField(rebalancer, "futurePartitionToTablets", future.byPartition);
    }

    private static MockedStatic<Env> mockTabletMeta(Long tabletId, Long tableId, Long partitionId, Long indexId) {
        Env env = Mockito.mock(Env.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        TabletMeta tabletMeta = Mockito.mock(TabletMeta.class);
        CloudInternalCatalog catalog = Mockito.spy(new CloudInternalCatalog());
        Mockito.when(env.getTabletInvertedIndex()).thenReturn(invertedIndex);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(invertedIndex.getTabletMeta(tabletId)).thenReturn(tabletMeta);
        Mockito.when(tabletMeta.getTableId()).thenReturn(tableId);
        Mockito.when(tabletMeta.getPartitionId()).thenReturn(partitionId);
        Mockito.when(tabletMeta.getIndexId()).thenReturn(indexId);
        MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
        return mockedEnv;
    }

    private static MockedStatic<Env> mockRouteEnvironment(Long dbId, Long tableId, Long partitionId,
            Long indexId, Long tabletId, String clusterId, Long srcBe) {
        return mockRouteEnvironment(dbId, tableId, partitionId, indexId, tabletId, clusterId, srcBe, 1, false);
    }

    private static MockedStatic<Env> mockRouteEnvironment(Long dbId, Long tableId, Long partitionId,
            Long indexId, Long tabletId, String clusterId, Long srcBe, int tabletCount) {
        return mockRouteEnvironment(
                dbId, tableId, partitionId, indexId, tabletId, clusterId, srcBe, tabletCount, false);
    }

    private static MockedStatic<Env> mockRouteEnvironment(Long dbId, Long tableId, Long partitionId,
            Long indexId, Long tabletId, String clusterId, Long srcBe, int tabletCount, boolean colocated) {
        return mockRouteEnvironment(dbId, tableId, partitionId, indexId, mockTablet(tabletId),
                clusterId, srcBe, tabletCount, colocated);
    }

    private static Tablet mockTablet(long tabletId) {
        Tablet tablet = Mockito.mock(Tablet.class);
        CloudReplica replica = Mockito.mock(CloudReplica.class);
        Mockito.when(tablet.getId()).thenReturn(tabletId);
        Mockito.when(tablet.getReplicas()).thenReturn(Collections.singletonList(replica));
        return tablet;
    }

    private static MockedStatic<Env> mockRouteEnvironment(Long dbId, Long tableId, Long partitionId,
            Long indexId, Tablet tablet, String clusterId, Long srcBe) {
        return mockRouteEnvironment(dbId, tableId, partitionId, indexId, tablet, clusterId, srcBe, 1, false);
    }

    private static MockedStatic<Env> mockRouteEnvironment(Long dbId, Long tableId, Long partitionId,
            Long indexId, Tablet tablet, String clusterId, Long srcBe, int tabletCount, boolean colocated) {
        Env env = Mockito.mock(Env.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        TabletMeta tabletMeta = Mockito.mock(TabletMeta.class);
        CloudInternalCatalog catalog = Mockito.spy(new CloudInternalCatalog());
        ColocateTableIndex colocateTableIndex = Mockito.mock(ColocateTableIndex.class);
        Database database = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Partition partition = Mockito.mock(Partition.class);
        MaterializedIndex index = Mockito.mock(MaterializedIndex.class);
        CloudReplica replica = (CloudReplica) tablet.getReplicas().get(0);
        Backend primaryBackend = Mockito.mock(Backend.class);
        SystemInfoService systemInfoService = Mockito.mock(SystemInfoService.class);
        Long tabletId = tablet.getId();

        Mockito.when(env.getTabletInvertedIndex()).thenReturn(invertedIndex);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getClusterInfo()).thenReturn(systemInfoService);
        Mockito.when(invertedIndex.getTabletMeta(tabletId)).thenReturn(tabletMeta);
        Mockito.when(tabletMeta.getTableId()).thenReturn(tableId);
        Mockito.when(tabletMeta.getPartitionId()).thenReturn(partitionId);
        Mockito.when(tabletMeta.getIndexId()).thenReturn(indexId);
        Mockito.when(catalog.getDbIds()).thenReturn(Collections.singletonList(dbId));
        Mockito.when(catalog.getDbNullable(dbId)).thenReturn(database);
        Mockito.when(database.getTables()).thenReturn(Collections.singletonList(table));
        Mockito.when(database.getId()).thenReturn(dbId);
        Mockito.when(table.isManagedTable()).thenReturn(true);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(colocateTableIndex.isColocateTable(tableId)).thenReturn(colocated);
        Mockito.when(table.getAllPartitions()).thenReturn(Collections.singletonList(partition));
        Mockito.when(partition.getId()).thenReturn(partitionId);
        Mockito.when(partition.getMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE))
                .thenReturn(Collections.singletonList(index));
        Mockito.when(partition.getMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE, true))
                .thenReturn(Collections.singletonList(index));
        Mockito.when(index.getId()).thenReturn(indexId);
        Mockito.when(index.getTablets()).thenReturn(Collections.nCopies(tabletCount, tablet));
        Mockito.when(replica.getNonColocatedPrimaryBackendId(clusterId)).thenReturn(srcBe);
        Mockito.when(systemInfoService.getBackendByIdWithBoxedId(srcBe)).thenReturn(primaryBackend);
        Mockito.when(replica.getPrimaryBackend(clusterId, false)).thenReturn(primaryBackend);
        Mockito.when(primaryBackend.getId()).thenReturn(srcBe);
        Mockito.when(primaryBackend.isQueryAvailable()).thenReturn(true);

        MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
        mockedEnv.when(Env::getCurrentColocateIndex).thenReturn(colocateTableIndex);
        mockedEnv.when(Env::getCurrentSystemInfo).thenReturn(systemInfoService);
        return mockedEnv;
    }

    private static CloudSystemInfoService mockBackendService(Long srcBe, Long destBe) {
        CloudSystemInfoService systemInfoService = Mockito.mock(CloudSystemInfoService.class);
        Mockito.when(systemInfoService.getBackend(srcBe)).thenReturn(Mockito.mock(Backend.class));
        Mockito.when(systemInfoService.getBackend(destBe)).thenReturn(Mockito.mock(Backend.class));
        return systemInfoService;
    }

    // The outer maps keep the selected boxed ids; the global, table and partition containers keep primitive
    // tablet ids, so only their contents are checked.
    private static void assertSameRouteIds(Long beId, Long tableId, Long partitionId, Long indexId,
            Long tabletId, RouteMaps routeMaps) {
        assertSameStoredId(beId, routeMaps.global);
        assertSameStoredId(tableId, routeMaps.byTable);
        assertSameStoredId(partitionId, routeMaps.byPartition);
        Assertions.assertInstanceOf(LongOpenHashSet.class, routeMaps.global.get(beId));
        Assertions.assertTrue(routeMaps.global.get(beId).contains(tabletId));
        Assertions.assertTrue(tableTablets(routeMaps.byTable, tableId, beId).contains(tabletId.longValue()));
        Assertions.assertEquals(List.of(tabletId),
                partitionTablets(routeMaps.byPartition, partitionId, indexId, beId));
    }

    private static void assertNotRouted(Long beId, Long tableId, Long partitionId, Long indexId,
            Long tabletId, RouteMaps routeMaps) {
        Set<Long> globalTablets = routeMaps.global.get(beId);
        Assertions.assertTrue(globalTablets == null || !globalTablets.contains(tabletId));
        Assertions.assertFalse(tableTablets(routeMaps.byTable, tableId, beId).contains(tabletId.longValue()));
        Assertions.assertFalse(partitionTablets(routeMaps.byPartition, partitionId, indexId, beId)
                .contains(tabletId.longValue()));
    }

    private static <V> void assertSameStoredId(Long expected, Map<Long, V> map) {
        Long stored = map.keySet().stream().filter(expected::equals).findFirst().orElseThrow();
        Assertions.assertSame(expected, stored);
    }

    @Test
    public void testFillBeToTabletsUsesComputedContainers() {
        TestRebalancer rebalancer = new TestRebalancer();
        long beId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long indexId = 4L;

        CountingConcurrentHashMap<Long, Set<Long>> globalBeToTablets = new CountingConcurrentHashMap<>();
        CountingConcurrentHashMap<Long, Long2ObjectOpenHashMap<LongOpenHashSet>> beToTabletsInTable =
                new CountingConcurrentHashMap<>();
        CountingConcurrentHashMap<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>
                partToTablets = new CountingConcurrentHashMap<>();

        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, 5L,
                globalBeToTablets, beToTabletsInTable, partToTablets);
        rebalancer.fillBeToTablets(beId, tableId, partitionId, indexId, 6L,
                globalBeToTablets, beToTabletsInTable, partToTablets);

        // the concurrent outer maps are only accessed through computeIfAbsent
        assertComputedContainerUsed(globalBeToTablets);
        assertComputedContainerUsed(beToTabletsInTable);
        assertComputedContainerUsed(partToTablets);
        Assertions.assertEquals(Set.of(5L, 6L), globalBeToTablets.get(beId));
        Assertions.assertEquals(Set.of(5L, 6L), tableTablets(beToTabletsInTable, tableId, beId));
        Assertions.assertEquals(List.of(5L, 6L), partitionTablets(partToTablets, partitionId, indexId, beId));
    }

    private static void assertComputedContainerUsed(CountingConcurrentHashMap<?, ?> map) {
        Assertions.assertEquals(2, map.computeIfAbsentCalls);
        Assertions.assertEquals(0, map.putIfAbsentCalls);
        Assertions.assertEquals(0, map.getCalls);
    }

    @Test
    public void testPickTabletPreferCold_picksColdWhenAvailable() throws Exception {
        TestRebalancer r = new TestRebalancer();
        setField(r, "rand", new Random(1));

        Set<Long> tabletIds = new HashSet<>();
        tabletIds.add(100L); // hot
        tabletIds.add(200L); // cold

        Set<Long> activeIds = new LongOpenHashSet(new long[] {100L});

        Set<Long> picked = new HashSet<>();

        Long pickedTabletId = invokePrivate(r, "pickTabletPreferCold",
                new Class<?>[] {long.class, Collection.class, Set.class, Set.class},
                new Object[] {1L, tabletIds, activeIds, picked});

        Assertions.assertNotNull(pickedTabletId);
        Assertions.assertEquals(200L, pickedTabletId.longValue(), "Should prefer cold tablet when available");
    }

    @Test
    public void testPickTabletPreferCold_primitiveCandidates() throws Exception {
        TestRebalancer r = new TestRebalancer();
        setField(r, "rand", new Random(1));
        Set<Long> activeIds = new LongOpenHashSet(new long[] {100L});

        // partition index: list, table: set; 200 is cold, 100 is hot, 300 is already picked
        List<Collection<Long>> candidates = List.of(LongArrayList.wrap(new long[] {100L, 200L, 300L}),
                new LongOpenHashSet(new long[] {100L, 200L, 300L}));
        for (Collection<Long> tabletIds : candidates) {
            Set<Long> picked = new LongOpenHashSet(new long[] {300L});
            Long cold = invokePrivate(r, "pickTabletPreferCold",
                    new Class<?>[] {long.class, Collection.class, Set.class, Set.class},
                    new Object[] {1L, tabletIds, activeIds, picked});
            Assertions.assertEquals(200L, cold.longValue());

            picked.add(200L);
            Long hot = invokePrivate(r, "pickTabletPreferCold",
                    new Class<?>[] {long.class, Collection.class, Set.class, Set.class},
                    new Object[] {1L, tabletIds, activeIds, picked});
            Assertions.assertEquals(100L, hot.longValue(), "Should fall back to the hot tablet");

            picked.add(100L);
            Assertions.assertNull(invokePrivate(r, "pickTabletPreferCold",
                    new Class<?>[] {long.class, Collection.class, Set.class, Set.class},
                    new Object[] {1L, tabletIds, activeIds, picked}));
        }
    }

    @Test
    public void testPickTabletPreferCold_fallbackRandomWhenStatsUnavailable() throws Exception {
        TestRebalancer r = new TestRebalancer();
        setField(r, "rand", new Random(1));

        Set<Long> tabletIds = new HashSet<>();
        tabletIds.add(300L);

        // active stats unavailable -> activeIds empty or cache null
        Set<Long> activeIds = new LongOpenHashSet();
        Set<Long> picked = new HashSet<>();

        Long pickedTabletId = invokePrivate(r, "pickTabletPreferCold",
                new Class<?>[] {long.class, Collection.class, Set.class, Set.class},
                new Object[] {1L, tabletIds, activeIds, picked});

        Assertions.assertNotNull(pickedTabletId);
        Assertions.assertEquals(300L, pickedTabletId.longValue());
    }

    @Test
    public void testGetActiveTabletIdsUsesPrimitiveSet() throws Exception {
        TestRebalancer rebalancer = new TestRebalancer();
        TabletSlidingWindowAccessStats stats = Mockito.mock(TabletSlidingWindowAccessStats.class);
        Mockito.when(stats.getTopNActive(Config.cloud_active_partition_scheduling_topn)).thenReturn(List.of(
                new TabletSlidingWindowAccessStats.AccessStatsResult(100L, 1L, 0L, 1L, 1.0, 0.0),
                new TabletSlidingWindowAccessStats.AccessStatsResult(200L, 1L, 0L, 1L, 1.0, 0.0)));

        try (MockedStatic<TabletSlidingWindowAccessStats> mocked =
                     Mockito.mockStatic(TabletSlidingWindowAccessStats.class)) {
            mocked.when(TabletSlidingWindowAccessStats::getInstance).thenReturn(stats);
            Set<Long> ids = invokePrivate(rebalancer, "getActiveTabletIds", new Class<?>[] {}, new Object[] {});
            Assertions.assertInstanceOf(LongOpenHashSet.class, ids);
            Assertions.assertEquals(Set.of(100L, 200L), ids);

            Mockito.when(stats.getTopNActive(Config.cloud_active_partition_scheduling_topn))
                    .thenReturn(Collections.emptyList());
            Set<Long> empty = invokePrivate(rebalancer, "getActiveTabletIds", new Class<?>[] {}, new Object[] {});
            Assertions.assertInstanceOf(LongOpenHashSet.class, empty);
            Assertions.assertTrue(empty.isEmpty());
        }
    }

    @Test
    public void testTableEntryComparator_ordersByDbActiveThenTableActiveThenIdDesc() throws Exception {
        TestRebalancer r = new TestRebalancer();
        r.setInternalDbIds(Collections.emptySet()); // no internal db

        // tableId -> dbId
        Map<Long, Long> tableToDb = new HashMap<>();
        tableToDb.put(10L, 1L);
        tableToDb.put(11L, 1L);
        tableToDb.put(20L, 2L);
        setField(r, "tableIdToDbId", new ConcurrentHashMap<>(tableToDb));

        // db active
        Map<Long, Long> dbActive = new HashMap<>();
        dbActive.put(1L, 5L);
        dbActive.put(2L, 1L);
        setField(r, "dbIdToActiveCount", new ConcurrentHashMap<>(dbActive));

        // table active
        Map<Long, Long> tableActive = new HashMap<>();
        tableActive.put(10L, 2L);
        tableActive.put(11L, 2L);
        tableActive.put(20L, 100L); // should still lose because dbActive(2)=1 < dbActive(1)=5
        setField(r, "tableIdToActiveCount", new ConcurrentHashMap<>(tableActive));

        Comparator<Map.Entry<Long, Long2ObjectOpenHashMap<LongOpenHashSet>>> cmp =
                invokePrivate(r, "tableEntryComparator", new Class<?>[] {}, new Object[] {});

        List<Map.Entry<Long, Long2ObjectOpenHashMap<LongOpenHashSet>>> list = new ArrayList<>();
        list.add(new AbstractMap.SimpleEntry<>(10L, new Long2ObjectOpenHashMap<>()));
        list.add(new AbstractMap.SimpleEntry<>(11L, new Long2ObjectOpenHashMap<>()));
        list.add(new AbstractMap.SimpleEntry<>(20L, new Long2ObjectOpenHashMap<>()));

        list.sort(cmp);

        // dbId=1 entries first, and for tableId tie-breaker is desc (11 before 10)
        Assertions.assertEquals(11L, list.get(0).getKey());
        Assertions.assertEquals(10L, list.get(1).getKey());
        Assertions.assertEquals(20L, list.get(2).getKey());
    }

    @Test
    public void testTableEntryComparator_internalDbLast() throws Exception {
        TestRebalancer r = new TestRebalancer();
        r.setInternalDbIds(Collections.singleton(1L)); // dbId=1 is internal

        Map<Long, Long> tableToDb = new HashMap<>();
        tableToDb.put(10L, 1L);
        tableToDb.put(20L, 2L);
        setField(r, "tableIdToDbId", new ConcurrentHashMap<>(tableToDb));
        setField(r, "dbIdToActiveCount", new ConcurrentHashMap<>());
        setField(r, "tableIdToActiveCount", new ConcurrentHashMap<>());

        Comparator<Map.Entry<Long, Long2ObjectOpenHashMap<LongOpenHashSet>>> cmp =
                invokePrivate(r, "tableEntryComparator", new Class<?>[] {}, new Object[] {});

        List<Map.Entry<Long, Long2ObjectOpenHashMap<LongOpenHashSet>>> list = new ArrayList<>();
        list.add(new AbstractMap.SimpleEntry<>(10L, new Long2ObjectOpenHashMap<>()));
        list.add(new AbstractMap.SimpleEntry<>(20L, new Long2ObjectOpenHashMap<>()));
        list.sort(cmp);

        Assertions.assertEquals(20L, list.get(0).getKey());
        Assertions.assertEquals(10L, list.get(1).getKey(), "Internal db table should be scheduled last");
    }

    @Test
    public void testPartitionEntryComparator_internalDbLastAndIdDescTieBreak() throws Exception {
        TestRebalancer r = new TestRebalancer();
        r.setInternalDbIds(Collections.singleton(1L)); // dbId=1 is internal

        Map<Long, Long> partToDb = new HashMap<>();
        partToDb.put(100L, 1L); // internal
        partToDb.put(200L, 2L); // normal
        partToDb.put(201L, 2L); // normal
        setField(r, "partitionIdToDbId", new ConcurrentHashMap<>(partToDb));

        Map<Long, Long> dbActive = new HashMap<>();
        dbActive.put(1L, 100L);
        dbActive.put(2L, 100L);
        setField(r, "dbIdToActiveCount", new ConcurrentHashMap<>(dbActive));

        Map<Long, Long> partActive = new HashMap<>();
        partActive.put(200L, 1L);
        partActive.put(201L, 1L);
        setField(r, "partitionIdToActiveCount", new ConcurrentHashMap<>(partActive));

        @SuppressWarnings("unchecked")
        Comparator<Map.Entry<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>> cmp =
                invokePrivate(r, "partitionEntryComparator", new Class<?>[] {}, new Object[] {});

        List<Map.Entry<Long, Long2ObjectOpenHashMap<Long2ObjectOpenHashMap<LongArrayList>>>> list = new ArrayList<>();
        list.add(new AbstractMap.SimpleEntry<>(100L, new Long2ObjectOpenHashMap<>()));
        list.add(new AbstractMap.SimpleEntry<>(200L, new Long2ObjectOpenHashMap<>()));
        list.add(new AbstractMap.SimpleEntry<>(201L, new Long2ObjectOpenHashMap<>()));
        list.sort(cmp);

        // normal db first; for 200 vs 201 (same dbActive, same partActive) tie-breaker is id desc => 201 first
        Assertions.assertEquals(201L, list.get(0).getKey());
        Assertions.assertEquals(200L, list.get(1).getKey());
        Assertions.assertEquals(100L, list.get(2).getKey(), "Internal db partition should be scheduled last");
    }

    @Test
    public void testShouldForceInactivePhase_afterConsecutiveUnbalancedRounds() throws Exception {
        TestRebalancer r = new TestRebalancer();
        Config.cloud_active_unbalanced_force_inactive_after_rounds = 3;

        boolean forceRound1 = invokePrivate(r, "shouldForceInactivePhase",
                new Class<?>[] {boolean.class}, new Object[] {false});
        boolean forceRound2 = invokePrivate(r, "shouldForceInactivePhase",
                new Class<?>[] {boolean.class}, new Object[] {false});
        boolean forceRound3 = invokePrivate(r, "shouldForceInactivePhase",
                new Class<?>[] {boolean.class}, new Object[] {false});

        Assertions.assertFalse(forceRound1);
        Assertions.assertFalse(forceRound2);
        Assertions.assertTrue(forceRound3);
        Assertions.assertEquals(0, (int) getField(r, "consecutiveActiveUnbalancedRounds"));

        boolean forceAfterBalanced = invokePrivate(r, "shouldForceInactivePhase",
                new Class<?>[] {boolean.class}, new Object[] {true});
        Assertions.assertFalse(forceAfterBalanced);
        Assertions.assertEquals(0, (int) getField(r, "consecutiveActiveUnbalancedRounds"));
    }

    @Test
    public void testShouldRefreshActiveTabletIds_respectsIntervalAndClamp() throws Exception {
        TestRebalancer r = new TestRebalancer();

        Config.cloud_active_tablet_ids_refresh_interval_second = 60L;
        setField(r, "lastActiveTabletIdsRefreshMs", 0L);
        boolean firstRound = invokePrivate(r, "shouldRefreshActiveTabletIds",
                new Class<?>[] {long.class}, new Object[] {1000L});
        Assertions.assertTrue(firstRound);

        setField(r, "lastActiveTabletIdsRefreshMs", 1000L);
        boolean beforeInterval = invokePrivate(r, "shouldRefreshActiveTabletIds",
                new Class<?>[] {long.class}, new Object[] {60000L});
        boolean atInterval = invokePrivate(r, "shouldRefreshActiveTabletIds",
                new Class<?>[] {long.class}, new Object[] {61000L});
        Assertions.assertFalse(beforeInterval);
        Assertions.assertTrue(atInterval);

        Config.cloud_active_tablet_ids_refresh_interval_second = 0L; // clamp to 1s
        setField(r, "lastActiveTabletIdsRefreshMs", 1000L);
        boolean beforeClampInterval = invokePrivate(r, "shouldRefreshActiveTabletIds",
                new Class<?>[] {long.class}, new Object[] {1500L});
        boolean atClampInterval = invokePrivate(r, "shouldRefreshActiveTabletIds",
                new Class<?>[] {long.class}, new Object[] {2000L});
        Assertions.assertFalse(beforeClampInterval);
        Assertions.assertTrue(atClampInterval);
    }

    @Test
    public void testMigrateTabletsForSmoothUpgrade_emptyQueueReturnsFalse() throws Exception {
        TestRebalancer r = new TestRebalancer();
        boolean migrated = invokePrivate(r, "migrateTabletsForSmoothUpgrade", new Class<?>[] {}, new Object[] {});
        Assertions.assertFalse(migrated);
    }

    @Test
    public void testResetCloudBalanceMetric_clearsMetricForAllClusters() throws Exception {
        CloudSystemInfoService systemInfoService = Mockito.mock(CloudSystemInfoService.class);
        TestRebalancer r = new TestRebalancer();
        setField(r, "cloudSystemInfoService", systemInfoService);

        Map<String, List<Long>> clusterToBes = new HashMap<>();
        clusterToBes.put("cluster-a", Collections.singletonList(1L));
        clusterToBes.put("cluster-b", Collections.singletonList(2L));
        setField(r, "clusterToBes", clusterToBes);

        Mockito.when(systemInfoService.getClusterNameByClusterId("cluster-a")).thenReturn("compute_cluster_a");
        Mockito.when(systemInfoService.getClusterNameByClusterId("cluster-b")).thenReturn("compute_cluster_b");

        try (MockedStatic<MetricRepo> metricRepo = Mockito.mockStatic(MetricRepo.class)) {
            invokePrivate(r, "resetCloudBalanceMetric",
                    new Class<?>[] {CloudTabletRebalancer.StatType.class},
                    new Object[] {CloudTabletRebalancer.StatType.PARTITION});

            metricRepo.verify(() -> MetricRepo.updateClusterCloudBalanceNum(
                    "compute_cluster_a", "cluster-a", CloudTabletRebalancer.StatType.PARTITION, 0L));
            metricRepo.verify(() -> MetricRepo.updateClusterCloudBalanceNum(
                    "compute_cluster_b", "cluster-b", CloudTabletRebalancer.StatType.PARTITION, 0L));
        }
    }

    @Test
    public void testStaleRouteSweepGate() {
        boolean saved = Config.enable_cloud_replica_stale_route_clean;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            TestRebalancer rebalancer = new TestRebalancer();
            Set<Long> bes = new HashSet<>(Arrays.asList(1L, 2L));

            // no baseline yet, so sweep -- twice, to catch route writers in flight during the first pass
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(bes));
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(bes));
            // unchanged topology: nothing can have gone stale
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(bes));

            // a new backend strands nothing, so it does not trigger a sweep on its own
            Set<Long> grown = new HashSet<>(Arrays.asList(1L, 2L, 3L));
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(grown));
            // ... but it must have entered the baseline, so dropping it again is still seen as a removal
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(1L, 2L))));
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(1L, 2L))));
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(1L, 2L))));

            // a backend that disappeared triggers a sweep
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(1L))));

            // Cleanup must also run after the last compute group disappears.
            TestRebalancer lastGroupRebalancer = new TestRebalancer();
            Assertions.assertTrue(lastGroupRebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(1L))));
            Assertions.assertTrue(lastGroupRebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(1L))));
            Assertions.assertTrue(lastGroupRebalancer.staleRouteSweepNeeded(new HashSet<>()));
            Assertions.assertTrue(lastGroupRebalancer.staleRouteSweepNeeded(new HashSet<>()));
            Assertions.assertFalse(lastGroupRebalancer.staleRouteSweepNeeded(new HashSet<>()));
            Assertions.assertFalse(lastGroupRebalancer.staleRouteSweepNeeded(new HashSet<>(Arrays.asList(2L))));

            // turning the switch off drops the baseline so turning it back on sweeps again
            Config.enable_cloud_replica_stale_route_clean = false;
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(bes));
            Config.enable_cloud_replica_stale_route_clean = true;
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(bes));
        } finally {
            Config.enable_cloud_replica_stale_route_clean = saved;
        }
    }

    @Test
    public void testIsWithinWindow() {
        // normal (non-wrapping) window
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(12, 0), LocalTime.of(10, 0), LocalTime.of(14, 0)));
        Assertions.assertFalse(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(9, 59), LocalTime.of(10, 0), LocalTime.of(14, 0)));
        Assertions.assertFalse(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(14, 1), LocalTime.of(10, 0), LocalTime.of(14, 0)));
        // boundaries are inclusive
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(10, 0), LocalTime.of(10, 0), LocalTime.of(14, 0)));
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(14, 0), LocalTime.of(10, 0), LocalTime.of(14, 0)));

        // window across midnight, e.g. 23:00 - 06:00
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(23, 30), LocalTime.of(23, 0), LocalTime.of(6, 0)));
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(1, 0), LocalTime.of(23, 0), LocalTime.of(6, 0)));
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(23, 0), LocalTime.of(23, 0), LocalTime.of(6, 0)));
        Assertions.assertTrue(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(6, 0), LocalTime.of(23, 0), LocalTime.of(6, 0)));
        Assertions.assertFalse(CloudTabletRebalancer.isWithinWindow(
                LocalTime.of(12, 0), LocalTime.of(23, 0), LocalTime.of(6, 0)));
    }

    @Test
    public void testIsStaleRouteCleanTimeAllowedDefaultsToUnrestricted() {
        String savedStart = Config.cloud_tablet_rebalancer_stale_route_clean_start_time;
        String savedEnd = Config.cloud_tablet_rebalancer_stale_route_clean_end_time;
        try {
            TestRebalancer rebalancer = new TestRebalancer();

            // the actual default
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = "00:00";
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = "00:00";
            Assertions.assertTrue(rebalancer.isStaleRouteCleanTimeAllowed());

            // any equal start/end means unrestricted, not just the default value
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = "09:30";
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = "09:30";
            Assertions.assertTrue(rebalancer.isStaleRouteCleanTimeAllowed());

            // an unparseable configuration falls back to unrestricted rather than disabling cleanup
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = "not-a-time";
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = "18:00";
            Assertions.assertTrue(rebalancer.isStaleRouteCleanTimeAllowed());
        } finally {
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = savedStart;
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = savedEnd;
        }
    }

    @Test
    public void testStaleRouteSweepGateRespectsCleanWindow() {
        boolean savedClean = Config.enable_cloud_replica_stale_route_clean;
        String savedStart = Config.cloud_tablet_rebalancer_stale_route_clean_start_time;
        String savedEnd = Config.cloud_tablet_rebalancer_stale_route_clean_end_time;
        try {
            Config.enable_cloud_replica_stale_route_clean = true;
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = "00:00";
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = "00:00";
            TestRebalancer rebalancer = new TestRebalancer();
            Set<Long> bes = new HashSet<>(Arrays.asList(1L, 2L));
            // establish a clean baseline with no rounds pending
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(bes));
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(bes));
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(bes));

            // close the window (a 1-2 hour offset from "now" is never in it), then a backend disappears
            DateTimeFormatter fmt = DateTimeFormatter.ofPattern("HH:mm");
            LocalTime now = LocalTime.now(TimeUtils.getDorisZoneId());
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = now.plusHours(1).format(fmt);
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = now.plusHours(2).format(fmt);
            Set<Long> shrunk = new HashSet<>(Arrays.asList(1L));
            // the drop is detected (baseline advances) but the window blocks the sweep -- and the two
            // rounds it owes must not be drained by rounds that never actually ran
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(shrunk));
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(shrunk));
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(shrunk));

            // window opens: the two rounds owed from the earlier drop are still there, untouched
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = "00:00";
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = "00:00";
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(shrunk));
            Assertions.assertTrue(rebalancer.staleRouteSweepNeeded(shrunk));
            Assertions.assertFalse(rebalancer.staleRouteSweepNeeded(shrunk));
        } finally {
            Config.enable_cloud_replica_stale_route_clean = savedClean;
            Config.cloud_tablet_rebalancer_stale_route_clean_start_time = savedStart;
            Config.cloud_tablet_rebalancer_stale_route_clean_end_time = savedEnd;
        }
    }
}
