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

package org.apache.doris.qe;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.Reference;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendDistributedPlanWorkerManager;
import org.apache.doris.nereids.trees.plans.distribute.worker.DistributedPlanWorker;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BeSelectionPolicy;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TScanRangeLocation;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.util.List;
import java.util.Map;
import java.util.Set;

@Execution(ExecutionMode.SAME_THREAD)
public class SimpleSchedulerTest {

    private static Backend be1;
    private static Backend be2;
    private static Backend be3;
    private static Backend be4;
    private static Backend be5;

    @BeforeAll
    public static void setUp() {
        SimpleScheduler.init();
        Config.heartbeat_interval_second = 2;
        be1 = new Backend(1000L, "192.168.100.0", 9050);
        be2 = new Backend(1001L, "192.168.100.1", 9050);
        be3 = new Backend(1002L, "192.168.100.2", 9050);
        be4 = new Backend(1003L, "192.168.100.3", 9050);
        be5 = new Backend(1004L, "192.168.100.4", 9050);

        SystemInfoService systemInfoService = Env.getCurrentSystemInfo();
        for (Backend be : genBackends().values()) {
            systemInfoService.addBackend(be);
        }
    }

    private static Map<Long, Backend> genBackends() {
        Map<Long, Backend> map = Maps.newHashMap();
        map.put(be1.getId(), be1);
        map.put(be2.getId(), be2);
        map.put(be3.getId(), be3);
        map.put(be4.getId(), be4);
        map.put(be5.getId(), be5);
        return map;
    }

    @Test
    public void testGetHostNormal() throws UserException, InterruptedException {
        Reference<Long> ref = new Reference<Long>();
        ImmutableMap<Long, Backend> backends = ImmutableMap.copyOf(genBackends());

        List<TScanRangeLocation> locations = Lists.newArrayList();
        TScanRangeLocation scanRangeLocation1 = new TScanRangeLocation();
        scanRangeLocation1.setBackendId(be1.getId());
        locations.add(scanRangeLocation1);
        TScanRangeLocation scanRangeLocation2 = new TScanRangeLocation();
        scanRangeLocation2.setBackendId(be2.getId());
        locations.add(scanRangeLocation2);

        Thread t1 = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    boolean foundCandidate = false;
                    long start = System.currentTimeMillis();
                    for (int i = 0; i < 1000; i++) {
                        TNetworkAddress address = SimpleScheduler.getHost(locations.get(0).backend_id, locations, backends, ref);
                        Assertions.assertNotNull(address);
                        if (!foundCandidate && address.getHostname().equals(be2.getHost())) {
                            foundCandidate = true;
                        }
                    }
                    System.out.println("cost: " + (System.currentTimeMillis() - start));
                    Assertions.assertTrue(foundCandidate);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        });

        Thread t2 = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    long start = System.currentTimeMillis();
                    Set<String> resBackends = Sets.newHashSet();
                    for (int i = 0; i < 1000; i++) {
                        TNetworkAddress address = SimpleScheduler.getHost(backends, ref);
                        Assertions.assertNotNull(address);
                        resBackends.add(address.hostname);
                    }
                    System.out.println("cost: " + (System.currentTimeMillis() - start));
                    Assertions.assertTrue(resBackends.size() >= 4);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        });

        Thread t3 = new Thread(new Runnable() {
            @Override
            public void run() {
                for (int i = 0; i < 100; i++) {
                    SimpleScheduler.addToBlacklist(be1.getId(), "test");
                }
            }
        });

        SystemInfoService clusterInfoService = Env.getCurrentSystemInfo();
        be1.setAlive(false);
        clusterInfoService.addBackend(be1);
        t3.start();
        t3.join();

        // When t1 and t2 starts, be1 has already been in blacklist.
        t1.start();
        t2.start();

        t1.join();
        t2.join();

        Assertions.assertFalse(SimpleScheduler.isAvailable(be1));
        be1.setAlive(true);
        // Sleep 5s so that UpdateBlacklistThread will remove be1 from blacklist
        Thread.sleep(1000 * 5L);
        Assertions.assertTrue(SimpleScheduler.isAvailable(be1));
    }

    @Test
    public void testGetHostAbnormal() throws UserException, InterruptedException {
        Reference<Long> ref = new Reference<Long>();
        ImmutableMap<Long, Backend> backends = ImmutableMap.copyOf(genBackends());

        // 1. unknown backends
        List<TScanRangeLocation> locations = Lists.newArrayList();
        TScanRangeLocation scanRangeLocation1 = new TScanRangeLocation();
        scanRangeLocation1.setBackendId(2000L);
        locations.add(scanRangeLocation1);
        TScanRangeLocation scanRangeLocation2 = new TScanRangeLocation();
        scanRangeLocation2.setBackendId(2001L);
        locations.add(scanRangeLocation2);

        try {
            SimpleScheduler.getHost(locations.get(0).backend_id, locations, backends, ref);
            Assertions.fail();
        } catch (UserException e) {
            System.out.println(e.getMessage());
        }

        // 2. all backends in black list
        locations.clear();
        scanRangeLocation1 = new TScanRangeLocation();
        scanRangeLocation1.setBackendId(be1.getId());
        locations.add(scanRangeLocation1);
        scanRangeLocation2 = new TScanRangeLocation();
        scanRangeLocation2.setBackendId(be2.getId());
        locations.add(scanRangeLocation2);
        TScanRangeLocation scanRangeLocation3 = new TScanRangeLocation();
        scanRangeLocation3.setBackendId(be3.getId());
        locations.add(scanRangeLocation3);
        TScanRangeLocation scanRangeLocation4 = new TScanRangeLocation();
        scanRangeLocation4.setBackendId(be4.getId());
        locations.add(scanRangeLocation4);
        TScanRangeLocation scanRangeLocation5 = new TScanRangeLocation();
        scanRangeLocation5.setBackendId(be5.getId());
        locations.add(scanRangeLocation5);

        for (int i = 0; i <= Config.do_add_backend_black_list_threshold_count; i++) {
            be1.setAlive(false);
            be2.setAlive(false);
            be3.setAlive(false);
            be4.setAlive(false);
            be5.setAlive(false);
            SimpleScheduler.addToBlacklist(be1.getId(), "test");
            SimpleScheduler.addToBlacklist(be2.getId(), "test");
            SimpleScheduler.addToBlacklist(be3.getId(), "test");
            SimpleScheduler.addToBlacklist(be4.getId(), "test");
            SimpleScheduler.addToBlacklist(be5.getId(), "test");
        }

        try {
            SimpleScheduler.getHost(locations.get(0).backend_id, locations, backends, ref);
            Assertions.fail();
        } catch (UserException e) {
            System.out.println(e.getMessage());
        }

        be1.setAlive(true);
        be2.setAlive(true);
        be3.setAlive(true);
        be4.setAlive(true);
        be5.setAlive(true);
        Thread.sleep((Config.heartbeat_interval_second + 5) * 1000);
        Assertions.assertNotNull(SimpleScheduler.getHost(locations.get(0).backend_id, locations, backends, ref));
    }

    @Test
    public void testSessionDisableBackendBlackList() throws Exception {
        boolean originalDisableBlacklist = Config.disable_backend_black_list;
        Config.disable_backend_black_list = false;
        Reference<Long> ref = new Reference<>();
        ImmutableMap<Long, Backend> singleBeMap = ImmutableMap.of(be1.getId(), be1);
        TScanRangeLocation loc1 = new TScanRangeLocation();
        loc1.setBackendId(be1.getId());
        List<TScanRangeLocation> singleLocation = Lists.newArrayList(loc1);
        TNetworkAddress be1Addr = new TNetworkAddress(be1.getHost(), be1.getBePort());

        ConnectContext bypassCtx = new ConnectContext();
        bypassCtx.getSessionVariable().setDisableBackendBlackList(true);
        ConnectContext defaultCtx = new ConnectContext();
        long testCatalogId = 99999L;
        BackendDistributedPlanWorkerManager workerManager =
                new BackendDistributedPlanWorkerManager(bypassCtx, false, false);
        workerManager.addBackends(testCatalogId, singleBeMap);

        try {
            Assertions.assertFalse(SimpleScheduler.isBlacklistCheckDisabled(null));
            ConnectContext.remove();
            Assertions.assertFalse(SimpleScheduler.isBlacklistCheckDisabled());

            // 1. Alive blacklisted backend: bypassed only in the session with disable_backend_black_list=true.
            // Also call addToBlacklist under bypassCtx to confirm global blacklisting is not skipped.
            boolean verifiedAliveBlacklisted = false;
            for (int attempt = 0; attempt < 5; attempt++) {
                be1.setAlive(true);
                be1.setQueryDisabled(false);
                bypassCtx.setThreadLocalInfo();
                for (int i = 0; i <= Config.do_add_backend_black_list_threshold_count; i++) {
                    SimpleScheduler.addToBlacklist(be1.getId(), "session-bypass-test");
                }
                boolean availWithBypass = SimpleScheduler.isAvailable(be1);
                boolean nullAvailWithBypass = SimpleScheduler.isAvailable(null);
                TNetworkAddress hostWithBypass = SimpleScheduler.getHost(be1.getId(), singleLocation, singleBeMap, ref);
                TScanRangeLocation locWithBypass = SimpleScheduler.getLocation(loc1, singleLocation, singleBeMap, ref);
                TNetworkAddress anyHostWithBypass = SimpleScheduler.getHost(singleBeMap, ref);
                List<Backend> policyWithBypass = new BeSelectionPolicy.Builder()
                        .needQueryAvailable().build().getCandidateBackends(Lists.newArrayList(be1));
                String detailsWithBypass = be1.getDetailsForCreateReplica();

                // Verify explicit selectionContext works even when thread-local ConnectContext is unset.
                ConnectContext.remove();
                boolean availWithoutCtx = SimpleScheduler.isAvailable(be1);
                TNetworkAddress explicitBypassHost = SimpleScheduler.getHost(singleBeMap, ref, true);
                DistributedPlanWorker workerWithBypass = workerManager.randomAvailableWorker(testCatalogId);

                defaultCtx.setThreadLocalInfo();
                boolean availWithoutBypass = SimpleScheduler.isAvailable(be1);
                List<Backend> policyWithoutBypass = new BeSelectionPolicy.Builder()
                        .needQueryAvailable().build().getCandidateBackends(Lists.newArrayList(be1));
                String detailsWithoutBypass = be1.getDetailsForCreateReplica();
                if (!availWithoutBypass) {
                    Assertions.assertTrue(availWithBypass);
                    Assertions.assertFalse(nullAvailWithBypass);
                    Assertions.assertEquals(be1Addr, hostWithBypass);
                    Assertions.assertEquals(loc1, locWithBypass);
                    Assertions.assertEquals(be1Addr, anyHostWithBypass);
                    Assertions.assertEquals(1, policyWithBypass.size());
                    Assertions.assertEquals(be1.getId(), policyWithBypass.get(0).getId());
                    Assertions.assertFalse(detailsWithBypass.contains("is in black list"));
                    Assertions.assertFalse(availWithoutCtx);
                    Assertions.assertEquals(be1Addr, explicitBypassHost);
                    Assertions.assertEquals(be1.getId(), workerWithBypass.id());
                    Assertions.assertTrue(policyWithoutBypass.isEmpty());
                    Assertions.assertTrue(detailsWithoutBypass.contains("is in black list"));
                    verifiedAliveBlacklisted = true;
                    break;
                }
            }
            Assertions.assertTrue(verifiedAliveBlacklisted,
                    "Backend was evicted from blacklist before assertions completed");

            // 2. Query-disabled blacklisted backend: still rejected under bypass, without blaming blacklist.
            boolean verifiedQueryDisabled = false;
            for (int attempt = 0; attempt < 5; attempt++) {
                be1.setAlive(true);
                be1.setQueryDisabled(true);
                for (int i = 0; i <= Config.do_add_backend_black_list_threshold_count; i++) {
                    SimpleScheduler.addToBlacklist(be1.getId(), "query-disabled-test");
                }
                bypassCtx.setThreadLocalInfo();
                boolean availWithBypass = SimpleScheduler.isAvailable(be1);
                UserException bypassEx = Assertions.assertThrows(UserException.class,
                        () -> SimpleScheduler.getHost(be1.getId(), singleLocation, singleBeMap, ref));
                String detailsWithBypass = be1.getDetailsForCreateReplica();

                defaultCtx.setThreadLocalInfo();
                UserException defaultEx = Assertions.assertThrows(UserException.class,
                        () -> SimpleScheduler.getHost(be1.getId(), singleLocation, singleBeMap, ref));
                if (defaultEx.getMessage().contains("in black list")) {
                    Assertions.assertFalse(availWithBypass);
                    Assertions.assertTrue(bypassEx.getMessage().contains("disable query"));
                    Assertions.assertFalse(bypassEx.getMessage().contains("in black list"));
                    Assertions.assertFalse(detailsWithBypass.contains("is in black list"));
                    verifiedQueryDisabled = true;
                    break;
                }
            }
            Assertions.assertTrue(verifiedQueryDisabled,
                    "Backend was evicted from blacklist before query-disabled assertions completed");

            // 3. Dead backend: still rejected under bypass.
            be1.setQueryDisabled(false);
            be1.setAlive(false);
            bypassCtx.setThreadLocalInfo();
            Assertions.assertFalse(SimpleScheduler.isAvailable(be1));
            UserException deadEx = Assertions.assertThrows(UserException.class,
                    () -> SimpleScheduler.getHost(be1.getId(), singleLocation, singleBeMap, ref));
            Assertions.assertTrue(deadEx.getMessage().contains("not alive"));
            Assertions.assertFalse(deadEx.getMessage().contains("in black list"));

            // 4. Debug point blacklist hook works deterministically for an un-blacklisted alive backend
            //    and honors bypass.
            boolean originalEnableDebugPoints = Config.enable_debug_points;
            ImmutableMap<Long, Backend> singleBe2Map = ImmutableMap.of(be2.getId(), be2);
            TScanRangeLocation loc2 = new TScanRangeLocation();
            loc2.setBackendId(be2.getId());
            List<TScanRangeLocation> singleLoc2 = Lists.newArrayList(loc2);
            TNetworkAddress be2Addr = new TNetworkAddress(be2.getHost(), be2.getBePort());
            try {
                be2.setAlive(true);
                be2.setQueryDisabled(false);
                Config.enable_debug_points = true;
                DebugPointUtil.addDebugPointWithParams("SimpleScheduler.blacklist",
                        ImmutableMap.of("blacklistedBeIds", String.valueOf(be2.getId())));

                defaultCtx.setThreadLocalInfo();
                Assertions.assertFalse(SimpleScheduler.isAvailable(be2));
                UserException debugEx = Assertions.assertThrows(UserException.class,
                        () -> SimpleScheduler.getHost(be2.getId(), singleLoc2, singleBe2Map, ref));
                Assertions.assertTrue(debugEx.getMessage().contains("in black list(debug blacklisted)"));

                bypassCtx.setThreadLocalInfo();
                Assertions.assertTrue(SimpleScheduler.isAvailable(be2));
                Assertions.assertEquals(be2Addr,
                        SimpleScheduler.getHost(be2.getId(), singleLoc2, singleBe2Map, ref));
            } finally {
                DebugPointUtil.removeDebugPoint("SimpleScheduler.blacklist");
                Config.enable_debug_points = originalEnableDebugPoints;
            }
        } finally {
            be1.setAlive(true);
            be1.setQueryDisabled(false);
            Config.disable_backend_black_list = originalDisableBlacklist;
            ConnectContext.remove();
        }
    }
}
