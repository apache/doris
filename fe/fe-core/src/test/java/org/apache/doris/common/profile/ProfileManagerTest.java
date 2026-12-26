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

package org.apache.doris.common.profile;

import org.apache.doris.common.Config;
import org.apache.doris.common.profile.ProfileManager.ProfileElement;
import org.apache.doris.common.profile.ProfileManager.ProfileLoadStatus;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.planner.PlanFragmentId;
import org.apache.doris.thrift.TCounter;
import org.apache.doris.thrift.TDetailedReportParams;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryProfile;
import org.apache.doris.thrift.TRuntimeProfileNode;
import org.apache.doris.thrift.TRuntimeProfileTree;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.thrift.TUnit;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@ResourceLock("global")
class ProfileManagerTest {
    private static final Logger LOG = LogManager.getLogger(ProfilePersistentTest.class);
    private static final String PROFILE_TEST_COUNTER = "ProfileRows";

    private static ProfileManager profileManager;
    private File tempDir;
    private String originalPath;
    private int originMaxProfiles;

    @BeforeAll
    static void setUp() throws Exception {
        profileManager = new ProfileManager();
    }

    @BeforeEach
    void init() throws IOException {
        tempDir = Files.createTempDirectory("profile_test_").toFile();
        originalPath = ProfileManager.PROFILE_STORAGE_PATH;
        ProfileManager.PROFILE_STORAGE_PATH = tempDir.getAbsolutePath();
        profileManager.cleanProfile();
        profileManager.profileLoadStatus.set(ProfileLoadStatus.UNLOADED);
        originMaxProfiles = Config.max_query_profile_num;
    }

    @AfterEach
    void cleanup() {
        ProfileManager.PROFILE_STORAGE_PATH = originalPath;
        FileUtils.deleteQuietly(tempDir);
        Config.max_query_profile_num = originMaxProfiles;
    }

    @Test
    void returnsEmptyQueueWhenNoProfiles() {
        PriorityQueue<ProfileManager.ProfileElement> result = profileManager.getProfileOrderByQueryFinishTimeDesc();
        Assertions.assertTrue(result.isEmpty());
        result = profileManager.getProfileOrderByQueryFinishTime();
        Assertions.assertTrue(result.isEmpty());
        result = profileManager.getProfileOrderByQueryStartTime();
        Assertions.assertTrue(result.isEmpty());
    }

    static Profile constructProfile(String id) {
        Profile profile = new Profile();
        SummaryProfile summaryProfile = new SummaryProfile();
        summaryProfile.getSummary().getInfoStrings().put(SummaryProfile.PROFILE_ID, id);
        profile.setSummaryProfile(summaryProfile);
        return profile;
    }

    private static TDetailedReportParams createReportParam(String name, boolean isFragmentLevel) {
        return createReportParam(name, isFragmentLevel, -1);
    }

    private static TDetailedReportParams createReportParam(String name, boolean isFragmentLevel, long counterValue) {
        TRuntimeProfileNode node = new TRuntimeProfileNode();
        node.setName(name);
        node.setNumChildren(0);
        node.setCounters(Lists.newArrayList());
        node.setMetadata(0);
        node.setIndent(false);
        node.setInfoStrings(Maps.newHashMap());
        node.setInfoStringsDisplayOrder(Lists.newArrayList());
        node.setChildCountersMap(Maps.newHashMap());
        node.setTimestamp(0);
        if (counterValue >= 0) {
            TCounter counter = new TCounter(PROFILE_TEST_COUNTER, TUnit.UNIT, counterValue);
            counter.setLevel(1);
            node.getCounters().add(counter);
            node.getChildCountersMap().put(RuntimeProfile.ROOT_COUNTER, Sets.newHashSet(PROFILE_TEST_COUNTER));
        }

        TRuntimeProfileTree tree = new TRuntimeProfileTree();
        tree.setNodes(Lists.newArrayList(node));

        TDetailedReportParams params = new TDetailedReportParams();
        params.setProfile(tree);
        params.setIsFragmentLevel(isFragmentLevel);
        return params;
    }

    private static TQueryProfile createQueryProfile(TUniqueId queryId, int fragmentId, String suffix) {
        return createQueryProfile(queryId, fragmentId, suffix, -1);
    }

    private static TQueryProfile createQueryProfile(TUniqueId queryId, int fragmentId, String suffix,
            long counterValue) {
        TQueryProfile queryProfile = new TQueryProfile();
        queryProfile.setQueryId(queryId);
        queryProfile.putToFragmentIdToProfile(fragmentId, Lists.newArrayList(
                createReportParam("FragmentLevelProfile-" + suffix, true),
                createReportParam("PipelineProfile-" + suffix, false, counterValue)));
        return queryProfile;
    }

    @Test
    void summaryAndRetryReleaseProfileBeforeCallingManager() throws Exception {
        Profile profile = constructProfile("retry");
        ProfileManager manager = Mockito.mock(ProfileManager.class);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        try (MockedStatic<ProfileManager> managers = Mockito.mockStatic(ProfileManager.class)) {
            managers.when(ProfileManager::getInstance).thenReturn(manager);
            Answer<Void> checkProfileAvailable = invocation -> {
                Assertions.assertFalse(Thread.holdsLock(profile));
                reader.submit(profile::getProfileCompletionState).get(10, TimeUnit.SECONDS);
                return null;
            };
            Mockito.doAnswer(checkProfileAvailable).when(manager).pushProfile(profile);
            Mockito.doAnswer(checkProfileAvailable).when(manager).removeProfile(profile);

            profile.updateSummary(Collections.emptyMap(), false, null);
            profile.clearExecutionProfiles();
            profile.autoProfileDurationMs = Long.MAX_VALUE;
            profile.getSummaryProfile().setQueryBeginTime(System.currentTimeMillis());
            profile.updateSummary(Collections.emptyMap(), true, null);

            Mockito.verify(manager).pushProfile(profile);
            Mockito.verify(manager, Mockito.times(2)).removeProfile(profile);
        } finally {
            reader.shutdownNow();
            Assertions.assertTrue(reader.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void profileOperationsAllowUnrelatedManagerWrites() throws Exception {
        String id = DebugUtil.printId(new TUniqueId(1, 2));
        Profile profile = Mockito.spy(constructProfile(id));
        Profile other = constructProfile("other");
        ExecutorService writer = Executors.newSingleThreadExecutor();
        try {
            // Each callback runs where the manager enters the profile. A nested manager
            // read or write lock would prevent another thread from publishing a profile.
            Answer<Object> checkManagerAvailable = invocation -> {
                Assertions.assertDoesNotThrow(() -> {
                    writer.submit(() -> profileManager.pushProfile(other)).get(10, TimeUnit.SECONDS);
                });
                return invocation.callRealMethod();
            };
            Mockito.doAnswer(checkManagerAvailable).when(profile).snapshotSummary();
            Mockito.doAnswer(checkManagerAvailable).when(profile).getProfileByLevel();
            Mockito.doAnswer(checkManagerAvailable).when(profile).getProfileBrief();
            Mockito.doAnswer(checkManagerAvailable).when(profile).getProfileCompletionState();
            Mockito.doAnswer(checkManagerAvailable).when(profile).shouldStoreToStorage();
            Mockito.doAnswer(checkManagerAvailable).when(profile).releaseMemory();

            profileManager.pushProfile(profile);
            Assertions.assertTrue(profileManager.getProfile(id).contains("Profile Completion State: RUNNING"));
            Assertions.assertNotNull(profileManager.getProfileBrief(id));
            profileManager.getQueryInfoByColumnNameList(List.of(SummaryProfile.PROFILE_COMPLETION_STATE));
            Mockito.verify(profile).getProfileCompletionState();
            profile.markQueryFinished();
            profileManager.writeProfileToStorage();
            Mockito.verify(profile).releaseMemory();
            Assertions.assertTrue(profile.profileHasBeenStored());
        } finally {
            writer.shutdownNow();
            Assertions.assertTrue(writer.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void getProfileCompletionStateInQueryList() {
        Profile runningProfile = constructProfile("running");
        profileManager.pushProfile(runningProfile);

        Profile collectingProfile = constructProfile("collecting");
        collectingProfile.markQueryFinished();
        UUID collectingTaskId = UUID.randomUUID();
        TUniqueId collectingQueryId = new TUniqueId(collectingTaskId.getMostSignificantBits(),
                collectingTaskId.getLeastSignificantBits());
        ExecutionProfile collectingExecutionProfile = new ExecutionProfile(collectingQueryId, Lists.newArrayList(0));
        collectingExecutionProfile.addFragmentBackend(new PlanFragmentId(0), 1L);
        collectingProfile.addExecutionProfile(collectingExecutionProfile);
        profileManager.pushProfile(collectingProfile);

        Profile completeProfile = constructProfile("complete");
        completeProfile.markQueryFinished();
        UUID completeTaskId = UUID.randomUUID();
        TUniqueId completeQueryId = new TUniqueId(completeTaskId.getMostSignificantBits(),
                completeTaskId.getLeastSignificantBits());
        completeProfile.addExecutionProfile(new ExecutionProfile(completeQueryId, Lists.newArrayList()));
        profileManager.pushProfile(completeProfile);

        List<List<String>> rows = profileManager.getQueryInfoByColumnNameList(Lists.newArrayList(
                SummaryProfile.PROFILE_ID, SummaryProfile.PROFILE_COMPLETION_STATE));

        Set<String> checkedProfiles = new HashSet<>();
        for (List<String> row : rows) {
            if (row.get(0).equals("running")) {
                Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_RUNNING, row.get(1));
                checkedProfiles.add(row.get(0));
            } else if (row.get(0).equals("collecting")) {
                Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_COLLECTING, row.get(1));
                checkedProfiles.add(row.get(0));
            } else if (row.get(0).equals("complete")) {
                Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_COMPLETE, row.get(1));
                checkedProfiles.add(row.get(0));
            }
        }
        Set<String> expectedProfiles = new HashSet<>();
        expectedProfiles.add("running");
        expectedProfiles.add("collecting");
        expectedProfiles.add("complete");
        Assertions.assertEquals(expectedProfiles, checkedProfiles);
    }

    @Test
    void profileCompletionStateWaitsForDistinctBackendReports() {
        Profile profile = constructProfile("multi-backend");
        profile.markQueryFinished();
        UUID taskId = UUID.randomUUID();
        TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
        ExecutionProfile executionProfile = new ExecutionProfile(queryId, Lists.newArrayList(0));
        executionProfile.addFragmentBackend(new PlanFragmentId(0), 1L);
        executionProfile.addFragmentBackend(new PlanFragmentId(0), 2L);
        profile.addExecutionProfile(executionProfile);

        executionProfile.updateProfile(createQueryProfile(queryId, 0, "be1"),
                new TNetworkAddress("127.0.0.1", 9060), true);
        Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_COLLECTING,
                profile.getProfileCompletionState());

        executionProfile.updateProfile(createQueryProfile(queryId, 0, "be2"),
                new TNetworkAddress("127.0.0.2", 9060), true);
        Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_COMPLETE,
                profile.getProfileCompletionState());
    }

    @Test
    void completedBackendProfileRejectsLaterRealtimeProfile() {
        Profile profile = constructProfile("final-profile");
        profile.markQueryFinished();
        UUID taskId = UUID.randomUUID();
        TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
        ExecutionProfile executionProfile = new ExecutionProfile(queryId, Lists.newArrayList(0));
        executionProfile.addFragmentBackend(new PlanFragmentId(0), 1L);
        profile.addExecutionProfile(executionProfile);

        TNetworkAddress backendAddress = new TNetworkAddress("127.0.0.1", 9060);
        executionProfile.updateProfile(createQueryProfile(queryId, 0, "final", 7), backendAddress, true);
        Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_COMPLETE,
                profile.getProfileCompletionState());

        executionProfile.updateProfile(createQueryProfile(queryId, 0, "stale", 1), backendAddress, false);
        Assertions.assertEquals(SummaryProfile.PROFILE_COMPLETION_STATE_COMPLETE,
                profile.getProfileCompletionState());

        String profileText = profile.toString();
        Assertions.assertTrue(profileText.contains("- " + PROFILE_TEST_COUNTER + ": 7"), profileText);
        Assertions.assertFalse(profileText.contains("- " + PROFILE_TEST_COUNTER + ": 1"), profileText);
    }

    @Test
    void getProfileByOrder() {
        final int normalProfiles = 100;
        for (int i = 0; i < normalProfiles; i++) {
            Profile profile = constructProfile(String.valueOf(i));
            Random random = new Random();
            profile.setQueryFinishTimestamp(random.nextInt(200 - 101) + 101);
            // set query start time in range of [0, 1000)
            profile.getSummaryProfile().setQueryBeginTime(random.nextInt(100));
            profileManager.pushProfile(profile);

            if (i == 10) {
                LOG.info("Profile manager debug info: {}", profileManager.getDebugInfo());
            }
        }

        // Insert two profiles with default value.
        Profile profile1 = constructProfile("Default 1");
        profileManager.pushProfile(profile1);
        Profile profile2 = constructProfile("Default 2");
        profileManager.pushProfile(profile2);

        profile1 = constructProfile("Default 3");
        profile1.setQueryFinishTimestamp(1000L);
        profileManager.pushProfile(profile1);
        profile1 = constructProfile("Default 4");
        profile1.setQueryFinishTimestamp(1000L);
        profileManager.pushProfile(profile1);

        profile1 = constructProfile("Default 5");
        profile1.getSummaryProfile().setQueryBeginTime(1000L);
        profileManager.pushProfile(profile1);
        profile1 = constructProfile("Default 6");
        profile1.getSummaryProfile().setQueryBeginTime(1000L);
        profileManager.pushProfile(profile1);


        Set<String> profileThatHasQueryFinishTime1000 = new HashSet<>();
        profileThatHasQueryFinishTime1000.add("Default 3");
        profileThatHasQueryFinishTime1000.add("Default 4");
        Set<String> profileThatHasQueryStartTime1000 = new HashSet<>();
        profileThatHasQueryStartTime1000.add("Default 5");
        profileThatHasQueryStartTime1000.add("Default 6");
        Set<String> profileThatHasDefaultQueryFinishTime = new HashSet<>();
        profileThatHasDefaultQueryFinishTime.add("Default 1");
        profileThatHasDefaultQueryFinishTime.add("Default 2");
        profileThatHasDefaultQueryFinishTime.add("Default 5");
        profileThatHasDefaultQueryFinishTime.add("Default 6");
        Set<String> profileThatHasDefaultQueryStartTime = new HashSet<>();
        profileThatHasDefaultQueryStartTime.add("Default 1");
        profileThatHasDefaultQueryStartTime.add("Default 2");
        profileThatHasDefaultQueryStartTime.add("Default 3");
        profileThatHasDefaultQueryStartTime.add("Default 4");


        // Profile should be ordered by query finish time in descending order.
        // Meas that the profile with the latest query finish time should be at the top of the queue.
        PriorityQueue<ProfileManager.ProfileElement> orderedResults = profileManager.getProfileOrderByQueryFinishTimeDesc();
        assert orderedResults != null;
        assert !orderedResults.isEmpty();
        Assertions.assertEquals(106, orderedResults.size(), profileManager.getDebugInfo());

        for (int i = 0; i < profileThatHasDefaultQueryFinishTime.size(); i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(profileThatHasDefaultQueryFinishTime.contains(result.profile.getId()));
        }
        for (int i = 0; i < profileThatHasQueryFinishTime1000.size(); i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(profileThatHasQueryFinishTime1000.contains(result.profile.getId()));
        }

        long prevQueryFinishTime = 1000L;
        for (int i = 0; i < normalProfiles; i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(result.profile.getQueryFinishTimestamp() <= prevQueryFinishTime);
            prevQueryFinishTime = result.profile.getQueryFinishTimestamp();
        }

        orderedResults = profileManager.getProfileOrderByQueryFinishTime();
        Assertions.assertEquals(orderedResults.size(), 106);
        // Profile should be ordered by query finish time in ascending order.
        prevQueryFinishTime = Long.MIN_VALUE;
        for (int i = 0; i < normalProfiles; i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(result.profile.getQueryFinishTimestamp() >= prevQueryFinishTime);
            prevQueryFinishTime = result.profile.getQueryFinishTimestamp();
        }
        for (int i = 0; i < profileThatHasQueryFinishTime1000.size(); i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(profileThatHasQueryFinishTime1000.contains(result.profile.getId()));
        }
        for (int i = 0; i < profileThatHasDefaultQueryFinishTime.size(); i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(profileThatHasDefaultQueryFinishTime.contains(result.profile.getId()));
        }

        orderedResults = profileManager.getProfileOrderByQueryStartTime();
        Assertions.assertEquals(orderedResults.size(), 106);
        // Profile should be ordered by query start time in ascending order.
        long prevQueryStartTime = -1;
        for (int i = 0; i < profileThatHasDefaultQueryStartTime.size(); i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(profileThatHasDefaultQueryStartTime.contains(result.profile.getId()),
                                result.profile.getId() + " " + result.profile.getSummaryProfile().getQueryBeginTime());
        }

        for (int i = 0; i < normalProfiles; i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(result.profile.getSummaryProfile().getQueryBeginTime() >= prevQueryStartTime);
            prevQueryStartTime = result.profile.getSummaryProfile().getQueryBeginTime();
        }

        for (int i = 0; i < profileThatHasQueryStartTime1000.size(); i++) {
            ProfileManager.ProfileElement result = orderedResults.poll();
            Assertions.assertNotEquals(result, null);
            Assertions.assertTrue(profileThatHasQueryStartTime1000.contains(result.profile.getId()),
                                result.profile.getId() + " " + result.profile.getSummaryProfile().getQueryBeginTime());
        }
    }

    @Test
    void getProfileByOrderParallel() throws InterruptedException {
        // Test the parallel case.
        // Create a thread pool with 3 threads.
        final int threadNum = 3;
        List<Thread> threads = new ArrayList<>();
        AtomicBoolean stopFlag = new AtomicBoolean(false);

        // These threads keep adding profiles to the profile manager.
        // The profile they create has random name, random query finish time and random query start time.
        for (int i = 0; i < threadNum; i++) {
            threads.add(new Thread(() -> {
                Random random = new Random();
                for (int j = 0; j < 100; j++) {
                    Profile profile = constructProfile(String.valueOf(random.nextInt(1000)));
                    profile.getSummaryProfile().setQueryBeginTime(random.nextInt(1000));
                    profile.setQueryFinishTimestamp(random.nextInt(2000) + 1000);
                    profileManager.pushProfile(profile);
                }
            }));
        }
        // Create another thread to get the profile by different order.
        for (int i = 0; i < threadNum; i++) {
            threads.add(new Thread(() -> {
                while (!stopFlag.get()) {
                    PriorityQueue<ProfileManager.ProfileElement> orderedResults = profileManager.getProfileOrderByQueryFinishTimeDesc();
                    long prevQueryFinishTime = Long.MAX_VALUE;
                    while (!orderedResults.isEmpty()) {
                        ProfileManager.ProfileElement result = orderedResults.poll();
                        Assertions.assertTrue(result.profile.getQueryFinishTimestamp() <= prevQueryFinishTime);
                        prevQueryFinishTime = result.profile.getQueryFinishTimestamp();
                    }
                }
            }));
        }

        for (int i = 0; i < threadNum; i++) {
            threads.add(new Thread(() -> {
                while (!stopFlag.get()) {
                    PriorityQueue<ProfileManager.ProfileElement> orderedResults = profileManager.getProfileOrderByQueryStartTime();
                    long prevQueryStartTime = -1;
                    while (!orderedResults.isEmpty()) {
                        ProfileManager.ProfileElement result = orderedResults.poll();
                        Assertions.assertTrue(result.profile.getSummaryProfile().getQueryBeginTime() >= prevQueryStartTime);
                        prevQueryStartTime = result.profile.getSummaryProfile().getQueryBeginTime();
                    }
                }
            }));
        }

        for (int i = 0; i < threadNum; i++) {
            threads.add(new Thread(() -> {
                while (!stopFlag.get()) {
                    PriorityQueue<ProfileManager.ProfileElement> orderedResults = profileManager.getProfileOrderByQueryFinishTime();
                    long prevQueryFinishTime = Long.MIN_VALUE;
                    while (!orderedResults.isEmpty()) {
                        ProfileManager.ProfileElement result = orderedResults.poll();
                        Assertions.assertTrue(result.profile.getQueryFinishTimestamp() >= prevQueryFinishTime);
                        prevQueryFinishTime = result.profile.getQueryFinishTimestamp();
                    }
                }
            }));
        }

        for (Thread thread : threads) {
            thread.start();
        }

        Thread.sleep(5000);

        stopFlag.set(true);

        for (Thread thread : threads) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
    }

    @Test
    void cleanProfileTest() {
        // Create and push profile
        final int normalProfiles = 100;
        for (int i = 0; i < normalProfiles; i++) {
            Profile profile = constructProfile(String.valueOf(i));
            Random random = new Random();
            profile.setQueryFinishTimestamp(random.nextInt(200 - 101) + 101);
            // set query start time in range of [0, 1000)
            profile.getSummaryProfile().setQueryBeginTime(random.nextInt(100));
            profileManager.pushProfile(profile);
        }
        // Clean profile
        profileManager.cleanProfile();
        // Make sure map is cleaned.
        Assertions.assertTrue(profileManager.profileIdToProfileMap.isEmpty());
        Assertions.assertTrue(profileManager.queryIdToExecutionProfiles.isEmpty());
    }

    @Test
    void addExecutionProfileTest() {
        final int normalProfiles = 100;
        for (int i = 0; i < normalProfiles; i++) {
            Profile profile = constructProfile(String.valueOf(i));
            Random random = new Random();
            profile.setQueryFinishTimestamp(random.nextInt(200 - 101) + 101);
            profile.getSummaryProfile().setQueryBeginTime(random.nextInt(100));
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            List<Integer> fragments = new ArrayList<>();
            ExecutionProfile executionProfile = new ExecutionProfile(queryId, fragments);
            profile.addExecutionProfile(executionProfile);
            if (i == normalProfiles - 1) {
                profileManager.addExecutionProfile(null);
            } else {
                for (ExecutionProfile executionProfileTemp : profile.getExecutionProfiles()) {
                    profileManager.addExecutionProfile(executionProfileTemp);
                }
            }
        }

        Assertions.assertEquals(normalProfiles - 1, profileManager.queryIdToExecutionProfiles.size());
    }

    @Test
    void getOnStorageProfileInfosTest() throws Exception {
        // Create some test profile files
        for (int i = 0; i < 3; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            File profileFile = new File(tempDir, System.currentTimeMillis() + '_' + DebugUtil.printId(queryId));
            profileFile.createNewFile();
        }

        // Get profiles from storage
        List<String> profiles = profileManager.getOnStorageProfileInfos();

        // Verify result
        Assertions.assertEquals(3, profiles.size());
        for (String profile : profiles) {
            Assertions.assertTrue(profile.startsWith(tempDir.getAbsolutePath()));
        }
    }

    @Test
    void testLoadProfile() throws IOException {
        profileManager.profileLoadStatus.set(ProfileLoadStatus.UNLOADED);

        try {
            // Create some test profile files
            for (int i = 0; i < 30; i++) {
                Thread.sleep(200);
                Profile profile = ProfilePersistentTest.constructRandomProfile(1);
                profile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);
            }

            profileManager.loadProfilesFromStorageIfFirstTime(true);
            Assertions.assertEquals(ProfileLoadStatus.LOADED, profileManager.profileLoadStatus.get());
            Assertions.assertEquals(30, profileManager.profileIdToProfileMap.size());
            Assertions.assertEquals(0, profileManager.queryIdToExecutionProfiles.size());
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void testGetProfilesNeedStore() throws InterruptedException {
        // Create some test profile files
        for (int i = 0; i < 30; i++) {
            // Sleep 200 ms, so that query finish time is different.
            Thread.sleep(100);
            Profile profile = ProfilePersistentTest.constructRandomProfile(1);
            profile.isQueryFinished = true;
            profile.setQueryFinishTimestamp(System.currentTimeMillis());
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            List<Integer> fragments = new ArrayList<>();
            profile.addExecutionProfile(new ExecutionProfile(queryId, fragments));
            profile = Mockito.spy(profile);
            if (i % 2 == 0) {
                Mockito.doReturn(true).when(profile).shouldStoreToStorage();
            } else {
                Mockito.doReturn(false).when(profile).shouldStoreToStorage();
            }
            profileManager.pushProfile(profile);
        }

        List<ProfileElement> profiles = profileManager.getProfilesNeedStore();

        // Verify result
        Assertions.assertEquals(30 / 2, profiles.size());
    }

    @Test
    void testFailedSpillRemainsIncompleteAfterMemoryRelease() throws Exception {
        UUID id = UUID.randomUUID();
        TUniqueId queryId = new TUniqueId(id.getMostSignificantBits(), id.getLeastSignificantBits());
        Profile profile = constructProfile(DebugUtil.printId(queryId));
        ExecutionProfile execution = new ExecutionProfile(queryId, Lists.newArrayList(0));
        execution.addFragmentBackend(0, 1L);
        profile.addExecutionProfile(execution);
        profile.markQueryFinished();
        profile.setQueryFinishTimestamp(0);
        profileManager.pushProfile(profile);
        profileManager.addExecutionProfile(execution);
        File invalidDirectory = new File(tempDir, "not_a_directory");
        Assertions.assertTrue(invalidDirectory.createNewFile());
        ProfileManager.PROFILE_STORAGE_PATH = invalidDirectory.getAbsolutePath();

        profileManager.writeProfileToStorage();

        Assertions.assertFalse(profile.profileHasBeenStored());
        Assertions.assertTrue(profile.getExecutionProfiles().isEmpty());
        Assertions.assertEquals("INCOMPLETE", profile.getProfileCompletionState());
        Assertions.assertTrue(profile.getProfileByLevel().contains("Profile Completion State: INCOMPLETE"));
        // A later successful spill cannot recreate the reports discarded after the failed write.
        ProfileManager.PROFILE_STORAGE_PATH = tempDir.getAbsolutePath();
        profileManager.writeProfileToStorage();
        Assertions.assertTrue(profile.profileHasBeenStored());
        Assertions.assertEquals("INCOMPLETE", Profile.read(profile.getProfileStoragePath()).getProfileCompletionState());
    }

    @Test
    void testWriteProfileToStorage() throws InterruptedException {
        List<Profile> spyProfiles = new ArrayList<>();
        // Create some test profile files
        for (int i = 0; i < 30; i++) {
            // Sleep 200 ms, so that query finish time is different.
            Thread.sleep(100);
            Profile profile = ProfilePersistentTest.constructRandomProfile(1);
            profile.isQueryFinished = true;
            profile.setQueryFinishTimestamp(System.currentTimeMillis());
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            List<Integer> fragments = new ArrayList<>();
            profile.addExecutionProfile(new ExecutionProfile(queryId, fragments));
            for (ExecutionProfile executionProfile : profile.getExecutionProfiles()) {
                profileManager.addExecutionProfile(executionProfile);
            }

            // Make sure all profile is released
            profile = Mockito.spy(profile);
            Mockito.doReturn(true).when(profile).shouldStoreToStorage();
            Mockito.doNothing().when(profile).releaseMemory();

            spyProfiles.add(profile);
            profileManager.pushProfile(profile);
        }

        profileManager.writeProfileToStorage();

        for (Profile spy : spyProfiles) {
            Mockito.verify(spy, Mockito.times(1)).releaseMemory();
        }

        // Verify result
        File[] files = tempDir.listFiles();
        assert files != null;
        Assertions.assertEquals(30, files.length);
        Assertions.assertEquals(30, profileManager.profileIdToProfileMap.size());
        Assertions.assertEquals(0, profileManager.queryIdToExecutionProfiles.size());
    }

    @Test
    void testGetProfilesToBeRemoved() throws IOException {
        int originMaxSpilledProfileNum = Config.max_spilled_profile_num;

        try {
            Config.max_spilled_profile_num = 10;

            // Create some test profile files
            for (int i = 0; i < 30; i++) {
                // Sleep 200 ms, so that query finish time is different.
                Thread.sleep(100);
                Profile profile = ProfilePersistentTest.constructRandomProfile(1);
                profile.isQueryFinished = true;
                profile.setQueryFinishTimestamp(System.currentTimeMillis());
                UUID taskId = UUID.randomUUID();
                TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
                List<Integer> fragments = new ArrayList<>();
                profile.addExecutionProfile(new ExecutionProfile(queryId, fragments));
                for (ExecutionProfile executionProfile : profile.getExecutionProfiles()) {
                    profileManager.addExecutionProfile(executionProfile);
                }
                profile = Mockito.spy(profile);
                Mockito.doReturn(true).when(profile).profileHasBeenStored();

                profileManager.pushProfile(profile);
            }

            List<ProfileElement> remove = profileManager.getProfilesToBeRemoved();

            // Verify result
            Assertions.assertEquals(remove.size(), 30 - Config.max_spilled_profile_num);
            PriorityQueue<ProfileElement> notRemove = profileManager.getProfileOrderByQueryFinishTimeDesc();
            List<ProfileElement> notRemove2 = Lists.newArrayList();
            for (int i = 0; i < Config.max_spilled_profile_num; i++) {
                notRemove2.add(notRemove.poll());
            }

            for (ProfileElement profileElement : notRemove2) {
                long timestamp = profileElement.profile.getQueryFinishTimestamp();
                for (ProfileElement removeProfile : remove) {
                    // Make sure timestamp is larger than all removed profile.
                    Assertions.assertTrue(timestamp > removeProfile.profile.getQueryFinishTimestamp());
                }
            }
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            Config.max_spilled_profile_num = originMaxSpilledProfileNum;
        }
    }

    @Test
    void testDeleteOutdatedProfilesFromStorage() throws IOException {
        int originMaxSpilledProfileNum = Config.max_spilled_profile_num;
        boolean originalArchiveEnabled = Config.enable_profile_archive;

        try {
            Config.enable_profile_archive = false; // Disable archiving for this test
            Config.max_spilled_profile_num = 10;

            // Create test profiles
            List<Profile> spyProfiles = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                Thread.sleep(100);
                Profile profile = ProfilePersistentTest.constructRandomProfile(1);
                profile.isQueryFinished = true;
                profile.setQueryFinishTimestamp(System.currentTimeMillis());
                profile = Mockito.spy(profile);
                Mockito.doReturn(true).when(profile).profileHasBeenStored();
                Mockito.doNothing().when(profile).deleteFromStorage();

                spyProfiles.add(profile);
                profileManager.pushProfile(profile);
            }

            // Execute deletion
            profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
            profileManager.deleteOutdatedProfilesFromStorage();

            // Verify correct profiles were deleted
            Assertions.assertEquals(10, profileManager.profileIdToProfileMap.size());
            for (int j = 0; j < spyProfiles.size(); j++) {
                Mockito.verify(spyProfiles.get(j), Mockito.times(j < 20 ? 1 : 0)).deleteFromStorage();
            }

        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            Config.enable_profile_archive = originalArchiveEnabled;
            Config.max_spilled_profile_num = originMaxSpilledProfileNum;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPruneMixedQueryAndBrokerLoadProfiles(boolean archiveEnabled) throws Exception {
        boolean originalArchiveEnabled = Config.enable_profile_archive;
        String originalArchivePath = Config.profile_archive_path;
        int originalMaxSpilled = Config.max_spilled_profile_num;
        long originalStorageLimit = Config.spilled_profile_storage_limit_bytes;
        int originalBatchSize = Config.profile_archive_batch_size;
        int originalPendingTimeout = Config.profile_archive_pending_timeout_seconds;
        List<Profile> profiles = new ArrayList<>();
        List<File> profileFiles = new ArrayList<>();
        try {
            Config.enable_profile_archive = archiveEnabled;
            Config.profile_archive_path = "";
            Config.max_spilled_profile_num = 1;
            Config.max_query_profile_num = 3;
            Config.spilled_profile_storage_limit_bytes = Long.MAX_VALUE;
            Config.profile_archive_batch_size = 100;
            Config.profile_archive_pending_timeout_seconds = 3600;
            long finishTime = System.currentTimeMillis();
            for (int i = 0; i < 3; i++) {
                boolean brokerLoad = i != 1;
                TUniqueId queryId = new TUniqueId(0x22040L, i * 2 + 1);
                Profile profile = ProfilePersistentTest.constructRandomProfile(0);
                profile.getSummaryProfile().getSummary().getInfoStrings().put(SummaryProfile.PROFILE_ID,
                        brokerLoad ? String.valueOf(123456 + i) : DebugUtil.printId(queryId));
                profile.isQueryFinished = true;
                profile.setQueryFinishTimestamp(finishTime + i);
                profile.addExecutionProfile(new ExecutionProfile(queryId, Lists.newArrayList(0)));
                if (brokerLoad) {
                    profile.addExecutionProfile(new ExecutionProfile(
                            new TUniqueId(queryId.hi, queryId.lo + 1), Lists.newArrayList(1)));
                }
                for (ExecutionProfile execution : profile.getExecutionProfiles()) {
                    profileManager.addExecutionProfile(execution);
                }
                profileManager.pushProfile(profile);
                profile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);
                File profileFile = new File(profile.getProfileStoragePath());
                Assertions.assertTrue(profileFile.exists());
                profileFiles.add(profileFile);
                profiles.add(profile);
            }
            List<ProfileElement> selected = profileManager.getProfilesToBeRemoved();
            Assertions.assertEquals(2, selected.size());
            Assertions.assertSame(profiles.get(0), selected.get(0).profile);
            Assertions.assertSame(profiles.get(1), selected.get(1).profile);

            profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
            profileManager.deleteOutdatedProfilesFromStorage();

            Assertions.assertEquals(1, profileManager.profileIdToProfileMap.size());
            Assertions.assertEquals(2, profileManager.queryIdToExecutionProfiles.size());
            for (int i = 0; i < profiles.size(); i++) {
                Profile profile = profiles.get(i);
                boolean retained = i == 2;
                Assertions.assertEquals(retained, profileManager.profileIdToProfileMap.containsKey(profile.getId()));
                Assertions.assertEquals(retained, profileFiles.get(i).exists());
                for (ExecutionProfile execution : profile.getExecutionProfiles()) {
                    Assertions.assertEquals(retained,
                            profileManager.queryIdToExecutionProfiles.containsKey(execution.getQueryId()));
                }
                if (!retained && archiveEnabled) {
                    Assertions.assertTrue(new File(tempDir, "archive/pending/" + profileFiles.get(i).getName()).exists());
                }
            }
        } finally {
            Config.enable_profile_archive = originalArchiveEnabled;
            Config.profile_archive_path = originalArchivePath;
            Config.max_spilled_profile_num = originalMaxSpilled;
            Config.spilled_profile_storage_limit_bytes = originalStorageLimit;
            Config.profile_archive_batch_size = originalBatchSize;
            Config.profile_archive_pending_timeout_seconds = originalPendingTimeout;
        }
    }

    @Test
    void testGetBrokenProfiles() throws IOException {
        // Create normal profiles
        for (int i = 0; i < 3; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);

            // Create profile in memory
            Profile profile = constructProfile(profileId);
            profileManager.pushProfile(profile);

            // Create profile file
            File profileFile = new File(tempDir, System.currentTimeMillis() + "_" + profileId + ".zip");
            profileFile.createNewFile();
        }

        // Create broken profiles (no corresponding memory entry)
        for (int i = 0; i < 2; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            File brokenFile = new File(tempDir, System.currentTimeMillis() + "_" + DebugUtil.printId(queryId));
            brokenFile.createNewFile();
        }

        // Get broken profiles
        List<String> brokenProfiles = profileManager.getBrokenProfiles();

        // Verify result - should find 2 broken profiles
        Assertions.assertEquals(2, brokenProfiles.size());
        for (String profile : brokenProfiles) {
            Assertions.assertTrue(profile.startsWith(tempDir.getAbsolutePath()));
        }
    }

    @Test
    void testDeleteBrokenProfiles() throws IOException {
        // Create normal and broken profile files
        List<File> normalFiles = new ArrayList<>();
        List<File> brokenFiles = new ArrayList<>();

        // Create normal profiles with memory entries
        for (int i = 0; i < 3; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);

            Profile profile = constructProfile(profileId);
            profileManager.pushProfile(profile);

            File normalFile = new File(tempDir, System.currentTimeMillis() + "_" + profileId + ".zip");
            normalFile.createNewFile();
            normalFiles.add(normalFile);
        }

        // Create broken profiles (no memory entries)
        for (int i = 0; i < 2; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            File brokenFile = new File(tempDir, System.currentTimeMillis() + "_" + DebugUtil.printId(queryId));
            brokenFile.createNewFile();
            brokenFiles.add(brokenFile);
        }

        // Delete broken profiles
        profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
        profileManager.deleteBrokenProfiles();

        // Verify normal files still exist
        for (File file : normalFiles) {
            Assertions.assertTrue(file.exists());
        }

        // Verify broken files were deleted
        for (File file : brokenFiles) {
            Assertions.assertFalse(file.exists());
        }
    }

    @Test
    public void testConcurrentLoadFromStorage() throws Exception {
        // Create multiple test profiles and save them to storage
        int numProfiles = 50;
        for (int i = 0; i < numProfiles; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);

            // Create profile in memory
            Profile profile = constructProfile(profileId);
            profile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);
        }

        // Test concurrent loading
        profileManager.loadProfilesFromStorageIfFirstTime(true);

        // Verify all profiles are loaded
        Assertions.assertEquals(numProfiles, profileManager.profileIdToProfileMap.size());
    }

    @Test
    public void testOnlyOneProfileLoaderCanRun() throws Exception {
        CountDownLatch loadStarted = new CountDownLatch(1);
        CountDownLatch duplicateLoadStarted = new CountDownLatch(1);
        CountDownLatch allowLoadToFinish = new CountDownLatch(1);
        AtomicInteger scanCount = new AtomicInteger();
        ProfileManager manager = new ProfileManager() {
            @Override
            protected List<String> getOnStorageProfileInfos() {
                if (scanCount.incrementAndGet() > 1) {
                    duplicateLoadStarted.countDown();
                }
                loadStarted.countDown();
                try {
                    allowLoadToFinish.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                return Lists.newArrayList();
            }
        };
        Thread initialLoad = new Thread(() -> manager.loadProfilesFromStorageIfFirstTime(true));

        try {
            initialLoad.start();
            Assertions.assertTrue(loadStarted.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < 10; i++) {
                manager.loadProfilesFromStorageIfFirstTime(false);
            }

            Assertions.assertFalse(duplicateLoadStarted.await(500, TimeUnit.MILLISECONDS));
            Assertions.assertEquals(1, scanCount.get());
        } finally {
            allowLoadToFinish.countDown();
            initialLoad.join(5000);
            Assertions.assertFalse(initialLoad.isAlive());
        }
    }

    @Test
    public void testProfileLoaderCanRetryAfterFailure() throws IOException {
        File invalidProfileStorage = new File(tempDir, "not_a_directory");
        Assertions.assertTrue(invalidProfileStorage.createNewFile());
        ProfileManager.PROFILE_STORAGE_PATH = invalidProfileStorage.getAbsolutePath();
        ProfileManager manager = new ProfileManager();

        manager.loadProfilesFromStorageIfFirstTime(true);
        Assertions.assertEquals(ProfileLoadStatus.UNLOADED, manager.profileLoadStatus.get());

        Assertions.assertTrue(invalidProfileStorage.delete());
        ProfileManager.PROFILE_STORAGE_PATH = tempDir.getAbsolutePath();
        manager.loadProfilesFromStorageIfFirstTime(true);
        Assertions.assertEquals(ProfileLoadStatus.LOADED, manager.profileLoadStatus.get());
    }

    @Test
    public void testProfileStorageLimit() throws Exception {
        // Set small storage limit
        Config.spilled_profile_storage_limit_bytes = 1000;
        Config.max_spilled_profile_num = 5;

        // Create and store more profiles than the limit
        for (int i = 0; i < 10; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);

            // Create profile in memory
            Profile profile = constructProfile(profileId);
            profileManager.pushProfile(profile);
            profile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);
            Thread.sleep(100); // Ensure different timestamps
        }

        // Trigger cleanup
        profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
        profileManager.deleteOutdatedProfilesFromStorage();

        // Verify number of profiles is within limits
        File storageDir = new File(ProfileManager.PROFILE_STORAGE_PATH);
        Assertions.assertTrue(storageDir.list().length <= Config.max_spilled_profile_num);
    }

    @Test
    public void testBrokenProfileCleanup() throws Exception {
        // Create a valid profile
        UUID taskId = UUID.randomUUID();
        TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
        String profileId = DebugUtil.printId(queryId);

        // Create profile in memory
        Profile validProfile = constructProfile(profileId);
        profileManager.pushProfile(validProfile);
        validProfile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);

        // Create a broken profile file
        File brokenFile = new File(ProfileManager.PROFILE_STORAGE_PATH, "broken_profile");
        brokenFile.createNewFile();

        // Trigger cleanup
        profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
        profileManager.deleteBrokenProfiles();

        // Verify broken profile is removed but valid one remains
        File[] remainingFiles = new File(ProfileManager.PROFILE_STORAGE_PATH).listFiles();
        Assertions.assertEquals(1, remainingFiles.length);
        Assertions.assertTrue(remainingFiles[0].getName().contains(profileId));
    }

    @Test
    public void testMemoryProfileLimit() {
        Config.max_query_profile_num = 3;
        List<String> profilesToKeep = new ArrayList<>();

        // Add more profiles than the limit
        for (int i = 0; i < 5; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);

            // Create profile in memory
            Profile profile = constructProfile(profileId);
            profile.setQueryFinishTimestamp(System.currentTimeMillis() + i * 1000); // Different finish times
            if (i >= Config.max_query_profile_num) {
                profilesToKeep.add(profileId);
            }
            profileManager.pushProfile(profile);
        }

        // Trigger cleanup
        profileManager.deleteOutdatedProfilesFromMemory(0);

        // Verify memory profile count is within limit
        Assertions.assertEquals(Config.max_query_profile_num, profileManager.profileIdToProfileMap.size());

        // Verify newest profiles are kept
        for (String profileId : profilesToKeep) {
            Assertions.assertTrue(profileManager.profileIdToProfileMap.containsKey(profileId));
        }
    }

    @Test
    public void testDeleteOutdatedProfilesWhenExceedLimit() {
        List<Profile> profiles = new ArrayList<>();

        Config.max_query_profile_num = 3;
        for (int i = 0; i < 5; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);
            Profile profile = constructProfile(profileId);
            profile.setQueryFinishTimestamp(System.currentTimeMillis() + i * 1000); // Different finish times
            profiles.add(profile);
        }
        for (int i = 0; i < 3; i++) {
            Profile profile = profiles.get(i);
            profileManager.pushProfile(profile);
        }
        // Verify profile count
        Assertions.assertEquals(3, profileManager.profileIdToProfileMap.size());

        // Try to delete outdated profiles
        profileManager.deleteOutdatedProfilesFromMemory(0);

        // Verify no profiles were deleted
        Assertions.assertEquals(3, profileManager.profileIdToProfileMap.size());

        for (int i = 3; i < 5; i++) {
            Profile profile = profiles.get(i);
            profileManager.pushProfile(profile);
        }

        for (int i = 0; i < 5; i++) {
            Profile profile = profiles.get(i);
            if (i <= 1) {
                Assertions.assertFalse(profileManager.profileIdToProfileMap.containsKey(profile.getId()));
            } else {
                Assertions.assertTrue(profileManager.profileIdToProfileMap.containsKey(profile.getId()));
            }
        }

        profiles.clear();

        Assertions.assertEquals(3, profileManager.profileIdToProfileMap.size());
        for (Profile profile : profiles) {
            Assertions.assertTrue(profileManager.profileIdToProfileMap.containsKey(profile.getId()));
        }
    }

    @Test
    public void testUnfinishedProfilesNotDeleted() {
        // Create an unfinished profile (finish time = Long.MAX_VALUE)
        List<Profile> profileUnfinished = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);
            Profile profile = constructProfile(profileId);
            profileUnfinished.add(profile);
            profileManager.pushProfile(profile);
        }

        List<Profile> profileFinished = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);
            Profile profile = constructProfile(profileId);
            profile.setQueryFinishTimestamp(System.currentTimeMillis() + i * 1000); // Different finish times
            profileFinished.add(profile);
            profileManager.pushProfile(profile);
        }

        // Try to delete outdated profiles
        profileManager.deleteOutdatedProfilesFromMemory(0);

        // Verify unfinished profile was not deleted
        for (Profile profile : profileUnfinished) {
            Assertions.assertTrue(profileManager.profileIdToProfileMap.containsKey(profile.getId()));
        }

        Assertions.assertEquals(5, profileManager.profileIdToProfileMap.size());

        profileFinished.clear();
        for (int i = 0; i < 5; i++) {
            UUID taskId = UUID.randomUUID();
            TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
            String profileId = DebugUtil.printId(queryId);
            Profile profile = constructProfile(profileId);
            profile.setQueryFinishTimestamp(System.currentTimeMillis() + i * 1000); // Different finish times
            profileFinished.add(profile);
            profileManager.pushProfile(profile);
        }

        // Verify unfinished profile was not deleted
        for (Profile profile : profileUnfinished) {
            Assertions.assertTrue(profileManager.profileIdToProfileMap.containsKey(profile.getId()));
        }
    }

    /**
     * Integration Test: Test ProfileManager archives profiles when storage limit is exceeded.
     * This tests the integration between ProfileManager and ProfileArchiveManager.
     */
    @Test
    void testProfileArchiveIntegration() throws Exception {
        // Save original config
        boolean originalArchiveEnabled = Config.enable_profile_archive;
        int originalMaxSpilled = Config.max_spilled_profile_num;
        int originalBatchSize = Config.profile_archive_batch_size;

        try {
            // Enable archiving with small limits for testing
            Config.enable_profile_archive = true;
            Config.max_spilled_profile_num = 5;
            Config.profile_archive_batch_size = 3;

            // Create and store profiles
            List<Profile> profiles = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Thread.sleep(100);
                Profile profile = ProfilePersistentTest.constructRandomProfile(1);
                profile.isQueryFinished = true;
                profile.setQueryFinishTimestamp(System.currentTimeMillis());

                profile = Mockito.spy(profile);
                Mockito.doReturn(true).when(profile).profileHasBeenStored();

                profileManager.pushProfile(profile);
                profile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);
                profiles.add(profile);
            }

            // Trigger cleanup - should move old profiles to pending and possibly archive
            profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
            profileManager.deleteOutdatedProfilesFromStorage();

            // Verify storage directory only has max allowed profiles
            File storageDir = new File(ProfileManager.PROFILE_STORAGE_PATH);
            File[] storageFiles = storageDir.listFiles(file -> file.isFile() && !file.getName().equals(".gitkeep"));
            Assertions.assertNotNull(storageFiles);
            Assertions.assertTrue(storageFiles.length <= Config.max_spilled_profile_num,
                    "Storage should have at most " + Config.max_spilled_profile_num + " files, but has " + storageFiles.length);

            // Verify pending directory exists and may contain profiles
            File pendingDir = new File(ProfileManager.PROFILE_STORAGE_PATH + "/pending");
            if (pendingDir.exists()) {
                File[] pendingFiles = pendingDir.listFiles(File::isFile);
                if (pendingFiles != null && pendingFiles.length > 0) {
                    LOG.info("Pending directory has {} profiles waiting for archive", pendingFiles.length);
                }
            }

            // Verify archive directory may exist if batch was completed
            File archiveDir = new File(ProfileManager.PROFILE_STORAGE_PATH + "/archive");
            if (archiveDir.exists()) {
                File[] archiveFiles = archiveDir.listFiles(file -> file.getName().endsWith(".zip"));
                if (archiveFiles != null && archiveFiles.length > 0) {
                    LOG.info("Archive directory has {} archive files", archiveFiles.length);
                    Assertions.assertTrue(archiveFiles.length > 0, "Archive files should exist");
                }
            }

        } finally {
            // Restore config
            Config.enable_profile_archive = originalArchiveEnabled;
            Config.max_spilled_profile_num = originalMaxSpilled;
            Config.profile_archive_batch_size = originalBatchSize;
        }
    }

    /**
     * Integration Test: Test that profiles are directly deleted when archiving is disabled.
     */
    @Test
    void testProfileDeletionWhenArchiveDisabled() throws Exception {
        boolean originalArchiveEnabled = Config.enable_profile_archive;
        int originalMaxSpilled = Config.max_spilled_profile_num;

        try {
            // Disable archiving
            Config.enable_profile_archive = false;
            Config.max_spilled_profile_num = 5;

            // Create and store profiles
            List<Profile> spyProfiles = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Thread.sleep(100);
                Profile profile = ProfilePersistentTest.constructRandomProfile(1);
                profile.isQueryFinished = true;
                profile.setQueryFinishTimestamp(System.currentTimeMillis());

                profile = Mockito.spy(profile);
                Mockito.doReturn(true).when(profile).profileHasBeenStored();
                Mockito.doNothing().when(profile).deleteFromStorage();

                spyProfiles.add(profile);
                profileManager.pushProfile(profile);
                profile.writeToStorage(ProfileManager.PROFILE_STORAGE_PATH);
            }

            // Trigger cleanup - should directly delete old profiles
            profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
            profileManager.deleteOutdatedProfilesFromStorage();

            // Verify delete invocations
            for (int j = 0; j < spyProfiles.size(); j++) {
                Mockito.verify(spyProfiles.get(j), Mockito.times(j < 5 ? 1 : 0)).deleteFromStorage();
            }

            // Verify no pending or archive directories were created
            File pendingDir = new File(ProfileManager.PROFILE_STORAGE_PATH + "/pending");
            File archiveDir = new File(ProfileManager.PROFILE_STORAGE_PATH + "/archive");

            Assertions.assertFalse(pendingDir.exists() && pendingDir.listFiles() != null && pendingDir.listFiles().length > 0,
                    "Pending directory should not have files when archiving is disabled");
            Assertions.assertFalse(archiveDir.exists() && archiveDir.listFiles() != null && archiveDir.listFiles().length > 0,
                    "Archive directory should not have files when archiving is disabled");

        } finally {
            Config.enable_profile_archive = originalArchiveEnabled;
            Config.max_spilled_profile_num = originalMaxSpilled;
        }
    }

    /**
     * Integration Test: Test periodic archive cleanup (runAfterCatalogReady).
     */
    @Test
    void testPeriodicArchiveCleanup() throws Exception {
        boolean originalArchiveEnabled = Config.enable_profile_archive;
        int originalRetention = Config.profile_archive_retention_seconds;
        int originalMaxSpilled = Config.max_spilled_profile_num;
        int originalBatchSize = Config.profile_archive_batch_size;

        try {
            // Enable archiving with short retention for testing
            Config.enable_profile_archive = true;
            Config.profile_archive_retention_seconds = 1; // 1 second retention for testing
            Config.max_spilled_profile_num = 3;
            Config.profile_archive_batch_size = 2;

            // Create archive manager
            ProfileArchiveManager archiveManager = new ProfileArchiveManager(
                    ProfileManager.PROFILE_STORAGE_PATH, Config.profile_archive_batch_size);
            archiveManager.createArchiveDirectoryIfNecessary();

            // Create an archive file with old timestamp in filename (2 seconds ago)
            long oldTimestamp = System.currentTimeMillis() - (2 * 1000L);
            String oldDateStr = java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")
                    .withZone(java.time.ZoneId.systemDefault())
                    .format(java.time.Instant.ofEpochMilli(oldTimestamp));
            String archiveFilename = String.format("profiles_%s_%s.zip", oldDateStr, oldDateStr);
            File archive = new File(archiveManager.getArchivePath(), archiveFilename);
            archive.createNewFile();
            Assertions.assertTrue(archive.exists());

            // Simulate periodic cleanup via runAfterCatalogReady
            // Note: The first call will trigger cleanup since lastArchiveCleanupTime is 0
            profileManager.profileLoadStatus.set(ProfileLoadStatus.LOADED);
            profileManager.runAfterCatalogReady();

            // Verify that the old archive was deleted by runAfterCatalogReady
            Assertions.assertFalse(archive.exists(), "Old archive should be deleted by runAfterCatalogReady");

        } finally {
            Config.enable_profile_archive = originalArchiveEnabled;
            Config.profile_archive_retention_seconds = originalRetention;
            Config.max_spilled_profile_num = originalMaxSpilled;
            Config.profile_archive_batch_size = originalBatchSize;
        }
    }

    /**
     * Integration Test: Test archive pending timeout triggers archiving even when batch is not full.
     */
    @Test
    void testArchivePendingTimeoutIntegration() throws Exception {
        boolean originalArchiveEnabled = Config.enable_profile_archive;
        int originalTimeout = Config.profile_archive_pending_timeout_seconds;
        int originalBatchSize = Config.profile_archive_batch_size;

        try {
            // Enable archiving with short timeout and large batch size
            Config.enable_profile_archive = true;
            Config.profile_archive_pending_timeout_seconds = 1; // 1 second timeout
            Config.profile_archive_batch_size = 100; // Large batch that won't be reached

            ProfileArchiveManager archiveManager = new ProfileArchiveManager(
                    ProfileManager.PROFILE_STORAGE_PATH, Config.profile_archive_batch_size);

            // Move a few profiles to pending (less than batch size)
            for (int i = 0; i < 3; i++) {
                UUID taskId = UUID.randomUUID();
                TUniqueId queryId = new TUniqueId(taskId.getMostSignificantBits(), taskId.getLeastSignificantBits());
                String profileId = DebugUtil.printId(queryId);
                File profileFile = new File(tempDir, System.currentTimeMillis() + "_" + profileId + ".zip");
                profileFile.createNewFile();

                boolean moved = archiveManager.moveToArchivePending(profileFile);
                Assertions.assertTrue(moved);
            }

            // Wait for timeout
            Thread.sleep(1500);

            // Check and archive - should trigger due to timeout even though batch is not full
            int archived = archiveManager.checkAndArchivePendingProfiles();
            Assertions.assertTrue(archived > 0, "Profiles should be archived due to timeout");

            // Verify archive was created
            File archiveDir = new File(ProfileManager.PROFILE_STORAGE_PATH + "/archive");
            Assertions.assertTrue(archiveDir.exists());
            File[] archiveFiles = archiveDir.listFiles(file -> file.getName().endsWith(".zip"));
            Assertions.assertNotNull(archiveFiles);
            Assertions.assertTrue(archiveFiles.length > 0);

        } finally {
            Config.enable_profile_archive = originalArchiveEnabled;
            Config.profile_archive_pending_timeout_seconds = originalTimeout;
            Config.profile_archive_batch_size = originalBatchSize;
        }
    }
}
