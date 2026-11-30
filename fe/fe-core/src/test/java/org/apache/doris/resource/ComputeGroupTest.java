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

package org.apache.doris.resource;

import org.apache.doris.analysis.UserDesc;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authentication.AuthenticationIntegrationMgr;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.LoadException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.RandomIdentifierGenerator;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.scan.FederationBackendPolicy;
import org.apache.doris.load.loadv2.BrokerLoadJob;
import org.apache.doris.load.routineload.RoutineLoadJob;
import org.apache.doris.load.routineload.RoutineLoadManager;
import org.apache.doris.load.routineload.kafka.KafkaRoutineLoadJob;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.commands.CreateUserCommand;
import org.apache.doris.nereids.trees.plans.commands.SetUserPropertiesCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateUserInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.computegroup.AllBackendComputeGroup;
import org.apache.doris.resource.computegroup.CloudComputeGroup;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.resource.computegroup.ComputeGroupMgr;
import org.apache.doris.resource.computegroup.MergedComputeGroup;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BeSelectionPolicy;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Set;

public class ComputeGroupTest {
    private static final Logger LOG = LogManager.getLogger(ComputeGroupTest.class);

    // use a unique dir so that it won't be conflict with other unit test which
    // may also start a Mocked Frontend
    private static String runningDirBase = "fe";
    private static ConnectContext connectContext;

    private Auth auth;
    public Env env;
    AccessControllerManager accessManager;
    private MockedStatic<Env> mockedEnvStatic;
    private Env originalEnv;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        connectContext = UtFrameUtils.createDefaultCtx();
    }

    @BeforeEach
    public void setUp() throws MetaNotFoundException {
        auth = new Auth();
        env = Mockito.mock(Env.class);
        accessManager = Mockito.spy(new AccessControllerManager(auth));

        // Save references from the real env before replacing
        originalEnv = connectContext.getEnv();
        InternalCatalog internalCatalog = originalEnv.getInternalCatalog();
        EditLog editLog = Mockito.mock(EditLog.class);

        mockedEnvStatic = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnvStatic.when(Env::getCurrentInternalCatalog).thenReturn(internalCatalog);

        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(new AuthenticationIntegrationMgr());
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(env.getCurrentCatalog()).thenReturn(internalCatalog);
        Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
        Mockito.when(env.getCatalogMgr()).thenReturn(originalEnv.getCatalogMgr());
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.doReturn(true).when(accessManager).checkGlobalPriv(Mockito.nullable(ConnectContext.class), Mockito.eq(PrivPredicate.ADMIN));
        Mockito.doReturn(true).when(accessManager).checkGlobalPriv(Mockito.nullable(ConnectContext.class), Mockito.eq(PrivPredicate.GRANT));
        Mockito.doReturn(true).when(accessManager).checkGlobalPriv(Mockito.nullable(ConnectContext.class), Mockito.eq(PrivPredicate.OPERATOR));
        Mockito.doReturn(true).when(accessManager).checkGlobalPriv(Mockito.nullable(ConnectContext.class), Mockito.eq(PrivPredicate.CREATE));

        // Make connectContext use our mock env so that ctx.getEnv().getAuth()
        // returns the test auth (where users are created)
        connectContext.setEnv(env);
    }

    @AfterEach
    public void tearDown() {
        if (originalEnv != null) {
            connectContext.setEnv(originalEnv);
        }
        if (mockedEnvStatic != null) {
            mockedEnvStatic.close();
        }
    }

    // @AfterClass
    // public static void tearDown() {
    //     UtFrameUtils.cleanDorisFeDir(runningDirBase);
    // }

    private static void setProperty(String sql) throws Exception {
        SetUserPropertiesCommand setUserPropertyStmt
                = (SetUserPropertiesCommand) UtFrameUtils.parseStmt(sql, connectContext);
        setUserPropertyStmt.run(connectContext, null);
    }

    @Test
    public void testGetSetResourceTagFromAuth() throws Exception {
        Mockito.when(env.getComputeGroupMgr()).thenReturn(new ComputeGroupMgr(null));

            // 1 get no user
            {
                String invalidUser = RandomIdentifierGenerator.generateRandomIdentifier(8);
                ComputeGroup cg1 = auth.getComputeGroup(invalidUser);
                Assertions.assertTrue(cg1 == ComputeGroup.INVALID_COMPUTE_GROUP);
            }
            // 2 get a non-admin user without resource tag
            {
                String nonAdminUserStr = "non_admin_user";
                UserIdentity nonAdminUser = new UserIdentity(nonAdminUserStr, "%");
                UserDesc nonAdminUserDesc = new UserDesc(nonAdminUser, "12345", true);

                CreateUserCommand createUserCommand = new CreateUserCommand(new CreateUserInfo(nonAdminUserDesc));
                createUserCommand.getInfo().validate();
                auth.createUser(createUserCommand.getInfo());

                ComputeGroup cg = auth.getComputeGroup(nonAdminUserStr);
                Assertions.assertTrue(cg instanceof MergedComputeGroup);
                Assertions.assertTrue(((MergedComputeGroup) cg).getName().contains(Tag.VALUE_DEFAULT_TAG));

                // 2.1 get a non-admin user with resource tag
                String setPropStr = "set property for '" + nonAdminUserStr + "' 'resource_tags.location' = 'test_rg1';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr));
                ComputeGroup cg2 = auth.getComputeGroup(nonAdminUserStr);
                Assertions.assertTrue(cg2 instanceof MergedComputeGroup);
                Assertions.assertTrue(((MergedComputeGroup) cg2).getName().contains("test_rg1"));

                // 2.2 get a non-admin user with multi-resource tag
                String setPropStr2 = "set property for '" + nonAdminUserStr
                        + "' 'resource_tags.location' = 'test_rg1,test_rg2';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr2));
                ComputeGroup cg3 = auth.getComputeGroup(nonAdminUserStr);
                Assertions.assertTrue(cg3 instanceof MergedComputeGroup);
                String cgName3 = ((MergedComputeGroup) cg3).getName();
                Assertions.assertTrue(cgName3.contains("test_rg1"));
                Assertions.assertTrue(cgName3.contains("test_rg2"));

                // 2.3 get a non-admin user with empty tag
                String setPropStr3 = "set property for '" + nonAdminUserStr
                        + "' 'resource_tags.location' = '';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr3));
                ComputeGroup cg4 = auth.getComputeGroup(nonAdminUserStr);
                Assertions.assertTrue(cg4 instanceof MergedComputeGroup);
                String cgName4 = ((MergedComputeGroup) cg4).getName();
                Assertions.assertTrue(cgName4.contains("default"));
            }

            // 4 get an admin user without resource tag
            {
                ComputeGroup cg1 = auth.getComputeGroup("root");
                Assertions.assertTrue(cg1 instanceof AllBackendComputeGroup);

                // 4.1 get an admin user with a resource tag
                String setPropStr = "set property for 'root' 'resource_tags.location' = 'test_rg2';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr));
                ComputeGroup cg2 = auth.getComputeGroup("root");
                Assertions.assertTrue(cg2 instanceof MergedComputeGroup);
                Assertions.assertTrue(((MergedComputeGroup) cg2).getName().contains("test_rg2"));


                // 4.2 get an admin user with an empty resource tag
                String setPropStr2 = "set property for 'root' 'resource_tags.location' = '';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr2));
                ComputeGroup cg3 = auth.getComputeGroup("root");
                Assertions.assertTrue(cg3 instanceof AllBackendComputeGroup);
            }
    }

    @Test
    public void testComputeGroup() {
            // test invalid compute group
            {
                try {
                    ComputeGroup.INVALID_COMPUTE_GROUP.getBackendList();
                } catch (Exception e) {
                    Assertions.assertTrue(e.getMessage().contains("invalid compute group can not be used"));
                }

                try {
                    ComputeGroup.INVALID_COMPUTE_GROUP.containsBackend("");
                } catch (Exception e) {
                    Assertions.assertTrue(e.getMessage().contains("invalid compute group can not be used"));
                }

                String invalidCgToString = ComputeGroup.INVALID_COMPUTE_GROUP.toString();
                String expectedCgString = String.format("%s id=%s, name=%s",
                        ComputeGroup.INVALID_COMPUTE_GROUP.getClass().getSimpleName(),
                        ComputeGroup.INVALID_COMPUTE_GROUP_NAME, ComputeGroup.INVALID_COMPUTE_GROUP_NAME);
                Assertions.assertTrue(expectedCgString.equals(invalidCgToString));
            }

            // test Compute group
            {
                String cgId = "test_cg_id";
                String cgName = "test_cg_1";
                ComputeGroup cg1 = new ComputeGroup(cgId, cgName, null);
                Assertions.assertTrue(cgId.equals(cg1.getId()));
                Assertions.assertTrue(cgName.equals(cg1.getName()));
                String cg1ToString = String.format("%s id=%s, name=%s", ComputeGroup.class.getSimpleName(), cgId, cgName);
                Assertions.assertTrue(cg1ToString.equals(cg1.toString()));
                Assertions.assertTrue(cg1.containsBackend(cgName));
                Assertions.assertFalse(cg1.containsBackend("123"));
            }

            // test Cloud Compute group
            {
                String cgId = "test_cloud_cg_id";
                String cgName = "test_cloud_cg_name";
                ComputeGroup cg1 = new CloudComputeGroup(cgId, cgName, null);
                Assertions.assertTrue(cgId.equals(cg1.getId()));
                Assertions.assertTrue(cgName.equals(cg1.getName()));
                String cg1ToString = String.format("%s id=%s, name=%s", CloudComputeGroup.class.getSimpleName(), cgId,
                        cgName);
                Assertions.assertTrue(cg1ToString.equals(cg1.toString()));
                Assertions.assertTrue(cg1.containsBackend(cgName));
                Assertions.assertFalse(cg1.containsBackend("123"));
            }

            // test MergedComputeGroup
            {
                Set<String> emptyTags = Sets.newHashSet();
                String beTag = "merged_cg_name";
                String mergedEmptyName = String.join(",", emptyTags);
                ComputeGroup emptyMergedCg = new MergedComputeGroup(
                        mergedEmptyName, emptyTags, null);

                String mergedCgToString = String.format("%s name=%s ", MergedComputeGroup.class.getSimpleName(), "");
                Assertions.assertTrue(mergedCgToString.equals(emptyMergedCg.toString()));
                Assertions.assertFalse(emptyMergedCg.containsBackend(beTag));

                Set<String> tags = Sets.newHashSet();
                tags.add(beTag);
                String mergedName = String.join(",", tags);
                ComputeGroup notEmptyMergedCg = new MergedComputeGroup(mergedName, tags, null);
                String mergedCgToString2 = String.format("%s name=%s ", MergedComputeGroup.class.getSimpleName(), mergedName);
                Assertions.assertTrue(mergedCgToString2.equals(notEmptyMergedCg.toString()));
                Assertions.assertTrue(notEmptyMergedCg.containsBackend(beTag));
            }

            // test AllBackendComputeGroup
            {
                AllBackendComputeGroup allBeCg = new AllBackendComputeGroup(null);
                try {
                    allBeCg.getName();
                } catch (Exception e) {
                    Assertions.assertTrue(e.getMessage().contains("AllBackendComputeGroup not implements getName"));
                }

                try {
                    allBeCg.getId();
                } catch (Exception e) {
                    Assertions.assertTrue(e.getMessage().contains("AllBackendComputeGroup not implements getId"));
                }

                Assertions.assertTrue(allBeCg.getClass().getSimpleName().equals(allBeCg.toString()));
            }

            // test equals
            {
                String cgName1 = "cg_name1";
                String cgId1 = "cg_id1";
                ComputeGroup cg1 = new ComputeGroup(cgId1, cgName1, null);

                String cgName11 = "cg_name11";
                ComputeGroup cg11 = new ComputeGroup(cgId1, cgName11, null);

                String cgName2 = "cg_name2";
                String cgId2 = "cg_id2";
                ComputeGroup cg2 = new ComputeGroup(cgId2, cgName2, null);

                ComputeGroup cg3 = new ComputeGroup(cgId1, cgName1, null);

                Assertions.assertFalse(cg1.equals(cg2));
                Assertions.assertFalse(cg2.equals(cg1));

                Assertions.assertFalse(cg1.equals(cg3));
                Assertions.assertFalse(cg3.equals(cg1));

                Assertions.assertFalse(cg1.equals(cg11));
                Assertions.assertFalse(cg11.equals(cg1));

                Assertions.assertFalse(cg1.equals(null));

                CloudComputeGroup cloudCg1 = new CloudComputeGroup(cgId1, cgName1, null);
                CloudComputeGroup cloudCg2 = new CloudComputeGroup(cgId2, cgName2, null);
                Assertions.assertFalse(cloudCg1.equals(cloudCg2));
                Assertions.assertFalse(cloudCg2.equals(cloudCg1));

                AllBackendComputeGroup allBecg1 = new AllBackendComputeGroup(null);
                AllBackendComputeGroup allBecg2 = new AllBackendComputeGroup(null);
                Assertions.assertFalse(allBecg1.equals(allBecg2));
                Assertions.assertFalse(allBecg2.equals(allBecg1));

                MergedComputeGroup mergedCg1 = new MergedComputeGroup("", null, null);
                MergedComputeGroup mergedCg2 = new MergedComputeGroup("", null, null);
                Assertions.assertFalse(mergedCg1.equals(mergedCg2));
                Assertions.assertFalse(mergedCg2.equals(mergedCg1));

                // ComputeGroup vs others
                Assertions.assertTrue(cg1.equals(cg1));
                Assertions.assertFalse(cg1.equals(cloudCg1));
                Assertions.assertFalse(cg1.equals(allBecg1));
                Assertions.assertFalse(cg1.equals(mergedCg1));

                // CloudComputeGroup vs others
                Assertions.assertTrue(cloudCg1.equals(cloudCg1));
                Assertions.assertFalse(cloudCg1.equals(cg1));
                Assertions.assertFalse(cloudCg1.equals(allBecg1));
                Assertions.assertFalse(cloudCg1.equals(mergedCg1));

                // AllBackendComputeGroup vs others
                Assertions.assertTrue(allBecg1.equals(allBecg1));
                Assertions.assertFalse(allBecg1.equals(cg1));
                Assertions.assertFalse(allBecg1.equals(cloudCg1));
                Assertions.assertFalse(allBecg1.equals(mergedCg1));

                // MergedComputeGroup vs others
                Assertions.assertTrue(mergedCg1.equals(mergedCg1));
                Assertions.assertFalse(mergedCg1.equals(cg1));
                Assertions.assertFalse(mergedCg1.equals(allBecg1));
                Assertions.assertFalse(mergedCg1.equals(cloudCg1));
            }
    }

    @Test
    public void testComputeGroupMgr() throws Exception {
        SystemInfoService systemInfoService = new SystemInfoService();
        ComputeGroupMgr cgmgr = new ComputeGroupMgr(systemInfoService);

        Tag beTag1 = Tag.create(Tag.TYPE_LOCATION, "be_tag1");
        Tag beTag2 = Tag.create(Tag.TYPE_LOCATION, "be_tag2");
        Tag beTag3 = Tag.create(Tag.TYPE_LOCATION, "be_tag3");

            {
                Backend be1 = new Backend(10001, "192.168.1.1", 9050);
                be1.setTagMap(beTag1.toMap());
                be1.setAlive(true);

                Backend be2 = new Backend(10002, "192.168.1.2", 9050);
                be2.setTagMap(beTag1.toMap());
                be2.setAlive(true);

                systemInfoService.addBackend(be1);
                systemInfoService.addBackend(be2);
            }

            {
                Backend be1 = new Backend(10003, "192.168.1.3", 9050);
                be1.setTagMap(beTag2.toMap());
                be1.setAlive(true);

                Backend be2 = new Backend(10004, "192.168.1.4", 9050);
                be2.setTagMap(beTag2.toMap());
                be2.setAlive(true);
                systemInfoService.addBackend(be1);
                systemInfoService.addBackend(be2);
            }

            {
                Backend be3 = new Backend(10005, "192.168.1.5", 9050);
                be3.setTagMap(beTag3.toMap());
                be3.setAlive(true);
                systemInfoService.addBackend(be3);
            }

        ComputeGroup cg1 = cgmgr.getComputeGroupByName(beTag1.value);
        Assertions.assertTrue(cg1.getBackendList().size() == 2);
        ComputeGroup cg2 = cgmgr.getComputeGroupByName("abc");
        Assertions.assertTrue(cg2.getBackendList().size() == 0);

        Set<Tag> tagSet1 = Sets.newHashSet(beTag1, beTag2);
        Assertions.assertTrue(cgmgr.getComputeGroup(tagSet1).getBackendList().size() == 4);

        Tag beTag4 = Tag.create(Tag.TYPE_LOCATION, "abc");
        Set<Tag> tagset2 = Sets.newHashSet(beTag4);
        Assertions.assertTrue(cgmgr.getComputeGroup(tagset2).getBackendList().size() == 0);

        Set<Tag> emptyTagSet = Sets.newHashSet();
        Assertions.assertTrue(cgmgr.getComputeGroup(emptyTagSet).getBackendList().size() == 0);

        Assertions.assertTrue(cgmgr.getAllBackendComputeGroup().getBackendList().size() == 5);

    }

    @Test
    public void testConnectContextToFederationBackendPolicy() throws UserException, IOException {
        SystemInfoService systemInfoService = new SystemInfoService();

        Tag beTag1 = Tag.create(Tag.TYPE_LOCATION, "be_tag1");
        Tag beTag2 = Tag.DEFAULT_BACKEND_TAG;
        Backend defaultBe = null;
        Backend tag1Be = null;

            {
                tag1Be = new Backend(10001, "192.168.1.1", 9050);
                tag1Be.setTagMap(beTag1.toMap());
                tag1Be.setAlive(true);

                defaultBe = new Backend(10002, "192.168.1.2", 9050);
                defaultBe.setTagMap(beTag2.toMap());
                defaultBe.setAlive(true);

                systemInfoService.addBackend(tag1Be);
                systemInfoService.addBackend(defaultBe);
            }


        ComputeGroupMgr cgmgr = new ComputeGroupMgr(systemInfoService);
        Mockito.when(env.getComputeGroupMgr()).thenReturn(cgmgr);
        BeSelectionPolicy beSelPolicy = new BeSelectionPolicy.Builder().build();


            // 1 when connectctx is null, return default tag be.
            {
                ConnectContext.remove();
                FederationBackendPolicy fbPolicy = new FederationBackendPolicy();
                fbPolicy.init(beSelPolicy);
                Assertions.assertTrue(fbPolicy.getBackends().size() == 1);
                Assertions.assertTrue(fbPolicy.getBackends().contains(defaultBe));
            }

            // 2 get compute group from connect ctx
            {
                ConnectContext.remove();
                ConnectContext context = new ConnectContext();
                context.setThreadLocalInfo();
                context.setComputeGroup(cgmgr.getComputeGroupByName(beTag1.value));
                FederationBackendPolicy fbPolicy = new FederationBackendPolicy();
                fbPolicy.init(beSelPolicy);
                Assertions.assertTrue(fbPolicy.getBackends().size() == 1);
                Assertions.assertTrue(fbPolicy.getBackends().contains(tag1Be));
            }

            // 3 test set invalid compute group
            {
                ConnectContext.remove();
                ConnectContext context = new ConnectContext();
                context.setThreadLocalInfo();
                context.setComputeGroup(ComputeGroup.INVALID_COMPUTE_GROUP);
                FederationBackendPolicy fbPolicy = new FederationBackendPolicy();
                try {
                    fbPolicy.init(beSelPolicy);
                } catch (UserException e) {
                    Assertions.assertTrue(e.getMessage().contains(ComputeGroup.INVALID_COMPUTE_GROUP_ERR_MSG));
                }
            }

            // 4 test get compute group from user property
            {
                ConnectContext.remove();
                UtFrameUtils.createDefaultCtx();
                String setPropStr = "set property for 'root' 'resource_tags.location' = '" + beTag1.value + "';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr));
                FederationBackendPolicy fbPolicy = new FederationBackendPolicy();
                fbPolicy.init(beSelPolicy);
                Assertions.assertTrue(fbPolicy.getBackends().size() == 1);
                Assertions.assertTrue(fbPolicy.getBackends().contains(tag1Be));
            }
    }

    @Test
    public void testBrokerLoadToConnectContext() throws UserException, IOException {
        Mockito.when(env.getComputeGroupMgr()).thenReturn(new ComputeGroupMgr(null));

            // test user is empty string
            {
                ConnectContext.remove();
                UserIdentity emptyUser = new UserIdentity("", "%");
                emptyUser.setIsAnalyzed();
                BrokerLoadJob brokerLoadJob =
                        new BrokerLoadJob(1, null, null, null, emptyUser);
                try (AutoCloseConnectContext scope = new AutoCloseConnectContext()) {
                    brokerLoadJob.setComputeGroup(scope.connectContext);
                    Assertions.assertInstanceOf(AllBackendComputeGroup.class,
                            scope.connectContext.getComputeGroupSafely());
                }
            }

            // test invalid user
            {
                ConnectContext.remove();
                UserIdentity emptyUser = new UserIdentity(RandomIdentifierGenerator.generateRandomIdentifier(8), "%");
                emptyUser.setIsAnalyzed();
                BrokerLoadJob brokerLoadJob =
                        new BrokerLoadJob(1, null, null, null, emptyUser);
                try (AutoCloseConnectContext scope = new AutoCloseConnectContext()) {
                    brokerLoadJob.setComputeGroup(scope.connectContext);
                    Assertions.assertInstanceOf(AllBackendComputeGroup.class,
                            scope.connectContext.getComputeGroupSafely());
                }
            }

            // test get cg from user property
            {

                UtFrameUtils.createDefaultCtx();
                String nonAdminUserStr = "non_admin_user";
                UserIdentity nonAdminUser = new UserIdentity(nonAdminUserStr, "%");
                UserDesc nonAdminUserDesc = new UserDesc(nonAdminUser, "12345", true);

                CreateUserCommand createUserCommand = new CreateUserCommand(new CreateUserInfo(nonAdminUserDesc));
                createUserCommand.getInfo().validate();
                auth.createUser(createUserCommand.getInfo());

                String tagName = "tag_rg_1";
                String setPropStr = "set property for '" + nonAdminUserStr + "' 'resource_tags.location' = '" + tagName + "';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr));

                BrokerLoadJob brokerLoadJob =
                        new BrokerLoadJob(1, null, null, null, nonAdminUser);
                brokerLoadJob.setComputeGroup(ConnectContext.get());
                ComputeGroup cg = ConnectContext.get().getComputeGroupSafely();
                Assertions.assertTrue(cg instanceof MergedComputeGroup);
                Assertions.assertTrue(((MergedComputeGroup) cg).getName().contains(tagName));

            }
    }

    @Test
    public void testRoutineLoadToConnectContext() throws Exception {
        Mockito.when(env.getComputeGroupMgr()).thenReturn(new ComputeGroupMgr(null));
        mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(new SystemInfoService());



            // 1 ctx's user is empty, return all backend
            {
                ConnectContext ctx = UtFrameUtils.createDefaultCtx();
                RoutineLoadJob job = new KafkaRoutineLoadJob();
                job.setComputeGroup(ConnectContext.get());
                Assertions.assertTrue(ctx.getComputeGroupSafely() instanceof AllBackendComputeGroup);
            }


            // 2 set an invalid user, get an invalid compute group, then return all backends
            {
                ConnectContext.get().setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("xxxx", "%"));
                RoutineLoadJob job = new KafkaRoutineLoadJob();
                job.setComputeGroup(ConnectContext.get());
                Assertions.assertTrue(ConnectContext.get().getComputeGroupSafely() instanceof AllBackendComputeGroup);
            }

            // 3 get a valid compute group
            {
                ConnectContext.get().setCurrentUserIdentity(UserIdentity.ROOT);
                String setPropStr = "set property for 'root' 'resource_tags.location' = 'tag_rg_1';";
                ExceptionChecker.expectThrowsNoException(() -> setProperty(setPropStr));
                RoutineLoadJob job = new KafkaRoutineLoadJob();
                job.setComputeGroup(ConnectContext.get());
                ComputeGroup cg = ConnectContext.get().getComputeGroupSafely();
                Assertions.assertTrue(cg instanceof MergedComputeGroup);
                Assertions.assertTrue(((MergedComputeGroup) cg).getName().contains("tag_rg_1"));
            }

            // 4 get a null job
            {
                RoutineLoadManager routineLoadManager = new RoutineLoadManager();
                try {
                    routineLoadManager.getAvailableBackendIdsForUt(1);
                } catch (LoadException e) {
                    Assertions.assertTrue(e.getMessage().contains("does not exist"));
                }
            }
    }
}
