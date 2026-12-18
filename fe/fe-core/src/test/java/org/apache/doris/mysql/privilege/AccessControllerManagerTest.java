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

package org.apache.doris.mysql.privilege;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.AccessContext;
import org.apache.doris.authorization.AccessDeniedException;
import org.apache.doris.authorization.AccessRequirement;
import org.apache.doris.authorization.AuthorizedResource;
import org.apache.doris.authorization.AuthorizedSubject;
import org.apache.doris.authorization.DataMaskSpec;
import org.apache.doris.authorization.RowFilterMergeType;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.authorization.spi.AuthorizationContext;
import org.apache.doris.authorization.spi.AuthorizationPlugin;
import org.apache.doris.authorization.spi.AuthorizationPluginFactory;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.AuthorizationException;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class AccessControllerManagerTest {

    private boolean originalSkipCatalogPrivCheck;
    private String originalAccessControllerType;

    @BeforeEach
    public void setUp() {
        originalSkipCatalogPrivCheck = Config.skip_catalog_priv_check;
        originalAccessControllerType = Config.access_controller_type;
    }

    @AfterEach
    public void tearDown() {
        Config.skip_catalog_priv_check = originalSkipCatalogPrivCheck;
        Config.access_controller_type = originalAccessControllerType;
    }

    @Test
    public void testCheckCtlPrivSkipCatalogPrivCheckWithCustomAccessControllerForSelect() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("custom_catalog")).thenReturn(catalog);
            Mockito.when(catalog.isInternalCatalog()).thenReturn(false);
            Mockito.when(catalog.getProperties()).thenReturn(
                    ImmutableMap.of(CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, "mock.access.controller"));

            Assertions.assertTrue(accessControllerManager.checkCtlPriv(
                    userIdentity, "custom_catalog", PrivPredicate.SELECT));
        }
    }

    @Test
    public void testCheckCtlPrivSkipCatalogPrivCheckWithCustomAccessControllerForShow() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("custom_catalog")).thenReturn(catalog);
            Mockito.when(catalog.isInternalCatalog()).thenReturn(false);
            Mockito.when(catalog.getProperties()).thenReturn(
                    ImmutableMap.of(CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, "mock.access.controller"));

            Assertions.assertTrue(accessControllerManager.checkCtlPriv(
                    userIdentity, "custom_catalog", PrivPredicate.SHOW));
        }
    }

    /**
     * A catalog naming the built-in model as its own source still has its catalog-level grants checked.
     *
     * <p>The exemption {@code skip_catalog_priv_check} grants is built on "a catalog bound to a source of its
     * own keeps no catalog level grants anywhere, so there is nobody left to ask". That holds for an external
     * source and not for this one: {@code access_controller.class = "default"} became a legal configuration
     * in this release, and the built-in model does keep catalog level grants. Treating it like any other
     * binding would answer yes for every account, including one holding nothing on the catalog.
     */
    @Test
    public void testTheBuiltInModelNamedByACatalogIsStillAsked() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            Mockito.when(defaultAccessController.checkCtlPriv(
                    Mockito.any(), Mockito.anyString(), Mockito.any())).thenReturn(false);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("builtin_catalog")).thenReturn(catalog);
            Mockito.when(catalog.isInternalCatalog()).thenReturn(false);
            Mockito.when(catalog.getProperties()).thenReturn(ImmutableMap.of(
                    CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, InternalAuthorizationPlugin.NAME));

            Assertions.assertFalse(
                    accessControllerManager.checkCtlPriv(userIdentity, "builtin_catalog", PrivPredicate.SELECT),
                    "a catalog naming the built-in model was exempted from its own grants");
        }
    }

    @Test
    public void testCheckCtlPrivSkipCatalogPrivCheckWithoutCustomAccessController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            Mockito.when(defaultAccessController.checkCtlPriv(
                    Mockito.any(), Mockito.anyString(), Mockito.any())).thenReturn(false);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("custom_catalog")).thenReturn(catalog);
            Mockito.when(catalog.isInternalCatalog()).thenReturn(false);
            Mockito.when(catalog.getProperties()).thenReturn(ImmutableMap.of("type", "test"));

            Assertions.assertFalse(accessControllerManager.checkCtlPriv(
                    userIdentity, "custom_catalog", PrivPredicate.SELECT));
        }
    }

    @Test
    public void testCheckCtlPrivCreateMustCheckDefaultAccessController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            Mockito.when(defaultAccessController.checkCtlPriv(
                    Mockito.any(), Mockito.anyString(), Mockito.any())).thenReturn(true);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("not_exist_catalog")).thenReturn(null);

            Assertions.assertTrue(accessControllerManager.checkCtlPriv(
                    userIdentity, "not_exist_catalog", PrivPredicate.CREATE));
        }
    }

    @Test
    public void testCheckCtlPrivLoadMustCheckDefaultAccessController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            Mockito.when(defaultAccessController.checkCtlPriv(
                    Mockito.any(), Mockito.anyString(), Mockito.any())).thenReturn(false);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("custom_catalog")).thenReturn(catalog);
            Mockito.when(catalog.isInternalCatalog()).thenReturn(false);
            Mockito.when(catalog.getProperties()).thenReturn(
                    ImmutableMap.of(CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, "mock.access.controller"));

            Assertions.assertFalse(accessControllerManager.checkCtlPriv(
                    userIdentity, "custom_catalog", PrivPredicate.LOAD));
        }
    }

    @Test
    public void testCheckCtlPrivSkipCatalogPrivCheckWhenCatalogNotExist() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
            UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");
            Config.skip_catalog_priv_check = true;

            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("not_exist_catalog")).thenReturn(null);

            Assertions.assertFalse(accessControllerManager.checkCtlPriv(
                    userIdentity, "not_exist_catalog", PrivPredicate.SELECT));
        }
    }

    @Test
    public void testDryRunClosesTemporaryAccessController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogAccessController temporaryAccessController = Mockito.mock(CatalogAccessController.class);
        AccessControllerFactory factory = Mockito.mock(AccessControllerFactory.class);
        AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
        ConcurrentHashMap<String, AccessControllerFactory> factories =
                Deencapsulation.getField(accessControllerManager, "accessControllerFactoriesCache");
        factories.put("test-controller", factory);
        Mockito.when(factory.createAccessController(ImmutableMap.of())).thenReturn(temporaryAccessController);
        ExternalCatalog catalog = mockCatalog("test_catalog", 1L);

        accessControllerManager.createAccessController(
                catalog, "test-controller", ImmutableMap.of(), true);

        Mockito.verify(temporaryAccessController).close();
        Assertions.assertFalse(accessControllerManager.checkIfAccessControllerExist("test_catalog"));
    }

    @Test
    public void testRemoveClosesRegisteredAccessController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogAccessController registeredAccessController = Mockito.mock(CatalogAccessController.class);
        AccessControllerFactory factory = Mockito.mock(AccessControllerFactory.class);
        AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
        ConcurrentHashMap<String, AccessControllerFactory> factories =
                Deencapsulation.getField(accessControllerManager, "accessControllerFactoriesCache");
        factories.put("test-controller", factory);
        Mockito.when(factory.createAccessController(ImmutableMap.of())).thenReturn(registeredAccessController);
        ExternalCatalog catalog = mockCatalog("test_catalog", 1L);

        withCurrentCatalog(catalog, () -> accessControllerManager.createAccessController(
                catalog, "test-controller", ImmutableMap.of(), false));
        accessControllerManager.removeAccessController("test_catalog", catalog.getId());

        Mockito.verify(registeredAccessController).close();
        Assertions.assertFalse(accessControllerManager.checkIfAccessControllerExist("test_catalog"));
    }

    @Test
    public void testRemoveContinuesWhenAccessControllerCloseFails() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogAccessController registeredAccessController = Mockito.mock(CatalogAccessController.class);
        AccessControllerFactory factory = Mockito.mock(AccessControllerFactory.class);
        AccessControllerManager accessControllerManager = createAccessControllerManager(defaultAccessController);
        ConcurrentHashMap<String, AccessControllerFactory> factories =
                Deencapsulation.getField(accessControllerManager, "accessControllerFactoriesCache");
        factories.put("test-controller", factory);
        Mockito.when(factory.createAccessController(ImmutableMap.of())).thenReturn(registeredAccessController);
        Mockito.doThrow(new RuntimeException("plugin cleanup failure")).when(registeredAccessController).close();
        ExternalCatalog catalog = mockCatalog("test_catalog", 1L);

        withCurrentCatalog(catalog, () -> accessControllerManager.createAccessController(
                catalog, "test-controller", ImmutableMap.of(), false));
        accessControllerManager.removeAccessController("test_catalog", catalog.getId());

        Mockito.verify(registeredAccessController).close();
        Assertions.assertFalse(accessControllerManager.checkIfAccessControllerExist("test_catalog"));
    }

    @Test
    public void testOldGenerationCannotRemoveReplacementController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogAccessController oldController = Mockito.mock(CatalogAccessController.class);
        CatalogAccessController newController = Mockito.mock(CatalogAccessController.class);
        AccessControllerFactory factory = Mockito.mock(AccessControllerFactory.class);
        AccessControllerManager manager = createAccessControllerManager(defaultAccessController);
        ConcurrentHashMap<String, AccessControllerFactory> factories =
                Deencapsulation.getField(manager, "accessControllerFactoriesCache");
        factories.put("test-controller", factory);
        Mockito.when(factory.createAccessController(ImmutableMap.of())).thenReturn(oldController, newController);
        ExternalCatalog oldCatalog = mockCatalog("same_name", 10L);
        ExternalCatalog newCatalog = mockCatalog("same_name", 11L);

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        AtomicReference<CatalogIf> currentCatalog = new AtomicReference<>(oldCatalog);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("same_name")).thenAnswer(invocation -> currentCatalog.get());

            manager.createAccessController(oldCatalog, "test-controller", ImmutableMap.of(), false);
            currentCatalog.set(newCatalog);
            manager.createAccessController(newCatalog, "test-controller", ImmutableMap.of(), false);
            manager.removeAccessController("same_name", oldCatalog.getId());

            Assertions.assertSame(newController, controllerOf(manager, "same_name"));
        }

        Mockito.verify(oldController).close();
        Mockito.verify(newController, Mockito.never()).close();
    }

    @Test
    public void testControllerPublishedAfterDropIsClosedInsteadOfCached() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        CatalogAccessController orphanController = Mockito.mock(CatalogAccessController.class);
        AccessControllerFactory factory = Mockito.mock(AccessControllerFactory.class);
        AccessControllerManager manager = createAccessControllerManager(defaultAccessController);
        ConcurrentHashMap<String, AccessControllerFactory> factories =
                Deencapsulation.getField(manager, "accessControllerFactoriesCache");
        factories.put("test-controller", factory);
        Mockito.when(factory.createAccessController(ImmutableMap.of())).thenReturn(orphanController);
        ExternalCatalog droppedCatalog = mockCatalog("dropped", 20L);

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("dropped")).thenReturn(null);

            manager.createAccessController(droppedCatalog, "test-controller", ImmutableMap.of(), false);
        }

        Mockito.verify(orphanController).close();
        Assertions.assertFalse(manager.checkIfAccessControllerExist("dropped"));
    }

    @Test
    public void testRemovingFallbackAliasDoesNotCloseSharedDefaultController() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        AccessControllerManager manager = createAccessControllerManager(defaultAccessController);
        ExternalCatalog catalog = mockCatalog("fallback", 30L);

        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog("fallback")).thenReturn(catalog);

            Assertions.assertSame(defaultAccessController, controllerOf(manager, "fallback"));
            manager.removeAccessController("fallback", catalog.getId());
        }

        Mockito.verify(defaultAccessController, Mockito.never()).close();
    }

    /**
     * The circumstances of a check come from the connection the caller handed over, not from the thread.
     *
     * <p>A check can run before its connection is installed on the thread - {@code BaseController.checkCookie}
     * authorizes before it builds one - and a thread out of a pool carries whatever the request before it
     * left behind, so reading the thread there yields not "no circumstances" but another client's.
     */
    @Test
    public void testACheckSeesTheConnectionItWasGivenNotTheOneOnTheThread() {
        AtomicReference<String> seenClientIp = new AtomicReference<>();
        AccessControllerManager manager = new AccessControllerManager(new Auth());
        Deencapsulation.setField(manager, "defaultAccessController", recordsClientIp(seenClientIp));

        ConnectContext leftOnTheThread = new ConnectContext();
        leftOnTheThread.setRemoteIP("10.0.0.1");
        leftOnTheThread.setCurrentUserIdentity(UserIdentity.ROOT);
        leftOnTheThread.setThreadLocalInfo();
        try {
            ConnectContext handedOver = new ConnectContext();
            handedOver.setRemoteIP("10.0.0.2");
            handedOver.setCurrentUserIdentity(UserIdentity.ROOT);

            manager.checkGlobalPriv(handedOver, PrivPredicate.ADMIN);
            Assertions.assertEquals("10.0.0.2", seenClientIp.get());

            // And the thread is still the fallback for the callers that have no connection to hand over.
            seenClientIp.set(null);
            manager.checkGlobalPriv(UserIdentity.ROOT, PrivPredicate.ADMIN);
            Assertions.assertEquals("10.0.0.1", seenClientIp.get());
        } finally {
            ConnectContext.remove();
        }
    }

    /**
     * A checkpoint {@link Env} builds no authorization source, at startup or when it replays a CREATE CATALOG.
     *
     * <p>Such an {@code Env} only replays metadata to write an image; it authorizes nothing. A source, on the
     * other hand, starts threads that nothing stops - a Ranger one starts a policy refresher and a policy
     * download timer - and a checkpoint {@code Env} is built and discarded once per checkpoint round for as
     * long as the FE runs, so one source per round accumulates without bound.
     *
     * <p>The configured source here names nothing this FE has: an ordinary manager refuses to start on that,
     * so a constructor that swept and loaded anything at all could not reach the assertions below.
     */
    @Test
    public void testACheckpointEnvBuildsNoAuthorizationSource() {
        Config.access_controller_type = "a-source-no-fe-has";
        Assertions.assertThrows(RuntimeException.class, () -> new AccessControllerManager(new Auth()),
                "a manager that authorizes for real must refuse a source it cannot find");

        AccessControllerManager manager = new AccessControllerManager(new Auth(), true);
        AuthorizationPlugin governing = Deencapsulation.getField(manager, "defaultAccessController");
        Assertions.assertTrue(governing instanceof InternalAuthorizationPlugin,
                "a checkpoint Env built something other than the built-in model: " + governing);

        ExternalCatalog replayed = mockCatalog("replayed_on_a_checkpoint", 40L);
        withCurrentCatalog(replayed, () -> Assertions.assertSame(governing,
                manager.getAccessControllerOrDefault("replayed_on_a_checkpoint")));

        Mockito.verify(replayed, Mockito.never()).initAccessController(Mockito.anyBoolean());
        Assertions.assertFalse(manager.checkIfAccessControllerExist("replayed_on_a_checkpoint"));
    }

    /**
     * A question a source puts back to the engine while answering a check is about the same statement, so it
     * carries that check's circumstances - not whatever connection happens to be on the thread.
     *
     * <p>The source bound to the catalog here defers to whoever governs instance scope, as both Ranger sources
     * do, and the source that answers for instance scope decides from the client address. The check is handed a
     * connection explicitly while the thread carries a different one, which is the shape of the HTTP paths: a
     * check can run before its connection is installed on the thread, and a thread out of a pool carries
     * whatever the request before it left behind.
     */
    @Test
    public void testANestedGlobalScopeQuestionSeesTheContextOfTheCheck() {
        AtomicReference<String> seenByTheAuthority = new AtomicReference<>();
        AccessControllerManager manager = new AccessControllerManager(new Auth());
        Deencapsulation.setField(manager, "defaultAccessController", recordsClientIp(seenByTheAuthority));
        ConcurrentHashMap<String, AuthorizationPluginFactory> factories =
                Deencapsulation.getField(manager, "authorizationPluginFactories");
        factories.put(DEFERRING_SOURCE, defersToInstanceScope());

        ExternalCatalog catalog = mockCatalog("bound_to_a_deferring_source", 50L);
        ConnectContext leftOnTheThread = new ConnectContext();
        leftOnTheThread.setRemoteIP("10.0.0.1");
        leftOnTheThread.setCurrentUserIdentity(UserIdentity.ROOT);
        leftOnTheThread.setThreadLocalInfo();
        try {
            withCurrentCatalog(catalog, () -> {
                manager.createAccessController(catalog, DEFERRING_SOURCE, ImmutableMap.of(), false);
                ConnectContext handedOver = new ConnectContext();
                handedOver.setRemoteIP("10.0.0.2");
                handedOver.setCurrentUserIdentity(UserIdentity.ROOT);

                Assertions.assertTrue(manager.checkTblPriv(handedOver, catalog.getName(), "db", "tbl",
                        PrivPredicate.SELECT));
            });

            Assertions.assertEquals("10.0.0.2", seenByTheAuthority.get(),
                    "the nested question was answered about another connection");
        } finally {
            ConnectContext.remove();
        }
    }

    private static final String DEFERRING_SOURCE = "defers-to-instance-scope";

    /** A source of the current contract whose whole rule is "whoever governs instance scope decides". */
    private static AuthorizationPluginFactory defersToInstanceScope() {
        return new AuthorizationPluginFactory() {
            @Override
            public String name() {
                return DEFERRING_SOURCE;
            }

            @Override
            public AuthorizationPlugin create(Map<String, String> properties, AuthorizationContext context) {
                return new AuthorizationPlugin() {
                    @Override
                    public String name() {
                        return DEFERRING_SOURCE;
                    }

                    @Override
                    public void checkPrivilege(AuthorizedSubject subject, AuthorizedResource resource,
                            AccessRequirement requirement, AccessContext checkContext)
                            throws AccessDeniedException {
                        if (!context.grantedByGlobalScopeAuthority(subject, requirement)) {
                            throw AccessDeniedException.of(subject, resource, requirement, name());
                        }
                    }
                };
            }
        };
    }

    /** A source that answers yes and remembers the client address it was told about. */
    private static AuthorizationPlugin recordsClientIp(AtomicReference<String> seenClientIp) {
        return new AuthorizationPlugin() {
            @Override
            public String name() {
                return "records-client-ip";
            }

            @Override
            public void checkPrivilege(AuthorizedSubject subject, AuthorizedResource resource,
                    AccessRequirement requirement, AccessContext context) {
                seenClientIp.set(context.getClientIp().orElse(null));
            }
        };
    }

    private static final String RECORDING_SOURCE = "counts-every-question";

    /**
     * A session narrowed by SU is decided only by the built-in model, which applies the narrowing. A check of such
     * a session that routes to a source of its own - a table, its columns, its row filters and masks at a
     * catalog bound to that source, a global privilege at an instance-wide one - is refused without asking that
     * source, and so is the capture of the table's data policies. A session that is not narrowed, another
     * identity on the same thread, and the session once the narrowing is lifted are decided by that same source
     * as before. Both legs of the narrowing are covered: the subset a metadata RPC installs and the live session
     * on the thread. The built-in model is still asked for a narrowed session.
     */
    @Test
    public void testANarrowedSessionIsRefusedAtEverySourceButTheBuiltInModel() {
        AtomicInteger asked = new AtomicInteger();
        AccessControllerManager manager = new AccessControllerManager(new Auth());
        AuthorizationPlugin builtIn = Deencapsulation.getField(manager, "defaultAccessController");
        ConcurrentHashMap<String, AuthorizationPluginFactory> factories =
                Deencapsulation.getField(manager, "authorizationPluginFactories");
        factories.put(RECORDING_SOURCE, countingFactory(asked));
        ExternalCatalog catalog = mockCatalog("bound_to_a_counting_source", 60L);
        UserIdentity person = UserIdentity.createAnalyzedUserIdentWithIp("narrowed_person", "%");
        UserIdentity other = UserIdentity.createAnalyzedUserIdentWithIp("other_person", "%");
        withCurrentCatalog(catalog, () -> {
            manager.createAccessController(catalog, RECORDING_SOURCE, ImmutableMap.of(), false);
            String ctl = catalog.getName();
            // not narrowed: the catalog's source decides, as before
            assertDecidedBySource(manager, ctl, person, asked);

            Auth.setRpcSessionNarrowing(person, Collections.singleton("tenant_role"));
            try {
                assertRefusedWithoutAsking(manager, ctl, person, asked);
                // the narrowing is the identity's: another identity on the thread is decided as before
                assertDecidedBySource(manager, ctl, other, asked);
            } finally {
                Auth.clearRpcSessionNarrowing();
            }
            assertDecidedBySource(manager, ctl, person, asked);

            ConnectContext session = new ConnectContext();
            session.setRemoteIP("10.0.0.3");
            session.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("switcher", "%"));
            session.applySessionNarrowing(person, Collections.singleton("tenant_role"));
            session.setThreadLocalInfo();
            try {
                assertRefusedWithoutAsking(manager, ctl, person, asked);
                session.revertSessionNarrowing();
                assertDecidedBySource(manager, ctl, person, asked);
            } finally {
                ConnectContext.remove();
            }
        });

        // a source installed for the instance, asked about a global privilege
        Deencapsulation.setField(manager, "defaultAccessController", countingSource(asked));
        int before = asked.get();
        Assertions.assertTrue(manager.checkGlobalPriv(person, PrivPredicate.SHOW));
        Assertions.assertEquals(before + 1, asked.get());
        AtomicInteger builtInAsked = new AtomicInteger();
        Auth.setRpcSessionNarrowing(person, Collections.singleton("tenant_role"));
        try {
            Assertions.assertFalse(manager.checkGlobalPriv(person, PrivPredicate.SHOW));
            Assertions.assertEquals(before + 1, asked.get());
            // the built-in model applies the narrowing itself, and is asked
            Deencapsulation.setField(manager, "defaultAccessController", new InternalAuthorizationPlugin(new Auth()) {
                @Override
                public void checkPrivilege(AuthorizedSubject subject, AuthorizedResource resource,
                        AccessRequirement requirement, AccessContext context) {
                    builtInAsked.incrementAndGet();
                }
            });
            Assertions.assertTrue(manager.checkGlobalPriv(person, PrivPredicate.SHOW));
            Assertions.assertEquals(1, builtInAsked.get());
        } finally {
            Auth.clearRpcSessionNarrowing();
            Deencapsulation.setField(manager, "defaultAccessController", builtIn);
        }
    }

    /** The table, its columns, its row filters and its masks are each put to the catalog's source once. */
    private static void assertDecidedBySource(AccessControllerManager manager, String ctl, UserIdentity user,
            AtomicInteger asked) {
        int before = asked.get();
        Assertions.assertTrue(manager.checkTblPriv(user, ctl, "db", "tbl", PrivPredicate.SELECT));
        Assertions.assertDoesNotThrow(() -> manager.checkColumnsPriv(user, ctl, "db", "tbl",
                ImmutableSet.of("c1"), PrivPredicate.SELECT));
        Assertions.assertEquals(1, manager.evalRowFilterPolicies(user, ctl, "db", "tbl").size());
        Assertions.assertEquals(1, manager.evalDataMaskPolicies(user, ctl, "db", "tbl",
                ImmutableSet.of("c1")).size());
        Assertions.assertEquals(before + 4, asked.get());
    }

    /** The table, its columns, its row filters, its masks and their capture are refused; the source is not asked. */
    private static void assertRefusedWithoutAsking(AccessControllerManager manager, String ctl, UserIdentity user,
            AtomicInteger asked) {
        int before = asked.get();
        Assertions.assertFalse(manager.checkTblPriv(user, ctl, "db", "tbl", PrivPredicate.SELECT));
        AuthorizationException columns = Assertions.assertThrows(AuthorizationException.class,
                () -> manager.checkColumnsPriv(user, ctl, "db", "tbl", ImmutableSet.of("c1"), PrivPredicate.SELECT));
        Assertions.assertTrue(columns.getMessage().contains("narrowed by SU"), columns.getMessage());
        RuntimeException rows = Assertions.assertThrows(RuntimeException.class,
                () -> manager.evalRowFilterPolicies(user, ctl, "db", "tbl"));
        Assertions.assertTrue(rows.getMessage().contains("narrowed by SU"), rows.getMessage());
        RuntimeException masks = Assertions.assertThrows(RuntimeException.class,
                () -> manager.evalDataMaskPolicies(user, ctl, "db", "tbl", ImmutableSet.of("c1")));
        Assertions.assertTrue(masks.getMessage().contains("narrowed by SU"), masks.getMessage());
        RuntimeException captured = Assertions.assertThrows(RuntimeException.class,
                () -> manager.captureDataPolicyContext(user, ctl, "db", "tbl", ImmutableSet.of("c1"),
                        Mockito.mock(StatementContext.class)));
        Assertions.assertTrue(captured.getMessage().contains("narrowed by SU"), captured.getMessage());
        Assertions.assertEquals(before, asked.get());
    }

    /** A source of the current contract that {@link #countingSource} stands for. */
    private static AuthorizationPluginFactory countingFactory(AtomicInteger asked) {
        return new AuthorizationPluginFactory() {
            @Override
            public String name() {
                return RECORDING_SOURCE;
            }

            @Override
            public AuthorizationPlugin create(Map<String, String> properties, AuthorizationContext context) {
                return countingSource(asked);
            }
        };
    }

    /** A source that allows every check, holds one row filter and one mask, and counts every question. */
    private static AuthorizationPlugin countingSource(AtomicInteger asked) {
        return new AuthorizationPlugin() {
            @Override
            public String name() {
                return RECORDING_SOURCE;
            }

            @Override
            public void checkPrivilege(AuthorizedSubject subject, AuthorizedResource resource,
                    AccessRequirement requirement, AccessContext context) {
                asked.incrementAndGet();
            }

            @Override
            public List<RowFilterSpec> getRowFilters(AuthorizedSubject subject, AuthorizedResource.Table table,
                    AccessContext context) {
                asked.incrementAndGet();
                return Collections.singletonList(
                        new RowFilterSpec("counted_filter", "c1 = 1", RowFilterMergeType.RESTRICTIVE));
            }

            @Override
            public Map<String, DataMaskSpec> getDataMasks(AuthorizedSubject subject, AuthorizedResource.Table table,
                    Set<String> columns, AccessContext context) {
                asked.incrementAndGet();
                return Collections.singletonMap("c1", new DataMaskSpec("counted_mask", "NULL"));
            }
        };
    }

    private ExternalCatalog mockCatalog(String name, long id) {
        ExternalCatalog catalog = Mockito.mock(ExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn(name);
        Mockito.when(catalog.getId()).thenReturn(id);
        return catalog;
    }

    private void withCurrentCatalog(ExternalCatalog catalog, Runnable action) {
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog(catalog.getName())).thenReturn(catalog);
            action.run();
        }
    }

    /**
     * A column check naming no column is refused rather than answered.
     *
     * <p>Every source decides such a check by walking the columns, so an empty set is a loop with nothing in
     * it - which each of them answers yes to by construction, each for a reason of its own. Not reachable from
     * the planner, which branches to the table check when a statement reads no column in particular; reachable
     * from {@code FrontendServiceImpl.checkAuth}, which takes the column list off the wire.
     */
    @Test
    public void testAColumnCheckNamingNoColumnIsRefused() {
        CatalogAccessController defaultAccessController = Mockito.mock(CatalogAccessController.class);
        AccessControllerManager manager = createAccessControllerManager(defaultAccessController);
        UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");

        Assertions.assertThrows(AuthorizationException.class, () -> manager.checkColumnsPriv(userIdentity,
                "internal", "db", "tbl", ImmutableSet.of(), PrivPredicate.SELECT));
        Assertions.assertThrows(AuthorizationException.class, () -> manager.checkColumnsPriv(userIdentity,
                "internal", "db", "tbl", null, PrivPredicate.SELECT));
    }

    private AccessControllerManager createAccessControllerManager(CatalogAccessController defaultAccessController) {
        AccessControllerManager accessControllerManager = new AccessControllerManager(new Auth());
        Deencapsulation.setField(accessControllerManager, "defaultAccessController",
                new LegacyAccessControllerPlugin("mock", defaultAccessController,
                        (subject, requirement, context) -> false));
        return accessControllerManager;
    }

    /** The controller behind an installed source; what the manager holds is the source, not the controller. */
    private CatalogAccessController controllerOf(AccessControllerManager manager, String ctl) {
        return ((LegacyAccessControllerPlugin) manager.getAccessControllerOrDefault(ctl)).getController();
    }
}
