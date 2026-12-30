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

import org.apache.doris.analysis.ResourceTypeEnum;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.authorization.AccessContext;
import org.apache.doris.authorization.AccessDeniedException;
import org.apache.doris.authorization.AccessRequirement;
import org.apache.doris.authorization.AuthorizedResource;
import org.apache.doris.authorization.AuthorizedSubject;
import org.apache.doris.authorization.DataMaskSpec;
import org.apache.doris.authorization.ResourceKind;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.authorization.spi.AuthorizationPlugin;
import org.apache.doris.authorization.spi.AuthorizationPluginFactory;
import org.apache.doris.catalog.AuthorizationInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AuthorizationException;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.ClassLoaderUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.extension.loader.ApiVersionGate;
import org.apache.doris.extension.loader.ClassLoadingPolicy;
import org.apache.doris.extension.loader.DirectoryPluginRuntimeManager;
import org.apache.doris.extension.loader.LoadFailure;
import org.apache.doris.extension.loader.LoadReport;
import org.apache.doris.extension.loader.PluginHandle;
import org.apache.doris.extension.loader.PluginRegistry;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.plugin.PropertiesUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * AccessControllerManager is the entry point of privilege authentication.
 *
 * <p>Access is decided by authorization sources - the built-in privilege model, or a plugin standing for an
 * external system - and this class decides only which one to ask: system-wide objects and catalog level
 * grants go to the source {@code access_controller_type} installs, everything inside a catalog goes to the
 * source that catalog is bound to. Whatever that source answers is the answer. The manager establishes no
 * privilege of its own beforehand and never combines two sources' verdicts, so which policies apply to a
 * resource is readable from which source the catalog is bound to.
 *
 * <p><b>The exemptions to that.</b> Three places grant access without asking any source, and they are the
 * whole of the list:
 * <ul>
 *   <li>{@link ConnectContext#isSkipAuth()} - honoured by {@link #checkTblPriv} and
 *       {@link #checkColumnsPriv}, and only by the overloads that take a {@code ConnectContext}. It is set in
 *       five places, and not all five mean the same thing: four are a statement the engine is running on its
 *       own behalf inside another statement the caller was already authorized for, while the fifth,
 *       {@code FrontendServiceImpl#fetchLoadJob}, builds a context with no user identity at all - a system
 *       table read on behalf of a backend, which has no account to check, and whose context is cleared in a
 *       {@code finally};</li>
 *   <li>{@link Config#skip_catalog_priv_check} on a catalog bound to a source of its own, in
 *       {@link #checkCtlPriv}: such a catalog stores no catalog level grant anywhere, so with the check
 *       switched off there is nobody left to ask;</li>
 *   <li>the literal {@code root} and {@code admin} accounts are exempt from row filters and column masks -
 *       not here but in the planner, see
 *       {@code LogicalCheckPolicy#findPolicy}. That one is the engine's own and is not offered to a source
 *       to decide.</li>
 * </ul>
 *
 * <p><b>A session narrowed by SU.</b> Its role narrowing is applied by the built-in privilege model only. A check
 * of such a session - a privilege, a row filter or a column mask - that the routing sends to any other source is
 * refused here, without asking that source. This grants nothing; a check of a session that is not narrowed is
 * routed and answered as above.
 */
public class AccessControllerManager {
    private static final Logger LOG = LogManager.getLogger(AccessControllerManager.class);

    /**
     * The authorization plugin API contract this FE serves. Built from the version filtered into
     * fe-authorization-spi at build time, anchored on {@link AuthorizationPluginFactory} so that it is read
     * from the very artifact carrying the SPI. A missing or malformed resource is a build defect and fails
     * class initialization loudly rather than degrading into a check that admits everything.
     */
    private static final ApiVersionGate API_VERSION_GATE =
            ApiVersionGate.forFamily("authorization", AuthorizationPluginFactory.class);

    /**
     * Loaded from the FE rather than from the plugin jar, so that the types crossing the boundary - the
     * decision vocabulary in {@code org.apache.doris.authorization} and the contract in its {@code .spi}
     * sub-package - exist exactly once. A plugin carrying its own copy would hand back objects the engine
     * refuses to recognise as the types it asked for.
     */
    private static final List<String> AUTHORIZATION_PARENT_FIRST_PREFIXES =
            Collections.singletonList("org.apache.doris.authorization.");

    /** Family label in the process-wide {@link PluginRegistry}, i.e. in information_schema.extensions. */
    private static final String PLUGIN_FAMILY = "AUTHORIZATION";

    /**
     * Authorization sources that used to be published by a factory class of fe-core's own, and the name each
     * is published under now.
     *
     * <p>A catalog names its source in {@code access_controller.class}, and that value is persisted with the
     * catalog: an FE upgraded across the release that moved a source out of fe-core reads back the class name
     * written when the catalog was created. {@link #accessControllerClassNameMapping} answers for every
     * factory class that still exists, being filled from the classes actually registered; this table answers
     * for the ones that no longer do.
     *
     * <p>It lives here, and not in the plugin, because the class it names was fe-core's: whoever owned an
     * identifier owns remembering it. Trino, renaming its Hive connector, put the superseded name in the Hive
     * plugin for that same reason - there the identifier that went stale was the plugin's own.
     */
    private static final Map<String, String> SOURCES_THAT_LEFT_THE_KERNEL = ImmutableMap.of(
            "org.apache.doris.mysql.privilege.RangerDorisAccessControllerFactory", "ranger-doris");

    private Auth auth;
    // Governs everything no catalog-bound source governs; the built-in model unless configured otherwise
    private AuthorizationPlugin defaultAccessController;
    // A catalog name can be reused after DROP. Keep the catalog id next to the source so cleanup from
    // an old catalog generation can never remove or close the replacement generation's source.
    private Map<String, CatalogAccessControllerEntry> ctlToCtlAccessController = Maps.newConcurrentMap();
    // Factories publishing an authorization source under the current contract, by the name it is selected by
    private ConcurrentHashMap<String, AuthorizationPluginFactory> authorizationPluginFactories
            = new ConcurrentHashMap<>();
    // Cache of loaded access controller factories for quick creation of new access controllers
    private ConcurrentHashMap<String, AccessControllerFactory> accessControllerFactoriesCache
            = new ConcurrentHashMap<>();
    // Mapping between access controller class names and their identifiers for easy lookup of factory identifiers
    private ConcurrentHashMap<String, String> accessControllerClassNameMapping = new ConcurrentHashMap<>();
    // Holds the classloader of every plugin loaded from a directory, for the lifetime of the FE
    private final DirectoryPluginRuntimeManager<AuthorizationPluginFactory> pluginDirectoryRuntime =
            new DirectoryPluginRuntimeManager<>();
    /**
     * Plugins the startup sweep refused, whatever it refused them on.
     *
     * <p>Kept because the refusal and the complaint happen in different places: the load is a startup sweep
     * that logs and carries on, while what an operator sees is "no authorization plugin factory found for
     * {@code <name>}" from whoever asked for that name. Without this, a plugin that was refused would be
     * indistinguishable from one that was never installed - which is just as true of a plugin whose jars
     * would not resolve or whose factory would not instantiate as it is of one built against another
     * release, so every stage is collected here and each entry says which stage it came from.
     */
    private final List<String> pluginLoadRejections = new CopyOnWriteArrayList<>();

    /**
     * A manager that authorizes nothing loads nothing: see {@link #AccessControllerManager(Auth, boolean)}.
     * Kept as a field because the catalog-bound sources are built lazily, long after the constructor.
     */
    private final boolean authorizesNothing;

    public AccessControllerManager(Auth auth) {
        this(auth, false);
    }

    /**
     * @param isCheckpointCatalog whether this belongs to a checkpoint {@link Env}, which only replays
     *         metadata to write an image and authorizes nothing. Such an {@code Env} must neither sweep the
     *         plugin directory nor build an authorization source: a source starts threads - a Ranger one
     *         starts a policy refresher and a policy download timer - that nothing ever stops, and a
     *         checkpoint {@code Env} is built and discarded twice per checkpoint round, forever.
     */
    public AccessControllerManager(Auth auth, boolean isCheckpointCatalog) {
        this.auth = auth;
        this.authorizesNothing = isCheckpointCatalog;
        if (isCheckpointCatalog) {
            this.defaultAccessController = new InternalAuthorizationPlugin(auth);
        } else {
            loadAccessControllerPlugins();
            String accessControllerName = Config.access_controller_type;
            this.defaultAccessController = loadAccessControllerOrThrow(accessControllerName);
        }
        ctlToCtlAccessController.put(InternalCatalog.INTERNAL_CATALOG_NAME,
                new CatalogAccessControllerEntry(
                        InternalCatalog.INTERNAL_CATALOG_ID, defaultAccessController, false));
    }

    private static final class CatalogAccessControllerEntry {
        private final long catalogId;
        private final AuthorizationPlugin accessController;
        // The default source is shared with the internal catalog. Catalog aliases must detach it but never
        // close it when an external catalog is reset or dropped.
        private final boolean owned;

        private CatalogAccessControllerEntry(
                long catalogId, AuthorizationPlugin accessController, boolean owned) {
            this.catalogId = catalogId;
            this.accessController = accessController;
            this.owned = owned;
        }
    }

    private AuthorizationPlugin loadAccessControllerOrThrow(String accessControllerName) {
        if (accessControllerName.equalsIgnoreCase(InternalAuthorizationPlugin.NAME)) {
            return new InternalAuthorizationPlugin(auth);
        }
        if (!isKnownAuthorizationSource(accessControllerName)) {
            throw new RuntimeException("No authorization plugin factory found for " + accessControllerName
                    + "." + pluginLocationHint() + pluginLoadRejectionHint());
        }
        Map<String, String> prop;
        try {
            prop = PropertiesUtils.loadAccessControllerPropertiesOrNull();
        } catch (IOException e) {
            throw new RuntimeException("Failed to load authorization properties."
                    + "Please check the configuration file, authorization name is " + accessControllerName, e);
        }
        return create(accessControllerName, prop);
    }

    /**
     * Builds the authorization source published under {@code name}, whichever contract publishes it.
     *
     * <p>A source written against the current contract is built with the context it may put questions to the
     * engine through. It cannot be handed that context any earlier than this - the context has to name the
     * source it belongs to, and the source does not exist until its factory has run.
     *
     * <p>The factory runs under its own plugin's classloader as the thread context one. A plugin that bundles
     * a library which resolves class names through the context classloader - Hadoop's Configuration is the
     * one both Ranger sources drag in - would otherwise load the name from the engine's copy of that library
     * and get back a class the plugin's own copy does not recognise as implementing its interface. The
     * refresher threads such a library starts inherit this classloader too, which is what keeps them working
     * after the swap is undone.
     */
    private AuthorizationPlugin create(String name, Map<String, String> properties) {
        if (InternalAuthorizationPlugin.NAME.equalsIgnoreCase(name)) {
            // The built-in model is published by no factory, so it is named here rather than looked up.
            return new InternalAuthorizationPlugin(auth);
        }
        AuthorizationPluginFactory factory = authorizationPluginFactories.get(name);
        if (factory == null) {
            // The deprecated contract crosses the same boundary and is wrapped for the same reason: this one
            // builds a controller that both Ranger sources used to be, Hadoop's Configuration and all.
            AccessControllerFactory legacyFactory = accessControllerFactoriesCache.get(name);
            return adapt(name, inClassLoaderOf(legacyFactory,
                    () -> legacyFactory.createAccessController(properties)));
        }
        EngineAuthorizationContext context = new EngineAuthorizationContext(this, auth);
        Map<String, String> pluginProperties = properties == null ? Collections.emptyMap() : properties;
        AuthorizationPlugin plugin = inClassLoaderOf(factory,
                () -> factory.create(pluginProperties, context));
        context.servedBy(plugin);
        return plugin;
    }

    /**
     * Runs one call into a plugin with that plugin's own classloader as the thread context one, and puts back
     * whatever was there afterwards.
     *
     * <p>Every crossing into plugin code goes through here or through {@link #checkInClassLoaderOf}, not just
     * the one that builds it. A plugin that bundles a library resolving class names through the context
     * classloader - Hadoop's Configuration is the one both Ranger sources drag in - would otherwise load the
     * name from the engine's copy of that library and get back a class its own copy does not recognise as
     * implementing its interface. The same reasoning makes the connector family wrap all of its boundaries;
     * leaving one unwrapped is a defect that only shows up with a plugin that happens to resolve something
     * there.
     */
    private static <T> T inClassLoaderOf(Object plugin, Supplier<T> call) {
        Thread current = Thread.currentThread();
        ClassLoader callerLoader = current.getContextClassLoader();
        try {
            current.setContextClassLoader(classLoaderOf(plugin));
            return call.get();
        } finally {
            current.setContextClassLoader(callerLoader);
        }
    }

    /** {@link #inClassLoaderOf} for the one boundary that may refuse. */
    private static void checkInClassLoaderOf(AuthorizationPlugin plugin, PluginCheck check)
            throws AccessDeniedException {
        Thread current = Thread.currentThread();
        ClassLoader callerLoader = current.getContextClassLoader();
        try {
            current.setContextClassLoader(classLoaderOf(plugin));
            check.run();
        } finally {
            current.setContextClassLoader(callerLoader);
        }
    }

    /**
     * The classloader a call into {@code plugin} has to run under.
     *
     * <p>Its own, except for a controller of the deprecated shape: what the engine holds there is a
     * {@link LegacyAccessControllerPlugin} of fe-core's own, so pinning to the wrapper's class would pin to
     * fe-core's loader and leave the controller behind it - loaded from the plugin directory through a
     * {@code ChildFirstClassLoader} - resolving names out of the FE's copy of whatever library it bundles,
     * which is the very thing this wrapping exists to prevent. {@link #isSharedDefault} unwraps for its own
     * reasons; this is the other place the wrapper is not the thing itself.
     */
    private static ClassLoader classLoaderOf(Object plugin) {
        Object target = plugin instanceof LegacyAccessControllerPlugin
                ? ((LegacyAccessControllerPlugin) plugin).getController()
                : plugin;
        return target.getClass().getClassLoader();
    }

    /** One check inside a plugin; refusing is the only thing it may fail with. */
    @FunctionalInterface
    private interface PluginCheck {
        void run() throws AccessDeniedException;
    }

    /** Presents a controller written against the older per-scope interface as an authorization source. */
    private AuthorizationPlugin adapt(String name, CatalogAccessController controller) {
        // The global verdict the older interface was handed alongside every scoped question. Routed like any
        // other global check, which is where the engine read it from before - and under the circumstances of
        // the check that provoked it, because the source answering for instance scope may well be a plugin
        // that looks at the client address, and this question is about the same statement.
        return new LegacyAccessControllerPlugin(name, controller,
                (subject, requirement, context) -> decide(AccessTranslation.userIdentityOf(subject, context),
                        AuthorizedResource.global(), requirement, context));
    }

    private boolean isKnownAuthorizationSource(String name) {
        return InternalAuthorizationPlugin.NAME.equalsIgnoreCase(name)
                || authorizationPluginFactories.containsKey(name)
                || accessControllerFactoriesCache.containsKey(name);
    }

    /**
     * Loads every source this FE can select, class path before directory in both contracts.
     *
     * <p>The order is what makes "a jar dropped into the plugin directory can never displace a source shipped
     * with the FE" true: the directory sweep skips a name that is taken, so every name the class path
     * publishes has to be registered before it runs - under either contract, since the two share one
     * namespace.
     */
    private void loadAccessControllerPlugins() {
        // The built-in model is published by no factory, so nothing else would give it an inventory row -
        // leaving information_schema.extensions listing the sources that are installed but idle, and not the
        // one that decides every check on a default FE.
        PluginRegistry.getInstance().register(PLUGIN_FAMILY, InternalAuthorizationPlugin.NAME,
                PluginRegistry.implementationVersionOf(InternalAuthorizationPlugin.class),
                "The privilege model Doris ships with: users, roles and GRANT statements",
                PluginRegistry.PluginSource.BUILTIN);
        // Sources on the FE's class path. Held to the plugin API version like the directory channel: nothing
        // in this source tree publishes an AuthorizationPluginFactory here any more - the Ranger sources are
        // installed as plugins - so in a release package the only thing this channel can find is a jar
        // someone added to fe/lib, built against some other Doris release.
        Iterator<ServiceLoader.Provider<AuthorizationPluginFactory>> providers =
                ServiceLoader.load(AuthorizationPluginFactory.class).stream().iterator();
        while (true) {
            ServiceLoader.Provider<AuthorizationPluginFactory> descriptor;
            try {
                if (!providers.hasNext()) {
                    break;
                }
                descriptor = providers.next();
            } catch (ServiceConfigurationError e) {
                // A service declaration naming a class this FE cannot load - the same stale jar as above,
                // one release further out of date. The sweep carries on rather than stopping at the first
                // one: ServiceLoader clears the pending error as it throws it
                // (LazyClassPathLookupIterator.nextService), so the next hasNext() resumes at the following
                // declaration rather than repeating this one. What is lost is not always a single entry -
                // a services file this parser cannot read at all loses every declaration left in that file,
                // since ServiceLoader.parse abandons the file - but the other jars' declarations are still
                // reached, which is the property this loop is for.
                LOG.warn("Skip an authorization plugin factory from class path: a service declaration there"
                        + " cannot be read", e);
                pluginLoadRejections.add("class path (service declaration): " + e.getMessage());
                continue;
            }
            Class<? extends AuthorizationPluginFactory> factoryClass = descriptor.type();
            String rejection = API_VERSION_GATE.rejectionReasonForClass(factoryClass);
            if (rejection != null) {
                // Refuse the descriptor before get(): an incompatible factory's constructor may link against
                // an API this FE must never execute.
                LOG.warn("Skip authorization plugin factory {} from class path: {}",
                        factoryClass.getName(), rejection);
                pluginLoadRejections.add(factoryClass.getName() + " (class path): " + rejection);
                continue;
            }
            AuthorizationPluginFactory factory;
            String name;
            try {
                // Both of these run the plugin's own code - a constructor and a self-reported name - and the
                // only thing this channel can find in a release package is a jar someone added to fe/lib,
                // built against some other Doris release. One that throws is refused cleanly rather than
                // taking the FE down at startup, which is the same reason the version gate above exists.
                factory = descriptor.get();
                name = factory.name();
            } catch (ServiceConfigurationError | RuntimeException e) {
                LOG.warn("Skip authorization plugin factory {} from class path: construction failed",
                        factoryClass.getName(), e);
                pluginLoadRejections.add(factoryClass.getName() + " (class path): construction failed");
                continue;
            }
            LOG.info("Found authorization plugin factory: {} from class path.", name);
            // Settled before any table is keyed by it. A name the registry cannot use - null, blank,
            // over-long, illegally spelt - would otherwise reach the factory table, which is a
            // ConcurrentHashMap: a null there takes the FE down at startup out of this constructor, rather
            // than skipping the one entry this sweep is written to skip. And a reserved name is checked here
            // rather than left to registerPluginFactory below, so that the registry is not left holding an
            // inventory row for a source no catalog can select.
            String unusableName = PluginRegistry.rejectionReasonFor(name);
            if (unusableName != null) {
                LOG.warn("Skip authorization plugin factory {} from class path: {}",
                        factoryClass.getName(), unusableName);
                pluginLoadRejections.add(factoryClass.getName() + " (name): " + unusableName);
                continue;
            }
            if (isReservedSourceName(name)) {
                LOG.warn("Skip authorization plugin factory {} from class path: '{}' is the name the built-in"
                        + " privilege model is selected by and cannot be published by a plugin.",
                        factoryClass.getName(), name);
                pluginLoadRejections.add(factoryClass.getName() + " (name): '" + name + "' is reserved");
                continue;
            }
            try {
                // Snapshot the metadata it reports before admitting it, so one throwing implementation is
                // rejected cleanly instead of ending up selectable with no inventory row. Registered under
                // the name this channel already asked it for, rather than by asking again as registerBuiltin
                // would - the factory table, the registry and this loop all have to be keyed the same, and
                // re-entering plugin code for a name it has already reported is both a second answer and a
                // second chance to throw.
                //
                // A false here means the row was already there, which is not a reason to refuse the source:
                // this registry is process-wide while an AccessControllerManager is per Env, and a checkpoint
                // Env sweeps the same class path a second time. The names it would refuse were settled above.
                PluginRegistry.getInstance().register(PLUGIN_FAMILY, name,
                        PluginRegistry.implementationVersionOf(factory.getClass()),
                        factory.description(), PluginRegistry.PluginSource.BUILTIN);
            } catch (RuntimeException | LinkageError e) {
                LOG.warn("Skip authorization plugin factory {} from class path: self-reported metadata failed",
                        factoryClass.getName(), e);
                pluginLoadRejections.add(factoryClass.getName()
                        + " (class path): self-reported metadata failed");
                continue;
            }
            registerPluginFactory(name, factory);
        }
        sweepClassPathForLegacyFactories();
        loadAuthorizationPluginsFromDirectory();
        List<AccessControllerFactory> loader = null;
        try {
            loader = ClassLoaderUtils.loadServicesFromDirectory(AccessControllerFactory.class);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load Authorization Plugin Factories", e);
        }
        for (AccessControllerFactory factory : loader) {
            String name;
            try {
                // Asked once, as on the class path channel; a LinkageError is what a factory compiled against
                // another release throws here.
                name = factory.factoryIdentifier();
            } catch (RuntimeException | LinkageError e) {
                LOG.warn("Skip access controller factory {} from directory: it cannot report its name",
                        factory.getClass().getName(), e);
                pluginLoadRejections.add(factory.getClass().getName()
                        + " (directory): it cannot report its name");
                continue;
            }
            LOG.info("Found Access Controller Plugin Factory: {} from directory.", name);
            registerLegacyFactory(name, factory, true);
        }
    }

    /**
     * Sweeps the FE's class path for the deprecated {@link AccessControllerFactory} contract.
     *
     * <p>Held to the same standard as the channel above rather than run bare, and for the same reason: the
     * only thing this can find in a release package is a jar someone added to {@code fe/lib}, built against
     * some other Doris release. Bare, a stale {@code META-INF/services} entry there throws a
     * {@link ServiceConfigurationError} out of this method, out of the constructor, and the FE does not start,
     * with the top of the stack pointing at {@code ServiceLoader} rather than at the jar. One bad entry costs
     * that entry.
     */
    private void sweepClassPathForLegacyFactories() {
        Iterator<ServiceLoader.Provider<AccessControllerFactory>> providers =
                ServiceLoader.load(AccessControllerFactory.class).stream().iterator();
        while (true) {
            ServiceLoader.Provider<AccessControllerFactory> descriptor;
            try {
                if (!providers.hasNext()) {
                    break;
                }
                descriptor = providers.next();
            } catch (ServiceConfigurationError e) {
                LOG.warn("Skip an access controller factory from class path: a service declaration there"
                        + " cannot be read", e);
                pluginLoadRejections.add("class path (service declaration): " + e.getMessage());
                continue;
            }
            AccessControllerFactory factory;
            String name;
            try {
                // Both of these run the plugin's own code - a constructor and a self-reported name. A
                // LinkageError is what a factory compiled against another release actually throws, so it is
                // caught here too; asked once, because asking again is a second answer and a second throw.
                factory = descriptor.get();
                name = factory.factoryIdentifier();
            } catch (ServiceConfigurationError | RuntimeException | LinkageError e) {
                LOG.warn("Skip access controller factory {} from class path: construction failed",
                        descriptor.type().getName(), e);
                pluginLoadRejections.add(descriptor.type().getName()
                        + " (class path): construction failed");
                continue;
            }
            LOG.info("Found Access Controller Plugin Factory: {} from class path.", name);
            registerLegacyFactory(name, factory, false);
        }
    }

    /**
     * Loads authorization plugins from {@code authorization_plugins_dir}, laid out one plugin per
     * subdirectory: {@code <dir>/*.jar} plus {@code <dir>/lib/*.jar}.
     *
     * <p>A directory that fails is logged and skipped: one unusable plugin must not stop an FE from
     * starting, and if the failed one is the very source {@code access_controller_type} names, the
     * constructor refuses right afterwards anyway - with the reason attached, see
     * {@link #pluginLoadRejectionHint()}.
     *
     * <p>This is a different layout from the one the deprecated {@link AccessControllerFactory} channel
     * reads out of the same directory, which takes jars lying loose at its root. The two cannot collide:
     * that channel lists only files, this one lists only subdirectories.
     */
    private void loadAuthorizationPluginsFromDirectory() {
        List<Path> pluginRoots = new ArrayList<>();
        for (Path root : ClassLoaderUtils.parsePluginRootDirectories(Config.authorization_plugins_dir)) {
            if (Files.isDirectory(root)) {
                pluginRoots.add(root);
            } else {
                // Having nowhere to put plugins is the normal state of an FE with none, so this is not a
                // warning: one that fires on every start teaches operators to skip the ones that matter.
                LOG.info("No authorization plugin directory at {}; skipping the directory channel.", root);
            }
        }
        if (pluginRoots.isEmpty()) {
            return;
        }
        LoadReport<AuthorizationPluginFactory> report = pluginDirectoryRuntime.loadAll(
                pluginRoots,
                AccessControllerManager.class.getClassLoader(),
                AuthorizationPluginFactory.class,
                new ClassLoadingPolicy(AUTHORIZATION_PARENT_FIRST_PREFIXES),
                API_VERSION_GATE);

        for (LoadFailure failure : report.getFailures()) {
            LOG.warn("Skip authorization plugin directory: pluginDir={}, stage={}, message={}",
                    failure.getPluginDir(), failure.getStage(), failure.getMessage(), failure.getCause());
            pluginLoadRejections.add(failure.getPluginDir() + " (" + failure.getStage() + "): "
                    + failure.getMessage());
        }

        for (PluginHandle<AuthorizationPluginFactory> handle : report.getSuccesses()) {
            String name = handle.getPluginName();
            if (isKnownAuthorizationSource(name)) {
                // Whatever is already installed under this name keeps it, so that dropping a jar into the
                // plugin directory can never displace a source on the class path or the built-in model. Both
                // contracts publish into the same namespace, so both tables have to be consulted - and so does
                // the name the built-in model is selected by.
                //
                // It says nothing about two plugin directories: the Ranger sources this release ships are
                // themselves directory plugins, and between directories the one the loader reaches first keeps
                // the name, so a directory sorting ahead of ranger-doris and reporting that name would take it
                // and the shipped one would be the one refused here. Whoever can write into the plugin
                // directory can do worse than that, which is why this is documented rather than ordered.
                LOG.warn("Skip authorization plugin '{}' from {}: that name is already taken by a source on"
                        + " the class path", name, handle.getPluginDir());
                pluginLoadRejections.add(handle.getPluginDir() + " (name): '" + name
                        + "' is already taken by a source on the class path");
                pluginDirectoryRuntime.discard(name);
                continue;
            }
            // Under the name the loader snapshotted at load time, not one read out of the plugin again: the
            // factory table, the registry and discard() all have to be keyed the same, and re-entering plugin
            // code for a name it has already reported is both a second answer and a second chance to throw.
            if (!registerPluginFactory(name, handle.getFactory())) {
                pluginDirectoryRuntime.discard(name);
                continue;
            }
            // Only a plugin that was actually admitted gets an inventory row, so
            // information_schema.extensions never lists an authorization source nothing can reach.
            PluginRegistry.getInstance().registerExternal(PLUGIN_FAMILY, handle);
            LOG.info("Loaded authorization plugin: name={}, pluginDir={}, jarCount={}",
                    name, handle.getPluginDir(), handle.getResolvedJars().size());
        }
    }

    /** @return whether the source was registered; a source claiming a reserved name is refused. */
    private boolean registerPluginFactory(String name, AuthorizationPluginFactory factory) {
        if (isReservedSourceName(name)) {
            LOG.warn("Skip authorization plugin factory {}: '{}' is the name the built-in privilege model is"
                    + " selected by and cannot be published by a plugin.", factory.getClass().getName(), name);
            pluginLoadRejections.add(factory.getClass().getName() + " (name): '" + name + "' is reserved");
            return false;
        }
        authorizationPluginFactories.put(name, factory);
        // Keeps `access_controller.class = <factory class name>` working for a source published this way,
        // which is how a catalog written before plugin names existed still names its source.
        accessControllerClassNameMapping.put(factory.getClass().getName(), name);
        return true;
    }

    /**
     * @param name the identifier this factory reported, asked of it once by the channel that found it. Passed
     *         in rather than read again here for the reason the directory channel above gives: re-entering
     *         plugin code for a name it has already reported is both a second answer and a second chance to
     *         throw, and the tables keyed by it have to agree.
     * @param fromDirectory whether this came out of the plugin directory rather than off the class path. A
     *         directory one gives up a name that is taken, which is what makes "a jar dropped into the plugin
     *         directory can never displace a source on the class path" true of this contract too: the
     *         registry keeps the first row it was given, so overwriting the factory here would leave
     *         information_schema.extensions describing a source that no longer answers anything.
     */
    private void registerLegacyFactory(String name, AccessControllerFactory factory, boolean fromDirectory) {
        String unusableName = PluginRegistry.rejectionReasonFor(name);
        if (unusableName != null) {
            // Before any table is keyed by it: a null name reaches a ConcurrentHashMap two lines down and
            // takes the FE down at startup, which is the one outcome this whole sweep is written to avoid.
            LOG.warn("Skip access controller factory {}: {}", factory.getClass().getName(), unusableName);
            pluginLoadRejections.add(factory.getClass().getName() + " (name): " + unusableName);
            return;
        }
        if (isReservedSourceName(name)) {
            LOG.warn("Skip access controller factory {}: '{}' is the name the built-in privilege model is"
                    + " selected by and cannot be published by a plugin.", factory.getClass().getName(), name);
            pluginLoadRejections.add(factory.getClass().getName() + " (name): '" + name + "' is reserved");
            return;
        }
        if (fromDirectory && isKnownAuthorizationSource(name)) {
            LOG.warn("Skip access controller factory {} from directory: '{}' is already taken by a source on"
                    + " the class path", factory.getClass().getName(), name);
            pluginLoadRejections.add(factory.getClass().getName() + " (name): '" + name
                    + "' is already taken by a source on the class path");
            return;
        }
        if (authorizationPluginFactories.containsKey(name)) {
            // Both were found, so say which one answers rather than letting the loser look installed.
            LOG.warn("Authorization source {} is published both as a plugin and as an access controller"
                    + " factory; the plugin is the one used.", name);
        } else {
            LOG.warn("Authorization source {} implements the deprecated {} interface. It keeps working, but"
                            + " that interface will be removed: implement {} instead and ship the plugin as"
                            + " a subdirectory of {}, declaring {}={} in its jar manifest.",
                    name, AccessControllerFactory.class.getName(), AuthorizationPluginFactory.class.getName(),
                    Config.authorization_plugins_dir, API_VERSION_GATE.getManifestAttribute(),
                    API_VERSION_GATE.getExpectedVersion());
            // An inventory row of its own, so that information_schema.extensions answers "which sources can
            // this FE select" rather than "which of them happen to use the current contract".
            PluginRegistry.getInstance().register(PLUGIN_FAMILY, name,
                    PluginRegistry.implementationVersionOf(factory.getClass()),
                    "Access controller implementing the deprecated " + AccessControllerFactory.class.getName(),
                    PluginRegistry.PluginSource.EXTERNAL);
        }
        accessControllerFactoriesCache.put(name, factory);
        accessControllerClassNameMapping.put(factory.getClass().getName(), name);
    }

    /**
     * Whether {@code name} is the one the built-in privilege model answers to.
     *
     * <p>Reserved in both selectors, not just in {@code access_controller_type}: a plugin publishing it would
     * be selectable by a catalog's {@code access_controller.class} and unselectable for the instance, which
     * is the same name meaning two different sources depending on where it is written.
     */
    private static boolean isReservedSourceName(String name) {
        return InternalAuthorizationPlugin.NAME.equalsIgnoreCase(name);
    }

    /**
     * A clause naming whatever the startup sweep refused, or the empty string when it refused nothing.
     *
     * <p>Appended to "no authorization plugin factory found for {@code <name>}". A refused plugin never reaches
     * the factory table, and the sweep itself does not fail, so without this a refusal would only ever be an
     * FE log line nobody correlates with the failure they are looking at.
     */
    private String pluginLoadRejectionHint() {
        if (pluginLoadRejections.isEmpty()) {
            return "";
        }
        return " Note that " + pluginLoadRejections.size()
                + " plugin(s) were refused while loading: "
                + String.join("; ", pluginLoadRejections);
    }

    /** The authorization source governing the objects inside {@code ctl}. */
    public AuthorizationPlugin getAccessControllerOrDefault(String ctl) {
        if (InternalCatalog.INTERNAL_CATALOG_NAME.equals(ctl)) {
            return defaultAccessController;
        }
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(ctl);
        if (catalog != null && catalog instanceof ExternalCatalog) {
            CatalogAccessControllerEntry entry = ctlToCtlAccessController.get(ctl);
            if (entry != null && entry.catalogId == catalog.getId()) {
                return entry.accessController;
            }
            lazyLoadCtlAccessController((ExternalCatalog) catalog, ctl);
            entry = ctlToCtlAccessController.get(ctl);
            if (entry != null && entry.catalogId == catalog.getId()) {
                return entry.accessController;
            }
        }

        return defaultAccessController;
    }

    private void lazyLoadCtlAccessController(ExternalCatalog catalog, String catalogName) {
        if (authorizesNothing) {
            // Same reason the constructor loaded nothing: a checkpoint Env replays a CREATE CATALOG but never
            // authorizes against it, and the source it would build here starts threads nothing stops.
            return;
        }
        CatalogAccessControllerEntry staleEntry = null;
        synchronized (this) {
            if (!isCurrentCatalog(catalog, catalogName)) {
                return;
            }
            CatalogAccessControllerEntry entry = ctlToCtlAccessController.get(catalogName);
            if (entry != null && entry.catalogId == catalog.getId()) {
                return;
            }
            if (entry != null && ctlToCtlAccessController.remove(catalogName, entry)) {
                staleEntry = entry;
            }
        }
        closeEntry(catalogName, staleEntry);

        catalog.initAccessController(false);

        CatalogAccessControllerEntry displaced = null;
        boolean stillCurrent;
        synchronized (this) {
            stillCurrent = isCurrentCatalog(catalog, catalogName);
            if (stillCurrent) {
                CatalogAccessControllerEntry entry = ctlToCtlAccessController.get(catalogName);
                if (entry == null || entry.catalogId != catalog.getId()) {
                    displaced = ctlToCtlAccessController.put(catalogName,
                            new CatalogAccessControllerEntry(catalog.getId(), defaultAccessController, false));
                }
            }
        }
        closeEntry(catalogName, displaced);
        if (!stillCurrent) {
            // A DROP can complete while initAccessController() is constructing the plugin. The custom
            // publication path performs the same post-publication check; this also covers the fallback path.
            removeAccessController(catalogName, catalog.getId());
            return;
        }
        // If DROP won immediately after the synchronized publication, its onClose() removes this id. If DROP
        // already completed before publication, this final identity check removes the orphan ourselves.
        if (!isCurrentCatalog(catalog, catalogName)) {
            removeAccessController(catalogName, catalog.getId());
        }
    }

    public boolean checkIfAccessControllerExist(String ctl) {
        return ctlToCtlAccessController.containsKey(ctl);
    }

    public void createAccessController(ExternalCatalog catalog, String acFactoryClassName, Map<String, String> prop,
                                       boolean isDryRun) {
        // Rename reuses the catalog object. Keep publication and rollback tied to the original name.
        String catalogName = catalog.getName();
        String pluginIdentifier = getPluginIdentifierForAccessController(acFactoryClassName);
        AuthorizationPlugin accessController = create(pluginIdentifier, prop);
        if (isDryRun) {
            // CREATE CATALOG validates its authorization properties by building the source and letting it go
            // again, which is the only way to find out whether they are usable at all - the properties are the
            // source's to interpret - and, for a Ranger source, whether the service's policies can be had, since
            // it refuses to be built without them. It is not free: a Ranger source builds a real plugin, policy
            // refresher and download timer included. Letting it go does not necessarily stop it on the spot - a Ranger
            // source shares one plugin per service and keeps an unread one for a grace period, so that the
            // CREATE this validated for does not immediately rebuild what it just tore down - but a
            // validation nothing follows does stop polling once that period is up.
            closeAccessController(catalogName, accessController);
            return;
        }

        CatalogAccessControllerEntry displaced = null;
        boolean installed = false;
        synchronized (this) {
            if (isCurrentCatalog(catalog, catalogName)) {
                CatalogAccessControllerEntry current = ctlToCtlAccessController.get(catalogName);
                if (current == null || current.catalogId != catalog.getId()) {
                    displaced = ctlToCtlAccessController.put(catalogName,
                            new CatalogAccessControllerEntry(catalog.getId(), accessController, true));
                    installed = true;
                }
            }
        }
        closeEntry(catalogName, displaced);
        if (!installed) {
            closeAccessController(catalogName, accessController);
            return;
        }
        LOG.info("create access controller {} for catalog {}:{}",
                acFactoryClassName, catalogName, catalog.getId());
        if (!isCurrentCatalog(catalog, catalogName)) {
            removeAccessController(catalogName, catalog.getId());
        }
    }

    private boolean isCurrentCatalog(ExternalCatalog catalog, String catalogName) {
        CatalogIf currentCatalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogName);
        return currentCatalog == catalog && currentCatalog.getId() == catalog.getId();
    }

    /**
     * The authorization source a catalog's {@code access_controller.class} names, whichever way it names it:
     * by the name the source is published under, by the class name of the factory publishing it, or - for a
     * source that has since moved out of fe-core - by the class name that used to publish it.
     *
     * <p>Package-private so that the strings older releases accepted here can be pinned by a test; this is
     * the only place that decides what any of them mean.
     */
    String getPluginIdentifierForAccessController(String acClassName) {
        String pluginIdentifier = null;
        if (accessControllerClassNameMapping.containsKey(acClassName)) {
            pluginIdentifier = accessControllerClassNameMapping.get(acClassName);
        }
        if (isKnownAuthorizationSource(acClassName)) {
            pluginIdentifier = acClassName;
        }
        if (pluginIdentifier == null) {
            pluginIdentifier = SOURCES_THAT_LEFT_THE_KERNEL.get(acClassName);
            if (pluginIdentifier != null) {
                LOG.warn("Catalog property {} = {} names a class this FE no longer has; that source is now"
                                + " published as '{}'. It is still resolved, but set the property to '{}'.",
                        CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, acClassName, pluginIdentifier,
                        pluginIdentifier);
            }
        }
        if (null == pluginIdentifier || !isKnownAuthorizationSource(pluginIdentifier)) {
            throw new RuntimeException("Access Controller Plugin Factory not found for " + acClassName
                    + "." + pluginLocationHint() + pluginLoadRejectionHint());
        }
        return pluginIdentifier;
    }

    /**
     * Where an authorization plugin has to be for this FE to find it.
     *
     * <p>Spelled out because the commonest way to reach either "not found" is an upgrade rather than a typo:
     * sources that used to be part of the FE itself are installed like any other plugin now, so a deployment
     * whose lib directory was assembled by hand loses them with nothing else having changed.
     */
    private static String pluginLocationHint() {
        return " An authorization plugin is installed as a subdirectory of " + Config.authorization_plugins_dir
                + " holding the plugin jar and its lib/ directory, and the release package ships the sources"
                + " that used to be part of the FE there. An FE upgraded in place needs that directory"
                + " copied across too.";
    }

    public void removeAccessController(String ctl, long catalogId) {
        detachAccessController(ctl, catalogId).run();
    }

    /**
     * Atomically detach the controller owned by one catalog generation. The returned cleanup can be executed
     * after the caller releases CatalogMgr's global lock, so a slow plugin close never blocks unrelated DDL.
     */
    public Runnable detachAccessController(String ctl, long catalogId) {
        if (StringUtils.isBlank(ctl)) {
            return () -> { };
        }
        CatalogAccessControllerEntry entry = ctlToCtlAccessController.get(ctl);
        if (entry == null || entry.catalogId != catalogId || !ctlToCtlAccessController.remove(ctl, entry)) {
            return () -> { };
        }
        LOG.info("detach access controller for catalog {}:{}", ctl, catalogId);
        return () -> closeEntry(ctl, entry);
    }

    private void closeEntry(String ctl, CatalogAccessControllerEntry entry) {
        if (entry == null || !entry.owned) {
            return;
        }
        closeAccessController(ctl, entry.accessController);
    }

    private void closeAccessController(String ctl, AuthorizationPlugin accessController) {
        if (isSharedDefault(accessController)) {
            // The instance-wide source is shared with the internal catalog and outlives every catalog, so
            // detaching one must never close it. The guard lives here rather than in closeEntry() alone
            // because the dry run of a CREATE CATALOG closes what it built without going through an entry.
            //
            // A factory that counts holders is therefore handed more acquisitions than releases for this one
            // configuration, and that is the point: its entry has to stay held for as long as the FE runs, and
            // an unbalanced count is what keeps it there. Nothing else reads that count.
            return;
        }
        try {
            inClassLoaderOf(accessController, () -> {
                accessController.close();
                return null;
            });
        } catch (Throwable e) {
            // Access-controller plugins are external code. A faulty cleanup must not prevent the catalog
            // lifecycle from releasing its own resources.
            LOG.warn("Failed to close access controller for catalog {}", ctl, e);
        }
    }

    /**
     * Whether closing {@code candidate} would close the source governing instance scope.
     *
     * <p>Object identity is not enough: a source published by the deprecated factory is handed out wrapped,
     * and the wrapper is built fresh per binding, so two bindings of one legacy source share the controller
     * while their wrappers never compare equal. Closing the wrapper closes that shared controller.
     */
    private boolean isSharedDefault(AuthorizationPlugin candidate) {
        if (candidate == defaultAccessController) {
            return true;
        }
        return candidate instanceof LegacyAccessControllerPlugin
                && defaultAccessController instanceof LegacyAccessControllerPlugin
                && ((LegacyAccessControllerPlugin) candidate).getController()
                        == ((LegacyAccessControllerPlugin) defaultAccessController).getController();
    }

    public Auth getAuth() {
        return this.auth;
    }

    /**
     * Answers whether {@code subject} may act on {@code resource} as {@code requirement} demands.
     *
     * <p>This is the one place a check is routed. Which source is asked follows from the resource alone -
     * system-wide objects and catalog-level grants go to the source {@code access_controller_type}
     * installs, everything inside a catalog goes to the source that catalog is bound to - and whatever it
     * answers is the answer. Combining two sources, or granting anything before asking, would have to
     * happen here, and deliberately does not. A check of a session narrowed by SU that routes to a source other
     * than the built-in model is refused without asking it (see the class comment).
     *
     * <p>Columns are not decided here: see {@link #decideColumns}.
     */
    public boolean decide(UserIdentity subject, AuthorizedResource resource, AccessRequirement requirement) {
        return decide(subject, resource, requirement, ConnectionAccessContext.current());
    }

    /**
     * As {@link #decide(UserIdentity, AuthorizedResource, AccessRequirement)}, with the circumstances of the
     * check stated rather than read off the thread.
     *
     * <p>Worth stating wherever the caller holds them: a check can run before the connection it belongs to is
     * installed on the thread - the HTTP cookie path does exactly that - and a thread from a pool carries
     * whatever the request before it left there, so the fallback is not merely "no circumstances" but
     * possibly another client's.
     */
    public boolean decide(UserIdentity subject, AuthorizedResource resource, AccessRequirement requirement,
            AccessContext context) {
        return decide(subject, resource, requirement, context, null);
    }

    private boolean decide(UserIdentity subject, AuthorizedResource resource, AccessRequirement requirement,
            AccessContext context, UnaryOperator<String> tableNameKey) {
        if (resource.getKind() == ResourceKind.COLUMNS) {
            throw new IllegalArgumentException("column access is decided by decideColumns(), which"
                    + " reports which column was refused instead of a yes or no");
        }
        try {
            ask(subject, resource, requirement, context, tableNameKey);
            return true;
        } catch (AccessDeniedException e) {
            if (LOG.isDebugEnabled()) {
                // Which source refused is the first question a deployment with both an instance-wide source
                // and a catalog-bound one has to answer, and the boolean facades throw it away: each phrases
                // its own error message. Building this costs nothing while debug logging is off - the
                // exception carries no stack and composes its message lazily.
                LOG.debug("Access denied by source {}: subject={}, resource={}, requirement={}, reason={}",
                        e.getDeniedBy(), subject, resource, requirement, e.getMessage());
            }
            return false;
        }
    }

    /**
     * Checks access to named columns, reporting the column that was refused rather than a yes or no.
     *
     * <p>Kept apart from {@link #decide} because the answer has a different shape, not because the routing
     * differs: it is the same source the table itself would be asked about.
     */
    public void decideColumns(UserIdentity subject, AuthorizedResource.Columns columns,
            AccessRequirement requirement) throws AuthorizationException {
        decideColumns(subject, columns, requirement, ConnectionAccessContext.current());
    }

    /** As {@link #decideColumns}, with the circumstances of the check stated rather than read off the thread. */
    public void decideColumns(UserIdentity subject, AuthorizedResource.Columns columns,
            AccessRequirement requirement, AccessContext context) throws AuthorizationException {
        try {
            ask(subject, columns, requirement, context, null);
        } catch (AccessDeniedException e) {
            throw new AuthorizationException(e.getMessage());
        }
    }

    private void ask(UserIdentity subject, AuthorizedResource resource, AccessRequirement requirement,
            AccessContext context, UnaryOperator<String> tableNameKey) throws AccessDeniedException {
        AuthorizationPlugin controller = controllerOf(resource);
        if (refusesNarrowedSession(controller, subject)) {
            throw AccessDeniedException.withMessage(NARROWED_SESSION_REFUSAL, resource, null);
        }
        AccessContext identityContext = UserIdentityAccessContext.of(subject, context);
        AccessContext outer = enterCheck(identityContext);
        try {
            checkInClassLoaderOf(controller, () -> {
                AuthorizedSubject authorizedSubject = AccessTranslation.subjectOf(subject);
                if (tableNameKey != null && controller.getClass() == InternalAuthorizationPlugin.class) {
                    ((InternalAuthorizationPlugin) controller).checkPrivilege(
                            authorizedSubject, resource, requirement, identityContext, tableNameKey);
                } else {
                    controller.checkPrivilege(authorizedSubject, resource, requirement, identityContext);
                }
            });
        } finally {
            leaveCheck(outer);
        }
    }

    /**
     * The circumstances of the check this thread is serving, for the questions a source puts back to the engine
     * while it answers one.
     *
     * <p>Not a fallback for a context nobody stated - that is the very thing threading {@link AccessContext}
     * through every entry point exists to avoid - but the context of the check in flight, set from it and put
     * back when that check returns. A source asking "does whoever governs instance scope already grant this?"
     * is asking about the statement it was itself asked about, and the source that answers may be a plugin
     * deciding from the client address; reading the thread's connection there would answer about a different
     * one, or about none, on exactly the paths where the connection is not on the thread yet.
     */
    private static final ThreadLocal<AccessContext> CHECK_IN_FLIGHT = new ThreadLocal<>();

    /** Records {@code context} as the check in flight, returning whichever check this one is nested in. */
    private static AccessContext enterCheck(AccessContext context) {
        AccessContext outer = CHECK_IN_FLIGHT.get();
        CHECK_IN_FLIGHT.set(context);
        return outer;
    }

    /** Restores the enclosing check, leaving nothing behind on a pooled thread at the outermost one. */
    private static void leaveCheck(AccessContext outer) {
        if (outer == null) {
            CHECK_IN_FLIGHT.remove();
        } else {
            CHECK_IN_FLIGHT.set(outer);
        }
    }

    /**
     * The circumstances of the check being served on this thread, or the ones its connection gives when a
     * source is reached other than through a check - which is what the engine read before contexts were stated.
     */
    AccessContext contextOfCheckInFlight() {
        AccessContext context = CHECK_IN_FLIGHT.get();
        return context == null ? ConnectionAccessContext.current() : context;
    }

    /**
     * The authorization source that answers for {@code resource}. This is the whole of the routing: system
     * wide objects and catalog level grants belong to the source installed for the instance, everything
     * inside a catalog to the source that catalog is bound to.
     */
    private AuthorizationPlugin controllerOf(AuthorizedResource resource) {
        switch (resource.getKind()) {
            case GLOBAL:
            case RESOURCE:
            case WORKLOAD_GROUP:
            case STORAGE_VAULT:
            case CLOUD_GENERAL:
            case CLOUD_COMPUTE_GROUP:
            case CLOUD_STAGE:
            case CLOUD_STORAGE_VAULT:
                return systemScopeController();
            case CATALOG:
                // Catalog level grants are only ever stored by the system scope source, so it answers for
                // every catalog, including those bound to a source of their own.
                return systemScopeController();
            case DATABASE:
                return getAccessControllerOrDefault(((AuthorizedResource.Database) resource).getCatalog());
            case TABLE:
                return getAccessControllerOrDefault(((AuthorizedResource.Table) resource).getCatalog());
            case COLUMNS:
                return getAccessControllerOrDefault(((AuthorizedResource.Columns) resource).getCatalog());
            default:
                throw new IllegalStateException("no route for resource kind " + resource.getKind());
        }
    }

    /** The refusal of a check of a narrowed session at another source. One constant: a refusal stays cheap. */
    private static final String NARROWED_SESSION_REFUSAL = "Access denied: a session narrowed by SU is decided"
            + " only by the built-in authorization source, and this object is governed by another source";

    /**
     * The routing rule for a session narrowed by SU: whether a check of {@code subject} that {@link #controllerOf}
     * routes to {@code controller} is refused without asking it. It is when the session is narrowed and the
     * source is not the built-in model, which is the one that applies the narrowing. The source is tested
     * first, so a check routed to the built-in model reads nothing else.
     */
    private static boolean refusesNarrowedSession(AuthorizationPlugin controller, UserIdentity subject) {
        return !(controller instanceof InternalAuthorizationPlugin) && Auth.isSessionNarrowed(subject);
    }

    /**
     * The source answering for the row filters and column masks of {@code table}, with the refusal
     * {@link #refusesNarrowedSession} gives a privilege check: a narrowed session's question at another source
     * fails the statement rather than being answered "no policy".
     */
    private AuthorizationPlugin dataPolicyControllerOf(UserIdentity subject, AuthorizedResource.Table table) {
        AuthorizationPlugin controller = controllerOf(table);
        if (refusesNarrowedSession(controller, subject)) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(NARROWED_SESSION_REFUSAL);
        }
        return controller;
    }

    /**
     * The source governing everything that is not inside a catalog: global privileges, resources,
     * workload groups, cloud objects, storage vaults - and catalog level grants, which only it stores.
     */
    private AuthorizationPlugin systemScopeController() {
        return defaultAccessController;
    }

    /**
     * Whether {@code candidate} is itself the source governing instance scope.
     *
     * <p>Asked on behalf of a source that would otherwise defer to that authority, so that it does not ask
     * itself a question it is about to answer - the two would agree, at the price of evaluating the same
     * policies twice.
     */
    boolean isGlobalScopeAuthority(AuthorizationPlugin candidate) {
        return systemScopeController() == candidate;
    }

    /**
     * Whether the source governing instance scope - the one {@code access_controller_type} installs - is the
     * built-in privilege model. SU asks this before it switches a session: the role narrowing it installs is
     * applied by the built-in model.
     */
    public boolean isInstanceScopeBuiltIn() {
        return systemScopeController() instanceof InternalAuthorizationPlugin;
    }

    // ==== Global ====
    public boolean checkGlobalPriv(ConnectContext ctx, PrivPredicate wanted) {
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.global(),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkGlobalPriv(UserIdentity currentUser, PrivPredicate wanted) {
        return decide(currentUser, AuthorizedResource.global(), AccessTranslation.requirementOf(wanted));
    }

    // ==== Catalog ====
    public boolean checkCtlPriv(ConnectContext ctx, String ctl, PrivPredicate wanted) {
        return checkCtlPriv(ctx.getCurrentUserIdentity(), ctl, wanted, ConnectionAccessContext.of(ctx));
    }

    private boolean canSkipCatalogPrivCheck(PrivPredicate wanted) {
        return wanted == PrivPredicate.SHOW || wanted == PrivPredicate.SELECT;
    }

    private boolean shouldSkipCatalogPrivCheck(PrivPredicate wanted) {
        return Config.skip_catalog_priv_check && canSkipCatalogPrivCheck(wanted);
    }

    public boolean checkCtlPriv(UserIdentity currentUser, String ctl, PrivPredicate wanted) {
        return checkCtlPriv(currentUser, ctl, wanted, ConnectionAccessContext.current());
    }

    private boolean checkCtlPriv(UserIdentity currentUser, String ctl, PrivPredicate wanted,
            AccessContext context) {
        if (shouldSkipCatalogPrivCheck(wanted)) {
            CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(ctl);
            if (catalog == null) {
                return false;
            }
            // An external catalog bound to a controller of its own keeps no catalog level grants anywhere,
            // so with the check switched off there is nobody left to ask. Every other catalog still goes
            // through the normal route below - the built-in model included, which a catalog may now name as
            // its own source: naming it binds the catalog to a source that does keep catalog level grants, so
            // there is somebody to ask and skipping the question would answer yes for every account.
            String className = catalog.isInternalCatalog() ? ""
                    : (String) catalog.getProperties().getOrDefault(CatalogMgr.ACCESS_CONTROLLER_CLASS_PROP, "");
            if (!Strings.isNullOrEmpty(className)
                    && !InternalAuthorizationPlugin.NAME.equalsIgnoreCase(className.trim())) {
                return true;
            }
        }
        return decide(currentUser, AuthorizedResource.catalog(ctl), AccessTranslation.requirementOf(wanted),
                context);
    }

    // ==== Database ====
    public boolean checkDbPriv(ConnectContext ctx, String ctl, String db, PrivPredicate wanted) {
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.database(ctl, db),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkDbPriv(UserIdentity currentUser, String ctl, String db, PrivPredicate wanted) {
        return decide(currentUser, AuthorizedResource.database(ctl, db), AccessTranslation.requirementOf(wanted));
    }

    // ==== Table ====
    public boolean checkTblPriv(ConnectContext ctx, TableNameInfo tableName, PrivPredicate wanted) {
        Preconditions.checkState(tableName.isFullyQualified());
        return checkTblPriv(ctx, tableName.getCtl(), tableName.getDb(), tableName.getTbl(), wanted);
    }

    public boolean checkTblPriv(ConnectContext ctx, String qualifiedCtl,
                                String qualifiedDb, String tbl, PrivPredicate wanted) {
        if (ctx.isSkipAuth()) {
            // One of the exemptions listed on this class: the engine is running this statement on behalf of
            // one the caller was already authorized for.
            return true;
        }
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.table(qualifiedCtl, qualifiedDb, tbl),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkTblPriv(UserIdentity currentUser, String ctl, String db, String tbl, PrivPredicate wanted) {
        return decide(currentUser, AuthorizedResource.table(ctl, db, tbl), AccessTranslation.requirementOf(wanted));
    }

    /** Table authorization for ordinary REPLACE TABLE in the internal catalog. */
    public boolean checkReplaceTableAlterPriv(ConnectContext ctx, String db, String table) {
        if (ctx.isSkipAuth()) {
            return true;
        }
        // Match Database.getTableNullable's lookup key without consulting the directory under Auth's lock.
        Locale locale = Locale.getDefault();
        UnaryOperator<String> tableNameKey = GlobalVariable.isStoredTableNamesLowerCase()
                || GlobalVariable.isTableNamesCaseInsensitive() ? name -> name.toLowerCase(locale)
                : UnaryOperator.identity();
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.table(InternalCatalog.INTERNAL_CATALOG_NAME,
                db, table), AccessTranslation.requirementOf(PrivPredicate.ALTER), ConnectionAccessContext.of(ctx),
                tableNameKey);
    }

    // ==== Column ====
    // If param has ctx, we can skip auth by isSkipAuth field in ctx
    public void checkColumnsPriv(ConnectContext ctx, String ctl, String qualifiedDb, String tbl, Set<String> cols,
                                 PrivPredicate wanted) throws UserException {
        if (ctx.isSkipAuth()) {
            return;
        }
        checkColumnsPriv(ctx.getCurrentUserIdentity(), ctl, qualifiedDb, tbl, cols, wanted,
                ConnectionAccessContext.of(ctx));
    }

    public void checkColumnsPriv(UserIdentity currentUser, String
            ctl, String qualifiedDb, String tbl, Set<String> cols,
                                 PrivPredicate wanted) throws UserException {
        checkColumnsPriv(currentUser, ctl, qualifiedDb, tbl, cols, wanted, ConnectionAccessContext.current());
    }

    private void checkColumnsPriv(UserIdentity currentUser, String ctl, String qualifiedDb, String tbl,
            Set<String> cols, PrivPredicate wanted, AccessContext context) throws UserException {
        if (cols == null || cols.isEmpty()) {
            // Every source decides these by walking the columns, so a question naming none is one they all
            // answer yes to by construction. Refused here as a malformed request instead: the one caller whose
            // column list is not the planner's own is the checkAuth thrift handler, and it takes what it is
            // given off the wire.
            throw new AuthorizationException("a column privilege check must name at least one column, but the"
                    + " check on " + ctl + "." + qualifiedDb + "." + tbl + " named none");
        }
        long start = System.currentTimeMillis();
        decideColumns(currentUser, AuthorizedResource.columns(ctl, qualifiedDb, tbl, cols),
                AccessTranslation.requirementOf(wanted), context);
        if (LOG.isDebugEnabled()) {
            LOG.debug("checkColumnsPriv use {} mills, user: {}, ctl: {}, db: {}, table: {}, cols: {}",
                    System.currentTimeMillis() - start, currentUser, ctl, qualifiedDb, tbl, cols);
        }
    }

    // ==== Resource ====
    public boolean checkResourcePriv(ConnectContext ctx, String resourceName, PrivPredicate wanted) {
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.resource(resourceName),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkResourcePriv(UserIdentity currentUser, String resourceName, PrivPredicate wanted) {
        return decide(currentUser, AuthorizedResource.resource(resourceName),
                AccessTranslation.requirementOf(wanted));
    }

    // ==== Cloud ====
    public boolean checkCloudPriv(ConnectContext ctx, String cloudName, PrivPredicate wanted, ResourceTypeEnum type) {
        return decide(ctx.getCurrentUserIdentity(),
                AuthorizedResource.cloud(AccessTranslation.cloudKindOf(type), cloudName),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkCloudPriv(UserIdentity currentUser, String cloudName,
                                  PrivPredicate wanted, ResourceTypeEnum type) {
        return decide(currentUser, AuthorizedResource.cloud(AccessTranslation.cloudKindOf(type), cloudName),
                AccessTranslation.requirementOf(wanted));
    }

    public boolean checkStorageVaultPriv(ConnectContext ctx, String storageVaultName, PrivPredicate wanted) {
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.storageVault(storageVaultName),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkStorageVaultPriv(UserIdentity currentUser, String storageVaultName, PrivPredicate wanted) {
        return decide(currentUser, AuthorizedResource.storageVault(storageVaultName),
                AccessTranslation.requirementOf(wanted));
    }

    public boolean checkWorkloadGroupPriv(ConnectContext ctx, String workloadGroupName, PrivPredicate wanted) {
        return decide(ctx.getCurrentUserIdentity(), AuthorizedResource.workloadGroup(workloadGroupName),
                AccessTranslation.requirementOf(wanted), ConnectionAccessContext.of(ctx));
    }

    public boolean checkWorkloadGroupPriv(UserIdentity currentUser, String workloadGroupName, PrivPredicate wanted) {
        return decide(currentUser, AuthorizedResource.workloadGroup(workloadGroupName),
                AccessTranslation.requirementOf(wanted));
    }

    // ==== Other ====
    public boolean checkPrivByAuthInfo(ConnectContext ctx, AuthorizationInfo authInfo, PrivPredicate wanted) {
        if (authInfo == null) {
            return false;
        }
        if (authInfo.getDbName() == null) {
            return false;
        }
        if (authInfo.getTableNameList() == null || authInfo.getTableNameList().isEmpty()) {
            return checkDbPriv(ctx, InternalCatalog.INTERNAL_CATALOG_NAME, authInfo.getDbName(), wanted);
        }
        for (String tblName : authInfo.getTableNameList()) {
            if (!checkTblPriv(ConnectContext.get(), InternalCatalog.INTERNAL_CATALOG_NAME, authInfo.getDbName(),
                    tblName, wanted)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The masks in force on {@code cols} of one table, asked for in one call.
     *
     * <p>One call rather than one per column because that is what the contract offers and why it offers it:
     * a source answering over the network would otherwise be reached once per column of every table in the
     * statement. Keyed by the lower-cased column name, which is how the sources that store policies per
     * column have them written and therefore how they are asked.
     */
    public Map<String, DataMaskSpec> evalDataMaskPolicies(UserIdentity currentUser, String ctl, String db,
            String tbl, Set<String> cols) {
        Objects.requireNonNull(currentUser, "require currentUser object");
        Objects.requireNonNull(ctl, "require ctl object");
        Objects.requireNonNull(db, "require db object");
        Objects.requireNonNull(tbl, "require tbl object");
        Objects.requireNonNull(cols, "require cols object");
        if (cols.isEmpty()) {
            return Collections.emptyMap();
        }
        Set<String> columns = new LinkedHashSet<>();
        for (String col : cols) {
            // Locale.ROOT, like SqlCacheContext keys its own record of these: with a Turkish locale on the FE
            // the default rules fold "ID" to "ıd", which is a column no source has a policy for and not the
            // one the cache would re-check - a mask that quietly stops applying.
            columns.add(col.toLowerCase(Locale.ROOT));
        }
        AuthorizedResource.Table table = AuthorizedResource.table(ctl, db, tbl);
        AuthorizationPlugin controller = dataPolicyControllerOf(currentUser, table);
        AccessContext context = UserIdentityAccessContext.of(currentUser, ConnectionAccessContext.current());
        AccessContext outer = enterCheck(context);
        try {
            return answered(controller, "the data masks of " + table,
                    inClassLoaderOf(controller, () -> controller.getDataMasks(
                            AccessTranslation.subjectOf(currentUser), table, columns, context)));
        } finally {
            leaveCheck(outer);
        }
    }

    public List<RowFilterSpec> evalRowFilterPolicies(UserIdentity currentUser, String
            ctl, String db, String tbl) {
        Objects.requireNonNull(currentUser, "require currentUser object");
        Objects.requireNonNull(ctl, "require ctl object");
        Objects.requireNonNull(db, "require db object");
        Objects.requireNonNull(tbl, "require tbl object");
        AuthorizedResource.Table table = AuthorizedResource.table(ctl, db, tbl);
        AuthorizationPlugin controller = dataPolicyControllerOf(currentUser, table);
        AccessContext context = UserIdentityAccessContext.of(currentUser, ConnectionAccessContext.current());
        AccessContext outer = enterCheck(context);
        try {
            return answered(controller, "the row filters of " + table,
                    inClassLoaderOf(controller, () -> controller.getRowFilters(
                            AccessTranslation.subjectOf(currentUser), table, context)));
        } finally {
            leaveCheck(outer);
        }
    }

    public DataPolicyContext captureDataPolicyContext(UserIdentity user, String ctl, String db,
            String tbl, Set<String> cols, StatementContext statement) {
        Set<String> columns = new LinkedHashSet<>();
        for (String column : cols) {
            columns.add(column.toLowerCase(Locale.ROOT));
        }
        AuthorizedResource.Table table = AuthorizedResource.table(ctl, db, tbl);
        return new DataPolicyContext(dataPolicyControllerOf(user, table), AccessTranslation.subjectOf(user), table,
                columns, UserIdentityAccessContext.of(user,
                        ConnectionAccessContext.of(statement.getConnectContext())));
    }

    public Map<String, DataMaskSpec> evalDataMaskPolicies(DataPolicyContext policy, StatementContext statement) {
        return statement.getOrEvaluateDataMasks(policy, () -> evalDataMaskPolicies(policy));
    }

    public Map<String, DataMaskSpec> evalDataMaskPolicies(DataPolicyContext policy) {
        AccessContext outer = enterCheck(policy.context);
        try {
            return ImmutableMap.copyOf(answered(policy.controller, "the data masks of " + policy.table,
                    inClassLoaderOf(policy.controller, () -> policy.controller.getDataMasks(
                            policy.subject, policy.table, policy.columns, policy.context))));
        } finally {
            leaveCheck(outer);
        }
    }

    public List<RowFilterSpec> evalRowFilterPolicies(DataPolicyContext policy) {
        AccessContext outer = enterCheck(policy.context);
        try {
            return List.copyOf(answered(policy.controller, "the row filters of " + policy.table,
                    inClassLoaderOf(policy.controller, () -> policy.controller.getRowFilters(
                            policy.subject, policy.table, policy.context))));
        } finally {
            leaveCheck(outer);
        }
    }

    public static final class DataPolicyContext {
        private final AuthorizationPlugin controller;
        private final AuthorizedSubject subject;
        private final AuthorizedResource.Table table;
        private final Set<String> columns;
        private final AccessContext context;
        private final Set<String> authenticatedRoles;

        private DataPolicyContext(AuthorizationPlugin controller, AuthorizedSubject subject,
                AuthorizedResource.Table table, Set<String> columns, AccessContext context) {
            this.controller = controller;
            this.subject = subject;
            this.table = table;
            this.columns = Set.copyOf(columns);
            UserIdentity identity = AccessTranslation.userIdentityOf(subject, context);
            this.authenticatedRoles = identity.getAuthenticatedRoles();
            Optional<String> clientIp = context.getClientIp();
            Optional<String> queryId = context.getQueryId();
            this.context = UserIdentityAccessContext.of(identity, new AccessContext() {
                @Override
                public Optional<String> getClientIp() {
                    return clientIp;
                }

                @Override
                public Optional<String> getQueryId() {
                    return queryId;
                }
            });
        }

        public boolean samePolicyScope(DataPolicyContext other) {
            return controller == other.controller && subject.equals(other.subject)
                    && table.equals(other.table) && columns.equals(other.columns)
                    && authenticatedRoles.equals(other.authenticatedRoles)
                    && context.getClientIp().equals(other.context.getClientIp());
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof DataPolicyContext && samePolicyScope((DataPolicyContext) other)
                    && context.getQueryId().equals(((DataPolicyContext) other).context.getQueryId());
        }

        @Override
        public int hashCode() {
            return Objects.hash(System.identityHashCode(controller), subject, table, columns, authenticatedRoles,
                    context.getClientIp(), context.getQueryId());
        }
    }

    /**
     * What a source handed back, or a refusal when it handed back nothing at all.
     *
     * <p>The contract for both data policy questions is that "nothing to impose" is the empty answer, and
     * null is a source that did not answer. Read as the empty answer it is a table planned with no row filter
     * and no column mask, which for a row filter is the one mistake it must not make: the query returns rows
     * the policy exists to withhold and nothing anywhere says so. Refused here rather than in either
     * consumer, because both answers cross this boundary and only one of the two consumers would notice -
     * the mask path dereferences the map and the row filter path reads null as an empty list.
     *
     * <p>Returning null where a collection is required is an ordinary Java slip, which is why the adapter for
     * the deprecated interface hardens the same edge; no source in this repository does it.
     */
    private static <T> T answered(AuthorizationPlugin controller, String question, T answer) {
        if (answer == null) {
            throw new IllegalStateException("authorization source " + controller.name() + " answered null for "
                    + question + "; the contract requires an empty answer for \"nothing to impose\"");
        }
        return answer;
    }
}
