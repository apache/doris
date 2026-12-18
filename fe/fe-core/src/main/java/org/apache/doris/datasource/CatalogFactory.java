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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Resource;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.security.JdbcCatalogUrlSecurity;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.DefaultConnectorContext;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.datasource.doris.RemoteDorisExternalCatalog;
import org.apache.doris.datasource.log.CatalogLog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.test.TestExternalCatalog;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * A factory to create catalog instance of log or covert catalog into log.
 */
public class CatalogFactory {
    private static final Logger LOG = LogManager.getLogger(CatalogFactory.class);

    // The catalog types the engine implements itself, i.e. the ones served by the switch in createCatalog below
    // rather than by a connector plugin. These names are RESERVED: ConnectorPluginManager refuses a provider
    // that claims one of them, so a plugin can never shadow an engine built-in and the order in which the two
    // are consulted cannot change behaviour.
    // Keep in sync with that switch. A name listed here with no case there would be reported as "no connector
    // plugin claimed", which CatalogFactoryPluginRoutingTest catches.
    // Package-visible so CatalogFactoryPluginRoutingTest can assert each name is really served by that switch.
    static final Set<String> BUILTIN_CATALOG_TYPES = ImmutableSet.of("lakesoul", "doris", "test");

    /** Returns true if the engine implements this catalog type itself, i.e. no connector plugin may claim it. */
    public static boolean isBuiltinCatalogType(String catalogType) {
        return catalogType != null && BUILTIN_CATALOG_TYPES.contains(catalogType.toLowerCase());
    }

    /**
     * create the catalog instance from catalog log.
     */
    public static CatalogIf createFromLog(CatalogLog log) throws DdlException {
        return createCatalog(log.getCatalogId(), log.getCatalogName(), log.getResource(),
                log.getComment(), log.getProps(), true);
    }

    /**
     * create the catalog instance from CreateCatalogCommand.
     */
    public static CatalogIf createFromCommand(long catalogId, CreateCatalogCommand cmd)
            throws DdlException {
        return createCatalog(catalogId, cmd.getCatalogName(), cmd.getResource(),
                cmd.getComment(), cmd.getProperties(), false);
    }

    static Map<String, String> prepareCatalogProperties(String catalogType, Map<String, String> effectiveProperties,
            Map<String, String> submittedProperties) throws DdlException {
        ConnectorSecuritySurface surface = ConnectorFactory
                .findStandaloneCatalogProvider(catalogType, effectiveProperties)
                .map(ConnectorProvider::securitySurface)
                .orElse(ConnectorSecuritySurface.EMPTY);
        String key = surface.mysqlJdbcUrlKeys().stream().filter(effectiveProperties::containsKey)
                .findFirst().orElse(null);
        String url = key != null && submittedProperties.containsKey(key) ? effectiveProperties.get(key) : null;
        if (url == null) {
            return submittedProperties;
        }
        try {
            String preparedUrl = JdbcCatalogUrlSecurity.prepareMySqlJdbcUrl(url);
            if (url.equals(preparedUrl)) {
                return submittedProperties;
            }
            Map<String, String> preparedProps = new HashMap<>(submittedProperties);
            preparedProps.put(key, preparedUrl);
            return preparedProps;
        } catch (IllegalArgumentException e) {
            throw new DdlException(e.getMessage());
        }
    }

    private static CatalogIf createCatalog(long catalogId, String name, String resource, String comment,
            Map<String, String> props, boolean isReplay) throws DdlException {
        // get catalog type from resource or properties
        String catalogType;
        if (!Strings.isNullOrEmpty(resource)) {
            Resource catalogResource = Env.getCurrentEnv().getResourceMgr().getResource(resource);
            if (catalogResource == null) {
                // This is temp bug fix to continue replaying edit log even if resource doesn't exist.
                // In new version, create catalog with resource is not allowed by default.
                LOG.warn("Resource doesn't exist: {} when create catalog {}", resource, name);
                catalogType = "hms";
            } else {
                catalogType = catalogResource.getType().name().toLowerCase();
            }
        } else {
            String type = props.get(CatalogMgr.CATALOG_TYPE_PROP);
            if (Strings.isNullOrEmpty(type)) {
                throw new DdlException("Missing property 'type' in properties");
            }
            catalogType = type.toLowerCase();
        }

        // Ensure the resolved catalog type is always persisted in props.
        // For resource-backed catalogs, the type is derived from the Resource object
        // and may not be present in the original props. Without this, GSON deserialization
        // after FE restart would lose the type and initLocalObjectsImpl() would fail.
        props.putIfAbsent(CatalogMgr.CATALOG_TYPE_PROP, catalogType);

        if (!isReplay) {
            props = prepareCatalogProperties(catalogType, props, props);
        }

        // Ask the connector plugins first. Any registered provider that claims this type and can stand on its
        // own as a catalog wins; the engine keeps no list of accepted types, so installing a plugin is all it
        // takes to make its type usable here. Returns null when nothing claims it — including for a
        // sibling-only connector, whose type must never become a catalog (see ConnectorProvider
        // .isStandaloneCatalogType).
        Connector spiConnector;
        DefaultConnectorContext creationContext =
                DefaultConnectorContext.forCatalogCreationValidation(name, catalogId, props);
        try {
            spiConnector = creationContext.createCatalogConnector(catalogType, props);
        } catch (RuntimeException | Error e) {
            if (!isReplay) {
                // Creating a catalog interactively must still fail loud: the user is waiting for the error.
                throw e;
            }
            // On replay we must not propagate. The edit-log replay fallback turns any exception from a
            // replayed operation into System.exit(-1), so a connector constructor that rejects a property an
            // older FE stored without validating — or a half-installed plugin throwing NoClassDefFoundError —
            // would keep the whole FE from starting instead of making one catalog unusable. Fall through to
            // the degraded registration below; the failure resurfaces at first access as a query error.
            // (The image path never had this problem: it builds the connector lazily.)
            LOG.warn("Connector for catalog type '{}' failed to build while replaying catalog '{}'. "
                    + "Registering it in degraded mode; accessing it will fail until the cause is fixed.",
                    catalogType, name, e);
            spiConnector = null;
        }
        ExternalCatalog catalog;
        if (spiConnector != null) {
            LOG.info("Created plugin-driven catalog '{}' via SPI connector for type '{}'",
                    name, catalogType);
            catalog = new PluginDrivenExternalCatalog(
                    catalogId, name, resource, props, comment, spiConnector, creationContext);
        } else {
            // No plugin claimed it: try the catalog types the engine implements itself. Keep the set of names
            // in BUILTIN_CATALOG_TYPES above in sync with the cases here.
            switch (catalogType) {
                case "lakesoul":
                    throw new DdlException("Lakesoul catalog is no longer supported");
                case "doris":
                    catalog = new RemoteDorisExternalCatalog(
                            catalogId, name, resource, props, comment);
                    break;
                case "test":
                    if (!FeConstants.runningUnitTest) {
                        throw new DdlException("test catalog is only for FE unit test");
                    }
                    catalog = new TestExternalCatalog(
                            catalogId, name, resource, props, comment);
                    break;
                default:
                    // Neither a connector plugin nor the engine knows this type.
                    if (isReplay) {
                        // During replay we must not throw: the edit-log replay fallback turns an exception here
                        // into System.exit(-1), so a missing plugin would keep the whole FE from starting
                        // instead of just making one catalog unusable. Register a degraded catalog; it throws
                        // at first access with a clear message from initLocalObjectsImpl().
                        LOG.warn("No connector plugin claimed catalog type '{}'. Catalog '{}' will be "
                                + "registered in degraded mode until the plugin is available.",
                                catalogType, name);
                        catalog = new PluginDrivenExternalCatalog(
                                catalogId, name, resource, props, comment, null);
                    } else {
                        throw new DdlException("No connector plugin claimed catalog type '" + catalogType
                                + "'. Installed connector types: " + ConnectorFactory.getStandaloneCatalogTypes()
                                + ". Ensure the connector plugin is installed in the plugin directory "
                                + "configured by connector_plugin_root.");
                    }
                    break;
            }
        }

        return finishCatalogCreation(catalog, isReplay);
    }

    static ExternalCatalog finishCatalogCreation(ExternalCatalog catalog, boolean isReplay) throws DdlException {
        // Set some default properties if missing when creating catalog.
        // Both replaying the creating logic will call this method.
        if (isReplay) {
            catalog.setDefaultPropsIfMissing(true);
            return catalog;
        }

        boolean creationFinished = false;
        try {
            catalog.setDefaultPropsIfMissing(false);
            catalog.checkWhenCreating();
            // This will check if the customized access controller can be created successfully.
            // If failed, it will throw exception and the catalog will not be created. A Ranger source refuses
            // to be built without its service's policies, so a Ranger admin that cannot be reached and has
            // left no policy cache fails the CREATE here, with the cause, rather than leaving a catalog
            // behind that refuses every statement.
            try {
                catalog.initAccessController(true);
            } catch (Throwable e) {
                LOG.warn("Failed to init access controller", e);
                throw new DdlException("Failed to init access controller: " + e.getMessage());
            }
            creationFinished = true;
            return catalog;
        } finally {
            if (!creationFinished) {
                catalog.onCreateFailure();
            }
        }
    }
}
