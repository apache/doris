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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.metastore.spi.AbstractDlfMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.filesystem.properties.OssEndpointProperties;
import org.apache.doris.foundation.property.ConnectorPropertiesUtils;
import org.apache.doris.foundation.security.JdbcProxyPropertySecurity;
import org.apache.doris.foundation.security.JdbcTlsStoreUrlSecurity;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * SPI entry point for the Iceberg connector plugin.
 *
 * <p>Registered via {@code META-INF/services/org.apache.doris.connector.spi.ConnectorProvider}.
 * The type is {@code "iceberg"} to match the existing catalog type in CatalogFactory.
 * Internally dispatches to all Iceberg catalog backends (REST, HMS, Glue, DLF,
 * JDBC, Hadoop, S3Tables) via the Iceberg SDK's {@code CatalogUtil}.</p>
 */
public class IcebergConnectorProvider implements ConnectorProvider {

    @Override
    public String getType() {
        return "iceberg";
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new IcebergConnector(properties, context);
    }

    /**
     * {@code CREATE TABLE ... ENGINE=iceberg} keeps working; omitting the clause is equivalent. The engine
     * keyword is legacy syntax the connector owns, not the catalog type and not the displayed engine name.
     */
    @Override
    public Set<String> acceptedCreateTableEngineNames() {
        return Collections.singleton("iceberg");
    }

    /**
     * Validates catalog properties at CREATE CATALOG time. Everything this used to spell out lives on
     * {@link IcebergCatalogProperties} now: the meta-cache knobs and the per-flavor backend rules alike are
     * CREATE-time-only, so they belong next to the binding rather than beside it, and keeping them out of
     * {@code of(Map)} is what lets a catalog created before a rule existed still come back after an FE
     * restart. Throws {@link IllegalArgumentException}, which {@code PluginDrivenExternalCatalog
     * .checkProperties} wraps into a DdlException.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        IcebergCatalogProperties.of(properties).checkCreateTimeOnlyRules();
    }

    @Override
    public void validatePropertiesForUpdate(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) {
        Map<String, String> candidate = currentProperties == null
                ? new HashMap<>() : new HashMap<>(currentProperties);
        candidate.putAll(updatedProperties);
        IcebergCatalogProperties.of(candidate).checkCreateTimeOnlyRules(updatedProperties);
    }

    @Override
    public void validateCreateTable(Map<String, String> properties) {
        if (IcebergCatalogProperties.TYPE_DLF.equals(IcebergCatalogProperties.of(properties).getFlavor())) {
            throw new DorisConnectorException("CREATE TABLE is not supported for Iceberg DLF catalogs");
        }
    }

    @Override
    public ConnectorSecuritySurface securitySurface() {
        // iceberg.jdbc.driver_url is a jar the connector loads, but only live on a jdbc-flavored catalog
        // (iceberg.catalog.type = jdbc); on a REST/HMS/... catalog it is dead config the gate must not touch.
        // Keep secret masking and JDBC restrictions when REST decryption adds a KMS endpoint check.
        return ConnectorSecuritySurface.ofJdbcDriverUrls("iceberg.catalog.type", "iceberg.jdbc.driver_url")
                .withSensitiveKeys(MetaStoreProviders.sensitivePropertyKeys())
                .withSensitiveKeys(JdbcTlsStoreUrlSecurity.sensitivePropertyKeys("jdbc."))
                // Protect inline SDK credentials even when the additional name-pattern rule is disabled.
                .withSensitiveKeys(List.of("gcp.auth.credentials-json", "gcs.oauth2.token",
                        "gcs.encryption-key", "gcs.decryption-key"))
                .withSensitiveKeyPrefix("client.credentials-provider.",
                        "credential", "password", "secret", "token", "key", "authorization", "header")
                .withSsrfEndpoints("kms.endpoint", "iceberg.rest.uri", "uri",
                        "hive.metastore.uris", "metastore.thrift.uris", "s3tables.endpoint", "iceberg.jdbc.uri",
                        "dynamodb.endpoint",
                        "http-client.proxy-endpoint", "signer.uri")
                // Native GCS overrides its storage service host independently of the catalog's REST URI.
                .withSsrfEndpoints("gcs.service.host")
                .withCommaSeparatedSsrfEndpoints("hive.metastore.uris", "metastore.thrift.uris")
                .withSsrfEndpoints("glue.endpoint", "aws.endpoint", "aws.glue.endpoint")
                // DLF accepts bare hosts and uses HTTPS, including on its standalone HMS proxy path.
                .withSsrfEndpoints(443, "dlf.endpoint", "dlf.catalog.endpoint");
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        // Retired aliases and inactive proxy clients must not contribute unused metadata destinations.
        ConnectorSecuritySurface surface = securitySurface()
                .withSsrfEndpointValues("dlf.endpoint").withSsrfEndpointValues("dlf.catalog.endpoint");
        String flavor = boundString(properties, IcebergCatalogProperties.ICEBERG_CATALOG_TYPE);
        if (flavor == null || flavor.isEmpty()) {
            flavor = IcebergCatalogProperties.TYPE_HMS;
        }
        if (!IcebergCatalogProperties.TYPE_REST.equalsIgnoreCase(flavor)) {
            // HMS siblings inherit raw options; a saved REST URI becomes a route only after selecting REST.
            surface = surface.withSsrfEndpointValues("iceberg.rest.uri");
        }
        if (!IcebergCatalogProperties.TYPE_GLUE.equalsIgnoreCase(flavor)) {
            // These aliases can independently bind storage; Hadoop/HMS do not also construct a Glue client.
            surface = surface.withSsrfEndpointValues("glue.endpoint").withSsrfEndpointValues("aws.endpoint")
                    .withSsrfEndpointValues("aws.glue.endpoint");
        }
        boolean typedOauthEndpoint = IcebergCatalogProperties.TYPE_REST.equalsIgnoreCase(flavor)
                && IcebergCatalogFactory.usesTypedRestOauthEndpoint(
                        boundString(properties, "iceberg.rest.security.type"),
                        boundString(properties, "iceberg.rest.oauth2.credential"),
                        boundString(properties, "iceberg.rest.oauth2.server-uri"));
        Map<String, String> endpointProperties = new HashMap<>(properties);
        for (String key : new String[] {"signer.endpoint", "rest.remote-signing.endpoint",
                "client.refresh-credentials-endpoint", "iceberg.rest.oauth2.server-uri", "oauth2-server-uri",
                "client.credentials-provider.oauth2-server-uri", "gcs.oauth2.refresh-credentials-endpoint"}) {
            String value = properties.get(key);
            if (value != null && key.equals("iceberg.rest.oauth2.server-uri")) {
                if (!typedOauthEndpoint) {
                    // Token-only and non-REST clients never receive this typed option from the factory.
                    endpointProperties.remove(key);
                    continue;
                }
                // The canonical holder trims Strings before emitting the SDK OAuth option; raw aliases do not.
                value = value.trim();
            }
            // Iceberg appends signer, credential-refresh and OAuth paths (including GCS refresh) to a checked base.
            // Only these lowercase absolute forms replace that base with an independent destination.
            if (value != null && (value.startsWith("http://") || value.startsWith("https://"))) {
                surface = surface.withSsrfEndpoints(key);
            } else {
                endpointProperties.remove(key);
            }
        }
        if (typedOauthEndpoint) {
            // The typed OAuth option replaces the raw SDK route even when it is a relative path.
            surface = surface.withSsrfEndpointValues("oauth2-server-uri");
            endpointProperties.remove("oauth2-server-uri");
        }
        if (properties.containsKey("rest.client.proxy.port")) {
            // The REST client activates this separate host only when a port is supplied, including on ALTER.
            surface = surface.withSsrfEndpoints("rest.client.proxy.hostname");
            int port = explicitProxyPort(properties.get("rest.client.proxy.port"));
            if (port > 0) {
                surface = surface.withSsrfEndpoints(port, "rest.client.proxy.hostname");
            }
        }
        surface = withProviderProxyEndpoints(surface, properties);
        // Google credentials are opaque secrets, but their structured token endpoints select independent peers.
        for (String key : new String[] {"gcp.auth.credentials-json",
                "client.credentials-provider.gcp.auth.credentials-json"}) {
            if (properties.containsKey(key)) {
                // Saved Google JSON is dormant with stock HadoopFileIO until a consumer is selected.
                List<String> values = IcebergCatalogFactory.usesStockHadoopFileIO(properties)
                        ? List.of() : IcebergGoogleCredentialValidator.ssrfTokenEndpoints(properties.get(key));
                surface = surface.withSsrfEndpointValues(key, values.toArray(new String[0]));
            }
        }
        String restUri = boundString(properties, "iceberg.rest.uri");
        if (IcebergCatalogProperties.TYPE_REST.equalsIgnoreCase(flavor)
                && restUri != null && !restUri.isEmpty()) {
            // REST binds its dedicated URI before the generic fallback; storage retains its independent raw URI.
            surface = surface.withSsrfEndpointValues("uri");
        }
        boolean hms = "hms".equalsIgnoreCase(flavor) || ("dlf".equalsIgnoreCase(flavor)
                && AbstractDlfMetaStoreProperties.usesHmsClient(properties));
        if (!hms) {
            // Dedicated HMS settings are dormant without an HMS client; storage has a separate interpretation.
            surface = surface.withSsrfEndpointValues("hive.metastore.uris")
                    .withSsrfEndpointValues("metastore.thrift.uris");
        }
        if (hms) {
            surface = surface.withCommaSeparatedSsrfEndpoints("uri");
        }
        String metastore = boundString(properties, "hive.metastore.uris");
        boolean dlf = "dlf".equalsIgnoreCase(flavor);
        if ("hadoop".equalsIgnoreCase(flavor) || (dlf && !AbstractDlfMetaStoreProperties.usesHmsClient(properties))
                || (("hms".equalsIgnoreCase(flavor) || dlf)
                && metastore != null && !metastore.isEmpty())) {
            // Hadoop and DLF-only have no HMS URI; an active HMS client prefers its dedicated alias.
            surface = surface.withSsrfEndpointValues("uri");
        }
        // Dormant driver settings become routes only when the typed JDBC metastore is activated.
        if (IcebergCatalogProperties.TYPE_JDBC.equalsIgnoreCase(flavor)) {
            // JdbcCatalog forwards these as driver Properties, independently of options inside the JDBC URL.
            // Keep Connector/J's exact option names unless a URI alias or selected driver also admits MariaDB.
            String jdbcUriKey = JdbcProxyPropertySecurity.metastoreUriKey(properties, "iceberg.jdbc.uri");
            String jdbcUri = properties.get(jdbcUriKey);
            // Retired URI aliases cannot choose either a database peer or another driver's TLS-store grammar.
            boolean mariaDb = JdbcTlsStoreUrlSecurity.mayUseMariaDb(
                    jdbcUri, properties.get("iceberg.jdbc.driver_class"));
            boolean connectorJ = JdbcTlsStoreUrlSecurity.mayUseConnectorJ(jdbcUri);
            List<String> suppliedPorts = new ArrayList<>();
            Map<String, String> suppliedProperties = new HashMap<>();
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                String key = entry.getKey();
                if (key.startsWith("jdbc.")) {
                    String option = key.substring(5);
                    suppliedProperties.put(option, entry.getValue());
                    if (option.equalsIgnoreCase("port")) {
                        suppliedPorts.add(entry.getValue());
                    }
                    if (JdbcTlsStoreUrlSecurity.isStoreUrlProperty(option)
                            || (mariaDb && JdbcTlsStoreUrlSecurity.isMariaDbStoreUrlProperty(option))) {
                        surface = surface.withSsrfEndpointValues(key,
                                JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                                        option, entry.getValue(), connectorJ, mariaDb)
                                        .toArray(new String[0]));
                    }
                    // Supplied properties can select proxy/discovery routes absent from the JDBC URL.
                    List<String> proxy = JdbcProxyPropertySecurity.driverPropertyEndpointValues(
                            option, entry.getValue());
                    if (!proxy.isEmpty()) {
                        surface = surface.withSsrfEndpointValues(key, proxy.toArray(new String[0]));
                    }
                }
            }
            List<String> jdbcEndpoints = new ArrayList<>();
            for (String endpoint : JdbcProxyPropertySecurity.mysqlPortEndpointValues(jdbcUri, suppliedPorts)) {
                jdbcEndpoints.add(JdbcProxyPropertySecurity.postgresqlPropertyEndpointValue(
                        endpoint, suppliedProperties));
            }
            surface = surface.withSsrfEndpointValues(jdbcUriKey, jdbcEndpoints.toArray(new String[0]))
                    .withSsrfEndpointValues(jdbcUriKey.equals("uri") ? "iceberg.jdbc.uri" : "uri");
        } else {
            surface = surface.withSsrfEndpointValues("iceberg.jdbc.uri");
        }
        if (IcebergCatalogProperties.TYPE_DLF.equalsIgnoreCase(flavor)) {
            // Region-only DLF catalogs still contact a metastore, independently of their OSS storage peer.
            for (Map.Entry<String, String> entry
                    : AbstractDlfMetaStoreProperties.serviceEndpointValues(properties).entrySet()) {
                surface = surface.withSsrfEndpoints(443, entry.getKey())
                        .withSsrfEndpointValues(entry.getKey(), entry.getValue());
            }
            // Metadata alias retirement must precede this projection: the same URI can still select FileIO storage.
            for (Map.Entry<String, List<String>> entry
                    : OssEndpointProperties.s3CompatibleEndpointValues(properties).entrySet()) {
                List<String> values = new ArrayList<>();
                if (surface.ssrfEndpointKeys(properties).contains(entry.getKey())) {
                    values.addAll(surface.ssrfEndpointValues(entry.getKey(), properties.get(entry.getKey())));
                }
                // DLF's S3FileIO and CREATE HEAD use a separate S3-compatible socket host.
                values.addAll(entry.getValue());
                surface = surface.withSsrfEndpointValues(entry.getKey(), values.toArray(new String[0]));
            }
        }
        // Materialize inference after excluding path-valued aliases; otherwise the generic prefix rule
        // would rediscover a relative OAuth path as a standalone URI when the engine inspects the surface.
        ConnectorSecuritySurface inferred = surface.withSsrfEndpointPrefixes("client.credentials-provider.");
        return surface.withSsrfEndpoints(inferred.ssrfEndpointKeys(endpointProperties).toArray(new String[0]));
    }

    private static String boundString(Map<String, String> properties, String key) {
        return (String) ConnectorPropertiesUtils.convertValue(properties.get(key), String.class);
    }

    private static ConnectorSecuritySurface withProviderProxyEndpoints(
            ConnectorSecuritySurface surface, Map<String, String> properties) {
        String hostKey = "rest.client.proxy.hostname";
        String portKey = "rest.client.proxy.port";
        String providerHostKey = "client.credentials-provider." + hostKey;
        String providerPortKey = "client.credentials-provider." + portKey;
        if (!properties.containsKey(providerHostKey) && !properties.containsKey(providerPortKey)) {
            return surface;
        }
        String effectiveHostKey = properties.containsKey(providerHostKey) ? providerHostKey : hostKey;
        String host = properties.get(effectiveHostKey);
        String port = properties.get(properties.containsKey(providerPortKey) ? providerPortKey : portKey);
        if (host == null || host.isEmpty() || port == null) {
            return surface;
        }
        // Vended credentials overlay prefixed properties onto the REST configuration. The same raw host
        // can therefore select both the catalog's port and a different credentials-provider port.
        Set<String> destinations = new LinkedHashSet<>();
        if (effectiveHostKey.equals(hostKey) && properties.get(portKey) != null) {
            destinations.add(proxyEndpoint(host, properties.get(portKey)));
        }
        destinations.add(proxyEndpoint(host, port));
        return surface.withSsrfEndpointValues(effectiveHostKey, destinations.toArray(new String[0]));
    }

    private static String proxyEndpoint(String host, String value) {
        int port;
        try {
            port = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            // Preserve disabled-policy behavior; an unresolved port remains invalid for enabled admission.
            port = 0;
        }
        String authority = host.indexOf(':') >= 0 && !host.startsWith("[") ? "[" + host + "]" : host;
        return authority + ":" + port;
    }

    private static int explicitProxyPort(String value) {
        try {
            int port = Integer.parseInt(value);
            return port > 0 && port <= 65535 ? port : -1;
        } catch (NumberFormatException e) {
            // Unknown routing must leave no guessed port for enabled admission to accept.
            return -1;
        }
    }
}
