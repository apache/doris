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

package org.apache.doris.filesystem.spi;

import org.apache.doris.extension.spi.Plugin;
import org.apache.doris.extension.spi.PluginFactory;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.auth.NativeObjectStorageCredential;
import org.apache.doris.filesystem.auth.ObjectStorageAuthentication;
import org.apache.doris.filesystem.properties.FileSystemCapability;
import org.apache.doris.filesystem.properties.FileSystemProperties;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * SPI interface for filesystem provider discovery via Java ServiceLoader.
 *
 * <p>Extends {@link PluginFactory} to allow {@link
 * org.apache.doris.extension.loader.DirectoryPluginRuntimeManager} to load filesystem
 * providers from plugin directories at runtime, decoupling fe-core from concrete
 * storage backend implementations at the Maven dependency level.
 *
 * <p>Implementations must:
 * 1. Have a public no-arg constructor.
 * 2. Register in META-INF/services/org.apache.doris.filesystem.spi.FileSystemProvider.
 * 3. Have NO dependency on fe-core, fe-common, or fe-catalog.
 */
public interface FileSystemProvider<P extends FileSystemProperties> extends PluginFactory {

    /**
     * Normalize provider-owned aliases without binding clients or requiring a complete property map.
     * Context is the effective CREATE/ALTER selection; properties may be a partial ALTER patch.
     * Implementations return a new map and preserve explicit credential-clearing values.
     */
    default Map<String, String> normalizeProperties(Map<String, String> properties, Map<String, String> context) {
        return new HashMap<>(properties);
    }

    /** Resolve authentication without I/O, including validation of conflicting raw aliases. */
    default Optional<ObjectStorageAuthentication> resolveAuthentication(Map<String, String> properties) {
        return Optional.empty();
    }

    /**
     * Restore provider-owned property names from a typed identity. Empty means this plugin does not
     * handle the credential type. Neither user property names nor wire formats are interpreted by core.
     */
    default Optional<Map<String, String>> credentialToProperties(NativeObjectStorageCredential credential) {
        return Optional.empty();
    }

    /** Provider-owned credential properties accepted by a storage vault ALTER. */
    default Set<String> modifiableCredentialPropertyKeys() {
        return Collections.emptySet();
    }

    /** Properties whose explicit empty ALTER value clears the persisted setting. */
    default Set<String> clearablePropertyKeys() {
        return Collections.emptySet();
    }

    /**
     * Returns true if this provider can handle the given properties.
     * Must be cheap (no network calls) and deterministic.
     *
     * @param properties key-value storage configuration
     * @return true if this provider supports the configuration
     */
    boolean supports(Map<String, String> properties);

    /**
     * Returns true if the raw user properties explicitly declare this provider via its
     * {@code fs.<x>.support=true} flag (or a provider-specific legacy alias such as
     * {@code oss.hdfs.enabled}).
     *
     * <p>Part of the raw-props binding contract used by registry-level {@code bindPrimary/bindAll}
     * selection: when ANY explicit flag is present in the map, heuristic {@link #supportsGuess}
     * detection is disabled globally, so an ambiguous endpoint (e.g. {@code aliyuncs.com}
     * matching both OSS and S3 heuristics) can never override an explicit declaration.
     * Unlike {@link #supports(Map)}, this must not depend on converter-injected markers
     * ({@code _STORAGE_TYPE_}, {@code HDFS_URI}) — the input is the user's raw map.</p>
     */
    default boolean supportsExplicit(Map<String, String> properties) {
        return false;
    }

    /**
     * Returns true if this provider heuristically recognizes the raw user properties
     * (endpoint patterns, uri schemes, identifying keys) — the port of fe-core's
     * per-type {@code guessIsMe}. Only consulted when no explicit {@code fs.<x>.support}
     * flag is present anywhere in the map. Must be cheap and deterministic, and must not
     * depend on converter-injected markers.
     */
    default boolean supportsGuess(Map<String, String> properties) {
        return false;
    }

    /** Validate a resource snapshot and project the site options needed by the backend. */
    default Map<String, String> storagePolicyOverrides(Map<String, String> resource) {
        return Collections.emptyMap();
    }

    /** Only inherited topology keys may be retired when a catalog changes its active nodes. */
    default P bindForCatalog(Map<String, String> properties, Set<String> inheritedKeys) {
        return bind(properties);
    }

    /**
     * Binds raw key-value storage configuration into a provider-owned typed properties model.
     *
     * <p>Providers that have been migrated to typed properties should override this method and
     * return a validated immutable properties object. Legacy providers can continue to implement
     * {@link #create(Map)} directly during the migration period.
     */
    default P bind(Map<String, String> properties) {
        throw new UnsupportedOperationException(
                name() + " does not support typed FileSystemProperties binding yet.");
    }

    /**
     * Bind for an EXPORT or OUTFILE writer. The destination comes from the statement, never a
     * property in the map. Most providers use their regular binding rules.
     */
    default P bindForExport(Map<String, String> properties, String destination) {
        return bind(properties);
    }

    /** Revalidate an internal OUTFILE with the site settings captured by the original EXPORT. */
    default P rebindForExport(Map<String, String> properties, String destination, P original) {
        return bindForExport(properties, destination);
    }

    /**
     * Creates a FileSystem instance from validated typed properties.
     *
     * <p>Typed providers should override this method and construct the runtime client
     * directly from typed accessors. The migration-compatible map entry remains
     * {@link #create(Map)}.
     */
    default FileSystem create(P properties) throws IOException {
        throw new UnsupportedOperationException(
                name() + " does not support typed FileSystem creation yet.");
    }

    /**
     * Creates a FileSystem instance from a properties object whose static type is not known
     * at the registry or factory call site.
     */
    @SuppressWarnings("unchecked")
    default FileSystem createUntyped(FileSystemProperties properties) throws IOException {
        return create((P) properties);
    }

    /**
     * Creates a FileSystem instance from the given properties.
     * Called only after {@link #supports(Map)} returns true.
     *
     * @param properties key-value storage configuration
     * @return a ready-to-use FileSystem
     * @throws IOException if the filesystem cannot be initialized
     */
    FileSystem create(Map<String, String> properties) throws IOException;

    /**
     * Returns the raw property key aliases this provider treats as sensitive credentials.
     *
     * <p>Framework code (e.g. {@code DatasourcePrintableMap}) aggregates these from all loaded
     * providers to mask credential values when printing property maps (SHOW CREATE, error logs),
     * without fe-core needing a compile-time dependency on provider implementations. Providers with
     * typed properties should return {@code ConnectorPropertiesUtils.getSensitiveKeys(XxxProperties.class)}
     * so the {@code @ConnectorProperty(sensitive = true)} annotation stays the single source of truth.
     *
     * @return sensitive property key aliases; empty if the provider has no credentials to mask
     */
    default Set<String> sensitivePropertyKeys() {
        return Collections.emptySet();
    }

    /**
     * Negotiates the capabilities this provider exposes for the given bound configuration.
     *
     * <p>Capability is a function of the resolved configuration, not of the provider type alone:
     * the same provider may expose different capabilities depending on the config (e.g. Ozone via
     * the S3 gateway has no {@link FileSystemCapability#ATOMIC_RENAME}, but Ozone via {@code ofs://}
     * does). Defaults to the empty set; providers override to declare what they support.
     *
     * <p>Capability negotiation is intentionally typed: the caller binds the raw property map via
     * {@link #bind(Map)} first, then negotiates against the resulting configuration. There is no
     * raw-map bridge here — a legacy provider that has not migrated to {@link #bind(Map)} cannot be
     * negotiated against, and a silent fallback would hide that instead of surfacing it.
     */
    default Set<FileSystemCapability> capabilities(P boundProperties) {
        return EnumSet.noneOf(FileSystemCapability.class);
    }

    /**
     * Human-readable name for logging/diagnostics (e.g., "S3", "HDFS", "Azure").
     */
    @Override
    default String name() {
        return getClass().getSimpleName().replace("FileSystemProvider", "");
    }

    /**
     * Not used by DirectoryPluginRuntimeManager (it only discovers factories via ServiceLoader).
     * Provided to satisfy {@link PluginFactory} contract.
     */
    @Override
    default Plugin create() {
        throw new UnsupportedOperationException(
                "FileSystemProvider does not support no-arg create(). Use create(Map) instead.");
    }
}
