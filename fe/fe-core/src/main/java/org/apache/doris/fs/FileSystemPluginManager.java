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

package org.apache.doris.fs;

import org.apache.doris.common.Config;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.datasource.storage.StorageRegistry;
import org.apache.doris.datasource.storage.StorageTypeId;
import org.apache.doris.extension.loader.ApiVersionGate;
import org.apache.doris.extension.loader.ClassLoadingPolicy;
import org.apache.doris.extension.loader.DirectoryPluginRuntimeManager;
import org.apache.doris.extension.loader.LoadFailure;
import org.apache.doris.extension.loader.LoadReport;
import org.apache.doris.extension.loader.PluginHandle;
import org.apache.doris.extension.loader.PluginRegistry;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.properties.FileSystemProperties;
import org.apache.doris.filesystem.spi.FileSystemProvider;
import org.apache.doris.foundation.property.StoragePropertiesException;

import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Manages lifecycle of FileSystemProvider plugins.
 *
 * <p>Discovery order:
 * 1. ServiceLoader scan (classpath-based built-ins / test overrides)
 * 2. DirectoryPluginRuntimeManager scan (production plugin directories)
 *
 * <p>The first provider that returns {@code supports(props) == true} is used.
 * Classpath providers have higher priority than directory-loaded providers.
 */
public class FileSystemPluginManager {

    private static final Logger LOG = LogManager.getLogger(FileSystemPluginManager.class);

    // Hadoop and AWS SDK classes must be parent-first so that all instances of
    // shared interfaces/classes are loaded by a single ClassLoader.
    //
    // Without parent-first for org.apache.hadoop.*:
    //   The plugin's child-first loader loads its own copy of RpcEngine (an interface
    //   in hadoop-common), while ProtobufRpcEngine2 (which implements RpcEngine) is
    //   already loaded by the parent app ClassLoader. A cross-ClassLoader cast then
    //   fails with: "ProtobufRpcEngine2 cannot be cast to RpcEngine".
    //
    // Without parent-first for software.amazon.awssdk.*:
    //   The plugin's child-first loader loads its own awssdk:core copy, while the
    //   FE core ClassLoader's s3-transfer-manager SPI registers
    //   ApplyUserAgentInterceptor against the parent's ExecutionInterceptor.
    //   The resulting cross-ClassLoader isAssignableFrom check fails with:
    //   "ApplyUserAgentInterceptor does not implement ExecutionInterceptor API"
    // Without parent-first for org.apache.doris.foundation.*:
    //   The SPI api signatures reference foundation types (HadoopStorageProperties
    //   .getExecutionAuthenticator() returns foundation ExecutionAuthenticator; providers throw
    //   foundation StoragePropertiesException). Plugin zips bundle their own fe-foundation jar,
    //   so a child-first load produces a second Class object for the same type and FE startup
    //   dies in itable initialization with:
    //   "LinkageError: loader constraint violation ... HadoopStorageProperties ...
    //    different Class objects for the type ExecutionAuthenticator used in the signature"
    //   (and cross-loader catch blocks for StoragePropertiesException would silently stop
    //   matching). Foundation is a shared contract layer by definition — always parent-first.
    // Share Kerberos setup failure state with connectors that use the same parent-loaded Hadoop runtime.
    static final List<String> FS_PARENT_FIRST_PREFIXES =
            Arrays.asList("org.apache.doris.filesystem.", "org.apache.doris.foundation.",
                    "org.apache.doris.kerberos.", "software.amazon.awssdk.", "org.apache.hadoop.");

    /** Family label in the process-wide {@link PluginRegistry}. */
    private static final String PLUGIN_FAMILY = "FILESYSTEM";

    /**
     * The filesystem plugin API contract this FE serves. Built from the version filtered into
     * fe-filesystem-spi at build time, anchored on {@link FileSystemProvider} so that it is read from the
     * very artifact carrying the SPI. A missing or malformed resource is a build defect and fails class
     * initialization loudly rather than degrading into a check that admits everything.
     */
    private static final ApiVersionGate API_VERSION_GATE =
            ApiVersionGate.forFamily("filesystem", FileSystemProvider.class);

    private final List<FileSystemProvider> providers = new CopyOnWriteArrayList<>();
    private final DirectoryPluginRuntimeManager<FileSystemProvider> runtimeManager =
            new DirectoryPluginRuntimeManager<>();
    private final ClassLoadingPolicy classLoadingPolicy =
            new ClassLoadingPolicy(FS_PARENT_FIRST_PREFIXES);

    /** Called at FE startup to load built-in providers from classpath. */
    public void loadBuiltins() {
        ServiceLoader.load(FileSystemProvider.class)
                .forEach(p -> {
                    try {
                        // Snapshot all self-reported metadata (sensitive keys included)
                        // before mutating any store, so one throwing implementation is
                        // rejected cleanly instead of aborting startup or leaving an
                        // inventory row for a provider that never became active.
                        Set<String> sensitiveKeys = p.sensitivePropertyKeys();
                        PluginRegistry.getInstance().registerBuiltin(PLUGIN_FAMILY, p);
                        DatasourcePrintableMap.registerSensitiveKeys(sensitiveKeys);
                        providers.add(p);
                        LOG.info("Registered built-in filesystem provider: {}", p.name());
                    } catch (RuntimeException e) {
                        LOG.warn("Skip built-in filesystem provider {}: self-reported metadata failed",
                                p.getClass().getName(), e);
                    }
                });
    }

    /**
     * Loads filesystem provider plugins from plugin root directories.
     * Failures are logged as warnings; partial success is allowed.
     *
     * @param pluginRoots directories to scan for filesystem plugin subdirectories
     */
    public void loadPlugins(List<Path> pluginRoots) {
        LoadReport<FileSystemProvider> report = runtimeManager.loadAll(
                pluginRoots,
                FileSystemPluginManager.class.getClassLoader(),
                FileSystemProvider.class,
                classLoadingPolicy,
                API_VERSION_GATE);

        LOG.info("Filesystem plugin load summary: rootsScanned={}, dirsScanned={}, "
                        + "successCount={}, failureCount={}",
                report.getRootsScanned(), report.getDirsScanned(),
                report.getSuccesses().size(), report.getFailures().size());

        for (LoadFailure failure : report.getFailures()) {
            LOG.warn("Filesystem plugin load failure: dir={}, stage={}, message={}, cause={}",
                    failure.getPluginDir(), failure.getStage(), failure.getMessage(),
                    failure.getCause());
        }

        for (PluginHandle<FileSystemProvider> handle : report.getSuccesses()) {
            // Built-ins (and earlier-loaded plugins) must never be displaced by a
            // same-name directory jar.
            if (hasProviderNamed(handle.getPluginName())) {
                LOG.warn("Skip filesystem plugin '{}' from {}: name conflicts with an already "
                        + "registered provider", handle.getPluginName(), handle.getPluginDir());
                runtimeManager.discard(handle.getPluginName());
                continue;
            }
            FileSystemProvider provider = handle.getFactory();
            // Snapshot the self-reported sensitive keys before publishing anything:
            // this is plugin code and may throw, and a provider must never be active
            // without its inventory row (or vice versa).
            Set<String> sensitiveKeys;
            try {
                sensitiveKeys = provider.sensitivePropertyKeys();
            } catch (RuntimeException | LinkageError e) {
                runtimeManager.discard(handle.getPluginName());
                LOG.warn("Skip filesystem plugin '{}' from {}: sensitivePropertyKeys() failed",
                        handle.getPluginName(), handle.getPluginDir(), e);
                continue;
            }
            providers.add(provider);
            DatasourcePrintableMap.registerSensitiveKeys(sensitiveKeys);
            PluginRegistry.getInstance().registerExternal(PLUGIN_FAMILY, handle);
            LOG.info("Loaded filesystem plugin: name={}, pluginDir={}, jarCount={}",
                    handle.getPluginName(), handle.getPluginDir(),
                    handle.getResolvedJars().size());
        }
    }

    private boolean hasProviderNamed(String name) {
        for (FileSystemProvider p : providers) {
            if (name.equals(p.name())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Creates a FileSystem for the given properties by selecting the first supporting provider.
     *
     * @throws IOException if no provider supports the properties, or creation fails
     */
    public FileSystem createFileSystem(Map<String, String> properties) throws IOException {
        for (FileSystemProvider provider : providers) {
            if (provider.supports(properties)) {
                return provider.create(properties);
            }
        }
        throw new IOException("No FileSystemProvider supports the given properties: "
                + properties.get("_STORAGE_TYPE_") + ". Registered providers: " + providerNames());
    }

    /** Registers a provider at highest priority. For testing overrides. */
    public void registerProvider(FileSystemProvider provider) {
        providers.add(0, provider);
        DatasourcePrintableMap.registerSensitiveKeys(provider.sensitivePropertyKeys());
    }

    /** Returns an unmodifiable view of the loaded providers, in registration order. */
    public List<FileSystemProvider> getProviders() {
        return Collections.unmodifiableList(providers);
    }

    /**
     * Selection priority for raw-user-props binding = {@code StorageRegistry.Provider} declaration
     * order (single source of truth; mirrors the legacy StorageProperties.PROVIDERS registry
     * order, with JFS hoisted ahead of HDFS so a jfs:// uri beats HDFS's key-hint guess).
     */

    private static final String DEPRECATED_OSS_HDFS_SUPPORT = "oss.hdfs.enabled";

    /**
     * Binds the first matching provider for raw user properties, mirroring
     * {@code StorageProperties.createPrimary}: fixed priority, explicit {@code fs.<x>.support}
     * flags first-class, heuristic guesses globally disabled once any explicit flag is present,
     * and no default fallback — throws when nothing matches.
     */
    public FileSystemProperties bindPrimary(Map<String, String> properties) {
        return bindPrimary(properties, null);
    }

    public FileSystemProperties bindPrimary(Map<String, String> properties, String exportPath) {
        return bindPrimary(properties, exportPath, false);
    }

    private static boolean isS3Path(Map<String, String> properties, String exportPath) {
        String path = exportPath;
        if (path == null) {
            // A TVF can rebind from a case-sensitive map. Its read URI takes priority over file_path.
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                if ("uri".equalsIgnoreCase(entry.getKey())) {
                    StorageTypeId type = StorageRegistry.fromScheme(Location.of(entry.getValue()).scheme());
                    return type == StorageTypeId.S3 || type == StorageTypeId.HTTP;
                }
                if ("file_path".equalsIgnoreCase(entry.getKey())) {
                    path = entry.getValue();
                }
            }
        }
        // Only reads support s3a:// and s3n:// aliases. Preserve the native writer's schemes.
        return path != null && (path.regionMatches(true, 0, "s3://", 0, 5)
                || path.regionMatches(true, 0, "http://", 0, 7)
                || path.regionMatches(true, 0, "https://", 0, 8));
    }

    public FileSystemProperties bindPrimary(Map<String, String> properties, String exportPath, boolean declaredS3) {
        boolean useGuess = !hasAnyExplicitFsSupport(properties);
        Map<String, String> probeView = withProbeContext(properties);
        // WITH S3 keeps the path in DATA INFILE. Ignore shared XML only for provider selection.
        if (properties.containsKey("hadoop.config.resources")
                && ((declaredS3 && exportPath == null) || isS3Path(properties, exportPath))) {
            probeView = Maps.filterKeys(probeView, key -> !"hadoop.config.resources".equals(key));
        }
        for (StorageRegistry.Provider meta : StorageRegistry.Provider.values()) {
            FileSystemProvider provider = providerByName(meta.name());
            if (provider == null) {
                continue;
            }
            if (provider.supportsExplicit(properties) || (useGuess && provider.supportsGuess(probeView))) {
                Map<String, String> inputs = properties;
                if (isHadoopProvider(meta)) {
                    // Keep the input map's lookup semantics (notably case-insensitive TVF fields).
                    inputs = Maps.filterEntries(properties, e -> !isExternalRoutingFlag(e.getKey(), e.getValue()));
                }
                return exportPath == null ? provider.bind(inputs) : provider.bindForExport(inputs, exportPath);
            }
        }
        // Providers not in the StorageRegistry.Provider table (out-of-tree plugins) are consulted
        // after every known provider, in registration order — adding a plugin needs no fe-core
        // priority-list change and can never preempt the built-in set.
        for (FileSystemProvider provider : providers) {
            if (StorageRegistry.Provider.byName(provider.name()).isPresent()) {
                continue;
            }
            FileSystemProperties bound = tryBindUnlisted(provider, properties, useGuess, probeView, exportPath);
            if (bound != null) {
                return bound;
            }
        }
        throw new StoragePropertiesException(
                "No supported storage type found. Please check your configuration."
                        + " Loaded filesystem providers: " + providerNames());
    }

    /**
     * Binds every matching provider for raw user properties, mirroring
     * {@code StorageProperties.createAll}: multi-hit is allowed, OSS-HDFS and OSS stay mutually
     * exclusive, and when no explicit flag is present and no HDFS-family provider matched, a
     * default HDFS binding is inserted at index 0 (fe-core's default-HDFS fallback).
     */
    public List<FileSystemProperties> bindAll(Map<String, String> properties) {
        return bindAll(properties, Set.of());
    }

    public List<FileSystemProperties> bindAll(Map<String, String> properties, Set<String> inherited) {
        boolean useGuess = !hasAnyExplicitFsSupport(properties);
        Map<String, String> probeView = withProbeContext(properties);
        // Resolve ownership before binding. EnumMap preserves the registry's priority, including
        // the HDFS fallback at index zero when no JFS or HDFS provider matched.
        Map<StorageRegistry.Provider, FileSystemProvider<?>> matches = new EnumMap<>(StorageRegistry.Provider.class);
        for (StorageRegistry.Provider meta : StorageRegistry.Provider.values()) {
            FileSystemProvider<?> provider = providerByName(meta.name());
            if (provider == null) {
                continue;
            }
            if (meta == StorageRegistry.Provider.OSS && matches.containsKey(StorageRegistry.Provider.OSS_HDFS)) {
                continue;
            }
            // JFS and HDFS share StorageTypeId.HDFS. A jfs:// default also matches HDFS's
            // key-hint guess, but binding both would duplicate the type in the catalog map.
            if (meta == StorageRegistry.Provider.HDFS && matches.containsKey(StorageRegistry.Provider.JFS)) {
                continue;
            }
            if (provider.supportsExplicit(properties) || (useGuess && provider.supportsGuess(probeView))) {
                matches.put(meta, provider);
            }
        }
        if (useGuess && !hasHdfsFamily(matches.keySet())) {
            FileSystemProvider<?> hdfs = providerByName("HDFS");
            if (hdfs != null) {
                matches.put(StorageRegistry.Provider.HDFS, hdfs);
            }
        }
        List<FileSystemProperties> result = new ArrayList<>();
        matches.forEach((meta, provider) -> {
            Map<String, String> inputs = catalogInputs(meta, properties, matches.keySet());
            result.add(inherited.isEmpty() ? provider.bind(inputs) : provider.bindForCatalog(inputs, inherited));
        });
        // Unlisted (out-of-tree) providers append after the known set, registration order.
        for (FileSystemProvider provider : providers) {
            if (StorageRegistry.Provider.byName(provider.name()).isPresent()) {
                continue;
            }
            FileSystemProperties bound = tryBindUnlisted(provider, properties, useGuess, probeView, null);
            if (bound != null) {
                result.add(bound);
            }
        }
        return result;
    }

    private static boolean hasHdfsFamily(Set<StorageRegistry.Provider> matches) {
        // OSS-HDFS has its own storage type and can coexist with either of these providers.
        return matches.contains(StorageRegistry.Provider.HDFS) || matches.contains(StorageRegistry.Provider.JFS);
    }

    private static boolean isHadoopProvider(StorageRegistry.Provider provider) {
        return provider == StorageRegistry.Provider.HDFS || provider == StorageRegistry.Provider.JFS
                || provider == StorageRegistry.Provider.OSS_HDFS;
    }

    // These S3A client options belong to the selected object storage provider, not the HDFS fallback.
    private static final Set<String> S3A_OPTIONS = Set.of(
            "fs.s3a.endpoint.region", "fs.s3a.connection.ssl.enabled", "fs.s3a.retry.limit",
            "fs.s3a.attempts.maximum", "fs.s3a.bucket.probe");

    private static final Set<String> S3_CLIENT_OPTIONS = Set.of(
            "fs.s3a.path.style.access", "fs.s3a.connection.maximum", "fs.s3a.connection.timeout",
            "fs.s3a.connection.request.timeout", "fs.s3a.connection.establish.timeout");

    private Map<String, String> catalogInputs(StorageRegistry.Provider target, Map<String, String> properties,
            Set<StorageRegistry.Provider> matches) {
        if (!isHadoopProvider(target)) {
            return properties;
        }
        Map<String, String> inputs = new HashMap<>(properties);
        inputs.entrySet().removeIf(e -> isExternalRoutingFlag(e.getKey(), e.getValue()));
        boolean s3 = matches.contains(StorageRegistry.Provider.S3) || matches.contains(StorageRegistry.Provider.MINIO)
                || matches.contains(StorageRegistry.Provider.COS) || matches.contains(StorageRegistry.Provider.OBS)
                || matches.contains(StorageRegistry.Provider.OSS);
        boolean s3a = s3 || matches.contains(StorageRegistry.Provider.GCS);
        boolean azure = matches.contains(StorageRegistry.Provider.AZURE);
        if (s3a || azure) {
            // Keep substitutions visible to the Hadoop policy so it rejects them as usual.
            inputs.entrySet().removeIf(e -> ((s3a && S3A_OPTIONS.contains(e.getKey()))
                    || (s3 && S3_CLIENT_OPTIONS.contains(e.getKey()))
                    || (azure && "fs.azure.readaheadqueue.depth".equals(e.getKey()))) && !e.getValue().contains("${"));
        }
        if (matches.contains(StorageRegistry.Provider.OSS_HDFS) && hasHdfsFamily(matches)) {
            // Keep the generic default visible to its owner even when both aliases are present.
            boolean dedicated = properties.entrySet().stream().anyMatch(entry ->
                    "oss.hdfs.fs.defaultFS".equalsIgnoreCase(entry.getKey()) && !entry.getValue().isBlank());
            inputs.entrySet().removeIf(entry -> {
                // OSS-HDFS validates its own native aliases, including their declared case variants.
                if (target != StorageRegistry.Provider.OSS_HDFS
                        && entry.getKey().regionMatches(true, 0, "fs.oss.", 0, "fs.oss.".length())) {
                    return true;
                }
                // The JFS binding still validates every JuiceFS option, including unknown ones.
                String key = entry.getKey();
                if (target == StorageRegistry.Provider.OSS_HDFS && matches.contains(StorageRegistry.Provider.JFS)
                        && (key.startsWith("juicefs.") || "fs.jfs.impl".equals(key)
                                || "fs.AbstractFileSystem.jfs.impl".equals(key))) {
                    return true;
                }
                if (!"fs.defaultFS".equalsIgnoreCase(key)) {
                    return false;
                }
                String root = entry.getValue().trim().toLowerCase(Locale.ROOT);
                boolean ossDefault = root.startsWith("oss://");
                if (target != StorageRegistry.Provider.OSS_HDFS) {
                    return ossDefault;
                }
                return !ossDefault && (dedicated || root.startsWith("viewfs:") || root.startsWith("jfs:"));
            });
        }
        return inputs;
    }

    private boolean isExternalRoutingFlag(String key, String value) {
        if (!isFsSupportKey(key) || !("true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value))) {
            return false;
        }
        // Ask who owns the flag without enabling a disabled provider in the actual routing map.
        Map<String, String> flag = Map.of(key, "true");
        return providers.stream().anyMatch(provider -> StorageRegistry.Provider.byName(provider.name()).isEmpty()
                && provider.supportsExplicit(flag));
    }

    /**
     * Probe-context key carrying {@code Config.azure_blob_host_suffixes} into provider guess
     * probes. Providers cannot see fe-core Config; routing runs here in fe-core, so the live
     * (admin-extensible) suffix list is injected into a COPY used only for
     * {@code supportsGuess} probes — the map handed to {@code bind()} stays untouched, so the
     * marker can never leak into bound properties, backend maps, or persisted state.
     */
    public static final String AZURE_HOST_SUFFIXES_PROBE_KEY = "_AZURE_HOST_SUFFIXES_";

    /**
     * Typed-binding attempt for a provider outside the built-in registry. Typed providers
     * (supportsExplicit/supportsGuess + bind) are selected normally. A legacy raw-SPI provider
     * — one that only implements {@code supports(Map)}/{@code create(Map)} and inherits the
     * throwing default {@code bind()} — is still CONSULTED via {@code supports()} so it is not
     * silently invisible, but typed binding cannot represent it: it is rejected with an
     * actionable warning (implement the typed hooks) and remains usable through the raw
     * {@code createFileSystem(Map)} entry point.
     */
    private FileSystemProperties tryBindUnlisted(FileSystemProvider provider,
            Map<String, String> properties, boolean useGuess, Map<String, String> probeView, String exportPath) {
        boolean typedMatch = provider.supportsExplicit(properties)
                || (useGuess && provider.supportsGuess(probeView));
        if (!typedMatch) {
            if (useGuess && provider.supports(properties)) {
                LOG.warn("Filesystem provider '{}' matches these properties via the legacy"
                        + " supports() hook only; typed binding requires supportsExplicit/"
                        + "supportsGuess/bind — implement them to make the provider selectable"
                        + " for catalogs/TVFs. It remains usable via createFileSystem(Map).",
                        provider.name());
            }
            return null;
        }
        try {
            return exportPath == null ? provider.bind(properties) : provider.bindForExport(properties, exportPath);
        } catch (UnsupportedOperationException e) {
            LOG.warn("Filesystem provider '{}' matched but does not implement typed bind();"
                    + " skipping it for typed binding. Implement bind() to integrate with the"
                    + " storage facade.", provider.name());
            return null;
        }
    }

    /** Builds the guess-probe view of the raw properties (see {@link #AZURE_HOST_SUFFIXES_PROBE_KEY}). */
    public static Map<String, String> withProbeContext(Map<String, String> properties) {
        String[] suffixes = Config.azure_blob_host_suffixes;
        if (suffixes == null || suffixes.length == 0) {
            return properties;
        }
        Map<String, String> probeView = new HashMap<>(properties);
        probeView.put(AZURE_HOST_SUFFIXES_PROBE_KEY, String.join(",", suffixes));
        return probeView;
    }

    private FileSystemProvider providerByName(String name) {
        for (FileSystemProvider p : providers) {
            if (name.equalsIgnoreCase(p.name())) {
                return p;
            }
        }
        return null;
    }

    /**
     * True when the user explicitly declared any filesystem via {@code fs.<x>.support=true} or the
     * legacy {@code oss.hdfs.enabled=true}. Counterpart of
     * {@code StorageProperties.hasAnyExplicitFsSupport}; checked structurally so this class never
     * needs the full dialect list.
     */
    private static boolean hasAnyExplicitFsSupport(Map<String, String> properties) {
        if ("true".equalsIgnoreCase(properties.getOrDefault(DEPRECATED_OSS_HDFS_SUPPORT, "false"))) {
            return true;
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (isExplicitFsSupport(entry.getKey(), entry.getValue())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isExplicitFsSupport(String key, String value) {
        return isFsSupportKey(key) && "true".equalsIgnoreCase(value);
    }

    private static boolean isFsSupportKey(String key) {
        return key != null && key.startsWith("fs.") && key.endsWith(".support");
    }

    private String providerNames() {
        List<String> names = new ArrayList<>();
        for (FileSystemProvider p : providers) {
            names.add(p.name());
        }
        return names.toString();
    }
}
