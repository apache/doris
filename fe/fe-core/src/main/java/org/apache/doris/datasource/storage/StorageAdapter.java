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

package org.apache.doris.datasource.storage;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.property.common.AwsCredentialsProviderMode;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.auth.NativeObjectStorageCredential;
import org.apache.doris.filesystem.auth.ObjectStorageAuthentication;
import org.apache.doris.filesystem.properties.FileSystemProperties;
import org.apache.doris.filesystem.properties.FsCacheKeys;
import org.apache.doris.filesystem.properties.HadoopStorageProperties;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.filesystem.spi.FileSystemProvider;
import org.apache.doris.filesystem.spi.HadoopUri;
import org.apache.doris.foundation.property.StoragePropertiesException;
import org.apache.doris.foundation.security.ExecutionAuthenticator;
import org.apache.doris.fs.FileSystemPluginManager;

import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * fe-core facade over the fe-filesystem SPI typed properties (Phase B3 of the
 * StorageProperties removal plan).
 *
 * <p>One adapter wraps one {@link FileSystemProperties} binding produced by
 * {@link FileSystemPluginManager#bindPrimary}/{@code bindAll}. Its public surface mirrors the
 * legacy typed storage-properties contract exactly — backend map, storage name, schemas, type
 * — so consumers can migrate mechanically. Building a hadoop {@code Configuration} is NOT part
 * of that surface: the one legacy consumer (the Azure OAuth2 backend map) is now served by
 * {@code AzureFileSystemProperties.toMap()} inside fe-filesystem-azure, which keeps fe-core
 * source hadoop-free.
 * Every known SPI-vs-fe-core drift from the master plan's §2.4 parity ledger is reconciled here
 * (or in the SPI implementation, where noted); each reconciliation carries a
 * "align fe-core" comment referencing the ledger item.</p>
 */
public final class StorageAdapter {

    private static final Logger LOG = LogManager.getLogger(StorageAdapter.class);

    /**
     * Plugin manager injected at FE startup (see {@code FileSystemFactory.initPluginManager},
     * which forwards here). Held locally so the facade does not reach back into the {@code fs}
     * runtime layer — the dependency direction is fs → datasource.storage only.
     */
    private static volatile FileSystemPluginManager pluginManager;

    /**
     * Lazy fallback registry for environments where FE startup did not run
     * {@link #initPluginManager} (unit tests, migration phase).
     */
    private static volatile FileSystemPluginManager fallbackManager;

    /** Called once at FE startup, before any {@code of}/{@code ofAll} binding. */
    public static void initPluginManager(FileSystemPluginManager manager) {
        // A process setting, never a key from the SQL property map. The config is immutable after startup.
        System.setProperty("doris.hadoop.config.dir", Config.hadoop_config_dir);
        pluginManager = manager;
    }

    /**
     * Legacy per-dialect alias prefix for {@code force_parsing_by_standard_uri} (fe-core
     * {@code AbstractS3CompatibleProperties} subclasses declared
     * {@code <prefix>.force_parsing_by_standard_uri} plus the generic key; plain S3 had the
     * generic key only). Read from the raw props because the SPI api interface does not expose
     * this flag.
     */
    private static final Map<String, String> FORCE_PARSING_PREFIXES = ImmutableMap.<String, String>builder()
            .put("OSS", "oss")
            .put("COS", "cos")
            .put("OBS", "obs")
            .put("GCS", "gs")
            .put("MINIO", "minio")
            .put("OZONE", "ozone")
            .build();

    private final FileSystemProperties spi;
    private final Map<String, String> origProps;
    private final String providerKey;
    private final StorageTypeId type;
    /** Explicit broker name for adapters built via {@link #ofBroker}; mirrors the legacy
     *  {@code BrokerProperties.of(name, props)} where the name is NOT part of the raw props. */
    private final String brokerNameOverride;
    /** fe-core S3Properties credentials-provider mode; only resolved for the S3 provider. */
    private final AwsCredentialsProviderMode s3CredentialsMode;
    /** Resolved once at construction (legacy bound it at init); read per file in listing loops. */
    private final String forceParsingByStandardUriValue;
    /**
     * Adapters are shared across threads (catalog adapter map, FS caches), so the lazily cached
     * map must be safely published — legacy classes were immune (eager init or fresh map per
     * call); the cache is a facade addition.
     */
    private volatile Map<String, String> backendConfigProperties;

    private StorageAdapter(FileSystemProperties spi, Map<String, String> origProps) {
        this(spi, origProps, null);
    }

    private StorageAdapter(FileSystemProperties spi, Map<String, String> origProps, String brokerNameOverride) {
        this.spi = spi;
        this.origProps = origProps;
        this.brokerNameOverride = brokerNameOverride;
        this.providerKey = spi.providerName().toUpperCase(Locale.ROOT);
        // Providers outside the StorageRegistry.Provider table (out-of-tree plugins): an
        // S3-compatible dialect joins the S3 family id so every TypeId-dispatched consumer
        // (TVF dispatch, connectivity, credentials) treats it like the built-in dialects —
        // no new enum value or case additions needed. Note the type-keyed catalog map can
        // hold one S3-family binding at a time, so one catalog cannot combine such a plugin
        // with another S3-family storage. Non-S3 protocols stay UNKNOWN (they need the
        // full scenario-B integration incl. BE support).
        this.type = StorageRegistry.Provider.byName(providerKey)
                .map(StorageRegistry.Provider::typeId)
                .orElse(spi instanceof S3CompatibleFileSystemProperties
                        ? StorageTypeId.S3 : StorageTypeId.UNKNOWN);
        // Align fe-core S3Properties.initNormalizeAndCheckProps: the mode string is parsed with
        // the fe-core enum (which rejects spellings the SPI tolerates) at construction time.
        this.s3CredentialsMode = "S3".equals(providerKey)
                ? AwsCredentialsProviderMode.fromString(feCoreS3CredentialsProviderType())
                : null;
        this.forceParsingByStandardUriValue = resolveForceParsingByStandardUri();
        checkAzureOauth2OnlyForIcebergRest();
    }

    /** Provider-owned normalization also accepts partial resource/vault ALTER maps. */
    public static Map<String, String> normalizeProperties(Map<String, String> properties,
            Map<String, String> context) {
        Map<String, String> normalized = new HashMap<>(properties);
        for (FileSystemProvider<?> provider : manager().getProviders()) {
            normalized = provider.normalizeProperties(normalized, context);
        }
        return normalized;
    }

    public static Optional<ObjectStorageAuthentication> resolveAuthentication(Map<String, String> properties) {
        ObjectStorageAuthentication selected = null;
        for (FileSystemProvider<?> provider : manager().getProviders()) {
            Optional<ObjectStorageAuthentication> auth = provider.resolveAuthentication(properties);
            if (auth.isPresent()) {
                if (selected != null) {
                    throw new IllegalArgumentException("Multiple filesystem providers claimed object authentication");
                }
                selected = auth.get();
            }
        }
        return Optional.ofNullable(selected);
    }

    public static boolean isModifiableCredentialProperty(String key) {
        return manager().getProviders().stream()
                .anyMatch(provider -> provider.modifiableCredentialPropertyKeys().contains(key));
    }

    public static boolean isClearableProperty(String key) {
        return manager().getProviders().stream().anyMatch(provider -> provider.clearablePropertyKeys().contains(key));
    }

    /** Restore user properties through the plugin owning the decoded identity description. */
    public static Map<String, String> credentialToProperties(NativeObjectStorageCredential credential) {
        Map<String, String> selected = null;
        for (FileSystemProvider<?> provider : manager().getProviders()) {
            Optional<Map<String, String>> properties = provider.credentialToProperties(credential);
            if (properties.isPresent()) {
                if (selected != null) {
                    throw new StoragePropertiesException(
                            "Multiple credential property owners for provider: " + credential.getProvider());
                }
                selected = properties.get();
            }
        }
        if (selected == null) {
            throw new StoragePropertiesException("Filesystem plugin for credential properties is not available: "
                    + credential.getProvider());
        }
        return selected;
    }

    // A registered resource can retain provider aliases that the legacy FE mode parser rejects.
    // Resolve them on the resource snapshot only, leaving inline storage properties unchanged.
    public static void canonicalizeS3ResourceProvider(Map<String, String> properties) {
        if (properties.containsKey(S3ResourceCompat.CREDENTIALS_PROVIDER_TYPE)) {
            FileSystemProperties binding = manager().bindPrimary(properties);
            binding.toBackendProperties()
                    .map(props -> props.toMap().get(S3ResourceCompat.Env.CREDENTIALS_PROVIDER_TYPE))
                    .ifPresent(mode -> properties.put(S3ResourceCompat.CREDENTIALS_PROVIDER_TYPE, mode));
        }
    }

    /**
     * Binds the primary provider for the raw user properties, mirroring the legacy
     * {@code StorageProperties.createPrimary}.
     */
    public static StorageAdapter of(Map<String, String> origProps) {
        return of(origProps, null);
    }

    public static StorageAdapter of(Map<String, String> origProps, String exportPath) {
        // JuiceFS has no explicit support flag. An OUTFILE destination can be its only routing hint.
        if (StringUtils.startsWithIgnoreCase(exportPath, "jfs://")
                && origProps.entrySet().stream().noneMatch(e -> ("uri".equalsIgnoreCase(e.getKey())
                        || "fs.defaultFS".equalsIgnoreCase(e.getKey())) && StringUtils.isNotBlank(e.getValue()))) {
            Map<String, String> inputs = new HashMap<>(origProps);
            inputs.keySet().removeIf("uri"::equalsIgnoreCase);
            inputs.put("uri", HadoopUri.fileSystemRoot(exportPath));
            return new StorageAdapter(manager().bindPrimary(inputs, exportPath), origProps);
        }
        return new StorageAdapter(manager().bindPrimary(origProps, exportPath), origProps);
    }

    /** The hdfs() TVF always selects the HDFS reader/writer, even when a routing flag is present. */
    public static StorageAdapter ofHdfs(Map<String, String> properties) {
        StorageAdapter adapter = of(properties);
        if (adapter.spi.kind() != StorageKind.HDFS_COMPATIBLE) {
            throw new IllegalArgumentException("hdfs() requires an HDFS-compatible filesystem");
        }
        return adapter;
    }

    /** Preserve TVF property lookup while validating HDFS input for both planning and file operations. */
    public static StorageAdapter ofTvfSink(String tvfName, Map<String, String> properties, String filePath) {
        if (!"hdfs".equalsIgnoreCase(tvfName)) {
            return of(properties);
        }
        Map<String, String> sinkProps = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        sinkProps.putAll(properties);
        // file_path selects LOCAL during guessing. This is an hdfs() sink, possibly with only site XML.
        sinkProps.remove("file_path");
        String root = HadoopUri.fileSystemRoot(filePath);
        if (root != null) {
            sinkProps.putIfAbsent("uri", root);
        }
        return ofHdfs(sinkProps);
    }

    // TVF format parsing uses a case-insensitive map. Do not silently discard a conflicting value.
    public static void checkHdfsTvfProperties(Map<String, String> original, Map<String, String> remaining)
            throws AnalysisException {
        for (Map.Entry<String, String> entry : original.entrySet()) {
            String key = entry.getKey();
            if (remaining.containsKey(key) && !Objects.equals(entry.getValue(), remaining.get(key))) {
                throw new AnalysisException("Conflicting Hadoop property: " + key);
            }
        }
    }

    /** Qualify the ViewFS prefix and set the literal filesystem root stripped by the writer. */
    public String prepareTvfSinkPath(String path, Map<String, String> writerProperties) {
        if (spi.kind() == StorageKind.HDFS_COMPATIBLE && StringUtils.startsWithIgnoreCase(path, "viewfs:/")) {
            String resolved = resolveHadoopExportPath(path);
            writerProperties.put("fs.defaultFS", HadoopUri.fileSystemRoot(resolved));
            return resolved;
        }
        return path;
    }

    /** Bind the same filesystem when EXPORT is converted to OUTFILE. */
    public String resolveHadoopExportPath(String path) {
        // Hadoop accepts viewfs:/dir, but the writer strips the literal viewfs:/// root.
        if (StringUtils.startsWithIgnoreCase(path, "viewfs:/") && !path.startsWith("//", "viewfs:".length())) {
            path = "viewfs://" + path.substring("viewfs:".length());
        }
        String root = HadoopUri.fileSystemRoot(path);
        if (root.endsWith(":///")) {
            // An unnamed URI can refer to the named mount table in the site configuration.
            String site = HadoopUri.fileSystemRoot(
                    StringUtils.trimToEmpty(getBackendConfigProperties().get("fs.defaultFS")));
            if (site != null && !site.endsWith(":///")
                    && Location.of(site).scheme().equalsIgnoreCase(Location.of(root).scheme())) {
                String child = StringUtils.stripStart(StringUtils.substringAfter(path, ":"), "/");
                path = Location.of(site).resolve(child).uri();
                root = site;
            }
        }
        String target = writerRoot(root);
        // A destination can override a site default, but must agree with the user's explicit root.
        Map<String, String> inputs = spi.matchedProperties();
        for (String key : List.of("fs.defaultFS", "oss.hdfs.fs.defaultFS")) {
            String value = StringUtils.trimToEmpty(inputs.get(key));
            String configured = HadoopUri.fileSystemRoot(value);
            if (configured == null || configured.endsWith(":///")) {
                continue;
            }
            Location expected = Location.of(writerRoot(configured));
            Location actual = Location.of(target);
            if (!expected.scheme().equalsIgnoreCase(actual.scheme())
                    || (!expected.withoutScheme().equals(actual.withoutScheme())
                            && !samePhysicalNameNode(expected, actual))) {
                throw new IllegalArgumentException("Output filesystem conflicts with fs.defaultFS");
            }
        }
        return root.equals(target) ? path : target + path.substring(root.length());
    }

    private boolean samePhysicalNameNode(Location expected, Location actual) {
        boolean hdfs = "hdfs".equalsIgnoreCase(expected.scheme());
        if (!hdfs && !"webhdfs".equalsIgnoreCase(expected.scheme())
                && !"swebhdfs".equalsIgnoreCase(expected.scheme())) {
            return false;
        }
        URI left = URI.create(expected.uri());
        URI right = URI.create(actual.uri());
        if (left.getHost() == null || !left.getHost().equalsIgnoreCase(right.getHost())
                || left.getRawUserInfo() != null || right.getRawUserInfo() != null) {
            return false;
        }
        // Only physical hosts can ignore case. Nameservice IDs are case-sensitive.
        for (String service : getBackendConfigProperties().getOrDefault("dfs.nameservices", "").split(",")) {
            if (service.trim().equalsIgnoreCase(left.getHost())) {
                return false;
            }
        }
        if (!hdfs) {
            return left.getPort() == right.getPort();
        }
        return (left.getPort() == -1 ? 8020 : left.getPort()) == (right.getPort() == -1 ? 8020 : right.getPort());
    }

    private String writerRoot(String root) {
        // Qualify the Jindo bucket only, preserving literal spaces and percent signs in the prefix.
        return type == StorageTypeId.OSS_HDFS ? validateAndNormalizeUri(root) : root;
    }

    public static Map<String, String> hdfsStoragePolicyOverrides(Map<String, String> snapshot) {
        // HDFS and JuiceFS resources share the HDFS wire type. Bind by the stored filesystem.
        String fs = StringUtils.trim(snapshot.get("fs.defaultFS"));
        return provider(StorageUriUtils.isJfsLocation(fs) ? "JFS" : "HDFS").storagePolicyOverrides(snapshot);
    }

    /** Preserve the selected plugin and operator XML while validating the OUTFILE SQL inputs again. */
    public StorageAdapter rebindForExport(Map<String, String> inputs, String destination) {
        FileSystemProvider selected = provider(providerKey);
        return new StorageAdapter(selected.rebindForExport(inputs, destination, spi), inputs);
    }

    /**
     * Binds every matching provider, mirroring the legacy {@code StorageProperties.createAll}
     * (multi-hit, OSS-HDFS/OSS exclusivity, default HDFS fallback at index 0).
     */
    public static List<StorageAdapter> ofAll(Map<String, String> origProps) {
        return ofAll(origProps, Set.of());
    }

    public static List<StorageAdapter> ofAll(Map<String, String> origProps, Set<String> inherited) {
        List<FileSystemProperties> bindings = manager().bindAll(origProps, inherited);
        List<StorageAdapter> result = new ArrayList<>(bindings.size());
        for (FileSystemProperties binding : bindings) {
            result.add(new StorageAdapter(binding, origProps));
        }
        return result;
    }

    /**
     * Binds one specific provider by name, bypassing routing entirely — the facade twin of the
     * legacy per-dialect factories ({@code S3Properties.of}, {@code OSSProperties.of},
     * {@code AzureProperties.of}, ...) that constructed and validated a fixed typed class no
     * matter what routing would have chosen for the same map.
     */
    public static StorageAdapter ofProvider(String providerName, Map<String, String> origProps) {
        Map<String, String> props = origProps == null ? new HashMap<>() : origProps;
        return new StorageAdapter(provider(providerName).bind(props), props);
    }

    private static FileSystemProvider<?> provider(String providerName) {
        for (FileSystemProvider<?> provider : manager().getProviders()) {
            if (provider.name().equalsIgnoreCase(providerName)) {
                return provider;
            }
        }
        throw new StoragePropertiesException(
                "Filesystem provider '" + providerName + "' is not available");
    }

    /**
     * Returns whether the named provider's guess heuristics claim the raw properties — the
     * facade twin of the legacy per-dialect {@code guessIsMe} statics (guess only, explicit
     * {@code fs.<x>.support} flags deliberately NOT consulted, matching the legacy call sites).
     */
    public static boolean matchesProviderGuess(String providerName, Map<String, String> origProps) {
        Map<String, String> props = origProps == null ? new HashMap<>() : origProps;
        // Same probe view the bind registry uses: carries Config-derived guess context
        // (e.g. the admin-extensible Azure host suffixes) into the provider.
        Map<String, String> probeView = FileSystemPluginManager.withProbeContext(props);
        for (FileSystemProvider<?> provider : manager().getProviders()) {
            if (provider.name().equalsIgnoreCase(providerName)) {
                return provider.supportsGuess(probeView);
            }
        }
        return false;
    }

    /**
     * Builds a BROKER adapter with an explicitly supplied broker name, mirroring the legacy
     * {@code BrokerProperties.of(name, props)}: routing is bypassed (the props of a
     * {@code WITH BROKER "name"} clause carry no {@code broker.name} key), the raw props are
     * NOT mutated, and {@link #getBrokerName()} returns the supplied name.
     */
    public static StorageAdapter ofBroker(String brokerName, Map<String, String> origProps) {
        Map<String, String> props = origProps == null ? new HashMap<>() : origProps;
        for (FileSystemProvider<?> provider : manager().getProviders()) {
            if ("BROKER".equalsIgnoreCase(provider.name())) {
                return new StorageAdapter(provider.bind(props), props, brokerName);
            }
        }
        throw new StoragePropertiesException("Broker filesystem provider is not available");
    }

    private static FileSystemPluginManager manager() {
        FileSystemPluginManager managerFromStartup = pluginManager;
        if (managerFromStartup != null) {
            return managerFromStartup;
        }
        FileSystemPluginManager local = fallbackManager;
        if (local == null) {
            synchronized (StorageAdapter.class) {
                local = fallbackManager;
                if (local == null) {
                    LOG.warn("StorageAdapter used before initPluginManager; falling back to"
                            + " built-in providers loaded from the classpath. Expected in unit"
                            + " tests only — in production this means the FE startup sequence"
                            + " skipped filesystem plugin initialization and bindings may not"
                            + " match the configured plugin directory.");
                    local = new FileSystemPluginManager();
                    local.loadBuiltins();
                    fallbackManager = local;
                }
            }
        }
        return local;
    }

    /** The underlying SPI typed properties (for callers migrating deeper integrations). */
    public FileSystemProperties getSpiProperties() {
        return spi;
    }

    /** The raw user properties this adapter was bound from. */
    public Map<String, String> getOrigProps() {
        return origProps;
    }

    public StorageTypeId getType() {
        return type;
    }

    /** Legacy getStorageName() (2.4-1 mapping: every S3-compatible dialect reports "S3"). */
    public String getStorageName() {
        // provider-declared family: the 2.4-1 "every S3 dialect reports S3" mapping lives in the SPI
        return spi.storageFamilyName();
    }

    /** Legacy schemas(): provider-declared legacy scheme set. */
    public Set<String> schemas() {
        // provider-declared legacy scheme set (ledger 2.4-6 note lives on legacyCacheSchemes)
        return spi.legacyCacheSchemes();
    }

    /** Legacy isKerberos() — meaningful for the HDFS family only. */
    public boolean isKerberos() {
        return spi.toHadoopProperties().map(HadoopStorageProperties::isKerberos).orElse(false);
    }

    /** Authenticator for HDFS-family doAs execution; DIRECT passthrough for everything else. */
    public ExecutionAuthenticator getExecutionAuthenticator() {
        return spi.toHadoopProperties()
                .map(HadoopStorageProperties::getExecutionAuthenticator)
                .orElse(ExecutionAuthenticator.DIRECT);
    }

    /**
     * Legacy {@code HdfsProperties.isExplicitlyConfigured()}: {@code false} only for the
     * default-HDFS fallback binding that {@code bindAll}/legacy {@code createAll} auto-prepends
     * when nothing HDFS-like matched. A binding whose own provider matches the raw props
     * (explicit {@code fs.x.support} flag or guess heuristics) is explicit; non-HDFS types were
     * always explicit in fe-core.
     */
    public boolean isExplicitlyConfigured() {
        if (type != StorageTypeId.HDFS) {
            return true;
        }
        for (FileSystemProvider provider : manager().getProviders()) {
            if (providerKey.equalsIgnoreCase(provider.name())) {
                return provider.supportsExplicit(origProps) || provider.supportsGuess(origProps);
            }
        }
        return true;
    }

    /**
     * fe-core S3Properties credentials-provider mode ({@code s3.credentials_provider_type}
     * alias family, default DEFAULT). Non-null only for the S3 provider, mirroring the legacy
     * class layout where only the generic S3 typed class carried the mode.
     */
    public AwsCredentialsProviderMode getAwsCredentialsProviderMode() {
        return s3CredentialsMode;
    }

    public String validateAndNormalizeUri(String uri) {
        // Align fe-core AbstractS3CompatibleProperties/AzureProperties: the SPI S3/Azure typed
        // props do not normalize URIs (compat schemes like cos:// must become s3:// before the
        // path reaches BE or a concrete filesystem), so the facade owns the legacy logic.
        if (spi instanceof S3CompatibleFileSystemProperties) {
            return StorageUriUtils.validateAndNormalizeS3Uri(uri,
                    ((S3CompatibleFileSystemProperties) spi).getUsePathStyle(),
                    forceParsingByStandardUriValue,
                    "OSS".equals(providerKey));
        }
        if ("AZURE".equals(providerKey)) {
            return StorageUriUtils.validateAndNormalizeAzureUri(uri);
        }
        if (type == StorageTypeId.HDFS && StorageUriUtils.isJfsLocation(uri)) {
            // Align fe-core: the legacy HDFS typed class accepted {hdfs, viewfs, jfs} while the
            // HDFS plugin's scheme identity excludes jfs (it has its own plugin), so the facade
            // owns the jfs leg of an HDFS binding.
            return StorageUriUtils.validateAndNormalizeJfsUri(uri);
        }
        return spi.validateAndNormalizeUri(uri);
    }

    public String validateAndGetUri(Map<String, String> loadProps) {
        // Align fe-core: the S3/Azure legacy classes return the RAW uri value (no normalization)
        // and throw when the map is empty or has no uri key; the SPI default would silently
        // return null instead.
        if (spi instanceof S3CompatibleFileSystemProperties) {
            return StorageUriUtils.validateAndGetS3Uri(loadProps);
        }
        if ("AZURE".equals(providerKey)) {
            return StorageUriUtils.validateAndGetAzureUri(loadProps);
        }
        if (type == StorageTypeId.HDFS && loadProps != null) {
            // jfs leg of the HDFS binding (see validateAndNormalizeUri above): a single
            // case-insensitive `uri` entry with a jfs scheme is normalized by the facade.
            String uriValue = loadProps.entrySet().stream()
                    .filter(e -> "uri".equalsIgnoreCase(e.getKey()))
                    .map(Map.Entry::getValue)
                    .filter(StringUtils::isNotBlank)
                    .findFirst()
                    .orElse(null);
            if (uriValue != null && uriValue.split(",").length == 1
                    && StorageUriUtils.isJfsLocation(uriValue)) {
                return StorageUriUtils.validateAndNormalizeJfsUri(uriValue);
            }
        }
        return spi.validateAndGetUri(loadProps);
    }

    /** fe-core S3 family alias resolution for force_parsing_by_standard_uri (see map above). */
    private String resolveForceParsingByStandardUri() {
        String prefix = FORCE_PARSING_PREFIXES.get(providerKey);
        String value = prefix == null ? null : getOrigPropIgnoreCase(prefix + ".force_parsing_by_standard_uri");
        if (StringUtils.isBlank(value)) {
            value = getOrigPropIgnoreCase("force_parsing_by_standard_uri");
        }
        return StringUtils.isNotBlank(value) ? value : "false";
    }

    private String getOrigPropIgnoreCase(String key) {
        for (Map.Entry<String, String> entry : origProps.entrySet()) {
            if (key.equalsIgnoreCase(entry.getKey())) {
                return entry.getValue();
            }
        }
        return null;
    }

    /** Legacy BrokerProperties.getBrokerName(): the explicit name from {@link #ofBroker} wins,
     *  otherwise a case-insensitive {@code broker.name} lookup on the raw props. */
    public String getBrokerName() {
        if (brokerNameOverride != null) {
            return brokerNameOverride;
        }
        return getOrigPropIgnoreCase("broker.name");
    }

    /** Legacy BrokerProperties.getBrokerParams(): {@code broker.}-prefixed keys, prefix stripped. */
    public Map<String, String> getBrokerParams() {
        Map<String, String> params = new HashMap<>();
        for (Map.Entry<String, String> entry : origProps.entrySet()) {
            if (entry.getKey().startsWith("broker.")) {
                params.put(entry.getKey().substring("broker.".length()), entry.getValue());
            }
        }
        return params;
    }

    /**
     * Backend (BE) configuration map, key-for-key equal to the legacy typed classes plus the
     * per-scheme {@code doris.fs.cache.key.<scheme>} entries identifying the credential set it was
     * built from (see {@link FsCacheKeys}).
     *
     * <p>The returned map is a defensive copy: the Broker/Local/Http branch of
     * {@link #computeBackendConfigProperties()} hands back the caller's own raw property map, which
     * must not gain the injected keys nor any caller's later edits.
     */
    public Map<String, String> getBackendConfigProperties() {
        if (backendConfigProperties == null) {
            Map<String, String> props = new HashMap<>(computeBackendConfigProperties());
            FsCacheKeys.putFsCacheKeys(props, spi);
            backendConfigProperties = props;
        }
        return new HashMap<>(backendConfigProperties);
    }

    /**
     * Stable fingerprint of this storage identity, computed by the bound SPI properties from their
     * class name and matched (credential-carrying) user properties — see {@link FsCacheKeys}. It is
     * published under {@link FsCacheKeys#fsCacheKeyProperty} for each scheme this storage serves.
     */
    public String getFsCacheFingerprint() {
        return spi.fsCacheFingerprint();
    }

    private Map<String, String> computeBackendConfigProperties() {
        switch (type) {
            case BROKER:
            case LOCAL:
            case HTTP:
                // Align fe-core: Broker/Local/Http return the raw user properties verbatim.
                return origProps;
            case AZURE:
                // Provider-owned, both auth types (the OAuth2 map is a hadoop Configuration dump
                // built inside fe-filesystem-azure). Routed out here so it never reaches the
                // S3-family alignment below, exactly as before.
                return spi.toBackendProperties()
                        .orElseThrow(() -> new IllegalStateException(
                                "Provider " + providerKey + " exposes no backend properties"))
                        .toMap();
            default:
                break;
        }
        Map<String, String> base = spi.toBackendProperties()
                .orElseThrow(() -> new IllegalStateException(
                        "Provider " + providerKey + " exposes no backend properties"))
                .toMap();
        if (spi instanceof S3CompatibleFileSystemProperties) {
            return alignS3FamilyBackendMap((S3CompatibleFileSystemProperties) spi, base);
        }
        if ("JFS".equals(providerKey)) {
            return alignJfsBackendMap(base);
        }
        return base;
    }

    /**
     * Backend-map reconciliation for every S3-compatible provider (S3/OSS/OBS/COS/GCS/MinIO/Ozone).
     */
    private Map<String, String> alignS3FamilyBackendMap(S3CompatibleFileSystemProperties s3,
            Map<String, String> base) {
        Map<String, String> aligned = new HashMap<>(base);
        // Align fe-core, ledger 2.4-5: fe-core never emits AWS_BUCKET / AWS_ROOT_PATH to BE.
        aligned.remove("AWS_BUCKET");
        aligned.remove("AWS_ROOT_PATH");
        // Align fe-core, ledger 2.4-5: endpoint/region/AK/SK are emitted unconditionally —
        // anonymous access sends empty-string AWS_ACCESS_KEY/AWS_SECRET_KEY, not absent keys.
        aligned.put("AWS_ENDPOINT", s3.getEndpoint());
        aligned.put("AWS_REGION", s3.getRegion());
        aligned.put("AWS_ACCESS_KEY", s3.getAccessKey());
        aligned.put("AWS_SECRET_KEY", s3.getSecretKey());
        if ("S3".equals(providerKey)) {
            // Align fe-core, ledger 2.4-3/5: S3Properties always emits the mode name (default
            // DEFAULT, even with static AK/SK), parsed by the fe-core enum. AWS_ROLE_ARN /
            // AWS_EXTERNAL_ID pass through unconditionally when set (the SPI already emits them).
            aligned.put("AWS_CREDENTIALS_PROVIDER_TYPE", s3CredentialsMode.getMode());
        } else {
            // Non-S3 dialects never emit role keys. Preserve an explicit credential mode
            // supplied by the filesystem plugin when no static or native credentials are present.
            aligned.remove("AWS_ROLE_ARN");
            aligned.remove("AWS_EXTERNAL_ID");
            if (s3.hasStaticCredentials()
                    || resolveAuthentication(aligned).map(ObjectStorageAuthentication::isNative).orElse(false)) {
                aligned.remove("AWS_CREDENTIALS_PROVIDER_TYPE");
            } else {
                aligned.putIfAbsent("AWS_CREDENTIALS_PROVIDER_TYPE", AwsCredentialsProviderMode.ANONYMOUS.name());
            }
        }
        return aligned;
    }

    /**
     * Align fe-core (Phase A ledger item ②): fe-core rode jfs:// on HdfsProperties, whose
     * backend map always carries the ipc fallback flag and the hdfs/hadoop authentication keys;
     * the JFS SPI plugin intentionally emits neither. Re-derive them here from the raw props
     * exactly the way HdfsProperties.initBackendConfigProperties did.
     */
    private Map<String, String> alignJfsBackendMap(Map<String, String> base) {
        Map<String, String> aligned = new HashMap<>(base);
        String ipcFallback = origProps.get("ipc.client.fallback-to-simple-auth-allowed");
        aligned.put("ipc.client.fallback-to-simple-auth-allowed",
                StringUtils.isNotBlank(ipcFallback) ? ipcFallback : "true");
        String authType = firstNonBlank(origProps.get("hdfs.authentication.type"),
                origProps.get("hadoop.security.authentication"), "simple");
        aligned.put("hdfs.security.authentication", authType);
        if ("kerberos".equalsIgnoreCase(authType)) {
            aligned.put("hadoop.security.authentication", "kerberos");
            aligned.put("hadoop.kerberos.principal",
                    firstNonBlank(origProps.get("hdfs.authentication.kerberos.principal"),
                            origProps.get("hadoop.kerberos.principal"), ""));
            aligned.put("hadoop.kerberos.keytab",
                    firstNonBlank(origProps.get("hdfs.authentication.kerberos.keytab"),
                            origProps.get("hadoop.kerberos.keytab"), ""));
        }
        return aligned;
    }

    /** fe-core S3Properties alias list for s3.credentials_provider_type (no AWS_* alias). */
    private String feCoreS3CredentialsProviderType() {
        return firstNonBlank(origProps.get("s3.credentials_provider_type"),
                origProps.get("glue.credentials_provider_type"),
                origProps.get("iceberg.rest.credentials_provider_type"));
    }

    /**
     * Align fe-core AzureProperties.initNormalizeAndCheckProps: the temporary fe-core-only
     * restriction that OAuth2 is supported only for the Iceberg REST catalog. This check reads
     * catalog-level keys the SPI never sees, so it stays in the facade.
     */
    private void checkAzureOauth2OnlyForIcebergRest() {
        // Align fe-core AzureProperties exactly: the REST-only gate compared CASE-SENSITIVELY
        // ("OAuth2".equals(...)) while the rest of the class used equalsIgnoreCase — so a
        // lowercase "oauth2" slipped past this gate in legacy (and old images may carry it).
        // Replicate the asymmetry; tightening it would break replay of such images.
        if (!"AZURE".equals(providerKey)
                || !"OAuth2".equals(origProps.getOrDefault("azure.auth_type", "SharedKey"))) {
            return;
        }
        boolean hasIcebergType = origProps.entrySet().stream()
                .anyMatch(entry -> "type".equalsIgnoreCase(entry.getKey())
                        && "iceberg".equalsIgnoreCase(entry.getValue()));
        boolean hasTypeKey = origProps.keySet().stream().anyMatch("type"::equalsIgnoreCase);
        boolean isIcebergRest = (hasIcebergType || !hasTypeKey)
                && origProps.entrySet().stream()
                        .anyMatch(entry -> "iceberg.catalog.type".equalsIgnoreCase(entry.getKey())
                                && "rest".equalsIgnoreCase(entry.getValue()));
        if (!isIcebergRest) {
            throw new UnsupportedOperationException(
                    "OAuth2 auth type is only supported for iceberg rest catalog");
        }
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (StringUtils.isNotBlank(value)) {
                return value;
            }
        }
        return null;
    }

    /**
     * Value equality over (provider, raw properties, broker-name override): logically identical
     * configurations must share one {@code FileSystemCache} key so equal-config rebinds (e.g. catalog
     * property rollback) re-hit cached filesystems instead of duplicating them.
     */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof StorageAdapter)) {
            return false;
        }
        StorageAdapter that = (StorageAdapter) other;
        return providerKey.equals(that.providerKey)
                && origProps.equals(that.origProps)
                && Objects.equals(brokerNameOverride, that.brokerNameOverride);
    }

    @Override
    public int hashCode() {
        return Objects.hash(providerKey, origProps, brokerNameOverride);
    }
}
