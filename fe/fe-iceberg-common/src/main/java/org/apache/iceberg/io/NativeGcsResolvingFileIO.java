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

package org.apache.iceberg.io;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.PrefixAwareGcsFileIO;
import org.apache.iceberg.gcp.gcs.RequesterPaysGcsFileIO;
import org.apache.iceberg.hadoop.HadoopCatalog;

import org.apache.doris.iceberg.GcsOAuthTokenValidator;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * A {@link ResolvingFileIO} that preserves Hadoop GCS credentials unless SDK credentials override them.
 *
 * <p>Doris configures GCS access as Hadoop properties: native credentials (credential provider type,
 * service-account impersonation) as {@code fs.gs.*}, and HMAC interoperability keys or anonymous access as
 * {@code fs.s3a.*}. Only the Hadoop filesystems read them. Upstream ResolvingFileIO
 * routes {@code gs} to {@code GCSFileIO} whenever iceberg-gcp is on the classpath and falls back to
 * HadoopFileIO only when that class is missing. Both runtimes bundle iceberg-gcp for the REST
 * catalog's {@code GoogleAuthManager} and an explicitly chosen {@code GCSFileIO}, so this class pins
 * the default routing instead of relying on that class being absent. SDK credentials and their storage options retain
 * the SDK path, including credentials received after FE selection. Other schemes resolve as upstream.
 *
 * <p>It lives in {@code org.apache.iceberg.io} because {@code implFromLocation} is package-private; the
 * override only takes effect when this class and iceberg-core share a class loader, which holds for the
 * FE catalog and the BE metadata scanner, both of which bundle iceberg-core themselves. Its class
 * name is part of serialized Iceberg scan tasks, so it must stay loadable on both sides.
 */
public class NativeGcsResolvingFileIO extends ResolvingFileIO {
    private static final long serialVersionUID = 1L;

    private static final String GCS_FILE_IO_IMPL = "org.apache.iceberg.gcp.gcs.GCSFileIO";
    private static final String HADOOP_FILE_IO_IMPL = "org.apache.iceberg.hadoop.HadoopFileIO";

    // SDK clients add the bucket name, so only Google Storage service hosts can inherit operator ADC.
    private static final Pattern STORAGE_BASE_HOST = Pattern.compile(
            "(?:storage\\.googleapis\\.com|[a-z0-9-]+-storage\\.googleapis\\.com|"
                    + "storage\\.[a-z0-9-]+\\.rep\\.googleapis\\.com)", Pattern.CASE_INSENSITIVE);

    // Clients are bounded by credential prefixes, not file locations, and are rebuilt after serialization.
    private transient Map<String, DelegateFileIO> scopedIos;
    private transient Map<String, String> adcWriteErrors;
    private transient Map<String, Object> adcLoads;
    private volatile Boolean hadoopGcsConfigured;
    private transient Boolean operatorAdcConfigured;
    private boolean closed;

    @Override
    synchronized String implFromLocation(String location) {
        String impl = super.implFromLocation(location);
        if (!GCS_FILE_IO_IMPL.equals(impl)) {
            return impl;
        }
        StorageCredential matching = matchingCredential(location);
        Map<String, String> scope = matching == null ? Collections.emptyMap() : matching.config();
        // Validate the effective scope before choosing an identity: a present null token is not an absent token.
        GcsOAuthTokenValidator.validate(properties(), scope);
        Map<String, String> effective = effectiveProperties(scope);
        if (hasSdkIdentity(effective)) {
            return GCS_FILE_IO_IMPL;
        }
        // Project selection is not authentication. SDK-only options must never silently replace HMAC with ADC.
        // Credential resolution treats blank keys as absent, so they must not block equivalent operator ADC.
        String accessKey = properties().get("gs.access_key");
        boolean hasHmacKey = accessKey != null && accessKey.chars().anyMatch(ch -> !Character.isWhitespace(ch));
        if (hasHmacKey || hasHadoopGcsConfiguration()) {
            boolean operatorAdc = !hasHmacKey && usesOperatorAdc();
            // HadoopCatalog also probes versions and publishes metadata through a separate Hadoop filesystem.
            if (operatorAdc && effective.get(GCPProperties.GCS_USER_PROJECT) != null && isHadoopCatalog()) {
                throw new IllegalArgumentException("Cannot use gcs.user-project for Hadoop catalog SDK ADC. "
                        + "Use fs.gs.requester.pays.mode and fs.gs.requester.pays.project.id "
                        + "without SDK storage options");
            }
            for (String key : effective.keySet()) {
                if (requiresSdkStorage(key)) {
                    // The SDK preserves these data options with the same unimpersonated operator ADC.
                    if (operatorAdc) {
                        return GCS_FILE_IO_IMPL;
                    }
                    throw new IllegalArgumentException("GCS option requires an explicit SDK storage identity: " + key);
                }
            }
            return HADOOP_FILE_IO_IMPL;
        }
        // With no configured Hadoop identity, retain the upstream SDK/ADC default.
        return GCS_FILE_IO_IMPL;
    }

    private boolean isHadoopCatalog() {
        // The FE wraps HadoopCatalog for lifecycle management. Its class is absent on the scanner.
        String impl = properties().get(CatalogProperties.CATALOG_IMPL);
        return HadoopCatalog.class.getName().equals(impl)
                || "org.apache.doris.datasource.iceberg.DorisHadoopCatalog".equals(impl);
    }

    private static boolean hasSdkIdentity(Map<String, String> effective) {
        String impersonation = effective.get("gcs.impersonate.service-account");
        return effective.containsKey("gcs.oauth2.token") || Boolean.parseBoolean(effective.get("gcs.no-auth"))
                || (impersonation != null && !impersonation.isEmpty());
    }

    private static boolean requiresSdkStorage(String key) {
        // Refresh controls belong to the OAuth delegate, not to Hadoop paths outside its credential prefix.
        return key.startsWith("gcs.") && !"gcs.project-id".equals(key)
                && !GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT.equals(key)
                && !GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED.equals(key);
    }

    private boolean usesOperatorAdc() {
        if (operatorAdcConfigured == null) {
            Configuration conf = getConf();
            if (conf == null) {
                operatorAdcConfigured = false;
            } else {
                String authType = hadoopGcsProperty(conf, "auth.type");
                operatorAdcConfigured = "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem".equals(
                        conf.getTrimmed("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"))
                        && authType != null && "APPLICATION_DEFAULT".equals(authType.trim())
                        && isEmpty(hadoopGcsProperty(conf, "auth.impersonation.service.account"))
                        && !hasImpersonationMapping(conf, "auth.impersonation.service.account.for.user.")
                        && !hasImpersonationMapping(conf, "auth.impersonation.service.account.for.group.")
                        && hadoopGcsProperty(conf, "token.server.url") == null
                        && isEmpty(conf.get("fs.gs.delegation.token.binding"));
            }
        }
        return operatorAdcConfigured;
    }

    private static String hadoopGcsProperty(Configuration conf, String suffix) {
        // Match the connector's scalar precedence: an explicit empty fs.gs value masks the global value.
        String value = conf.get("fs.gs." + suffix);
        return value != null ? value : conf.get("google.cloud." + suffix);
    }

    private static boolean hasImpersonationMapping(Configuration conf, String suffix) {
        Map<String, String> mappings = conf.getPropsWithPrefix("fs.gs." + suffix);
        if (mappings.isEmpty()) {
            mappings = conf.getPropsWithPrefix("google.cloud." + suffix);
        }
        return mappings.values().stream().anyMatch(value -> !value.isEmpty());
    }

    private static boolean isEmpty(String value) {
        return value == null || value.isEmpty();
    }

    private boolean hasHadoopGcsConfiguration() {
        if (hadoopGcsConfigured == null) {
            boolean configured = false;
            Configuration conf = getConf();
            if (conf != null) {
                for (Map.Entry<String, String> entry : conf) {
                    String key = entry.getKey();
                    // Tuning-only XML properties must not turn the SDK's ADC default into a Hadoop identity.
                    if ("fs.gs.impl".equals(key) || "fs.AbstractFileSystem.gs.impl".equals(key)
                            || key.startsWith("fs.gs.auth.") || key.startsWith("fs.gs.impersonation.")
                            || key.startsWith("google.cloud.auth.")
                            || key.startsWith("google.cloud.impersonation.")) {
                        configured = true;
                        break;
                    }
                }
            }
            hadoopGcsConfigured = configured;
        }
        return hadoopGcsConfigured;
    }

    @Override
    public synchronized void setConf(Configuration conf) {
        super.setConf(conf);
        // Hadoop configurations can contain thousands of defaults; inspect them once per configuration.
        hadoopGcsConfigured = null;
        operatorAdcConfigured = null;
        // A delegate may have inherited its endpoint and key from the previous configuration.
        closeScopedIos();
    }

    @Override
    public synchronized void initialize(Map<String, String> properties) {
        super.initialize(properties);
        closed = false;
    }

    @Override
    public synchronized void setCredentials(List<StorageCredential> credentials) {
        boolean changed = !credentials().equals(credentials);
        super.setCredentials(credentials);
        if (changed) {
            // Replacement credentials must not reuse a client initialized with the previous effective root map.
            closeScopedIos();
        }
    }

    private void closeScopedIos() {
        adcLoads = null;
        adcWriteErrors = null;
        if (scopedIos == null) {
            return;
        }
        List<DelegateFileIO> delegates = new ArrayList<>(scopedIos.values());
        // Detach every delegate before closing: a close failure must not leave stale credentials cached.
        scopedIos.clear();
        RuntimeException failure = null;
        for (DelegateFileIO delegate : delegates) {
            try {
                delegate.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) {
                    failure = closeFailure;
                } else {
                    failure.addSuppressed(closeFailure);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private StorageCredential matchingCredential(String location) {
        StorageCredential matching = null;
        for (StorageCredential credential : credentials()) {
            if (location.startsWith(credential.prefix())
                    && (matching == null || credential.prefix().length() >= matching.prefix().length())) {
                matching = credential;
            }
        }
        return matching;
    }

    private Map<String, String> effectiveProperties(Map<String, String> scope) {
        Map<String, String> effective = new HashMap<>(properties());
        effective.putAll(scope);
        return effective;
    }

    private static byte[] preserveOperatorAdcStorage(Configuration conf, Map<String, String> effective) {
        if (Boolean.parseBoolean(effective.get(GCPProperties.GCS_ANALYTICS_CORE_ENABLED))) {
            // Iceberg links this optional dependency while constructing the input, before its stream fallback.
            ClassLoader loader = GCPProperties.class.getClassLoader();
            try {
                Class.forName("com.google.cloud.gcs.analyticscore.core.GcsAnalyticsCoreOptions", false, loader);
                Class.forName("com.google.cloud.gcs.analyticscore.client.GcsFileSystemImpl", false, loader);
            } catch (ClassNotFoundException | LinkageError unavailable) {
                throw new IllegalArgumentException(
                        "GCS Analytics Core is unavailable. Disable gcs.analytics-core.enabled", unavailable);
            }
        }
        // An SDK user project cannot reproduce Hadoop's bucket-specific billing policies.
        if (!"DISABLED".equals(conf.getTrimmed("fs.gs.requester.pays.mode", "DISABLED"))) {
            throw new IllegalArgumentException("Cannot preserve Hadoop GCS Requester Pays setting in SDK ADC: "
                    + "fs.gs.requester.pays.mode");
        }
        // The Hadoop proxy applies to both ADC token acquisition and storage requests.
        if (!isEmpty(hadoopGcsProperty(conf, "proxy.address"))) {
            throw new IllegalArgumentException("Cannot preserve Hadoop GCS proxy setting in SDK ADC: "
                    + "fs.gs.proxy.address or google.cloud.proxy.address");
        }
        // The SDK's fixed header provider would omit Hadoop's request attribution.
        if (!conf.getPropsWithPrefix("fs.gs.storage.http.headers.").isEmpty()) {
            throw new IllegalArgumentException("Cannot preserve Hadoop GCS HTTP headers in SDK ADC: "
                    + "fs.gs.storage.http.headers.*");
        }
        // Equal ADC identities do not make client destinations equal. Validate after table/scope overrides.
        String host = effective.get(GCPProperties.GCS_SERVICE_HOST);
        boolean inheritedHost = host == null;
        String source = inheritedHost ? "fs.gs.storage.root.url" : GCPProperties.GCS_SERVICE_HOST;
        if (inheritedHost) {
            host = conf.get("fs.gs.storage.root.url", "https://storage.googleapis.com");
        }
        try {
            URI uri = URI.create(host.contains("://") ? host : "https://" + host);
            if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null
                    || !STORAGE_BASE_HOST.matcher(uri.getHost()).matches()
                    || (uri.getPort() != -1 && uri.getPort() != 443)
                    || uri.getRawUserInfo() != null || uri.getRawFragment() != null || uri.getRawQuery() != null
                    || (!uri.getRawPath().isEmpty() && !"/".equals(uri.getRawPath()))) {
                throw new IllegalArgumentException();
            }
            host = uri.toString();
            if (inheritedHost && host.endsWith("/")) {
                host = host.substring(0, host.length() - 1);
            }
        } catch (IllegalArgumentException invalidEndpoint) {
            throw new IllegalArgumentException("Invalid native GCS endpoint for SDK ADC: " + source);
        }
        effective.put(GCPProperties.GCS_SERVICE_HOST, host);

        String algorithm = conf.get("fs.gs.encryption.algorithm");
        // A credential provider can override both cleartext fields. Match the Hadoop client's effective values.
        String key = hadoopEncryptionPassword(conf, "key");
        String hash = hadoopEncryptionPassword(conf, "key.hash");
        if (algorithm == null && key == null && hash == null) {
            return null;
        }
        // Hadoop sends all three CSEK fields; the SDK derives algorithm/hash from a 256-bit key.
        // Reject incomplete or inconsistent settings instead of silently changing storage encryption.
        if (!"AES256".equals(algorithm)) {
            throw invalidEncryption("algorithm");
        }
        if (key == null) {
            throw invalidEncryption("key");
        }
        byte[] decoded = decodeKey(key, "fs.gs.encryption.key");
        String expectedHash;
        try {
            expectedHash = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(decoded));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is not available", unavailable);
        }
        if (!expectedHash.equals(hash)) {
            throw invalidEncryption("key.hash");
        }
        effective.putIfAbsent(GCPProperties.GCS_DECRYPTION_KEY, key);
        effective.putIfAbsent(GCPProperties.GCS_ENCRYPTION_KEY, key);
        return decoded;
    }

    private static String adcWriteError(Map<String, String> effective, byte[] hadoopKey, boolean hadoopCatalog) {
        // A valid read key can open older metadata even if the inherited write key has changed.
        byte[] readKey = sdkKey(effective, GCPProperties.GCS_DECRYPTION_KEY);
        byte[] writeKey;
        try {
            writeKey = sdkKey(effective, GCPProperties.GCS_ENCRYPTION_KEY);
        } catch (IllegalArgumentException invalidWriteKey) {
            return invalidWriteKey.getMessage();
        }
        // Hadoop rename uses its own key for the temporary object and the published metadata.
        if (hadoopCatalog && (!Arrays.equals(hadoopKey, writeKey) || !Arrays.equals(hadoopKey, readKey))) {
            return "gcs.encryption-key and gcs.decryption-key must match the Hadoop GCS key "
                    + "for Hadoop catalog metadata commits";
        }
        // A metastore can publish a new location before FileIO attempts to read it back.
        if (!Arrays.equals(writeKey, readKey)) {
            return "gcs.decryption-key must match gcs.encryption-key for metadata commits";
        }
        return null;
    }

    private static byte[] sdkKey(Map<String, String> effective, String option) {
        String key = effective.get(option);
        if (key == null) {
            return null;
        }
        return decodeKey(key, option);
    }

    private static byte[] decodeKey(String key, String option) {
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(key);
        } catch (IllegalArgumentException invalidKey) {
            throw new IllegalArgumentException("Cannot preserve Hadoop GCS encryption setting: " + option);
        }
        if (decoded.length != 32) {
            throw new IllegalArgumentException("Cannot preserve Hadoop GCS encryption setting: " + option);
        }
        return decoded;
    }

    private static String hadoopEncryptionPassword(Configuration conf, String suffix) {
        try {
            char[] value = conf.getPassword("fs.gs.encryption." + suffix);
            return value == null ? null : new String(value);
        } catch (IOException unreadable) {
            throw invalidEncryption(suffix);
        }
    }

    private static IllegalArgumentException invalidEncryption(String suffix) {
        return new IllegalArgumentException(
                "Cannot preserve Hadoop GCS encryption setting: fs.gs.encryption." + suffix);
    }

    @Override
    public OutputFile newOutputFile(String location) {
        return resolve(location, true).newOutputFile(location);
    }

    @Override
    DelegateFileIO io(String location) {
        return resolve(location, false);
    }

    private DelegateFileIO resolve(String location, boolean forWrite) {
        while (true) {
            String prefix;
            Object load;
            Map<String, String> effective;
            Configuration conf;
            boolean hadoopCatalog;
            synchronized (this) {
                if (closed) {
                    throw new IllegalStateException("FileIO is closed");
                }
                if (!GCS_FILE_IO_IMPL.equals(implFromLocation(location))) {
                    return super.io(location);
                }
                StorageCredential matching = matchingCredential(location);
                prefix = matching == null ? "" : matching.prefix();
                if (scopedIos == null) {
                    scopedIos = new HashMap<>();
                }
                DelegateFileIO cached = scopedIos.get(prefix);
                if (cached != null) {
                    if (forWrite && adcWriteErrors != null && adcWriteErrors.containsKey(prefix)) {
                        throw new IllegalArgumentException(adcWriteErrors.get(prefix));
                    }
                    return cached;
                }
                effective = effectiveProperties(matching == null ? Collections.emptyMap() : matching.config());
                if (!hasHadoopGcsConfiguration() || hasSdkIdentity(effective)) {
                    DelegateFileIO delegate = newSdkDelegate(effective, prefix,
                            matching != null && matching.config().containsKey(GCPProperties.GCS_OAUTH2_TOKEN));
                    scopedIos.put(prefix, delegate);
                    return delegate;
                }
                conf = getConf();
                hadoopCatalog = isHadoopCatalog();
                if (adcLoads == null) {
                    adcLoads = new HashMap<>();
                }
                load = adcLoads.computeIfAbsent(prefix, ignored -> new Object());
            }

            // A remote credential store can stall. Only callers loading this prefix should wait for it.
            synchronized (load) {
                synchronized (this) {
                    if (adcLoads == null || adcLoads.get(prefix) != load) {
                        continue;
                    }
                }
                byte[] hadoopKey = preserveOperatorAdcStorage(conf, effective);
                String writeError = adcWriteError(effective, hadoopKey, hadoopCatalog);
                synchronized (this) {
                    // Close, reinitialization or credential replacement invalidates the pending load.
                    if (adcLoads == null || !adcLoads.remove(prefix, load)) {
                        continue;
                    }
                    if (forWrite && writeError != null) {
                        throw new IllegalArgumentException(writeError);
                    }
                    DelegateFileIO delegate = effective.get(GCPProperties.GCS_USER_PROJECT) != null
                            ? new RequesterPaysGcsFileIO(effective) : newSdkDelegate(effective, prefix, false);
                    // Cache only the diagnostic with this scope, never another copy of its keys.
                    if (writeError != null) {
                        if (adcWriteErrors == null) {
                            adcWriteErrors = new HashMap<>();
                        }
                        adcWriteErrors.put(prefix, writeError);
                    }
                    scopedIos.put(prefix, delegate);
                    return delegate;
                }
            }
        }
    }

    private DelegateFileIO newSdkDelegate(Map<String, String> effective, String prefix, boolean scopedToken) {
        // Options-only scopes inherit the table token's SDK refresh policy, not an exact-prefix policy.
        if (scopedToken
                && effective.get(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT) != null
                && Boolean.parseBoolean(effective.getOrDefault(
                        GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "true"))) {
            // SDK refresh expects one GCS scope and never rebuilds its existing clients after vending more.
            return new PrefixAwareGcsFileIO(effective, prefix);
        }
        // The delegate already has the selected scope merged in. Passing the raw scope again could
        // overwrite the validated host or schedule an SDK refresh from an expiry without a token.
        return (DelegateFileIO) CatalogUtil.loadFileIO(GCS_FILE_IO_IMPL, effective, getConf(),
                Collections.emptyList());
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            RuntimeException failure = null;
            try {
                closeScopedIos();
            } catch (RuntimeException closeFailure) {
                failure = closeFailure;
                throw closeFailure;
            } finally {
                // Parent delegates must still close if a scoped delegate throws an Error.
                try {
                    super.close();
                } catch (RuntimeException closeFailure) {
                    if (failure == null) {
                        throw closeFailure;
                    }
                    failure.addSuppressed(closeFailure);
                }
            }
        }
    }
}
