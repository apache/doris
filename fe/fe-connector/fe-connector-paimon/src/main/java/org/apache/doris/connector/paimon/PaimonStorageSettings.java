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

package org.apache.doris.connector.paimon;

import org.apache.doris.filesystem.properties.StorageProperties;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.Path;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.Table;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.endpoints.S3EndpointProvider;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The storage settings with which BE opens the files of a Paimon table.
 *
 * <p>FE opens them with a Hadoop configuration, in which the Hadoop keys of the catalog and site files override the
 * typed storage properties. BE only knows the typed ones, so the S3A settings of FE are translated for it. Otherwise
 * FE and BE could use different servers.
 */
final class PaimonStorageSettings {
    private static final String S3A_PREFIX = "fs.s3a.";
    private static final String S3A_BUCKET_PREFIX = "fs.s3a.bucket.";
    private static final String S3A_FILE_SYSTEM = "org.apache.hadoop.fs.s3a.S3AFileSystem";
    private static final String[] HADOOP_DEFAULTS = {"core-default.xml"};
    /** The end of an endpoint for one region of AWS, such as s3.eu-west-1.amazonaws.com. */
    private static final Pattern AWS_ENDPOINT =
            Pattern.compile("[./-]([a-z]{2}(-[a-z]+)+-\\d+)(\\.vpce)?\\.amazonaws\\.com");
    private static final String SSL = "connection.ssl.enabled";
    private static final String FIPS = "endpoint.fips";
    private static final String PROVIDER_MAPPING = "aws.credentials.provider.mapping";
    private static final String STATIC_KEYS = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider";
    private static final String TEMPORARY_KEYS = "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider";
    /** The S3A settings that have another name in BE. */
    private static final Map<String, String> BACKEND_NAMES = Map.of(
            "endpoint", "AWS_ENDPOINT", "endpoint.region", "AWS_REGION", "path.style.access", "use_path_style",
            "access.key", "AWS_ACCESS_KEY", "secret.key", "AWS_SECRET_KEY", "session.token", "AWS_TOKEN");

    private PaimonStorageSettings() {
    }

    /** Returns where the files of a table are, or null for a table without files of its own. */
    static Path location(Table table) {
        if (table instanceof FileStoreTable) {
            return ((FileStoreTable) table).location();
        }
        return table instanceof FormatTable ? new Path(((FormatTable) table).location()) : null;
    }

    /** Returns the properties with which BE opens the files of a table under {@code path}. */
    static Map<String, String> backendProperties(List<StorageProperties> storages, Table table, Path path) {
        Map<String, String> properties = new HashMap<>();
        for (StorageProperties storage : storages) {
            storage.toBackendProperties().ifPresent(backend -> properties.putAll(backend.toMap()));
        }
        Configuration conf = hadoopConf(table);
        if (usesS3a(conf, path)) {
            // S3A prefers fs.s3a.bucket.<bucket>.<name> to fs.s3a.<name>.
            translate(conf, List.of(S3A_BUCKET_PREFIX + path.toUri().getAuthority() + ".", S3A_PREFIX), properties);
        }
        return properties;
    }

    /** Translates the storage options of a catalog for the writers in BE. */
    static Map<String, String> writerOptions(FileStoreTable table, Map<String, String> catalogOptions) {
        Map<String, String> options = new LinkedHashMap<>(catalogOptions);
        Configuration conf = hadoopConf(table);
        if (usesS3a(conf, table.location())) {
            translate(conf, List.of(S3A_PREFIX), options);
            // The Java writer uses S3A as FE does, so it gets the settings of FE, also those of other buckets.
            conf.getPropsWithPrefix(S3A_PREFIX).forEach((name, value) -> {
                boolean known = BACKEND_NAMES.containsKey(name) || Set.of(SSL, FIPS, PROVIDER_MAPPING).contains(name)
                        || name.startsWith("bucket.");
                // If FE has no endpoint, the writer keeps its own, and S3A only accepts this flag for a few of them.
                boolean refused = name.endsWith(FIPS) && conf.get(S3A_PREFIX + "endpoint") == null;
                if (known && !refused && !isHadoopDefault(conf, S3A_PREFIX + name)) {
                    options.put(S3A_PREFIX + name, value);
                }
            });
        }
        return options;
    }

    /** Returns the configuration with which FE opens the files of a table, or null if other settings apply. */
    private static Configuration hadoopConf(Table table) {
        CatalogContext context = null;
        if (table instanceof FileStoreTable) {
            context = ((FileStoreTable) table).catalogEnvironment().catalogContext();
        } else if (table instanceof FormatTable) {
            context = ((FormatTable) table).catalogContext();
        }
        // The data token of a REST catalog brings its own settings.
        return context == null || context.options().get(RESTTokenFileIO.DATA_TOKEN_ENABLED)
                ? null : context.hadoopConf();
    }

    private static boolean usesS3a(Configuration conf, Path path) {
        return conf != null && path != null
                && S3A_FILE_SYSTEM.equals(conf.get("fs." + path.toUri().getScheme() + ".impl"));
    }

    /** Returns whether single buckets have settings of their own, so that no set of properties fits all of them. */
    static boolean bucketsDiffer(Table table) {
        Configuration conf = hadoopConf(table);
        return conf != null && !conf.getPropsWithPrefix(S3A_BUCKET_PREFIX).isEmpty();
    }

    /** A default of the Hadoop library does not replace a typed property. The source of a site file is its path. */
    private static boolean isHadoopDefault(Configuration conf, String key) {
        return Arrays.equals(HADOOP_DEFAULTS, conf.getPropertySources(key));
    }

    /** Replaces typed properties with the S3A settings of {@code conf}, where the first prefix wins. */
    private static void translate(Configuration conf, List<String> prefixes, Map<String, String> properties) {
        UnaryOperator<String> s3a = name -> prefixes.stream().map(prefix -> prefix + name)
                .filter(key -> conf.get(key) != null && !isHadoopDefault(conf, key))
                .findFirst().map(conf::getTrimmed).orElse(null);
        Map<String, String> typed = new HashMap<>(properties);
        translateServer(s3a, properties);
        String pathStyle = s3a.apply("path.style.access");
        if (pathStyle != null && !pathStyle.equalsIgnoreCase(properties.get("use_path_style"))) {
            // S3A takes everything but true for false, while BE rejects other values.
            properties.put("use_path_style", String.valueOf(Boolean.parseBoolean(pathStyle)));
        }

        translateKeys(conf, s3a, properties);
        // The Rust library accepts both names of a setting, so both need the same value.
        BACKEND_NAMES.forEach((name, backendName) -> {
            String value = properties.get(backendName);
            // FE does not read the S3A names in a REST catalog, so there they stay unless FE has another value.
            if (s3a.apply(name) != null || !Objects.equals(value, typed.get(backendName))) {
                properties.computeIfPresent(S3A_PREFIX + name, (key, old) -> value);
            }
        });
    }

    /** Passes endpoint and region on, unless S3A has the typed ones. */
    private static void translateServer(UnaryOperator<String> s3a, Map<String, String> properties) {
        String endpoint = s3a.apply("endpoint");
        String region = s3a.apply("endpoint.region");
        String ssl = s3a.apply(SSL);
        boolean fips = "true".equalsIgnoreCase(s3a.apply(FIPS));
        // A region belongs to its endpoint, so it does not count alone.
        if (endpoint == null || (ssl == null && !fips && endpoint.equals(properties.get("AWS_ENDPOINT"))
                && Objects.equals(region, properties.get("AWS_REGION")))) {
            return;
        }
        // S3A corrects a wrong region itself, BE does not. The name of an AWS endpoint has the right one.
        Matcher awsEndpoint = AWS_ENDPOINT.matcher(endpoint);
        region = awsEndpoint.find() ? awsEndpoint.group(1) : region;
        if (StringUtils.isNotEmpty(region)) {
            properties.put("AWS_REGION", region);
        }
        if (endpoint.isEmpty() || endpoint.endsWith("s3.amazonaws.com")) {
            // S3A leaves the server to the AWS library here, which takes the one of the region.
            Region awsRegion = Region.of(StringUtils.defaultIfEmpty(properties.get("AWS_REGION"), "us-east-1"));
            endpoint = S3EndpointProvider.defaultProvider().resolveEndpoint(
                    server -> server.region(awsRegion).useFips(fips)).join().url().toString();
        } else if (!endpoint.contains("://")) {
            // This flag decides about the protocol in S3A, and a configuration item in BE.
            endpoint = ("false".equalsIgnoreCase(ssl) ? "http://" : "https://") + endpoint;
        }
        properties.put("AWS_ENDPOINT", endpoint);
    }

    /** Passes the keys on that S3A finds in its settings. With any other identity, BE keeps the typed one. */
    private static void translateKeys(Configuration conf, UnaryOperator<String> s3a, Map<String, String> properties) {
        if (StringUtils.isNotBlank(conf.get("hadoop.security.credential.provider.path"))
                || StringUtils.isNotBlank(s3a.apply("security.credential.provider.path"))) {
            // The keys in a credential file win, but it takes too long to read them for every scan.
            return;
        }
        // S3A prefers fs.s3a.bucket.<bucket>.fs.s3a.<name> to the shorter names of a key.
        UnaryOperator<String> key = name -> StringUtils.defaultIfEmpty(s3a.apply(S3A_PREFIX + name), s3a.apply(name));
        String accessKey = key.apply("access.key");
        String secretKey = key.apply("secret.key");
        String token = key.apply("session.token");
        // The first provider that finds its keys wins. By default, S3A starts with these two.
        String providers = Objects.requireNonNullElse(
                s3a.apply("aws.credentials.provider"), TEMPORARY_KEYS + "," + STATIC_KEYS);
        // S3A replaces a provider that has an entry here.
        Map<String, String> replacements = org.apache.hadoop.util.StringUtils.getTrimmedStringCollectionSplitByEquals(
                s3a.apply(PROVIDER_MAPPING));
        String provider = Arrays.stream(StringUtils.split(providers, ", \t\r\n"))
                .map(name -> replacements.getOrDefault(name, name))
                .filter(name -> !name.equals(TEMPORARY_KEYS) || StringUtils.isNotEmpty(token)).findFirst().orElse("");
        boolean usesToken = provider.equals(TEMPORARY_KEYS);
        if (StringUtils.isAnyEmpty(accessKey, secretKey) || !(usesToken || provider.equals(STATIC_KEYS))) {
            return;
        }
        boolean sameKeys = accessKey.equals(properties.get("AWS_ACCESS_KEY"))
                && secretKey.equals(properties.get("AWS_SECRET_KEY"));
        properties.put("AWS_ACCESS_KEY", accessKey);
        properties.put("AWS_SECRET_KEY", secretKey);
        // A typed token belongs to the typed keys.
        if (usesToken) {
            properties.put("AWS_TOKEN", token);
        } else if (!sameKeys || "".equals(token)) {
            properties.remove("AWS_TOKEN");
        }
    }
}
