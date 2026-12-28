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

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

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
            String bucketPrefix = S3A_BUCKET_PREFIX + path.toUri().getAuthority() + ".";
            translate(name -> conf.get(bucketPrefix + name, conf.get(S3A_PREFIX + name)), properties);
        }
        return properties;
    }

    /** Translates the storage options of a catalog for the writers in BE. */
    static Map<String, String> writerOptions(FileStoreTable table, Map<String, String> catalogOptions) {
        Map<String, String> options = new LinkedHashMap<>(catalogOptions);
        Configuration conf = hadoopConf(table);
        if (usesS3a(conf, table.location())) {
            translate(name -> conf.get(S3A_PREFIX + name), options);
            // The S3 libraries of the writers accept both names of a setting, so both need the same value.
            BACKEND_NAMES.forEach((name, backendName) ->
                    options.computeIfPresent(S3A_PREFIX + name, (key, value) -> options.get(backendName)));
            // The library of the Java writer applies the settings of each bucket itself.
            conf.getPropsWithPrefix(S3A_BUCKET_PREFIX)
                    .forEach((name, value) -> options.put(S3A_BUCKET_PREFIX + name, value));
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

    /** Replaces typed properties with the S3A settings that {@code conf} returns for their names. */
    private static void translate(UnaryOperator<String> conf, Map<String, String> properties) {
        UnaryOperator<String> s3a = name -> StringUtils.trim(conf.apply(name));
        String endpoint = s3a.apply("endpoint");
        if (endpoint != null) {
            // For an endpoint without a protocol, this flag decides in S3A, and a configuration item in BE.
            boolean http = "false".equalsIgnoreCase(s3a.apply("connection.ssl.enabled"))
                    && !endpoint.isEmpty() && !endpoint.contains("://");
            set(properties, "AWS_ENDPOINT", http ? "http://" + endpoint : endpoint);
        }
        String region = s3a.apply("endpoint.region");
        if (StringUtils.isNotEmpty(region)) {
            properties.put("AWS_REGION", region);
        }
        String pathStyle = s3a.apply("path.style.access");
        if (pathStyle != null && !pathStyle.equalsIgnoreCase(properties.get("use_path_style"))) {
            // S3A takes everything but true for false, while BE rejects other values.
            properties.put("use_path_style", String.valueOf(Boolean.parseBoolean(pathStyle)));
        }

        String provider = StringUtils.defaultString(s3a.apply("aws.credentials.provider"));
        boolean usesToken = provider.isEmpty() || provider.contains("TemporaryAWSCredentialsProvider");
        String accessKey = s3a.apply("access.key");
        String secretKey = s3a.apply("secret.key");
        if (StringUtils.isAnyEmpty(accessKey, secretKey)
                || !(usesToken || provider.contains("SimpleAWSCredentialsProvider"))) {
            // S3A does not use these keys, so BE keeps the typed identity.
            return;
        }
        boolean sameKeys = accessKey.equals(properties.get("AWS_ACCESS_KEY"))
                && secretKey.equals(properties.get("AWS_SECRET_KEY"));
        properties.put("AWS_ACCESS_KEY", accessKey);
        properties.put("AWS_SECRET_KEY", secretKey);
        String token = usesToken ? s3a.apply("session.token") : null;
        // A typed token belongs to the typed keys.
        if (!sameKeys || StringUtils.isNotEmpty(token)) {
            set(properties, "AWS_TOKEN", token);
        }
    }

    private static void set(Map<String, String> properties, String name, String value) {
        if (StringUtils.isEmpty(value)) {
            properties.remove(name);
        } else {
            properties.put(name, value);
        }
    }
}
