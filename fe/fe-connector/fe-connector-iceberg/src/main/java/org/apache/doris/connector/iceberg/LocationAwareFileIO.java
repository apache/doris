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

import org.apache.doris.connector.metastore.spi.MetaStoreParseUtils;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ResolvedStorage;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.ResolvingFileIO;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Default Iceberg input readers for catalogs with several static object stores. */
public final class LocationAwareFileIO extends HadoopFileIO {
    transient StorageConfiguration storage;

    static Configuration configure(String flavor, Map<String, String> options, Configuration conf,
            ConnectorStorageContext storage, Map<String, String> translated, Map<String, String> raw) {
        if (!storage.hasMultipleObjectStores() || options.containsKey(CatalogProperties.FILE_IO_IMPL)) {
            return conf;
        }
        boolean rest = IcebergCatalogProperties.TYPE_REST.equals(flavor);
        if (rest && IcebergScanPlanProvider.restVendedCredentialsEnabled(raw)) {
            return conf;
        }
        // Glue, DLF and S3 Tables have dedicated SDK clients and their own FileIO defaults.
        if (!rest && !IcebergCatalogProperties.TYPE_HMS.equals(flavor)
                && !IcebergCatalogProperties.TYPE_HADOOP.equals(flavor)
                && !IcebergCatalogProperties.TYPE_JDBC.equals(flavor)) {
            return conf;
        }
        options.put(CatalogProperties.FILE_IO_IMPL, (rest ? Rest.class : LocationAwareFileIO.class).getName());
        return new StorageConfiguration(conf, storage, translated, raw);
    }

    // CatalogUtil configures the reader before opening metadata. Keep the callback out of
    // Hadoop's string properties and out of serialized tasks. Cache only by provider, never by path.
    static final class StorageConfiguration extends Configuration {
        private final ConnectorStorageContext storage;
        private final Map<String, String> translated;
        private final Map<String, String> raw;
        private final Map<String, Configuration> configurations = new ConcurrentHashMap<>();

        StorageConfiguration(Configuration conf, ConnectorStorageContext storage,
                Map<String, String> translated, Map<String, String> raw) {
            super(conf);
            this.storage = storage;
            this.translated = translated;
            this.raw = raw;
        }

        Configuration forInput(String path) {
            ResolvedStorage binding = storage.resolveStorage(path).orElseThrow();
            return configurations.computeIfAbsent(binding.getStorageId(), ignored -> {
                Configuration scoped = new Configuration(this);
                translated.keySet().forEach(scoped::unset);
                MetaStoreParseUtils.applyStorageConfig(binding.getHadoopProperties(), raw, scoped::set);
                return scoped;
            });
        }
    }

    @Override
    public void setConf(Configuration conf) {
        super.setConf(conf);
        if (conf instanceof StorageConfiguration) {
            storage = (StorageConfiguration) conf;
        }
    }

    @Override
    public InputFile newInputFile(String path) {
        return HadoopInputFile.fromLocation(path, storage.forInput(path));
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return HadoopInputFile.fromLocation(path, length, storage.forInput(path));
    }

    /** Keep the REST SDK's credential-aware delegate for server-provided credentials and writes. */
    public static final class Rest extends ResolvingFileIO {
        private transient StorageConfiguration storage;

        @Override
        public void setConf(Configuration conf) {
            super.setConf(conf);
            storage = (StorageConfiguration) conf;
        }

        @Override
        public InputFile newInputFile(String path) {
            return credentials().isEmpty() ? HadoopInputFile.fromLocation(path, storage.forInput(path))
                    : super.newInputFile(path);
        }

        @Override
        public InputFile newInputFile(String path, long length) {
            return credentials().isEmpty() ? HadoopInputFile.fromLocation(path, length, storage.forInput(path))
                    : super.newInputFile(path, length);
        }
    }
}
