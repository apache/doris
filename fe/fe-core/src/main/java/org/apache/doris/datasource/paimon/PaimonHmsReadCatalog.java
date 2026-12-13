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

package org.apache.doris.datasource.paimon;

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.security.authentication.HadoopAuthenticator;
import org.apache.doris.common.security.authentication.HadoopExecutionAuthenticator;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.property.metastore.AbstractHiveProperties;
import org.apache.doris.datasource.property.metastore.HMSBaseProperties;
import org.apache.doris.datasource.property.metastore.HiveHMSProperties;
import org.apache.doris.datasource.property.storage.HdfsProperties;
import org.apache.doris.datasource.property.storage.StorageProperties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.hive.HiveCatalog;
import org.apache.paimon.hive.HiveCatalogOptions;
import org.apache.paimon.hive.pool.DorisPaimonHivePool;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import java.io.IOException;
import java.util.UUID;

public final class PaimonHmsReadCatalog extends HiveCatalog {
    private static final String CLIENT_GENERATION = "doris.paimon.hms.client-generation";

    private final HadoopAuthenticator storageAuthenticator;
    private final DorisPaimonHivePool hivePool;

    private PaimonHmsReadCatalog(FileIO io, HiveConf hiveConf, CatalogContext context, String warehouse,
            HadoopAuthenticator storageAuthenticator) {
        super(io, hiveConf, context.options().get(HiveCatalogOptions.METASTORE_CLIENT_CLASS), context, warehouse);
        this.storageAuthenticator = storageAuthenticator;
        this.hivePool = new DorisPaimonHivePool(hiveConf, context.options());
    }

    public static PaimonHmsReadCatalog create(AbstractHiveProperties hmsProperties,
            CatalogProperty catalogProperty) throws IOException {
        if (!(hmsProperties instanceof HiveHMSProperties)) {
            throw new IllegalArgumentException("Reading Paimon tables requires a Hive Metastore thrift endpoint");
        }
        Configuration conf = new Configuration(hmsProperties.getHiveConf());
        Options options = new Options();
        catalogProperty.getHadoopProperties().forEach((key, value) -> {
            conf.set(key, value);
            if (key.startsWith("fs.s3a.")) {
                options.set(key, value);
            }
        });
        String warehouse = catalogProperty.getProperties().get("warehouse");
        if (warehouse != null) {
            options.set(CatalogOptions.WAREHOUSE, warehouse);
        }
        options.set(CatalogOptions.METASTORE, HiveCatalogOptions.IDENTIFIER);
        options.set(CatalogOptions.URI, hmsProperties.getHiveConf().get(HMSBaseProperties.HIVE_METASTORE_URIS));
        options.set(HiveCatalogOptions.LOCATION_IN_PROPERTIES,
                Boolean.parseBoolean(catalogProperty.getProperties().get("location-in-properties")));
        // The Doris cache owns REFRESH and snapshot generations for this catalog. A raw HiveCatalog
        // loads the current table on each Doris cache miss without a second SDK table cache.
        HdfsProperties hdfs = (HdfsProperties) catalogProperty.getStoragePropertiesMap()
                .get(StorageProperties.Type.HDFS);
        return create(options, hmsProperties.getHiveConf(), conf,
                hdfs == null ? null : hdfs.getHadoopAuthenticator());
    }

    public static PaimonHmsReadCatalog create(Options options, HiveConf metastoreConf, Configuration storageConf,
            HadoopAuthenticator storageAuthenticator) throws IOException {
        // A distinct key lets the Doris runtime retire its SDK pool without affecting other catalogs.
        options.set(HiveCatalogOptions.CLIENT_POOL_CACHE_KEYS, "ugi,conf:" + CLIENT_GENERATION);
        HiveConf hiveConf = HiveCatalog.createHiveConf(CatalogContext.create(options, metastoreConf));
        hiveConf.set(CLIENT_GENERATION, UUID.randomUUID().toString());
        CatalogContext context = CatalogContext.create(options, storageConf);
        String warehouse = options.get(CatalogOptions.WAREHOUSE);
        if (warehouse == null) {
            warehouse = hiveConf.getVar(HiveConf.ConfVars.METASTOREWAREHOUSE);
        }
        // The writable SDK factory creates the warehouse. Metadata lookup needs only its location.
        Path path = new Path(warehouse);
        Path ioPath = path.toUri().getScheme() == null ? new Path(FileSystem.getDefaultUri(storageConf)) : path;
        // FileIO.get probes Hadoop paths eagerly. HDFS access belongs to the storage identity,
        // which may have different permissions from the HMS identity initializing this catalog.
        FileIO fileIO = storageAuthenticator != null && isHdfsPath(ioPath)
                ? new StorageFileIO(ioPath, context, storageAuthenticator) : FileIO.get(ioPath, context);
        return new PaimonHmsReadCatalog(fileIO, hiveConf, context, path.toString(), storageAuthenticator);
    }

    @Override
    public void close() {
        hivePool.close();
    }

    private static boolean isHdfsPath(Path path) {
        String scheme = path.toUri().getScheme();
        return scheme != null
                && LocationPath.fromSchemaWithContext(path.toString(), scheme) == StorageProperties.Type.HDFS;
    }

    @Override
    protected FileIO fileIO(Path path) {
        if (storageAuthenticator != null && isHdfsPath(path)) {
            return new StorageFileIO(path, context, storageAuthenticator);
        }
        return super.fileIO(path);
    }

    static ExecutionAuthenticator fileAuthenticator(Table table, ExecutionAuthenticator fallback) {
        if (table instanceof FileStoreTable) {
            FileIO io = ((FileStoreTable) table).fileIO();
            if (io instanceof StorageFileIO) {
                return new HadoopExecutionAuthenticator(((StorageFileIO) io).authenticator);
            }
        }
        return fallback;
    }

    private static final class StorageFileIO extends HadoopFileIO {
        private final transient HadoopAuthenticator authenticator;
        private final Path tablePath;
        private final transient CatalogContext context;

        private StorageFileIO(Path path, CatalogContext context, HadoopAuthenticator authenticator) {
            super(path);
            this.authenticator = authenticator;
            this.tablePath = path;
            this.context = context;
            configure(context);
        }

        @Override
        protected FileSystem createFileSystem(org.apache.hadoop.fs.Path path) throws IOException {
            // Schema loading interleaves filesystem calls with HMS RPCs on the metastore thread.
            return authenticator.doAs(() -> super.createFileSystem(path));
        }

        // HadoopFileIO caches the filesystem, so later metadata reads may never call createFileSystem.
        // Refresh the shared UGI before each read that can open a new HDFS connection.
        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            authenticator.getUGI();
            return super.newInputStream(path);
        }

        @Override
        public FileStatus getFileStatus(Path path) throws IOException {
            authenticator.getUGI();
            return super.getFileStatus(path);
        }

        @Override
        public FileStatus[] listStatus(Path path) throws IOException {
            authenticator.getUGI();
            return super.listStatus(path);
        }

        @Override
        public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive) throws IOException {
            authenticator.getUGI();
            return super.listFilesIterative(path, recursive);
        }

        @Override
        public boolean exists(Path path) throws IOException {
            authenticator.getUGI();
            return super.exists(path);
        }

        private Object writeReplace() {
            // BE initializes its own authenticated filesystem. Its classpath contains the SDK only.
            HadoopFileIO backendIO = new HadoopFileIO(tablePath);
            backendIO.configure(context);
            return backendIO;
        }
    }
}
