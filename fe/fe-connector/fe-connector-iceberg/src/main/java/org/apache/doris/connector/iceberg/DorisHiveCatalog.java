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
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/** Owns and closes the shared FileIO created by one Iceberg HiveCatalog generation. */
public class DorisHiveCatalog extends HiveCatalog {
    private final AtomicBoolean closed = new AtomicBoolean();
    private FileIO ownedFileIO;

    static Catalog build(String name, Map<String, String> options, Configuration conf,
            ConnectorStorageContext storage, Map<String, String> translated, Map<String, String> raw) {
        // HiveCatalog opens metadata_location before a Table exists. Keep any explicit FileIO,
        // including the native GCS resolver, and change only the default Hadoop reader.
        if (!storage.hasMultipleObjectStores() || options.containsKey(CatalogProperties.FILE_IO_IMPL)) {
            return CatalogUtil.buildIcebergCatalog(name, options, conf);
        }
        Map<String, String> scopedOptions = new HashMap<>(options);
        scopedOptions.put(CatalogProperties.FILE_IO_IMPL, LocationAwareFileIO.class.getName());
        DorisHiveCatalog catalog = (DorisHiveCatalog) CatalogUtil.buildIcebergCatalog(name, scopedOptions, conf);
        Map<String, Configuration> configurations = new ConcurrentHashMap<>();
        ((LocationAwareFileIO) catalog.ownedFileIO).resolve = path -> {
            ResolvedStorage binding = storage.resolveStorage(path).orElseThrow();
            return configurations.computeIfAbsent(binding.getStorageId(), ignored -> {
                Configuration scoped = new Configuration(conf);
                translated.keySet().forEach(scoped::unset);
                MetaStoreParseUtils.applyStorageConfig(binding.getHadoopProperties(), raw, scoped::set);
                return scoped;
            });
        };
        return catalog;
    }

    /** Loaded by Iceberg via io-impl. The resolver belongs to this FE catalog, never to a JNI task. */
    public static final class LocationAwareFileIO extends HadoopFileIO {
        private transient Function<String, Configuration> resolve;

        @Override
        public InputFile newInputFile(String path) {
            return HadoopInputFile.fromLocation(path, resolve.apply(path));
        }

        @Override
        public InputFile newInputFile(String path, long length) {
            return HadoopInputFile.fromLocation(path, length, resolve.apply(path));
        }
    }

    @Override
    public void initialize(String name, Map<String, String> properties) {
        try {
            super.initialize(name, properties);
            ownedFileIO = extractFileIO();
        } catch (RuntimeException | Error failure) {
            closePartiallyInitializedFileIO(failure);
            throw failure;
        }
    }

    // HiveCatalog creates the FileIO before the client pool and the metrics reporter, and only the group it builds
    // after them closes the FileIO, so when one of those fails, nothing else closes it.
    private void closePartiallyInitializedFileIO(Throwable initializationFailure) {
        try {
            FileIO fileIO = extractFileIO();
            // null when loading the FileIO itself failed
            if (fileIO != null) {
                fileIO.close();
            }
        } catch (Throwable closeFailure) {
            initializationFailure.addSuppressed(closeFailure);
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        IOException closeFailure = null;
        try {
            super.close();
        } catch (IOException e) {
            closeFailure = e;
        }
        try {
            if (ownedFileIO != null) {
                ownedFileIO.close();
            }
        } catch (RuntimeException e) {
            if (closeFailure != null) {
                closeFailure.addSuppressed(e);
            } else {
                throw e;
            }
        } finally {
            ownedFileIO = null;
        }
        if (closeFailure != null) {
            throw closeFailure;
        }
    }

    private FileIO extractFileIO() {
        try {
            Field fileIOField = HiveCatalog.class.getDeclaredField("fileIO");
            fileIOField.setAccessible(true);
            return (FileIO) fileIOField.get(this);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Failed to capture Iceberg HiveCatalog FileIO ownership", e);
        }
    }
}
