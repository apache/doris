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

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.FileIO;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** Owns and closes the shared FileIO created by one Iceberg HiveCatalog generation. */
public class DorisHiveCatalog extends HiveCatalog {
    private final AtomicBoolean closed = new AtomicBoolean();
    private FileIO ownedFileIO;

    static Catalog build(String name, Map<String, String> options, Configuration conf) {
        DorisHiveCatalog catalog = (DorisHiveCatalog) CatalogUtil.buildIcebergCatalog(name, options, conf);
        // HiveCatalog.setConf copies the Configuration, losing the FE-only resolver. Reattach it
        // to the owned reader before publishing the catalog. Keep Hive's own configuration intact.
        if (conf instanceof LocationAwareFileIO.StorageConfiguration) {
            ((LocationAwareFileIO) catalog.ownedFileIO).storage = (LocationAwareFileIO.StorageConfiguration) conf;
        }
        return catalog;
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
