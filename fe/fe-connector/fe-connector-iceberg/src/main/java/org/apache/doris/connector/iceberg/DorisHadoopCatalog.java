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

import org.apache.hadoop.fs.Path;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.LockManager;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopTableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.util.LockManagers;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Serialize Hadoop metadata publication across codecs for all writers using this catalog. */
public final class DorisHadoopCatalog extends HadoopCatalog {
    private static final Logger LOG = LogManager.getLogger(DorisHadoopCatalog.class);

    private LockManager locks;

    @Override
    public void initialize(String name, Map<String, String> properties) {
        // Our table operations own the configured manager. Avoid opening a second distributed client.
        Map<String, String> catalogProperties = new HashMap<>(properties);
        catalogProperties.remove(CatalogProperties.LOCK_IMPL);
        super.initialize(name, catalogProperties);
        try {
            locks = LockManagers.from(properties);
        } catch (RuntimeException e) {
            try {
                super.close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    @Override
    protected TableOperations newTableOps(TableIdentifier id) {
        FileIO io = super.newTableOps(id).io();
        return new HadoopTableOperations(new Path(defaultWarehouseLocation(id)), io, getConf(), locks) {
            @Override
            public void commit(TableMetadata base, TableMetadata metadata) {
                // Iceberg locks only the final filename. Two codecs can publish the same version
                // under different names. Refresh all codecs under the same lock through the rename.
                String key = metadataFileLocation("version-hint.text");
                String owner = UUID.randomUUID().toString();
                if (!locks.acquire(key, owner)) {
                    throw new CommitFailedException("Cannot lock Hadoop metadata for %s", id);
                }
                try {
                    if (base != refresh()) {
                        throw new CommitFailedException("Hadoop metadata advanced for %s", id);
                    }
                    super.commit(base, metadata);
                } finally {
                    // A failed unlock must not turn a published commit into a retryable write.
                    try {
                        if (!locks.release(key, owner)) {
                            LOG.warn("Could not release Hadoop metadata lock for {}", id);
                        }
                    } catch (RuntimeException e) {
                        LOG.warn("Failed to release Hadoop metadata lock for {}", id, e);
                    }
                }
            }
        };
    }

    @Override
    public void close() throws IOException {
        try {
            if (locks != null && locks != LockManagers.defaultLockManager()) {
                locks.close();
            }
        } catch (Exception e) {
            throw new IOException("Failed to close Hadoop metadata lock manager", e);
        } finally {
            super.close();
        }
    }
}
