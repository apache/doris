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

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.exceptions.ValidationException;

/** Read admission requires verified execution; native writes remain restricted to plaintext targets. */
final class IcebergEncryptionRead {
    private IcebergEncryptionRead() {
    }

    private static TableMetadata readMetadata(Table table) {
        if (table instanceof IcebergServerPlannedReadView) {
            return ((IcebergServerPlannedReadView) table).metadata();
        }
        return table instanceof HasTableOperations ? ((HasTableOperations) table).operations().current() : null;
    }

    static boolean isEncrypted(Table table) {
        if (hasEncryptionMetadata(table)) {
            return true;
        }
        EncryptionManager manager = table.encryption();
        return manager != null && !(manager instanceof PlaintextEncryptionManager);
    }

    static void checkWrite(Table table) {
        checkWrite(isEncrypted(table));
    }

    static void checkWrite(TableMetadata metadata) {
        if (hasEncryptionMetadata(metadata)) {
            // SDK retries clean staged manifests/lists only for CleanableFailure. A definite
            // encryption refusal at the metadata boundary must retain that cleanup contract.
            throw new ValidationException("Iceberg encryption [WRITE_UNAVAILABLE]");
        }
    }

    private static void checkWrite(boolean encrypted) {
        // SDK manifest encryption does not encrypt the physical files emitted by native Doris sinks.
        if (encrypted) {
            throw failure("WRITE_UNAVAILABLE", "Native writes to encrypted Iceberg tables are not supported");
        }
    }

    static void checkRestWrite(Table table, String catalogFlavor, ConnectorContext context) {
        if (IcebergConf.encryptionReadEnabled(context) && IcebergCatalogProperties.TYPE_REST.equals(catalogFlavor)
                && IcebergWriterHelper.getFormatVersion(table) >= 3) {
            // Preserve default plaintext writers. PME opt-in cannot rely on REST UUID/ref requirements
            // to detect a later encryption-only switch, so it rejects these writers before staging.
            throw failure("REST_ENCRYPTION_FENCE_UNAVAILABLE",
                    "REST Iceberg format v3 or later writes are unavailable when enable_encryption_read is enabled; "
                            + "standard REST lacks an atomic encryption-state fence");
        }
    }

    private static boolean hasEncryptionMetadata(Table table) {
        TableMetadata metadata = readMetadata(table);
        return table.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
                || hasEncryptionMetadata(metadata);
    }

    static boolean hasEncryptionMetadata(TableMetadata metadata) {
        return metadata != null && (metadata.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
                || !metadata.encryptionKeys().isEmpty());
    }

    static void check(Table table, IcebergCatalogProperties catalog, ConnectorContext context) {
        check(table, catalog, context, false);
    }

    static void checkFile(Table table, IcebergCatalogProperties catalog, ConnectorContext context) {
        Table base = table instanceof BaseMetadataTable ? ((BaseMetadataTable) table).table() : table;
        check(base, catalog, context, true);
    }

    private static void check(Table table, IcebergCatalogProperties catalog, ConnectorContext context,
            boolean fileEncrypted) {
        TableMetadata metadata = readMetadata(table);
        // Removing the current write key does not make old snapshots plaintext. Retained table keys must
        // fence metadata-only COUNT and system tables before either path can bypass native reader admission.
        boolean declared = table.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
                || (metadata != null && !metadata.encryptionKeys().isEmpty());
        EncryptionManager manager = declared ? null : table.encryption();
        if (!fileEncrypted && !declared && (manager == null || manager instanceof PlaintextEncryptionManager)) {
            return;
        }
        if (!IcebergConf.encryptionReadEnabled(context)) {
            throw failure("READ_DISABLED", "Encrypted Iceberg reads are disabled; enable_encryption_read in "
                    + "iceberg.conf defaults to false");
        }
        if (!IcebergCatalogProperties.TYPE_HMS.equals(catalog.getFlavor())
                && !IcebergCatalogProperties.TYPE_REST.equals(catalog.getFlavor())) {
            throw failure("UNSUPPORTED_CATALOG", "Encrypted Iceberg reads require an HMS or REST catalog");
        }
        if (metadata == null || metadata.formatVersion() < 3 || metadata.formatVersion() > 4) {
            throw failure("UNSUPPORTED_TABLE_FORMAT", "Encrypted Iceberg reads require table format v3 or v4");
        }
        // A declared table needs no KMS initialization just to reject an unverified execution path.
        // Custom managers observed during detection can already be classified without resolving any keys.
        if (manager != null && !(manager instanceof StandardEncryptionManager)) {
            throw failure("UNSUPPORTED_ENCRYPTION_MANAGER", "Encrypted Iceberg reads require the SDK standard "
                    + "encryption scheme with native Parquet AES_GCM_V1 files");
        }
        // Do not initialize a KMS before the engine verifies both protected transports and native readers.
        if (context == null || !context.getStorageContext().supportsNativeFileEncryption()) {
            throw failure("BACKEND_CAPABILITY_UNAVAILABLE", "Encrypted Iceberg read capability is not verified "
                    + "by the engine; native encrypted scan execution is not available");
        }
        // REST supplies the same standard file-key descriptors; native transport proof applies to both catalogs.
        if (manager == null) {
            manager = table.encryption();
        }
        if (!(manager instanceof StandardEncryptionManager)) {
            throw failure("UNSUPPORTED_ENCRYPTION_MANAGER", "Encrypted Iceberg reads require the SDK standard "
                    + "encryption scheme with native Parquet AES_GCM_V1 files");
        }
    }

    private static DorisConnectorException failure(String classification, String message) {
        // Never attach table properties, key identifiers or SDK encryption objects to this error.
        return new DorisConnectorException("Iceberg encryption [" + classification + "]: " + message);
    }
}
