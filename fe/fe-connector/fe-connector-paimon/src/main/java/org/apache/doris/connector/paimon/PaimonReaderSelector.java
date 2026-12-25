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

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Selects a reader for each ordinary Paimon split.
 * Eligible Parquet, ORC and Avro files go to native readers when the projected types and file schemas permit it.
 * Logical reads (for example, merging primary-key files) use Rust when enabled and supported, else JNI.
 * Indexed splits must preserve their row selections. COUNT and companion BLOB ranges have dedicated plans.
 */
final class PaimonReaderSelector {
    enum Reader {
        NATIVE, RUST, JNI
    }

    private final PaimonScanProjection projection;
    final PaimonNativeReadChecks nativeChecks;
    private final PaimonRustReadChecks rust;
    private final boolean forceJniScanner;
    private final boolean requiresPaimonSdkReader;
    private final boolean testRustReader;
    private final Set<Long> variantSchemas;
    final boolean audit;
    final boolean nativeBlob;
    final List<Integer> blobDescriptorIds;

    PaimonReaderSelector(ConnectorContext context, ConnectorSession session, ConnectorScanRequest request,
            Table table, PaimonScanProjection projection, PaimonScanTableResolver tables, List<DataSplit> splits) {
        PaimonTableHandle handle = (PaimonTableHandle) request.getTableHandle();
        this.projection = projection;
        nativeChecks = new PaimonNativeReadChecks(tables, table, handle);
        forceJniScanner = PaimonScanUtils.isForceJniScannerEnabled(session);
        requiresPaimonSdkReader = handle.requiresPaimonSdkReader();
        audit = "audit_log".equals(handle.getSysTableName());
        variantSchemas = projection.hasVariant
                ? nativeChecks.physicalVariantSchemaIds(table, handle, table.rowType(), request.getColumns(), splits)
                : Collections.emptySet();
        nativeBlob = projection.hasBlob && !requiresPaimonSdkReader && !forceJniScanner
                && !PaimonScanUtils.usesFallbackRead(table, handle);
        blobDescriptorIds = nativeBlob ? PaimonBlobScanPlanner.descriptorFieldIds(table, projection.projectedNames)
                : Collections.emptyList();
        rust = rustChecks(context, session, request, table, handle, tables);
        // Keep Rust regression coverage scoped to the fixture catalog. Footer aggregates stay native.
        testRustReader = rust != null && !request.isAggregatePushdown() && context != null
                && context.isDebugPointEnabled("PaimonScan.testRustReader." + context.getCatalogName());
    }

    Reader select(DataSplit split, Optional<List<RawFile>> files) {
        return select(split, split, files);
    }

    Reader select(DataSplit planned, DataSplit split, Optional<List<RawFile>> files) {
        Reader reader = selectDefaultReader(planned, split, files);
        // Only Rust regression tests may override an otherwise native read.
        if (testRustReader && reader == Reader.NATIVE && canUseRustReader(planned, split)) {
            return Reader.RUST;
        }
        return reader;
    }

    private Reader selectDefaultReader(DataSplit planned, DataSplit split, Optional<List<RawFile>> files) {
        if (forceJniScanner) {
            return Reader.JNI;
        }
        if (canUseNativeReader(split, files)) {
            return Reader.NATIVE;
        }
        if (canUseRustReader(planned, split)) {
            return Reader.RUST;
        }
        return Reader.JNI;
    }

    private boolean canUseNativeReader(DataSplit split, Optional<List<RawFile>> files) {
        return canReadRawFiles(files) && nativeChecks.supportsAvroSplit(split, files.get())
                && !nativeChecks.requiresSdkCast(split, files.get(), projection.readFieldIds);
    }

    private boolean canReadRawFiles(Optional<List<RawFile>> files) {
        // System-table row kinds and nanosecond precision require a logical reader.
        if (requiresPaimonSdkReader || projection.needsNanosecondReader) {
            return false;
        }
        // ORC cannot decode a physical Variant field.
        if (!PaimonNativeReadChecks.supportsRawFiles(files, projection.hasVariant, variantSchemas)) {
            return false;
        }
        // Raw BLOB reads require Parquet files with descriptor columns.
        return !projection.hasBlob || (!blobDescriptorIds.isEmpty()
                && files.get().stream().allMatch(file -> file.path().endsWith(".parquet")));
    }

    // For metadata projections, JNI can preserve positions only on the timestamp fallback path.
    boolean supportsJniMetadata(DataSplit split, Optional<List<RawFile>> files) {
        return (projection.needsNanosecondReader || (canReadRawFiles(files)
                && nativeChecks.supportsAvroSplit(split, files.get())))
                && nativeChecks.supportsJniPhysicalMetadata(split);
    }

    private boolean canUseRustReader(DataSplit planned, DataSplit split) {
        // A null checker means the scan is ineligible. Streaming audit logs need JNI to reconstruct row kinds.
        return rust != null && (audit ? rust.canReadAudit(split) : rust.canRead(planned, split));
    }

    // Native file ranges cannot represent the row selections in an IndexedSplit.
    Reader select(IndexedSplit planned, DataSplit split) {
        return !audit && canUseRustReader(planned.dataSplit(), split) ? Reader.RUST : Reader.JNI;
    }

    private PaimonRustReadChecks rustChecks(ConnectorContext context, ConnectorSession session,
            ConnectorScanRequest request, Table table, PaimonTableHandle handle, PaimonScanTableResolver tables) {
        // All target BEs must support Rust. Its reader cannot return BLOB or physical metadata columns.
        if (!PaimonRustReadChecks.isEnabled(session)
                || !request.allBackendsSupport(PaimonRustReadChecks.BACKEND_CAPABILITY)
                || projection.hasBlob || PaimonScanUtils.requiresMetadataColumns(request.getColumns())) {
            return null;
        }
        FileStoreTable source = tables.rustSource(table, handle);
        if (source == null) {
            return null;
        }
        Map<String, String> options = handle.getScanOptions();
        boolean incremental = options.containsKey("incremental-between")
                || options.containsKey("incremental-between-timestamp");
        return new PaimonRustReadChecks(session, true, source, PaimonScanUtils.rustStorageProperties(context),
                PaimonScanUtils.usesFallbackRead(table, handle), incremental, projection.hasVariant,
                projection.projected.length > 0 ? projection.readFieldIds : Collections.emptySet());
    }
}
