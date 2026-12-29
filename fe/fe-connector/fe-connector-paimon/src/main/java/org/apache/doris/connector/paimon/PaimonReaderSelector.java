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

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;

import java.util.List;
import java.util.Optional;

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
    private final PaimonNativeReadChecks nativeChecks;
    private final PaimonRustReadChecks rust;
    private final boolean forceJniScanner;
    private final boolean testRustReader;
    private final boolean requireMetadata;
    private final boolean audit;

    PaimonReaderSelector(PaimonScanProjection projection, PaimonNativeReadChecks nativeChecks,
            PaimonRustReadChecks rust, boolean forceJniScanner, boolean audit, boolean testRustReader,
            boolean requireMetadata) {
        this.projection = projection;
        this.nativeChecks = nativeChecks;
        this.rust = rust;
        this.forceJniScanner = forceJniScanner;
        this.audit = audit;
        this.testRustReader = testRustReader;
        this.requireMetadata = requireMetadata;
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
        boolean raw = nativeChecks.canReadRawFiles(files) && nativeChecks.supportsAvroSplit(split, files.get());
        if (raw && !nativeChecks.toleratesFileErrors(split) && !nativeChecks.requiresSdkCast(split, files.get())) {
            return true;
        }
        // SDK fallback must still expose physical positions when metadata is projected.
        if (requireMetadata) {
            validateMetadataColumnReader(true, (raw || projection.needsNanosecondReader)
                    && nativeChecks.supportsJniPhysicalMetadata(split));
        }
        return false;
    }

    private boolean canUseRustReader(DataSplit planned, DataSplit split) {
        // A null checker means the scan is ineligible. Streaming audit logs need JNI to reconstruct row kinds.
        return rust != null && (audit ? rust.canReadAudit(split) : rust.canRead(planned, split));
    }

    static void validateMetadataColumnReader(boolean requiresMetadataColumns, boolean supportsMetadata) {
        if (requiresMetadataColumns && !supportsMetadata) {
            throw new DorisConnectorException(
                    "Paimon metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro "
                            + "reader; actual reader is JNI");
        }
    }

    // Native file ranges cannot represent the row selections in an IndexedSplit.
    Reader select(IndexedSplit planned, DataSplit split) {
        return !audit && canUseRustReader(planned.dataSplit(), split) ? Reader.RUST : Reader.JNI;
    }
}
