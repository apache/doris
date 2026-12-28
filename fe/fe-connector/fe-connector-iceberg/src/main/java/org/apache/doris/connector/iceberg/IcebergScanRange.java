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

import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TIcebergDeleteFileDesc;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.iceberg.FileContent;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A single Iceberg scan range (split), mirroring the paimon connector's {@code PaimonScanRange}.
 *
 * <p>P6.2-T03 makes the range BE-ready: beyond the minimal {@code FILE_SCAN} file fields (path, byte
 * offset/length, size, real file format) it carries the typed iceberg per-file descriptor inputs
 * ({@code formatVersion}, identity {@code partitionValues}, {@code partitionSpecId},
 * {@code partitionDataJson}, v3 {@code firstRowId}/{@code lastUpdatedSequenceNumber}) and emits them through
 * {@link #populateRangeParams} into {@code TTableFormatFileDesc.iceberg_params}, mirroring the legacy
 * {@code IcebergScanNode.setIcebergParams}. Unlike paimon (which stashes stringly-typed {@code paimon.*}
 * props), iceberg's carriers are strongly typed fields (its params are numeric), so {@link #getProperties()}
 * stays empty. T04 adds the typed merge-on-read {@link DeleteFile} carriers (position / equality / deletion
 * vector); T05 adds the COUNT(*)-pushdown row count ({@code pushDownRowCount} → {@code table_level_row_count}).
 * The field-id history dictionary (T06, scan-level) lands later.</p>
 */
public class IcebergScanRange implements ConnectorScanRange {

    private static final long serialVersionUID = 1L;

    // The BE-facing data-file path: scheme-normalized (oss/cos/obs/s3a -> s3) so BE's S3 factory can open it.
    private final String path;
    // The RAW iceberg data-file path; BE matches position-delete entries against it (original_file_path).
    private final String originalPath;
    private final long start;
    private final long length;
    private final long fileSize;
    private final String fileFormat;
    private final IcebergFileEncryption encryption;
    private final int formatVersion;
    private final Integer partitionSpecId;
    private final String partitionDataJson;
    // FE-only, set when the file's partition tuple has a value that cannot be serialized (a historical partition
    // field whose source column was dropped), so partitionDataJson is absent: the raw values identify the
    // partition for getScannedPartitionKey, and a scan that produces row IDs is rejected
    // (IcebergScanPlanProvider#rejectRowIdScanWithoutPartitionData). Ordinary reads need neither.
    private final String rawPartitionKey;
    private final Set<Integer> partitionEnforcedConjuncts;
    private final Long firstRowId;
    private final Long lastUpdatedSequenceNumber;
    // Identity partition column (case-preserved) -> serialized value, already ordered as the path_partition_keys
    // list, filtered to keys this file carries. Drives columns-from-path. Never null (empty when unpartitioned).
    private final Map<String, String> partitionValues;
    // Whether this range counts toward the EXPLAIN `partition=N/M` / sql_block_rule partition_num display
    // (see getScannedPartitionKey). False ONLY when the table's CURRENT spec is unpartitioned: such a table
    // reports no partitions at all (listPartitions is empty), so counting the partitions of files written
    // under an older spec would change `partition=N/M` and could newly trip a partition_num block rule —
    // display metadata the DORIS-29056 read fix must not alter. The partition VALUES those files carry are
    // unaffected: they are per-file read data, not display.
    private final boolean countsAsScannedPartition;
    // Merge-on-read delete files applying to this data file (T04). Never null (empty when none / v1).
    private final List<DeleteFile> deleteFiles;
    // COUNT(*) pushdown precomputed row count (T05): -1 = no precomputed count (the normal scan path);
    // >= 0 = the single collapsed count range carrying the snapshot-summary total. Drives both the generic
    // node's EXPLAIN "pushdown agg=COUNT (n)" line (getPushDownRowCount) and the BE thrift
    // table_level_row_count (populateRangeParams).
    private final long pushDownRowCount;
    // System-table (P6.5-T05) serialized FileScanTask: base64 of SerializationUtil.serializeToBase64(task).
    // Null for every normal data-file range (those stay byte-unchanged). When set, this range is a JNI
    // system-table split: populateRangeParams emits the legacy sys shape — ONLY serialized_split + FORMAT_JNI
    // + table_level_row_count=-1 — because the BE IcebergSysTableJniScanner reads serialized_split (and feeds
    // it back to SerializationUtil.deserializeFromBase64(...).asDataTask().rows()), ignoring every file-level
    // field. Mirrors legacy IcebergSplit.serializedSplit / IcebergScanNode.setIcebergParams isSystemTable.
    private final String serializedSplit;
    // M-2 proportional BE scheduling weight (mirrors PaimonScanRange): the size-based weight numerator
    // (legacy IcebergSplit.selfSplitWeight = task.length() + Σ delete file sizes) and the scan-level
    // denominator (legacy IcebergScanNode.targetSplitSize). -1 = not provided (SPI sentinel) → the generic
    // PluginDrivenSplit leaves the FileSplit weight unset → SplitWeight.standard() (uniform). Only normal
    // data-file ranges set them; system-table / count-pushdown ranges keep -1 (legacy parity: standard()).
    private final long selfSplitWeight;
    private final long targetSplitSize;
    // ===== $position_deletes native sys-table range (the THIRD range shape) =====
    // When true this range is a native (parquet/orc/avro) $position_deletes metadata-table split and
    // populateRangeParams emits the position-delete shape instead of the data-file or JNI ones. Unlike every
    // other system table (which rides the JNI serializedSplit path), BE reads this one with its native
    // iceberg_position_delete_sys_table_reader. Mirrors legacy IcebergSplit.positionDeleteSystemTableSplit /
    // IcebergScanNode.setIcebergPositionDeleteSysTableParams (upstream #65135).
    private final boolean positionDeleteSystemTableSplit;
    // FORMAT_PARQUET, FORMAT_ORC, or FORMAT_AVRO. NOTE: a PUFFIN deletion vector also travels as
    // FORMAT_PARQUET (getNativePositionDeleteFileFormat) — BE distinguishes DV by content==3, not file format.
    // This must be set: populateRangeParams' data-path default would leave FORMAT_JNI and misroute the range
    // to IcebergSysTableJniReader.
    private final TFileFormatType positionDeleteFileFormat;
    // 1 = POSITION_DELETES (parquet/orc/avro delete file), 3 = DELETION_VECTOR (puffin blob). Emitted BOTH as the
    // TOP-LEVEL TIcebergFileDesc.content (BE's sole routing key into the native reader) and on the single
    // delete-file descriptor (which reader kind to run). Both must be set and agree.
    private final int positionDeleteContent;
    // The RAW delete-file path (pre storage-path normalization); surfaces as the delete_file_path output
    // column. Deliberately NOT reusing `originalPath`, whose meaning on the data path is "raw DATA-file path"
    // and which feeds the rewritable-delete stash.
    private final String positionDeleteOriginalPath;
    // DV (content==3) only: the referenced data file whose deleted positions the puffin blob encodes. BE
    // expands one output row per set bit, with file_path = this path.
    private final String positionDeleteReferencedDataFilePath;
    // DV (content==3) only: the blob's offset/size within the puffin file.
    private final Long positionDeleteContentOffset;
    private final Long positionDeleteContentSizeInBytes;

    void accountRetainedEncryption(IcebergEncryptionPlanBudget budget) {
        budget.addRetainedEncryption(encryption);
        for (DeleteFile delete : deleteFiles) {
            budget.addRetainedEncryption(delete.encryption);
        }
    }

    @Override
    public Set<Integer> getPartitionEnforcedConjuncts() {
        return partitionEnforcedConjuncts;
    }

    @Override
    public long estimatedRetainedSizeInBytes() {
        // Charge shared carriers conservatively per range: producer staging precedes queue backpressure.
        // Binary partition values can expand to large hex strings before the first queue offer.
        long bytes = 512L + stringBytes(serializedSplit) + stringBytes(path) + stringBytes(partitionDataJson)
                + stringBytes(rawPartitionKey) + stringBytes(positionDeleteOriginalPath)
                + stringBytes(positionDeleteReferencedDataFilePath);
        if (originalPath != path) {
            bytes += stringBytes(originalPath);
        }
        for (Map.Entry<String, String> entry : partitionValues.entrySet()) {
            bytes += 64L + stringBytes(entry.getKey()) + stringBytes(entry.getValue());
        }
        bytes += encryption == null ? 0 : encryption.cacheWeight();
        for (DeleteFile delete : deleteFiles) {
            bytes += 256L + 2L * delete.path.length();
            bytes += delete.fieldIds == null ? 0 : 16L * delete.fieldIds.size();
            bytes += delete.encryption == null ? 0 : delete.encryption.cacheWeight();
        }
        return bytes + 48L * partitionEnforcedConjuncts.size();
    }

    private static long stringBytes(String value) {
        return value == null ? 0L : 2L * value.length();
    }

    @Override
    public boolean supportsBeSplitRefinement() {
        return serializedSplit == null && !positionDeleteSystemTableSplit && deleteFiles.isEmpty();
    }

    private IcebergScanRange(Builder builder) {
        this.path = builder.path;
        // Default the raw original path to the (possibly already-raw) path when a caller does not split them
        // — keeps single-arg .path(...) callers (and the prior behavior) intact.
        this.originalPath = builder.originalPath != null ? builder.originalPath : builder.path;
        this.start = builder.start;
        this.length = builder.length;
        this.fileSize = builder.fileSize;
        this.fileFormat = builder.fileFormat;
        this.encryption = builder.encryption;
        this.formatVersion = builder.formatVersion;
        this.partitionSpecId = builder.partitionSpecId;
        this.partitionDataJson = builder.partitionDataJson;
        this.rawPartitionKey = builder.rawPartitionKey;
        this.partitionEnforcedConjuncts = builder.partitionEnforcedConjuncts;
        this.firstRowId = builder.firstRowId;
        this.lastUpdatedSequenceNumber = builder.lastUpdatedSequenceNumber;
        this.partitionValues = builder.partitionValues != null
                ? Collections.unmodifiableMap(builder.partitionValues)
                : Collections.emptyMap();
        this.countsAsScannedPartition = builder.countsAsScannedPartition;
        this.deleteFiles = builder.deleteFiles != null
                ? Collections.unmodifiableList(builder.deleteFiles)
                : Collections.emptyList();
        this.pushDownRowCount = builder.pushDownRowCount;
        this.serializedSplit = builder.serializedSplit;
        this.selfSplitWeight = builder.selfSplitWeight;
        this.targetSplitSize = builder.targetSplitSize;
        this.positionDeleteSystemTableSplit = builder.positionDeleteSystemTableSplit;
        this.positionDeleteFileFormat = builder.positionDeleteFileFormat;
        this.positionDeleteContent = builder.positionDeleteContent;
        this.positionDeleteOriginalPath = builder.positionDeleteOriginalPath;
        this.positionDeleteReferencedDataFilePath = builder.positionDeleteReferencedDataFilePath;
        this.positionDeleteContentOffset = builder.positionDeleteContentOffset;
        this.positionDeleteContentSizeInBytes = builder.positionDeleteContentSizeInBytes;
    }

    @Override
    public String getSplitIdentity() {
        // JNI metadata tasks share a dummy path; native ranges retain their actual file identity.
        return serializedSplit != null ? serializedSplit : ConnectorScanRange.super.getSplitIdentity();
    }

    @Override
    public Optional<String> getPath() {
        return Optional.ofNullable(path);
    }

    @Override
    public long getStart() {
        return start;
    }

    @Override
    public long getLength() {
        return length;
    }

    @Override
    public long getFileSize() {
        return fileSize;
    }

    /**
     * This split's size-based weight numerator for proportional BE assignment (legacy
     * {@code IcebergSplit.selfSplitWeight}), or {@code -1} when unset (system-table / count-pushdown ranges).
     * Paired with {@link #getTargetSplitSize()} by the generic {@code PluginDrivenSplit} to weight
     * {@code FederationBackendPolicy} by bytes instead of split count (M-2). Mirrors {@code PaimonScanRange}.
     */
    @Override
    public long getSelfSplitWeight() {
        return selfSplitWeight;
    }

    /**
     * The scan-level weight denominator (legacy {@code IcebergScanNode.targetSplitSize} =
     * {@code determineTargetFileSplitSize}), or {@code -1} when unset. Proportional weighting applies only when
     * this is positive AND {@link #getSelfSplitWeight()} is non-negative; otherwise the engine falls back to
     * {@code SplitWeight.standard()}. Mirrors {@code PaimonScanRange}.
     */
    @Override
    public long getTargetSplitSize() {
        return targetSplitSize;
    }

    @Override
    public String getFileFormat() {
        return fileFormat;
    }

    boolean requiresAvroReader() {
        // An otherwise Parquet/ORC range can still open an Avro position/equality delete file.
        return "avro".equalsIgnoreCase(fileFormat) || positionDeleteFileFormat == TFileFormatType.FORMAT_AVRO
                || deleteFiles.stream().anyMatch(file -> file.fileFormat == TFileFormatType.FORMAT_AVRO);
    }

    /**
     * The table-format-type string BE uses to select its Iceberg reader, mirroring paimon's
     * {@code "paimon"}. The connector owns this string: fe-core forwards whatever it returns to BE, and
     * holds no per-data-source format constant of its own.
     */
    @Override
    public String getTableFormatType() {
        return "iceberg";
    }

    /**
     * The identity partition column values for this file. The generic {@code PluginDrivenSplit} reads this to
     * route columns-from-path through {@code normalizeColumnsFromPath} (instead of path-parsing); the
     * authoritative columns-from-path is then (re)written by {@link #populateRangeParams}.
     */
    @Override
    public Map<String, String> getPartitionValues() {
        return partitionValues;
    }

    /**
     * A distinct-faithful key for the native iceberg partition this file belongs to (FIX-L12), or
     * {@code null} when the file carries no {@code PartitionData} (unpartitioned / current spec
     * unpartitioned). Combines the partition-spec id with the serialized {@code PartitionData}
     * ({@code partitionDataJson}), or with its raw values when they cannot be serialized
     * ({@code rawPartitionKey}), so that two files are keyed equal iff they share the same spec and
     * partition tuple — mirroring legacy {@code IcebergScanNode}'s de-dup by
     * {@code (PartitionData) file().partition()}, and disambiguating cross-spec value collisions
     * (e.g. {@code identity(id)=2} vs {@code bucket(id)=2}) that the value-only json would merge.
     * {@code IcebergScanPlanProvider} counts distinct non-null keys for {@code selectedPartitionNum}.
     */
    String getScannedPartitionKey() {
        if (!countsAsScannedPartition) {
            return null;
        }
        if (partitionDataJson != null) {
            return partitionSpecId + "|" + partitionDataJson;
        }
        // The marker keeps a raw tuple apart from a serialized one of the same spec.
        return rawPartitionKey == null ? null : partitionSpecId + "|raw" + rawPartitionKey;
    }

    Integer getPartitionSpecId() {
        return partitionSpecId;
    }

    boolean isPartitionDataUnavailable() {
        return rawPartitionKey != null;
    }

    /**
     * Iceberg partition values always come from table/file metadata, never from a Hive-style
     * {@code key=value} directory layout, so the engine must NEVER fall back to path parsing for an iceberg
     * range. Returning {@code true} unconditionally makes {@code PluginDrivenSplit} map an empty identity map
     * to a non-null empty list (routed through {@code normalizeColumnsFromPath}) instead of {@code null} —
     * which {@code FileQueryScanNode} reads as "parse partition values from the file path" and throws for
     * iceberg's non-{@code key=value} layout. The narrow {@code partitionSpecId != null} was wrong for a
     * partition-spec-evolution table now on an unpartitioned spec: {@code buildRange} sees the current spec
     * (unpartitioned) so it sets no spec id on ANY file, yet {@code path_partition_keys} is still the union of
     * all specs (e.g. {@code [sku]}), so the physically-unpartitioned files (no {@code sku=} segment) hit the
     * path-parse throw. Mirrors legacy {@code IcebergScanNode.createIcebergSplit}, which always supplies a
     * non-null empty partition list regardless of partitioning. The authoritative columns-from-path is then
     * (re)written by {@link #populateRangeParams} from the identity map (empty map → none emitted).
     */
    @Override
    public boolean isPartitionBearing() {
        return true;
    }

    /**
     * The precomputed COUNT(*)-pushdown row count this range carries, or {@code -1} when none (the normal
     * scan path). The generic {@code PluginDrivenScanNode} reads it (via {@code resolvePushDownRowCount}) to
     * render the EXPLAIN {@code pushdown agg=COUNT (n)} line; the same value drives the BE thrift
     * {@code table_level_row_count} in {@link #populateRangeParams}. Mirrors paimon's {@code paimon.row_count}
     * carrier (typed here since iceberg's params are numeric). Default {@code -1} keeps every normal range
     * (T02/T03/T04) byte-unchanged — only the single collapsed count range (T05) carries a real count.
     */
    @Override
    public long getPushDownRowCount() {
        return pushDownRowCount;
    }

    /**
     * The base64-serialized iceberg {@code FileScanTask} for a system-table (JNI) split, or {@code null} for a
     * normal data-file range. When non-null this range carries no real file (its path is a dummy) — BE's
     * {@code IcebergSysTableJniScanner} deserializes this and materializes the metadata rows. Mirrors legacy
     * {@code IcebergSplit.getSerializedSplit}.
     */
    public String getSerializedSplit() {
        return serializedSplit;
    }

    /**
     * The RAW (un-normalized) iceberg data-file path of this range — the key the BE matches a rewritable delete
     * set against (and the {@code original_file_path} it emits). The plugin write path stashes the merge-on-read
     * supply keyed on this, mirroring legacy {@code IcebergScanNode.deleteFilesByReferencedDataFile} (keyed on
     * {@code getOriginalPath()}). Package-private — only the connector's scan/stash wiring reads it.
     */
    String getOriginalPath() {
        return originalPath;
    }

    /**
     * This data file's merge-on-read delete files MINUS equality deletes, as BE-facing thrift descs — the
     * "rewritable delete" supply a format-version&ge;3 DELETE/MERGE hands the BE to OR-merge old deletes into the
     * new deletion vector (mirrors legacy {@code IcebergScanNode.deleteFilesDescByReferencedDataFile}, which
     * filters out {@code EQUALITY_DELETES}). Empty when this range carries no (non-equality) deletes. The
     * equality exclusion matches the BE contract — only position deletes and deletion vectors are OR-merged into
     * the new DV; equality deletes are re-applied by the reader, not rewritten. Package-private (stash wiring).
     */
    List<TIcebergDeleteFileDesc> rewritableDeleteDescs() {
        if (deleteFiles.isEmpty()) {
            return Collections.emptyList();
        }
        List<TIcebergDeleteFileDesc> descs = new ArrayList<>(deleteFiles.size());
        for (DeleteFile delete : deleteFiles) {
            if (delete.getContent() != DeleteFile.CONTENT_EQUALITY_DELETE) {
                descs.add(delete.toThrift());
            }
        }
        return descs;
    }

    @Override
    public Map<String, String> getProperties() {
        // Iceberg carries its per-range payload as typed fields (see populateRangeParams), not as string
        // properties; nothing engine-generic needs reading here.
        return Collections.emptyMap();
    }

    /**
     * Fills the per-file iceberg descriptor, mirroring legacy {@code IcebergScanNode.setIcebergParams}. The
     * generic {@code PluginDrivenScanNode} has already set {@code formatDesc.table_format_type = "iceberg"}
     * and pre-filled the {@code rangeDesc} file-level fields (and a path-parsed columns-from-path, which is
     * invalid for iceberg and is overwritten below). This runs AFTER the parent, so it owns the final
     * iceberg_params, per-range format type, and columns-from-path.
     */
    @Override
    public void populateRangeParams(TTableFormatFileDesc formatDesc, TFileRangeDesc rangeDesc) {
        TIcebergFileDesc fileDesc = new TIcebergFileDesc();
        boolean nativeEncryption = encryption != null;
        if (positionDeleteSystemTableSplit) {
            // Native $position_deletes sys-table range. Mirrors legacy
            // IcebergScanNode.setIcebergPositionDeleteSysTableParams (upstream #65135) field for field.
            //
            // BE routes into iceberg_position_delete_sys_table_reader iff table_format_type=="iceberg" AND the
            // TOP-LEVEL iceberg_params.content is set to 1 or 3; the range retains its physical file format
            // (file_scanner.cpp:103-113, file_scanner_v2.cpp:75-125). The top-level content field is otherwise
            // deprecated and unset on ordinary data ranges — which is exactly what keeps them out of this
            // reader. Consequently the data path MUST NEVER set content to 1 or 3.
            // System scans retain the delete file's physical reader and its protected wire marker.
            rangeDesc.setFormatType(nativeEncryption
                    ? (positionDeleteFileFormat == TFileFormatType.FORMAT_AVRO
                            ? TFileFormatType.FORMAT_AVRO_ENCRYPTED : TFileFormatType.FORMAT_PARQUET_PME)
                    : positionDeleteFileFormat);
            formatDesc.setTableLevelRowCount(-1);
            fileDesc.setContent(positionDeleteContent);
            if (partitionSpecId != null) {
                fileDesc.setPartitionSpecId(partitionSpecId);
            }
            if (partitionDataJson != null) {
                fileDesc.setPartitionDataJson(partitionDataJson);
            }
            // EXACTLY one delete descriptor: BE asserts delete_files.size()==1
            // (iceberg_position_delete_sys_table_reader.cpp:179), unlike the data path's N-element list.
            // path = the normalized delete file (what BE opens); original_path = the raw one (output column).
            TIcebergDeleteFileDesc deleteFileDesc = new TIcebergDeleteFileDesc();
            deleteFileDesc.setPath(rangeDesc.getPath());
            deleteFileDesc.setOriginalPath(positionDeleteOriginalPath);
            deleteFileDesc.setFileFormat(positionDeleteFileFormat);
            deleteFileDesc.setContent(positionDeleteContent);
            if (rangeDesc.isSetFileSize()) {
                deleteFileDesc.setFileSize(rangeDesc.getFileSize());
            }
            if (positionDeleteContentOffset != null) {
                deleteFileDesc.setContentOffset(positionDeleteContentOffset);
            }
            if (positionDeleteContentSizeInBytes != null) {
                deleteFileDesc.setContentSizeInBytes(positionDeleteContentSizeInBytes);
            }
            if (positionDeleteReferencedDataFilePath != null) {
                deleteFileDesc.setReferencedDataFilePath(positionDeleteReferencedDataFilePath);
            }
            if (encryption != null) {
                deleteFileDesc.setEncryptionInfo(encryption.toThrift());
            }
            fileDesc.setDeleteFiles(Collections.singletonList(deleteFileDesc));
            formatDesc.setIcebergParams(fileDesc);
            // A path-parsed "partition" key would collide with the metadata table's own `partition` slot.
            rangeDesc.unsetColumnsFromPath();
            rangeDesc.unsetColumnsFromPathKeys();
            rangeDesc.unsetColumnsFromPathIsNull();
            return;
        }
        if (serializedSplit != null) {
            // System-table (JNI) split: mirror legacy IcebergScanNode.setIcebergParams isSystemTable branch —
            // emit ONLY the serialized FileScanTask + FORMAT_JNI + table_level_row_count=-1, and NONE of the
            // file-level carriers (format_version / original_file_path / content / delete_files / partition).
            // BE's IcebergSysTableJniScanner reads serialized_split (deserializeFromBase64 -> asDataTask().rows())
            // and ignores every other field, so emitting them would be a parity divergence. Returns early, like
            // legacy (setFormatType(FORMAT_JNI):290, setTableLevelRowCount(-1):291, setSerializedSplit:292).
            rangeDesc.setFormatType(TFileFormatType.FORMAT_JNI);
            formatDesc.setTableLevelRowCount(-1);
            fileDesc.setSerializedSplit(serializedSplit);
            formatDesc.setIcebergParams(fileDesc);
            return;
        }
        fileDesc.setFormatVersion(formatVersion);
        if (encryption != null) {
            fileDesc.setEncryptionInfo(encryption.toThrift());
        }
        // original_file_path = the RAW (un-normalized) data-file path; BE matches position-delete entries
        // against it (legacy setOriginalFilePath:304 uses the raw originalPath, not the normalized location).
        // This stays raw even though the range path (getPath) is scheme-normalized for BE to open.
        fileDesc.setOriginalFilePath(originalPath);
        if (partitionSpecId != null) {
            fileDesc.setPartitionSpecId(partitionSpecId);
        }
        if (partitionDataJson != null) {
            fileDesc.setPartitionDataJson(partitionDataJson);
        }
        if (formatVersion >= 3) {
            // -1 means a file carried over from a v2->v3 upgrade (no row lineage yet).
            fileDesc.setFirstRowId(firstRowId != null ? firstRowId : -1);
            fileDesc.setLastUpdatedSequenceNumber(
                    lastUpdatedSequenceNumber != null ? lastUpdatedSequenceNumber : -1);
        }
        if (formatVersion < 2) {
            // v1 has no delete files; legacy marks the file content as DATA.
            fileDesc.setContent(FileContent.DATA.id());
        } else {
            // v2+ : emit the merge-on-read delete files. Legacy setIcebergParams always calls
            // setDeleteFiles(new ArrayList<>()) before the per-delete loop, so the list is set even when
            // empty (a no-delete v2 table); each TIcebergDeleteFileDesc carries content/format/bounds/
            // field-ids/DV-offset exactly as legacy built them.
            List<TIcebergDeleteFileDesc> deleteDescs = new ArrayList<>(deleteFiles.size());
            for (DeleteFile delete : deleteFiles) {
                nativeEncryption |= delete.encryption != null;
                deleteDescs.add(delete.toThrift());
            }
            fileDesc.setDeleteFiles(deleteDescs);
        }

        // native reader format (JNI = system tables, P6.5). Leaves the parent's default (FORMAT_JNI) otherwise.
        if (nativeEncryption) {
            // Older readers may ignore optional key fields; a distinct physical wire value must stop them.
            // Independent delete encryption protects this range without changing its physical data format.
            rangeDesc.setFormatType("avro".equals(fileFormat) ? TFileFormatType.FORMAT_AVRO_ENCRYPTED
                    : "orc".equals(fileFormat) ? TFileFormatType.FORMAT_ORC_ENCRYPTED_DELETES
                    : TFileFormatType.FORMAT_PARQUET_PME);
        } else if ("orc".equals(fileFormat)) {
            rangeDesc.setFormatType(TFileFormatType.FORMAT_ORC);
        } else if ("parquet".equals(fileFormat)) {
            rangeDesc.setFormatType(TFileFormatType.FORMAT_PARQUET);
        } else if ("avro".equals(fileFormat)) {
            rangeDesc.setFormatType(TFileFormatType.FORMAT_AVRO);
        }

        // table_level_row_count: the single collapsed COUNT(*)-pushdown range carries the snapshot-summary
        // total (T05); every other range carries the distinct -1 sentinel (BE then counts by reading). The
        // carrier defaults to -1, so all normal/T03/T04 ranges are byte-unchanged.
        formatDesc.setTableLevelRowCount(pushDownRowCount);
        formatDesc.setIcebergParams(fileDesc);

        // Overwrite the parent's iceberg-invalid path-parsed columns-from-path: unset, then re-set from the
        // identity map (value "" + parallel is_null on a genuine null; NO __HIVE_DEFAULT_PARTITION__ sentinel).
        rangeDesc.unsetColumnsFromPath();
        rangeDesc.unsetColumnsFromPathKeys();
        rangeDesc.unsetColumnsFromPathIsNull();
        if (!partitionValues.isEmpty()) {
            List<String> keys = new ArrayList<>(partitionValues.size());
            List<String> values = new ArrayList<>(partitionValues.size());
            List<Boolean> isNull = new ArrayList<>(partitionValues.size());
            for (Map.Entry<String, String> entry : partitionValues.entrySet()) {
                String value = entry.getValue();
                keys.add(entry.getKey());
                values.add(value != null ? value : "");
                isNull.add(value == null);
            }
            rangeDesc.setColumnsFromPathKeys(keys);
            rangeDesc.setColumnsFromPath(values);
            rangeDesc.setColumnsFromPathIsNull(isNull);
        }
    }

    /**
     * Builder for {@link IcebergScanRange}, mirroring {@code PaimonScanRange.Builder} (constructed via
     * {@code new IcebergScanRange.Builder()}).
     */
    public static class Builder {
        private String path;
        private String originalPath;
        private long start;
        private long length = -1;
        private long fileSize = -1;
        // Default empty (NOT "jni", which is not a real iceberg file format). Production callers set the real
        // orc/parquet/avro from the data file's format; mirrors PaimonScanRange.Builder.
        private String fileFormat = "";
        private IcebergFileEncryption encryption;
        // Default 2 (the iceberg metadata default); production callers set the real table format version.
        private int formatVersion = 2;
        private Integer partitionSpecId;
        private String partitionDataJson;
        private String rawPartitionKey;
        private Set<Integer> partitionEnforcedConjuncts = Collections.emptySet();
        private Long firstRowId;
        private Long lastUpdatedSequenceNumber;
        private Map<String, String> partitionValues;
        // Default true = legacy behavior (a range carrying PartitionData counts as a scanned partition); the
        // data path passes the table's CURRENT spec isPartitioned().
        private boolean countsAsScannedPartition = true;
        private List<DeleteFile> deleteFiles;
        private long pushDownRowCount = -1;
        private String serializedSplit;
        // -1 = not provided (SPI sentinel) → PluginDrivenSplit keeps SplitWeight.standard(). Only the normal
        // data-file path sets these (legacy IcebergSplit.selfSplitWeight / IcebergScanNode.targetSplitSize).
        private long selfSplitWeight = -1;
        private long targetSplitSize = -1;
        private boolean positionDeleteSystemTableSplit;
        private TFileFormatType positionDeleteFileFormat;
        private int positionDeleteContent;
        private String positionDeleteOriginalPath;
        private String positionDeleteReferencedDataFilePath;
        private Long positionDeleteContentOffset;
        private Long positionDeleteContentSizeInBytes;

        public Builder path(String path) {
            this.path = path;
            return this;
        }

        /**
         * Marks this range as a native {@code $position_deletes} sys-table split and sets the two fields BE
         * routes on. {@code content} is 1 (parquet/orc/avro position-delete file) or 3 (puffin deletion vector);
         * {@code fileFormat} is FORMAT_PARQUET, FORMAT_ORC, or FORMAT_AVRO
         * (a DV also travels as FORMAT_PARQUET).
         * {@code originalPath} is the raw delete-file path, surfaced as the delete_file_path output column.
         */
        public Builder positionDeleteSysTableSplit(int content, TFileFormatType fileFormat,
                String originalPath) {
            this.positionDeleteSystemTableSplit = true;
            this.positionDeleteContent = content;
            this.positionDeleteFileFormat = fileFormat;
            this.positionDeleteOriginalPath = originalPath;
            return this;
        }

        /** Deletion-vector (content==3) only: the puffin blob's location and the data file it refers to. */
        public Builder positionDeleteDeletionVector(String referencedDataFilePath, Long contentOffset,
                Long contentSizeInBytes) {
            this.positionDeleteReferencedDataFilePath = referencedDataFilePath;
            this.positionDeleteContentOffset = contentOffset;
            this.positionDeleteContentSizeInBytes = contentSizeInBytes;
            return this;
        }

        /** The RAW iceberg data-file path (for original_file_path); defaults to {@link #path} when unset. */
        public Builder originalPath(String originalPath) {
            this.originalPath = originalPath;
            return this;
        }

        public Builder start(long start) {
            this.start = start;
            return this;
        }

        public Builder length(long length) {
            this.length = length;
            return this;
        }

        public Builder fileSize(long fileSize) {
            this.fileSize = fileSize;
            return this;
        }

        public Builder fileFormat(String fileFormat) {
            this.fileFormat = fileFormat;
            return this;
        }

        Builder encryption(IcebergFileEncryption encryption) {
            this.encryption = encryption;
            return this;
        }

        public Builder formatVersion(int formatVersion) {
            this.formatVersion = formatVersion;
            return this;
        }

        public Builder partitionSpecId(Integer partitionSpecId) {
            this.partitionSpecId = partitionSpecId;
            return this;
        }

        public Builder partitionDataJson(String partitionDataJson) {
            this.partitionDataJson = partitionDataJson;
            return this;
        }

        Builder partitionEnforcedConjuncts(Set<Integer> indices) {
            this.partitionEnforcedConjuncts = indices;
            return this;
        }

        public Builder rawPartitionKey(String rawPartitionKey) {
            this.rawPartitionKey = rawPartitionKey;
            return this;
        }

        /**
         * Whether this range counts toward the scanned-partition display (default {@code true}); pass the
         * table's CURRENT spec {@code isPartitioned()} — see {@link IcebergScanRange#getScannedPartitionKey()}.
         */
        public Builder countsAsScannedPartition(boolean countsAsScannedPartition) {
            this.countsAsScannedPartition = countsAsScannedPartition;
            return this;
        }

        public Builder firstRowId(Long firstRowId) {
            this.firstRowId = firstRowId;
            return this;
        }

        public Builder lastUpdatedSequenceNumber(Long lastUpdatedSequenceNumber) {
            this.lastUpdatedSequenceNumber = lastUpdatedSequenceNumber;
            return this;
        }

        public Builder partitionValues(Map<String, String> partitionValues) {
            this.partitionValues = partitionValues;
            return this;
        }

        public Builder deleteFiles(List<DeleteFile> deleteFiles) {
            this.deleteFiles = deleteFiles;
            return this;
        }

        /** The precomputed COUNT(*)-pushdown row count for the collapsed count range; default -1 (no count). */
        public Builder pushDownRowCount(long pushDownRowCount) {
            this.pushDownRowCount = pushDownRowCount;
            return this;
        }

        /** The base64 serialized iceberg {@code FileScanTask} for a system-table (JNI) split; default null. */
        public Builder serializedSplit(String serializedSplit) {
            this.serializedSplit = serializedSplit;
            return this;
        }

        /** The size-based weight numerator (legacy {@code IcebergSplit.selfSplitWeight}); default -1 (unset). */
        public Builder selfSplitWeight(long selfSplitWeight) {
            this.selfSplitWeight = selfSplitWeight;
            return this;
        }

        /** The scan-level weight denominator (legacy {@code IcebergScanNode.targetSplitSize}); default -1. */
        public Builder targetSplitSize(long targetSplitSize) {
            this.targetSplitSize = targetSplitSize;
            return this;
        }

        public IcebergScanRange build() {
            return new IcebergScanRange(this);
        }
    }

    /**
     * One merge-on-read delete file applying to the data file of this range, mirroring the legacy
     * {@code IcebergDeleteFileFilter} hierarchy + the {@code TIcebergDeleteFileDesc} that
     * {@code IcebergScanNode.setIcebergParams} builds from it. Immutable + {@link Serializable} (the
     * enclosing range is serialized into the split). The {@code content} ids are the legacy literals
     * (1 = position delete, 2 = equality delete, 3 = deletion vector); only the fields relevant to a
     * given kind are non-null, and {@link #toThrift()} sets only the non-null ones (legacy sets bounds
     * only when present and {@code file_format} only for parquet/orc/avro).
     */
    public static final class DeleteFile implements Serializable {

        private static final long serialVersionUID = 1L;

        // Iceberg file type (TIcebergDeleteFileDesc.content): 1 = position delete, 2 = equality delete,
        // 3 = deletion vector (legacy IcebergDeleteFileFilter.{PositionDelete,EqualityDelete,DeletionVector}.type()).
        // Package-private: the $position_deletes scan path emits the same two values, both as the delete-file
        // content and as the TOP-LEVEL routing content (see the outer populateRangeParams).
        static final int CONTENT_POSITION_DELETE = 1;
        private static final int CONTENT_EQUALITY_DELETE = 2;
        static final int CONTENT_DELETION_VECTOR = 3;

        private final String path;
        private final int content;
        // null for a deletion vector (PUFFIN); setDeleteFileFormat only emits parquet/orc/avro.
        private final TFileFormatType fileFormat;
        // null = unset (legacy: bound absent, or the -1 sentinel which is treated as absent).
        private final Long positionLowerBound;
        private final Long positionUpperBound;
        // equality delete only (null otherwise).
        private final List<Integer> fieldIds;
        // deletion vector only (null otherwise).
        private final Long contentOffset;
        private final Long contentSizeInBytes;
        private final long fileSize;
        private final IcebergFileEncryption encryption;

        private DeleteFile(String path, int content, TFileFormatType fileFormat, Long positionLowerBound,
                Long positionUpperBound, List<Integer> fieldIds, Long contentOffset, Long contentSizeInBytes,
                long fileSize, IcebergFileEncryption encryption) {
            this.path = path;
            this.content = content;
            this.fileFormat = fileFormat;
            this.positionLowerBound = positionLowerBound;
            this.positionUpperBound = positionUpperBound;
            this.fieldIds = fieldIds != null ? Collections.unmodifiableList(new ArrayList<>(fieldIds)) : null;
            this.contentOffset = contentOffset;
            this.contentSizeInBytes = contentSizeInBytes;
            this.fileSize = fileSize;
            this.encryption = encryption;
        }

        /** A position delete file (content 1): row positions to drop, with optional [lower,upper] bounds. */
        public static DeleteFile positionDelete(String path, TFileFormatType fileFormat,
                Long positionLowerBound, Long positionUpperBound, long fileSize) {
            return new DeleteFile(path, CONTENT_POSITION_DELETE, fileFormat,
                    positionLowerBound, positionUpperBound, null, null, null, fileSize, null);
        }

        /**
         * A deletion vector (content 3): a PUFFIN blob referenced by {@code contentOffset}/
         * {@code contentSizeInBytes}. It is a position delete, so it also carries the optional position
         * bounds (legacy {@code DeletionVector extends PositionDelete}); {@code file_format} stays unset.
         */
        public static DeleteFile deletionVector(String path, Long positionLowerBound, Long positionUpperBound,
                long contentOffset, long contentSizeInBytes, long fileSize) {
            return new DeleteFile(path, CONTENT_DELETION_VECTOR, null,
                    positionLowerBound, positionUpperBound, null, contentOffset, contentSizeInBytes, fileSize, null);
        }

        /** An equality delete file (content 2): rows equal on {@code fieldIds} are dropped (BE re-projects). */
        public static DeleteFile equalityDelete(String path, TFileFormatType fileFormat, List<Integer> fieldIds,
                long fileSize) {
            return new DeleteFile(path, CONTENT_EQUALITY_DELETE, fileFormat, null, null,
                    fieldIds, null, null, fileSize, null);
        }

        DeleteFile withEncryption(IcebergFileEncryption encryption) {
            if (this.encryption == encryption) {
                return this;
            }
            return new DeleteFile(path, content, fileFormat, positionLowerBound, positionUpperBound,
                    fieldIds, contentOffset, contentSizeInBytes, fileSize, encryption);
        }

        int getContent() {
            return content;
        }

        TIcebergDeleteFileDesc toThrift() {
            TIcebergDeleteFileDesc desc = new TIcebergDeleteFileDesc();
            desc.setPath(path);
            if (fileFormat != null) {
                desc.setFileFormat(fileFormat);
            }
            if (positionLowerBound != null) {
                desc.setPositionLowerBound(positionLowerBound);
            }
            if (positionUpperBound != null) {
                desc.setPositionUpperBound(positionUpperBound);
            }
            if (fieldIds != null) {
                desc.setFieldIds(new ArrayList<>(fieldIds));
            }
            if (contentOffset != null) {
                desc.setContentOffset(contentOffset);
            }
            if (contentSizeInBytes != null) {
                desc.setContentSizeInBytes(contentSizeInBytes);
            }
            if (encryption != null) {
                desc.setEncryptionInfo(encryption.toThrift());
            }
            desc.setContent(content);
            desc.setFileSize(fileSize);
            return desc;
        }
    }
}
