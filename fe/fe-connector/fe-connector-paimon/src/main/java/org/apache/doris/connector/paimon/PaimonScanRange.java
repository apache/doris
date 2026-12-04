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

import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPaimonBlobFileDesc;
import org.apache.doris.thrift.TPaimonDeletionFileDesc;
import org.apache.doris.thrift.TPaimonFileDesc;
import org.apache.doris.thrift.TPaimonReaderType;
import org.apache.doris.thrift.TPaimonTableDesc;
import org.apache.doris.thrift.TPaimonVectorPayload;
import org.apache.doris.thrift.TPaimonVectorPayloadType;
import org.apache.doris.thrift.TTableFormatFileDesc;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Scan range for Paimon tables.
 *
 * <p>Supports three read paths:
 * <ul>
 *   <li><b>JNI reader</b> (default): The entire Paimon {@code Split} object is serialized
 *       and sent to BE. BE calls back into Paimon Java code via JNI.
 *       Properties carry {@code paimon.split} (serialized split).</li>
 *   <li><b>Native reader</b>: When {@code DataSplit.convertToRawFiles()} succeeds and
 *       all files are ORC/Parquet. Properties carry {@code paimon.schema_id} and
 *       optional {@code paimon.deletion_file.*}.</li>
 *   <li><b>COUNT pushdown</b>: When the query is a simple COUNT(*) and the split
 *       has pre-computed merged row count. Properties carry {@code paimon.row_count}.</li>
 * </ul>
 */
public class PaimonScanRange implements ConnectorScanRange {

    private static final long serialVersionUID = 1L;

    private final String path;
    private final String vectorIdentity;
    private final long start;
    private final long length;
    private final long fileSize;
    private final String fileFormat;
    private final Map<String, String> partitionValues;
    private final Map<String, String> properties;
    private final long selfSplitWeight;
    // FIX-A1: weight denominator (legacy scan-level targetSplitSize, PaimonScanNode:499) for the FE
    // FileSplit proportional weight. -1 = not provided (SPI sentinel). Separate from the file-splitting
    // granularity used to slice native files.
    private final long targetSplitSize;
    private final List<TPaimonBlobFileDesc> blobFiles;
    private final long anchorFirstRowId;
    private final long anchorRowCount;
    private final List<Integer> blobDescriptorFieldIds;
    private final TPaimonTableDesc tableDescriptor;
    private final String readTypeJson;
    private final boolean auditRead;

    private PaimonScanRange(Builder builder) {
        this.tableDescriptor = builder.tableDescriptor;
        this.readTypeJson = builder.readTypeJson;
        this.auditRead = builder.auditRead;
        this.path = builder.path;
        this.vectorIdentity = builder.vectorIdentity;
        this.start = builder.start;
        this.length = builder.length;
        this.fileSize = builder.fileSize;
        this.fileFormat = builder.fileFormat;
        this.selfSplitWeight = builder.selfSplitWeight;
        this.targetSplitSize = builder.targetSplitSize;
        this.blobFiles = builder.blobFiles == null ? null
                : Collections.unmodifiableList(new ArrayList<>(builder.blobFiles));
        this.anchorFirstRowId = builder.anchorFirstRowId;
        this.anchorRowCount = builder.anchorRowCount;
        this.blobDescriptorFieldIds = Collections.unmodifiableList(new ArrayList<>(builder.blobDescriptorFieldIds));
        this.partitionValues = builder.partitionValues != null
                ? Collections.unmodifiableMap(builder.partitionValues)
                : Collections.emptyMap();

        Map<String, String> props = new HashMap<>();
        if (builder.paimonSplit != null) {
            props.put("paimon.split", builder.paimonSplit);
            props.put("paimon.reader_type", builder.readerType.name());
            if (builder.readerType == TPaimonReaderType.PAIMON_JNI) {
                // FE-only diagnostics: populateRangeParams does not forward this reason to BE.
                props.put(PaimonReaderRouting.REJECTION_PROPERTY, builder.rustRejectionReason.name());
            }
        }
        if (builder.vectorPayload != null) {
            props.put("paimon.vector_payload", builder.vectorPayload);
        }
        if (builder.schemaId != null) {
            props.put("paimon.schema_id", String.valueOf(builder.schemaId));
        }
        if (builder.originalFilePath != null) {
            props.put("paimon.original_file_path", builder.originalFilePath);
        }
        if (builder.deletionFilePath != null) {
            props.put("paimon.deletion_file.path", builder.deletionFilePath);
            props.put("paimon.deletion_file.offset", String.valueOf(builder.deletionFileOffset));
            props.put("paimon.deletion_file.length", String.valueOf(builder.deletionFileLength));
        }
        if (builder.rowCount != null) {
            props.put("paimon.row_count", String.valueOf(builder.rowCount));
        }
        // FE-ONLY (never reaches BE, see populateRangeParams): the paimon bucket this range's data
        // belongs to, = DataSplit.bucket(). Read by a sibling connector that plans paimon splits on
        // behalf of its own table and has to line them up with its own per-bucket state — today the
        // fluss connector, whose lake half is planned here (it binds a fluss log tail to the lake
        // splits of the SAME bucket; a lake table tiered from fluss has bucket-identical layout).
        // Set on every DataSplit-backed range, native and JNI alike. NOT set on the collapsed
        // COUNT(*) range (it stands for splits from many buckets, so any single number would be a
        // lie) nor on a non-DataSplit system split (no bucket exists). Consumers must fail loud when
        // it is absent on a range they expected to bind — silently treating that as "no state for
        // this bucket" is a wrong-results bug, not a degradation.
        if (builder.bucket != null) {
            props.put("paimon.bucket", String.valueOf(builder.bucket));
        }
        // FIX-A3: emit the self-split-weight for every JNI split, incl. weight 0. Legacy
        // PaimonScanNode.setPaimonParams:274 sets it unconditionally on the JNI branch (never on
        // native); the old `selfSplitWeight > 0` gate was a buggy is-set proxy that dropped a genuine
        // weight-0 JNI split (rowCount-0 sys split / fileSize-0 DataSplit) -> BE read the -1 "unset"
        // sentinel instead of 0, corrupting the _max_time_split_weight_counter profile. Gate on the
        // JNI marker (paimonSplit) so native splits keep parity; this is also exactly when
        // populateRangeParams reads the prop.
        if (builder.paimonSplit != null) {
            props.put("paimon.self_split_weight", String.valueOf(builder.selfSplitWeight));
        }
        this.properties = Collections.unmodifiableMap(props);
    }

    @Override
    public Optional<String> getPath() {
        return Optional.ofNullable(path);
    }

    @Override
    public String getSplitIdentity() {
        if (vectorIdentity != null) {
            return vectorIdentity;
        }
        return path != null ? path : properties.getOrDefault("paimon.split", "paimon");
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

    @Override
    public String getFileFormat() {
        return fileFormat;
    }

    @Override
    public String getTableFormatType() {
        return "paimon";
    }

    @Override
    public Map<String, String> getPartitionValues() {
        return partitionValues;
    }

    @Override
    public Map<String, String> getProperties() {
        return properties;
    }

    /**
     * The precomputed COUNT(*) row count carried by this range (the {@code paimon.row_count} prop set
     * by the count-pushdown collapse), or {@code -1} when absent. Drives the EXPLAIN
     * {@code pushdown agg=COUNT (n)} line via {@code PluginDrivenScanNode}. Only the single collapsed
     * count range carries it; every other range returns {@code -1}, preserving the {@code (-1)}
     * no-precomputed-count sentinel (e.g. deletion-vector tables).
     */
    @Override
    public long getPushDownRowCount() {
        String rowCountStr = properties.get("paimon.row_count");
        return rowCountStr != null ? Long.parseLong(rowCountStr) : -1;
    }

    /**
     * Whether this range takes BE's native (ORC/Parquet) reader: true iff it is NOT a JNI split
     * (no {@code paimon.split} property — that property gates the JNI path in
     * {@link #populateRangeParams}) AND it has a data-file path. Drives the native/total split
     * accounting for the EXPLAIN {@code paimonNativeReadSplits=<native>/<total>} line. Under
     * {@code force_jni_scanner=true} every range carries {@code paimon.split}, so all return false
     * &rarr; native count 0.
     */
    @Override
    public boolean isNativeReadRange() {
        return !properties.containsKey("paimon.split") && path != null;
    }

    @Override
    public boolean supportsBeSplitRefinement() {
        return isNativeReadRange();
    }

    @Override
    public long getSelfSplitWeight() {
        return selfSplitWeight;
    }

    @Override
    public long getTargetSplitSize() {
        return targetSplitSize;
    }

    @Override
    public String toString() {
        return "PaimonScanRange{path=" + path + ", format=" + fileFormat
                + ", start=" + start + ", length=" + length + "}";
    }

    @Override
    public void populateRangeParams(TTableFormatFileDesc formatDesc,
            TFileRangeDesc rangeDesc, TFileScanRangeParams scanParams) {
        populateRangeParams(formatDesc, rangeDesc);
        if ("PAIMON_RUST".equals(properties.get("paimon.reader_type"))) {
            scanParams.setPaimonTableDesc(Objects.requireNonNull(tableDescriptor,
                    "Rust range requires its table descriptor"));
        }
    }

    @Override
    public void populateRangeParams(TTableFormatFileDesc formatDesc,
            TFileRangeDesc rangeDesc) {
        Map<String, String> props = getProperties();
        TPaimonFileDesc fileDesc = new TPaimonFileDesc();

        String paimonSplitVal = props.get("paimon.split");
        if (paimonSplitVal != null) {
            // Logical split path: Java JNI or paimon-rust.
            rangeDesc.setFormatType(TFileFormatType.FORMAT_JNI);
            fileDesc.setReaderType(TPaimonReaderType.valueOf(props.get("paimon.reader_type")));
            fileDesc.setPaimonSplit(paimonSplitVal);
            if (readTypeJson != null) {
                fileDesc.setReadTypeJson(readTypeJson);
            }
            if (auditRead) {
                fileDesc.setAuditRead(true);
            }
            String vectorPayload = props.get("paimon.vector_payload");
            if (vectorPayload != null) {
                fileDesc.setVectorPayload(new TPaimonVectorPayload()
                        .setPayloadType(TPaimonVectorPayloadType.BUCKET_SPLIT_BYTES)
                        .setBytes(ByteBuffer.wrap(Base64.getDecoder().decode(vectorPayload))));
            }
            String weightStr = props.get("paimon.self_split_weight");
            if (weightStr != null) {
                rangeDesc.setSelfSplitWeight(Long.parseLong(weightStr));
            }
        } else {
            // Native reader path — format already set by file extension
            // FIX-READER-TYPE (3645dc94306): native (ORC/Parquet) reader stack.
            fileDesc.setReaderType(TPaimonReaderType.PAIMON_NATIVE);
            String fmt = getFileFormat();
            if ("orc".equals(fmt)) {
                rangeDesc.setFormatType(TFileFormatType.FORMAT_ORC);
            } else if ("parquet".equals(fmt)) {
                rangeDesc.setFormatType(TFileFormatType.FORMAT_PARQUET);
            }
            String schemaIdStr = props.get("paimon.schema_id");
            if (schemaIdStr != null) {
                fileDesc.setSchemaId(Long.parseLong(schemaIdStr));
            }
            String originalFilePath = props.get("paimon.original_file_path");
            if (originalFilePath != null) {
                fileDesc.setOriginalFilePath(originalFilePath);
            }
        }

        if (blobFiles != null) {
            fileDesc.setBlobFiles(blobFiles);
            fileDesc.setAnchorFirstRowId(anchorFirstRowId);
            fileDesc.setAnchorRowCount(anchorRowCount);
        }
        if (!blobDescriptorFieldIds.isEmpty()) {
            fileDesc.setBlobDescriptorFieldIds(blobDescriptorFieldIds);
        }
        fileDesc.setFileFormat(getFileFormat());

        // Deletion file
        String deletionPath = props.get("paimon.deletion_file.path");
        if (deletionPath != null) {
            TPaimonDeletionFileDesc deletionFile =
                    new TPaimonDeletionFileDesc();
            deletionFile.setPath(deletionPath);
            deletionFile.setOffset(Long.parseLong(
                    props.getOrDefault("paimon.deletion_file.offset", "0")));
            deletionFile.setLength(Long.parseLong(
                    props.getOrDefault("paimon.deletion_file.length", "0")));
            fileDesc.setDeletionFile(deletionFile);
        }

        // Row count for count pushdown
        String rowCountStr = props.get("paimon.row_count");
        if (rowCountStr != null) {
            formatDesc.setTableLevelRowCount(Long.parseLong(rowCountStr));
        } else {
            formatDesc.setTableLevelRowCount(-1);
        }

        formatDesc.setPaimonParams(fileDesc);

        // Partition values
        Map<String, String> partValues = getPartitionValues();
        if (partValues != null && !partValues.isEmpty()) {
            List<String> pathKeys = new ArrayList<>();
            List<String> pathValues = new ArrayList<>();
            List<Boolean> pathIsNull = new ArrayList<>();
            for (Map.Entry<String, String> entry : partValues.entrySet()) {
                // Paimon partition values are already TYPED: the per-type serializer
                // (PaimonScanPlanProvider.serializePartitionValue) returns Java null for a genuine
                // null and the literal toString() otherwise — a null is never a Hive directory
                // sentinel. So derive isNull from the Java null ONLY, matching legacy
                // PaimonScanNode.setScanParams (source/PaimonScanNode.java:323-326). Do NOT reuse hudi's
                // directory-name rule (HudiScanRange.populateRangeParams): its
                // __HIVE_DEFAULT_PARTITION__/"\N" coercion is correct for path-encoded partitions but
                // here would turn a genuine literal partition value of "\N" or
                // "__HIVE_DEFAULT_PARTITION__" into SQL NULL. BE ignores the rendered string when
                // isNull=true, so "" matches legacy.
                String value = entry.getValue();
                pathKeys.add(entry.getKey());
                pathValues.add(value != null ? value : "");
                pathIsNull.add(value == null);
            }
            rangeDesc.setColumnsFromPathKeys(pathKeys);
            rangeDesc.setColumnsFromPath(pathValues);
            rangeDesc.setColumnsFromPathIsNull(pathIsNull);
        }
    }

    /** Builder for constructing PaimonScanRange instances. */
    public static class Builder {
        private String path;
        private long start;
        private long length = -1;
        private long fileSize = -1;
        // Every production caller sets fileFormat explicitly to the real data-file format.
        private String fileFormat = "";
        private Map<String, String> partitionValues;
        private long selfSplitWeight;
        // -1 = not provided (SPI sentinel). NOT 0: a 0 denominator is invalid (would divide-by-zero), unlike
        // selfSplitWeight whose 0 is a legitimate empty-file / 0-row weight.
        private long targetSplitSize = -1;

        // JNI reader fields
        private String paimonSplit;
        private String vectorPayload;
        private String vectorIdentity;
        private TPaimonTableDesc tableDescriptor;
        private String readTypeJson;
        private boolean auditRead;
        private TPaimonReaderType readerType = TPaimonReaderType.PAIMON_JNI;
        private PaimonRustReaderReason rustRejectionReason = PaimonRustReaderReason.UNSUPPORTED_SPLIT;

        // Native reader fields
        private List<TPaimonBlobFileDesc> blobFiles;
        private long anchorFirstRowId;
        private long anchorRowCount;
        private List<Integer> blobDescriptorFieldIds = Collections.emptyList();
        private Long schemaId;
        private String originalFilePath;
        private String deletionFilePath;
        private long deletionFileOffset;
        private long deletionFileLength;

        // COUNT pushdown
        private Long rowCount;

        // Bucket of the backing DataSplit; null for splits that have none (see the props comment).
        private Integer bucket;

        public Builder path(String path) {
            this.path = path;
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

        public Builder partitionValues(Map<String, String> partitionValues) {
            this.partitionValues = partitionValues;
            return this;
        }

        public Builder selfSplitWeight(long selfSplitWeight) {
            this.selfSplitWeight = selfSplitWeight;
            return this;
        }

        public Builder targetSplitSize(long targetSplitSize) {
            this.targetSplitSize = targetSplitSize;
            return this;
        }

        Builder rustRejectionReason(PaimonRustReaderReason reason) {
            this.rustRejectionReason = reason;
            return this;
        }

        public Builder paimonSplit(String paimonSplit) {
            this.paimonSplit = paimonSplit;
            return this;
        }

        public Builder tableDescriptor(TPaimonTableDesc descriptor) {
            this.tableDescriptor = descriptor;
            return this;
        }

        public Builder readTypeJson(String json) {
            this.readTypeJson = json;
            return this;
        }

        public Builder auditRead(boolean auditRead) {
            this.auditRead = auditRead;
            return this;
        }

        public Builder rustSplit(String paimonSplit) {
            this.paimonSplit = paimonSplit;
            this.readerType = TPaimonReaderType.PAIMON_RUST;
            return this;
        }

        /** A preplanned PK-vector bucket uses Rust exclusively; it has no JNI fallback. */
        public Builder vectorSplit(byte[] payload, String identity) {
            // An old BE sees the empty DataSplit and fails rather than reading unfiltered rows.
            rustSplit("");
            this.vectorPayload = Base64.getEncoder().encodeToString(payload);
            this.vectorIdentity = identity;
            return this;
        }

        public Builder blobFiles(List<TPaimonBlobFileDesc> files, long firstRowId, long rowCount) {
            this.blobFiles = files;
            this.anchorFirstRowId = firstRowId;
            this.anchorRowCount = rowCount;
            return this;
        }

        public Builder blobDescriptorFieldIds(List<Integer> ids) {
            this.blobDescriptorFieldIds = ids;
            return this;
        }

        public Builder schemaId(long schemaId) {
            this.schemaId = schemaId;
            return this;
        }

        public Builder originalFilePath(String originalFilePath) {
            this.originalFilePath = originalFilePath;
            return this;
        }

        public Builder deletionFile(String path, long offset, long length) {
            this.deletionFilePath = path;
            this.deletionFileOffset = offset;
            this.deletionFileLength = length;
            return this;
        }

        public Builder rowCount(long rowCount) {
            this.rowCount = rowCount;
            return this;
        }

        public Builder bucket(int bucket) {
            this.bucket = bucket;
            return this;
        }

        public PaimonScanRange build() {
            return new PaimonScanRange(this);
        }
    }
}
