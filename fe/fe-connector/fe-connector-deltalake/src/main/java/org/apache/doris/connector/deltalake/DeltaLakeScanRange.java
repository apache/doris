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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.thrift.TDeltaLakeDeletionVectorDesc;
import org.apache.doris.thrift.TDeltaLakeFileDesc;
import org.apache.doris.thrift.TDeltaLakeSysTableBatch;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** A native Parquet byte range. Partition values and deletion vectors describe the whole data file. */
final class DeltaLakeScanRange implements ConnectorScanRange {
    private static final long serialVersionUID = 1L;
    private static final HexFormat HEX = HexFormat.of().withUpperCase();
    private final String path;
    private final long start;
    private final long length;
    private final long fileSize;
    private final long modificationTime;
    private final long targetSize;
    private final Map<String, String> partitions;
    private final Set<String> varbinaryPartitions;
    private final TDeltaLakeFileDesc descriptor;
    private final long rowCount;

    DeltaLakeScanRange(String path, long start, long length, long fileSize, long modificationTime,
            long targetSize, Map<String, String> partitions, TDeltaLakeFileDesc descriptor) {
        this(path, start, length, fileSize, modificationTime, targetSize, partitions, descriptor, Set.of());
    }

    DeltaLakeScanRange(String path, long start, long length, long fileSize, long modificationTime,
            long targetSize, Map<String, String> partitions, TDeltaLakeFileDesc descriptor,
            Set<String> varbinaryPartitions) {
        this(path, start, length, fileSize, modificationTime, targetSize, partitions, descriptor, varbinaryPartitions,
                -1);
    }

    private DeltaLakeScanRange(String path, long start, long length, long fileSize, long modificationTime,
            long targetSize, Map<String, String> partitions, TDeltaLakeFileDesc descriptor,
            Set<String> varbinaryPartitions, long rowCount) {
        this.path = path;
        this.start = start;
        this.length = length;
        this.fileSize = fileSize;
        this.modificationTime = modificationTime;
        this.targetSize = targetSize;
        this.partitions = Collections.unmodifiableMap(new LinkedHashMap<>(partitions));
        this.varbinaryPartitions = Set.copyOf(varbinaryPartitions);
        this.descriptor = descriptor.deepCopy();
        this.rowCount = rowCount;
    }

    static DeltaLakeScanRange systemTable(String name, long splitId, TDeltaLakeSysTableBatch batch) {
        String path = "file:///__doris_delta_" + name + "__/" + splitId;
        TDeltaLakeFileDesc descriptor = new TDeltaLakeFileDesc().setSysTableBatch(batch);
        return new DeltaLakeScanRange(path, 0, batch.getRowsSize(), batch.getRowsSize(), 0, 0, Map.of(), descriptor);
    }

    DeltaLakeScanRange withByteRange(long offset, long size) {
        if (rowCount == -1 && start == offset && length == size) {
            return this;
        }
        return new DeltaLakeScanRange(path, offset, size, fileSize, modificationTime, targetSize,
                partitions, descriptor, varbinaryPartitions, -1);
    }

    DeltaLakeScanRange withRowCount(long count) {
        return new DeltaLakeScanRange(path, start, length, fileSize, modificationTime, targetSize,
                partitions, descriptor, varbinaryPartitions, count);
    }

    // Conservative range-payload estimate for the planning memo. Count shared strings per range;
    // the separate entry/range limits also bound empty plans and heavily split single files.
    long estimatedRetainedBytes() {
        long bytes = 256L + JvmSizeUtils.stringSize(path);
        for (Map.Entry<String, String> partition : partitions.entrySet()) {
            bytes += 64L + JvmSizeUtils.stringSize(partition.getKey())
                    + JvmSizeUtils.stringSize(partition.getValue());
        }
        if (descriptor.isSetDeletionVector()) {
            TDeltaLakeDeletionVectorDesc dv = descriptor.getDeletionVector();
            bytes += 128L + JvmSizeUtils.stringSize(dv.getPath());
            if (dv.isSetInlineData()) {
                bytes += JvmSizeUtils.byteArraySize(dv.bufferForInlineData().remaining());
            }
        }
        return bytes;
    }

    @Override
    public long getPushDownRowCount() {
        return rowCount;
    }

    @Override
    public boolean isNativeReadRange() {
        return true;
    }

    @Override
    public Optional<String> getPath() {
        return Optional.of(path);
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
    public long getModificationTime() {
        return modificationTime;
    }

    @Override
    public long getSelfSplitWeight() {
        return length;
    }

    @Override
    public long getTargetSplitSize() {
        return targetSize;
    }

    @Override
    public String getFileFormat() {
        return "parquet";
    }

    @Override
    public String getTableFormatType() {
        if (descriptor.isSetOriginalFilePath()) {
            return "deltalake_delete";
        }
        // An older BE must reject CDF splits instead of silently treating them as ordinary data.
        return descriptor.isSetCdf() ? "deltalake_cdf" : "deltalake";
    }

    @Override
    public Map<String, String> getPartitionValues() {
        return partitions;
    }

    @Override
    public boolean isPartitionBearing() {
        // Delta log values are authoritative, including for a table with no partition columns.
        return true;
    }

    @Override
    public Map<String, String> getProperties() {
        return Collections.emptyMap();
    }

    @Override
    public void populateRangeParams(TTableFormatFileDesc formatDesc, TFileRangeDesc rangeDesc) {
        formatDesc.setDeltalakeParams(descriptor.deepCopy());
        formatDesc.setTableLevelRowCount(rowCount);
        rangeDesc.setFormatType(TFileFormatType.FORMAT_PARQUET);
        List<String> keys = new ArrayList<>(partitions.size());
        List<String> values = new ArrayList<>(partitions.size());
        List<Boolean> nulls = new ArrayList<>(partitions.size());
        partitions.forEach((key, value) -> {
            keys.add(key);
            nulls.add(value == null);
            // The BE VARBINARY partition reader decodes a 0x-prefixed hex string. Keep the log value
            // for FE partition names and predicates, and use the separate null flag for SQL NULL.
            if (value != null && varbinaryPartitions.contains(key)) {
                values.add("0x" + HEX.formatHex(value.getBytes(StandardCharsets.UTF_8)));
            } else {
                values.add(value == null ? "" : value);
            }
        });
        // Override generic Hive path decoding, preserving literal null-sentinel strings as strings.
        rangeDesc.setColumnsFromPathKeys(keys);
        rangeDesc.setColumnsFromPath(values);
        rangeDesc.setColumnsFromPathIsNull(nulls);
    }
}
