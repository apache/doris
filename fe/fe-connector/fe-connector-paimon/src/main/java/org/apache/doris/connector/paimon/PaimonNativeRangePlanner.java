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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.foundation.format.AvroFileSplitSize;

import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongUnaryOperator;
import java.util.function.UnaryOperator;

/** Expands the raw files of a native DataSplit, keeping each deletion vector with its file. */
final class PaimonNativeRangePlanner {
    private static final String MAX_INITIAL_FILE_SPLIT_SIZE = "max_initial_file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_NUM = "max_initial_file_split_num";
    private static final String MAX_FILE_SPLIT_NUM = "max_file_split_num";
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE = 32L * 1024 * 1024;
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM = 200L;
    private static final long DEFAULT_MAX_FILE_SPLIT_NUM = 100000L;

    private final String defaultFileFormat;
    private final UnaryOperator<String> normalizeUri;
    private final List<Integer> blobDescriptorFieldIds;
    private final long weightDenominator;
    private final long coarseSize;
    private final LongUnaryOperator resolveSize;
    // Resolving a target visits every split. Cache the regular and coarse targets for this scan.
    private final Map<Long, Long> targetSizes = new HashMap<>();

    PaimonNativeRangePlanner(String defaultFileFormat, UnaryOperator<String> normalizeUri,
            List<Integer> blobDescriptorFieldIds, long weightDenominator, long coarseSize,
            LongUnaryOperator resolveSize) {
        this.defaultFileFormat = defaultFileFormat;
        this.normalizeUri = normalizeUri;
        this.blobDescriptorFieldIds = blobDescriptorFieldIds;
        this.weightDenominator = weightDenominator;
        this.coarseSize = coarseSize;
        this.resolveSize = resolveSize;
    }

    void addRanges(List<ConnectorScanRange> ranges, DataSplit split, List<RawFile> files,
            Map<String, String> partitionValues) {
        List<DeletionFile> deletions = split.deletionFiles().orElse(Collections.emptyList());
        for (int i = 0; i < files.size(); i++) {
            RawFile file = files.get(i);
            DeletionFile deletion = i < deletions.size() ? deletions.get(i) : null;
            ranges.addAll(planFile(file, deletion, partitionValues, split.bucket()));
        }
    }

    List<PaimonScanRange> planFile(RawFile file, DeletionFile deletionFile,
            Map<String, String> partitionValues, int bucket) {
        long coarse = coarseSplitSizeForRawFile(file.path(), defaultFileFormat, coarseSize);
        long targetSize = targetSizes.computeIfAbsent(coarse, resolveSize::applyAsLong);
        // Each OCF range walks the prefix to prove block ownership and absolute row ids.
        // Keep zero as the whole-file sentinel used for aggregate reads.
        if (PaimonNativeReadChecks.isAvro(file) && targetSize > 0) {
            targetSize = AvroFileSplitSize.bounded(file.length(), targetSize);
        }
        long weight = coarse > 0 ? coarse : weightDenominator;
        List<PaimonScanRange> result = new ArrayList<>();
        for (long[] offset : computeFileSplitOffsets(file.length(), targetSize)) {
            result.add(buildRange(file, deletionFile, partitionValues, bucket, offset[0], offset[1], weight));
        }
        return result;
    }

    PaimonScanRange buildRange(RawFile file, DeletionFile deletionFile, Map<String, String> partitionValues,
            int bucket, long start, long length, long weightDenominator) {
        String fileFormat = getFileFormatBySuffix(file.path()).orElse(defaultFileFormat);
        long selfSplitWeight = length + (deletionFile != null ? deletionFile.length() : 0);
        PaimonScanRange.Builder builder = new PaimonScanRange.Builder()
                .path(normalizeUri.apply(file.path()))
                .originalFilePath(file.path())
                .start(start)
                .length(length)
                .fileSize(file.length())
                .fileFormat(fileFormat)
                .partitionValues(partitionValues)
                .selfSplitWeight(selfSplitWeight)
                .targetSplitSize(weightDenominator)
                .schemaId(file.schemaId())
                .blobDescriptorFieldIds(blobDescriptorFieldIds)
                .bucket(bucket);
        if (deletionFile != null) {
            builder.deletionFile(
                    normalizeUri.apply(deletionFile.path()),
                    deletionFile.offset(), deletionFile.length());
        }
        return builder.build();
    }

    // Match FileSplitter's 10% tail rule. A nonpositive target keeps COUNT(*) files whole.
    static List<long[]> computeFileSplitOffsets(long fileLength, long targetSplitSize) {
        List<long[]> result = new ArrayList<>();
        if (fileLength <= 0) {
            return result;
        }
        if (targetSplitSize <= 0) {
            result.add(new long[] {0L, fileLength});
            return result;
        }
        long bytesRemaining;
        for (bytesRemaining = fileLength;
                (double) bytesRemaining / (double) targetSplitSize > 1.1D;
                bytesRemaining -= targetSplitSize) {
            result.add(new long[] {fileLength - bytesRemaining, targetSplitSize});
        }
        if (bytesRemaining != 0L) {
            result.add(new long[] {fileLength - bytesRemaining, bytesRemaining});
        }
        return result;
    }

    static long coarseSplitSizeForRawFile(String path, String defaultFileFormat, long coarseSize) {
        if (coarseSize <= 0) {
            return -1;
        }
        String format = getFileFormatBySuffix(path).orElse(defaultFileFormat);
        return "parquet".equals(format) || "orc".equals(format) ? coarseSize : -1;
    }

    static Optional<String> getFileFormatBySuffix(String path) {
        if (path == null) {
            return Optional.empty();
        }
        String lower = path.toLowerCase();
        if (lower.endsWith(".avro")) {
            return Optional.of("avro");
        } else if (lower.endsWith(".orc")) {
            return Optional.of("orc");
        } else if (lower.endsWith(".parquet") || lower.endsWith(".parq")) {
            return Optional.of("parquet");
        }
        return Optional.empty();
    }

    static long determineTargetSplitSize(long fileSplitSize, long maxInitialSplitSize, long maxSplitSize,
            long maxInitialSplitNum, long maxFileSplitNum, long totalNativeFileSize) {
        if (fileSplitSize > 0) {
            return fileSplitSize;
        }
        long result = (totalNativeFileSize >= maxSplitSize * maxInitialSplitNum)
                ? maxSplitSize : maxInitialSplitSize;
        if (maxFileSplitNum > 0 && totalNativeFileSize > 0) {
            long minSplitSizeForMaxNum = (totalNativeFileSize + maxFileSplitNum - 1L) / maxFileSplitNum;
            result = Math.max(result, minSplitSizeForMaxNum);
        }
        return result;
    }

    // Bound the number of ranges using the total size of all native-eligible files in this scan.
    static long resolveTargetSplitSize(ConnectorSession session, List<DataSplit> dataSplits, long coarseSplitSize) {
        long totalNativeFileSize = 0;
        for (DataSplit dataSplit : dataSplits) {
            Optional<List<RawFile>> rawFiles = dataSplit.convertToRawFiles();
            if (!PaimonNativeReadChecks.supportNativeReader(rawFiles)) {
                continue;
            }
            for (RawFile file : rawFiles.get()) {
                totalNativeFileSize += file.fileSize();
            }
        }
        long maxFileSplitNum = PaimonScanUtils.sessionLong(session, MAX_FILE_SPLIT_NUM, DEFAULT_MAX_FILE_SPLIT_NUM);
        if (coarseSplitSize > 0) {
            // The dedicated target replaces file_split_size, but keeps the count-derived bound.
            return maxFileSplitNum > 0 && totalNativeFileSize > 0
                    ? Math.max(coarseSplitSize, (totalNativeFileSize + maxFileSplitNum - 1L) / maxFileSplitNum)
                    : coarseSplitSize;
        }
        return determineTargetSplitSize(
                PaimonScanUtils.sessionLong(session, PaimonScanUtils.FILE_SPLIT_SIZE, 0L),
                PaimonScanUtils.sessionLong(session, MAX_INITIAL_FILE_SPLIT_SIZE, DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE),
                PaimonScanUtils.sessionLong(session, PaimonScanUtils.MAX_FILE_SPLIT_SIZE,
                        PaimonScanUtils.DEFAULT_MAX_FILE_SPLIT_SIZE),
                PaimonScanUtils.sessionLong(session, MAX_INITIAL_FILE_SPLIT_NUM, DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM),
                maxFileSplitNum,
                totalNativeFileSize);
    }
}
