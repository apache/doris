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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.hash.Hashing;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** One logical change per source file, one cleanup owner per physical output. Guarded by the transaction. */
final class DeltaLakeRowChangeReports {
    private static final long MAX_FRAME_BYTES = 1L << 30;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final String root;
    private final String queryId;
    private final Map<String, TDeltaLakeDeleteTargetFile> candidates;
    private final int prefixLength;
    private final DeltaLakeWriteSchema schema;
    private final boolean cdf;
    private final WriteOperation operation;
    private final boolean writeVectors;
    private final Map<String, Long> survivors = new HashMap<>();
    private final Map<String, Images> before = new HashMap<>();
    private final Map<Partition, Images> newData = new HashMap<>();
    private final Map<Partition, Images> after = new HashMap<>();
    private final Map<String, TDeltaLakeCommitData> changes = new HashMap<>();
    private final Map<String, VectorFile> vectors = new HashMap<>();
    private long retired;
    private long updated;
    private long postimages;
    private long inserted;

    // A partition move has its preimage under the source partition and its postimage
    // under the new key. Keep the original null mask distinct from an empty string.
    private record Partition(List<String> values, List<Boolean> nulls) {
    }

    private record Images(long count, long updates) {
        Images plus(Images other) {
            return new Images(Math.addExact(count, other.count), Math.addExact(updates, other.updates));
        }
    }

    DeltaLakeRowChangeReports(String location, String queryId, Map<String, TDeltaLakeDeleteTargetFile> candidates,
            int prefixLength) {
        this(location, queryId, candidates, prefixLength, null, false);
    }

    DeltaLakeRowChangeReports(String location, String queryId, Map<String, TDeltaLakeDeleteTargetFile> candidates,
            int prefixLength, DeltaLakeWriteSchema rewrite, boolean cdf) {
        this(location, queryId, candidates, prefixLength, rewrite, cdf, WriteOperation.DELETE, rewrite == null);
    }

    DeltaLakeRowChangeReports(String location, String queryId, Map<String, TDeltaLakeDeleteTargetFile> candidates,
            int prefixLength, DeltaLakeWriteSchema schema, boolean cdf, WriteOperation operation,
            boolean writeVectors) {
        this.root = location.endsWith("/") ? location : location + "/";
        this.queryId = queryId;
        this.candidates = candidates;
        this.prefixLength = prefixLength;
        this.schema = schema;
        this.cdf = cdf;
        this.operation = operation;
        this.writeVectors = writeVectors;
    }

    DeltaLakeWriteSchema writeSchema() {
        return schema;
    }

    boolean writesVectors() {
        return writeVectors;
    }

    WriteOperation operation() {
        return operation;
    }

    long affectedRows() {
        // The exchange can send the two images to different workers. Count an update
        // only at the source, regardless of which worker sent its report first.
        return Math.addExact(retired, inserted);
    }

    Map<String, String> operationMetrics() {
        return switch (operation) {
            case DELETE -> Map.of("numDeletedRows", Long.toString(retired));
            case UPDATE -> Map.of("numUpdatedRows", Long.toString(updated));
            case MERGE -> Map.of("numTargetRowsInserted", Long.toString(inserted),
                    "numTargetRowsUpdated", Long.toString(updated),
                    "numTargetRowsDeleted", Long.toString(retired - updated));
            default -> throw new IllegalStateException("Unexpected Delta row change: " + operation);
        };
    }

    Map<String, TDeltaLakeCommitData> changes() {
        return changes;
    }

    TDeltaLakeDeleteTargetFile target(String path) {
        return candidates.get(path);
    }

    // The exact validated physical files are available on rollback, including incomplete packs.
    Map<String, VectorFile> vectors() {
        return vectors;
    }

    void add(TDeltaLakeCommitData item) {
        if (!item.isSetEntryType() || !item.isSetReferencedDataFilePath()) {
            throw new DorisConnectorException("Missing Delta " + operation + " entry type or source");
        }
        String path = item.getReferencedDataFilePath();
        TDeltaLakeDeleteTargetFile target = candidates.get(path);
        if (target == null || !path.equals(target.getOriginalFilePath())) {
            throw new DorisConnectorException("Unknown Delta " + operation + " target: " + path);
        }
        TDeltaLakeCommitData previous = changes.get(path);
        if (previous != null) {
            if (!previous.equals(item)) {
                throw new DorisConnectorException("Conflicting Delta " + operation + " reports for " + path);
            }
            return;
        }
        long count = item.getSourceNumRecords();
        long old = target.isSetExistingDeletionVector() ? target.getExistingDeletionVector().getCardinality() : 0;
        long hits = item.getAffectedRows();
        if (!item.isSetSourceNumRecords() || count <= 0 || target.isSetNumRecords() && target.getNumRecords() != count
                || old < 0 || old >= count || !item.isSetAffectedRows() || hits <= 0 || hits > count - old
                || item.isSetRowCount() || item.isSetPartitionValues() || item.isSetPartitionNullMask()
                || item.isSetModificationTime() || item.isSetColumnStats()) {
            throw new DorisConnectorException("Invalid Delta " + operation + " source counts or fields for " + path);
        }
        long updates = imageCounts(item, hits).updates();
        long total = Math.addExact(retired, hits);
        if (item.getEntryType() == TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE) {
            if (writeVectors && hits != count - old || item.isSetFilePath() || item.isSetFileSize()
                    || item.isSetDvUuidEncoded()
                    || item.isSetDvSizeInBytes() || item.isSetDvCardinality() || item.isSetDvOffset()) {
                throw new DorisConnectorException("Invalid Delta " + operation + " whole-file removal: " + path);
            }
        } else if (item.getEntryType() == TDeltaLakeCommitEntryType.UPDATE_DELETION_VECTOR) {
            if (!writeVectors || hits == count - old || !item.isSetDvCardinality()
                    || item.getDvCardinality() != hits + old) {
                throw new DorisConnectorException("Invalid merged Delta deletion vector cardinality: " + path);
            }
            addFrame(item);
        } else {
            throw new DorisConnectorException("Unexpected Delta " + operation + " entry type " + item.getEntryType());
        }
        changes.put(path, item);
        retired = total;
        updated = Math.addExact(updated, updates);
    }

    private Images imageCounts(TDeltaLakeCommitData item, long rows) {
        long updates = item.getUpdatedRows();
        if (item.isSetUpdatedRows() != (operation != WriteOperation.DELETE)
                || updates < 0 || updates > rows || operation == WriteOperation.UPDATE && updates != rows) {
            throw new DorisConnectorException("Invalid Delta " + operation + " update count for "
                    + (item.isSetReferencedDataFilePath() ? item.getReferencedDataFilePath() : item.getFilePath()));
        }
        return new Images(rows, updates);
    }

    // Physical output paths have already been validated and de-duplicated by the transaction.
    void addData(TDeltaLakeCommitData file) {
        String path = file.getReferencedDataFilePath();
        boolean event = file.getEntryType() == TDeltaLakeCommitEntryType.ADD_CDC_FILE;
        if (schema == null || file.isSetAffectedRows() || file.isSetSourceNumRecords()
                || file.isSetDvOffset() || file.isSetDvSizeInBytes() || file.isSetDvUuidEncoded()
                || file.isSetDvCardinality()) {
            throw new DorisConnectorException("Invalid replacement file for Delta " + operation + ": "
                    + file.getFilePath());
        }
        if (event && (!cdf || file.isSetColumnStats())) {
            throw new DorisConnectorException("Unexpected Delta CDC output for " + file.getFilePath());
        }
        if (path == null && operation != WriteOperation.DELETE) {
            var counts = imageCounts(file, file.getRowCount());
            if (cdf) {
                var key = new Partition(file.getPartitionValues(), file.getPartitionNullMask());
                (event ? after : newData).merge(key, counts, Images::plus);
            }
            if (!event) {
                postimages = Math.addExact(postimages, counts.updates());
                inserted = Math.addExact(inserted, counts.count() - counts.updates());
            }
            return;
        }
        var target = path == null ? null : candidates.get(path);
        if (target == null || !target.getPartitionValues().equals(file.getPartitionValues())
                || !target.getPartitionNullMask().equals(file.getPartitionNullMask())) {
            throw new DorisConnectorException("Invalid replacement file or Delta partition for " + path);
        }
        if (event) {
            before.merge(path, imageCounts(file, file.getRowCount()), Images::plus);
        } else {
            if (writeVectors || file.isSetUpdatedRows()) {
                throw new DorisConnectorException("Unexpected Delta survivor file for " + path);
            }
            survivors.merge(path, file.getRowCount(), Math::addExact);
        }
    }

    private void addFrame(TDeltaLakeCommitData item) {
        long size = item.getFileSize();
        int start = item.getDvOffset();
        long length = item.getDvSizeInBytes() + 8L;
        if (!item.isSetFileSize() || size <= 0 || size > Integer.MAX_VALUE || !item.isSetDvOffset() || start < 1
                || !item.isSetDvSizeInBytes() || item.getDvSizeInBytes() < 16 || length > MAX_FRAME_BYTES
                || start + length > size || !item.isSetDvUuidEncoded() || !item.isSetFilePath()) {
            throw new DorisConnectorException("Invalid Delta deletion vector frame range");
        }
        String path = item.getFilePath();
        VectorFile file = vectors.get(path);
        if (file == null) {
            verifyOwner(item.getDvUuidEncoded(), path);
            file = new VectorFile(size, item.getDvUuidEncoded());
            vectors.put(path, file);
        } else if (file.size != size || !file.encoded.equals(item.getDvUuidEncoded())) {
            throw new DorisConnectorException("Conflicting Delta deletion vector file reports: " + path);
        }
        file.addFrame(start, start + length);
    }

    private void verifyOwner(String encoded, String path) {
        if (encoded.length() != prefixLength + 20) {
            throw new DorisConnectorException("Invalid Delta deletion vector prefix length");
        }
        String prefix = encoded.substring(0, prefixLength);
        UUID uuid = DeltaKernelCompat.vectorUuid(encoded.substring(prefixLength));
        String expected = root + (prefix.isEmpty() ? "" : prefix + "/") + "deletion_vector_" + uuid + ".bin";
        if (!prefix.matches("[0-9a-f]*") || !path.equals(expected) || uuid.version() != 4 || uuid.variant() != 2) {
            throw new DorisConnectorException("Unexpected Delta deletion vector path: " + path);
        }
        // Mirror delta_vector_uuid. Random UUID suffixes differentiate concurrent BE writers.
        byte[] raw = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits()).array();
        byte[] digest = Hashing.sha256().newHasher().putString(queryId, StandardCharsets.US_ASCII)
                .putBytes(raw, 6, 10).hash().asBytes();
        if (!java.util.Arrays.equals(raw, 0, 6, digest, 0, 6)) {
            throw new DorisConnectorException("Delta deletion vector does not belong to the current query: " + path);
        }
    }

    void validateComplete() {
        if (updated != postimages) {
            throw new DorisConnectorException("Delta update image count mismatch: retired " + updated
                    + ", written " + postimages);
        }
        if (cdf && !newData.equals(after)) {
            throw new DorisConnectorException("Delta CDC postimages do not match the new rows by partition");
        }
        if (!changes.keySet().containsAll(survivors.keySet()) || !changes.keySet().containsAll(before.keySet())) {
            throw new DorisConnectorException("Delta replacement without a source removal");
        }
        for (var entry : changes.entrySet()) {
            String path = entry.getKey();
            if (!writeVectors) {
                var file = candidates.get(path);
                long old = file.isSetExistingDeletionVector() ? file.getExistingDeletionVector().getCardinality() : 0;
                long expected = entry.getValue().getSourceNumRecords() - old - entry.getValue().getAffectedRows();
                if (survivors.getOrDefault(path, 0L) != expected) {
                    throw new DorisConnectorException("Delta rewrite survivor count mismatch: " + path);
                }
            }
            if (cdf && !new Images(entry.getValue().getAffectedRows(), entry.getValue().getUpdatedRows())
                    .equals(before.get(path))) {
                throw new DorisConnectorException("Delta rewrite CDC count mismatch: " + path);
            }
        }
        for (var entry : vectors.entrySet()) {
            VectorFile file = entry.getValue();
            if (file.covered != file.size) {
                throw new DorisConnectorException("Incomplete Delta deletion vector report: " + entry.getKey());
            }
        }
    }

    static String widenStats(String json, long records, long oldDeleted) throws IOException {
        JsonNode node = json == null ? JSON.createObjectNode() : JSON.readTree(json);
        if (!(node instanceof ObjectNode stats)) {
            throw new DorisConnectorException("Expected a Delta file statistics object");
        }
        JsonNode count = stats.get("numRecords");
        if (count != null && !count.isNull()
                && (!count.isIntegralNumber() || !count.canConvertToLong() || count.longValue() != records)) {
            throw new DorisConnectorException("Delta source row count changed");
        }
        JsonNode tight = stats.get("tightBounds");
        if (tight != null && !tight.isNull() && !tight.isBoolean()) {
            throw new DorisConnectorException("Invalid Delta tightBounds flag");
        }
        if (stats.get("nullCount") instanceof ObjectNode nulls) {
            long allNull = tight != null && tight.booleanValue() ? records - oldDeleted : records;
            widenNullCounts(nulls, allNull, records);
        }
        stats.put("numRecords", records);
        stats.put("tightBounds", false);
        return JSON.writeValueAsString(stats);
    }

    // A tight count of all live rows means all null. A wide count must use the physical
    // count to keep that meaning. Mixed counts continue to describe an unknown distribution.
    private static void widenNullCounts(ObjectNode counts, long allNull, long records) {
        counts.fields().forEachRemaining(field -> {
            JsonNode value = field.getValue();
            if (value instanceof ObjectNode nested) {
                widenNullCounts(nested, allNull, records);
            } else if (!value.isNull()) {
                if (!value.isIntegralNumber() || !value.canConvertToLong()
                        || value.longValue() < 0 || value.longValue() > allNull) {
                    throw new DorisConnectorException("Invalid Delta null count for " + field.getKey());
                }
                if (value.longValue() == allNull && allNull != records) {
                    counts.put(field.getKey(), records);
                }
            }
        });
    }

    static final class VectorFile {
        final long size;
        private final String encoded;
        private final TreeMap<Integer, Long> ranges = new TreeMap<>();
        private long covered = 1; // File format version byte.

        private VectorFile(long size, String encoded) {
            this.size = size;
            this.encoded = encoded;
        }

        void addFrame(int start, long end) {
            var left = ranges.floorEntry(start);
            var right = ranges.ceilingKey(start);
            if (left != null && left.getValue() > start || right != null && end > right) {
                throw new DorisConnectorException("Overlapping Delta deletion vector frames at offset " + start);
            }
            ranges.put(start, end);
            covered += end - start;
        }
    }
}
