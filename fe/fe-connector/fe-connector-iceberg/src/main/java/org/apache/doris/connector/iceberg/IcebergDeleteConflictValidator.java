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

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.PeekingIterator;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.InternalData;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.ManifestReaderAccess;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotAncestryValidator;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.util.ContentFileUtil;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Checks delete files added since the statement's read snapshot, also on RowDelta replay. */
final class IcebergDeleteConflictValidator implements SnapshotAncestryValidator {
    private final Table table;
    private final Long baseSnapshotId;
    private final Expression filter;
    private final List<DeleteFile> rowLocalDeletes;
    private final boolean serializable;
    private final Map<Integer, PartitionFilter> partitions = new HashMap<>();
    private ListMultimap<String, DeleteFile> deletesByPath;
    private InclusiveMetricsEvaluator equalityMetrics;

    IcebergDeleteConflictValidator(Table table, Long baseSnapshotId, Expression filter,
            List<DeleteFile> rowLocalDeletes, boolean serializable) {
        this.table = table;
        this.baseSnapshotId = baseSnapshotId;
        this.filter = filter;
        this.rowLocalDeletes = rowLocalDeletes;
        this.serializable = serializable;
    }

    @Override
    public boolean validate(Iterable<Snapshot> history) {
        for (Snapshot snapshot : history) {
            if (baseSnapshotId != null && snapshot.snapshotId() == baseSnapshotId) {
                break;
            }
            String operation = snapshot.operation();
            if (DataOperations.APPEND.equals(operation) || DataOperations.REPLACE.equals(operation)) {
                continue;
            }
            for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
                if (manifest.snapshotId() == snapshot.snapshotId() && manifest.hasAddedFiles()) {
                    validateManifest(manifest, operation);
                }
            }
        }
        return true;
    }

    private void validateManifest(ManifestFile manifest, String operation) {
        PartitionFilter scope = partitions.computeIfAbsent(manifest.partitionSpecId(),
                id -> new PartitionFilter(table.specs().get(id), filter));
        if (!scope.manifests.eval(manifest)) {
            return;
        }
        // Resolve old partition values against the current spec (e.g. INT promoted to BIGINT).
        // filterRows would also test non-key payload metrics before we can restrict them below.
        try (ManifestReader<DeleteFile> reader = ManifestFiles.readDeleteManifest(manifest, table.io(),
                ManifestReaderAccess.readSpecs(manifest, table, table.io()))) {
            reader.filterPartitions(scope.projected);
            for (DeleteFile file : ManifestReaderAccess.addedFiles(reader)) {
                ValidationException.check(!conflicts(file, operation),
                        "Found new conflicting delete files for %s: %s", filter, file.location());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to validate delete manifest " + manifest.path(), e);
        }
    }

    private boolean conflicts(DeleteFile file, String operation) throws IOException {
        if (file.content() == FileContent.EQUALITY_DELETES) {
            if (equalityMetrics == null) {
                equalityMetrics = new InclusiveMetricsEvaluator(table.schema(), filter);
            }
            return equalityMetrics.eval(IcebergManifestLoader.copyDeleteForIndex(file));
        }
        // UPDATE also writes a replacement. LIMIT, joins and V3 do not have independent positions.
        if (!DataOperations.DELETE.equals(operation) || rowLocalDeletes.isEmpty()) {
            return true;
        }
        if (!serializable) {
            return false;
        }
        // Two successful serializable DELETEs must not both count the same position.
        if (deletesByPath == null) {
            deletesByPath = ArrayListMultimap.create();
            for (DeleteFile ours : rowLocalDeletes) {
                deletesByPath.put(ContentFileUtil.referencedDataFileLocation(ours), ours);
            }
        }
        String path = ContentFileUtil.referencedDataFileLocation(file);
        Iterable<DeleteFile> candidates = path == null ? rowLocalDeletes
                : Iterables.concat(deletesByPath.get(path), deletesByPath.get(null));
        for (DeleteFile ours : candidates) {
            if (positionsOverlap(ours, file)) {
                return true;
            }
        }
        return false;
    }

    private boolean positionsOverlap(DeleteFile ours, DeleteFile other) throws IOException {
        // Iceberg's internal readers support Parquet and Avro. Do not assume an unreadable pair is disjoint.
        if (ours.format() == FileFormat.ORC || other.format() == FileFormat.ORC) {
            return true;
        }
        // Position deletes are ordered by (file_path, pos). Merge the two streams without retaining rows.
        Comparator<StructLike> order = Comparators.forType(DeleteSchemaUtil.pathPosSchema().asStruct());
        try (CloseableIterable<StructLike> left = positions(ours);
                CloseableIterable<StructLike> right = positions(other)) {
            PeekingIterator<StructLike> a = Iterators.peekingIterator(left.iterator());
            PeekingIterator<StructLike> b = Iterators.peekingIterator(right.iterator());
            while (a.hasNext() && b.hasNext()) {
                int cmp = order.compare(a.peek(), b.peek());
                if (cmp == 0) {
                    return true;
                }
                (cmp < 0 ? a : b).next();
            }
            return false;
        }
    }

    private CloseableIterable<StructLike> positions(DeleteFile file) {
        return InternalData.read(file.format(), table.io().newInputFile(file))
                .project(DeleteSchemaUtil.pathPosSchema()).reuseContainers().build();
    }

    private static final class PartitionFilter {
        private final Expression projected;
        private final ManifestEvaluator manifests;

        private PartitionFilter(PartitionSpec spec, Expression filter) {
            projected = Projections.inclusive(spec).project(filter);
            manifests = ManifestEvaluator.forPartitionFilter(projected, spec, true);
        }
    }
}
