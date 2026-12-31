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

import org.apache.doris.connector.paimon.PaimonScanTableResolver.PaimonTableResolutionKey;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TExternalSearchRequest;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPaimonTableDesc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.BucketVectorSearchSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.VectorSearchSplit;
import org.apache.paimon.utils.JsonSerdeUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Plans PK vector search against one resolved table. Admission and execution share the bucket plan. */
final class PaimonVectorScanPlanner {
    private final ConnectorSession session;
    private final FileStoreTable table;
    private final PaimonTableHandle handle;
    private final PaimonTableResolutionKey tableKey;
    private final LongSupplier generation;
    private final boolean empty;

    PaimonVectorScanPlanner(ConnectorSession session, PaimonTableHandle handle, FileStoreTable table,
            Map<String, String> options, LongSupplier generation) {
        this.session = session;
        this.table = table;
        this.handle = handle;
        this.tableKey = new PaimonTableResolutionKey(handle, options);
        this.generation = generation;
        this.empty = PaimonScanParams.isPinnedEmptyScan(options);
    }

    static Optional<PaimonVectorScanPlanner> create(PaimonScanTableResolver tables, ConnectorContext context,
            PaimonCatalogProperties catalogProps, ConnectorSession session, PaimonTableHandle paimonHandle,
            Set<String> backendCapabilities) {
        Map<String, String> scanOptions = tables.effectiveScanOptions(paimonHandle);
        if (paimonHandle.isSystemTable() || paimonHandle.requiresPaimonSdkReader()
                || scanOptions.containsKey("incremental-between")
                || scanOptions.containsKey("incremental-between-timestamp")
                || scanOptions.containsKey(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key())
                || scanOptions.containsKey(CoreOptions.SCAN_CREATION_TIME_MILLIS.key())
                || PaimonScanParams.getPinnedFileCreationTime(scanOptions).isPresent()) {
            return Optional.empty();
        }
        Table resolved = tables.resolveScanTableConsistent(session, paimonHandle);
        if (!(resolved instanceof FileStoreTable)) {
            return Optional.empty();
        }
        FileStoreTable table = (FileStoreTable) resolved;
        boolean rustEnabled = PaimonRustReadChecks.isEnabled(session,
                backendCapabilities.contains(PaimonRustReadChecks.BACKEND_CAPABILITY));
        if (!rustEnabled) {
            return Optional.empty();
        }
        PaimonRustReadChecks checks = new PaimonRustReadChecks(table,
                PaimonScanUtils.rustStorageProperties(context),
                PaimonScanUtils.usesFallbackRead(table, paimonHandle), false, false);
        if (!checks.canPlanVectorSearch()) {
            return Optional.empty();
        }
        if ("true".equalsIgnoreCase(catalogProps.getRaw().get("paimon.resolving-file-io.enabled"))
                || "true".equalsIgnoreCase(table.options().get("resolving-file-io.enabled"))) {
            return Optional.empty();
        }
        return Optional.of(new PaimonVectorScanPlanner(session, paimonHandle, table, scanOptions,
                () -> tables.resolvePaimonGeneration(paimonHandle, table)));
    }

    Optional<ConnectorVectorSearch> prepare(ConnectorVectorSearch search) {
        return PaimonVectorSearch.prepare(table, search, () -> compatibleVectorSchema(search))
                .filter(prepared -> prepared.isTableFunction() || empty || hasSqlCoverage(prepared));
    }

    private boolean hasSqlCoverage(ConnectorVectorSearch search) {
        String column = search.getRequest().getSearchQuery().getVectorSearch().getColumn();
        int fieldId = table.rowType().getFields().get(table.rowType().getFieldIndex(column)).id();
        return PaimonVectorSearch.hasSqlCoverage(fieldId, table.coreOptions().primaryKeyVectorIndexType(column),
                vectorBuckets(search));
    }

    static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Paimon vector search is not supported for this scan");
    }

    List<ConnectorScanRange> plan(ConnectorVectorSearch request, PaimonScanTableResolver tables) {
        ConnectorVectorSearch search = prepare(request).orElseThrow(PaimonVectorScanPlanner::unsupported);
        if (empty) {
            return Collections.emptyList();
        }
        boolean useIndex = !search.getRequest().isSetVectorSearchOptions()
                || !search.getRequest().getVectorSearchOptions().isSetUseIndex()
                || search.getRequest().getVectorSearchOptions().isUseIndex();
        return readVectorRanges(tables, vectorBuckets(search), useIndex);
    }

    boolean compatibleVectorSchema(ConnectorVectorSearch search) {
        String column = search.getRequest().getSearchQuery().getVectorSearch().getColumn();
        Supplier<Boolean> validate = () -> PaimonVectorSearch.compatibleSchemaHistory(
                table, column, search.isTableFunction());
        if (session.getStatementScope() == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return validate.get();
        }
        Map<PaimonVectorSchemaKey, Boolean> history = session.getStatementScope().computeIfAbsentForPlanning(
                PaimonScanUtils.SCAN_REUSE_NAMESPACE + ":vector-schema:"
                        + session.getCatalogId() + ":" + session.getQueryId(),
                ConcurrentHashMap::new);
        return history.computeIfAbsent(new PaimonVectorSchemaKey(
                tableKey, table.schema().id(),
                column.toLowerCase(Locale.ROOT), search.isTableFunction()), ignored -> validate.get());
    }

    private record PaimonVectorSchemaKey(PaimonTableResolutionKey table, long schemaId,
            String column, boolean tableFunction) {
    }

    static void populateVectorSearchParams(TFileScanRangeParams params, ConnectorVectorSearch search,
            List<TExpr> prefilter) {
        TExternalSearchRequest wire = search.getRequest();
        wire.getPaimonOptions().setPrefilter(prefilter);
        if (wire.isSetVectorSearchOptions() && wire.getVectorSearchOptions().isSetUseIndex()
                && !wire.getVectorSearchOptions().isUseIndex()) {
            params.setPaimonTableDesc(vectorTableDescriptor(params.getPaimonTableDesc(), false));
        }
        params.setExternalSearchRequest(wire);
    }

    static TPaimonTableDesc vectorTableDescriptor(TPaimonTableDesc descriptor, boolean useIndex) {
        if (useIndex) {
            return descriptor;
        }
        // FULL/FAST is read from the table schema, not the vector builder's options.
        TPaimonTableDesc exact = descriptor.deepCopy();
        TableSchema schema = JsonSerdeUtil.fromJson(
                descriptor.getSchemaJson(), TableSchema.class);
        Map<String, String> options = new HashMap<>(schema.options());
        options.put("vector-index.search-mode", "full");
        exact.setSchemaJson(JsonSerdeUtil.toJson(schema.copy(options)));
        return exact;
    }

    private List<BucketVectorSearchSplit> vectorBuckets(ConnectorVectorSearch search) {
        Supplier<List<BucketVectorSearchSplit>> plan = () -> {
            List<org.apache.paimon.predicate.Predicate> predicates = search.getFilter()
                    .map(filter -> new PaimonPredicateConverter(table.rowType()).convert(filter))
                    .orElse(Collections.emptyList());
            PartitionPredicate partitionFilter = PartitionPredicate.splitPartitionPredicatesAndDataPredicates(
                    predicates, table.rowType(), table.partitionKeys()).getLeft().orElse(null);
            List<BucketVectorSearchSplit> buckets = new ArrayList<>();
            for (VectorSearchSplit split : table.newBatchVectorSearchBuilder()
                    .withVectorColumn(search.getRequest().getSearchQuery().getVectorSearch().getColumn())
                    .withPartitionFilter(partitionFilter).newVectorScan().scan().splits()) {
                if (!(split instanceof BucketVectorSearchSplit)) {
                    throw new IllegalArgumentException("Unexpected Paimon vector split: " + split.getClass());
                }
                buckets.add((BucketVectorSearchSplit) split);
            }
            return Collections.unmodifiableList(buckets);
        };
        if (session.getStatementScope() == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return plan.get();
        }
        // Admission and execution must inspect the same pinned bucket plan. Reuse only within this
        // statement, independently of the optional ordinary-scan task cache.
        String memoKey = PaimonScanUtils.SCAN_REUSE_NAMESPACE + ":vector-buckets:"
                + session.getCatalogId() + ":" + session.getQueryId();
        Map<PaimonVectorPlanKey, List<BucketVectorSearchSplit>> plans = session.getStatementScope()
                .computeIfAbsentForPlanning(memoKey, () -> new ConcurrentHashMap<>());
        PaimonVectorPlanKey key = new PaimonVectorPlanKey(
                tableKey, generation.getAsLong(), table.schema().id(),
                search.getRequest().getSearchQuery().getVectorSearch().getColumn(), search.getFilter());
        return plans.computeIfAbsent(key, ignored -> plan.get());
    }

    private record PaimonVectorPlanKey(PaimonTableResolutionKey table, long snapshotId, long schemaId,
            String column, Optional<ConnectorExpression> filter) {
    }

    List<ConnectorScanRange> readVectorRanges(PaimonScanTableResolver tables,
            List<BucketVectorSearchSplit> buckets, boolean useIndex) {
        // Exact search still decodes keys from the same positional files.
        new PaimonRowScan(tables, table, handle).validateRowLayouts(
                buckets.stream().map(BucketVectorSearchSplit::dataSplit).toList());
        List<ConnectorScanRange> ranges = new ArrayList<>();
        for (BucketVectorSearchSplit planned : buckets) {
            BucketVectorSearchSplit bucket = planned;
            if (!useIndex) {
                bucket = new BucketVectorSearchSplit(bucket.dataSplit(), Collections.emptyList(),
                        bucket.rowRangesByFile());
            }
            DataOutputSerializer out = new DataOutputSerializer(256);
            try {
                bucket.serialize(out);
            } catch (IOException e) {
                throw new RuntimeException("Failed to serialize Paimon vector split", e);
            }
            DataSplit data = bucket.dataSplit();
            if (PaimonRustReadChecks.splitHasExternalFiles(data)
                    || (PaimonRustReadChecks.splitHasOrcFile(data) && table.schema().fields().stream()
                            .anyMatch(field -> PaimonScanUtils.containsTimestampLtz(field.type())))) {
                throw new IllegalArgumentException("Unsupported storage layout for Paimon vector search");
            }
            ranges.add(new PaimonScanRange.Builder()
                    .fileFormat(PaimonScanUtils.dataSplitFileFormat(data,
                            table.options().getOrDefault(CoreOptions.FILE_FORMAT.key(), "orc")))
                    .vectorSplit(out.getCopyOfBuffer(), data.snapshotId() + ":" + data.bucketPath())
                    .partitionValues(PaimonScanUtils.getPartitionInfoMap(
                            table, data.partition(), session.getTimeZone()))
                    .selfSplitWeight(PaimonScanUtils.computeSplitWeight(data))
                    .targetSplitSize(PaimonScanUtils.resolveSplitWeightDenominator(session))
                    .bucket(data.bucket()).build());
        }
        return ranges;
    }
}
