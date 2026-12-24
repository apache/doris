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

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.FileIndexEvaluator;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.utils.FileStorePathFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;

/** Per-scan evaluation of standalone Paimon indexes before native file splitting. */
final class PaimonFileIndexPruner {
    private static final Logger LOG = LogManager.getLogger(PaimonFileIndexPruner.class);

    private final FileStoreTable table;
    private final List<Predicate> predicates;
    private final Map<Long, SchemaFilter> filters = new HashMap<>();
    private final Set<Long> failedSchemas = new HashSet<>();
    private boolean indexReadDisabled;
    private int nativeFiles;
    private int evaluated;
    private int skipped;
    private int failures;
    private long evaluationNanos;

    PaimonFileIndexPruner(FileStoreTable table, List<Predicate> predicates) {
        this.table = table;
        this.predicates = predicates;
    }

    /** Count the file once before sub-splitting and return whether it needs an authenticated index read. */
    boolean shouldEvaluateFileIndex(DataFileMeta file) {
        nativeFiles++;
        return !indexReadDisabled && file.embeddedIndex() == null && !failedSchemas.contains(file.schemaId())
                && file.extraFiles().stream().anyMatch(name -> name.endsWith(DataFilePathFactory.INDEX_PATH_SUFFIX));
    }

    void disableIndexRead() {
        indexReadDisabled = true;
        failures++;
    }

    static void propagateCancellation(Exception failure) {
        CancellationException cancelled = ExceptionUtils.throwableOfType(failure, CancellationException.class);
        if (cancelled != null) {
            throw cancelled;
        }
        if (ExceptionUtils.indexOfType(failure, InterruptedException.class) >= 0) {
            Thread.currentThread().interrupt();
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("Paimon index read interrupted");
        }
    }

    boolean canSkip(DataSplit split, DataFileMeta file) {
        SchemaFilter filter;
        try {
            filter = filters.computeIfAbsent(file.schemaId(), this::mapFilter);
        } catch (RuntimeException e) {
            propagateCancellation(e);
            failedSchemas.add(file.schemaId());
            // This additional schema read is only needed for pruning, not for the native scan.
            failures++;
            LOG.debug("Cannot load Paimon schema {} for file index {}", file.schemaId(), file.fileName(), e);
            return false;
        }
        if (filter.predicates.isEmpty()) {
            return false;
        }
        FileStorePathFactory paths = table.store().pathFactory();
        DataFilePathFactory path = paths.createDataFilePathFactory(split.partition(), split.bucket());
        evaluated++;
        long start = System.nanoTime();
        try {
            // Only an empty selection proves the file unnecessary. BE still applies the original
            // predicate and DV, so neither a limit nor a DV needs to be read by the FE.
            if (!FileIndexEvaluator.evaluate(table.fileIO(), filter.schema, filter.predicates,
                    null, null, path, file, null).remain()) {
                skipped++;
                return true;
            }
        } catch (IOException | RuntimeException e) {
            propagateCancellation(e);
            // Paimon 2.1 wraps index header/decoder failures in RuntimeException. The native
            // reader can still scan the data file and apply the full predicate without the index.
            failures++;
            LOG.debug("Cannot read Paimon file index for {}", file.fileName(), e);
        } finally {
            evaluationNanos += System.nanoTime() - start;
        }
        return false;
    }

    private SchemaFilter mapFilter(long id) {
        // Match FormatReaderMapping.Builder.readFilters, including renamed and missing fields.
        TableSchema current = table.schema();
        TableSchema schema = current.id() == id ? current : table.schemaManager().schema(id);
        List<Predicate> mapped = current.id() == id ? predicates
                : SchemaEvolutionUtil.devolveFilters(current.fields(), schema.fields(), predicates, false);
        return new SchemaFilter(schema,
                PredicateBuilder.excludePredicateWithFields(mapped, new HashSet<>(schema.partitionKeys())));
    }

    void appendMetrics(Map<String, String> metrics) {
        if (evaluated > 0 || failures > 0) {
            metrics.put("file_index_evaluated_files", Integer.toString(evaluated));
            metrics.put("file_index_skipped_files", Integer.toString(skipped));
            metrics.put("file_index_read_failures", Integer.toString(failures));
            metrics.put("file_index_evaluation_us", Long.toString(TimeUnit.NANOSECONDS.toMicros(evaluationNanos)));
            metrics.put("native_files_after_file_index", Integer.toString(nativeFiles - skipped));
        }
    }

    private static final class SchemaFilter {
        private final TableSchema schema;
        private final List<Predicate> predicates;

        private SchemaFilter(TableSchema schema, List<Predicate> predicates) {
            this.schema = schema;
            this.predicates = predicates;
        }
    }
}
