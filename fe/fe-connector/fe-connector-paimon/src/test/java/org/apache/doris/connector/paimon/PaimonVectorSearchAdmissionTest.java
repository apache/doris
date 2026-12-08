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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearchFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class PaimonVectorSearchAdmissionTest {
    @Test
    public void canonicalColumnAndNativeOptionsSurviveAdmission() {
        FileStoreTable table = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull());
        ConnectorVectorSearch input = search(false, Optional.empty(), "nprobes", "7", "refine_factor", "2",
                "use_index", "false");
        ConnectorVectorSearch prepared = PaimonVectorSearch.prepare(table, input, () -> true).get();
        Assertions.assertEquals("Embedding", prepared.getRequest().getSearchQuery().getVectorSearch().getColumn());
        Assertions.assertEquals(PaimonVectorSearch.DISTANCE_COLUMN, prepared.getDistanceColumn());
        Map<String, String> options = prepared.getRequest().getPaimonOptions().getOptions();
        Assertions.assertEquals("7", options.get("ivf.nprobe"));
        Assertions.assertEquals("2", options.get("refine_factor"));
        Assertions.assertEquals("full", options.get("vector-index.search-mode"));
        Assertions.assertFalse(prepared.getRequest().getPaimonOptions().isTvfDistance());
    }

    @Test
    public void wrongVectorShapeAndMissingIndexCannotUseBoundedNativeSearch() {
        for (DataType type : Arrays.asList(DataTypes.ARRAY(DataTypes.FLOAT()),
                DataTypes.VECTOR(3, DataTypes.FLOAT()), DataTypes.VECTOR(2, DataTypes.DOUBLE()))) {
            Assertions.assertFalse(PaimonVectorSearch.prepare(table(type),
                    search(true, Optional.empty()), () -> true).isPresent(), type.toString());
        }
        FileStoreTable unindexed = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull());
        unindexed.options().remove("pk-vector.index.columns");
        Assertions.assertFalse(PaimonVectorSearch.prepare(unindexed,
                search(true, Optional.empty()), () -> true).isPresent());
        Assertions.assertFalse(PaimonVectorSearch.prepare(table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull()),
                search(true, Optional.empty(), "column", "missing"), () -> true).isPresent());
    }

    @Test
    public void nullableVectorsKeepSqlNullOrderingButRemainAvailableToTheTvf() {
        FileStoreTable table = table(DataTypes.VECTOR(2, DataTypes.FLOAT()));
        Assertions.assertFalse(PaimonVectorSearch.prepare(table,
                search(false, Optional.empty()), () -> true).isPresent());
        ConnectorVectorSearch prepared = PaimonVectorSearch.prepare(table,
                search(true, Optional.empty()), () -> true).get();
        Assertions.assertEquals("_distance", prepared.getDistanceColumn());
        Assertions.assertTrue(prepared.getRequest().getPaimonOptions().isTvfDistance());
    }

    @Test
    public void metricMustMatchThePersistedIndex() {
        FileStoreTable table = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull());
        Assertions.assertFalse(PaimonVectorSearch.prepare(table,
                search(true, Optional.empty(), "metric", "dot"), () -> true).isPresent());
        // CoreOptions caches resolved values; a changed table needs a fresh options view.
        table = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull(),
                Collections.singletonMap("fields.Embedding.pk-vector.distance.metric", "inner_product"));
        Assertions.assertFalse(PaimonVectorSearch.prepare(table,
                search(true, Optional.empty()), () -> true).isPresent());
        Assertions.assertTrue(PaimonVectorSearch.prepare(table,
                search(true, Optional.empty(), "metric", "dot"), () -> true).isPresent());
    }

    @Test
    public void reservedScoreNamesAndIncompatibleHistoryCannotChangeTheOutputSchema() {
        for (String reserved : Arrays.asList("__PAIMON_SEARCH_SCORE", "__paimon_search_score_to_dis",
                "_pkey_vector_position")) {
            FileStoreTable table = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull(), reserved);
            for (boolean tvf : Arrays.asList(false, true)) {
                Assertions.assertFalse(PaimonVectorSearch.prepare(table,
                        search(tvf, Optional.empty()), () -> true).isPresent(), reserved);
            }
        }
        FileStoreTable distance = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull(), "_DISTANCE");
        Assertions.assertFalse(PaimonVectorSearch.prepare(distance,
                search(true, Optional.empty()), () -> true).isPresent());
        Assertions.assertTrue(PaimonVectorSearch.prepare(distance,
                search(false, Optional.empty()), () -> true).isPresent());
        Assertions.assertFalse(PaimonVectorSearch.prepare(table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull()),
                search(true, Optional.empty()), () -> false).isPresent());
    }

    @Test
    public void dataPrefiltersNeedDeletionVectorsAndCannotUseMergeOnRead() {
        FileStoreTable table = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull());
        ConnectorExpression predicate = new ConnectorComparison(ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("id", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(0));
        Assertions.assertTrue(PaimonVectorSearch.prepare(table,
                search(true, Optional.of(predicate)), () -> true).isPresent());
        FileStoreTable withoutDv = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull(),
                Collections.singletonMap("deletion-vectors.enabled", "false"));
        Assertions.assertFalse(PaimonVectorSearch.prepare(withoutDv,
                search(true, Optional.of(predicate)), () -> true).isPresent());
        FileStoreTable mergeOnRead = table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull(),
                Collections.singletonMap("deletion-vectors.merge-on-read", "true"));
        Assertions.assertFalse(PaimonVectorSearch.prepare(mergeOnRead,
                search(true, Optional.of(predicate)), () -> true).isPresent());
    }

    @Test
    public void unknownPrefilterColumnsCannotBeDroppedFromCandidateSelection() {
        ConnectorExpression predicate = new ConnectorComparison(ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("missing", ConnectorType.of("BIGINT")), ConnectorLiteral.ofLong(0));
        Assertions.assertFalse(PaimonVectorSearch.prepare(table(DataTypes.VECTOR(2, DataTypes.FLOAT()).notNull()),
                search(true, Optional.of(predicate)), () -> true).isPresent());
    }

    private static FileStoreTable table(DataType vectorType, String... extraColumns) {
        return table(vectorType, Collections.emptyMap(), extraColumns);
    }

    private static FileStoreTable table(DataType vectorType, Map<String, String> overrides, String... extraColumns) {
        List<DataField> fields = new ArrayList<>();
        fields.add(new DataField(0, "id", DataTypes.BIGINT().notNull()));
        fields.add(new DataField(1, "Embedding", vectorType));
        for (String name : extraColumns) {
            fields.add(new DataField(fields.size(), name, DataTypes.STRING()));
        }
        Map<String, String> options = new HashMap<>();
        options.put("bucket", "1");
        options.put("file.format", "parquet");
        options.put("pk-vector.index.columns", "Embedding");
        options.put("fields.Embedding.pk-vector.index.type", "ivf-rq");
        options.put("fields.Embedding.pk-vector.distance.metric", "l2");
        options.put("deletion-vectors.enabled", "true");
        options.put("deletion-vectors.merge-on-read", "false");
        options.putAll(overrides);
        return new PrimaryKeyFileStoreTable(LocalFileIO.create(), new Path("file:/tmp/vector-admission-test"),
                new TableSchema(0, fields, fields.size() - 1, Collections.emptyList(),
                        Collections.singletonList("id"), options, null), CatalogEnvironment.empty());
    }

    private static ConnectorVectorSearch search(boolean tvf, Optional<ConnectorExpression> filter, String... options) {
        Map<String, String> args = new HashMap<>();
        args.put("column", "embedding");
        args.put("query_vector", "[0, 0]");
        for (int i = 0; i < options.length; i += 2) {
            args.put(options[i], options[i + 1]);
        }
        PaimonSearchArguments parsed = new PaimonSearchArguments(new ConnectorSearchRequest(
                ConnectorSearchFunction.VECTOR_SEARCH, args, Collections.emptySet()));
        return new ConnectorVectorSearch(parsed.request, tvf ? "_distance" : PaimonVectorSearch.DISTANCE_COLUMN,
                tvf, filter);
    }
}
