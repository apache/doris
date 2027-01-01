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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorBetween;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison.Operator;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.StringType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

class DeltaLakeMetadataDeleteTest extends DeltaLakeWriteTestBase {
    private static final ConnectorColumnRef ID = new ConnectorColumnRef("id", ConnectorType.of("INT"));
    private static final ConnectorColumnRef P = new ConnectorColumnRef("p", ConnectorType.of("STRING"));
    private static final ConnectorLiteral TRUE = ConnectorLiteral.ofBoolean(true);
    private static final String RANGE = "{\"numRecords\":5,\"minValues\":{\"id\":7},"
            + "\"maxValues\":{\"id\":17},\"nullCount\":{\"id\":0}}";
    private static final Map<String, Object> DV = Map.of("storageType", "u", "pathOrInlineDv", "2RR=M^:7.0Y&r)@lC-O@",
            "offset", 40, "sizeInBytes", 36, "cardinality", 2);

    private DeltaLakeMetadataDelete proof(Snapshot base, ConnectorExpression expr) {
        return new DeltaLakeMetadataDelete(base, ZoneOffset.UTC, expr);
    }

    private ConnectorComparison cmp(Operator op, int value) {
        return new ConnectorComparison(op, ID, ConnectorLiteral.ofInt(value));
    }

    @Test
    void neverProvesAStringComparisonFromCollatedBounds() throws Exception {
        DeltaLakeTestTables.commit(table, 0, "collation-delete", DATA.add("p", new StringType("SPARK.UTF8_LCASE")),
                List.of(), Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                        "writerFeatures", List.of("domainMetadata", "collations")));
        Snapshot base = latest();
        String stats = "{\"numRecords\":3,\"minValues\":{\"p\":\"b\"},\"maxValues\":{\"p\":\"b\"},"
                + "\"statsWithCollation\":{\"SPARK.UTF8_LCASE.75\":{\"minValues\":{\"p\":\"B\"}}},"
                + "\"nullCount\":{\"p\":0}}";
        for (var op : Operator.values()) {
            var cmp = new ConnectorComparison(op, P, ConnectorLiteral.ofString("B"));
            Assertions.assertTrue(proof(base, cmp).deletedRows(Map.of(), stats, 0).isEmpty());
        }
        Assertions.assertEquals(OptionalLong.of(0),
                proof(base, new ConnectorIsNull(P, false)).deletedRows(Map.of(), stats, 0));
    }

    @Test
    void combinesSqlTruthBeforeClassifyingTheEntirePredicate() {
        Snapshot base = create();
        String allNull = "{\"numRecords\":5,\"nullCount\":{\"id\":5}}";
        var ne = new ConnectorNot(cmp(Operator.EQ, 2));
        var isNull = new ConnectorIsNull(ID, false);
        var unknown = new ConnectorComparison(Operator.EQ, ID, ConnectorLiteral.ofDouble(7.0));
        var notIn = new ConnectorIn(ID, List.of(ConnectorLiteral.ofInt(1),
                ConnectorLiteral.ofNull(ConnectorType.of("INT"))), true);
        for (var expr : List.of(ne, cmp(Operator.GE, 1), notIn, new ConnectorIsNull(ID, true),
                new ConnectorOr(List.of(ne, cmp(Operator.EQ, 2))))) {
            Assertions.assertEquals(OptionalLong.of(0), proof(base, expr).deletedRows(Map.of(), allNull, 0));
        }
        Assertions.assertEquals(OptionalLong.of(5), proof(base, new ConnectorOr(List.of(ne, isNull)))
                .deletedRows(Map.of(), allNull, 0));
        Assertions.assertEquals(OptionalLong.of(5), proof(base, new ConnectorNot(cmp(Operator.EQ_FOR_NULL, 1)))
                .deletedRows(Map.of(), allNull, 0));
        Assertions.assertEquals(OptionalLong.of(0), proof(base, notIn).deletedRows(Map.of(), RANGE, 0));
        Assertions.assertEquals(OptionalLong.of(5), proof(base, new ConnectorBetween(ID,
                ConnectorLiteral.ofInt(7), ConnectorLiteral.ofInt(17))).deletedRows(Map.of(), RANGE, 0));
        Assertions.assertTrue(proof(base, unknown).deletedRows(Map.of(), RANGE, 0).isEmpty());
        Assertions.assertTrue(proof(base, cmp(Operator.GT, 7)).deletedRows(Map.of(), RANGE, 0).isEmpty());
        Assertions.assertTrue(proof(base, TRUE).deletedRows(Map.of(), null, 0).isEmpty());
        Assertions.assertTrue(proof(base, ne).deletedRows(Map.of(), "{\"numRecords\":5}", 0).isEmpty());
        Assertions.assertEquals(OptionalLong.of(0), proof(base, new ConnectorAnd(List.of(unknown, cmp(Operator.LT, 7))))
                .deletedRows(Map.of(), RANGE, 0));
    }

    @Test
    void looseBoundsUseThePhysicalCountAndNeverInterpretAMiddleCountAsAllNull() {
        Snapshot base = create();
        var check = proof(base, new ConnectorIsNull(ID, false));
        String stats = "{\"numRecords\":5,\"tightBounds\":false,\"nullCount\":{\"id\":3}}";
        Assertions.assertTrue(check.deletedRows(Map.of(), stats, 2).isEmpty());
        Assertions.assertTrue(check.deletedRows(Map.of(), stats.replace("false", "null"), 2).isEmpty());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> check.deletedRows(Map.of(), stats.replace("false", "1"), 2));
        Assertions.assertEquals(OptionalLong.of(3), check.deletedRows(Map.of(), stats.replace(":3", ":5"), 2));
        Assertions.assertEquals(OptionalLong.of(0), check.deletedRows(Map.of(), stats.replace(":3", ":0"), 2));
        Assertions.assertEquals(OptionalLong.of(3), check.deletedRows(Map.of(), stats.replace("false", "true"), 2));
        Assertions.assertTrue(check.deletedRows(Map.of(), stats.replace("\"tightBounds\":false,", ""), 2).isEmpty());
        var notNull = proof(base, new ConnectorIsNull(ID, true));
        Assertions.assertEquals(OptionalLong.of(0), notNull.deletedRows(Map.of(), stats.replace("false", "true"), 2));
        Assertions.assertTrue(notNull.deletedRows(Map.of(), stats, 2).isEmpty());
        Assertions.assertThrows(DorisConnectorException.class, () -> check.deletedRows(Map.of(), stats, 6));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> check.deletedRows(Map.of(), stats.replace(":3", ":6"), 2));
        Assertions.assertThrows(DorisConnectorException.class, () -> check.deletedRows(Map.of(), "{", 0));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> check.deletedRows(Map.of(), RANGE.replace(":7", ":27"), 0));
    }

    @Test
    void allNullProofRejectsContradictoryTightBoundsButAllowsDeletedExtrema() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.noDataLayout(), Map.of(), null);
        Snapshot base = latest();
        for (boolean negated : List.of(false, true)) {
            var check = proof(base, new ConnectorIsNull(P, negated));
            for (String key : List.of("minValues", "maxValues")) {
                String stats = "{\"numRecords\":5,\"nullCount\":{\"p\":3},\"" + key + "\":{\"p\":\"abc\"},"
                        + "\"tightBounds\":true}";
                Assertions.assertThrows(DorisConnectorException.class, () -> check.deletedRows(Map.of(), stats, 2));
                String legacy = stats.replace(",\"tightBounds\":true", "").replace(":3", ":5");
                Assertions.assertThrows(DorisConnectorException.class, () -> check.deletedRows(Map.of(), legacy, 0));
                var expected = OptionalLong.of(negated ? 0 : 3);
                Assertions.assertEquals(expected, check.deletedRows(Map.of(), legacy, 2));
                Assertions.assertEquals(expected,
                        check.deletedRows(Map.of(), stats.replace("true", "false").replace(":3", ":5"), 2));
                Assertions.assertEquals(expected,
                        check.deletedRows(Map.of(), stats.replace("\"abc\"", "null"), 2));
            }
        }
    }

    @Test
    void nestedNullCountsDescribeChildrenAndCannotProveTheParentIsNull() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("s", DATA),
                DataLayoutSpec.noDataLayout(), Map.of(), null);
        Snapshot base = latest();
        var nested = DeltaLakeSchemaBuilder.writeColumns(base).get(1).getType();
        var isNull = new ConnectorIsNull(new ConnectorColumnRef("s", nested), false);
        String stats = "{\"numRecords\":5,\"nullCount\":{\"s\":{\"id\":5}}}";
        Assertions.assertTrue(proof(base, isNull).deletedRows(Map.of(), stats, 0).isEmpty());
    }

    @Test
    void lossyStringAndFloatStatisticsCannotDeleteData() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING)
                        .add("f", DoubleType.DOUBLE), DataLayoutSpec.noDataLayout(), Map.of(), null);
        Snapshot base = latest();
        String stats = "{\"numRecords\":5,\"nullCount\":{\"p\":0,\"f\":0},"
                + "\"minValues\":{\"p\":\"a\",\"f\":-0.0},\"maxValues\":{\"p\":\"a\",\"f\":0.0}}";
        var string = new ConnectorComparison(Operator.EQ, P, ConnectorLiteral.ofString("a"));
        var floating = new ConnectorComparison(Operator.EQ, new ConnectorColumnRef("f", ConnectorType.of("DOUBLE")),
                ConnectorLiteral.ofDouble(0));
        Assertions.assertTrue(proof(base, string).deletedRows(Map.of(), stats, 0).isEmpty());
        Assertions.assertTrue(proof(base, floating).deletedRows(Map.of(), stats, 0).isEmpty());
    }

    @Test
    void signedZerosInPartitionsCompareEqualAndNaNRequiresAResidual() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("f", DoubleType.DOUBLE),
                DataLayoutSpec.partitioned(List.of(new Column("f"))), Map.of(), null);
        var ref = new ConnectorColumnRef("f", ConnectorType.of("DOUBLE"));
        var test = proof(latest(), new ConnectorComparison(Operator.EQ, ref, ConnectorLiteral.ofDouble(0.0)));
        Assertions.assertEquals(OptionalLong.of(5), test.deletedRows(Map.of("f", "-0.0"), RANGE, 0));
        Assertions.assertEquals(OptionalLong.of(5), test.deletedRows(Map.of("f", "0.0"), RANGE, 0));
        Assertions.assertTrue(test.deletedRows(Map.of("f", "NaN"), RANGE, 0).isEmpty());
    }

    @Test
    void resolvesPhysicalPartitionAndStatsKeysAndKeepsEmptyStringsDistinctFromNull() throws Exception {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of("delta.columnMapping.mode", "name"), null);
        Snapshot base = latest();
        String p = DeltaLakePartitionValues.logKey(base.getSchema().at(1), true);
        String id = DeltaLakePartitionValues.logKey(base.getSchema().at(0), true);
        var empty = proof(base, new ConnectorAnd(List.of(cmp(Operator.GE, 7),
                new ConnectorComparison(Operator.EQ, P, ConnectorLiteral.ofString("")))));
        Assertions.assertNotEquals("p", p);
        Assertions.assertEquals(OptionalLong.of(0), empty.deletedRows(Map.of(p, "other"), RANGE, 5,
                () -> Assertions.fail("Unrelated partitions must not open Parquet")));
        Assertions.assertEquals(OptionalLong.of(5), empty.deletedRows(Map.of(p, ""), RANGE.replace("id", id), 0));
        Assertions.assertTrue(empty.deletedRows(Map.of(p, ""), RANGE, 0).isEmpty());
        Assertions.assertEquals(OptionalLong.of(0), empty.deletedRows(Collections.singletonMap(p, null), null, 0));
        Assertions.assertEquals(OptionalLong.of(0), empty.deletedRows(Map.of(p, "%20"), null, 0));
        Assertions.assertThrows(DorisConnectorException.class, () -> empty.deletedRows(Map.of(), RANGE, 0));
    }

    private DeltaLakeTableHandle fixture() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.enableDeletionVectors", "true", "delta.enableChangeDataFeed", "true"), null);
        log(1, Map.of("add", Map.of("path", "p=a/old.parquet", "size", 25, "partitionValues", Map.of("p", "a"),
                        "modificationTime", 1, "dataChange", true, "stats", RANGE, "deletionVector", DV)),
                Map.of("add", Map.of("path", "p=b/old.parquet", "size", 27, "partitionValues", Map.of("p", "b"),
                        "modificationTime", 1, "dataChange", true, "stats", RANGE.replace(":7", ":12"))));
        return new DeltaLakeTableHandle("db", "t", latest());
    }

    private DeltaLakeConnector connector() {
        return new DeltaLakeConnector(Map.of("warehouse", warehouse.toString()), new RecordingConnectorContext());
    }

    @ParameterizedTest
    @CsvSource({"0,0,2", "2,2,3", "2,2,2", "2,0,2"})
    void verifyEmptyFilesAgainstParquetBeforeSkipping(int records, int deleted, int physical)
            throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.enableDeletionVectors", "true"), null);
        String rows = "{\"id\":1}\n{\"id\":2}\n" + (physical == 3 ? "{\"id\":3}\n" : "");
        var source = Files.writeString(warehouse.resolve("rows.json"), rows);
        var file = Files.createDirectories(table.resolve("p=a")).resolve("data file.parquet");
        var status = runtime.engine.getFileSystemClient().getFileStatus(source.toUri().toString());
        try (var batches = runtime.engine.getJsonHandler().readJsonFiles(
                DeltaKernelCompat.singleLogFile(status), DATA, Optional.empty())) {
            runtime.engine.getParquetHandler().writeParquetFileAtomically(file.toString(),
                    batches.map(batch -> new FilteredColumnarBatch(batch, Optional.empty())));
        }
        var add = new HashMap<String, Object>();
        add.put("path", "p=a/data%20file.parquet");
        add.put("size", Files.size(file));
        add.put("modificationTime", 1);
        add.put("partitionValues", Map.of("p", "a"));
        add.put("dataChange", true);
        add.put("stats", "{\"numRecords\":" + records + "}");
        if (deleted > 0) {
            add.put("deletionVector", DV);
        }
        log(1, Map.of("add", add));
        var base = latest();
        if (records == physical) {
            var selection = DeltaKernelCompat.metadataDelete(runtime.engine, base, proof(base, TRUE), () -> false);
            Assertions.assertEquals(records - deleted, selection.orElseThrow().affectedRows());
        } else {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaKernelCompat.metadataDelete(runtime.engine, base, proof(base, TRUE), () -> false));
            Assertions.assertTrue(failure.getMessage().contains("numRecords"), failure::getMessage);
        }
    }

    @Test
    void removesOnlyLiveRowsInOneCommitWithoutReadingParquetOrCreatingAnEmptyVersion() throws Exception {
        var handle = fixture();
        var predicate = Optional.<ConnectorExpression>of(new ConnectorComparison(Operator.EQ, P,
                ConnectorLiteral.ofString("a")));
        try (var c = connector()) {
            for (int attempt = 0; attempt < 2; attempt++) {
                var session = new TestingConnectorSession(attempt == 0 ? QUERY : "c-d");
                try (var metadata = c.getMetadata(session)) {
                    metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
                    String bound = c.getWritePlanProvider().getWriteMetadataIdentity(session, handle);
                    var count = metadata.deleteUsingMetadata(session, handle, predicate, bound, () -> false);
                    Assertions.assertEquals(OptionalLong.of(attempt == 0 ? 3 : 0), count);
                    Assertions.assertEquals(2, latest().getVersion());
                }
            }
        }
        var info = actions(2, "commitInfo").get(0);
        Assertions.assertEquals("DELETE", info.get("operation").asText());
        Assertions.assertFalse(info.get("isBlindAppend").asBoolean());
        Assertions.assertEquals(1, info.get("readVersion").asLong());
        Assertions.assertEquals("3", info.path("operationMetrics").path("numDeletedRows").asText());
        Assertions.assertFalse(info.get("txnId").asText().isBlank());
        Assertions.assertEquals("Serializable", info.get("isolationLevel").asText());
        Assertions.assertTrue(actions(2, "add").isEmpty());
        Assertions.assertTrue(actions(2, "cdc").isEmpty());
        var removed = actions(2, "remove");
        Assertions.assertEquals(1, removed.size());
        Assertions.assertEquals("p=a/old.parquet", removed.get(0).get("path").asText());
        Assertions.assertEquals(JSON.valueToTree(DV), removed.get(0).get("deletionVector"));
        Assertions.assertTrue(removed.get(0).get("dataChange").asBoolean());
    }

    @Test
    void partialOrMissingPredicateCannotRemoveAnyFileAndCancellationAndStaleBindingAbort() throws Exception {
        var handle = fixture();
        var session = new TestingConnectorSession(QUERY);
        try (var c = connector(); var m = c.getMetadata(session)) {
            m.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
            var bound = c.getWritePlanProvider().getWriteMetadataIdentity(session, handle);
            Assertions.assertTrue(m.deleteUsingMetadata(session, handle, Optional.empty(), bound, () -> false)
                    .isEmpty());
            Assertions.assertTrue(m.deleteUsingMetadata(session, handle, Optional.of(cmp(Operator.GE, 12)),
                    bound, () -> false).isEmpty());
            Assertions.assertThrows(DorisConnectorException.class, () -> m.deleteUsingMetadata(session, handle,
                    Optional.of(TRUE), "old", () -> false));
            Assertions.assertThrows(DorisConnectorException.class, () -> m.deleteUsingMetadata(session, handle,
                    Optional.of(TRUE), bound, () -> true));
        }
        Assertions.assertFalse(Files.exists(version(2)));
    }

    private DeltaLakeConnectorTransaction delete(Snapshot base, BooleanSupplier cancelled) throws Exception {
        var removals = DeltaKernelCompat.metadataDelete(runtime.engine, base, proof(base, TRUE), cancelled)
                .orElseThrow();
        var txn = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        txn.beginMetadataDelete(base, removals, null, new DeltaLakeUnityCatalog.WriteStorage(
                        runtime.engine, runtime.fileIO(), Map.of()), null,
                DeltaLakeStatementScope.ReadFence.NONE, invalidations::incrementAndGet);
        return txn;
    }

    @Test
    void cancellationAtPublicationAndAnAdvancedVersionAbortWithoutDeletingNewRows() throws Exception {
        fixture();
        var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
        var first = delete(latest(), cancelled::get);
        cancelled.set(true);
        Assertions.assertThrows(DorisConnectorException.class, first::commit);
        Assertions.assertFalse(Files.exists(version(2)));
        var second = delete(latest(), () -> false);
        log(2, Map.of("add", Map.of("path", "p=b/concurrent.parquet", "size", 29,
                "partitionValues", Map.of("p", "b"), "modificationTime", 2, "dataChange", true, "stats", RANGE)));
        Assertions.assertThrows(DorisConnectorException.class, second::commit);
        Assertions.assertEquals(2, invalidations.get());
        Assertions.assertFalse(Files.exists(version(3)));
    }

    @Test
    void anAmbiguousResponseRecoversAllRemovedIdentitiesOnlyOnce() throws Exception {
        fixture();
        var base = latest();
        var calls = new AtomicInteger();
        var txn = delete(withCommitter(base, (engine, actions, metadata) -> {
            calls.incrementAndGet();
            base.getCommitter().commit(engine, actions, metadata);
            throw new CommitFailedException(true, true, "response lost");
        }), () -> false);
        txn.commit();
        txn.commit();
        Assertions.assertEquals(8L, txn.getUpdateCnt());
        Assertions.assertEquals(1, calls.get());
        Assertions.assertEquals(1, invalidations.get());
        Assertions.assertEquals(2, actions(2, "remove").size());
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void missingReceiptLeavesTheOutcomeUnknownAndCannotRunAnotherDelete() throws Exception {
        fixture();
        var calls = new AtomicInteger();
        var txn = delete(withCommitter(latest(), (engine, actions, metadata) -> {
            calls.incrementAndGet();
            throw unknown(metadata.getVersion());
        }), () -> false);
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("Delta DELETE commit state is unknown"));
        txn.rollback();
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertEquals(1, calls.get());
        Assertions.assertFalse(Files.exists(version(2)));
    }

    @Test
    void sameTransactionIdWithWrongVectorOrIncompleteRemovalsCannotProveSuccess() throws Exception {
        fixture();
        var base = latest();
        var delete = DeltaKernelCompat.metadataDelete(runtime.engine, base, proof(base, TRUE), () -> false)
                .orElseThrow();
        var receipt = new DeltaLakeCommitReceipt(DeltaKernelCompat.filesystemCommitSource(base.getPath()),
                DeltaKernelCompat.commitProbe(null, delete, Set.of()));
        var info = Map.of("commitInfo", Map.of("txnId", "expected"));
        var b = Map.of("remove", Map.of("path", "p=b/old.parquet", "deletionTimestamp", delete.timestamp,
                "dataChange", true));
        log(2, info, b);
        log(3, info, b, Map.of("remove", Map.of("path", "p=a/old.parquet", "deletionTimestamp", delete.timestamp,
                "dataChange", true)));
        for (int version : List.of(2, 3)) {
            String id = DeltaKernelCompat.tableId(base);
            Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.UNKNOWN,
                    receipt.verify(runtime.engine, version, "expected", id).verdict());
            Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.OTHER,
                    receipt.verify(runtime.engine, version, "different", id).verdict());
        }
    }
}
