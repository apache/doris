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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TypeChange;
import io.delta.kernel.utils.CloseableIterable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class DeltaLakeMergeSchemaTest extends DeltaLakeWriteTestBase {
    private static final String ID = "delta.columnMapping.id";
    private static final String PHYSICAL = "delta.columnMapping.physicalName";
    private static final String MAX_ID = "delta.columnMapping.maxColumnId";

    private static ConnectorColumn source(String name, String type) {
        return new ConnectorColumn(name, ConnectorType.of(type), "", false, null);
    }

    private Optional<DeltaKernelCompat.MergeEvolution> plan(Snapshot base, ConnectorColumn... inputs) {
        return DeltaKernelCompat.planMergeEvolution(runtime.engine, base, DeltaLakeCatalogType.FILESYSTEM,
                List.of(inputs));
    }

    private void commit(DeltaKernelCompat.MergeEvolution evolution, Snapshot snapshot) throws Exception {
        var transaction = evolution.transaction(runtime.engine, snapshot);
        var result = transaction.commit(runtime.engine, CloseableIterable.emptyIterable());
        Assertions.assertEquals(snapshot.getVersion() + 1, result.getVersion());
        Assertions.assertEquals(evolution.schema(), latest().getSchema());
        Assertions.assertEquals(evolution.schemaString(), latest().getMetadata().getSchemaString());
        Assertions.assertEquals(1, actions(result.getVersion(), "metaData").size());
        Assertions.assertTrue(actions(result.getVersion(), "add").isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void pinPhysicalNamesAndKeepWideningHistoryAcrossTwoCommits(String mode) throws Exception {
        StructType original = new StructType()
                .add(new StructField("Key", ByteType.BYTE, false,
                        FieldMetadata.builder().putString("comment", "keep me").build()))
                .add("keep", StringType.STRING);
        DeltaKernelCompat.createTable(runtime.engine, location, original, DataLayoutSpec.noDataLayout(),
                Map.of("delta.columnMapping.mode", mode, "delta.enableTypeWidening", "true"), null);
        Snapshot first = latest();
        var evolution = plan(first, source("extra", "STRING"), source("KEY", "SMALLINT"),
                source("last", "BIGINT")).orElseThrow();
        StructType schema = evolution.schema();
        Assertions.assertEquals(List.of("Key", "keep", "extra", "last"), schema.fieldNames());
        Assertions.assertEquals(ShortType.SHORT, schema.at(0).getDataType());
        Assertions.assertFalse(schema.at(0).isNullable());
        Assertions.assertTrue(first.getSchema().at(0).getMetadata().equalsIgnoreKeys(
                schema.at(0).getMetadata(), Set.of(StructField.DELTA_TYPE_CHANGES_KEY)));
        var change = JSON.readTree(evolution.schemaString()).at("/fields/0/metadata/delta.typeChanges");
        Assertions.assertEquals(1, change.size());
        Assertions.assertEquals("byte", change.at("/0/fromType").asText());
        Assertions.assertEquals("short", change.at("/0/toType").asText());
        Assertions.assertEquals(first.getSchema().at(1), schema.at(1));
        Assertions.assertTrue(schema.at(2).isNullable());
        Assertions.assertEquals(List.of(new TypeChange(ByteType.BYTE, ShortType.SHORT)),
                schema.at(0).getTypeChanges());
        if (!mode.equals("none")) {
            Assertions.assertEquals(3, schema.at(2).getMetadata().getLong(ID));
            Assertions.assertEquals(4, schema.at(3).getMetadata().getLong(ID));
            String physical = schema.at(2).getMetadata().getString(PHYSICAL);
            Assertions.assertNotEquals("extra", physical);
            Assertions.assertNotEquals(physical, schema.at(3).getMetadata().getString(PHYSICAL));
        }
        evolution.transaction(runtime.engine, latest());
        Assertions.assertEquals(0, latest().getVersion(), "Planning and rebuilding must never publish");
        commit(evolution, latest());
        Snapshot second = latest();
        Assertions.assertThrows(DorisConnectorException.class, () -> evolution.transaction(runtime.engine, second));
        if (!mode.equals("none")) {
            Assertions.assertEquals("4", second.getTableProperties().get(MAX_ID));
        }
        var next = plan(second, source("key", "BIGINT")).orElseThrow();
        Assertions.assertEquals(List.of(new TypeChange(ByteType.BYTE, ShortType.SHORT),
                new TypeChange(ShortType.SHORT, LongType.LONG)), next.schema().at(0).getTypeChanges());
        Assertions.assertEquals(schema.at(2), next.schema().at(2));
        commit(next, second);
        Assertions.assertTrue(plan(latest(), source("key", "INT"), source("extra", "STRING")).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void widenFloatingPointDecimalAndPartitionTypesWithoutChangingLayout(String mode) throws Exception {
        var initial = new StructType().add("p", IntegerType.INTEGER).add("v", FloatType.FLOAT)
                .add("amount", new DecimalType(8, 2));
        DeltaKernelCompat.createTable(runtime.engine, location, initial,
                DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.columnMapping.mode", mode, "delta.enableTypeWidening", "true"), null);
        var base = latest();
        var next = plan(base, source("p", "BIGINT"), source("v", "DOUBLE"),
                new ConnectorColumn("amount", ConnectorType.of("DECIMALV3", 12, 4), "", false, null)).orElseThrow();
        Assertions.assertEquals(LongType.LONG, next.schema().at(0).getDataType());
        Assertions.assertEquals(DoubleType.DOUBLE, next.schema().at(1).getDataType());
        Assertions.assertEquals(new DecimalType(12, 4), next.schema().at(2).getDataType());
        commit(next, base);
        Assertions.assertEquals(List.of("p"), latest().getPartitionColumnNames());
        Assertions.assertEquals(base.getProtocol(), latest().getProtocol());
    }

    @Test
    void wideningDisabledKeepsTheTargetTypeAndNoOpDoesNotCreateMetadata() throws Exception {
        Snapshot base = create();
        Assertions.assertTrue(plan(base, source("ID", "BIGINT")).isEmpty());
        Assertions.assertTrue(plan(base, source("id", "NULL_TYPE")).isEmpty());
        Assertions.assertTrue(plan(base).isEmpty());
        var added = plan(base, source("id", "BIGINT"), source("Added", "INT")).orElseThrow();
        Assertions.assertEquals(base.getSchema().at(0), added.schema().at(0));
        Assertions.assertEquals(0, latest().getVersion());
        commit(added, base);
    }

    @Test
    void rejectConflictsUnrepresentableNamesAndImplicitProtocolUpgrade() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.enableChangeDataFeed", "true"), null);
        Snapshot base = latest();
        for (ConnectorColumn input : List.of(source("id", "STRING"), source("new", "NULL_TYPE"),
                source(DeltaLakeDeleteScan.ROW_ID, "STRING"), source("_change_type", "INT"),
                source("bad name", "INT"), source("_COMMIT_VERSION", "STRING"))) {
            Assertions.assertThrows(DorisConnectorException.class, () -> plan(base, input), input.getName());
        }
        Assertions.assertThrows(DorisConnectorException.class,
                () -> plan(base, source("new", "INT"), source("NEW", "BIGINT")));
        Assertions.assertThrows(DorisConnectorException.class, () -> plan(base, source("wall", "DATETIMEV2")));
        Assertions.assertEquals(0, latest().getVersion());
    }

    @Test
    void metadataOnlyMergeRequiresTheExactSchemaToRecover() throws Exception {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.columnMapping.mode", "name", "delta.enableTypeWidening", "true"), null);
        var base = latest();
        var evolution = plan(base, source("id", "BIGINT"), source("extra", "INT")).orElseThrow();
        var schema = DeltaLakeWriteSchema.from(base, evolution);
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, Map.of(), 0,
                schema, false, WriteOperation.MERGE, false);
        var change = DeltaKernelCompat.rowChanges(runtime.engine, base, reports, Map.of(), Map.of(),
                input -> input, () -> false);
        var probe = DeltaKernelCompat.commitProbe(null, change, Set.of());
        var txn = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        txn.beginRowChange(withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            throw unknown(metadata.getVersion());
        }), null, new DeltaLakeUnityCatalog.WriteStorage(runtime.engine, runtime.fileIO(), Map.of()), null,
                DeltaLakeStatementScope.ReadFence.NONE, reports, invalidations::incrementAndGet);
        txn.commit();
        txn.commit();
        Assertions.assertEquals(1, latest().getVersion());
        Assertions.assertEquals(0, txn.getUpdateCnt());
        Assertions.assertEquals(evolution.schema(), latest().getSchema());
        Assertions.assertTrue(actions(1, "add").isEmpty());
        Assertions.assertTrue(actions(1, "remove").isEmpty());
        var info = actions(1, "commitInfo").get(0);
        Assertions.assertEquals("MERGE", info.get("operation").asText());
        Assertions.assertEquals(0, info.get("readVersion").asLong());
        String header = JSON.writeValueAsString(Map.of("commitInfo", info)) + "\n";
        for (String variant : List.of("complete", "missing", "old", "wrongMaxId")) {
            ObjectNode metadata = (ObjectNode) actions(1, "metaData").get(0);
            if (variant.equals("old")) {
                metadata.put("schemaString", base.getSchema().toJson());
            }
            if (variant.equals("wrongMaxId")) {
                ((ObjectNode) metadata.get("configuration")).put(MAX_ID, "1");
            }
            Path path = Files.writeString(warehouse.resolve(variant + ".json"), header
                    + (variant.equals("missing") ? "" : JSON.writeValueAsString(Map.of("metaData", metadata))));
            String id = DeltaKernelCompat.tableId(base);
            var receipt = new DeltaLakeCommitReceipt((engine, version) -> new DeltaLakeCommitReceipt.Located(
                    runtime.fileIO().getFileStatus(path.toString()), id), probe);
            var outcome = receipt.verify(runtime.engine, 1, info.get("txnId").asText(), id);
            Assertions.assertEquals(variant.equals("complete") ? DeltaLakeCommitReceipt.Verdict.OWN
                    : DeltaLakeCommitReceipt.Verdict.UNKNOWN, outcome.verdict(), variant);
        }
    }

    @Test
    void sourceFieldOrderDoesNotChangeNestedSchemaOrOutputOrder() throws Exception {
        Snapshot base = create();
        var pair = ConnectorType.structOf(Arrays.asList("a", "b"),
                List.of(ConnectorType.of("INT"), ConnectorType.of("INT")), List.of(false, false), List.of());
        var input = new ConnectorColumn("items", ConnectorType.arrayOf(pair, false), "", false, null);
        var evolution = plan(base, input).orElseThrow();
        var array = (ArrayType) evolution.schema().at(1).getDataType();
        Assertions.assertTrue(array.containsNull());
        Assertions.assertTrue(((StructType) array.getElementType()).fields().stream()
                .allMatch(StructField::isNullable));
        commit(evolution, base);
        Assertions.assertTrue(plan(latest(), input).isEmpty());
        var swapped = ConnectorType.structOf(Arrays.asList("b", "a"),
                List.of(ConnectorType.of("INT"), ConnectorType.of("INT")));
        var reordered = new ConnectorColumn("items", ConnectorType.arrayOf(swapped), "", true, null);
        Assertions.assertTrue(plan(latest(), reordered).isEmpty());
        // Reordered inputs are projected in table order. An already bound output must be exact.
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeMergeSchema.verifyOutput(
                evolution.schema(), List.of(source("id", "INT"), reordered)));
        var renamed = ConnectorType.structOf(Arrays.asList("c", "a"),
                List.of(ConnectorType.of("INT"), ConnectorType.of("INT")));
        Assertions.assertThrows(DorisConnectorException.class, () -> plan(latest(),
                new ConnectorColumn("items", ConnectorType.arrayOf(renamed), "", true, null)));
        var wider = ConnectorType.structOf(Arrays.asList("b", "a"),
                List.of(ConnectorType.of("BIGINT"), ConnectorType.of("INT")));
        Assertions.assertThrows(DorisConnectorException.class, () -> plan(latest(),
                new ConnectorColumn("items", ConnectorType.arrayOf(wider), "", true, null)));
        Assertions.assertEquals(evolution.schema(), latest().getSchema());
    }
}
