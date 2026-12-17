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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.FederationBackendPolicy;
import org.apache.doris.datasource.hive.HMSExternalCatalog;
import org.apache.doris.datasource.hive.HMSExternalTable;
import org.apache.doris.datasource.paimon.PaimonExternalCatalog;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.tvf.source.MetadataScanNode;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TFetchSchemaTableDataRequest;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TMetaScanRange;
import org.apache.doris.thrift.TMetadataTableRequestParams;
import org.apache.doris.thrift.TPartitionValuesMetadataParams;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.paimon.partition.Partition;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;

class PartitionValuesProjectionTest {
    @ParameterizedTest
    @ValueSource(strings = {"paimon", "hms"})
    void sameNameReplacementBetweenPlanningAndFetch(String catalogName) throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            Env env = Mockito.mock(Env.class);
            current.when(Env::getCurrentEnv).thenReturn(env);
            CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
            Mockito.when(env.getAccessManager()).thenReturn(access);
            Mockito.when(access.checkTblPriv(Mockito.nullable(ConnectContext.class), Mockito.eq(catalogName),
                    Mockito.eq("db"), Mockito.eq("t"), Mockito.eq(PrivPredicate.SHOW))).thenReturn(true);
            ExternalCatalog catalog = "hms".equals(catalogName)
                    ? Mockito.mock(HMSExternalCatalog.class) : Mockito.mock(PaimonExternalCatalog.class);
            Mockito.when(catalogMgr.getCatalog(catalogName)).thenReturn(catalog);
            DatabaseIf<?> db = Mockito.mock(DatabaseIf.class, Mockito.CALLS_REAL_METHODS);
            Mockito.doReturn(Optional.of(db)).when(catalog).getDb("db");
            Mockito.doReturn(table(catalogName, Type.INT, "7")).when(db).getTableOrMetaException("t");

            PartitionValuesTableValuedFunction tvf = new PartitionValuesTableValuedFunction(
                    ImmutableMap.of("catalog", catalogName, "database", "db", "table", "t"));
            TMetadataTableRequestParams params = plan(tvf);
            TFetchSchemaTableDataRequest request = new TFetchSchemaTableDataRequest().setMetadaTableParams(params);
            TFetchSchemaTableDataResult original = MetadataGenerator.getMetadataTable(request);
            Assertions.assertEquals(TStatusCode.OK, original.getStatus().getStatusCode());
            Assertions.assertEquals(7, original.getDataBatch().get(0).getColumnValue().get(0).getIntVal());

            // Reuse the exact request the BE received, but resolve the same name to another table.
            Mockito.doReturn(table(catalogName, Type.STRING, "east")).when(db).getTableOrMetaException("t");
            TFetchSchemaTableDataResult changed = MetadataGenerator.getMetadataTable(request);
            Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, changed.getStatus().getStatusCode());
            Assertions.assertTrue(changed.getStatus().getErrorMsgs().get(0)
                    .contains("Partition column 'p' changed in " + catalogName + ".db.t"));
            Assertions.assertFalse(changed.isSetDataBatch());

            // Old BEs don't forward the optional projection.
            params.getPartitionValuesMetadataParams().unsetProjectedTypes();
            TFetchSchemaTableDataResult legacy = MetadataGenerator.getMetadataTable(request);
            Assertions.assertEquals("east", legacy.getDataBatch().get(0).getColumnValue().get(0).getStringVal());
        }
    }

    private TMetadataTableRequestParams plan(PartitionValuesTableValuedFunction tvf) throws Exception {
        Column column = tvf.getTableColumns().get(0);
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        SlotDescriptor slot = new SlotDescriptor(new SlotId(0), tuple);
        slot.setColumn(column);
        slot.setIsNullable(column.isAllowNull());
        tuple.addSlot(slot);
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getHost()).thenReturn("localhost");
        try (MockedConstruction<FederationBackendPolicy> policies = Mockito.mockConstruction(
                FederationBackendPolicy.class, (policy, context) -> Mockito.when(policy.getNextBe())
                        .thenReturn(backend))) {
            MetadataScanNode scan = new MetadataScanNode(new PlanNodeId(0), tuple, tvf, ScanContext.EMPTY);
            scan.finalizeForNereids();
            TMetaScanRange range = scan.getScanRangeLocations(0).get(0).getScanRange().getMetaScanRange();
            TMetadataTableRequestParams outbound = new TMetadataTableRequestParams()
                    .setMetadataType(range.getMetadataType())
                    .setColumnsName(ImmutableList.of("p"))
                    .setPartitionValuesMetadataParams(range.getPartitionValuesParams());
            // C++ Thrift marks defaulted optional fields present even on an INT slot.
            range.getPartitionValuesParams().getProjectedTypes().get(0).getTypes().get(0).getScalarType()
                    .setVariantMaxSubcolumnsCount(0).setVariantEnableDocMode(false).setVariantIsV2(false);
            TMetadataTableRequestParams received = new TMetadataTableRequestParams();
            TBinaryProtocol.Factory protocol = new TBinaryProtocol.Factory();
            new TDeserializer(protocol).deserialize(received, new TSerializer(protocol).serialize(outbound));
            return received;
        }
    }

    private ExternalTable table(String catalog, Type type, String value) throws Exception {
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class);
        Mockito.when(table.getType()).thenReturn(TableType.PAIMON_EXTERNAL_TABLE);
        Mockito.when(table.isPartitionedTable()).thenReturn(true);
        PaimonMvccSnapshot snapshot = Mockito.mock(PaimonMvccSnapshot.class);
        Mockito.when(table.getPartitionMetadataSnapshot()).thenReturn(snapshot);
        List<Column> columns = ImmutableList.of(new Column("p", type, true));
        Mockito.when(table.getPartitionColumns(Optional.empty())).thenReturn(columns);
        Mockito.when(table.getPartitionColumns(Optional.of(snapshot))).thenReturn(columns);
        Partition partition = new Partition(ImmutableMap.of("p", value), 1L, 100L, 1L, 0L, 1, false);
        Mockito.when(snapshot.getPartitions()).thenReturn(ImmutableMap.of("p=" + value, partition));
        if ("hms".equals(catalog)) {
            HMSExternalTable owner = Mockito.mock(HMSExternalTable.class);
            Mockito.when(owner.getType()).thenReturn(TableType.HMS_EXTERNAL_TABLE);
            Mockito.when(owner.getReadTable()).thenReturn(table);
            return owner;
        }
        return table;
    }

    @Test
    void rejectChangedNullabilityAndSharedWireTypesBeforeEncoding() {
        TPartitionValuesMetadataParams projection = new TPartitionValuesMetadataParams()
                .setCatalog("hms").setDatabase("db").setTable("t")
                .setProjectedTypes(ImmutableList.of(Type.INT.toThrift().setIsNullable(true)));
        TMetadataTableRequestParams params = new TMetadataTableRequestParams().setColumnsName(ImmutableList.of("p"))
                .setPartitionValuesMetadataParams(projection);
        Assertions.assertThrows(AnalysisException.class, () ->
                PartitionValueProjection.bind(params, ImmutableList.of(new Column("p", Type.INT, false))));
        Assertions.assertThrows(AnalysisException.class, () ->
                PartitionValueProjection.bind(params, ImmutableList.of(new Column("p", Type.TINYINT, true))));
        projection.setProjectedTypes(ImmutableList.of(
                ScalarType.createDatetimeV2Type(3).toThrift().setIsNullable(true)));
        Assertions.assertThrows(AnalysisException.class, () -> PartitionValueProjection.bind(params,
                ImmutableList.of(new Column("p", ScalarType.createDatetimeV2Type(6), true))));
        projection.setProjectedTypes(ImmutableList.of());
        Assertions.assertThrows(AnalysisException.class, () ->
                PartitionValueProjection.bind(params, ImmutableList.of(new Column("p", Type.INT, true))));
    }

    @Test
    void rejectDecimalDuringPlanning() {
        SlotDescriptor slot = Mockito.mock(SlotDescriptor.class);
        Column amount = new Column("amount", ScalarType.createDecimalV3Type(10, 2));
        Mockito.when(slot.getColumn()).thenReturn(amount);
        Mockito.when(slot.getType()).thenReturn(amount.getType());
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> PartitionValueProjection.plan(ImmutableList.of(slot), "hms.db.t"));
        Assertions.assertTrue(error.getMessage().contains("hms.db.t.amount"));
    }
}
