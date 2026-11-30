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

package org.apache.doris.planner;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.tablefunction.MetadataGenerator;
import org.apache.doris.thrift.TFetchSchemaTableDataRequest;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TSchemaTableName;
import org.apache.doris.thrift.TSchemaTableRequestParams;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.List;

class PartitionsSchemaScanTest extends TestWithFeService {
    private static final String DB = "partition_metadata_db";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(DB);
        createTable("create table " + DB + ".t (k int) duplicate key(k) distributed by hash(k) buckets 1 "
                + "properties('replication_num'='1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException(DB)
                .getTableOrMetaException("t");
        table.writeLock();
        try {
            Partition partition = Mockito.spy(table.getPartitions().iterator().next());
            Mockito.doReturn(7L).when(partition).getCachedVisibleVersion();
            Mockito.doReturn(9L).when(partition).getVisibleVersion();
            table.addPartition(partition);
        } finally {
            table.writeUnlock();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @NullSource
    void readsThePlanningSessionsVersionChoice(Boolean useCache) throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException(DB);
        TSchemaTableRequestParams params = new TSchemaTableRequestParams()
                .setCatalog(InternalCatalog.INTERNAL_CATALOG_NAME).setDbId(db.getId())
                .setCurrentUserIdent(UserIdentity.ROOT.toThrift()).setColumnsName(List.of("VISIBLE_VERSION"));
        if (useCache != null) {
            TupleDescriptor tuple = new TupleDescriptor(new TupleId(1));
            tuple.setTable(Env.getCurrentInternalCatalog().getDbOrMetaException(InfoSchemaDb.DATABASE_NAME)
                    .getTableOrMetaException("partitions"));
            SchemaScanNode scan = new SchemaScanNode(new PlanNodeId(1), tuple, null, null, null, List.of(),
                    ScanContext.EMPTY);
            try (AutoCloseConnectContext planning = new AutoCloseConnectContext()) {
                planning.connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
                planning.connectContext.getSessionVariable().cloudPartitionsTableUseCachedVisibleVersion = useCache;
                TPlanNode node = new TPlanNode();
                scan.toThrift(node);
                Assertions.assertTrue(node.schema_scan_node.isSetPartitionsUseCachedVisibleVersion());
                params.setPartitionsUseCachedVisibleVersion(
                        node.schema_scan_node.isPartitionsUseCachedVisibleVersion());
            }
        }
        // The master handles the BE request after the planning session has gone away.
        TFetchSchemaTableDataResult result = MetadataGenerator.getSchemaTableData(new TFetchSchemaTableDataRequest()
                .setSchemaTableName(TSchemaTableName.PARTITIONS).setSchemaTableParams(params));
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
        Assertions.assertEquals(1, result.getDataBatchSize());
        Assertions.assertEquals(Boolean.TRUE.equals(useCache) ? 7L : 9L,
                result.getDataBatch().get(0).getColumnValue().get(0).getLongVal());
    }
}
