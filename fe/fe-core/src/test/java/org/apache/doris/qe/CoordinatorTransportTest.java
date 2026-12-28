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

package org.apache.doris.qe;

import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.trees.plans.commands.execute.ConnectorRewriteGroupTask;
import org.apache.doris.nereids.trees.plans.distribute.worker.DistributedPlanWorker;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.runtime.LoadProcessor;
import org.apache.doris.qe.runtime.MultiFragmentsPipelineTask;
import org.apache.doris.qe.runtime.PipelineExecutionTask;
import org.apache.doris.qe.runtime.PipelineExecutionTaskBuilder;
import org.apache.doris.qe.runtime.ThriftPlansBuilder;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TQueryType;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.protobuf.ByteString;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.protocol.TCompactProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

public class CoordinatorTransportTest extends TestWithFeService {

    @BeforeAll
    public void init() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("test");
        useDatabase("test");
        createTable("create table tbl(id int, v int) distributed by hash(id)"
                + " buckets 3 properties('replication_num' = '1');");
    }

    @Test
    public void testTopnFiltersInNereidsTransport() throws Exception {
        NereidsPlanner planner = plan(connectContext, "select * from test.tbl order by id limit 5");
        Assertions.assertFalse(planner.getTopnFilters().isEmpty());
        Coordinator coordinator = EnvFactory.getInstance().createCoordinator(connectContext, planner, null);
        Map<DistributedPlanWorker, TPipelineFragmentParamsList> params = ThriftPlansBuilder.plansToThrift(
                coordinator.getCoordinatorContext());

        Assertions.assertFalse(params.isEmpty());
        for (TPipelineFragmentParamsList backendParams : params.values()) {
            Assertions.assertFalse(backendParams.getRuntimeFilterInfo().getTopnFilterDescs().isEmpty());
        }
    }

    @Test
    public void testRewriteTargetInLoadDispatchPayload() throws Exception {
        long target = 5L * 1024 * 1024 * 1024;
        long jobId = connectContext.getEnv().getNextId();
        ConnectorRewriteGroup group = new ConnectorRewriteGroup(
                Set.of("s3://bucket/table/a.parquet"), 1, 1024L, 0, OptionalLong.of(target));
        ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, jobId,
                Mockito.mock(ConnectorTransaction.class), Mockito.mock(ExternalTable.class), connectContext, null);
        try {
            ConnectContext child = Deencapsulation.invoke(task, "buildConnectContext");
            NereidsPlanner planner = plan(child, "select * from test.tbl");
            Coordinator coordinator = EnvFactory.getInstance().createCoordinator(child, planner, null, jobId);
            LoadProcessor loadProcessor = Assertions.assertInstanceOf(LoadProcessor.class,
                    coordinator.getJobProcessor());
            Assertions.assertEquals(jobId, loadProcessor.jobId);
            coordinator.setQueryType(TQueryType.LOAD);
            Map<DistributedPlanWorker, TPipelineFragmentParamsList> params = ThriftPlansBuilder.plansToThrift(
                    coordinator.getCoordinatorContext());
            PipelineExecutionTask dispatch = PipelineExecutionTaskBuilder.build(coordinator.getCoordinatorContext(),
                    params);

            Assertions.assertFalse(dispatch.getChildrenTasks().isEmpty());
            TDeserializer deserializer = new TDeserializer(new TCompactProtocol.Factory());
            for (MultiFragmentsPipelineTask backendTask : dispatch.getChildrenTasks().values()) {
                ByteString payload = Deencapsulation.getField(backendTask, "serializeFragments");
                TPipelineFragmentParamsList decoded = new TPipelineFragmentParamsList();
                deserializer.deserialize(decoded, payload.toByteArray());
                Assertions.assertTrue(decoded.getParamsListSize() > 0);
                for (TPipelineFragmentParams fragment : decoded.getParamsList()) {
                    TQueryOptions options = fragment.getQueryOptions();
                    Assertions.assertNotNull(options);
                    Assertions.assertEquals(TQueryType.LOAD, options.getQueryType());
                    Assertions.assertTrue(options.isSetIcebergWriteTargetFileSizeBytes());
                    Assertions.assertEquals(target, options.getIcebergWriteTargetFileSizeBytes());
                }
            }
        } finally {
            connectContext.getEnv().getProgressManager().removeProgress(String.valueOf(jobId));
            connectContext.setThreadLocalInfo();
        }
    }

    private NereidsPlanner plan(ConnectContext context, String sql) throws IOException {
        context.getSessionVariable().setDisableNereidsRules(
                "PRUNE_EMPTY_PARTITION,OLAP_SCAN_TABLET_PRUNE");
        context.getSessionVariable().topNLazyMaterializationThreshold = -1;
        // The test table is empty (0 rows). The topn-filter condition is:
        //   Math.max(rowCount, 1) * topnFilterRatio > limit
        // With default ratio=0.5: Math.max(0,1)*0.5=0.5 which is NOT > 5, so no filter.
        // Set ratio > 5 so that even an empty table (rowCount=0) passes the check.
        context.getSessionVariable().topnFilterRatio = 10.0;
        context.setThreadLocalInfo();
        UUID uuid = UUID.randomUUID();
        context.setQueryId(new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits()));
        return PlanChecker.from(context).plan(sql);
    }
}
