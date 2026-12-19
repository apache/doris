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

package org.apache.doris.qe.runtime;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.ExecutionProfile;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.DistributedPlanWorker;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.thrift.TDetailedReportParams;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TPipelineInstanceParams;
import org.apache.doris.thrift.TQueryProfile;
import org.apache.doris.thrift.TRuntimeProfileNode;
import org.apache.doris.thrift.TRuntimeProfileTree;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Map;

public class PipelineExecutionTaskBuilderTest {
    @Test
    public void analyzerOptionsRequireEveryWorkerToHaveFreshSupport() {
        CoordinatorContext context = Mockito.mock(CoordinatorContext.class);
        Deencapsulation.setField(context, "requiresSearchAnalyzer", true);
        Backend fresh = new Backend(1, "127.0.0.1", 9050);
        Backend legacy = new Backend(2, "127.0.0.1", 9051);
        long now = System.currentTimeMillis();
        BackendHbResponse heartbeat = new BackendHbResponse(1, 9060, 8040, 8060, now, now,
                "fixture-version", Tag.VALUE_MIX, 0, 0, false, 8070);
        heartbeat.setSearchAnalyzerSupported(true);
        fresh.handleHbResponse(heartbeat, false);
        Assert.assertTrue(fresh.isSearchAnalyzerSupported());
        Map<DistributedPlanWorker, TPipelineFragmentParamsList> workers = ImmutableMap.of(
                new BackendWorker(InternalCatalog.INTERNAL_CATALOG_ID, fresh), new TPipelineFragmentParamsList(),
                new BackendWorker(InternalCatalog.INTERNAL_CATALOG_ID, legacy), new TPipelineFragmentParamsList());
        IllegalStateException error = Assert.assertThrows(IllegalStateException.class,
                () -> PipelineExecutionTaskBuilder.build(context, workers));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains("backend 2"));
        heartbeat.setSearchAnalyzerSupported(false);
        fresh.handleHbResponse(heartbeat, false);
        Assert.assertTrue(fresh.isAlive());
        Assert.assertFalse(fresh.isSearchAnalyzerSupported());
    }

    @Test
    public void buildSingleFragmentPipelineTaskRegistersBackendWithExecutionProfile() {
        TUniqueId queryId = new TUniqueId(1, 2);
        ExecutionProfile executionProfile = new ExecutionProfile(queryId, Lists.newArrayList(0));
        Backend backend = new Backend(1L, "127.0.0.1", 9050);

        Map<Integer, SingleFragmentPipelineTask> tasks =
                PipelineExecutionTaskBuilder.buildSingleFragmentPipelineTask(
                        executionProfile, backend, createFragmentParamsList(0));

        Assert.assertEquals(1, tasks.size());
        Assert.assertTrue(tasks.containsKey(0));

        executionProfile.updateProfile(createQueryProfile(queryId, 0), backend.getHeartbeatAddress(), true);
        Assert.assertTrue(executionProfile.isCompleted());
    }

    private static TPipelineFragmentParamsList createFragmentParamsList(int fragmentId) {
        TPipelineInstanceParams instanceParams = new TPipelineInstanceParams();
        instanceParams.setFragmentInstanceId(new TUniqueId(3, 4));

        TPipelineFragmentParams fragmentParams = new TPipelineFragmentParams();
        fragmentParams.setFragmentId(fragmentId);
        fragmentParams.setLocalParams(Lists.newArrayList(instanceParams));

        TPipelineFragmentParamsList paramsList = new TPipelineFragmentParamsList();
        paramsList.setParamsList(Lists.newArrayList(fragmentParams));
        return paramsList;
    }

    private static TQueryProfile createQueryProfile(TUniqueId queryId, int fragmentId) {
        TQueryProfile queryProfile = new TQueryProfile();
        queryProfile.setQueryId(queryId);
        queryProfile.putToFragmentIdToProfile(fragmentId, Lists.newArrayList(createReportParam()));
        return queryProfile;
    }

    private static TDetailedReportParams createReportParam() {
        TRuntimeProfileNode node = new TRuntimeProfileNode();
        node.setName("PipelineProfile");
        node.setNumChildren(0);
        node.setCounters(Lists.newArrayList());
        node.setMetadata(0);
        node.setIndent(false);
        node.setInfoStrings(Maps.newHashMap());
        node.setInfoStringsDisplayOrder(Lists.newArrayList());
        node.setChildCountersMap(Maps.newHashMap());
        node.setTimestamp(0);

        TRuntimeProfileTree tree = new TRuntimeProfileTree();
        tree.setNodes(Lists.newArrayList(node));

        TDetailedReportParams params = new TDetailedReportParams();
        params.setProfile(tree);
        params.setIsFragmentLevel(false);
        return params;
    }
}
