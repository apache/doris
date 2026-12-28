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


package org.apache.doris.datasource.scan;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.thrift.TBlobReadResource;
import org.apache.doris.thrift.TExternalScanRange;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TLanceBlobResource;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocations;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

class PluginDrivenScanNodeBlobReadResourcesTest {
    @Test
    void freezesIdsBeforeBindingInitialAndLaterRangesOnPluginClassLoader() {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(node.getId()).thenReturn(new PlanNodeId(7));
        TBlobReadResource resource = new TBlobReadResource().setLanceResource(new TLanceBlobResource()
                .setDatasetUri("s3://bucket/data.lance").setVersion(7).setColumnName("content"));
        TFileScanRangeParams params = new TFileScanRangeParams();
        params.putToBlobReadResources("content", resource);
        Deencapsulation.setField(node, "params", params);
        TFileRangeDesc initial = new TFileRangeDesc().setPath("initial");
        TScanRangeLocations placeholder = new TScanRangeLocations().setScanRange(new TScanRange()
                .setExtScanRange(new TExternalScanRange().setFileScanRange(new TFileScanRange())));
        Deencapsulation.setField(node, "scanRangeLocations", Arrays.asList(location(initial), placeholder));
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Connector connector = Mockito.mock(Connector.class);
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(connector.getScanPlanProvider(handle)).thenReturn(provider);
        Deencapsulation.setField(node, "connector", connector);
        Deencapsulation.setField(node, "currentHandle", handle);
        Map<TFileRangeDesc, Integer> seen = new ConcurrentHashMap<>();
        Mockito.doAnswer(invocation -> {
            Assertions.assertSame(provider.getClass().getClassLoader(),
                    Thread.currentThread().getContextClassLoader());
            Map<String, TBlobReadResource> resources = invocation.getArgument(1);
            Assertions.assertTrue(resources.get("content").getSourceId() > 0);
            seen.put(invocation.getArgument(0), resources.get("content").getSourceId());
            return null;
        }).when(provider).bindBlobReadResources(Mockito.any(), Mockito.anyMap());
        withDistinctContextLoader(() -> {
            Map<Integer, TBlobReadResource> planned = BlobReadResourcePlanner.plan(Collections.singletonList(node));
            Assertions.assertEquals(Collections.singletonMap(1, resource), planned);
        });
        Assertions.assertEquals(1, seen.get(initial));
        TFileRangeDesc later = new TFileRangeDesc().setPath("later");
        CompletableFuture.runAsync(() -> withDistinctContextLoader(
                () -> node.bindBlobReadResources(Collections.singletonList(location(later))))).join();
        Assertions.assertEquals(1, seen.get(later));
        Assertions.assertEquals(2, seen.size());
    }

    private static void withDistinctContextLoader(Runnable action) {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        ClassLoader caller = new ClassLoader(previous) { };
        Thread.currentThread().setContextClassLoader(caller);
        try {
            action.run();
            Assertions.assertSame(caller, Thread.currentThread().getContextClassLoader());
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    private static TScanRangeLocations location(TFileRangeDesc range) {
        return new TScanRangeLocations().setScanRange(new TScanRange().setExtScanRange(
                new TExternalScanRange().setFileScanRange(new TFileScanRange()
                        .setRanges(Collections.singletonList(range)))));
    }
}
