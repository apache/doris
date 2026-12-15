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
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TNodeInfo;
import org.apache.doris.thrift.TPaloNodesInfo;
import org.apache.doris.thrift.TPlanNode;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class MaterializationNodeTest {
    @Test
    public void testComputeOnlyGroup() {
        assertNodes(ImmutableList.of(backend(101, true, true, true), backend(102, true, true, true)),
                ImmutableSet.of(101L, 102L));
    }

    @Test
    public void testMixedGroup() {
        assertNodes(ImmutableList.of(backend(101, true, true, true), backend(102, false, true, true),
                backend(103, false, true, true), backend(104, true, false, false),
                backend(105, false, true, false)), ImmutableSet.of(101L, 102L, 103L));
    }

    @Test
    public void testMixOnlyGroup() {
        assertNodes(ImmutableList.of(backend(101, false, true, true), backend(102, false, true, true)),
                ImmutableSet.of(101L, 102L));
    }

    private static Backend backend(long id, boolean computeNode, boolean alive, boolean queryAvailable) {
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getId()).thenReturn(id);
        Mockito.when(backend.getHost()).thenReturn("127.0.0.1");
        Mockito.when(backend.getBrpcPort()).thenReturn(8060);
        Mockito.when(backend.isComputeNode()).thenReturn(computeNode);
        Mockito.when(backend.isMixNode()).thenReturn(!computeNode);
        Mockito.when(backend.isAlive()).thenReturn(alive);
        Mockito.when(backend.isQueryAvailable()).thenReturn(queryAvailable);
        return backend;
    }

    private static void assertNodes(List<Backend> backends, Set<Long> expectedIds) {
        ComputeGroup group = Mockito.mock(ComputeGroup.class);
        Mockito.when(group.getBackendList()).thenReturn(backends);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getComputeGroupSafely()).thenReturn(group);
        try (MockedStatic<ConnectContext> mockedContext = Mockito.mockStatic(ConnectContext.class)) {
            mockedContext.when(ConnectContext::get).thenReturn(context);
            MaterializationNode node = new MaterializationNode(new PlanNodeId(0),
                    new TupleDescriptor(new TupleId(0)), Mockito.mock(PlanNode.class));
            node.setRowIds(ImmutableList.of());
            node.setLazyColumns(ImmutableList.of());
            node.setLocations(ImmutableList.of());
            node.setColumnIdxsLists(ImmutableList.of());
            node.setRowStoreFlags(ImmutableList.of());

            TPlanNode thrift = new TPlanNode();
            node.toThrift(thrift);
            TPaloNodesInfo nodesInfo = thrift.getMaterializationNode().getNodesInfo();
            Assertions.assertDoesNotThrow(nodesInfo::validate);
            Assertions.assertEquals(expectedIds.size(), nodesInfo.getNodesSize());
            Assertions.assertEquals(expectedIds,
                    nodesInfo.getNodes().stream().map(TNodeInfo::getId).collect(Collectors.toSet()));
        }
    }
}
