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

package org.apache.doris.datasource.tvf.source;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.Backend;
import org.apache.doris.tablefunction.MetadataTableValuedFunction;
import org.apache.doris.thrift.TMetaScanRange;
import org.apache.doris.thrift.TMetadataType;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TScanRangeLocations;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;

/**
 * Test for MetadataScanNode, focusing on initedScanRangeLocations logic
 */
public class MetadataScanNodeTest {

    @Mock
    private MetadataTableValuedFunction mockTvf;

    @Mock
    private Backend mockBackend;

    private TupleDescriptor tupleDescriptor;
    private PlanNodeId planNodeId;

    @BeforeEach
    public void setUp() {
        MockitoAnnotations.openMocks(this);
        tupleDescriptor = new TupleDescriptor(new TupleId(1));
        planNodeId = new PlanNodeId(1);
    }

    /**
     * Test that initedScanRangeLocations is false initially
     */
    @Test
    public void testInitedScanRangeLocationsInitialState() throws Exception {
        MetadataScanNode scanNode = new MetadataScanNode(planNodeId, tupleDescriptor, mockTvf, ScanContext.EMPTY);

        // Use reflection to access the private field
        Field field = MetadataScanNode.class.getDeclaredField("initedScanRangeLocations");
        field.setAccessible(true);
        boolean initedValue = (Boolean) field.get(scanNode);

        Assertions.assertFalse(initedValue, "initedScanRangeLocations should be false initially");
    }

    /**
     * Test that initedScanRangeLocations becomes true after first call to
     * getScanRangeLocations
     */
    @Test
    public void testInitedScanRangeLocationsAfterFirstCall() throws Exception {
        // Setup mocks
        Mockito.when(mockBackend.getId()).thenReturn(1L);
        Mockito.when(mockBackend.getHost()).thenReturn("localhost");
        Mockito.when(mockBackend.getBePort()).thenReturn(9060);

        TMetaScanRange metaScanRange = new TMetaScanRange();
        metaScanRange.setMetadataType(TMetadataType.BACKENDS);
        // Not setting serializedSplits so isSetSerializedSplits() returns false

        Mockito.when(mockTvf.getMetaScanRange(Mockito.anyList())).thenReturn(metaScanRange);

        MetadataScanNode scanNode = new MetadataScanNode(planNodeId, tupleDescriptor, mockTvf, ScanContext.EMPTY);

        // Mock the backend policy using reflection
        mockBackendPolicy(scanNode);

        // Use reflection to check initial state
        Field field = MetadataScanNode.class.getDeclaredField("initedScanRangeLocations");
        field.setAccessible(true);

        Assertions.assertFalse((Boolean) field.get(scanNode), "initedScanRangeLocations should be false initially");

        // Call getScanRangeLocations for the first time
        List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(1000);

        // Check that initedScanRangeLocations is now true
        Assertions.assertTrue((Boolean) field.get(scanNode), "initedScanRangeLocations should be true after first call");

        // Verify we got some scan range locations
        Assertions.assertNotNull(locations, "Scan range locations should not be null");
    }

    /**
     * Test that multiple calls to getScanRangeLocations don't reinitialize
     */
    @Test
    public void testMultipleCallsToGetScanRangeLocations() throws Exception {
        // Setup mocks
        Mockito.when(mockBackend.getId()).thenReturn(1L);
        Mockito.when(mockBackend.getHost()).thenReturn("localhost");
        Mockito.when(mockBackend.getBePort()).thenReturn(9060);

        TMetaScanRange metaScanRange = new TMetaScanRange();
        metaScanRange.setMetadataType(TMetadataType.BACKENDS);

        Mockito.when(mockTvf.getMetaScanRange(Mockito.anyList())).thenReturn(metaScanRange);

        MetadataScanNode scanNode = new MetadataScanNode(planNodeId, tupleDescriptor, mockTvf, ScanContext.EMPTY);
        mockBackendPolicy(scanNode);

        // Call getScanRangeLocations multiple times
        List<TScanRangeLocations> locations1 = scanNode.getScanRangeLocations(1000);
        List<TScanRangeLocations> locations2 = scanNode.getScanRangeLocations(1000);
        List<TScanRangeLocations> locations3 = scanNode.getScanRangeLocations(1000);

        // All calls should return the same cached result
        Assertions.assertEquals(locations1.size(), locations2.size(), "Multiple calls should return same result");
        Assertions.assertEquals(locations1.size(), locations3.size(), "Multiple calls should return same result");

        // Verify that getMetaScanRange was only called once (during first call)
        Mockito.verify(mockTvf, Mockito.times(1)).getMetaScanRange(Mockito.anyList());
    }

    /**
     * The scan of a metadata table function names, for a session narrowed by SU, the target and the role
     * subset the session runs under, which the BE sends back on its metadata requests; for a session that is
     * not narrowed it names no subset.
     */
    @Test
    public void testScanNamesTheRoleSubsetOfANarrowedSession() {
        Mockito.when(mockTvf.getMetadataType()).thenReturn(TMetadataType.CATALOGS);
        MetadataScanNode scanNode = new MetadataScanNode(planNodeId, tupleDescriptor, mockTvf, ScanContext.EMPTY);
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("meta_svc", "%"));
        ctx.setThreadLocalInfo();
        try {
            TPlanNode plain = new TPlanNode();
            scanNode.toThrift(plain);
            Assertions.assertEquals("meta_svc", plain.getMetaScanNode().getCurrentUserIdent().getUsername());
            Assertions.assertFalse(plain.getMetaScanNode().isSetCurrentRoles());

            ctx.applySessionNarrowing(UserIdentity.createAnalyzedUserIdentWithIp("meta_person", "%"),
                    Collections.singleton("meta_role"));
            TPlanNode narrowed = new TPlanNode();
            scanNode.toThrift(narrowed);
            Assertions.assertEquals("meta_person", narrowed.getMetaScanNode().getCurrentUserIdent().getUsername());
            Assertions.assertEquals(Collections.singleton("meta_role"), narrowed.getMetaScanNode().getCurrentRoles());
        } finally {
            ConnectContext.remove();
        }
    }

    /**
     * Helper method to mock the backend policy using reflection
     */
    private void mockBackendPolicy(MetadataScanNode scanNode) throws Exception {
        // Create a mock backend policy
        Object mockBackendPolicy = Mockito
                .mock(Class.forName("org.apache.doris.datasource.scan.FederationBackendPolicy"));

        // Set up the mock to return our mock backend
        Mockito.when(mockBackendPolicy.getClass().getMethod("getNextBe").invoke(mockBackendPolicy))
                .thenReturn(mockBackend);

        // Use reflection to set the backendPolicy field
        Field backendPolicyField = scanNode.getClass().getSuperclass().getDeclaredField("backendPolicy");
        backendPolicyField.setAccessible(true);
        backendPolicyField.set(scanNode, mockBackendPolicy);
    }
}
