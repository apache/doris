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

package org.apache.doris.connector.spi.scan;

import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class ConnectorScanRequestCountSemanticsTest {
    private enum Table implements ConnectorTableHandle {
        INSTANCE
    }

    private enum Carrier implements ConnectorColumnHandle {
        INSTANCE
    }

    @Test
    public void countCarrierSemanticsSurvivePartitionBatchesWithoutMetadataCount() {
        ConnectorScanRequest request = ConnectorScanRequest.builder(Table.INSTANCE, List.of(Carrier.INSTANCE))
                .countStarOnly(true).build().withRequiredPartitions(List.of("p=one"));
        Assertions.assertTrue(request.isCountStarOnly());
        Assertions.assertFalse(request.isCountPushdown());
        Assertions.assertEquals(List.of(Carrier.INSTANCE), request.getColumns());
        Assertions.assertEquals(List.of("p=one"), request.getRequiredPartitions());
    }

    @Test
    public void oldCallersDoNotImplicitlyAuthorizeSkippingValues() {
        ConnectorScanRequest request = ConnectorScanRequest.builder(Table.INSTANCE, List.of(Carrier.INSTANCE))
                .countPushdown(true).aggregatePushdown(true).build();
        Assertions.assertFalse(request.isCountStarOnly());
        Assertions.assertTrue(request.isCountPushdown());
        Assertions.assertTrue(request.isAggregatePushdown());
    }

    @Test
    public void ordinaryScansRetainValueSemantics() {
        ConnectorScanRequest request = ConnectorScanRequest.builder(Table.INSTANCE, List.of(Carrier.INSTANCE)).build();
        Assertions.assertFalse(request.isCountStarOnly());
        Assertions.assertFalse(request.withRequiredPartitions(List.of()).isCountStarOnly());
    }
}
