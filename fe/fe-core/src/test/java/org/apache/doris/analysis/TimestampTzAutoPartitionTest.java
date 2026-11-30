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

package org.apache.doris.analysis;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.common.FeConstants;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

class TimestampTzAutoPartitionTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("tz_auto");
    }

    private OlapTable create(String name, String partition) throws Exception {
        return create(name, partition, "TIMESTAMPTZ(6)");
    }

    private OlapTable create(String name, String partition, String type) throws Exception {
        createTable("CREATE TABLE tz_auto." + name + " (id INT, ts " + type + " NOT NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY " + partition
                + " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        return (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto")
                .getTableOrAnalysisException(name);
    }

    private TCreatePartitionResult request(OlapTable table, String... values) throws Exception {
        TCreatePartitionRequest request = partitionRequest(table, values);
        request.setSupportsTimestamptzPartitionRouting(true);
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance())
                .createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        return result;
    }

    private TCreatePartitionRequest partitionRequest(OlapTable table, String... values) throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(db.getId());
        request.setTableId(table.getId());
        List<List<TNullableStringLiteral>> rows = new ArrayList<>();
        for (String value : values) {
            rows.add(List.of(new TNullableStringLiteral().setValue(value)));
        }
        request.setPartitionValues(rows);
        return request;
    }

    private List<Range<PartitionKey>> ranges(OlapTable table) {
        return table.getPartitionInfo().getIdToItem(false).values().stream()
                .map(item -> ((RangePartitionItem) item).getItems())
                .sorted(Comparator.comparing(Range::lowerEndpoint)).collect(Collectors.toList());
    }

    @Test
    void rangeRejectsLegacyWriterBeforeCreatingGap() throws Exception {
        OlapTable table = create("range_old_writer", "RANGE (date_trunc(ts, 'day')) (PARTITION utc_day "
                + "VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-05 00:00:00+00:00')))");
        // An old Shanghai writer projects 01:00Z to the preceding 16:00Z. Returning
        // a gap ending at 00:00Z would let it commit the original row outside that gap.
        TCreatePartitionRequest legacy = partitionRequest(table, "2024-01-03 16:00:00+00:00");
        Assertions.assertFalse(legacy.isSetSupportsTimestamptzPartitionRouting());
        assertRoutingRejected(table, legacy, "upgrade the writing BE");
        legacy.setSupportsTimestamptzPartitionRouting(false);
        assertRoutingRejected(table, legacy, "upgrade the writing BE");
    }

    @Test
    void rangeWaitsForEveryBackendBeforePublishingGaps() throws Exception {
        OlapTable table = create("range_old_peer", "RANGE (date_trunc(ts, 'day')) (PARTITION middle "
                + "VALUES [('2024-01-04 08:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))");
        Backend peer = Mockito.mock(Backend.class);
        Mockito.when(peer.getId()).thenReturn(Long.MAX_VALUE);
        Mockito.when(peer.getHost()).thenReturn("127.0.0.2");
        Env.getCurrentSystemInfo().addBackend(peer);
        try {
            // The caller has upgraded, but even an unavailable old peer can rejoin and
            // obtain the new gaps in its plan without making a createPartition request.
            TCreatePartitionRequest upgraded = partitionRequest(table, "2024-01-04 00:00:00+00:00");
            upgraded.setSupportsTimestamptzPartitionRouting(true);
            assertRoutingRejected(table, upgraded, "upgrade BE " + peer.getId());
            Mockito.when(peer.isTimestampTzPartitionRoutingSupported()).thenReturn(true);
            TCreatePartitionResult result = request(table, "2024-01-04 00:00:00+00:00");
            Assertions.assertEquals(3, table.getPartitionNum());
            Assertions.assertEquals(3, result.getPartitionsSize());
        } finally {
            Env.getCurrentSystemInfo().replayDropBackend(peer);
        }
    }

    @Test
    void legacyRequestsStillWorkForListAndDatetimeRange() throws Exception {
        OlapTable list = create("list_old_writer", "LIST (ts) ()");
        OlapTable range = create("datetime_old_writer", "RANGE (date_trunc(ts, 'day')) ()", "DATETIMEV2(6)");
        for (OlapTable table : List.of(list, range)) {
            String value = table == list ? "2024-01-04 08:00:00+08:00" : "2024-01-04 00:00:00";
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance())
                    .createPartition(partitionRequest(table, value));
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
            Assertions.assertEquals(1, table.getPartitionNum());
        }
    }

    private void assertRoutingRejected(OlapTable table, TCreatePartitionRequest request, String message)
            throws Exception {
        List<Range<PartitionKey>> before = ranges(table);
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
        Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains(message), result.toString());
        Assertions.assertEquals(before, ranges(table));
        Assertions.assertFalse(result.isSetPartitions());
    }

    @Test
    void listUsesOneIdentityForEquivalentOffsetsAndPrecision() throws Exception {
        OlapTable table = create("list_offsets", "LIST (ts) ()");
        TCreatePartitionResult first = request(table, "2024-06-17 00:00:00+00:00",
                "2024-06-17 08:00:00.000000+08:00", "2024-06-17 05:45:00.000+05:45");
        Assertions.assertEquals(1, table.getPartitionNum());
        Assertions.assertEquals(1, first.getPartitionsSize());
        long id = table.getPartitions().iterator().next().getId();
        TCreatePartitionResult repeat = request(table, "2024-06-16 20:00:00-04:00");
        Assertions.assertEquals(1, table.getPartitionNum());
        Assertions.assertEquals(id, repeat.getPartitions().get(0).getId());
    }

    @Test
    void listReusesPersistedNonCanonicalName() throws Exception {
        OlapTable table = create("list_legacy", "LIST (ts) (PARTITION old_shanghai "
                + "VALUES IN ('2024-06-17 08:00:00+08:00'))");
        long id = table.getPartition("old_shanghai").getId();
        TCreatePartitionResult result = request(table, "2024-06-17 00:00:00.000000+00:00");
        Assertions.assertEquals(1, table.getPartitionNum());
        Assertions.assertEquals(id, result.getPartitions().get(0).getId());
    }

    @Test
    void rangeKeepsUtcBoundaryInNonUtcFeContext() throws Exception {
        String original = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("Asia/Shanghai");
            OlapTable table = create("range_offsets", "RANGE (date_trunc(ts, 'day')) ()");
            request(table, "2024-01-04 00:00:00.000000+00:00");
            request(table, "2024-01-04 05:45:00.000000+05:45");
            Assertions.assertEquals(1, table.getPartitionNum());
            Range<PartitionKey> range = ranges(table).get(0);
            Assertions.assertEquals("2024-01-04 00:00:00.000000+00:00",
                    range.lowerEndpoint().getKeys().get(0).getStringValue());
            Assertions.assertEquals("2024-01-05 00:00:00.000000+00:00",
                    range.upperEndpoint().getKeys().get(0).getStringValue());
        } finally {
            connectContext.getSessionVariable().setTimeZone(original);
        }
    }

    @Test
    void rangeFillsBothGapsAndReturnsExistingTablets() throws Exception {
        OlapTable table = create("range_legacy", "RANGE (date_trunc(ts, 'day')) (PARTITION middle "
                + "VALUES [('2024-01-04 08:00:00.123456+00:00'), "
                + "('2024-01-04 16:00:00.123456+00:00')))");
        long originalId = table.getPartition("middle").getId();
        TCreatePartitionResult result = request(table, "2024-01-04 00:00:00+00:00");
        Assertions.assertEquals(3, table.getPartitionNum());
        Assertions.assertEquals(3, result.getPartitionsSize());
        Assertions.assertEquals(originalId, table.getPartition("middle").getId());
        List<Range<PartitionKey>> ranges = ranges(table);
        Assertions.assertEquals("2024-01-04 00:00:00.000000+00:00",
                ranges.get(0).lowerEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals(ranges.get(0).upperEndpoint(), ranges.get(1).lowerEndpoint());
        Assertions.assertEquals(ranges.get(1).upperEndpoint(), ranges.get(2).lowerEndpoint());
        Assertions.assertEquals("2024-01-05 00:00:00.000000+00:00",
                ranges.get(2).upperEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertTrue(table.getPartitions().stream()
                .allMatch(partition -> partition.getName().length() <= 50));
        TCreatePartitionResult repeat = request(table, "2024-01-04 08:00:00+08:00");
        Assertions.assertEquals(3, table.getPartitionNum());
        Assertions.assertEquals(3, repeat.getPartitionsSize());
    }
}
