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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.common.FeConstants;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

class TimestampTzAutoPartitionTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("tz_auto");
    }

    @ParameterizedTest
    @ValueSource(strings = {"+00:00", "Asia/Shanghai", "+05:45"})
    void rangeDescriptorsPreserveUtcInEveryFeSession(String zone) throws Exception {
        String name = "range_" + zone.replaceAll("[^A-Za-z0-9]", "_");
        String previousZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone(zone);
            createTable("CREATE TABLE tz_auto." + name + " (id INT, ts TIMESTAMPTZ(6) NOT NULL) "
                    + "DUPLICATE KEY(id) AUTO PARTITION BY RANGE(date_trunc(ts, 'day')) () "
                    + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
            OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto")
                    .getTableOrAnalysisException(name);
            TCreatePartitionRequest request = new TCreatePartitionRequest();
            request.setDbId(Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto").getId());
            request.setTableId(table.getId());
            request.setPartitionValues(List.of(List.of(new TNullableStringLiteral()
                    .setValue("2024-01-04 00:00:00.000000+00:00"))));
            FrontendServiceImpl service = new FrontendServiceImpl(ExecuteEnv.getInstance());
            TCreatePartitionResult first = service.createPartition(request);
            Assertions.assertEquals(TStatusCode.OK, first.getStatus().getStatusCode(), first.toString());
            TCreatePartitionResult second = service.createPartition(request);
            Assertions.assertEquals(TStatusCode.OK, second.getStatus().getStatusCode(), second.toString());
            Assertions.assertEquals(first.getPartitions().get(0).getId(), second.getPartitions().get(0).getId());
            Assertions.assertEquals(1, table.getPartitionNum());
            Range<PartitionKey> bounds = ((RangePartitionItem) table.getPartitionInfo()
                    .getItem(first.getPartitions().get(0).getId())).getItems();
            Assertions.assertEquals("2024-01-04 00:00:00.000000+00:00",
                    bounds.lowerEndpoint().getKeys().get(0).getStringValue());
            Assertions.assertEquals("2024-01-05 00:00:00.000000+00:00",
                    bounds.upperEndpoint().getKeys().get(0).getStringValue());
        } finally {
            connectContext.getSessionVariable().setTimeZone(previousZone);
        }
    }
}
