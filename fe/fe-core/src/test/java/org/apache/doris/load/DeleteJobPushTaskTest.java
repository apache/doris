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

package org.apache.doris.load;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.Predicate;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.task.PushTask;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class DeleteJobPushTaskTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
    }

    @Test
    public void testPushTaskMarksBloomFilterColumns() throws Exception {
        createTable("CREATE TABLE test.t_bf (k1 INT, v1 VARCHAR(20), v2 VARCHAR(20)) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'bloom_filter_columns' = 'v1')");
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) database.getTableOrMetaException("t_bf");
        Predicate condition = new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(null, "k1"), new IntLiteral(1));
        DeleteJob job = DeleteJob.newBuilder().buildWithNereids(new DeleteJob.BuildParams(database, table,
                Collections.emptyList(), Lists.newArrayList(table.getPartitions()),
                Collections.singletonList(condition)));
        try {
            job.dispatch();
            Set<PushTask> tasks = Deencapsulation.getField(job, "pushTasks");
            Assertions.assertEquals(1, tasks.size());
            Map<String, Boolean> bloomFilterColumns = tasks.iterator().next().toThrift().getColumnsDesc().stream()
                    .collect(Collectors.toMap(TColumn::getColumnName, TColumn::isIsBloomFilterColumn));
            Assertions.assertTrue(bloomFilterColumns.get("v1"));
            Assertions.assertFalse(bloomFilterColumns.get("v2"));
        } finally {
            job.cleanUp();
        }
    }
}
