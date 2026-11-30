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

package org.apache.doris.persist;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.Lists;
import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.Map;

public class TableAddOrDropInvertedIndicesInfoTest {

    private static TableAddOrDropInvertedIndicesInfo addIndexInfo() {
        Map<Long, LinkedList<Column>> indexSchemaMap = new HashMap<>();
        indexSchemaMap.put(3L, Lists.newLinkedList(Lists.newArrayList(
                new Column("v1", ScalarType.createType(PrimitiveType.STRING)))));
        Index index = new Index(10, "idx_v1", Lists.newArrayList("v1"), IndexType.INVERTED, null, "");
        return new TableAddOrDropInvertedIndicesInfo("", 1L, 2L, indexSchemaMap, Lists.newArrayList(index),
                Lists.newArrayList(index), false, 4L, Lists.newArrayList(10L));
    }

    @Test
    public void testBuildIndexIdsRoundTrip() throws Exception {
        TableAddOrDropInvertedIndicesInfo info = addIndexInfo();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        info.write(new DataOutputStream(bytes));

        TableAddOrDropInvertedIndicesInfo read = TableAddOrDropInvertedIndicesInfo.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(Lists.newArrayList(10L), read.getBuildIndexIds());
        Assertions.assertEquals(info.getDbId(), read.getDbId());
        Assertions.assertEquals(info.getTableId(), read.getTableId());
        Assertions.assertEquals(info.getJobId(), read.getJobId());
        Assertions.assertEquals(10L, read.getAlterInvertedIndexes().get(0).getIndexId());
    }

    @Test
    public void testRecordWithoutBuildIndexIds() {
        // A record written before buildIndexIds existed has no index to build.
        JsonObject json = GsonUtils.GSON.toJsonTree(addIndexInfo()).getAsJsonObject();
        json.remove("buildIndexIds");
        TableAddOrDropInvertedIndicesInfo old = GsonUtils.GSON.fromJson(json, TableAddOrDropInvertedIndicesInfo.class);
        Assertions.assertTrue(old.getBuildIndexIds().isEmpty());
    }
}
