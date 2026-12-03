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

package org.apache.doris.alter;

import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyColumnOp;
import org.apache.doris.nereids.util.MemoTestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.LinkedList;
import java.util.List;
import java.util.Map;

class AggStateSchemaChangeTest {
    @Test
    void testSameSignatureModifyKeepsStoredCodec() {
        MemoTestUtils.createConnectContext();
        for (int[] versions : new int[][] {{21, 20}, {19, 21}, {8, 21}}) {
            for (boolean allowNull : new boolean[] {false, true}) {
                AggStateType stored = new AggStateType("bitmap_intersect", false,
                        List.of(Type.BITMAP), List.of(true), versions[0]);
                // The old catalog omits the result type. Analysis of a new MODIFY
                // declaration supplies BITMAP. This must not select a new codec.
                AggStateType parsed = new AggStateType("bitmap_intersect", false,
                        List.of(Type.BITMAP), List.of(true), Type.BITMAP, versions[1]);
                Column original = new Column("b", stored, false, AggregateType.GENERIC, false, null, "old");
                Column modified = new Column("b", parsed, false, AggregateType.GENERIC, allowNull, null, "new");
                ModifyColumnOp operation = Mockito.mock(ModifyColumnOp.class);
                Mockito.when(operation.getColumn()).thenReturn(modified);
                OlapTable table = Mockito.mock(OlapTable.class);
                Mockito.when(table.getKeysType()).thenReturn(KeysType.AGG_KEYS);
                Mockito.when(table.getName()).thenReturn("t");
                Mockito.when(table.getIndexIdByName("t")).thenReturn(1L);
                Mockito.when(table.getBaseIndexMeta()).thenReturn(Mockito.mock(MaterializedIndexMeta.class));
                Mockito.when(table.getIndexIdToSchema()).thenReturn(Map.of(1L, List.of(original),
                        2L, List.of(new Column(original))));
                Map<Long, LinkedList<Column>> schemas = Map.of(
                        1L, new LinkedList<>(List.of(original)),
                        2L, new LinkedList<>(List.of(new Column(original))));
                // One value column in two indices is enough to test the shared
                // handler and its rollup copy. No tablets or background job are needed.
                Deencapsulation.invoke(new SchemaChangeHandler(), "processModifyColumn", operation, table, schemas);
                for (List<Column> columns : schemas.values()) {
                    Assertions.assertSame(stored, columns.get(0).getType());
                    // Column normalizes AGG_STATE to NOT NULL even when the DDL
                    // requests NULL. Preserving its codec must retain that rule.
                    Assertions.assertFalse(columns.get(0).isAllowNull());
                    Assertions.assertEquals("new", columns.get(0).getComment());
                }
                Assertions.assertNotEquals(stored, parsed);
            }
        }
    }

    @Test
    void testSignatureComparisonDoesNotHideAFunctionChange() {
        AggStateType source = new AggStateType("bitmap_intersect", false,
                List.of(Type.BITMAP), List.of(true), 21);
        // Preserving a codec is valid only for the same aggregate signature.
        // Equal argument layouts alone do not make UNION and INTERSECT equivalent.
        Assertions.assertFalse(source.hasSameAggregateSignature(new AggStateType("bitmap_union", false,
                List.of(Type.BITMAP), List.of(true), 20)));
        Assertions.assertFalse(source.hasSameAggregateSignature(new AggStateType("bitmap_intersect", false,
                List.of(Type.BITMAP), List.of(false), 20)));
        Assertions.assertFalse(source.hasSameAggregateSignature(new AggStateType("bitmap_intersect", true,
                List.of(Type.BITMAP), List.of(true), 20)));
    }
}
