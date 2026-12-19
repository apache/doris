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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Type;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

public class ExternalViewTest {
    @Test
    public void declaredColumnsOverrideTheCachedTableSchema() {
        // WHY: LogicalView names and counts a view's output by getFullSchema(). The table's schema comes from a
        // name-keyed cache that can still describe an earlier version of the view, while a view read through view
        // metadata is bound from the version this statement reads. MUTATION: let the pinned view delegate to the
        // table -> one cached column instead of the two declared -> red.
        Column cached = new Column("declared_col", Type.INT);
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getFullSchema()).thenReturn(List.of(cached));
        Mockito.when(table.getBaseSchema()).thenReturn(List.of(cached));
        Mockito.when(table.getColumn("declared_col")).thenReturn(cached);
        List<Column> declared = List.of(new Column("declared_col", Type.INT), new Column("added_col", Type.INT));

        ExternalView pinned = new ExternalView(table, "SELECT 42 AS a, 43 AS b", declared);
        Assertions.assertEquals(declared, pinned.getFullSchema());
        Assertions.assertEquals(declared, pinned.getBaseSchema());
        Assertions.assertEquals(declared, pinned.getBaseSchema(true));
        Assertions.assertSame(declared.get(1), pinned.getColumn("ADDED_COL"));
        Assertions.assertTrue(pinned.usesInvokerPrivileges());

        // A view read through its stored definition keeps the table's schema and privileges, as before.
        ExternalView stored = new ExternalView(table, "SELECT 7");
        Assertions.assertEquals(List.of(cached), stored.getFullSchema());
        Assertions.assertSame(cached, stored.getColumn("declared_col"));
        Assertions.assertFalse(stored.usesInvokerPrivileges());
    }
}
