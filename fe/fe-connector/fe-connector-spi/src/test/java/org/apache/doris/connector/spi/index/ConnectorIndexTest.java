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

package org.apache.doris.connector.spi.index;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class ConnectorIndexTest {

    @Test
    public void keepsItsOwnCopyOfTheColumnsInOrder() {
        List<String> columns = new ArrayList<>(Arrays.asList("b", "a.`x.y`"));
        ConnectorIndex index = new ConnectorIndex("idx", columns, "BTree", "{}");
        columns.add("c");

        Assertions.assertEquals("idx", index.getName());
        Assertions.assertEquals(Arrays.asList("b", "a.`x.y`"), index.getColumns());
        Assertions.assertEquals("BTree", index.getIndexType());
        Assertions.assertEquals("{}", index.getProperties());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> index.getColumns().add("d"));
    }

    @Test
    public void refusesAnIndexWithoutNameTypeOrColumns() {
        List<String> one = Collections.singletonList("c");
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ConnectorIndex(" ", one, "BTree", "{}"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ConnectorIndex("i", one, "", "{}"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorIndex("i", Collections.emptyList(), "BTree", "{}"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorIndex("i", Arrays.asList("c", ""), "BTree", "{}"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorIndex("i", Arrays.asList("c", null), "BTree", "{}"));
        Assertions.assertThrows(NullPointerException.class, () -> new ConnectorIndex("i", one, "BTree", null));
    }
}
