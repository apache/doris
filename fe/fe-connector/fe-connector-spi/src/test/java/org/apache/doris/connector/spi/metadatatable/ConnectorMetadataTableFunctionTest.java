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

package org.apache.doris.connector.spi.metadatatable;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class ConnectorMetadataTableFunctionTest {

    private static ConnectorColumn column(String name, String type) {
        return new ConnectorColumn(name, ConnectorType.of(type), null, true, null);
    }

    @Test
    public void keepsItsOwnCopyOfTheColumnsAndArguments() {
        List<ConnectorColumn> columns = new ArrayList<>(Arrays.asList(column("Name", "STRING"),
                column("Version", "BIGINT")));
        Set<String> arguments = new HashSet<>(Collections.singleton("snapshot"));
        ConnectorMetadataTableFunction function = new ConnectorMetadataTableFunction("my_entries", columns,
                arguments);
        columns.add(column("Extra", "INT"));
        arguments.add("other");

        Assertions.assertEquals("my_entries", function.getName());
        Assertions.assertEquals(Arrays.asList("Name", "Version"), Arrays.asList(
                function.getColumns().get(0).getName(), function.getColumns().get(1).getName()));
        Assertions.assertEquals(Collections.singleton("snapshot"), function.getArguments());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> function.getColumns().add(column("x", "INT")));
        Assertions.assertThrows(UnsupportedOperationException.class, () -> function.getArguments().add("x"));
    }

    @Test
    public void acceptsEveryDocumentedColumnType() {
        List<ConnectorColumn> columns = new ArrayList<>();
        for (String type : Arrays.asList("BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE",
                "CHAR", "VARCHAR", "STRING")) {
            columns.add(column("c_" + type, type));
        }
        Assertions.assertEquals(10,
                new ConnectorMetadataTableFunction("f", columns, Collections.emptySet()).getColumns().size());
        Assertions.assertEquals(10, ConnectorMetadataTableFunction.COLUMN_TYPES.size());
    }

    @Test
    public void refusesMalformedDeclarations() {
        List<ConnectorColumn> one = Collections.singletonList(column("c", "STRING"));
        Set<String> none = Collections.emptySet();
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorMetadataTableFunction(" ", one, none));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorMetadataTableFunction("My_Entries", one, none));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorMetadataTableFunction("f", Collections.emptyList(), none));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ConnectorMetadataTableFunction("f",
                Collections.singletonList(column("d", "DATETIMEV2")), none));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ConnectorMetadataTableFunction("f",
                Arrays.asList(column("c", "STRING"), column("C", "INT")), none));
        // Java case-insensitive projection also treats the Unicode dotless i as equal to i.
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ConnectorMetadataTableFunction("f",
                Arrays.asList(column("i", "STRING"), column("ı", "STRING")), none));
        for (String argument : Arrays.asList("table", "Snapshot", " ")) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new ConnectorMetadataTableFunction("f", one, Collections.singleton(argument)),
                    argument);
        }
    }
}
