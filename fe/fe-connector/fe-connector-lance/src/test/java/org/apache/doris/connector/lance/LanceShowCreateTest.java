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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

class LanceShowCreateTest {
    @Test
    void nestedAnnotationsAndEscapedNamesSurviveRendering() {
        ConnectorType nested = ConnectorType.structOf(Collections.singletonList("ch`ild"),
                Collections.singletonList(ConnectorType.of("INT")), Collections.singletonList(false),
                Collections.singletonList("nested\"note"));
        String ddl = LanceShowCreate.render("db", "ta`ble", Collections.singletonList(
                new ConnectorColumn("value", nested, "top\ncomment", true, null)),
                Collections.singletonMap("owner", "value\\with\"quotes"));
        Assertions.assertTrue(ddl.contains("`ta``ble`"), ddl);
        Assertions.assertTrue(ddl.contains("STRUCT<`ch``ild`: INT NOT NULL COMMENT \"nested\\\"note\">"), ddl);
        Assertions.assertTrue(ddl.contains("COMMENT \"top\\ncomment\""), ddl);
        Assertions.assertTrue(ddl.contains("\"owner\" = \"value\\\\with\\\"quotes\""), ddl);
        Assertions.assertEquals("VARBINARY(16)", LanceShowCreate.type(ConnectorType.of("VARBINARY", 16, 0)));
        Assertions.assertEquals(nested, LanceTypeMapping.toConnectorType(
                LanceWriteSchema.field("value", nested, true, null)));
    }
}
