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

package org.apache.doris.cdcclient.utils;

import org.apache.doris.cdcclient.source.factory.DataSource;

import io.debezium.relational.Column;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Tests source-column adaptation and structured ADD requests. */
class SchemaChangeHelperTest {
    @Test
    void sourceMetadataDecodesScaleOnlyForPostgres() {
        Column column =
                Column.editor().name("amount").type("numeric").length(8).scale(2046).create();
        assertEquals(-2, SchemaChangeHelper.sourceColumn(DataSource.POSTGRES, column).getScale());
        assertEquals(2046, SchemaChangeHelper.sourceColumn(DataSource.MYSQL, column).getScale());
        assertEquals(
                2046, SchemaChangeHelper.sourceColumn(DataSource.OCEANBASE, column).getScale());
    }

    @Test
    void jsonArrayAddColumnsKeepSourceTypes() {
        for (String type : new String[] {"_json", "_jsonb"}) {
            var column = SchemaChangeHelper.sourceColumn(DataSource.POSTGRES,
                    Column.editor().name("documents").type(type).create());
            column.setArrayDimensions(1);
            var request = SchemaChangeHelper.addColumn(CdcTypeMapper.POSTGRES, "target_table", column);
            assertEquals("ARRAY<STRING>", request.getColumn().getDorisType());
            assertEquals(type, request.getColumn().getSourceType());
        }
    }

    @Test
    void sharedColumnsRoundTripWithoutSql() throws Exception {
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        Column column = Column.editor().name("amount").type("numeric").length(20).scale(6)
                .comment("source comment").optional(false).create();
        var request = SchemaChangeHelper.addColumn(CdcTypeMapper.POSTGRES, "target.table",
                SchemaChangeHelper.sourceColumn(DataSource.POSTGRES, column));
        var json = mapper.readTree(mapper.writeValueAsString(request));
        assertEquals("numeric", json.path("column").path("sourceType").asText());
        assertEquals("DECIMAL(20,6)", json.path("column").path("dorisType").asText());
        assertEquals(true, json.path("column").path("nullable").asBoolean());
        assertEquals("source comment", json.path("column").path("comment").asText());
        assertEquals(false, json.has("stmt"));
        assertEquals(
                request,
                mapper.treeToValue(json, org.apache.doris.job.cdc.request.AlterTableRequest.class));
    }
}
