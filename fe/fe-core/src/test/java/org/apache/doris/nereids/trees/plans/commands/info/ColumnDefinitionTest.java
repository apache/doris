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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.UuidType;
import org.apache.doris.proto.OlapFile;
import org.apache.doris.thrift.TColumn;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Optional;

public class ColumnDefinitionTest {
    @Test
    public void testAddColumnRejectsUuidDynamicDefaults() {
        for (String function : new String[] {"uuid_v4", "uuid_v7", "generateUUIDv4", "generate_uuid_v7"}) {
            ColumnDefinition column = new ColumnDefinition("u", UuidType.INSTANCE, false, null, false,
                    Optional.of(DefaultValue.uuidDefaultValue(function)), "");
            org.apache.doris.common.AnalysisException error = Assertions.assertThrows(
                    org.apache.doris.common.AnalysisException.class,
                    () -> AddColumnOp.validateColumnDef(null, column, null, null));
            Assertions.assertEquals("ADD COLUMN does not support UUID dynamic default values", error.getDetailMessage());
        }
        ColumnDefinition literal = new ColumnDefinition("u", UuidType.INSTANCE, false, null, false,
                Optional.of(new DefaultValue("00112233-4455-6677-8899-aabbccddeeff")), "");
        Assertions.assertFalse(literal.hasUuidDefaultValue());
    }

    @Test
    public void testTimestampNsDefaultsAreNormalizedForExternalDdl() {
        String[][] values = {
                {"20240102", "2024-01-02 00:00:00.000000000"},
                {"20240102030405", "2024-01-02 03:04:05.000000000"},
                {"2024-01-02 03:04:05.123456789", "2024-01-02 03:04:05.123456789"}
        };
        for (String[] value : values) {
            ColumnDefinition column = new ColumnDefinition("ts", TimeStampNsType.INSTANCE,
                    false, null, true, Optional.of(new DefaultValue(value[0])), "");
            column.validate(false, ImmutableSet.of(), ImmutableSet.of(), false, KeysType.DUP_KEYS);
            Assertions.assertEquals(value[1], column.translateToCatalogStyle().getDefaultValue());
            Assertions.assertEquals(value[1], column.translateToCatalogStyleForSchemaChange().getDefaultValue());
        }
    }

    @Test
    public void testTimestampTzSchemaChangeCurrentTimestampDefaults() throws Exception {
        TimeStampTzType type = TimeStampTzType.of(6);
        DefaultValue[] defaults = {
                DefaultValue.CURRENT_TIMESTAMP_DEFAULT_VALUE,
                DefaultValue.currentTimeStampDefaultValueWithPrecision(0L, type),
                DefaultValue.currentTimeStampDefaultValueWithPrecision(3L, type),
                DefaultValue.currentTimeStampDefaultValueWithPrecision(6L, type)
        };
        for (DefaultValue defaultValue : defaults) {
            ColumnDefinition definition = new ColumnDefinition("ts", type,
                    false, null, true, Optional.of(defaultValue), "");
            definition.validate(false, ImmutableSet.of(), ImmutableSet.of(), false, KeysType.DUP_KEYS);
            LocalDateTime before = LocalDateTime.now(ZoneOffset.UTC).withNano(0);
            Column column = definition.translateToCatalogStyleForSchemaChange();
            LocalDateTime after = LocalDateTime.now(ZoneOffset.UTC);

            Assertions.assertEquals(defaultValue.getValue(), column.getDefaultValue());
            Assertions.assertNotNull(column.getDefaultValueExprDef());
            TColumn thriftColumn = column.toThrift();
            String rawValue = thriftColumn.getDefaultValue();
            Assertions.assertTrue(rawValue.endsWith("+00:00"));
            Assertions.assertEquals(defaultValue.getValue(), thriftColumn.getDefaultValueExpr());
            OlapFile.ColumnPB protobufColumn = column.toPb(null, null);
            Assertions.assertEquals(rawValue, protobufColumn.getDefaultValue().toStringUtf8());
            Assertions.assertEquals(defaultValue.getValue(), protobufColumn.getDefaultValueExpr().toStringUtf8());
            LocalDateTime instant = new TimestampTzLiteral(type, rawValue).toJavaDateType();
            Assertions.assertFalse(instant.isBefore(before));
            Assertions.assertFalse(instant.isAfter(after));
            int precision = (int) defaultValue.getCurrentTimeStampPrecision();
            Assertions.assertEquals(0, instant.getNano() % (int) Math.pow(10, 9 - precision));
        }
    }
}
