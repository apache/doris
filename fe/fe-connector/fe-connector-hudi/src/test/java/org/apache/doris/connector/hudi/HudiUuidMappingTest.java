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

package org.apache.doris.connector.hudi;

import org.apache.doris.connector.spi.ConnectorType;

import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.hudi.internal.schema.convert.AvroInternalSchemaConverter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

public class HudiUuidMappingTest {
    @Test
    public void testUuidSurvivesCatalogSchemaRoundTrip() {
        Schema uuid = LogicalTypes.uuid().addToSchema(Schema.create(Schema.Type.STRING));
        Schema nullableUuid = Schema.createUnion(Schema.create(Schema.Type.NULL), uuid);
        Schema record = Schema.createRecord("uuid_record", null, null, false);
        record.setFields(Arrays.asList(new Schema.Field("id", nullableUuid),
                new Schema.Field("ids", Schema.createArray(nullableUuid)),
                new Schema.Field("by_name", Schema.createMap(nullableUuid))));
        Schema normalized = AvroInternalSchemaConverter.convert(
                AvroInternalSchemaConverter.convert(record), "uuid_record");
        Assertions.assertEquals(Schema.Type.FIXED, normalized.getField("id").schema().getTypes().get(1).getType());
        for (Schema schema : Arrays.asList(record, normalized)) {
            ConnectorType mapped = HudiTypeMapping.fromAvroSchema(schema);
            Assertions.assertEquals(ConnectorType.of("UUID"), mapped.getChildren().get(0));
            Assertions.assertEquals(ConnectorType.arrayOf(ConnectorType.of("UUID")), mapped.getChildren().get(1));
            Assertions.assertEquals(ConnectorType.mapOf(ConnectorType.of("STRING"), ConnectorType.of("UUID")),
                    mapped.getChildren().get(2));
        }
    }

    @Test
    public void testNormalizedUuidUsesBinaryHiveCarrier() {
        Schema uuid = LogicalTypes.uuid().addToSchema(Schema.create(Schema.Type.STRING));
        Schema record = Schema.createRecord("uuid_record", null, null, false);
        record.setFields(Arrays.asList(new Schema.Field("id", uuid),
                new Schema.Field("ids", Schema.createArray(uuid)),
                new Schema.Field("by_name", Schema.createMap(uuid))));
        Schema normalized = AvroInternalSchemaConverter.convert(
                AvroInternalSchemaConverter.convert(record), "uuid_record");
        Assertions.assertEquals("struct<id:binary,ids:array<binary>,by_name:map<string,binary>>",
                HudiTypeMapping.toHiveTypeString(normalized));
        Assertions.assertEquals("string", HudiTypeMapping.toHiveTypeString(uuid));
    }

    @Test
    public void testNamedUuidBytesCarrier() {
        // This compatibility mapping is in-memory only; Avro ignores this nonstandard type on parse.
        Schema bytes = new LogicalType("uuid").addToSchema(Schema.create(Schema.Type.BYTES));
        Assertions.assertEquals(ConnectorType.of("UUID"), HudiTypeMapping.fromAvroSchema(bytes));
        Assertions.assertEquals("binary", HudiTypeMapping.toHiveTypeString(bytes));
    }

    @Test
    public void testPersistedUuidLogicalTypesRespectAvroValidation() {
        for (Schema schema : Arrays.asList(Schema.create(Schema.Type.STRING),
                Schema.createFixed("uuid_fixed", null, null, 16))) {
            Schema stored = LogicalTypes.uuid().addToSchema(schema);
            Schema restored = new Schema.Parser().parse(stored.toString());
            Assertions.assertEquals(ConnectorType.of("UUID"), HudiTypeMapping.fromAvroSchema(restored));
        }
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> LogicalTypes.uuid().addToSchema(Schema.create(Schema.Type.BYTES)));
        Schema bytes = new LogicalType("uuid").addToSchema(Schema.create(Schema.Type.BYTES));
        Schema restored = new Schema.Parser().parse(bytes.toString());
        Assertions.assertNull(restored.getLogicalType());
        Assertions.assertEquals(ConnectorType.of("STRING"), HudiTypeMapping.fromAvroSchema(restored));
        Assertions.assertEquals("string", HudiTypeMapping.toHiveTypeString(restored));
    }

    @Test
    public void testNonUuidMappingsArePreserved() {
        for (Schema schema : Arrays.asList(Schema.create(Schema.Type.STRING), Schema.create(Schema.Type.BYTES),
                Schema.createFixed("ordinary_fixed", null, null, 16))) {
            Assertions.assertEquals(ConnectorType.of("STRING"), HudiTypeMapping.fromAvroSchema(schema));
            Assertions.assertEquals("string", HudiTypeMapping.toHiveTypeString(schema));
        }
        Schema decimal = LogicalTypes.decimal(10, 2).addToSchema(Schema.createFixed("amount", null, null, 8));
        Assertions.assertEquals("decimal(10,2)", HudiTypeMapping.toHiveTypeString(decimal));
        Assertions.assertEquals(ConnectorType.of("DECIMALV3", 10, 2), HudiTypeMapping.fromAvroSchema(decimal));
    }
}
