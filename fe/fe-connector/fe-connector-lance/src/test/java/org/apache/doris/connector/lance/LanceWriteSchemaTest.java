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
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

class LanceWriteSchemaTest {
    @Test
    void uuidCreateSchemaKeepsItsExtensionIncludingNestedFields() {
        ConnectorType uuid = ConnectorType.of("UUID");
        for (ConnectorType type : Arrays.asList(uuid, ConnectorType.arrayOf(uuid),
                ConnectorType.mapOf(ConnectorType.of("STRING"), uuid), ConnectorType.structOf(Collections.singletonList("u"), Collections.singletonList(uuid)))) {
            Field field = LanceWriteSchema.field("value", type, true, null);
            Assertions.assertEquals(type, LanceTypeMapping.toConnectorType(field));
            Assertions.assertTrue(LanceWriteSchema.sameType(type, type));
        }
        Field field = LanceWriteSchema.field("u", uuid, true, null);
        Assertions.assertEquals(new ArrowType.FixedSizeBinary(16), field.getType());
        Assertions.assertEquals("arrow.uuid", field.getMetadata().get("ARROW:extension:name"));
        Assertions.assertThrows(DorisConnectorException.class, () -> LanceWriteSchema.nullExpression(uuid));
        Assertions.assertThrows(DorisConnectorException.class, () -> LanceWriteSchema.alterType(uuid));
    }

    @Test
    void ambiguousMutationNamesAreRejected() {
        ConnectorColumn upper = new ConnectorColumn("Value", ConnectorType.of("INT"), null, true, null);
        ConnectorColumn lower = new ConnectorColumn("value", ConnectorType.of("INT"), null, true, null);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> LanceDdl.requireColumn(Arrays.asList(upper, lower), "VALUE"));
        Assertions.assertSame(upper, LanceDdl.requireColumn(Collections.singletonList(upper), "VALUE"));
    }

    @Test
    void losslessDdlRejectsUnsupportedTypesAndNestedCommentChanges() {
        for (ConnectorType type : Arrays.asList(ConnectorType.of("CHAR", 4, 0),
                ConnectorType.of("VARCHAR", 4, 0), ConnectorType.of("VARBINARY", 4, 0),
                ConnectorType.of("LARGEINT"), ConnectorType.of("DATE"), ConnectorType.of("DECIMALV2"))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> LanceWriteSchema.field("value", type, true, null), type.toString());
        }
        ConnectorType before = ConnectorType.structOf(Collections.singletonList("child"),
                Collections.singletonList(ConnectorType.of("INT")), Collections.singletonList(true),
                Collections.singletonList("before"));
        ConnectorType after = ConnectorType.structOf(Collections.singletonList("child"),
                Collections.singletonList(ConnectorType.of("INT")), Collections.singletonList(true),
                Collections.singletonList("after"), Collections.singletonList(true));
        Assertions.assertFalse(LanceWriteSchema.sameType(before, after));
        Assertions.assertThrows(DorisConnectorException.class, () -> LanceWriteSchema.alterType(after));
    }

    @Test
    void physicalStorageDoesNotEraseLogicalJsonType() {
        Assertions.assertFalse(LanceWriteSchema.sameType(ConnectorType.of("JSONB"), ConnectorType.of("STRING")));
        Assertions.assertTrue(LanceWriteSchema.sameType(ConnectorType.of("DECIMALV3", 10, 2),
                ConnectorType.of("DECIMAL64", 10, 2)));
    }

    @Test
    void temporalPrecisionRoundTripsThroughTheConnectorType() {
        int[] precision = {0, 3, 6};
        TimeUnit[] units = {TimeUnit.SECOND, TimeUnit.MILLISECOND, TimeUnit.MICROSECOND};
        for (int i = 0; i < precision.length; i++) {
            for (String name : new String[] {"DATETIMEV2", "TIMESTAMPTZ", "TIMEV2"}) {
                ConnectorType type = ConnectorType.of(name, precision[i], 0);
                Field field = LanceWriteSchema.field("value", type, true, null);
                if (name.equals("TIMEV2")) {
                    Assertions.assertEquals(units[i], ((ArrowType.Time) field.getType()).getUnit());
                } else {
                    Assertions.assertEquals(units[i], ((ArrowType.Timestamp) field.getType()).getUnit());
                }
                Assertions.assertEquals(type, LanceTypeMapping.toConnectorType(field));
            }
            Assertions.assertEquals("CAST(NULL AS TIMESTAMP(" + precision[i] + "))",
                    LanceWriteSchema.nullExpression(ConnectorType.of("DATETIMEV2", precision[i], 0)));
        }
    }

    @Test
    void temporalPrecisionThatCannotRoundTripIsRejected() {
        for (int precision : new int[] {1, 2, 4, 5}) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> LanceWriteSchema.type(ConnectorType.of("DATETIMEV2", precision, 0)));
        }
    }
}
