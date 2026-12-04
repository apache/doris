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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;

import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

class PaimonRustReadTypeTest {
    @Test
    void preservesIdsNullabilityDescriptionsAndContainerShapes() {
        DataType nested = DataTypes.ROW(DataTypes.FIELD(11, "first", DataTypes.INT()),
                new DataField(12, "last", DataTypes.STRING().notNull(), "kept description"));
        RowType schema = DataTypes.ROW(DataTypes.FIELD(1, "record", nested.notNull()),
                DataTypes.FIELD(2, "array", DataTypes.ARRAY(nested)),
                DataTypes.FIELD(3, "map", DataTypes.MAP(DataTypes.STRING(), nested)),
                DataTypes.FIELD(4, "part", DataTypes.INT()));
        // IDs are unique within a Paimon schema; use distinct nested IDs in each container.
        schema = DataTypes.ROW(schema.getFields().get(0),
                DataTypes.FIELD(2, "array", DataTypes.ARRAY(DataTypes.ROW(
                        DataTypes.FIELD(21, "a", DataTypes.INT()), DataTypes.FIELD(22, "b", DataTypes.BIGINT())))),
                DataTypes.FIELD(3, "map", DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(
                        DataTypes.FIELD(31, "a", DataTypes.INT()), DataTypes.FIELD(32, "b", DataTypes.BIGINT())))),
                schema.getFields().get(3));
        List<ConnectorColumnHandle> columns = Arrays.asList(
                projected("map", 2, 3, 32), projected("record", 0, 1, 12),
                projected("array", 1, 2, 22), new PaimonColumnHandle("part", 3));
        Assertions.assertTrue(PaimonRustReadType.canProject(schema, columns));
        List<DataField> expected = Arrays.asList(
                DataTypes.FIELD(3, "map", DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(
                        DataTypes.FIELD(32, "b", DataTypes.BIGINT())))),
                DataTypes.FIELD(1, "record", DataTypes.ROW(
                        new DataField(12, "last", DataTypes.STRING().notNull(), "kept description")).notNull()),
                DataTypes.FIELD(2, "array", DataTypes.ARRAY(DataTypes.ROW(
                        DataTypes.FIELD(22, "b", DataTypes.BIGINT())))));
        Assertions.assertEquals(JsonSerdeUtil.toJson(expected),
                PaimonRustReadType.toJson(schema, columns, Collections.singletonList("part")));
    }

    @Test
    void unknownOrNameOnlyProjectionsStayOnJniAndWholeSubtreesRemainWhole() {
        RowType schema = DataTypes.ROW(DataTypes.FIELD(10, "s", DataTypes.ROW(
                DataTypes.FIELD(11, "a", DataTypes.INT()), DataTypes.FIELD(12, "b", DataTypes.STRING()))));
        Assertions.assertFalse(PaimonRustReadType.canProject(schema,
                Collections.singletonList(projected("s", 0))));
        Assertions.assertFalse(PaimonRustReadType.canProject(schema,
                Collections.singletonList(projected("s", 0, 10, 99))));
        Assertions.assertEquals(JsonSerdeUtil.toJson(schema.getFields()), PaimonRustReadType.toJson(
                schema, Collections.singletonList(projected("s", 0, 10)), Collections.emptyList()));
        Assertions.assertTrue(JsonSerdeUtil.fromJson(PaimonRustReadType.toJson(schema, Collections.emptyList(),
                Collections.emptyList()), List.class).isEmpty());
    }

    @Test
    void handlesKeepAnImmutableProjectionSnapshot() {
        Set<Integer> ids = new HashSet<>(Arrays.asList(1, 2));
        PaimonColumnHandle handle = (PaimonColumnHandle) new PaimonColumnHandle("s", 0).withProjectedFieldIds(ids);
        ids.clear();
        Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 2)), handle.getProjectedFieldIds());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> handle.getProjectedFieldIds().clear());
    }

    private static PaimonColumnHandle projected(String name, int position, Integer... ids) {
        return (PaimonColumnHandle) new PaimonColumnHandle(name, position)
                .withProjectedFieldIds(new HashSet<>(Arrays.asList(ids)));
    }
}
