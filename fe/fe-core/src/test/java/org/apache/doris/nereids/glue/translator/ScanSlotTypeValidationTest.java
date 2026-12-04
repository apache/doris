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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.DescriptorToThriftConverter;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.exceptions.AnalysisException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class ScanSlotTypeValidationTest {
    private SlotDescriptor slot(int id, Type type) {
        SlotDescriptor slot = new SlotDescriptor(new SlotId(id), new TupleId(0));
        slot.setColumn(new Column("column_" + id, type));
        return slot;
    }

    private List<Type> unsupportedTypes() {
        return Arrays.asList(Type.UNSUPPORTED,
                new ArrayType(Type.UNSUPPORTED),
                new MapType(Type.INT, Type.UNSUPPORTED),
                new MapType(Type.UNSUPPORTED, Type.STRING),
                new StructType(new StructField("nested", Type.UNSUPPORTED)),
                new ArrayType(new MapType(Type.STRING, new ArrayType(Type.UNSUPPORTED))),
                new AggStateType("sum", true, Collections.singletonList(Type.UNSUPPORTED),
                        Collections.singletonList(true)));
    }

    @Test
    public void testNoUnsupportedFallbackColumn() {
        for (Type type : unsupportedTypes()) {
            Assertions.assertNull(PhysicalPlanTranslator.getSmallestSlot(
                    Collections.singletonList(slot(1, type))), type.toSql());
        }
    }

    @Test
    public void testSupportedColumnSurvivesMixedSchema() {
        for (Type type : unsupportedTypes()) {
            SlotDescriptor supported = slot(2, Type.VARIANT);
            Assertions.assertSame(supported, PhysicalPlanTranslator.getSmallestSlot(
                    Arrays.asList(slot(1, type), supported)), type.toSql());
        }
    }

    @Test
    public void testSupportedFallbackOrderingIsUnchanged() {
        SlotDescriptor integer = slot(3, Type.INT);
        Assertions.assertSame(integer, PhysicalPlanTranslator.getSmallestSlot(
                Arrays.asList(slot(1, Type.STRING), slot(2, Type.BIGINT), integer)));
        Assertions.assertNull(PhysicalPlanTranslator.getSmallestSlot(Collections.emptyList()));
    }

    @Test
    public void testNullNestedTypesAreNotUnsupported() {
        for (Type type : Arrays.asList(Type.NULL, new ArrayType(Type.NULL),
                new MapType(Type.NULL, Type.NULL))) {
            SlotDescriptor supported = slot(1, type);
            Assertions.assertSame(supported, PhysicalPlanTranslator.getSmallestSlot(
                    Collections.singletonList(supported)));
        }
    }

    @Test
    public void testRejectUnsupportedSerializedSlot() {
        for (Type type : unsupportedTypes()) {
            DescriptorTable table = new DescriptorTable();
            TupleDescriptor tuple = table.createTupleDescriptor();
            table.addSlotDescriptor(tuple).setColumn(new Column("unsupported_column", type));
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> DescriptorToThriftConverter.toThrift(table), type.toSql());
            Assertions.assertTrue(exception.getMessage().contains("unsupported_column"));
            Assertions.assertTrue(exception.getMessage().contains("UNSUPPORTED"));
        }
    }

    @Test
    public void testPrunedUnsupportedSlotDoesNotBlockSerialization() {
        DescriptorTable table = new DescriptorTable();
        TupleDescriptor tuple = table.createTupleDescriptor();
        SlotDescriptor unused = table.addSlotDescriptor(tuple);
        unused.setColumn(new Column("unused_column", Type.UNSUPPORTED));
        SlotDescriptor supported = table.addSlotDescriptor(tuple);
        supported.setColumn(new Column("supported_column", Type.INT));
        tuple.getSlots().remove(unused);
        Assertions.assertEquals(1, DescriptorToThriftConverter.toThrift(table).getSlotDescriptorsSize());
    }
}
