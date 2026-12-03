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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.UnsupportedType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

public class UnsupportedScanPruningTest {
    private List<DataType> unsupportedTypes() {
        return ImmutableList.of(UnsupportedType.INSTANCE,
                ArrayType.of(UnsupportedType.INSTANCE),
                MapType.of(IntegerType.INSTANCE, UnsupportedType.INSTANCE),
                MapType.of(UnsupportedType.INSTANCE, IntegerType.INSTANCE),
                new StructType(ImmutableList.of(new StructField("nested", UnsupportedType.INSTANCE, true, ""))),
                ArrayType.of(MapType.of(IntegerType.INSTANCE, UnsupportedType.INSTANCE)),
                new AggStateType("sum", ImmutableList.of(UnsupportedType.INSTANCE), ImmutableList.of(true)));
    }

    private LogicalFileScan scan(List<Slot> slots) {
        ExternalTable table = Mockito.mock(ExternalTable.class);
        Mockito.when(table.getName()).thenReturn("scan_types");
        return new LogicalFileScan(StatementScopeIdGenerator.newRelationId(), table,
                ImmutableList.of("catalog", "db"), ImmutableList.of(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.of(slots));
    }

    @Test
    public void minimumColumnSkipsUnsupportedNestedTypes() {
        SlotReference supported = new SlotReference("supported", ArrayType.of(IntegerType.INSTANCE));
        for (DataType type : unsupportedTypes()) {
            SlotReference unsupported = new SlotReference("unsupported", type);
            Assertions.assertSame(supported,
                    ExpressionUtils.selectMinimumColumn(ImmutableList.of(unsupported, supported)),
                    type.toSql());
            Assertions.assertSame(supported,
                    ExpressionUtils.selectMinimumColumn(ImmutableList.of(supported, unsupported)),
                    type.toSql());
        }
    }

    @Test
    public void minimumColumnSkipsExpressionsWithUnsupportedInput() {
        SlotReference unsupported = new SlotReference("unsupported", UnsupportedType.INSTANCE);
        Alias unused = new Alias(new IsNull(unsupported), "unused");
        SlotReference supported = new SlotReference("supported", ArrayType.of(IntegerType.INSTANCE));
        Assertions.assertSame(supported, ExpressionUtils.selectMinimumColumn(ImmutableList.of(unused, supported)));
    }

    @Test
    public void columnPruningIgnoresDiscardedUnsupportedKeys() {
        SlotReference unsupported = new SlotReference("unsupported", ArrayType.of(UnsupportedType.INSTANCE));
        SlotReference supported = new SlotReference("supported", ArrayType.of(IntegerType.INSTANCE));
        for (Alias unused : ImmutableList.of(new Alias(unsupported, "unused"),
                new Alias(new IsNull(unsupported), "unused"))) {
            LogicalFileScan relation = scan(ImmutableList.of(unsupported, supported));
            LogicalProject<LogicalFileScan> project = new LogicalProject<>(
                    ImmutableList.of(unsupported, supported, unused), relation);
            LogicalAggregate<?> count = new LogicalAggregate<>(ImmutableList.of(),
                    ImmutableList.of(new Alias(new Count())), project);
            Plan pruned = PlanChecker.from(MemoTestUtils.createConnectContext(), count)
                    .customRewrite(new ColumnPruning()).getPlan();
            Assertions.assertDoesNotThrow(() -> new CheckDataTypes().rewriteRoot(pruned, null));
        }
    }

    @Test
    public void minimumColumnKeepsAnOutputWhenEveryTypeIsUnsupported() {
        List<SlotReference> slots = unsupportedTypes().stream()
                .map(type -> new SlotReference("unsupported", type)).collect(Collectors.toList());
        Assertions.assertTrue(slots.contains(ExpressionUtils.selectMinimumColumn(slots)));
    }

    @Test
    public void minimumColumnPreservesNullTypes() {
        for (DataType type : ImmutableList.of(NullType.INSTANCE, ArrayType.of(NullType.INSTANCE),
                MapType.of(NullType.INSTANCE, NullType.INSTANCE))) {
            SlotReference slot = new SlotReference("literal", type);
            Assertions.assertSame(slot, ExpressionUtils.selectMinimumColumn(ImmutableList.of(slot)), type.toSql());
        }
    }

    @Test
    public void rejectsAllUnsupportedCatalogScansBeforeTranslation() {
        for (DataType type : unsupportedTypes()) {
            LogicalFileScan relation = scan(ImmutableList.of(new SlotReference("unsupported", type)));
            Plan plan = new LogicalProject<>(ImmutableList.of(), relation);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> new CheckDataTypes().rewriteRoot(plan, null), type.toSql());
            Assertions.assertTrue(error.getMessage().contains("No supported columns"), error.getMessage());
            Assertions.assertTrue(error.getMessage().contains("scan_types"), error.getMessage());
        }
    }

    @Test
    public void mixedCatalogScanRetainsItsFullSchemaAfterTypeChecking() {
        SlotReference unsupported = new SlotReference("unsupported", UnsupportedType.INSTANCE);
        SlotReference supported = new SlotReference("supported", IntegerType.INSTANCE);
        LogicalFileScan relation = scan(ImmutableList.of(unsupported, supported));
        Plan plan = new LogicalProject<>(ImmutableList.of(supported), relation);
        Assertions.assertSame(plan, new CheckDataTypes().rewriteRoot(plan, null));
        Assertions.assertEquals(ImmutableList.of(unsupported, supported), relation.getOutput());
    }

    @Test
    public void emptyCatalogOutputIsNotClassifiedAsUnsupported() {
        LogicalFileScan relation = scan(ImmutableList.of());
        Assertions.assertSame(relation, new CheckDataTypes().rewriteRoot(relation, null));
    }

    @Test
    public void columnPruningKeepsAReadableSubqueryOutputForCount() {
        for (DataType type : unsupportedTypes()) {
            SlotReference unsupported = new SlotReference("unsupported", type);
            SlotReference supported = new SlotReference("supported", ArrayType.of(IntegerType.INSTANCE));
            LogicalFileScan relation = scan(ImmutableList.of(unsupported, supported));
            LogicalProject<LogicalFileScan> project = new LogicalProject<>(ImmutableList.of(unsupported, supported), relation);
            LogicalAggregate<?> count = new LogicalAggregate<>(ImmutableList.of(),
                    ImmutableList.of(new Alias(new Count())), project);
            Plan pruned = PlanChecker.from(MemoTestUtils.createConnectContext(), count)
                    .customRewrite(new ColumnPruning()).getPlan();
            Assertions.assertDoesNotThrow(() -> new CheckDataTypes().rewriteRoot(pruned, null), type.toSql());
        }
    }
}
