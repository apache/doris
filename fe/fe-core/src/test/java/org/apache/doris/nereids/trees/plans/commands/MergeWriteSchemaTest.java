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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeClauses;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeMatchedClause;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeNotMatchedClause;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

class MergeWriteSchemaTest {
    private final List<Column> target = ImmutableList.of(new Column("id", ScalarType.INT));
    private final List<Slot> slots = ImmutableList.of(new SlotReference("note", StringType.INSTANCE),
            new SlotReference("ID", BigIntType.INSTANCE), new SlotReference("unused", IntegerType.INSTANCE));

    @Test
    void explicitAssignmentsPreserveSourceOrderAndExcludeTargetOnlyActions() {
        MergeMatchedClause update = new MergeMatchedClause(Optional.empty(), ImmutableList.of(
                new EqualTo(new UnboundSlot("t", "id"), new IntegerLiteral(1))), false);
        MergeMatchedClause bySource = new MergeMatchedClause(Optional.empty(), ImmutableList.of(
                new EqualTo(new UnboundSlot("unused"), new IntegerLiteral(3))), false);
        MergeNotMatchedClause insert = new MergeNotMatchedClause(Optional.empty(), ImmutableList.of("NOTE"),
                ImmutableList.of(new UnboundSlot("s", "note")));
        MergeClauses actions = new MergeClauses(ImmutableList.of(update), ImmutableList.of(insert),
                ImmutableList.of(bySource), true);
        List<ConnectorColumn> eligible = MergeWriteSchema.eligibleColumns(
                actions, target, MergeWriteSchema.sourceColumns(slots));
        Assertions.assertEquals(ImmutableList.of("note", "ID"), eligible.stream().map(ConnectorColumn::getName)
                .collect(Collectors.toList()));
        Assertions.assertEquals("BIGINT", eligible.get(1).getType().getTypeName());
    }

    @Test
    void plainStarsCannotEvolveAndExplicitStarsConsiderAllSourceColumns() {
        List<ConnectorColumn> input = MergeWriteSchema.sourceColumns(slots);
        for (boolean enabled : new boolean[] {false, true}) {
            MergeClauses actions = new MergeClauses(ImmutableList.of(MergeMatchedClause.updateAll(Optional.empty())),
                    ImmutableList.of(MergeNotMatchedClause.insertAll(Optional.empty())), ImmutableList.of(), enabled);
            Assertions.assertTrue(actions.requiresSourceSchema());
            Assertions.assertEquals(enabled ? input : ImmutableList.of(),
                    MergeWriteSchema.eligibleColumns(actions, target, input));
        }
        Assertions.assertThrows(AnalysisException.class, () -> MergeWriteSchema.sourceColumns(
                ImmutableList.of(slots.get(1), new SlotReference("id", IntegerType.INSTANCE))));
        Assertions.assertEquals("NULL_TYPE", MergeWriteSchema.sourceColumns(
                ImmutableList.of(new SlotReference("n", NullType.INSTANCE))).get(0).getType().getTypeName());
    }

    @Test
    void onlyActualChangesNeedAnAlterAndAMetadataCommit() {
        Assertions.assertFalse(MergeWriteSchema.changesTable(target,
                ImmutableList.of(new Column("id", ScalarType.INT))));
        Assertions.assertTrue(MergeWriteSchema.changesTable(target,
                ImmutableList.of(new Column("id", ScalarType.BIGINT))));
        Assertions.assertTrue(MergeWriteSchema.changesTable(target,
                ImmutableList.of(target.get(0), new Column("v", ScalarType.INT))));
    }

    @Test
    void checkedAssignmentCastsStayInsideTheBranch() {
        List<NamedExpression> output = ExternalRowLevelMergePlanBuilder.generateFinalProjections(
                ImmutableList.of("operation", "locator", "id"),
                ImmutableList.of(TinyIntType.INSTANCE, StringType.INSTANCE, IntegerType.INSTANCE),
                ImmutableList.of(ImmutableList.of(new TinyIntLiteral((byte) 3), new UnboundSlot("locator"),
                        new UnboundSlot("s", "id"))), new RowLevelAssignments(true, false));
        Assertions.assertTrue(output.get(2).child(0).child(1) instanceof Cast);
        Assertions.assertTrue(((Cast) output.get(2).child(0).child(1)).isStrict());
    }
}
