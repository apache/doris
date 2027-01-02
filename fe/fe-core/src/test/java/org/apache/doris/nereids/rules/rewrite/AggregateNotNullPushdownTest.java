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

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.implementation.AggregateStrategies;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalStorageLayerAggregate.PushDownAggOp;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

class AggregateNotNullPushdownTest implements MemoPatternMatchSupported {
    @Test
    void testWideningCastWithNotNullFilter() {
        for (boolean projected : new boolean[] {false, true}) {
            LogicalOlapScan scan = scan(KeysType.DUP_KEYS);
            Expression value = scan.getOutput().get(1);
            LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(
                    ImmutableSet.of(new Not(new IsNull(value))), scan);
            Expression argument = new Cast(value, BigIntType.INSTANCE);
            Plan child = filter;
            if (projected) {
                LogicalProject<?> project = new LogicalProject<>(
                        ImmutableList.of(new Alias(argument, "x")), filter);
                argument = project.getOutput().get(0);
                child = project;
            }
            LogicalAggregate<Plan> aggregate = aggregate(child, new Alias(new Min(argument), "m"));
            PlanChecker checker = checker(aggregate, projected
                    ? RuleType.STORAGE_LAYER_MINMAX_WITH_PROJECT_AND_NOT_NULL_FILTER
                    : RuleType.STORAGE_LAYER_MINMAX_WITH_NOT_NULL_FILTER);
            if (projected) {
                checker.matches(logicalAggregate(logicalProject(physicalStorageLayerAggregate()
                        .when(a -> a.getAggOp() == PushDownAggOp.MIN_MAX))));
            } else {
                checker.matches(logicalAggregate(physicalStorageLayerAggregate()
                        .when(a -> a.getAggOp() == PushDownAggOp.MIN_MAX)));
            }
        }
    }

    @Test
    void testNarrowingCastStillRequiresDataScan() {
        LogicalOlapScan scan = scan(KeysType.DUP_KEYS);
        Expression value = scan.getOutput().get(1);
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(
                ImmutableSet.of(new Not(new IsNull(value))), scan);
        checker(aggregate(filter, new Alias(new Min(new Cast(value, TinyIntType.INSTANCE)), "m")),
                RuleType.STORAGE_LAYER_MINMAX_WITH_NOT_NULL_FILTER)
                .nonMatch(physicalStorageLayerAggregate());
    }

    @Test
    void testUniqueMinMaxKeepsDeleteSignFilter() {
        for (boolean projected : new boolean[] {false, true}) {
            LogicalOlapScan scan = scan(KeysType.UNIQUE_KEYS);
            Expression value = scan.getOutput().get(1);
            Expression deleteSign = new EqualTo(scan.getOutput().get(2), new IntegerLiteral(0));
            LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(
                    ImmutableSet.of(deleteSign, new Not(new IsNull(value))), scan);
            Plan child = filter;
            if (projected) {
                LogicalProject<?> project = new LogicalProject<>(
                        ImmutableList.of(new Alias(value, "x")), filter);
                value = project.getOutput().get(0);
                child = project;
            }
            PlanChecker checker = checker(aggregate(child, new Alias(new Min(value), "m")), projected
                    ? RuleType.STORAGE_LAYER_AGGREGATE_MINMAX_ON_UNIQUE
                    : RuleType.STORAGE_LAYER_AGGREGATE_MINMAX_ON_UNIQUE_WITHOUT_PROJECT);
            if (projected) {
                checker.matches(logicalAggregate(logicalProject(logicalFilter(physicalStorageLayerAggregate())
                        .when(f -> f.getConjuncts().equals(ImmutableSet.of(deleteSign))))));
            } else {
                checker.matches(logicalAggregate(logicalFilter(physicalStorageLayerAggregate())
                        .when(f -> f.getConjuncts().equals(ImmutableSet.of(deleteSign)))));
            }
        }
    }

    @Test
    void testUniqueMinMaxRejectsFilterOnAnotherColumn() {
        LogicalOlapScan scan = scan(KeysType.UNIQUE_KEYS);
        LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(ImmutableSet.of(
                new EqualTo(scan.getOutput().get(2), new IntegerLiteral(0)),
                new Not(new IsNull(scan.getOutput().get(1)))), scan);
        checker(aggregate(filter, new Alias(new Min(scan.getOutput().get(0)), "m")),
                RuleType.STORAGE_LAYER_AGGREGATE_MINMAX_ON_UNIQUE_WITHOUT_PROJECT)
                .nonMatch(physicalStorageLayerAggregate());
    }

    @Test
    void testIndexCountAcceptsDirectNotNullFilter() {
        for (boolean projected : new boolean[] {false, true}) {
            LogicalOlapScan scan = scan(KeysType.DUP_KEYS);
            Expression value = scan.getOutput().get(1);
            LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(
                    ImmutableSet.of(new Not(new IsNull(value))), scan);
            Plan child = filter;
            if (projected) {
                LogicalProject<?> project = new LogicalProject<>(
                        ImmutableList.of(new Alias(value, "x")), filter);
                value = project.getOutput().get(0);
                child = project;
            }
            PlanChecker checker = checker(aggregate(child, new Alias(new Count(value), "c")), projected
                    ? RuleType.COUNT_ON_INDEX : RuleType.COUNT_ON_INDEX_WITHOUT_PROJECT);
            if (projected) {
                checker.matches(logicalAggregate(logicalProject(logicalFilter(physicalStorageLayerAggregate()
                        .when(a -> a.getAggOp() == PushDownAggOp.COUNT_ON_MATCH)))));
            } else {
                checker.matches(logicalAggregate(logicalFilter(physicalStorageLayerAggregate()
                        .when(a -> a.getAggOp() == PushDownAggOp.COUNT_ON_MATCH))));
            }
        }
    }

    @Test
    void testIndexCountStillRejectsNullAndNestedNotNull() {
        LogicalOlapScan scan = scan(KeysType.DUP_KEYS);
        Expression value = scan.getOutput().get(1);
        for (Expression predicate : ImmutableList.of(new IsNull(value),
                new Or(new Not(new IsNull(value)), new IsNull(value)))) {
            LogicalFilter<LogicalOlapScan> filter = new LogicalFilter<>(ImmutableSet.of(predicate), scan);
            checker(aggregate(filter, new Alias(new Count(value), "c")), RuleType.COUNT_ON_INDEX_WITHOUT_PROJECT)
                    .nonMatch(physicalStorageLayerAggregate());
        }
    }

    private LogicalAggregate<Plan> aggregate(Plan child, NamedExpression output) {
        return new LogicalAggregate<>(Collections.emptyList(), ImmutableList.of(output),
                true, Optional.empty(), child);
    }

    private PlanChecker checker(LogicalAggregate<Plan> aggregate, RuleType type) {
        CascadesContext context = MemoTestUtils.createCascadesContext(aggregate);
        context.getConnectContext().getSessionVariable().setEnablePushDownCountOnIndex(true);
        context.getConnectContext().getSessionVariable().setEnablePushDownMinMaxOnUnique(true);
        Rule rule = new AggregateStrategies().buildRules().stream()
                .filter(candidate -> candidate.getRuleType() == type).findFirst().get();
        return PlanChecker.from(context).applyImplementation(rule);
    }

    private LogicalOlapScan scan(KeysType keysType) {
        Column key = new Column("id", Type.INT, true, AggregateType.NONE, false, "0", "");
        Column value = new Column("v", Type.INT, false,
                keysType == KeysType.UNIQUE_KEYS ? AggregateType.REPLACE : AggregateType.NONE, true, null, "");
        Column deleteSign = new Column(Column.DELETE_SIGN, Type.TINYINT, false,
                AggregateType.REPLACE, false, "0", "");
        deleteSign.setIsVisible(false);
        List<Column> columns = keysType == KeysType.UNIQUE_KEYS
                ? ImmutableList.of(key, value, deleteSign) : ImmutableList.of(key, value);
        OlapTable table = new OlapTable(100L, "not_null_agg", columns, keysType,
                new PartitionInfo(), new HashDistributionInfo(1, ImmutableList.of(key)));
        table.setIndexMeta(-1, "not_null_agg", table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, keysType);
        Index index = new Index(1L, "idx_v", ImmutableList.of("v"), IndexType.INVERTED, null, "");
        table.getIndexIdToMeta().values().forEach(meta -> meta.setIndexes(ImmutableList.of(index)));
        return new LogicalOlapScan(RelationId.createGenerator().getNextId(), table, ImmutableList.of("db"));
    }
}
