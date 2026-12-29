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

package org.apache.doris.nereids.trees.plans.logical;

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Type;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.processor.post.Validator;
import org.apache.doris.nereids.properties.DistributionSpecAny;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.rewrite.CTEInliner;
import org.apache.doris.nereids.rules.rewrite.NestedColumnPruning;
import org.apache.doris.nereids.trees.copier.DeepCopierContext;
import org.apache.doris.nereids.trees.copier.LogicalPlanDeepCopier;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.TryCast;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.ArrayAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.CollectList;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.MapAggV2;
import org.apache.doris.nereids.trees.expressions.functions.agg.MaxBy;
import org.apache.doris.nereids.trees.expressions.functions.agg.MinBy;
import org.apache.doris.nereids.trees.expressions.functions.generator.Explode;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayConcat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayEnumerate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFilter;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFlatten;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPopBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPopFront;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushFront;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayRepeat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayReverseSort;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayReverseSplit;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySlice;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySort;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySortBy;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySplit;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayWithConstant;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayZip;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cardinality;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DeduplicateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapContainsEntry;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapContainsKey;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapContainsValue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapFilter;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapFromArrays;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapFromEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapKeys;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapSize;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapValues;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Reverse;
import org.apache.doris.nereids.trees.expressions.functions.window.FirstValue;
import org.apache.doris.nereids.trees.expressions.functions.window.Lag;
import org.apache.doris.nereids.trees.expressions.functions.window.LastValue;
import org.apache.doris.nereids.trees.expressions.functions.window.Lead;
import org.apache.doris.nereids.trees.expressions.functions.window.NthValue;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TExternalSearchRequest;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class LogicalFileScanTest {

    private static Plan collectAndPrune(Plan plan, JobContext job) {
        Mockito.when(job.getCascadesContext().getRewritePlan()).thenReturn(plan);
        new NestedColumnPruning.ConnectorReadPaths().execute(job);
        return new NestedColumnPruning().rewriteRoot(plan, job);
    }

    @Test
    public void testConnectorLogicalPathsSurvivePhysicalProjectionSettings() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        StructType type = new StructType(List.of(new StructField("keep", IntegerType.INSTANCE, true, ""),
                new StructField("detail", IntegerType.INSTANCE, true, "")));
        SlotReference payload = new SlotReference("payload", type, true)
                .withColumn(new Column("payload", type.toCatalogDataType(), true));
        LogicalFileScan scan = new LogicalFileScan(new RelationId(1), table, List.of("db"), List.of(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty())
                .withCachedOutput(List.of(payload));
        LogicalProject<?> project = new LogicalProject<>(
                List.of(new Alias(new ElementAt(payload, new StringLiteral("keep")))), scan);
        ConnectContext context = new ConnectContext();
        StatementContext statement = new StatementContext(context, null);
        statement.setHasNestedColumns(true);
        JobContext job = Mockito.mock(JobContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(job.getCascadesContext().getStatementContext()).thenReturn(statement);
        for (boolean prune : List.of(false, true)) {
            context.getSessionVariable().enablePruneNestedColumns = prune;
            collectAndPrune(project, job);
            Assertions.assertEquals(ImmutableMap.of(List.of("payload", "keep"), true),
                    statement.getConnectorReadPaths(payload.getExprId()));
            statement.resetConnectorStatementScope();
            LogicalProject<?> nullTest = new LogicalProject<>(List.of(new Alias(new IsNull(payload))), scan);
            collectAndPrune(nullTest, job);
            Assertions.assertEquals(ImmutableMap.of(List.of("payload"), false),
                    statement.getConnectorReadPaths(payload.getExprId()));
            statement.resetConnectorStatementScope();
            Assertions.assertTrue(statement.getConnectorReadPaths(payload.getExprId()).isEmpty());
            LogicalProject<?> count = new LogicalProject<>(List.of(new Alias(new Count(payload))), scan);
            collectAndPrune(count, job);
            Assertions.assertEquals(ImmutableMap.of(List.of("payload"), false),
                    statement.getConnectorReadPaths(payload.getExprId()));
            statement.resetConnectorStatementScope();
            for (boolean distinct : List.of(false, true)) {
                for (Expression function : List.of(new ArrayAgg(distinct, payload),
                        new CollectList(distinct, payload))) {
                    Alias values = new Alias(function);
                    LogicalAggregate<?> aggregate = new LogicalAggregate<>(List.of(), List.of(values), scan);
                    collectAndPrune(new LogicalProject<>(
                            List.of(new Alias(new Cardinality(values.toSlot()))), aggregate), job);
                    List<String> path = !distinct && function instanceof ArrayAgg ? List.of() : List.of("payload");
                    Assertions.assertEquals(Map.of(path, distinct),
                            statement.getConnectorReadPaths(payload.getExprId()));
                    statement.resetConnectorStatementScope();
                    Expression firstItem = new ElementAt(values.toSlot(), new IntegerLiteral(1));
                    Alias field = new Alias(new ElementAt(firstItem, new StringLiteral("keep")));
                    collectAndPrune(new LogicalProject<>(List.of(field), aggregate), job);
                    Assertions.assertEquals(Map.of(distinct ? List.of("payload") : List.of("payload", "keep"), true),
                            statement.getConnectorReadPaths(payload.getExprId()));
                    statement.resetConnectorStatementScope();
                }
            }
            Expression keep = new ElementAt(payload, new StringLiteral("keep"));
            Expression detail = new ElementAt(payload, new StringLiteral("detail"));
            Alias mapping = new Alias(new MapAggV2(keep, payload));
            LogicalAggregate<?> mapped = new LogicalAggregate<>(List.of(), List.of(mapping), scan);
            for (Expression use : List.of(new MapSize(mapping.toSlot()),
                    new ElementAt(new ElementAt(mapping.toSlot(), new IntegerLiteral(7)), new StringLiteral("keep")))) {
                collectAndPrune(new LogicalProject<>(List.of(new Alias(use)), mapped), job);
                Assertions.assertEquals(use instanceof MapSize
                                ? Map.of(List.of("payload", "keep"), true, List.of(), false)
                                : Map.of(List.of("payload", "keep"), true),
                        statement.getConnectorReadPaths(payload.getExprId()), use.toSql());
                statement.resetConnectorStatementScope();
            }
            Alias distinctMap = new Alias(new MapAggV2(true, new IntegerLiteral(1), payload));
            collectAndPrune(new LogicalProject<>(List.of(new Alias(new MapSize(distinctMap.toSlot()))),
                    new LogicalAggregate<>(List.of(), List.of(distinctMap), scan)), job);
            Assertions.assertEquals(Map.of(List.of("payload"), true),
                    statement.getConnectorReadPaths(payload.getExprId()));
            statement.resetConnectorStatementScope();
            for (Expression key : List.of(keep, payload)) {
                LogicalRepeat<?> repeat = new LogicalRepeat<>(List.of(List.of(key), List.of()),
                        List.of(payload), LogicalRepeat.RepeatType.GROUPING_SETS, scan);
                Alias selected = new Alias(new Cardinality(new ArrayAgg(payload)));
                collectAndPrune(new LogicalAggregate<>(List.of(), List.of(selected), repeat), job);
                List<String> path = key == payload ? List.of("payload") : List.of("payload", "keep");
                Assertions.assertEquals(Map.of(path, true, List.of(), false),
                        statement.getConnectorReadPaths(payload.getExprId()), key.toSql());
                statement.resetConnectorStatementScope();
            }
            for (Expression function : List.of(new AnyValue(payload), new MinBy(payload, keep),
                    new MaxBy(payload, keep), new FirstValue(payload), new LastValue(payload, BooleanLiteral.TRUE),
                    new NthValue(payload, new IntegerLiteral(2)), new Lag(payload), new Lead(payload))) {
                boolean aggregate = function instanceof AnyValue
                        || function instanceof MinBy || function instanceof MaxBy;
                Alias result = new Alias(aggregate ? function : new WindowExpression(function, List.of(),
                        List.of(new OrderExpression(new OrderKey(new IntegerLiteral(1), true, true)))));
                Plan plan = aggregate ? new LogicalAggregate<>(List.of(), List.of(result), scan)
                        : new LogicalWindow<>(List.of(result), scan);
                Alias selected = new Alias(new ElementAt(result.toSlot(), new StringLiteral("keep")));
                collectAndPrune(new LogicalProject<>(List.of(selected), plan), job);
                Assertions.assertEquals(Map.of(List.of("payload", "keep"), true),
                        statement.getConnectorReadPaths(payload.getExprId()), function.toSql());
                statement.resetConnectorStatementScope();
            }
            for (Expression selector : List.of(new Lag(keep, new IntegerLiteral(1), detail),
                    new Lead(keep, new IntegerLiteral(1), detail))) {
                Alias value = new Alias(new WindowExpression(selector, List.of(),
                        List.of(new OrderExpression(new OrderKey(keep, true, true)))));
                LogicalWindow<?> window = new LogicalWindow<>(List.of(value), scan);
                Alias countRows = new Alias(new Cardinality(new ArrayRepeat(value.toSlot(), keep)));
                collectAndPrune(new LogicalProject<>(List.of(countRows), window), job);
                Assertions.assertEquals(Map.of(List.of("payload", "keep"), true, List.of(), false),
                        statement.getConnectorReadPaths(payload.getExprId()), selector.toSql());
                statement.resetConnectorStatementScope();
            }
            // Partition and order expressions are independent of the field selected from the output.
            for (boolean partition : List.of(false, true)) {
                Alias result = new Alias(new WindowExpression(new FirstValue(payload),
                        List.of(partition ? detail : keep),
                        List.of(new OrderExpression(new OrderKey(partition ? keep : detail, true, true)))));
                LogicalWindow<?> window = new LogicalWindow<>(List.of(result), scan);
                Alias selected = new Alias(new ElementAt(result.toSlot(), new StringLiteral("keep")));
                collectAndPrune(new LogicalProject<>(List.of(selected), window), job);
                Assertions.assertEquals(Map.of(List.of("payload", "keep"), true, List.of("payload", "detail"), true),
                        statement.getConnectorReadPaths(payload.getExprId()));
                statement.resetConnectorStatementScope();
            }
            SlotReference events = new SlotReference("events", ArrayType.of(type), true)
                    .withColumn(new Column("events", ArrayType.of(type).toCatalogDataType(), true));
            LogicalFileScan input = scan.withCachedOutput(List.of(events));
            Alias first = new Alias(new ElementAt(events, new IntegerLiteral(1)));
            LogicalProject<?> elements = new LogicalProject<>(List.of(first), input);
            for (LogicalProject<?> counted : List.of(
                    new LogicalProject<>(List.of(new Alias(new Count(first.toSlot()))), elements),
                    new LogicalProject<>(List.of(new Alias(new Count(first.child(0)))), input))) {
                collectAndPrune(counted, job);
                Assertions.assertEquals(ImmutableMap.of(List.of("events", "*"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                statement.resetConnectorStatementScope();
            }
            ArrayType maskType = ArrayType.of(BooleanType.INSTANCE);
            SlotReference mask = new SlotReference("mask", maskType, true)
                    .withColumn(new Column("mask", maskType.toCatalogDataType(), true));
            for (Alias expr : List.of(new Alias(new Cardinality(new ArraySlice(events, new IntegerLiteral(1)))),
                    new Alias(new Cardinality(new ArrayFilter(events, mask))),
                    new Alias(new Cardinality(new ArraySortBy(events, mask))),
                    new Alias(new Cardinality(new ArrayPopBack(events))),
                    new Alias(new Cardinality(new ArrayPopFront(events))),
                    new Alias(new Cardinality(new Reverse(events))),
                    new Alias(new Cardinality(new Coalesce(events, new Reverse(events)))),
                    new Alias(new Cardinality(new CaseWhen(List.of(
                            new WhenClause(new IsNull(mask), events)), new Reverse(events)))),
                    new Alias(new Cardinality(new ArrayConcat(events, events))),
                    new Alias(new Cardinality(new ArrayZip(events, events))),
                    new Alias(new Cardinality(new ArraySplit(events, mask))),
                    new Alias(new MapSize(new MapFromArrays(mask, events))),
                    new Alias(new ArrayEnumerate(events)),
                    new Alias(new Count(new Cardinality(events))))) {
                collectAndPrune(new LogicalProject<>(List.of(expr),
                        scan.withCachedOutput(List.of(events, mask))), job);
                Assertions.assertEquals(ImmutableMap.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                statement.resetConnectorStatementScope();
            }
            MapType mapType = MapType.of(IntegerType.INSTANCE, type);
            StructType parentType = new StructType(List.of(new StructField("m", mapType, false, "")));
            SlotReference parent = new SlotReference("p", parentType, true)
                    .withColumn(new Column("p", parentType.toCatalogDataType(), true));
            Alias countValues = new Alias(new Count(new MapValues(new ElementAt(parent, new StringLiteral("m")))));
            collectAndPrune(new LogicalProject<>(List.of(countValues),
                    scan.withCachedOutput(List.of(parent))), job);
            Assertions.assertEquals(ImmutableMap.of(List.of("p", "m"), false),
                    statement.getConnectorReadPaths(parent.getExprId()));
            statement.resetConnectorStatementScope();
            SlotReference map = new SlotReference("m", mapType, true)
                    .withColumn(new Column("m", mapType.toCatalogDataType(), true));
            collectAndPrune(new LogicalProject<>(
                    List.of(new Alias(new Count(new MapSize(map)))), scan.withCachedOutput(List.of(map))), job);
            Assertions.assertEquals(ImmutableMap.of(List.of("m"), false),
                    statement.getConnectorReadPaths(map.getExprId()));
            statement.resetConnectorStatementScope();
            for (Alias alias : List.of(new Alias(new MapValues(map)), new Alias(new MapKeys(map)),
                    new Alias(new MapEntries(map)))) {
                LogicalProject<?> arrays = new LogicalProject<>(List.of(alias), scan.withCachedOutput(List.of(map)));
                for (Alias consumer : List.of(new Alias(new Count(alias.toSlot())),
                        new Alias(new Cardinality(alias.toSlot())))) {
                    collectAndPrune(new LogicalProject<>(List.of(consumer), arrays), job);
                    Assertions.assertEquals(ImmutableMap.of(List.of("m"), false),
                            statement.getConnectorReadPaths(map.getExprId()));
                    statement.resetConnectorStatementScope();
                }
            }
            LogicalGenerate<?> generate = new LogicalGenerate<>(List.of(new Explode(events)), List.of(payload),
                    scan.withCachedOutput(List.of(events)));
            collectAndPrune(generate, job);
            Assertions.assertEquals(ImmutableMap.of(List.of("events"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
            statement.resetConnectorStatementScope();
        }
    }

    @Test
    public void connectorPathsFollowConstructedValuesAndOrdinalRenames() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        StructType type = new StructType(List.of(new StructField("keep", IntegerType.INSTANCE, true, ""),
                new StructField("detail", IntegerType.INSTANCE, true, "")));
        StructType renamed = new StructType(List.of(new StructField("detail", IntegerType.INSTANCE, true, ""),
                new StructField("other", IntegerType.INSTANCE, true, "")));
        SlotReference events = new SlotReference("events", ArrayType.of(type), true)
                .withColumn(new Column("events", ArrayType.of(type).toCatalogDataType(), true));
        ArrayType maskType = ArrayType.of(BooleanType.INSTANCE);
        SlotReference mask = new SlotReference("mask", maskType, true)
                .withColumn(new Column("mask", maskType.toCatalogDataType(), true));
        SlotReference other = new SlotReference("other", renamed, true)
                .withColumn(new Column("other", renamed.toCatalogDataType(), true));
        MapType mapType = MapType.of(IntegerType.INSTANCE, type);
        SlotReference map = new SlotReference("m", mapType, true)
                .withColumn(new Column("m", mapType.toCatalogDataType(), true));
        LogicalFileScan scan = new LogicalFileScan(new RelationId(1), table, List.of("db"), List.of(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty())
                .withCachedOutput(List.of(events, mask, map, other));
        ConnectContext context = new ConnectContext();
        StatementContext statement = new StatementContext(context, null);
        statement.setHasNestedColumns(true);
        JobContext job = Mockito.mock(JobContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(job.getCascadesContext().getStatementContext()).thenReturn(statement);
        IntegerLiteral one = new IntegerLiteral(1);
        ElementAt item = new ElementAt(events, one);
        StringLiteral keep = new StringLiteral("keep");
        StringLiteral detail = new StringLiteral("detail");
        for (boolean prune : List.of(false, true)) {
            context.getSessionVariable().enablePruneNestedColumns = prune;
            java.util.function.Consumer<Expression> collect = expression -> {
                statement.resetConnectorStatementScope();
                collectAndPrune(new LogicalProject<>(List.of(new Alias(expression)), scan), job);
            };
            for (Expression expr : List.of(new Cardinality(new ElementAt(new ArraySplit(events, mask), one)),
                    new Cardinality(new ElementAt(new ArrayReverseSplit(events, mask), one)),
                    new MapKeys(new MapFromArrays(mask, events)), new Cardinality(new ArrayFlatten(events)))) {
                collect.accept(expr);
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()), expr.toSql());
            }
            for (Expression expr : List.of(new ArrayPushBack(events, item), new ArrayPushFront(events, item),
                    new ArrayRepeat(item, one), new ArrayWithConstant(one, item), new Array(item))) {
                collect.accept(new Cardinality(expr));
                Map<List<String>, Boolean> paths = statement.getConnectorReadPaths(events.getExprId());
                Assertions.assertFalse(paths.isEmpty());
                Assertions.assertFalse(paths.containsValue(true), expr.toSql());
            }
            for (Expression expr : List.of(new MapFilter(map, mask), new DeduplicateMap(map),
                    new MapFromEntries(new MapEntries(map)))) {
                collect.accept(new MapSize(expr));
                Map<List<String>, Boolean> paths = statement.getConnectorReadPaths(map.getExprId());
                Assertions.assertEquals(expr instanceof MapFilter
                        ? Map.of(List.of("m"), false) : Map.of(List.of("m", "KEYS"), true), paths);
            }
            Expression zipped = new ElementAt(new ElementAt(new ArrayZip(events, mask), one),
                    new StringLiteral("col1"));
            Expression named = new ElementAt(new CreateNamedStruct(new StringLiteral("s"), item),
                    new StringLiteral("s"));
            for (Expression expr : List.of(zipped, named, new ElementAt(new Array(item), one),
                    new ElementAt(new CreateMap(one, item), one))) {
                collect.accept(new ElementAt(expr, keep));
                Assertions.assertEquals(Map.of(List.of("events", "*", "keep"), true),
                        statement.getConnectorReadPaths(events.getExprId()), expr.toSql());
            }
            for (Expression branch : List.of(new If(new IsNull(mask), other, item), new Coalesce(other, item),
                    new CaseWhen(List.of(new WhenClause(new IsNull(mask), other)), item))) {
                collect.accept(new ElementAt(branch, detail));
                Assertions.assertEquals(Map.of(List.of("events", "*", "keep"), true),
                        statement.getConnectorReadPaths(events.getExprId()));
                collect.accept(new ElementAt(branch, new StringLiteral("other")));
                Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), true),
                        statement.getConnectorReadPaths(events.getExprId()));
            }
            Expression unused = new ElementAt(item, detail);
            for (Expression expression : List.of(new Cardinality(new ArrayRepeat(unused, one)),
                    new Cardinality(new ArrayRepeat(new Alias(unused), one)),
                    new Cardinality(new ArrayRepeat(new Nullable(unused), one)),
                    new Cardinality(new ArrayRepeat(new If(new IsNull(mask), item, item), one)),
                    new Cardinality(new ArrayRepeat(new CaseWhen(
                            List.of(new WhenClause(new IsNull(mask), item)), item), one)),
                    new Cardinality(new ArrayRepeat(new Coalesce(other, item), one)),
                    new Cardinality(new ArrayRepeat(new ArrayRepeat(unused, one), one)),
                    new Cardinality(new ArrayWithConstant(one, new ArrayWithConstant(one, unused))),
                    new Cardinality(new ArrayRepeat(new CreateMap(one, unused), one)),
                    new MapSize(new CreateMap(one, unused)),
                    new ElementAt(new CreateNamedStruct(keep, one, detail, unused), keep))) {
                collect.accept(expression);
                Assertions.assertEquals(Map.of(List.of(), false), statement.getConnectorReadPaths(events.getExprId()));
            }
            for (Expression lookup : List.of(new ElementAt(new Array(one), unused),
                    new ElementAt(new CreateMap(one, one), unused))) {
                collect.accept(new Cardinality(new ArrayRepeat(lookup, one)));
                Assertions.assertEquals(Map.of(List.of(), false), statement.getConnectorReadPaths(events.getExprId()));
                collect.accept(new IsNull(lookup));
                Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), true),
                        statement.getConnectorReadPaths(events.getExprId()));
            }
            Expression index = new Cast(unused, SmallIntType.INSTANCE);
            collect.accept(new Cardinality(new ArrayRepeat(new ElementAt(new Array(one), index), one)));
            Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), true),
                    statement.getConnectorReadPaths(events.getExprId()));
            Expression assertion = new AssertTrue(new IsNull(unused), new StringLiteral("unexpected detail"));
            collect.accept(new Cardinality(new ArrayRepeat(assertion, one)));
            Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
            for (Expression conditional : List.of(new Coalesce(item, other), new Nvl(item, other))) {
                collect.accept(new Cardinality(new ArrayRepeat(conditional, one)));
                Assertions.assertEquals(Map.of(List.of("events", "*"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                Assertions.assertEquals(Map.of(List.of(), false), statement.getConnectorReadPaths(other.getExprId()));
            }
            // A discarded conditional still evaluates its predicates and expressions in its branches.
            for (Expression conditional : List.of(new If(assertion, item, item),
                    new CaseWhen(List.of(new WhenClause(assertion, item)), item),
                    new If(new IsNull(mask), assertion, assertion))) {
                collect.accept(new Cardinality(new ArrayRepeat(conditional, one)));
                Assertions.assertEquals(Boolean.FALSE, statement.getConnectorReadPaths(events.getExprId())
                        .get(List.of("events", "*", "detail")));
            }
            Expression key = new If(assertion, one, new IntegerLiteral(2));
            Expression value = new If(assertion, item, item);
            for (Expression predicate : List.of(new MapContainsKey(map, key), new MapContainsValue(map, value),
                    new MapContainsEntry(map, key, item))) {
                collect.accept(new IsNull(predicate));
                Assertions.assertEquals(Boolean.FALSE, statement.getConnectorReadPaths(events.getExprId())
                        .get(List.of("events", "*", "detail")));
            }
            StructType wider = new StructType(List.of(new StructField("keep", BigIntType.INSTANCE, true, ""),
                    new StructField("detail", IntegerType.INSTANCE, true, "")));
            for (Expression copy : List.of(new Cast(item, wider), new TryCast(item, wider),
                    new Cast(unused, BigIntType.INSTANCE), new Cast(events, ArrayType.of(wider)))) {
                collect.accept(new Cardinality(new ArrayRepeat(copy, one)));
                Assertions.assertEquals(Map.of(List.of(), false), statement.getConnectorReadPaths(events.getExprId()));
            }
            StructType narrow = new StructType(List.of(new StructField("keep", SmallIntType.INSTANCE, true, ""),
                    new StructField("detail", IntegerType.INSTANCE, true, "")));
            collect.accept(new ElementAt(new TryCast(item, wider), keep));
            Assertions.assertEquals(Map.of(List.of("events", "*", "keep"), true),
                    statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new ElementAt(new TryCast(item, narrow), detail));
            Assertions.assertEquals(Map.of(List.of("events", "*"), true),
                    statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new Cardinality(new ArrayRepeat(new TryCast(item, narrow), one)));
            Assertions.assertEquals(Map.of(List.of(), false), statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new IsNull(new TryCast(item, narrow)));
            Assertions.assertEquals(Map.of(List.of("events", "*"), true),
                    statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new Cardinality(new ArrayRepeat(new Cast(unused, SmallIntType.INSTANCE), one)));
            Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), true),
                    statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new Cardinality(new ArrayRepeat(new Cast(assertion, IntegerType.INSTANCE), one)));
            Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new Cardinality(new ArrayRepeat(new NonNullable(unused), one)));
            Assertions.assertEquals(Map.of(List.of("events", "*", "detail"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
            for (Expression copy : List.of(new Nullable(events), new NonNullable(events),
                    new Cast(events, ArrayType.of(StringType.INSTANCE)))) {
                collect.accept(new Cardinality(copy));
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()), copy.toSql());
            }
            collect.accept(new Cardinality(new Cast(events, ArrayType.of(wider))));
            Assertions.assertEquals(Map.of(List.of("events"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
            if (!prune) {
                Expression split = new ArraySplit(events, mask);
                ArrayItemReference left = new ArrayItemReference("x", split);
                ArrayItemReference right = new ArrayItemReference("y", split);
                List<String> names = List.of("x", "y");
                collect.accept(new Cardinality(new ArraySort(new Lambda(names, new IntegerLiteral(0),
                        List.of(left, right)))));
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                Expression comparison = new ElementAt(new ElementAt(left.toSlot(), one), keep);
                collect.accept(new Cardinality(new ArraySort(new Lambda(names, comparison, List.of(left, right)))));
                Assertions.assertEquals(Boolean.TRUE,
                        statement.getConnectorReadPaths(events.getExprId()).get(List.of("events", "*", "keep")));
                ArrayItemReference ref = new ArrayItemReference("x", events);
                collect.accept(new Cardinality(new ArrayMap(new Lambda(List.of("x"), ref.toSlot(), List.of(ref)))));
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                Expression repeated = new Cardinality(new ArrayRepeat(ref.toSlot(), one));
                collect.accept(new ArrayMap(new Lambda(List.of("x"), repeated, List.of(ref))));
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                Expression wrapped = new CreateNamedStruct(keep, ref.toSlot());
                collect.accept(new Cardinality(new ArrayMap(new Lambda(List.of("x"), wrapped, List.of(ref)))));
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                for (boolean checkNull : List.of(false, true)) {
                    ArrayEnumerate indices = Mockito.spy(new ArrayEnumerate(events));
                    Expression input = indices;
                    for (int i = 0; i < 8; i++) {
                        ArrayItemReference arg = new ArrayItemReference("x", input);
                        Expression sum = new Add(arg.toSlot(), arg.toSlot());
                        Expression body = checkNull ? new If(new IsNull(arg.toSlot()), one, sum) : sum;
                        input = new ArrayMap(new Lambda(List.of("x"), body, List.of(arg)));
                    }
                    Mockito.clearInvocations(indices);
                    collect.accept(input);
                    // Each level can request both validity and data. The same pair
                    // must reach the innermost input only once, regardless of depth.
                    Mockito.verify(indices, Mockito.atMost(2)).accept(Mockito.any(), Mockito.any());
                    Assertions.assertEquals(Map.of(List.of("events"), false),
                            statement.getConnectorReadPaths(events.getExprId()));
                }
                ElementAt leaf = Mockito.spy(new ElementAt(item, keep));
                Expression entry = leaf;
                for (int i = 0; i < 8; i++) {
                    Expression pair = new CreateNamedStruct(keep, one, detail, new Add(entry, one));
                    entry = new ElementAt(new MapFromEntries(new Array(pair)), one);
                }
                Mockito.clearInvocations(leaf);
                collect.accept(entry);
                Mockito.verify(leaf, Mockito.atMost(2)).accept(Mockito.any(), Mockito.any());
                Assertions.assertEquals(Map.of(List.of("events", "*", "keep"), true),
                        statement.getConnectorReadPaths(events.getExprId()));
                ArrayEnumerate source = Mockito.spy(new ArrayEnumerate(events));
                Expression mapped = source;
                for (int i = 0; i < 8; i++) {
                    ArrayItemReference y = new ArrayItemReference("y", new Array(one));
                    Expression wrapper = new ArrayMap(new Lambda(List.of("y"), mapped, List.of(y)));
                    ArrayItemReference x = new ArrayItemReference("x", new ElementAt(wrapper, one));
                    Expression body = new If(new IsNull(x.toSlot()), one, new Add(x.toSlot(), one));
                    mapped = new ArrayMap(new Lambda(List.of("x"), body, List.of(x)));
                }
                Mockito.clearInvocations(source);
                collect.accept(mapped);
                // Validity and data requests re-enter the same nested lambda body.
                Mockito.verify(source, Mockito.atMost(2)).accept(Mockito.any(), Mockito.any());
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                ArrayItemReference outer = new ArrayItemReference("e", events);
                ArrayItemReference y = new ArrayItemReference("y", new Array(one));
                Expression capture = new ArrayMap(new Lambda(List.of("y"), outer.toSlot(), List.of(y)));
                Expression capturedItem = new ElementAt(capture, one);
                Expression fields = new Add(new ElementAt(capturedItem, keep), new ElementAt(capturedItem, detail));
                collect.accept(new ArrayMap(new Lambda(List.of("e"), fields, List.of(outer))));
                Assertions.assertEquals(Map.of(List.of("events", "*", "keep"), true,
                                List.of("events", "*", "detail"), true),
                        statement.getConnectorReadPaths(events.getExprId()));
                ArrayItemReference inner = Mockito.spy(new ArrayItemReference("x", events));
                Expression nested = new ArrayMap(new Lambda(List.of("x"), one, List.of(inner)));
                for (int i = 0; i < 8; i++) {
                    nested = new ArrayMap(new Lambda(List.of("x"), one, List.of(new ArrayItemReference("x", nested))));
                }
                Mockito.clearInvocations(inner);
                collect.accept(new Cardinality(nested));
                // Type inference also inspects the input once. Re-visiting it for every
                // unused lambda parameter would grow exponentially with depth.
                Mockito.verify(inner, Mockito.atMost(2)).getArrayExpression();
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
            }
            Expression collapsed = new Cast(map, MapType.of(BooleanType.INSTANCE, type));
            for (Expression access : List.of(new MapSize(collapsed), new MapKeys(collapsed),
                    new Cardinality(new MapValues(collapsed)))) {
                collect.accept(access);
                Assertions.assertEquals(Map.of(List.of("m", "KEYS"), true),
                        statement.getConnectorReadPaths(map.getExprId()));
            }
            collect.accept(new ElementAt(new ElementAt(new MapValues(collapsed), one), keep));
            Assertions.assertEquals(Map.of(List.of("m", "*", "keep"), true),
                    statement.getConnectorReadPaths(map.getExprId()));
            for (Expression sort : List.of(new ArraySort(events), new ArrayReverseSort(events))) {
                collect.accept(new Cardinality(sort));
                Assertions.assertEquals(Map.of(List.of("events"), false),
                        statement.getConnectorReadPaths(events.getExprId()));
                collect.accept(new ElementAt(new ElementAt(sort, one), keep));
                Assertions.assertEquals(Map.of(List.of("events"), true),
                        statement.getConnectorReadPaths(events.getExprId()));
            }
            Expression widerKeys = new Cast(map, MapType.of(BigIntType.INSTANCE, type));
            collect.accept(new MapKeys(widerKeys));
            Assertions.assertEquals(Map.of(List.of("m", "KEYS"), true),
                    statement.getConnectorReadPaths(map.getExprId()));
            collect.accept(new MapSize(widerKeys));
            Assertions.assertEquals(Map.of(List.of("m"), false),
                    statement.getConnectorReadPaths(map.getExprId()));
            collect.accept(new MapKeys(new Cast(map, MapType.of(SmallIntType.INSTANCE, type))));
            Assertions.assertEquals(Map.of(List.of("m"), true),
                    statement.getConnectorReadPaths(map.getExprId()));
            Expression cast = new Cast(map, MapType.of(IntegerType.INSTANCE, renamed));
            collect.accept(new ElementAt(new ElementAt(cast, one), detail));
            Assertions.assertEquals(Map.of(List.of("m", "*", "keep"), true),
                    statement.getConnectorReadPaths(map.getExprId()));
            collect.accept(new Cardinality(new Cast(events, ArrayType.of(renamed))));
            Assertions.assertEquals(Map.of(List.of("events"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
            collect.accept(new IsNull(new Cast(item, renamed)));
            Assertions.assertEquals(Map.of(List.of("events", "*"), false),
                    statement.getConnectorReadPaths(events.getExprId()));
        }
    }

    @Test
    public void generatorPredicatesAndUnusedInputsHaveDifferentDependencies() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        Mockito.when(table.supportsNestedColumnPrune()).thenReturn(true);
        StructType type = new StructType(List.of(new StructField("ignored", IntegerType.INSTANCE, true, ""),
                new StructField("detail", IntegerType.INSTANCE, true, "")));
        SlotReference items = new SlotReference("items", ArrayType.of(type), true)
                .withColumn(new Column("items", ArrayType.of(type).toCatalogDataType(), true));
        SlotReference extras = new SlotReference("extras", ArrayType.of(type), true);
        SlotReference item = new SlotReference("item", type, true);
        LogicalFileScan scan = new LogicalFileScan(new RelationId(1), table, List.of("db"), List.of(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty())
                .withCachedOutput(List.of(items, extras));
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().enablePruneNestedColumns = false;
        StatementContext statement = new StatementContext(context, null);
        statement.setHasNestedColumns(true);
        JobContext job = Mockito.mock(JobContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(job.getCascadesContext().getStatementContext()).thenReturn(statement);
        LogicalGenerate<?> filtered = new LogicalGenerate<>(List.of(new Explode(items)), List.of(item), List.of(),
                List.of(new IsNull(new ElementAt(item, new StringLiteral("detail")))), scan);
        collectAndPrune(filtered, job);
        Assertions.assertEquals(ImmutableMap.of(List.of("items", "*", "detail"), false),
                statement.getConnectorReadPaths(items.getExprId()));
        statement.resetConnectorStatementScope();
        context.getSessionVariable().enablePruneNestedColumns = true;
        LogicalGenerate<?> pruned = (LogicalGenerate<?>) collectAndPrune(filtered, job);
        Assertions.assertNotSame(filtered, pruned);
        Assertions.assertEquals(1, pruned.getConjuncts().size());
        Assertions.assertTrue(pruned.getConjuncts().get(0) instanceof IsNull);
        Slot output = pruned.getGeneratorOutput().get(0);
        Slot predicate = pruned.getConjuncts().get(0).getInputSlots().iterator().next();
        Assertions.assertEquals(new StructType(List.of(type.getFields().get(1))), output.getDataType());
        Assertions.assertEquals(output.getExprId(), predicate.getExprId());
        Assertions.assertEquals(output.getDataType(), predicate.getDataType());
        context.getSessionVariable().enablePruneNestedColumns = false;
        statement.resetConnectorStatementScope();
        SlotReference pair = new SlotReference("pair", new StructType(List.of(
                new StructField("col1", type, true, ""), new StructField("col2", type, true, ""))), true);
        LogicalGenerate<?> multi = new LogicalGenerate<>(List.of(new Explode(items, extras)), List.of(pair), scan);
        for (Expression expression : List.of(new IsNull(pair), new Cardinality(new ArrayRepeat(pair,
                new IntegerLiteral(2))))) {
            collectAndPrune(new LogicalProject<>(List.of(new Alias(expression)), multi), job);
            for (SlotReference input : List.of(items, extras)) {
                Assertions.assertEquals(ImmutableMap.of(List.of(input.getName()), false),
                        statement.getConnectorReadPaths(input.getExprId()));
            }
            statement.resetConnectorStatementScope();
        }
        LogicalProject<?> selected = new LogicalProject<>(
                List.of(new Alias(new ElementAt(pair, new StringLiteral("col1")))), multi);
        collectAndPrune(selected, job);
        Assertions.assertEquals(ImmutableMap.of(List.of("extras"), false),
                statement.getConnectorReadPaths(extras.getExprId()));
        Assertions.assertEquals(Boolean.TRUE,
                statement.getConnectorReadPaths(items.getExprId()).get(List.of("items", "*")));
    }

    @Test
    public void unionAllForwardsLogicalPathsWithoutPruningItsChildren() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        StructType type = new StructType(List.of(new StructField("keep", IntegerType.INSTANCE, true, ""),
                new StructField("detail", IntegerType.INSTANCE, true, "")));
        SlotReference left = new SlotReference("payload", type);
        StructType renamed = new StructType(List.of(type.getFields().get(1), type.getFields().get(0)));
        SlotReference right = new SlotReference("other", renamed);
        SlotReference output = new SlotReference("payload", type, true);
        LogicalFileScan scan = new LogicalFileScan(new RelationId(1), table, List.of("db"), List.of(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().enablePruneNestedColumns = false;
        StatementContext statement = new StatementContext(context, null);
        statement.setHasNestedColumns(true);
        JobContext job = Mockito.mock(JobContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(job.getCascadesContext().getStatementContext()).thenReturn(statement);
        CTEId id = StatementScopeIdGenerator.newCTEId();
        LogicalRecursiveUnionAnchor<?> anchor = new LogicalRecursiveUnionAnchor<>(id,
                scan.withCachedOutput(List.of(left)));
        LogicalWorkTableReference work = new LogicalWorkTableReference(new RelationId(2), id,
                anchor.getOutput(), List.of("r"));
        SlotReference state = (SlotReference) work.getOutput().get(0);
        for (boolean filter : List.of(false, true)) {
            Plan step = filter ? new LogicalFilter<>(java.util.Set.of(
                    new IsNull(new ElementAt(state, new StringLiteral("detail")))), work) : work;
            Alias copy = new Alias(new Nullable(state));
            Plan producer = new LogicalRecursiveUnionProducer<>("r", new LogicalProject<>(List.of(copy), step));
            for (Qualifier qualifier : List.of(Qualifier.ALL, Qualifier.DISTINCT)) {
                Plan recursive = new LogicalRecursiveUnion<>("r", qualifier, List.of(output),
                        List.of(List.of(left), List.of((SlotReference) copy.toSlot())), List.of(anchor, producer));
                collectAndPrune(new LogicalProject<>(
                        List.of(new Alias(new ElementAt(output, new StringLiteral("keep")))), recursive), job);
                Map<List<String>, Boolean> paths = statement.getConnectorReadPaths(left.getExprId());
                if (qualifier == Qualifier.ALL) {
                    Assertions.assertEquals(Boolean.TRUE, paths.get(List.of("payload", "keep")));
                    Assertions.assertEquals(filter, paths.containsKey(List.of("payload", "detail")));
                    Assertions.assertFalse(paths.containsKey(List.of("payload")));
                } else {
                    Assertions.assertTrue(paths.isEmpty() || Boolean.TRUE.equals(paths.get(List.of("payload"))));
                }
                statement.resetConnectorStatementScope();
                if (qualifier == Qualifier.ALL && filter) {
                    collectAndPrune(new LogicalProject<>(List.of(new Alias(new IntegerLiteral(1))), recursive), job);
                    paths = statement.getConnectorReadPaths(left.getExprId());
                    Assertions.assertTrue(paths.containsKey(List.of("payload", "detail")));
                    Assertions.assertFalse(paths.containsKey(List.of("payload")));
                    statement.resetConnectorStatementScope();
                    collectAndPrune(recursive, job);
                    paths = statement.getConnectorReadPaths(left.getExprId());
                    Assertions.assertTrue(paths.isEmpty() || Boolean.TRUE.equals(paths.get(List.of("payload"))));
                }
                statement.resetConnectorStatementScope();
            }
        }
        Alias second = new Alias(new Nullable(left));
        LogicalRecursiveUnionAnchor<?> seed = new LogicalRecursiveUnionAnchor<>(id,
                new LogicalProject<>(List.of(left, second), scan.withCachedOutput(List.of(left))));
        LogicalWorkTableReference rows = new LogicalWorkTableReference(new RelationId(3), id,
                seed.getOutput(), List.of("r"));
        Alias p = new Alias(new Nullable(rows.getOutput().get(1)));
        Alias q = new Alias(new Nullable(rows.getOutput().get(0)));
        Plan swap = new LogicalRecursiveUnionProducer<>("r", new LogicalProject<>(List.of(p, q), rows));
        Plan swapped = new LogicalRecursiveUnion<>("r", Qualifier.ALL,
                List.of(output, new SlotReference("q", type)), List.of(List.of(left, (SlotReference) second.toSlot()),
                        List.of((SlotReference) p.toSlot(), (SlotReference) q.toSlot())), List.of(seed, swap));
        collectAndPrune(new LogicalProject<>(
                List.of(new Alias(new ElementAt(output, new StringLiteral("keep")))), swapped), job);
        Assertions.assertEquals(Boolean.TRUE, statement.getConnectorReadPaths(left.getExprId())
                .get(List.of("payload", "keep")));
        Assertions.assertFalse(statement.getConnectorReadPaths(left.getExprId()).containsKey(List.of("payload")));
        statement.resetConnectorStatementScope();
        Alias scalar = new Alias(new ElementAt(left, new StringLiteral("detail")));
        LogicalProject<?> branch = new LogicalProject<>(List.of(scalar), scan.withCachedOutput(List.of(left)));
        SlotReference result = new SlotReference("v", IntegerType.INSTANCE, true);
        LogicalUnion copies = new LogicalUnion(Qualifier.ALL, List.of(result),
                List.of(List.of((SlotReference) scalar.toSlot())), List.of(), false, List.of(branch));
        Alias size = new Alias(new Cardinality(new ArrayRepeat(result, new IntegerLiteral(2))));
        collectAndPrune(new LogicalProject<>(List.of(size), copies), job);
        Assertions.assertEquals(Map.of(List.of(), false), statement.getConnectorReadPaths(left.getExprId()));
        statement.resetConnectorStatementScope();
        collectAndPrune(new LogicalProject<>(List.of(size, result), copies), job);
        Assertions.assertEquals(Boolean.TRUE, statement.getConnectorReadPaths(left.getExprId())
                .get(List.of("payload", "detail")));
        statement.resetConnectorStatementScope();
        for (Qualifier qualifier : List.of(Qualifier.ALL, Qualifier.DISTINCT)) {
            LogicalUnion union = new LogicalUnion(qualifier, List.of(output), List.of(List.of(left), List.of(right)),
                    List.of(), false,
                    List.of(scan.withCachedOutput(List.of(left)), scan.withCachedOutput(List.of(right))));
            LogicalProject<?> project = new LogicalProject<>(
                    List.of(new Alias(new ElementAt(output, new StringLiteral("keep")))), union);
            Assertions.assertSame(project, collectAndPrune(project, job));
            for (SlotReference input : List.of(left, right)) {
                String firstField = input == left ? "keep" : "detail";
                Assertions.assertEquals(qualifier == Qualifier.ALL
                                ? ImmutableMap.of(List.of(input.getName(), firstField), true) : ImmutableMap.of(),
                        statement.getConnectorReadPaths(input.getExprId()));
            }
            statement.resetConnectorStatementScope();
            collectAndPrune(
                    new LogicalProject<>(List.of(new Alias(new IsNull(output))), union), job);
            for (SlotReference input : List.of(left, right)) {
                Assertions.assertEquals(qualifier == Qualifier.ALL
                                ? ImmutableMap.of(List.of(input.getName()), false) : ImmutableMap.of(),
                        statement.getConnectorReadPaths(input.getExprId()));
            }
            statement.resetConnectorStatementScope();
        }
    }

    @Test
    public void testComputeOutputIncludesInvisibleRowLineageColumnsForIcebergTable() {
        // Post-cutover a native iceberg table is a PluginDrivenExternalTable, so computeOutput() flows through
        // computePluginDrivenOutput() (row-lineage columns are surfaced by the connector via getFullSchema); the
        // legacy exact-class IcebergExternalTable arm is gone. Assert the invisible v3 row-lineage columns still
        // reach the plan output.
        Column rowIdColumn = new Column("_row_id", Type.BIGINT, true);
        rowIdColumn.setIsVisible(false);
        Column lastUpdatedSequenceNumberColumn =
                new Column("_last_updated_sequence_number", Type.BIGINT, true);
        lastUpdatedSequenceNumberColumn.setIsVisible(false);
        List<Column> schema = Arrays.asList(
                new Column("id", Type.INT, true),
                rowIdColumn,
                lastUpdatedSequenceNumberColumn);

        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        // The snapshot-taking overload: computePluginDrivenOutput resolves THIS reference's version and
        // asks for the schema AS OF it (empty here — this reference carries no selector).
        Mockito.when(table.getFullSchema(Mockito.any())).thenReturn(schema);
        Mockito.when(table.getName()).thenReturn("iceberg_tbl");

        LogicalFileScan scan = new LogicalFileScan(new RelationId(1), table,
                Collections.singletonList("db"), Collections.emptyList(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());

        List<String> outputNames = scan.computeOutput().stream().map(slot -> slot.getName())
                .collect(Collectors.toList());
        Assertions.assertEquals(Arrays.asList(
                "id",
                "_row_id",
                "_last_updated_sequence_number"), outputNames);
    }

    @Test
    public void computeOutputBindsThisReferencesOwnVersionNotLatest() {
        // The tag_branch self-join shape: ONE table referenced at TWO tags, no bare reference. Each
        // reference must bind the schema of the tag IT names. The version-BLIND lookup cannot tell the two
        // references apart, gives up, and hands BOTH of them the LATEST schema — a schema NO reference
        // asked for — which then makes the scan-time guard fire on a column the query never referenced.
        List<Column> tagT1Schema = Collections.singletonList(new Column("c1", Type.INT, true));
        List<Column> latestSchema = Arrays.asList(
                new Column("c1", Type.INT, true),
                new Column("c2", Type.INT, true));

        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        ExternalDatabase<?> database = Mockito.mock(ExternalDatabase.class);
        CatalogIf<?> catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(table.getName()).thenReturn("tag_branch_table");
        Mockito.when(table.getDatabase()).thenReturn((ExternalDatabase) database);
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn((CatalogIf) catalog);
        Mockito.when(catalog.getName()).thenReturn("ctl");
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);

        TableScanParams tagT1 = new TableScanParams("tag", ImmutableMap.of(), ImmutableList.of("t1"));
        TableScanParams tagT2 = new TableScanParams("tag", ImmutableMap.of(), ImmutableList.of("t2"));
        MvccSnapshot pinT1 = Mockito.mock(MvccSnapshot.class);
        MvccSnapshot pinT2 = Mockito.mock(MvccSnapshot.class);
        Mockito.when(table.loadSnapshot(Optional.empty(), Optional.of(tagT1))).thenReturn(pinT1);
        Mockito.when(table.loadSnapshot(Optional.empty(), Optional.of(tagT2))).thenReturn(pinT2);
        Mockito.when(table.getFullSchema(Optional.of(pinT1))).thenReturn(tagT1Schema);
        Mockito.when(table.supportsNestedColumnPrune(Optional.of(pinT1))).thenReturn(true);
        Mockito.when(table.supportsNestedColumnPrune(Optional.of(pinT2))).thenReturn(false);
        // What a version-blind resolution yields once two versions are pinned: no pin resolved -> latest.
        Mockito.when(table.getFullSchema(Optional.empty())).thenReturn(latestSchema);

        ConnectContext ctx = new ConnectContext();
        StatementContext stmtCtx = new StatementContext(ctx, null);
        ctx.setStatementContext(stmtCtx);
        ctx.setThreadLocalInfo();
        try {
            // Pin via loadSnapshots (not setSnapshot) so the version key is computed by the SAME function
            // the lookup uses — the test must not hand-roll a key and accidentally agree with itself.
            stmtCtx.loadSnapshots(table, Optional.empty(), Optional.of(tagT1));
            stmtCtx.loadSnapshots(table, Optional.empty(), Optional.of(tagT2));

            LogicalFileScan scan = new LogicalFileScan(new RelationId(3), table,
                    Collections.singletonList("db"), Collections.emptyList(),
                    Optional.empty(), Optional.empty(), Optional.of(tagT1), Optional.empty());

            List<String> outputNames = scan.computeOutput().stream().map(Slot::getName)
                    .collect(Collectors.toList());
            // MUTATION: reverting computePluginDrivenOutput to the version-blind getFullSchema() makes this
            // red with [c1, c2] — c2 being the phantom column that CI 996541's guard reported on.
            Assertions.assertEquals(Collections.singletonList("c1"), outputNames,
                    "a @tag(t1) reference must bind t1's schema even though the statement also pins t2");
            LogicalFileScan second = new LogicalFileScan(new RelationId(4), table,
                    Collections.singletonList("db"), Collections.emptyList(),
                    Optional.empty(), Optional.empty(), Optional.of(tagT2), Optional.empty());
            Assertions.assertTrue(scan.supportPruneNestedColumn());
            Assertions.assertFalse(second.supportPruneNestedColumn());
            Mockito.verify(table).supportsNestedColumnPrune(Optional.of(pinT2));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void supportPruneNestedColumnDelegatesToPluginCapability() {
        // WHY (H-10 L1): a flipped plugin-driven table (e.g. iceberg as PluginDrivenMvccExternalTable) is no
        // longer an IcebergExternalTable, so supportPruneNestedColumn must consult the connector capability via
        // PluginDrivenExternalTable.supportsNestedColumnPrune() instead of the dead exact-class arm. MUTATION:
        // reverting the plugin arm to a hard-coded `return false` -> the capable case below reds.
        PluginDrivenExternalTable capable = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(capable.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        Mockito.when(capable.supportsNestedColumnPrune()).thenReturn(true);
        LogicalFileScan capableScan = new LogicalFileScan(new RelationId(2), capable,
                Collections.singletonList("db"), Collections.emptyList(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        Assertions.assertTrue(capableScan.supportPruneNestedColumn(),
                "a plugin table whose connector declares the capability must support nested-column prune");

        PluginDrivenExternalTable incapable = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(incapable.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        Mockito.when(incapable.supportsNestedColumnPrune()).thenReturn(false);
        LogicalFileScan incapableScan = new LogicalFileScan(new RelationId(3), incapable,
                Collections.singletonList("db"), Collections.emptyList(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        Assertions.assertFalse(incapableScan.supportPruneNestedColumn(),
                "a plugin table whose connector does not declare the capability must not prune nested columns");
    }

    @Test
    public void vectorSearchAndPreloadIdentitySurviveScanCopies() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        Mockito.when(table.getName()).thenReturn("vector_table");
        SlotReference distance = new SlotReference("distance", FloatType.INSTANCE);
        ConnectorVectorSearch search = new ConnectorVectorSearch(new TExternalSearchRequest(),
                "distance", false, Optional.empty());
        LogicalFileScan original = new LogicalFileScan(new RelationId(11), table,
                Collections.singletonList("db"), Collections.emptyList(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(Collections.emptyList()));
        LogicalFileScan searched = original.withVectorSearch(distance, search);
        LogicalFileScan copied = searched.withTableAlias("copy").withRelationId(new RelationId(12))
                .withSelectedPartitions(SelectedPartitions.NOT_PRUNED).withOperativeSlots(searched.getOperativeSlots())
                .withCachedOutput(searched.getOutput()).withGroupExpression(Optional.empty());
        Assertions.assertEquals(Optional.of(search), copied.getVectorSearch());
        Assertions.assertEquals(original.getPreloadRelationId(), copied.getPreloadRelationId());
        Assertions.assertTrue(copied.getOutput().contains(distance));
        Assertions.assertFalse(original.getVectorSearch().isPresent());
        PhysicalFileScan physical = new PhysicalFileScan(copied.getRelationId(), table, copied.getQualifier(),
                DistributionSpecAny.INSTANCE, Optional.empty(), copied.getLogicalProperties(), PhysicalProperties.ANY,
                null, copied.getSelectedPartitions(), Optional.empty(), Optional.empty(),
                copied.getOperativeSlots(), Optional.empty(), copied.getVectorSearch());
        Assertions.assertEquals(Optional.of(search), physical.withGroupExpression(Optional.empty())
                .withPhysicalPropertiesAndStats(PhysicalProperties.ANY, null).getVectorSearch());
    }

    @Test
    public void replacingVectorScoreUpdatesCachedOutputAndOperativeSlots() {
        LogicalFileScan scan = vectorScan();
        Slot oldScore = scan.getVirtualColumns().get(0).toSlot();
        SlotReference newScore = new SlotReference("distance", FloatType.INSTANCE);
        LogicalFileScan replaced = (LogicalFileScan) scan.withVirtualColumns(ImmutableList.of(newScore));

        Assertions.assertEquals(ImmutableList.of(scan.getOutput().get(0), newScore), replaced.getOutput());
        Assertions.assertEquals(replaced.getOutput(), replaced.computeOutput());
        Assertions.assertEquals(replaced.getOutput(), replaced.getOperativeSlots());
        Assertions.assertEquals(scan.getVectorSearch(), replaced.getVectorSearch());
        Assertions.assertEquals(scan.getPreloadRelationId(), replaced.getPreloadRelationId());
        Assertions.assertTrue(scan.getOutput().contains(oldScore));
    }

    @Test
    public void vectorScoreSurvivesDeepCopy() {
        LogicalFileScan scan = vectorScan();
        Slot score = scan.getVirtualColumns().get(0).toSlot();
        DeepCopierContext context = new DeepCopierContext();
        LogicalPlan copied = LogicalPlanDeepCopier.INSTANCE.deepCopy(vectorTopN(scan), context);
        LogicalFileScan copiedScan = (LogicalFileScan) copied.collectToList(p -> p instanceof LogicalFileScan).get(0);
        Slot copiedScore = copiedScan.getVirtualColumns().get(0).toSlot();

        Assertions.assertNotEquals(score.getExprId(), copiedScore.getExprId());
        Assertions.assertEquals(context.exprIdReplaceMap.get(score.getExprId()), copiedScore.getExprId());
        Assertions.assertEquals(scan.getOutput().size(), copiedScan.getOutput().size());
        Assertions.assertTrue(copiedScan.getOutput().contains(copiedScore));
        Assertions.assertFalse(copiedScan.getOutput().contains(score));
        Assertions.assertTrue(copiedScan.getOperativeSlots().contains(copiedScore));
        Assertions.assertFalse(copiedScan.getOperativeSlots().contains(score));
        Assertions.assertEquals(scan.getVectorSearch(), copiedScan.getVectorSearch());
        Assertions.assertEquals(scan.getPreloadRelationId(), copiedScan.getPreloadRelationId());
        Assertions.assertDoesNotThrow(() -> new Validator().visit(copied, null));
    }

    @Test
    public void lateSingleConsumerCteInliningPreservesVectorScore() {
        ConnectContext connectContext = new ConnectContext();
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 1;
        StatementContext statementContext = new StatementContext(connectContext, null);
        LogicalFileScan scan = vectorScan();
        LogicalPlan body = vectorTopN(scan);
        CTEId cteId = StatementScopeIdGenerator.newCTEId();
        LogicalCTEProducer<LogicalPlan> producer = new LogicalCTEProducer<>(cteId, body);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(StatementScopeIdGenerator.newRelationId(),
                cteId, "c", body);
        LogicalCTEAnchor<?, ?> anchor = new LogicalCTEAnchor<>(cteId, producer, consumer);

        CTEInliner.InlineResult result = new CTEInliner(statementContext).inlineByCurrentConsumerCount(anchor);

        Assertions.assertTrue(result.isChanged());
        Assertions.assertFalse(result.getPlan().anyMatch(p -> p instanceof LogicalCTEAnchor
                || p instanceof LogicalCTEConsumer));
        Assertions.assertEquals(consumer.getOutput(), result.getPlan().getOutput());
        Assertions.assertDoesNotThrow(() -> new Validator().visit(result.getPlan(), null));
        LogicalFileScan inlinedScan = (LogicalFileScan) result.getPlan()
                .collectToList(p -> p instanceof LogicalFileScan).get(0);
        Assertions.assertEquals(scan.getVectorSearch(), inlinedScan.getVectorSearch());
        Assertions.assertEquals(scan.getPreloadRelationId(), inlinedScan.getPreloadRelationId());
    }

    private LogicalFileScan vectorScan() {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.initSelectedPartitions(Mockito.any())).thenReturn(SelectedPartitions.NOT_PRUNED);
        Mockito.when(table.getName()).thenReturn("vector_table");
        Slot id = new SlotReference("id", IntegerType.INSTANCE);
        LogicalFileScan scan = new LogicalFileScan(StatementScopeIdGenerator.newRelationId(), table,
                Collections.singletonList("db"), ImmutableList.of(id), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.of(ImmutableList.of(id)));
        ConnectorVectorSearch search = new ConnectorVectorSearch(new TExternalSearchRequest(),
                "distance", false, Optional.empty());
        return scan.withVectorSearch(new SlotReference("distance", FloatType.INSTANCE), search);
    }

    private LogicalPlan vectorTopN(LogicalFileScan scan) {
        Slot score = scan.getVirtualColumns().get(0).toSlot();
        LogicalTopN<LogicalFileScan> topN = new LogicalTopN<>(ImmutableList.of(new OrderKey(score, true, false)),
                5, 0, scan);
        return new LogicalProject<>(ImmutableList.of(scan.getOutput().get(0)), topN);
    }
}
