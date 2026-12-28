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

package org.apache.doris.datasource.connector.converter;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.CTEContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.rules.rewrite.MergeProjectable;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cardinality;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapContainsKey;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapKeys;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapSize;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.functions.scalar.StGeogFromWKB;
import org.apache.doris.nereids.trees.expressions.functions.scalar.StGeometryFromWKBTyped;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.MapLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StructLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.ProjectMergeable;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

public class ConnectorSpatialWriteNormalizerTest {
    @Test
    public void testProjectedAndAliasedUnionAllNulls() {
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            LogicalPlan row = row(new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)));
            LogicalUnion union = union(Qualifier.ALL, row, row);
            LogicalPlan input = union;
            for (int depth = 0; depth < 4; depth++) {
                LogicalSubQueryAlias<LogicalPlan> alias = new LogicalSubQueryAlias<>("u" + depth, input);
                LogicalPlan project = new LogicalProject<>(
                        ImmutableList.of(new Alias(alias.getOutput().get(0), "renamed")), alias);
                for (LogicalPlan source : ImmutableList.of(alias, project)) {
                    LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                            ImmutableList.of(new Column("shape", new ArrayType(spatial))), source, new CTEContext());
                    Assertions.assertEquals(DataType.fromCatalogType(new ArrayType(spatial)),
                            normalized.getOutput().get(0).getDataType());
                    LogicalUnion result = normalized instanceof LogicalUnion ? (LogicalUnion) normalized
                            : (LogicalUnion) normalized.child(0);
                    Assertions.assertEquals(2, result.arity());
                }
                input = project;
            }
        }
    }

    @Test
    public void testUnionAllConstantRowsRetainTheirShapes() {
        Expression first = new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        Expression second = new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE),
                new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        LogicalUnion source = new LogicalUnion(Qualifier.ALL,
                ImmutableList.of(new SlotReference("shape", first.getDataType())), ImmutableList.of(),
                ImmutableList.of(ImmutableList.of(new Alias(first, "shape")),
                        ImmutableList.of(new Alias(second, "shape"))), false, ImmutableList.of());
        Type spatial = ScalarType.createGeometryType("EPSG:3857");
        LogicalUnion normalized = (LogicalUnion) ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", new ArrayType(spatial))), source, new CTEContext());
        Assertions.assertEquals(2, normalized.arity());
        Assertions.assertEquals(DataType.fromCatalogType(new ArrayType(spatial)),
                normalized.getOutput().get(0).getDataType());
        for (int i = 0; i < normalized.arity(); i++) {
            Expression value = ((LogicalProject<?>) normalized.child(i)).getProjects().get(0).child(0);
            Assertions.assertEquals(i + 1, value.arity());
        }
    }

    @Test
    public void testProjectedUnionAllSeparatesOrdinaryAndSpatialOutputs() {
        Expression array = new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        List<NamedExpression> values = ImmutableList.of(new Alias(array, "shape"),
                new Alias(new IntegerLiteral(1), "unused"));
        LogicalPlan row = new LogicalOneRowRelation(new RelationId(1), values);
        List<SlotReference> slots = ImmutableList.of((SlotReference) row.getOutput().get(0),
                (SlotReference) row.getOutput().get(1));
        LogicalUnion source = new LogicalUnion(Qualifier.ALL,
                ImmutableList.of(new SlotReference("shape", array.getDataType()),
                        new SlotReference("unused", IntegerType.INSTANCE)),
                ImmutableList.of(slots, slots), ImmutableList.of(), false, ImmutableList.of(row, row));
        LogicalPlan projected = new LogicalProject<>(ImmutableList.of(source.getOutput().get(1),
                source.getOutput().get(0), source.getOutput().get(0)), source);
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type geography = ScalarType.createGeographyType("OGC:CRS84", "spherical");
        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("ordinary", Type.INT), new Column("g", new ArrayType(geometry)),
                new Column("gg", new ArrayType(geography))),
                projected, new CTEContext());
        Assertions.assertEquals(IntegerType.INSTANCE, normalized.getOutput().get(0).getDataType());
        Assertions.assertEquals(DataType.fromCatalogType(new ArrayType(geometry)),
                normalized.getOutput().get(1).getDataType());
        Assertions.assertEquals(DataType.fromCatalogType(new ArrayType(geography)),
                normalized.getOutput().get(2).getDataType());
        Assertions.assertNotEquals(normalized.getOutput().get(1).getExprId(),
                normalized.getOutput().get(2).getExprId());
    }

    @Test
    public void testUnionAllRetainsNullArrayShapes() {
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            LogicalPlan left = row(new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)));
            LogicalPlan right = row(new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE),
                    new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)));
            LogicalUnion source = union(Qualifier.ALL, left, right);
            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("shape", new ArrayType(spatial))), source, new CTEContext());
            LogicalUnion result = (LogicalUnion) normalized;
            DataType expected = DataType.fromCatalogType(new ArrayType(spatial));
            Assertions.assertEquals(expected, result.getOutput().get(0).getDataType());
            Assertions.assertEquals(2, result.arity());
            for (int i = 0; i < result.arity(); i++) {
                Assertions.assertEquals(expected, result.getRegularChildOutput(i).get(0).getDataType());
                LogicalProject<?> branch = (LogicalProject<?>) result.child(i);
                Assertions.assertSame(source.child(i), branch.child());
                Expression array = branch.getProjects().get(0).child(0);
                Assertions.assertEquals(i + 1, array.arity());
                for (Expression element : array.children()) {
                    Assertions.assertTrue(element.isNullLiteral());
                    Assertions.assertEquals(DataType.fromCatalogType(spatial), element.getDataType());
                }
            }
        }
    }

    @Test
    public void testUnionAllReconcilesOrdinaryStructFieldsAfterRetagging() {
        Type target = new StructType(new StructField("k", Type.BIGINT),
                new StructField("g", ScalarType.createGeometryType("OGC:CRS84")));
        Expression struct = new CreateNamedStruct(new StringLiteral("k"), new IntegerLiteral(1),
                new StringLiteral("g"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        Expression wholeNull = new Cast(NullLiteral.INSTANCE, struct.getDataType());
        LogicalPlan input = row(new IntegerLiteral(0));
        LogicalPlan nullBranch = new LogicalProject<>(ImmutableList.of(new Alias(wholeNull, "shape")), input);
        LogicalPlan structBranch = new LogicalProject<>(ImmutableList.of(new Alias(struct, "shape")), input);
        for (LogicalUnion source : ImmutableList.of(
                union(Qualifier.ALL, nullBranch, structBranch),
                union(Qualifier.ALL, structBranch, nullBranch),
                new LogicalUnion(Qualifier.ALL, ImmutableList.of(new SlotReference("shape", struct.getDataType())),
                        ImmutableList.of(ImmutableList.of((SlotReference) nullBranch.getOutput().get(0))),
                        ImmutableList.of(ImmutableList.of(new Alias(struct, "shape"))),
                        false, ImmutableList.of(nullBranch)))) {
            LogicalUnion normalized = (LogicalUnion) ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("shape", target)), source, new CTEContext());
            DataType expected = DataType.fromCatalogType(target);
            Assertions.assertEquals(expected, normalized.getOutput().get(0).getDataType());
            Assertions.assertTrue(normalized.getOutput().get(0).nullable());
            Assertions.assertEquals(2, normalized.arity());
            for (int i = 0; i < normalized.arity(); i++) {
                SlotReference output = normalized.getRegularChildOutput(i).get(0);
                Assertions.assertEquals(expected, output.getDataType());
                Assertions.assertEquals(output, normalized.child(i).getOutput().get(0));
            }
        }
    }

    @Test
    public void testUnionAllDoesNotRetagActualNonspatialValues() {
        LogicalPlan nulls = row(new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)));
        LogicalPlan values = row(new Array(new IntegerLiteral(1)));
        Type target = new ArrayType(ScalarType.createGeometryType("OGC:CRS84"));
        Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", target)), union(Qualifier.ALL, nulls, values), new CTEContext()));
        Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", target)), union(Qualifier.DISTINCT, nulls, nulls),
                new CTEContext()));
        LogicalUnion all = union(Qualifier.ALL, nulls, nulls);
        LogicalPlan distinct = new LogicalProject<>(ImmutableList.copyOf(all.getOutput()), true, all);
        LogicalSubQueryAlias<LogicalPlan> alias = new LogicalSubQueryAlias<>("u", distinct);
        LogicalPlan projected = new LogicalProject<>(ImmutableList.copyOf(alias.getOutput()), alias);
        Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", target)), projected, new CTEContext()));
    }

    private LogicalUnion union(Qualifier qualifier, LogicalPlan left, LogicalPlan right) {
        return new LogicalUnion(qualifier,
                ImmutableList.of(new SlotReference("shape", left.getOutput().get(0).getDataType())),
                ImmutableList.of(ImmutableList.of((SlotReference) left.getOutput().get(0)),
                        ImmutableList.of((SlotReference) right.getOutput().get(0))),
                ImmutableList.of(), false, ImmutableList.of(left, right));
    }

    @Test
    public void testRepeatedNullOutputsPreserveOrdinarySinkCastAfterMerge() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type geography = ScalarType.createGeographyType("OGC:CRS84", "spherical");
        LogicalPlan seed = row(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        LogicalPlan source = new LogicalProject<>(ImmutableList.of(seed.getOutput().get(0),
                seed.getOutput().get(0), seed.getOutput().get(0)), seed);
        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("n", Type.BIGINT), new Column("geom", geometry),
                new Column("geog", geography)), source, new CTEContext());
        Assertions.assertSame(source.getOutput().get(0), normalized.getOutput().get(0));
        Assertions.assertNotEquals(normalized.getOutput().get(0).getExprId(),
                normalized.getOutput().get(1).getExprId());
        Assertions.assertNotEquals(normalized.getOutput().get(0).getExprId(),
                normalized.getOutput().get(2).getExprId());
        Assertions.assertNotEquals(normalized.getOutput().get(1).getExprId(),
                normalized.getOutput().get(2).getExprId());
        LogicalProject<?> sink = new LogicalProject<>(ImmutableList.of(new Alias(new Cast(
                normalized.getOutput().get(0), BigIntType.INSTANCE), "n"),
                normalized.getOutput().get(1), normalized.getOutput().get(2)), normalized);
        Plan merged = MergeProjectable.mergeProjectable(sink);
        Expression ordinary = ((ProjectMergeable) merged).getProjects().get(0).child(0);
        Assertions.assertInstanceOf(Cast.class, ordinary);
        Assertions.assertEquals(BigIntType.INSTANCE, ordinary.getDataType());
        Assertions.assertEquals(IntegerType.INSTANCE, ordinary.child(0).getDataType());
        Assertions.assertEquals(DataType.fromCatalogType(geometry), normalized.getOutput().get(1).getDataType());
        Assertions.assertEquals(DataType.fromCatalogType(geography), normalized.getOutput().get(2).getDataType());
    }

    @Test
    public void testSharedCteExpressionsAreNotExpanded() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        LogicalPlan source = row(new SlotReference("input", DataType.fromCatalogType(geometry)));
        CTEContext context = new CTEContext();
        for (int i = 1; i <= 30; i++) {
            LogicalSubQueryAlias<Plan> producer = new LogicalSubQueryAlias<>("source" + i,
                    new LogicalProject<>(ImmutableList.of(new Alias(new If(
                            new SlotReference("condition", BooleanType.INSTANCE),
                            source.getOutput().get(0), source.getOutput().get(0)), "shape")), source));
            CTEId id = new CTEId(i);
            context = new CTEContext(id, producer, context);
            context.setAnalyzedPlan(producer);
            source = new LogicalCTEConsumer(new RelationId(i + 1), id, "source" + i, producer);
        }
        LogicalPlan finalSource = source;
        CTEContext finalContext = context;
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> Assertions.assertSame(finalSource,
                ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(new Column("shape", geometry)),
                        finalSource, finalContext)));
    }

    private LogicalOneRowRelation row(Expression value) {
        return new LogicalOneRowRelation(new RelationId(1), ImmutableList.of(new Alias(value, "shape")));
    }

    private void assertNullProjection(Type target, LogicalPlan source, CTEContext context) {
        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", target)), source, context);
        if (source instanceof LogicalCTEAnchor) {
            Assertions.assertInstanceOf(LogicalCTEAnchor.class, normalized);
            source = (LogicalPlan) source.child(1);
            normalized = (LogicalPlan) normalized.child(1);
        }
        Assertions.assertInstanceOf(LogicalProject.class, normalized);
        Assertions.assertSame(source, normalized.child(0));
        Assertions.assertNotEquals(source.getOutput().get(0).getExprId(), normalized.getOutput().get(0).getExprId());
        Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
        Expression value = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
        Assertions.assertTrue(value.isNullLiteral());
    }

    @Test
    public void testSelectAndProjectedTypedNulls() {
        for (Type target : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            for (DataType sourceType : ImmutableList.of(IntegerType.INSTANCE,
                    DataType.fromCatalogType(ScalarType.createGeometryType("EPSG:3857")),
                    DataType.fromCatalogType(ScalarType.createGeographyType("OGC:CRS84", "vincenty")))) {
                LogicalPlan source = row(new Cast(NullLiteral.INSTANCE, sourceType));
                assertNullProjection(target, source, new CTEContext());
                LogicalPlan project = new LogicalProject<>(ImmutableList.of(
                        new Alias(source.getOutput().get(0), "renamed")), source);
                assertNullProjection(target, project, new CTEContext());
            }
        }
    }

    @Test
    public void testPreBindingPreservesValidNullCastChains() {
        DataType integers = org.apache.doris.nereids.types.ArrayType.of(IntegerType.INSTANCE);
        DataType bigints = org.apache.doris.nereids.types.ArrayType.of(BigIntType.INSTANCE);
        try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
            for (boolean strictCast : ImmutableList.of(false, true)) {
                context.connectContext.getSessionVariable().enableStrictCast = strictCast;
                for (Type target : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                        ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                    DataType targetType = DataType.fromCatalogType(target);
                    for (Expression value : ImmutableList.of(NullLiteral.INSTANCE,
                            new NullLiteral(IntegerType.INSTANCE), new NullLiteral(integers),
                            new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE),
                            new Cast(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE), BigIntType.INSTANCE),
                            new Cast(new Cast(NullLiteral.INSTANCE, integers), bigints),
                            new Cast(new Cast(NullLiteral.INSTANCE, targetType), targetType),
                            new Cast(NullLiteral.INSTANCE,
                                    DataType.fromCatalogType(ScalarType.createGeometryType("EPSG:3857"))),
                            new Cast(NullLiteral.INSTANCE, DataType.fromCatalogType(
                                    ScalarType.createGeographyType("OGC:CRS84", "vincenty"))))) {
                        Expression result = ConnectorSpatialWriteNormalizer.normalizeSpatialNullsBeforeBinding(
                                value, targetType);
                        Assertions.assertTrue(result.isNullLiteral());
                        Assertions.assertEquals(targetType, result.getDataType());
                    }
                    DataType mapType = DataType.fromCatalogType(new MapType(Type.STRING, target));
                    Expression ordinaryKey = new SlotReference("key", StringType.INSTANCE);
                    Expression spatialValue = new SlotReference("value", targetType);
                    Expression dynamicMap = new CreateMap(ordinaryKey, spatialValue);
                    Assertions.assertSame(dynamicMap,
                            ConnectorSpatialWriteNormalizer.normalizeSpatialNullsBeforeBinding(dynamicMap, mapType));
                    Cast ordinaryCast = new Cast(new StringLiteral("999"), TinyIntType.INSTANCE, true, true);
                    Expression nullMap = new CreateMap(ordinaryCast,
                            new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                    Expression result = ConnectorSpatialWriteNormalizer.normalizeSpatialNullsBeforeBinding(
                            nullMap, mapType);
                    Assertions.assertSame(ordinaryCast, result.child(0));
                    Assertions.assertTrue(((Cast) result.child(0)).isExplicitType());
                    Assertions.assertTrue(((Cast) result.child(0)).isStrict());
                    Assertions.assertTrue(result.child(1).isNullLiteral());
                    Assertions.assertEquals(targetType, result.child(1).getDataType());
                }
            }
        }
    }

    @Test
    public void testPreBindingRejectsInvalidNullCastChains() {
        List<DataType> sourceTypes = ImmutableList.of(
                org.apache.doris.nereids.types.ArrayType.of(IntegerType.INSTANCE),
                DataType.fromCatalogType(new MapType(Type.STRING, Type.INT)),
                DataType.fromCatalogType(new StructType(new StructField("n", Type.INT))),
                DataType.fromCatalogType(ScalarType.createGeometryType("OGC:CRS84")),
                DataType.fromCatalogType(ScalarType.createGeographyType("OGC:CRS84", "spherical")));
        try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
            for (boolean strictCast : ImmutableList.of(false, true)) {
                context.connectContext.getSessionVariable().enableStrictCast = strictCast;
                for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                        ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                    List<Type> targets = ImmutableList.of(spatial, new ArrayType(spatial),
                            new MapType(Type.STRING, spatial), new StructType(new StructField("shape", spatial)));
                    for (DataType sourceType : sourceTypes) {
                        Expression invalid = new Cast(new Cast(NullLiteral.INSTANCE, sourceType), IntegerType.INSTANCE);
                        List<Expression> values = ImmutableList.of(invalid, new Array(invalid),
                                new CreateMap(new StringLiteral("ordinary-key"), invalid),
                                new CreateNamedStruct(new StringLiteral("shape"), invalid));
                        for (int i = 0; i < values.size(); i++) {
                            Expression value = values.get(i);
                            DataType target = DataType.fromCatalogType(targets.get(i));
                            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                                    () -> ConnectorSpatialWriteNormalizer.normalizeSpatialNullsBeforeBinding(
                                            value, target));
                            Assertions.assertEquals("can not cast from origin type " + sourceType
                                    + " to target type=INT", error.getMessage());
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testBoundNullNormalizationRejectsInvalidCastChains() {
        try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
            for (boolean strictCast : ImmutableList.of(false, true)) {
                context.connectContext.getSessionVariable().enableStrictCast = strictCast;
                for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                        ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                    List<Type> targets = ImmutableList.of(spatial, new ArrayType(spatial),
                            new MapType(Type.STRING, spatial), new StructType(new StructField("shape", spatial)));
                    for (DataType sourceType : ImmutableList.of(
                            DataType.fromCatalogType(ScalarType.createGeometryType("OGC:CRS84")),
                            DataType.fromCatalogType(ScalarType.createGeographyType("OGC:CRS84", "spherical")))) {
                        Expression invalid = new Cast(new Cast(NullLiteral.INSTANCE, sourceType),
                                IntegerType.INSTANCE, true, strictCast);
                        List<Expression> values = ImmutableList.of(invalid, new Array(invalid),
                                new CreateMap(new StringLiteral("ordinary-key"), invalid),
                                new CreateNamedStruct(new StringLiteral("shape"), invalid));
                        for (int i = 0; i < values.size(); i++) {
                            Column target = new Column("shape", targets.get(i));
                            LogicalPlan source = row(values.get(i));
                            LogicalPlan projected = new LogicalProject<>(ImmutableList.of(
                                    new Alias(source.getOutput().get(0), "renamed")), source);
                            for (LogicalPlan plan : ImmutableList.of(source, projected)) {
                                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                                        () -> ConnectorSpatialWriteNormalizer.normalize(
                                                ImmutableList.of(target), plan, new CTEContext()));
                                Assertions.assertEquals("can not cast from origin type " + sourceType
                                        + " to target type=INT", error.getMessage());
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testTypedNullCteProvenanceBeforeAndAfterAnchoring() {
        Type target = ScalarType.createGeometryType("OGC:CRS84");
        LogicalSubQueryAlias<Plan> producer = new LogicalSubQueryAlias<>("source",
                row(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)));
        CTEId id = new CTEId(1);
        CTEContext context = new CTEContext(id, producer, new CTEContext());
        context.setAnalyzedPlan(producer);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(new RelationId(2), id, "source", producer);
        assertNullProjection(target, consumer, context);
        LogicalCTEAnchor<?, ?> anchor = new LogicalCTEAnchor<>(id,
                new LogicalCTEProducer<>(id, producer), consumer);
        assertNullProjection(target, anchor, new CTEContext());
    }

    @Test
    public void testNestedNullConstructorsRetainOrdinaryMapKey() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Expression typedNull = new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE);
        List<Type> targets = ImmutableList.of(new ArrayType(geometry), new MapType(Type.STRING, geometry),
                new StructType(new StructField("geom", geometry)));
        List<Expression> values = ImmutableList.of(new Array(typedNull),
                new CreateMap(new StringLiteral("ordinary-key"), typedNull),
                new CreateNamedStruct(new StringLiteral("geom"), typedNull));
        for (int i = 0; i < targets.size(); i++) {
            LogicalPlan source = row(values.get(i));
            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("shape", targets.get(i))), source, new CTEContext());
            Expression result = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
            int leaf = result instanceof Array ? 0 : 1;
            Assertions.assertTrue(result.child(leaf).isNullLiteral());
            Assertions.assertEquals(DataType.fromCatalogType(geometry), result.child(leaf).getDataType());
            if (result instanceof CreateMap) {
                Assertions.assertEquals(new StringLiteral("ordinary-key"), result.child(0));
            }
        }
    }

    @Test
    public void testCastNullArrayProvenanceAtBoundWriteSink() {
        DataType integers = org.apache.doris.nereids.types.ArrayType.of(IntegerType.INSTANCE);
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            Type target = new ArrayType(spatial);
            for (Expression array : ImmutableList.of(new Array(new NullLiteral(IntegerType.INSTANCE)),
                    new ArrayLiteral(ImmutableList.of(new NullLiteral(IntegerType.INSTANCE))))) {
                Cast value = new Cast(array, integers, true, true);
                LogicalPlan source = row(value);
                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                        ImmutableList.of(new Column("shape", target)), source, new CTEContext());
                Expression result = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
                Assertions.assertInstanceOf(Cast.class, result);
                Assertions.assertEquals(DataType.fromCatalogType(target), result.getDataType());
                Assertions.assertFalse(result.isNullLiteral());
                Assertions.assertTrue(((Cast) result).isExplicitType());
                Assertions.assertTrue(((Cast) result).isStrict());
                Assertions.assertSame(source, normalized.child(0));
            }
        }
    }

    @Test
    public void testCastNullMapAndStructProvenanceAtBoundWriteSink() {
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            Expression typedNull = new NullLiteral(IntegerType.INSTANCE);
            List<Expression> values = ImmutableList.of(new CreateMap(
                    new Cast(new StringLiteral("ordinary-key"), StringType.INSTANCE, true, true), typedNull),
                    new CreateNamedStruct(new StringLiteral("shape"), typedNull,
                            new StringLiteral("label"),
                            new Cast(new StringLiteral("ordinary"), StringType.INSTANCE, true, true)));
            List<Type> targets = ImmutableList.of(new MapType(Type.STRING, spatial),
                    new StructType(new StructField("shape", spatial), new StructField("label", Type.STRING)));
            List<Type> sources = ImmutableList.of(new MapType(Type.STRING, Type.INT),
                    new StructType(new StructField("shape", Type.INT), new StructField("label", Type.STRING)));
            for (int i = 0; i < values.size(); i++) {
                DataType sourceType = DataType.fromCatalogType(sources.get(i));
                Cast value = new Cast(new Cast(values.get(i), sourceType, true, true), sourceType, true, true);
                LogicalPlan source = row(value);
                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                        ImmutableList.of(new Column("shape", targets.get(i))), source, new CTEContext());
                Expression result = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
                Assertions.assertEquals(DataType.fromCatalogType(targets.get(i)), result.getDataType());
                Assertions.assertInstanceOf(Cast.class, result);
                Assertions.assertTrue(((Cast) result).isExplicitType());
                Assertions.assertTrue(((Cast) result).isStrict());
                String ordinary = i == 0 ? "ordinary-key" : "ordinary";
                Assertions.assertTrue(result.anyMatch(child -> child instanceof StringLiteral
                        && ((StringLiteral) child).getValue().equals(ordinary)));
                Assertions.assertSame(source, normalized.child(0));
            }
        }
    }

    @Test
    public void testCastNullContainerLiteralsKeepOrdinaryCastTargets() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        DataType map = DataType.fromCatalogType(new MapType(Type.TINYINT, Type.INT));
        Expression value = new Cast(new MapLiteral(ImmutableMap.of(new StringLiteral("7"),
                new NullLiteral(IntegerType.INSTANCE))), map, true, true);
        LogicalPlan source = row(value);
        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("shape", new MapType(Type.STRING, geometry))), source, new CTEContext());
        Expression result = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
        Assertions.assertEquals(DataType.fromCatalogType(new MapType(Type.TINYINT, geometry)), result.getDataType());
        Assertions.assertTrue(((Cast) result).isStrict());

        Type struct = new StructType(new StructField("shape", Type.INT), new StructField("n", Type.TINYINT));
        Expression fields = new StructLiteral(ImmutableList.of(new NullLiteral(IntegerType.INSTANCE),
                new IntegerLiteral(7)), DataType.fromCatalogType(struct));
        Type target = new StructType(new StructField("shape", geometry), new StructField("n", Type.BIGINT));
        LogicalPlan structSource = row(new Cast(fields, DataType.fromCatalogType(struct), true, true));
        LogicalPlan structResult = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("shape", target)), structSource, new CTEContext());
        Expression output = ((LogicalProject<?>) structResult).getProjects().get(0).child(0);
        Type patched = new StructType(new StructField("shape", geometry), new StructField("n", Type.TINYINT));
        Assertions.assertEquals(DataType.fromCatalogType(patched), output.getDataType());
    }

    @Test
    public void testContainerCastsCannotHideValuesOrIncompatibleShapes() {
        DataType map = DataType.fromCatalogType(new MapType(Type.STRING, Type.INT));
        Type target = new MapType(Type.STRING, ScalarType.createGeometryType("OGC:CRS84"));
        Expression nullMap = new CreateMap(new StringLiteral("ordinary-key"), new NullLiteral(IntegerType.INSTANCE));
        for (Expression value : ImmutableList.of(new Cast(new CreateMap(new StringLiteral("ordinary-key"),
                new IntegerLiteral(1)), map), new Cast(new Cast(nullMap, StringType.INSTANCE), map),
                new Cast(new Array(new NullLiteral(IntegerType.INSTANCE)), map))) {
            Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("shape", target)), row(value), new CTEContext()));
        }
    }

    @Test
    public void testCastArraysCannotHideNonNullValuesOrInvalidDimensions() {
        DataType integers = org.apache.doris.nereids.types.ArrayType.of(IntegerType.INSTANCE);
        Type target = new ArrayType(ScalarType.createGeometryType("OGC:CRS84"));
        for (Expression child : ImmutableList.of(new Array(new IntegerLiteral(1)),
                new Array(new Array(NullLiteral.INSTANCE)))) {
            LogicalPlan source = row(new Cast(child, integers));
            Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("shape", target)), source, new CTEContext()));
        }
    }

    @Test
    public void testAnalyzerCteWithNestedProducer() {
        Type target = ScalarType.createGeometryType("OGC:CRS84");
        LogicalPlan inner = row(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        CTEId innerId = new CTEId(1);
        LogicalCTEConsumer innerConsumer = new LogicalCTEConsumer(new RelationId(2), innerId, "inner", inner);
        LogicalCTEAnchor<?, ?> innerAnchor = new LogicalCTEAnchor<>(innerId,
                new LogicalCTEProducer<>(innerId, inner), innerConsumer);
        LogicalSubQueryAlias<Plan> outer = new LogicalSubQueryAlias<>("outer", innerAnchor);
        CTEId outerId = new CTEId(2);
        CTEContext context = new CTEContext(outerId, outer, new CTEContext());
        context.setAnalyzedPlan(outer);
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(new RelationId(3), outerId, "outer", outer);
        assertNullProjection(target, consumer, context);
    }

    @Test
    public void testProjectionCannotHideNonNullIdentityMismatch() {
        Type target = ScalarType.createGeometryType("OGC:CRS84");
        for (Type wrong : ImmutableList.of(ScalarType.createGeometryType("EPSG:3857"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"), Type.INT)) {
            SlotReference input = new SlotReference("input", DataType.fromCatalogType(wrong));
            LogicalPlan source = row(input);
            LogicalPlan project = new LogicalProject<>(ImmutableList.of(new Alias(
                    new Cast(source.getOutput().get(0), DataType.fromCatalogType(target)), "shape")), source);
            Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("shape", target)), project, new CTEContext()));
        }
    }

    @Test
    public void testDirectProjectRetagsSpatialNullWithDynamicOrdinarySibling() {
        LogicalPlan input = row(new SlotReference("runtime-key", StringType.INSTANCE));
        SlotReference key = (SlotReference) input.getOutput().get(0);
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Expression typedNull = new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE);
        List<Expression> values = ImmutableList.of(new CreateMap(key, typedNull),
                new CreateNamedStruct(new StringLiteral("shape"), typedNull, new StringLiteral("label"), key));
        List<Type> targets = ImmutableList.of(new MapType(Type.STRING, geometry),
                new StructType(new StructField("shape", geometry), new StructField("label", Type.STRING)));
        for (int i = 0; i < values.size(); i++) {
            Alias producer = new Alias(values.get(i), "shape");
            LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(key, producer), input);
            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                    new Column("ordinary", Type.STRING), new Column("shape", targets.get(i))),
                    project, new CTEContext());
            Assertions.assertSame(input, normalized.child(0));
            Assertions.assertSame(key, ((LogicalProject<?>) normalized).getProjects().get(0));
            Expression rewritten = ((LogicalProject<?>) normalized).getProjects().get(1).child(0);
            Assertions.assertSame(key, rewritten.child(i == 0 ? 0 : 3));
            Assertions.assertEquals(DataType.fromCatalogType(geometry), rewritten.child(1).getDataType());
            Assertions.assertTrue(rewritten.child(1).isNullLiteral());
            Assertions.assertNotEquals(producer.getExprId(), normalized.getOutput().get(1).getExprId());
            Assertions.assertEquals(DataType.fromCatalogType(targets.get(i)), rewritten.getDataType());
        }
    }

    @Test
    public void testForwardedProjectRetagsSpatialNullWithDynamicOrdinarySibling() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        Slot id = input.getOutput().get(0);
        Expression payload = new CreateNamedStruct(new StringLiteral("k"), id,
                new StringLiteral("shape"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(payload, "payload")), input);
        LogicalSubQueryAlias<?> alias = new LogicalSubQueryAlias<>("q", producer);
        LogicalProject<?> forwarded = new LogicalProject<>(ImmutableList.of(
                new Alias(alias.getOutput().get(0), "renamed")), alias);
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type target = new StructType(new StructField("k", Type.INT), new StructField("shape", geometry));

        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("payload", target)), forwarded, new CTEContext());

        Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
        Assertions.assertEquals("renamed", normalized.getOutput().get(0).getName());
    }

    @Test
    public void testDeepForwardingPreservesOriginalOutputsAndRequiredFields() {
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            for (int kind = 0; kind < 3; kind++) {
                LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE, false));
                Slot id = input.getOutput().get(0);
                Expression value = new CreateNamedStruct(new StringLiteral("k"), id,
                        new StringLiteral("shape"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                Type target = new StructType(new StructField("k", Type.INT, null, false),
                        new StructField("shape", spatial));
                if (kind == 1) {
                    value = new Array(value);
                    target = new ArrayType(target);
                } else if (kind == 2) {
                    value = new CreateMap(new Cast(id, StringType.INSTANCE),
                            new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                    target = new MapType(Type.STRING, spatial);
                }
                LogicalPlan source = new LogicalProject<>(ImmutableList.of(new Alias(value, "payload")), input);
                for (int depth = 0; depth < 4; depth++) {
                    LogicalSubQueryAlias<?> alias = new LogicalSubQueryAlias<>("q" + depth,
                            Optional.of(ImmutableList.of("renamed")), source);
                    source = new LogicalProject<>(ImmutableList.of(alias.getOutput().get(0)), alias);
                }
                Slot ordinary = source.getOutput().get(0);
                source = new LogicalProject<>(ImmutableList.of(new Alias(ordinary, "ordinary"),
                        new Alias(ordinary, "spatial")), source);
                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                        new Column("ordinary", value.getDataType().toCatalogDataType()),
                        new Column("spatial", target)), source, new CTEContext());
                Assertions.assertEquals(2, normalized.getOutput().size());
                Assertions.assertEquals(value.getDataType(), normalized.getOutput().get(0).getDataType());
                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(1).getDataType());
                Assertions.assertEquals("spatial", normalized.getOutput().get(1).getName());
            }
        }
    }

    @Test
    public void testMultipleForwardedSpatialTargetsKeepOrdinaryOutputAndColumnOrder() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        Expression value = new CreateNamedStruct(new StringLiteral("k"), input.getOutput().get(0),
                new StringLiteral("shape"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(value, "payload")), input);
        Slot payload = producer.getOutput().get(0);
        LogicalProject<?> source = new LogicalProject<>(ImmutableList.of(new Alias(payload, "geom"),
                new Alias(payload, "ordinary"), new Alias(payload, "geog")), producer);
        Type geometry = new StructType(new StructField("k", Type.INT),
                new StructField("shape", ScalarType.createGeometryType("OGC:CRS84")));
        Type geography = new StructType(new StructField("k", Type.INT),
                new StructField("shape", ScalarType.createGeographyType("OGC:CRS84", "spherical")));

        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("geom", geometry), new Column("ordinary", value.getDataType().toCatalogDataType()),
                new Column("geog", geography)), source, new CTEContext());

        Assertions.assertEquals(3, normalized.getOutput().size());
        Assertions.assertEquals(DataType.fromCatalogType(geometry), normalized.getOutput().get(0).getDataType());
        Assertions.assertEquals(value.getDataType(), normalized.getOutput().get(1).getDataType());
        Assertions.assertEquals(source.getOutput().get(1), normalized.getOutput().get(1));
        Assertions.assertEquals(DataType.fromCatalogType(geography), normalized.getOutput().get(2).getDataType());
        Assertions.assertEquals(ImmutableList.of("geom", "ordinary", "geog"), normalized.getOutput().stream()
                .map(Slot::getName).collect(ImmutableList.toImmutableList()));
        Assertions.assertNotEquals(normalized.getOutput().get(0).getExprId(),
                normalized.getOutput().get(2).getExprId());

        LogicalPlan routed = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("shape", geometry), new Column("location", geography)), source,
                ImmutableList.of(2, 0), new CTEContext());
        Assertions.assertEquals(3, routed.getOutput().size());
        Assertions.assertEquals(DataType.fromCatalogType(geography), routed.getOutput().get(0).getDataType());
        Assertions.assertEquals(value.getDataType(), routed.getOutput().get(1).getDataType());
        Assertions.assertEquals(source.getOutput().get(1), routed.getOutput().get(1));
        Assertions.assertEquals(DataType.fromCatalogType(geometry), routed.getOutput().get(2).getDataType());
    }

    @Test
    public void testForwardedCtePreservesSharedConsumerAndSingleEvaluation() {
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(new ConnectContext())) {
            for (boolean anchored : ImmutableList.of(false, true)) {
                Type spatial = ScalarType.createGeometryType("OGC:CRS84");
                Type target = new MapType(Type.STRING, spatial);
                Expression value = new CreateMap(new Cast(new Random(), StringType.INSTANCE),
                        new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                LogicalSubQueryAlias<Plan> producer = new LogicalSubQueryAlias<>("source",
                        Optional.of(ImmutableList.of("renamed")), new LogicalProject<>(
                                ImmutableList.of(new Alias(value, "payload")), row(new IntegerLiteral(1))));
                CTEId id = new CTEId(10);
                CTEContext context = new CTEContext(id, producer, new CTEContext());
                context.setAnalyzedPlan(producer);
                LogicalCTEConsumer consumer = new LogicalCTEConsumer(new RelationId(2), id, "source", producer);
                LogicalCTEConsumer shared = new LogicalCTEConsumer(new RelationId(3), id, "source", producer);
                LogicalPlan source = anchored ? new LogicalCTEAnchor<>(id,
                        new LogicalCTEProducer<>(id, producer), consumer) : consumer;

                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                        ImmutableList.of(new Column("payload", target)), source,
                        anchored ? new CTEContext() : context);

                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
                Assertions.assertEquals("renamed", normalized.getOutput().get(0).getName());
                Plan updated = anchored ? normalized.child(0).child(0)
                        : context.getAnalyzedCTEPlan("source").get();
                Assertions.assertEquals(2, updated.getOutput().size());
                Assertions.assertEquals(producer.getOutput().get(0), updated.getOutput().get(0));
                Assertions.assertEquals(value.getDataType(), updated.getOutput().get(0).getDataType());
                Assertions.assertEquals(consumer.getConsumerToProducerOutputMap(),
                        ImmutableMap.of(consumer.getOutput().get(0), producer.getOutput().get(0)));
                Assertions.assertEquals(producer.getOutput().get(0), shared.getProducerSlot(shared.getOutput().get(0)));
                Assertions.assertEquals(1, countRandom(updated));
                LogicalCTEConsumer rewritten = (LogicalCTEConsumer) (anchored
                        ? normalized.child(1).child(0) : normalized.child(0));
                Assertions.assertEquals(2, rewritten.getOutput().size());
                Assertions.assertEquals(consumer.getOutput().get(0), rewritten.getOutput().get(0));
                Assertions.assertTrue(updated.getOutput().contains(rewritten.getProducerSlot(
                        rewritten.getOutput().get(1))));
            }
        }
    }

    @Test
    public void testAnchoredUnionAllSharesRuntimeProducerAndKeepsOrdinaryOutput() {
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(new ConnectContext())) {
            for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                    ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                Expression value = new CreateMap(new Cast(new Random(), StringType.INSTANCE),
                        new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                LogicalSubQueryAlias<Plan> producer = new LogicalSubQueryAlias<>("source", new LogicalProject<>(
                        ImmutableList.of(new Alias(value, "payload")), row(new IntegerLiteral(1))));
                CTEId id = new CTEId(20);
                LogicalCTEConsumer first = new LogicalCTEConsumer(new RelationId(2), id, "source", producer);
                LogicalCTEConsumer second = new LogicalCTEConsumer(new RelationId(3), id, "source", producer);
                LogicalProject<?> left = new LogicalProject<>(ImmutableList.of(
                        new Alias(first.getOutput().get(0), "spatial"),
                        new Alias(first.getOutput().get(0), "ordinary")), first);
                LogicalProject<?> right = new LogicalProject<>(ImmutableList.of(
                        new Alias(second.getOutput().get(0), "spatial"),
                        new Alias(second.getOutput().get(0), "ordinary")), second);
                LogicalUnion branches = new LogicalUnion(Qualifier.ALL, ImmutableList.of(
                        new SlotReference("spatial", value.getDataType()),
                        new SlotReference("ordinary", value.getDataType())), ImmutableList.of(
                                left.getOutput().stream().map(SlotReference.class::cast)
                                        .collect(ImmutableList.toImmutableList()),
                                right.getOutput().stream().map(SlotReference.class::cast)
                                        .collect(ImmutableList.toImmutableList())),
                        ImmutableList.of(), false, ImmutableList.of(left, right));
                LogicalCTEAnchor<?, ?> source = new LogicalCTEAnchor<>(id,
                        new LogicalCTEProducer<>(id, producer), branches);
                Type target = new MapType(Type.STRING, spatial);

                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                        new Column("spatial", target), new Column("ordinary", new MapType(Type.STRING, Type.INT))),
                        source, new CTEContext());

                Assertions.assertEquals(2, normalized.getOutput().size());
                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
                Assertions.assertEquals(value.getDataType(), normalized.getOutput().get(1).getDataType());
                Assertions.assertEquals(1, normalized.collectToList(p -> p instanceof LogicalCTEProducer).size());
                Plan updated = normalized.child(0).child(0);
                Assertions.assertEquals(2, updated.getOutput().size());
                Assertions.assertEquals(producer.getOutput().get(0), updated.getOutput().get(0));
                Assertions.assertEquals(value.getDataType(), updated.getOutput().get(0).getDataType());
                Assertions.assertEquals(1, countRandom(normalized));
                for (LogicalCTEConsumer consumer : normalized.<LogicalCTEConsumer>collectToList(
                        p -> p instanceof LogicalCTEConsumer)) {
                    Assertions.assertEquals(value.getDataType(), consumer.getOutput().get(0).getDataType());
                    for (Slot output : consumer.getOutput()) {
                        Assertions.assertTrue(updated.getOutput().contains(consumer.getProducerSlot(output)));
                    }
                }
            }
        }
    }

    @Test
    public void testPlainCteCaseSensitiveForwarding() {
        assertPlainCteCaseCollidingForwarding(0);
    }

    @Test
    public void testPlainCteLowercaseForwarding() {
        assertPlainCteCaseCollidingForwarding(1);
    }

    @Test
    public void testPlainCteCaseInsensitiveForwarding() {
        assertPlainCteCaseCollidingForwarding(2);
    }

    private void assertPlainCteCaseCollidingForwarding(int mode) {
        int originalMode = GlobalVariable.lowerCaseTableNames;
        try {
            GlobalVariable.lowerCaseTableNames = mode;
            for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                    ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
                Expression value = new CreateNamedStruct(new StringLiteral("k"), input.getOutput().get(0),
                        new StringLiteral("shape"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                LogicalSubQueryAlias<Plan> first = new LogicalSubQueryAlias<>("c", new LogicalProject<>(
                        ImmutableList.of(new Alias(value, "payload")), input));
                CTEId firstId = new CTEId(60);
                CTEContext firstContext = new CTEContext(firstId, first, new CTEContext());
                firstContext.setAnalyzedPlan(first);
                LogicalCTEConsumer dependency = new LogicalCTEConsumer(new RelationId(2), firstId, "c", first);
                LogicalSubQueryAlias<Plan> second = new LogicalSubQueryAlias<>("C", new LogicalProject<>(
                        ImmutableList.of(new Alias(dependency.getOutput().get(0), "payload")), dependency));
                CTEId secondId = new CTEId(61);
                CTEContext context = new CTEContext(secondId, second, firstContext);
                context.setAnalyzedPlan(second);
                LogicalCTEConsumer consumer = new LogicalCTEConsumer(new RelationId(3), secondId, "C", second);
                Type target = new StructType(new StructField("k", Type.INT), new StructField("shape", spatial));

                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                        ImmutableList.of(new Column("payload", target)), consumer, context);

                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
                Assertions.assertEquals(first.getOutput().get(0),
                        firstContext.getAnalyzedCTEPlan("c").get().getOutput().get(0));
                Assertions.assertEquals(2, firstContext.getAnalyzedCTEPlan("c").get().getOutput().size());
                Assertions.assertEquals(2, context.getAnalyzedCTEPlan("C").get().getOutput().size());
            }
        } finally {
            GlobalVariable.lowerCaseTableNames = originalMode;
        }
    }

    @Test
    public void testAnchoredRewriteUpdatesStatementProducer() {
        ConnectContext connection = new ConnectContext();
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(connection)) {
            StatementContext statement = new StatementContext();
            connection.setStatementContext(statement);
            for (boolean wrapped : ImmutableList.of(false, true)) {
                LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
                Expression value = new CreateMap(new Cast(input.getOutput().get(0), StringType.INSTANCE),
                        new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                LogicalSubQueryAlias<Plan> alias = new LogicalSubQueryAlias<>("source", new LogicalProject<>(
                        ImmutableList.of(new Alias(value, "payload")), input));
                CTEId id = new CTEId(70);
                LogicalCTEProducer<?> producer = new LogicalCTEProducer<>(id, alias);
                statement.setCteProducer(id, producer);
                LogicalCTEConsumer consumer = new LogicalCTEConsumer(new RelationId(2), id, "source", alias);
                LogicalPlan source = new LogicalCTEAnchor<>(id, producer, consumer);
                if (wrapped) {
                    source = new LogicalProject<>(ImmutableList.of(new Alias(source.getOutput().get(0), "result")),
                            source);
                }
                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(new Column(
                        "payload", new MapType(Type.STRING, ScalarType.createGeometryType("OGC:CRS84")))),
                        source, new CTEContext());
                LogicalCTEProducer<?> rewritten = normalized.<LogicalCTEProducer<?>>collectToList(
                        p -> p instanceof LogicalCTEProducer).get(0);
                Assertions.assertNotSame(producer, rewritten);
                Assertions.assertSame(rewritten, statement.getCteProducerByCteId(id));
            }
        }
    }

    @Test
    public void testUnrelatedAnchorRetainsProducerIdentity() {
        for (boolean wrapped : ImmutableList.of(false, true)) {
            LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
            Expression value = new CreateMap(new Cast(input.getOutput().get(0), StringType.INSTANCE),
                    new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
            LogicalSubQueryAlias<Plan> alias = new LogicalSubQueryAlias<>("source", new LogicalProject<>(
                    ImmutableList.of(new Alias(value, "payload")), input));
            CTEId id = new CTEId(80);
            LogicalCTEConsumer consumer = new LogicalCTEConsumer(new RelationId(2), id, "source", alias);
            CTEId unusedId = new CTEId(81);
            LogicalCTEProducer<?> unused = new LogicalCTEProducer<>(unusedId,
                    new LogicalSubQueryAlias<>("unused", row(new IntegerLiteral(1))));
            LogicalPlan source = new LogicalCTEAnchor<>(id, new LogicalCTEProducer<>(id, alias),
                    new LogicalCTEAnchor<>(unusedId, unused, consumer));
            if (wrapped) {
                source = new LogicalProject<>(ImmutableList.of(new Alias(source.getOutput().get(0), "result")), source);
            }
            Type target = new MapType(Type.STRING, ScalarType.createGeometryType("OGC:CRS84"));
            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("payload", target)), source, new CTEContext());
            Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
            LogicalCTEProducer<?> preserved = normalized.<LogicalCTEProducer<?>>collectToList(
                    p -> p instanceof LogicalCTEProducer && ((LogicalCTEProducer<?>) p).getCteId().equals(unusedId)).get(0);
            Assertions.assertSame(unused, preserved);
        }
    }

    @Test
    public void testRepeatedForwardedSlotReusesEachTargetType() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        Expression value = new CreateMap(new Cast(input.getOutput().get(0), StringType.INSTANCE),
                new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(value, "payload")), input);
        LogicalProject<?> source = new LogicalProject<>(ImmutableList.of(
                new Alias(producer.getOutput().get(0), "first"), new Alias(producer.getOutput().get(0), "second"),
                new Alias(producer.getOutput().get(0), "third"), new Alias(producer.getOutput().get(0), "fourth")),
                producer);
        Type geometry = new MapType(Type.STRING, ScalarType.createGeometryType("OGC:CRS84"));
        Type geography = new MapType(Type.STRING, ScalarType.createGeographyType("OGC:CRS84", "spherical"));
        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("first", geometry), new Column("second", geometry),
                new Column("third", geography), new Column("fourth", geometry)), source, new CTEContext());
        LogicalPlan rewrittenProducer = (LogicalPlan) normalized.child(0).child(0);
        Assertions.assertEquals(3, rewrittenProducer.getOutput().size());
        Assertions.assertEquals(producer.getOutput().get(0), rewrittenProducer.getOutput().get(0));
        Assertions.assertEquals(ImmutableList.of(DataType.fromCatalogType(geometry), DataType.fromCatalogType(geometry),
                DataType.fromCatalogType(geography), DataType.fromCatalogType(geometry)), normalized.getOutput().stream()
                .map(Slot::getDataType).collect(ImmutableList.toImmutableList()));
    }

    @Test
    public void testPassthroughProjectsKeepAppendedOutputsInScope() {
        assertPassthroughProjectCacheScope(false);
    }

    @Test
    public void testPassthroughProjectsKeepAliasedTargetFirstInScope() {
        assertPassthroughProjectCacheScope(true);
    }

    private void assertPassthroughProjectCacheScope(boolean aliasFirst) {
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            for (int depth : ImmutableList.of(0, 1, 4)) {
                LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
                Expression value = new CreateNamedStruct(new StringLiteral("k"), input.getOutput().get(0),
                        new StringLiteral("shape"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(value, "s")), input);
                LogicalPlan forwarded = producer;
                for (int i = 0; i < depth; i++) {
                    forwarded = new LogicalProject<>(ImmutableList.of(forwarded.getOutput().get(0)), forwarded);
                }
                Slot original = forwarded.getOutput().get(0);
                LogicalProject<?> aliases = new LogicalProject<>(ImmutableList.of(original,
                        new Alias(original, "renamed")), forwarded);
                LogicalProject<?> source = new LogicalProject<>(ImmutableList.of(
                        aliases.getOutput().get(aliasFirst ? 1 : 0), aliases.getOutput().get(aliasFirst ? 0 : 1),
                        new Alias(original, "ordinary")), aliases);
                Type target = new StructType(new StructField("k", Type.INT), new StructField("shape", spatial));

                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                        new Column("first", target), new Column("second", target),
                        new Column("ordinary", value.getDataType().toCatalogDataType())), source, new CTEContext());

                Assertions.assertEquals(3, normalized.getOutput().size());
                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(1).getDataType());
                Assertions.assertEquals(source.getOutput().get(2), normalized.getOutput().get(2));
                Assertions.assertEquals(value.getDataType(), normalized.getOutput().get(2).getDataType());
                LogicalProject<?> rewritten = normalized.<LogicalProject<?>>collectToList(
                        p -> p instanceof LogicalProject && ((LogicalProject<?>) p).getId() == producer.getId()).get(0);
                Assertions.assertEquals(2, rewritten.getOutput().size());
                Assertions.assertEquals(producer.getOutput().get(0), rewritten.getOutput().get(0));
            }
        }
    }

    @Test
    public void testAnchoredCteShadowingRetainsBoundOuterProducer() {
        for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
            Expression value = new CreateMap(new Cast(input.getOutput().get(0), StringType.INSTANCE),
                    new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
            LogicalSubQueryAlias<Plan> outer = new LogicalSubQueryAlias<>("source", new LogicalProject<>(
                    ImmutableList.of(new Alias(value, "payload")), input));
            CTEId outerId = new CTEId(30);
            CTEContext context = new CTEContext(outerId, outer, new CTEContext());
            context.setAnalyzedPlan(outer);
            LogicalCTEConsumer outerConsumer = new LogicalCTEConsumer(new RelationId(2), outerId, "source", outer);
            LogicalSubQueryAlias<Plan> inner = new LogicalSubQueryAlias<>("source", new LogicalProject<>(
                    ImmutableList.of(new Alias(outerConsumer.getOutput().get(0), "payload")), outerConsumer));
            CTEId innerId = new CTEId(31);
            LogicalCTEConsumer innerConsumer = new LogicalCTEConsumer(new RelationId(3), innerId, "source", inner);
            LogicalCTEAnchor<?, ?> source = new LogicalCTEAnchor<>(innerId,
                    new LogicalCTEProducer<>(innerId, inner), innerConsumer);
            Type target = new MapType(Type.STRING, spatial);

            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("payload", target)), source, context);

            Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
            LogicalPlan updatedOuter = context.getAnalyzedCTEPlan("source").get();
            Assertions.assertEquals(outer.getOutput().get(0), updatedOuter.getOutput().get(0));
            Assertions.assertEquals(value.getDataType(), updatedOuter.getOutput().get(0).getDataType());
            Assertions.assertEquals(DataType.fromCatalogType(target), updatedOuter.getOutput().get(1).getDataType());
            Assertions.assertEquals(outerId, context.findCTEContext("source").get().getCteId());
        }
    }

    @Test
    public void testForwardingThroughRowPreservingWrappersKeepsTheirOriginalInputs() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        Expression value = new CreateMap(new Cast(input.getOutput().get(0), StringType.INSTANCE),
                new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(value, "payload")), input);
        Slot original = producer.getOutput().get(0);
        Expression predicate = new MapContainsKey(original, new StringLiteral("1"));
        LogicalFilter<?> filter = new LogicalFilter<>(ImmutableSet.of(predicate), producer);
        OrderKey key = new OrderKey(original, true, false);
        LogicalSort<?> sort = new LogicalSort<>(ImmutableList.of(key), filter);
        LogicalLimit<?> limit = new LogicalLimit<>(1, 2, LimitPhase.ORIGIN, sort);
        LogicalProject<?> source = new LogicalProject<>(ImmutableList.of(new Alias(original, "result")), limit);
        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(new Column("payload",
                new MapType(Type.STRING, ScalarType.createGeometryType("OGC:CRS84")))), source, new CTEContext());
        LogicalLimit<?> rewrittenLimit = (LogicalLimit<?>) normalized.child(0).child(0);
        Assertions.assertEquals(1, rewrittenLimit.getLimit());
        Assertions.assertEquals(2, rewrittenLimit.getOffset());
        LogicalSort<?> rewrittenSort = (LogicalSort<?>) rewrittenLimit.child();
        Assertions.assertSame(key, rewrittenSort.getOrderKeys().get(0));
        Assertions.assertEquals(filter.getConjuncts(), ((LogicalFilter<?>) rewrittenSort.child()).getConjuncts());
    }

    @Test
    public void testForwardedInvalidSpatialValueAndCastAreRejected() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type target = new MapType(Type.STRING, geometry);
        for (Expression leaf : ImmutableList.of(new IntegerLiteral(1),
                new Cast(new NullLiteral(DataType.fromCatalogType(geometry)), IntegerType.INSTANCE))) {
            LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
            LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(new CreateMap(
                    new Cast(input.getOutput().get(0), StringType.INSTANCE), leaf), "payload")), input);
            LogicalProject<?> source = new LogicalProject<>(ImmutableList.of(
                    new Alias(producer.getOutput().get(0), "renamed")), producer);
            Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                    ImmutableList.of(new Column("payload", target)), source, new CTEContext()));
        }
    }

    private int countRandom(Plan plan) {
        return plan.getExpressions().stream().mapToInt(expression -> expression
                .collect(value -> value instanceof Random).size()).sum()
                + plan.children().stream().mapToInt(this::countRandom).sum();
    }

    @Test
    public void testForwardedConstructorSharesMatchingSpatialFunction() {
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(new ConnectContext())) {
            for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                    ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                LogicalPlan input = row(new SlotReference("wkb", StringType.INSTANCE));
                Expression function = spatial.equals(ScalarType.createGeometryType("OGC:CRS84"))
                        ? new StGeometryFromWKBTyped(input.getOutput().get(0))
                        : new StGeogFromWKB(input.getOutput().get(0));
                Expression value = new CreateNamedStruct(new StringLiteral("shape"), function,
                        new StringLiteral("extra"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
                LogicalProject<?> producer = new LogicalProject<>(ImmutableList.of(new Alias(value, "payload")), input);
                LogicalProject<?> source = new LogicalProject<>(ImmutableList.of(
                        new Alias(producer.getOutput().get(0), "renamed")), producer);
                Type target = new StructType(new StructField("shape", spatial), new StructField("extra", spatial));
                LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                        ImmutableList.of(new Column("payload", target)), source, new CTEContext());
                Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(0).getDataType());
                LogicalProject<?> rewritten = (LogicalProject<?>) normalized.child(0).child(0);
                LogicalProject<?> inputs = (LogicalProject<?>) rewritten.child();
                Assertions.assertSame(input, inputs.child());
                Assertions.assertSame(function, inputs.getProjects().get(1).child(0));
                Slot shared = inputs.getOutput().get(1);
                Assertions.assertEquals(shared, rewritten.getProjects().get(0).child(0).child(1));
                Assertions.assertEquals(shared, rewritten.getProjects().get(1).child(0).child(1));
                Assertions.assertEquals(value.getDataType(), rewritten.getOutput().get(0).getDataType());
            }
        }
    }

    @Test
    public void testDirectProjectKeepsMatchingSpatialSlotWhenRetaggingAnotherField() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type target = new StructType(new StructField("shape", geometry), new StructField("extra", geometry));
        List<Column> columns = ImmutableList.of(new Column("payload", target));
        for (Type sourceType : ImmutableList.of(geometry, ScalarType.createGeometryType("EPSG:3857"),
                ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
            LogicalPlan input = row(new SlotReference("geom", DataType.fromCatalogType(sourceType)));
            SlotReference geom = (SlotReference) input.getOutput().get(0);
            Alias payload = new Alias(new CreateNamedStruct(new StringLiteral("shape"), geom,
                    new StringLiteral("extra"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)), "payload");
            LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(payload), input);
            if (!sourceType.equals(geometry)) {
                Assertions.assertThrows(AnalysisException.class,
                        () -> ConnectorSpatialWriteNormalizer.normalize(columns, project, new CTEContext()));
                continue;
            }
            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(columns, project, new CTEContext());
            Assertions.assertSame(input, normalized.child(0));
            Expression rewritten = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
            Assertions.assertEquals(DataType.fromCatalogType(target), rewritten.getDataType());
            Assertions.assertSame(geom, rewritten.child(1));
            Assertions.assertTrue(rewritten.child(3).isNullLiteral());
            Assertions.assertEquals(DataType.fromCatalogType(geometry), rewritten.child(3).getDataType());
        }
    }

    @Test
    public void testDirectProjectKeepsBoundSpatialExpressionsWhenRetaggingNull() {
        try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
            for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                    ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                LogicalPlan input = new LogicalOneRowRelation(new RelationId(1), ImmutableList.of(
                        new Alias(new SlotReference("wkb", StringType.INSTANCE), "wkb"),
                        new Alias(new SlotReference("condition", BooleanType.INSTANCE), "condition")));
                SlotReference wkb = (SlotReference) input.getOutput().get(0);
                Expression constructor = spatial.equals(ScalarType.createGeometryType("OGC:CRS84"))
                        ? new StGeometryFromWKBTyped(wkb) : new StGeogFromWKB(wkb);
                Expression condition = input.getOutput().get(1);
                Expression conditional = new CaseWhen(
                        ImmutableList.of(new WhenClause(condition, constructor)), constructor);
                Type target = new StructType(new StructField("shape", spatial), new StructField("extra", spatial));
                for (Expression value : ImmutableList.of(constructor, conditional)) {
                    Alias payload = new Alias(new CreateNamedStruct(new StringLiteral("shape"), value,
                            new StringLiteral("extra"), new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)),
                            "payload");
                    LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(payload), input);
                    LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(
                            ImmutableList.of(new Column("payload", target)), project, new CTEContext());
                    Assertions.assertSame(input, normalized.child(0));
                    Expression rewritten = ((LogicalProject<?>) normalized).getProjects().get(0).child(0);
                    Assertions.assertSame(value, rewritten.child(1));
                    Assertions.assertTrue(rewritten.child(3).isNullLiteral());
                    Assertions.assertEquals(DataType.fromCatalogType(spatial), rewritten.child(3).getDataType());
                    Assertions.assertEquals(DataType.fromCatalogType(target), rewritten.getDataType());
                    Assertions.assertNotEquals(payload.getExprId(), normalized.getOutput().get(0).getExprId());
                }
            }
        }
    }

    @Test
    public void testOrderByLimitPreservesTheSortKeyWhileRetaggingTheMap() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        SlotReference id = (SlotReference) input.getOutput().get(0);
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type target = new MapType(Type.STRING, geometry);
        Alias map = new Alias(new CreateMap(new Cast(id, StringType.INSTANCE),
                new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)), "shape");
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(id, map), input);
        OrderKey order = new OrderKey(id, false, true);
        LogicalSort<?> sort = new LogicalSort<>(ImmutableList.of(order), project);
        LogicalLimit<?> limit = new LogicalLimit<>(1, 2, LimitPhase.ORIGIN, sort);

        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("id", Type.INT), new Column("shape", target)), limit, new CTEContext());

        Assertions.assertInstanceOf(LogicalLimit.class, normalized);
        LogicalLimit<?> normalizedLimit = (LogicalLimit<?>) normalized;
        Assertions.assertEquals(1, normalizedLimit.getLimit());
        Assertions.assertEquals(2, normalizedLimit.getOffset());
        LogicalSort<?> normalizedSort = (LogicalSort<?>) normalizedLimit.child();
        Assertions.assertEquals(ImmutableList.of(order), normalizedSort.getOrderKeys());
        LogicalProject<?> normalizedProject = (LogicalProject<?>) normalizedSort.child();
        Assertions.assertSame(input, normalizedProject.child());
        Assertions.assertSame(id, normalizedProject.getProjects().get(0));
        Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(1).getDataType());
        Assertions.assertNotEquals(map.getExprId(), normalized.getOutput().get(1).getExprId());
    }

    @Test
    public void testOrderByCardinalityUsesTheSameRetaggedMap() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        SlotReference id = (SlotReference) input.getOutput().get(0);
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type target = new MapType(Type.STRING, geometry);
        Alias map = new Alias(new CreateMap(new Cast(id, StringType.INSTANCE),
                new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)), "shape");
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(id, map), input);
        OrderKey order = new OrderKey(new Cardinality(map.toSlot()), false, true);
        LogicalSort<?> sort = new LogicalSort<>(ImmutableList.of(order, new OrderKey(id, true, false)), project);
        LogicalLimit<?> limit = new LogicalLimit<>(1, 2, LimitPhase.ORIGIN, sort);

        LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                new Column("id", Type.INT), new Column("shape", target)), limit, new CTEContext());

        Assertions.assertInstanceOf(LogicalLimit.class, normalized);
        LogicalLimit<?> normalizedLimit = (LogicalLimit<?>) normalized;
        Assertions.assertEquals(1, normalizedLimit.getLimit());
        Assertions.assertEquals(2, normalizedLimit.getOffset());
        LogicalSort<?> normalizedSort = (LogicalSort<?>) normalizedLimit.child();
        SlotReference retagged = (SlotReference) normalized.getOutput().get(1);
        Assertions.assertEquals(ImmutableList.of(order.withExpression(new Cardinality(retagged)),
                new OrderKey(id, true, false)), normalizedSort.getOrderKeys());
        LogicalProject<?> normalizedProject = (LogicalProject<?>) normalizedSort.child();
        Assertions.assertSame(input, normalizedProject.child());
        Assertions.assertSame(id, normalizedProject.getProjects().get(0));
        Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(1).getDataType());
        Assertions.assertNotEquals(map.getExprId(), normalized.getOutput().get(1).getExprId());
    }

    @Test
    public void testOrderByMapKeyConsumersRetagsNullAndRebindsSignatures() {
        try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
            for (Type spatial : ImmutableList.of(ScalarType.createGeometryType("OGC:CRS84"),
                    ScalarType.createGeographyType("OGC:CRS84", "spherical"))) {
                for (int kind = 0; kind < 4; kind++) {
                    LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
                    SlotReference id = (SlotReference) input.getOutput().get(0);
                    Type target = new MapType(Type.STRING, spatial);
                    Cast ordinaryKey = new Cast(kind == 3 ? new Random() : id, StringType.INSTANCE);
                    Alias map = new Alias(new CreateMap(ordinaryKey,
                            new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)), "shape");
                    LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(id, map), input);
                    BoundFunction observation = kind == 0 ? new Cardinality(map.toSlot())
                            : kind == 1 ? new MapKeys(map.toSlot())
                                    : kind == 2 ? new MapContainsKey(map.toSlot(), new StringLiteral("1"))
                                            : new MapSize(map.toSlot());
                    Expression consumer = kind == 0 ? new Add(observation, new BigIntLiteral(1)) : observation;
                    DataType originalType = consumer.getDataType();
                    // Populate the old signature so stale MAP<STRING,INT> metadata is observable.
                    observation.getSignature();
                    OrderKey order = new OrderKey(consumer, false, true);
                    OrderKey tie = new OrderKey(id, true, false);
                    LogicalSort<?> sort = new LogicalSort<>(ImmutableList.of(order, tie), project);
                    LogicalLimit<?> limit = new LogicalLimit<>(1, 2, LimitPhase.ORIGIN, sort);
                    LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                            new Column("id", Type.INT), new Column("shape", target)), limit, new CTEContext());

                    LogicalLimit<?> normalizedLimit = (LogicalLimit<?>) normalized;
                    Assertions.assertEquals(1, normalizedLimit.getLimit());
                    Assertions.assertEquals(2, normalizedLimit.getOffset());
                    LogicalSort<?> normalizedSort = (LogicalSort<?>) normalizedLimit.child();
                    LogicalProject<?> producer = (LogicalProject<?>) normalizedSort.child();
                    Assertions.assertSame(input, producer.child());
                    Assertions.assertSame(id, producer.getProjects().get(0));
                    Expression rewrittenMap = producer.getProjects().get(1).child(0);
                    Assertions.assertSame(ordinaryKey, rewrittenMap.child(0));
                    Assertions.assertTrue(rewrittenMap.child(1).isNullLiteral());
                    Assertions.assertEquals(DataType.fromCatalogType(spatial), rewrittenMap.child(1).getDataType());
                    SlotReference retagged = (SlotReference) normalized.getOutput().get(1);
                    Assertions.assertEquals(DataType.fromCatalogType(target), retagged.getDataType());
                    Assertions.assertNotEquals(map.getExprId(), retagged.getExprId());
                    Assertions.assertSame(retagged,
                            TypeCoercionUtils.castIfNotSameType(retagged, DataType.fromCatalogType(target)));
                    Expression rewritten = normalizedSort.getOrderKeys().get(0).getExpr();
                    Assertions.assertEquals(originalType, rewritten.getDataType());
                    Assertions.assertEquals(consumer.getClass(), rewritten.getClass());
                    Assertions.assertFalse(normalizedSort.getOrderKeys().get(0).isAsc());
                    Assertions.assertTrue(normalizedSort.getOrderKeys().get(0).isNullFirst());
                    Assertions.assertSame(tie, normalizedSort.getOrderKeys().get(1));
                    BoundFunction observed = (BoundFunction) (kind == 0 ? rewritten.child(0) : rewritten);
                    Assertions.assertEquals(observation.getClass(), observed.getClass());
                    Assertions.assertEquals(retagged, observed.child(0));
                    Assertions.assertEquals(retagged.getDataType(), observed.getSignature().getArgType(0));
                    if (kind == 0) {
                        Assertions.assertEquals(new BigIntLiteral(1), rewritten.child(1));
                    } else if (kind == 2) {
                        Assertions.assertSame(observation.child(1), observed.child(1));
                    }
                }
            }
        }
    }

    @Test
    public void testMapContainsKeyLookupKeepsItsValueDependency() {
        try (AutoCloseConnectContext context = new AutoCloseConnectContext(new ConnectContext())) {
            LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
            SlotReference id = (SlotReference) input.getOutput().get(0);
            Alias map = new Alias(new CreateMap(new Cast(id, StringType.INSTANCE),
                    new Cast(NullLiteral.INSTANCE, StringType.INSTANCE)), "shape");
            LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(id, map), input);
            Expression lookup = new ElementAt(map.toSlot(), new StringLiteral("1"));
            Expression consumer = new MapContainsKey(map.toSlot(), lookup);
            LogicalSort<?> sort = new LogicalSort<>(ImmutableList.of(
                    new OrderKey(consumer, false, true), new OrderKey(id, true, false)), project);
            LogicalLimit<?> limit = new LogicalLimit<>(1, 0, LimitPhase.ORIGIN, sort);
            Type target = new MapType(Type.STRING, ScalarType.createGeometryType("OGC:CRS84"));
            LogicalPlan normalized = ConnectorSpatialWriteNormalizer.normalize(ImmutableList.of(
                    new Column("id", Type.INT), new Column("shape", target)), limit, new CTEContext());
            Assertions.assertEquals(DataType.fromCatalogType(target), normalized.getOutput().get(1).getDataType());
            LogicalLimit<?> rewrittenLimit = (LogicalLimit<?>) normalized.child(0);
            Assertions.assertEquals(limit.getLimit(), rewrittenLimit.getLimit());
            LogicalSort<?> rewrittenSort = (LogicalSort<?>) rewrittenLimit.child();
            Assertions.assertEquals(sort.getOrderKeys(), rewrittenSort.getOrderKeys());
            LogicalProject<?> rewrittenProducer = (LogicalProject<?>) rewrittenSort.child();
            Assertions.assertEquals(map.toSlot(), rewrittenProducer.getOutput().get(1));
            Assertions.assertEquals(map.getDataType(), rewrittenProducer.getOutput().get(1).getDataType());
            Assertions.assertSame(consumer, rewrittenSort.getOrderKeys().get(0).getExpr());
        }
    }

    @Test
    public void testOuterMapCastRetainsTheDynamicOrdinaryKeyConversion() {
        LogicalPlan input = row(new SlotReference("id", IntegerType.INSTANCE));
        SlotReference id = (SlotReference) input.getOutput().get(0);
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        Type target = new MapType(Type.STRING, geometry);
        CreateMap value = new CreateMap(id, new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE));
        DataType originalCast = DataType.fromCatalogType(new MapType(Type.STRING, Type.INT));
        LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(
                new Alias(new Cast(value, originalCast), "shape")), input);

        LogicalProject<?> normalized = (LogicalProject<?>) ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", target)), project, new CTEContext());

        Assertions.assertSame(input, normalized.child());
        Cast rewritten = (Cast) normalized.getProjects().get(0).child(0);
        Assertions.assertEquals(DataType.fromCatalogType(target), rewritten.getDataType());
        CreateMap constructor = (CreateMap) rewritten.child();
        Assertions.assertSame(id, constructor.child(0));
        Assertions.assertEquals(DataType.fromCatalogType(new MapType(Type.INT, geometry)), constructor.getDataType());
        Assertions.assertTrue(constructor.child(1).isNullLiteral());
    }

    @Test
    public void testNonconstantOrdinaryKeyAndSpatialValueRemainInProducer() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        LogicalPlan source = row(new CreateMap(new SlotReference("key", StringType.INSTANCE),
                new SlotReference("value", DataType.fromCatalogType(geometry))));
        Assertions.assertSame(source, ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", new MapType(Type.STRING, geometry))), source, new CTEContext()));
    }

    @Test
    public void testOuterJoinNullPaddingIsNotReplacedByAContainer() {
        Type geometry = ScalarType.createGeometryType("OGC:CRS84");
        LogicalPlan left = row(new StringLiteral("left"));
        LogicalPlan right = row(new Array(new Cast(NullLiteral.INSTANCE, IntegerType.INSTANCE)));
        LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN, left, right, new JoinReorderContext());
        LogicalPlan project = new LogicalProject<>(ImmutableList.of(join.getOutput().get(1)), join);
        Assertions.assertThrows(AnalysisException.class, () -> ConnectorSpatialWriteNormalizer.normalize(
                ImmutableList.of(new Column("shape", new ArrayType(geometry))), project, new CTEContext()));
    }
}
