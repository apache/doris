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

package org.apache.doris.nereids.types;

import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.parser.LogicalPlanBuilder;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.types.coercion.PrimitiveType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * Variant type in Nereids.
 * Why Variant is not complex type? Since it's nested structure is not pre-defined, then using
 * primitive type will be easy to handle meta info in FE.
 * Also, could predefine some fields of nested columns.
 * Example: VARIANT <`a.b`:INT, `a.c`:DATETIMEV2>
 *
 */
public class VariantType extends PrimitiveType {

    public static final VariantType INSTANCE = new VariantType(0);
    public static final VariantType COMPUTE_V2_INSTANCE = new VariantType(0, true);
    public static final int WIDTH = 24;

    public static final String UNSUPPORTED_ORDERING_COMPARISON_MESSAGE =
            "Variant does not support ordering/comparison, CAST to a concrete type first";

    private final int variantMaxSubcolumnsCount;

    private final boolean enableTypedPathsToSparse;

    private final int variantMaxSparseColumnStatisticsSize;

    private final List<VariantField> predefinedFields;
    private final int variantSparseHashShardCount;

    private final boolean enableVariantDocMode;
    private final long variantDocMaterializationMinRows;
    private final int variantDocShardCount;
    private final boolean enableNestedGroup;
    private final boolean computeV2;
    private final TVariantSerializeType variantSerializeType;

    /**
     * Creates a Variant type without predefined fields and only configures the max subcolumn limit.
     *
     * @param variantMaxSubcolumnsCount max number of subcolumns allowed (0 means unlimited)
     */
    public VariantType(int variantMaxSubcolumnsCount) {
        this(variantMaxSubcolumnsCount, false);
    }

    private VariantType(int variantMaxSubcolumnsCount, boolean computeV2) {
        this.variantMaxSubcolumnsCount = variantMaxSubcolumnsCount;
        this.predefinedFields = Lists.newArrayList();
        this.enableTypedPathsToSparse = false;
        this.variantMaxSparseColumnStatisticsSize = 10000;
        this.variantSparseHashShardCount = 0;
        this.enableVariantDocMode = false;
        this.variantDocMaterializationMinRows = 0L;
        this.variantDocShardCount = 0;
        this.enableNestedGroup = false;
        this.computeV2 = computeV2;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    /**
     *   Contains predefined fields like struct
     */
    public VariantType(List<VariantField> fields) {
        this.predefinedFields = ImmutableList.copyOf(Objects.requireNonNull(fields, "fields should not be null"));
        this.variantMaxSubcolumnsCount = 0;
        this.enableTypedPathsToSparse = false;
        this.variantMaxSparseColumnStatisticsSize = 10000;
        this.variantSparseHashShardCount = 0;
        this.enableVariantDocMode = false;
        this.variantDocMaterializationMinRows = 0L;
        this.variantDocShardCount = 0;
        this.enableNestedGroup = false;
        this.computeV2 = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    /**
     * Creates a Variant type with predefined fields and advanced optional properties.
     *
     * @param fields predefined variant path fields
     * @param variantMaxSubcolumnsCount max number of subcolumns allowed
     * @param enableTypedPathsToSparse whether typed paths should be materialized as sparse columns
     * @param variantMaxSparseColumnStatisticsSize upper bound of sparse path statistics entries
     * @param variantSparseHashShardCount hash buckets count when writing sparse shards
     * @param enableVariantDocMode whether to enable variant doc snapshot writing mode
     * @param variantDocMaterializationMinRows minimum rows to generate doc snapshot columns
     * @param variantDocShardCount shard count for variant doc snapshot columns
     * @param enableNestedGroup whether to enable nested group storage
     */
    public VariantType(List<VariantField> fields, int variantMaxSubcolumnsCount,
            boolean enableTypedPathsToSparse, int variantMaxSparseColumnStatisticsSize,
            int variantSparseHashShardCount, boolean enableVariantDocMode,
            long variantDocMaterializationMinRows, int variantDocShardCount,
            boolean enableNestedGroup) {
        this(fields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                enableVariantDocMode, variantDocMaterializationMinRows, variantDocShardCount,
                enableNestedGroup, false, TVariantSerializeType.V1);
    }

    /**
     * Creates a Variant type with predefined fields and an execution-only V2 marker.
     */
    public VariantType(List<VariantField> fields, int variantMaxSubcolumnsCount,
            boolean enableTypedPathsToSparse, int variantMaxSparseColumnStatisticsSize,
            int variantSparseHashShardCount, boolean enableVariantDocMode,
            long variantDocMaterializationMinRows, int variantDocShardCount,
            boolean enableNestedGroup, boolean computeV2) {
        this(fields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                enableVariantDocMode, variantDocMaterializationMinRows, variantDocShardCount,
                enableNestedGroup, computeV2, TVariantSerializeType.V1);
    }

    /**
     * Creates a Variant type with predefined fields and a storage serialize type.
     */
    public VariantType(List<VariantField> fields, int variantMaxSubcolumnsCount,
            boolean enableTypedPathsToSparse, int variantMaxSparseColumnStatisticsSize,
            int variantSparseHashShardCount, boolean enableVariantDocMode,
            long variantDocMaterializationMinRows, int variantDocShardCount,
            boolean enableNestedGroup, TVariantSerializeType variantSerializeType) {
        this(fields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                enableVariantDocMode, variantDocMaterializationMinRows, variantDocShardCount,
                enableNestedGroup, false, variantSerializeType);
    }

    /**
     * Creates a Variant type with predefined fields, compute-V2 marker, and storage serialize type.
     */
    public VariantType(List<VariantField> fields, int variantMaxSubcolumnsCount,
            boolean enableTypedPathsToSparse, int variantMaxSparseColumnStatisticsSize,
            int variantSparseHashShardCount, boolean enableVariantDocMode,
            long variantDocMaterializationMinRows, int variantDocShardCount,
            boolean enableNestedGroup, boolean computeV2, TVariantSerializeType variantSerializeType) {
        this.predefinedFields = ImmutableList.copyOf(Objects.requireNonNull(fields, "fields should not be null"));
        this.variantMaxSubcolumnsCount = variantMaxSubcolumnsCount;
        this.enableTypedPathsToSparse = enableTypedPathsToSparse;
        this.variantMaxSparseColumnStatisticsSize = variantMaxSparseColumnStatisticsSize;
        this.variantSparseHashShardCount = variantSparseHashShardCount;
        this.enableVariantDocMode = enableVariantDocMode;
        this.variantDocMaterializationMinRows = variantDocMaterializationMinRows;
        this.variantDocShardCount = variantDocShardCount;
        this.enableNestedGroup = enableNestedGroup;
        this.computeV2 = computeV2;
        this.variantSerializeType = variantSerializeType;
    }

    @Override
    public boolean isInjectiveCastTo(DataType target) {
        return target instanceof VariantType;
    }

    @Override
    public DataType conversion() {
        return new VariantType(predefinedFields.stream().map(VariantField::conversion)
                                .collect(Collectors.toList()), variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                                    variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                                    enableVariantDocMode, variantDocMaterializationMinRows,
                                    variantDocShardCount, enableNestedGroup, computeV2, variantSerializeType);
    }

    /** This type with the given serialize type, as a new instance. */
    public VariantType withSerializeType(TVariantSerializeType serializeType) {
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, computeV2, serializeType);
    }

    /**
     * This type as a new column of serialize type V1, which keeps the rules of the versions before the serialize
     * type: a nested group column has no other setting; a doc mode column has a subcolumn count of 0 and no
     * setting of the sparse column; a column without doc mode has a row threshold and a doc shard count of 0.
     */
    public VariantType asNewV1Column() {
        if (enableNestedGroup) {
            return new VariantType(predefinedFields, 0, false, 0, 0, false, 0L, 0, true, computeV2,
                    TVariantSerializeType.V1);
        }
        if (enableVariantDocMode) {
            return new VariantType(predefinedFields, 0, false, 0, 0, true, variantDocMaterializationMinRows,
                    variantDocShardCount, false, computeV2, TVariantSerializeType.V1);
        }
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, false, 0L, 0, false, computeV2,
                TVariantSerializeType.V1);
    }

    /** This type as a new column of the serialize type Config.enable_variant_v2 selects. */
    private VariantType asNewColumn() {
        TVariantSerializeType serializeType = LogicalPlanBuilder.defaultVariantSerializeType();
        return serializeType == TVariantSerializeType.V1 ? asNewV1Column() : withSerializeType(serializeType);
    }

    /**
     * Collects {@link Alias} definitions and {@link LogicalCTEConsumer} slot mappings across an
     * analyzed plan so output slots can be traced back to their defining expressions.
     */
    public static Map<ExprId, Expression> collectExprDefinitions(Plan analyzedPlan) {
        Map<ExprId, Expression> definitions = Maps.newHashMap();
        collectExprDefinitions(analyzedPlan, definitions);
        return definitions;
    }

    private static void collectExprDefinitions(Plan node, Map<ExprId, Expression> definitions) {
        for (Plan extra : node.extraPlans()) {
            collectExprDefinitions(extra, definitions);
        }
        for (Plan child : node.children()) {
            collectExprDefinitions(child, definitions);
        }
        if (node instanceof LogicalCTEConsumer) {
            ((LogicalCTEConsumer) node).getConsumerToProducerOutputMap()
                    .forEach((consumer, producer) -> definitions.putIfAbsent(consumer.getExprId(), producer));
        } else if (node instanceof PhysicalCTEConsumer) {
            ((PhysicalCTEConsumer) node).getProducerToConsumerSlotMap().entries()
                    .forEach(e -> definitions.putIfAbsent(e.getValue().getExprId(), e.getKey()));
        }
        for (Expression expr : node.getExpressions()) {
            if (expr instanceof Alias) {
                Alias alias = (Alias) expr;
                definitions.putIfAbsent(alias.getExprId(), alias.child());
            }
        }
    }

    /**
     * Resolves an analyzed query expression's type for a newly created CTAS, sync MV, or async MTMV column.
     *
     * <p>A direct whole-column reference to a managed table column keeps its storage layout (and its
     * V1/V2 serialize type when {@code keepManagedSerializeType} is true for MVs, whereas CTAS
     * assigns {@link LogicalPlanBuilder#defaultVariantSerializeType()} and strips source-table templates).
     * An explicit SQL {@code CAST(... AS VARIANT<...>)} preserves its declared properties and templates,
     * while every other VARIANT expression (window/aggregate outputs such as {@code first_value},
     * sub-paths, {@code parse_to_variant}, {@code coalesce}, {@code UNION}, external catalogs, TVFs)
     * uses fresh default storage properties (matching the expression's runtime layout under legacy
     * {@code ColumnVariant} execution where BE has no cross-layout VARIANT cast).
     */
    public static DataType resolveForNewColumn(Expression expr, @Nullable ConnectContext ctx,
            boolean keepManagedSerializeType) {
        return resolveForNewColumn(expr, ImmutableMap.of(), ctx, keepManagedSerializeType);
    }

    /** Resolves {@code expr} using pre-collected analyzed-plan alias/CTE definitions. */
    public static DataType resolveForNewColumn(Expression expr, Map<ExprId, Expression> exprDefinitions,
            @Nullable ConnectContext ctx, boolean keepManagedSerializeType) {
        DataType convertedType = expr.getDataType().conversion();
        if (!(convertedType instanceof VariantType)) {
            return convertedType;
        }
        Expression unwrapped = unwrapExpression(expr, exprDefinitions);
        VariantType unwrappedVariant = (VariantType) unwrapped.getDataType().conversion();
        boolean managedRootColumn = unwrapped instanceof SlotReference
                && ((SlotReference) unwrapped).getOriginalColumn().isPresent()
                && ((SlotReference) unwrapped).getSubPath().isEmpty()
                && ((SlotReference) unwrapped).getOriginalTable().filter(TableIf::isManagedTable).isPresent();
        if (managedRootColumn) {
            if (keepManagedSerializeType) {
                return unwrappedVariant;
            }
            return unwrappedVariant.withoutPredefinedFields().asNewColumn();
        }
        if (unwrapped instanceof Cast && ((Cast) unwrapped).isExplicitType()) {
            return unwrappedVariant.asNewColumn();
        }
        if (!Config.enable_variant_v2 && !unwrappedVariant.isExecutionV2()) {
            return LogicalPlanBuilder.defaultStorageVariantType(ctx,
                    unwrappedVariant.getVariantMaxSubcolumnsCount(),
                    unwrappedVariant.getEnableVariantDocMode());
        }
        return LogicalPlanBuilder.defaultStorageVariantType(ctx);
    }

    private static Expression unwrapExpression(Expression expr, Map<ExprId, Expression> exprDefinitions) {
        Expression unwrapped = expr;
        Set<ExprId> visited = Sets.newHashSet();
        while (true) {
            if (unwrapped instanceof Alias) {
                unwrapped = ((Alias) unwrapped).child();
            } else if (unwrapped instanceof SlotReference) {
                ExprId exprId = ((SlotReference) unwrapped).getExprId();
                Expression defined = exprDefinitions.get(exprId);
                if (defined != null && visited.add(exprId)) {
                    unwrapped = defined;
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        return unwrapped;
    }

    /**
     * Whether {@code expr} is a derived {@code VARIANT} output (such as a pruned sub-path, scalar/window/agg
     * function over {@code VARIANT}, or set-operation slot) that pre-4.2 could persist with an ancestor
     * column's template or {@code NestedGroup}, rather than a direct column projection or explicit {@code CAST}.
     */
    public static boolean isLegacyDerivedVariantOutput(Expression expr,
            Map<ExprId, Expression> exprDefinitions) {
        if (!(expr.getDataType().conversion() instanceof VariantType)) {
            return false;
        }
        Expression unwrapped = unwrapExpression(expr, exprDefinitions);
        if (unwrapped instanceof SlotReference) {
            SlotReference slot = (SlotReference) unwrapped;
            return !slot.getSubPath().isEmpty() || !slot.getOriginalColumn().isPresent();
        }
        if (unwrapped instanceof Cast && ((Cast) unwrapped).isExplicitType()) {
            return false;
        }
        return unwrapped.anyMatch(node -> node != unwrapped
                && node instanceof Expression
                && ((Expression) node).getDataType().conversion() instanceof VariantType);
    }

    /** CTAS infers values, not templates whose paths belong to the source table's storage namespace. */
    public VariantType withoutPredefinedFields() {
        return new VariantType(ImmutableList.of(), variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, computeV2,
                variantSerializeType);
    }

    @Override
    public Type toCatalogDataType() {
        org.apache.doris.catalog.VariantType type = new org.apache.doris.catalog.VariantType(predefinedFields.stream()
                .map(VariantField::toCatalogDataType)
                .collect(Collectors.toCollection(ArrayList::new)), variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                     variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                     variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, computeV2,
                     variantSerializeType);
        return type;
    }

    @Override
    public boolean acceptsType(DataType other) {
        return other instanceof VariantType;
    }

    @Override
    public boolean isAssignableFrom(DataType targetDataType) {
        // Any VariantType is assignable to any other VariantType,
        // regardless of property differences (maxSubcolumns, etc.)
        if (targetDataType instanceof VariantType) {
            return true;
        }
        return super.isAssignableFrom(targetDataType);
    }

    @Override
    public String toSql() {
        StringBuilder sb = new StringBuilder();
        sb.append("variant");
        sb.append("<");
        if (!predefinedFields.isEmpty()) {
            sb.append(predefinedFields.stream().map(VariantField::toSql).collect(Collectors.joining(",")));
            sb.append(",");
        }

        sb.append("PROPERTIES (");
        if (enableNestedGroup) {
            // A nested group column has no subcolumn or doc mode settings, the parser clears them.
            sb.append("\"variant_enable_nested_group\" = \"true\"");
        } else if (variantSerializeType != TVariantSerializeType.V2) {
            // A V1 column prints the properties of its mode only, as the versions before the serialize type did;
            // a V1 column refuses the properties of the other mode.
            appendV1Properties(sb);
        } else if (enableVariantDocMode) {
            sb.append("\"variant_enable_doc_mode\" = \"")
                                    .append(String.valueOf(enableVariantDocMode)).append("\"");
            sb.append(",");
            sb.append("\"variant_max_subcolumns_count\" = \"")
                                    .append(String.valueOf(variantMaxSubcolumnsCount)).append("\"");
        } else {
            sb.append("\"variant_max_subcolumns_count\" = \"")
                                    .append(String.valueOf(variantMaxSubcolumnsCount)).append("\"");
            sb.append(",");
            sb.append("\"variant_max_sparse_column_statistics_size\" = \"")
                                    .append(String.valueOf(variantMaxSparseColumnStatisticsSize))
                                    .append("\"");
        }
        if (!enableNestedGroup && variantSerializeType == TVariantSerializeType.V2) {
            sb.append(",");
            sb.append("\"variant_doc_materialization_min_rows\" = \"")
                                    .append(String.valueOf(variantDocMaterializationMinRows)).append("\"");
            sb.append(",");
            // The field of the column's mode holds the shard count. Output at least 1 for backward compatibility:
            // old data without the parameter defaults to 0.
            sb.append("\"variant_doc_hash_shard_count\" = \"")
                    .append(String.valueOf(effectiveShardCount())).append("\"");
        }
        sb.append(")>");
        return sb.toString();
    }

    private void appendV1Properties(StringBuilder sb) {
        if (enableVariantDocMode) {
            sb.append("\"variant_enable_doc_mode\" = \"true\"");
            sb.append(",");
            sb.append("\"variant_doc_materialization_min_rows\" = \"")
                    .append(String.valueOf(variantDocMaterializationMinRows)).append("\"");
            sb.append(",");
            sb.append("\"variant_doc_hash_shard_count\" = \"")
                    .append(String.valueOf(variantDocShardCount)).append("\"");
        } else {
            sb.append("\"variant_max_subcolumns_count\" = \"")
                    .append(String.valueOf(variantMaxSubcolumnsCount)).append("\"");
            sb.append(",");
            sb.append("\"variant_enable_typed_paths_to_sparse\" = \"")
                    .append(String.valueOf(enableTypedPathsToSparse)).append("\"");
            sb.append(",");
            sb.append("\"variant_max_sparse_column_statistics_size\" = \"")
                    .append(String.valueOf(variantMaxSparseColumnStatisticsSize)).append("\"");
            sb.append(",");
            // Output at least 1 for backward compatibility: old data without this parameter defaults to 0
            sb.append("\"variant_sparse_hash_shard_count\" = \"")
                    .append(String.valueOf(Math.max(1, variantSparseHashShardCount))).append("\"");
        }
    }

    private int effectiveShardCount() {
        if (enableNestedGroup) {
            return 0;
        }
        return Math.max(1, enableVariantDocMode ? variantDocShardCount : variantSparseHashShardCount);
    }

    private int effectiveMaxSparseColumnStatisticsSize() {
        if (enableNestedGroup || enableVariantDocMode) {
            return 0;
        }
        return variantMaxSparseColumnStatisticsSize;
    }

    private TVariantSerializeType effectiveSerializeType() {
        // the serialize type only changes what a max subcolumns count of 0 means
        return (variantMaxSubcolumnsCount != 0 || enableNestedGroup) ? null : variantSerializeType;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        VariantType other = (VariantType) o;
        return this.variantMaxSubcolumnsCount == other.variantMaxSubcolumnsCount
                    && this.enableTypedPathsToSparse == other.enableTypedPathsToSparse
                    && this.effectiveMaxSparseColumnStatisticsSize()
                            == other.effectiveMaxSparseColumnStatisticsSize()
                    && this.effectiveShardCount() == other.effectiveShardCount()
                    && this.enableVariantDocMode == other.enableVariantDocMode
                    && this.variantDocMaterializationMinRows == other.variantDocMaterializationMinRows
                    && this.enableNestedGroup == other.enableNestedGroup
                    && this.computeV2 == other.computeV2
                    && Objects.equals(predefinedFields, other.predefinedFields)
                    && this.effectiveSerializeType() == other.effectiveSerializeType();
    }

    @Override
    public boolean equalsForRecursiveCte(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        VariantType other = (VariantType) o;
        if (computeV2 != other.computeV2) {
            return false;
        }
        if (predefinedFields.size() != other.predefinedFields.size()) {
            return false;
        }
        for (int i = 0; i < predefinedFields.size(); ++i) {
            if (!predefinedFields.get(i).getDataType()
                    .equalsForRecursiveCte(other.predefinedFields.get(i).getDataType())) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                            effectiveMaxSparseColumnStatisticsSize(), effectiveShardCount(),
                            enableVariantDocMode, variantDocMaterializationMinRows,
                            enableNestedGroup, predefinedFields, computeV2, effectiveSerializeType());
    }

    @Override
    public int width() {
        return WIDTH;
    }

    @Override
    public String toString() {
        return toSql();
    }

    public List<VariantField> getPredefinedFields() {
        return predefinedFields;
    }

    /** Whether any declared storage path uses Decimal256, including array elements. */
    public boolean hasDecimal256Template() {
        return predefinedFields.stream().anyMatch(field -> containsDecimal256(field.getDataType()));
    }

    private static boolean containsDecimal256(DataType type) {
        while (type instanceof ArrayType) {
            type = ((ArrayType) type).getItemType();
        }
        return type instanceof DecimalV3Type
                && ((DecimalV3Type) type).getPrecision() > DecimalV3Type.MAX_DECIMAL128_PRECISION;
    }

    public int getVariantMaxSubcolumnsCount() {
        return variantMaxSubcolumnsCount;
    }

    public int getVariantMaxSparseColumnStatisticsSize() {
        return variantMaxSparseColumnStatisticsSize;
    }

    public int getVariantSparseHashShardCount() {
        return variantSparseHashShardCount;
    }

    public boolean getEnableVariantDocMode() {
        return enableVariantDocMode;
    }

    public long getvariantDocMaterializationMinRows() {
        return variantDocMaterializationMinRows;
    }

    public int getVariantDocShardCount() {
        return variantDocShardCount;
    }

    public boolean getEnableNestedGroup() {
        return enableNestedGroup;
    }

    public boolean isComputeV2() {
        return computeV2;
    }

    public TVariantSerializeType getVariantSerializeType() {
        return variantSerializeType;
    }

    /** Whether the type or any nested complex type contains Variant. */
    public static boolean containsVariant(DataType dataType) {
        if (dataType instanceof VariantType) {
            return true;
        } else if (dataType instanceof ArrayType) {
            return containsVariant(((ArrayType) dataType).getItemType());
        } else if (dataType instanceof MapType) {
            MapType mapType = (MapType) dataType;
            return containsVariant(mapType.getKeyType()) || containsVariant(mapType.getValueType());
        } else if (dataType instanceof StructType) {
            return ((StructType) dataType).getFields().stream()
                    .anyMatch(field -> containsVariant(field.getDataType()));
        }
        return false;
    }

    /** Whether this is a legacy Variant leaf rather than a V2 execution representation. */
    public static boolean isLegacyVariant(DataType dataType) {
        return dataType instanceof VariantType && !((VariantType) dataType).isExecutionV2();
    }

    /**
     * Whether the Variant V2 execution kernel can convert this source type.
     *
     * <p>This mirrors the BE {@code execute_to_variant} contract: encoded JSON, nested arrays,
     * V2 values, and the scalar types supported by the typed Variant representation. MAP, STRUCT,
     * TIMEV2 and DECIMAL256 are intentionally excluded until their BE conversions are implemented.</p>
     */
    public static boolean isSupportedComputeV2CastSource(DataType dataType) {
        if (dataType.isNullType() || dataType.isJsonType()) {
            return true;
        }
        if (dataType instanceof VariantType) {
            return ((VariantType) dataType).isExecutionV2();
        }
        if (dataType instanceof ArrayType) {
            return isSupportedComputeV2CastSource(((ArrayType) dataType).getItemType());
        }
        if (dataType instanceof DecimalV3Type) {
            return ((DecimalV3Type) dataType).getPrecision()
                    <= DecimalV3Type.MAX_DECIMAL128_PRECISION;
        }
        return dataType.isBooleanType()
                || dataType.isIntegralType()
                || dataType.isFloatLikeType()
                || dataType.isDecimalV2Type()
                || dataType.isDateLikeType()
                || dataType.isStringLikeType()
                || dataType.isIPType();
    }

    /** Selects the compute-only Variant representation in a possibly nested type. */
    public static DataType toComputeV2(DataType dataType) {
        if (dataType instanceof VariantType) {
            return COMPUTE_V2_INSTANCE;
        } else if (dataType instanceof ArrayType) {
            return ArrayType.of(toComputeV2(((ArrayType) dataType).getItemType()));
        } else if (dataType instanceof MapType) {
            MapType mapType = (MapType) dataType;
            return MapType.of(toComputeV2(mapType.getKeyType()), toComputeV2(mapType.getValueType()));
        } else if (dataType instanceof StructType) {
            return new StructType(((StructType) dataType).getFields().stream()
                    .map(field -> field.withDataType(toComputeV2(field.getDataType())))
                    .collect(Collectors.toList()));
        }
        return dataType;
    }

    public boolean isExecutionV2() {
        return Config.enable_variant_v2 || computeV2;
    }

    /** Whether two Variant values use an execution-compatible physical representation. */
    public boolean hasCommonExecutionTypeWith(VariantType other) {
        return (isExecutionV2() && other.isExecutionV2())
                || (!isExecutionV2() && !other.isExecutionV2() && legacyExecutionEquals(other));
    }

    // The fields the legacy execution compared before the serialize type: the storage settings it adds do not
    // tell two legacy Variant values apart, as they did not before.
    private boolean legacyExecutionEquals(VariantType other) {
        return variantMaxSubcolumnsCount == other.variantMaxSubcolumnsCount
                && enableTypedPathsToSparse == other.enableTypedPathsToSparse
                && enableVariantDocMode == other.enableVariantDocMode
                && variantDocMaterializationMinRows == other.variantDocMaterializationMinRows
                && computeV2 == other.computeV2
                && Objects.equals(predefinedFields, other.predefinedFields);
    }

    /** Whether a cast between two Variant types is safe for their execution representations. */
    public boolean isCastCompatibleWith(VariantType other) {
        return hasCommonExecutionTypeWith(other);
    }

    /** Returns this Variant type with the requested compute-only physical representation. */
    public VariantType withComputeV2(boolean enabled) {
        if (computeV2 == enabled) {
            return this;
        }
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, enabled,
                variantSerializeType);
    }

}
