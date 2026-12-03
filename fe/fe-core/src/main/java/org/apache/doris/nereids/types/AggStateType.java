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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.LegacyAggStateResultTypeResolver;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * AggStateType type in Nereids.
 */
public class AggStateType extends DataType {

    public static final int WIDTH = 16;

    private static final Map<String, String> aliasToName = ImmutableMap.<String, String>builder()
            .put("substr", "substring")
            .put("ifnull", "nvl")
            .put("rand", "random")
            .put("add_months", "months_add")
            .put("curdate", "current_date")
            .put("ucase", "upper")
            .put("lcase", "lower")
            .put("hll_raw_agg", "hll_union")
            .put("approx_count_distinct", "ndv")
            .put("any", "any_value")
            .put("char_length", "character_length")
            .put("stddev_pop", "stddev")
            .put("percentile_cont", "percentile")
            .put("var_pop", "variance")
            .put("variance_pop", "variance")
            .put("var_samp", "variance_samp")
            .put("hist", "histogram")
            .put("map_agg", "map_agg_v2")
            .put("window_funnel", "window_funnel_v2")
            .build();

    private final String functionName;
    private final List<DataType> subTypes;
    private final List<Boolean> subTypeNullables;
    private final boolean returnNullable;
    // Effective nested result type, or null for an unbound declaration.
    private final DataType resultType;
    // Legacy columns omit the result type in their catalog and wire representations.
    private final boolean resultTypeInferredFromLegacy;
    private final int beExecVersion;

    /**
     * Constructor for AggStateType
     * @param functionName     nested function's name
     * @param subTypes         nested function's argument list
     * @param subTypeNullables nested nested function's argument's nullable list
     * @param returnNullable nested function's return nullable
     */
    public AggStateType(String functionName, List<DataType> subTypes,
            List<Boolean> subTypeNullables, boolean returnNullable) {
        this(functionName, subTypes, subTypeNullables, returnNullable, null, getCurrentBeExecVersion());
    }

    /** Constructor retaining the producer's result signature. */
    public AggStateType(String functionName, List<DataType> subTypes,
            List<Boolean> subTypeNullables, boolean returnNullable, DataType resultType) {
        this(functionName, subTypes, subTypeNullables, returnNullable, resultType, getCurrentBeExecVersion());
    }

    /** Preserve the codec version when reconstructing a stored state type. */
    public AggStateType(String functionName, List<DataType> subTypes,
            List<Boolean> subTypeNullables, boolean returnNullable, int beExecVersion) {
        this(functionName, subTypes, subTypeNullables, returnNullable, null, beExecVersion);
    }

    public AggStateType(String functionName, List<DataType> subTypes,
            List<Boolean> subTypeNullables, boolean returnNullable, DataType resultType, int beExecVersion) {
        this(functionName, subTypes, subTypeNullables, returnNullable, resultType, false, beExecVersion);
    }

    private AggStateType(String functionName, List<DataType> subTypes, List<Boolean> subTypeNullables,
            boolean returnNullable, DataType resultType,
            boolean resultTypeInferredFromLegacy, int beExecVersion) {
        this.resultType = resultType;
        this.resultTypeInferredFromLegacy = resultTypeInferredFromLegacy;
        // be only supports lowercase function names
        Objects.requireNonNull(functionName, "functionName should not be null");
        functionName = functionName.toLowerCase(Locale.ROOT);
        this.functionName = aliasToName.getOrDefault(functionName, functionName);
        this.subTypes = ImmutableList.copyOf(Objects.requireNonNull(subTypes, "subTypes should not be null"));
        this.subTypeNullables = ImmutableList
                .copyOf(Objects.requireNonNull(subTypeNullables, "subTypeNullables should not be null"));
        Preconditions.checkState(subTypes.size() == subTypeNullables.size(),
                "AggStateType' subTypes.size()!=subTypeNullables.size()");
        this.returnNullable = returnNullable;
        this.beExecVersion = beExecVersion;
    }

    /** Record a declaration without binding functions. Resolve its result signature during analysis. */
    public static AggStateType declaration(String name, List<DataType> inputs,
            List<Boolean> nullables, boolean returnNullable) {
        return new AggStateType(name, inputs, nullables, returnNullable);
    }

    /** Resolve new declarations only; catalog types retain their saved signatures. */
    public AggStateType resolveDeclaration() {
        if (resultType != null) {
            return this;
        }
        List<DataType> inputs = subTypes.stream()
                .map(TypeCoercionUtils::resolveAggStateDeclarations)
                .collect(ImmutableList.toImmutableList());
        AggregateFunction nested = bindNestedAggregate(inputs);
        // SQL declarations can require implicit casts before their signature is saved.
        nested = (AggregateFunction) TypeCoercionUtils.implicitCastInputTypes(nested, nested.expectedInputTypes());
        return new AggStateType(functionName,
                nested.children().stream().map(Expression::getDataType).collect(Collectors.toList()),
                nested.children().stream().map(Expression::nullable).collect(Collectors.toList()),
                returnNullable, nested.getDataType(), beExecVersion);
    }

    static AggStateType fromCatalogAggState(org.apache.doris.catalog.AggStateType catalogType) {
        List<DataType> inputs = catalogType.getSubTypes().stream().map(DataType::fromCatalogType)
                .collect(Collectors.toList());
        if (catalogType.getResultType() != null) {
            return new AggStateType(catalogType.getFunctionName(), inputs, catalogType.getSubTypeNullables(),
                    catalogType.getResultIsNullable(), fromCatalogType(catalogType.getResultType()),
                    catalogType.getBeExecVersion());
        }
        AggStateType legacy = new AggStateType(catalogType.getFunctionName(), inputs,
                catalogType.getSubTypeNullables(), catalogType.getResultIsNullable(), catalogType.getBeExecVersion());
        DataType inferred = legacy.getResultType(legacy.bindNestedAggregate(inputs));
        return new AggStateType(legacy.functionName, inputs, legacy.subTypeNullables, legacy.returnNullable,
                inferred, true, catalogType.getBeExecVersion());
    }

    private AggregateFunction bindNestedAggregate(List<DataType> argumentTypes) {
        ImmutableList.Builder<Expression> arguments = ImmutableList.builderWithExpectedSize(subTypes.size());
        for (int i = 0; i < subTypes.size(); i++) {
            arguments.add(new SlotReference("input" + i, argumentTypes.get(i), subTypeNullables.get(i)));
        }
        List<Expression> inputs = arguments.build();
        FunctionBuilder builder = Env.getCurrentEnv().getFunctionRegistry()
                .findBuiltinAggregateBuilder(functionName, inputs);
        // Only types are available here. Constant arguments are validated when binding the producer.
        return (AggregateFunction) builder.build(functionName, inputs).first;
    }

    /** Effective result signature used for type comparison and aggregate-state consumers. */
    public DataType getResultType() {
        return resultType;
    }

    /** Resolve a legacy consumer without changing the stored state signature or session settings. */
    public DataType getResultType(AggregateFunction nested) {
        if (resultType != null) {
            return resultType;
        }
        if (nested instanceof LegacyAggStateResultTypeResolver) {
            return ((LegacyAggStateResultTypeResolver) nested).resolveLegacyAggStateResultType(subTypes.get(0));
        }
        return nested.getDataType();
    }

    /** Select the codec for a new type from the current statement's execution version. */
    public static int getCurrentBeExecVersion() {
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        if (statement != null && statement.hasBeExecVersion()) {
            // ADMIN can change Config after query options are fixed. For example,
            // a statement pinned to 21 must not create version-20 Bitmap states.
            return statement.getBeExecVersion();
        }
        // Parsing can precede query planning. Offline planning and commands without
        // a query also have no pinned version. Do not pin a statement from a type constructor.
        return Config.be_exec_version;
    }

    public List<DataType> getSubTypes() {
        return subTypes;
    }

    public List<Boolean> getSubTypeNullables() {
        return subTypeNullables;
    }

    public String getFunctionName() {
        return functionName;
    }

    public int getBeExecVersion() {
        return beExecVersion;
    }

    /** Keep the aggregate signature when choosing a producer's output codec. */
    public AggStateType withBeExecVersion(int version) {
        return new AggStateType(functionName, subTypes, subTypeNullables, returnNullable,
                resultType, resultTypeInferredFromLegacy, version);
    }

    /** Compare the aggregate signature, without asserting that its state bytes are compatible. */
    public boolean hasSameAggregateSignature(AggStateType other) {
        return functionName.equals(other.functionName)
                && subTypes.equals(other.subTypes)
                && subTypeNullables.equals(other.subTypeNullables)
                && returnNullable == other.returnNullable
                && Objects.equals(resultType, other.resultType);
    }

    /**
     * Select a common stored type for UNION and conditional expressions.
     * Use the same codec contract as explicit CAST, but never select an older version.
     * Do not select the older type: its Bitmap cast can discard the no-input distinction.
     * Use canCastStoredStateFrom for an explicit conversion to a sink type.
     */
    public boolean canUpgradeStoredStateFrom(AggStateType source) {
        // Equal outer versions can still contain different nested state versions.
        // For example, ANY_VALUE@21 can contain SUM@20 or SUM@21.
        return canReadStoredStateFrom(source, true, false);
    }

    /**
     * Convert a stored state between the known storage codecs, without changing its signature.
     * The BE reuses byte-compatible columns. For nullable BITMAP_INTERSECT, a cast from
     * version 21 to 19 or 20 converts the no-input marker to the legacy empty Bitmap.
     * That conversion uses the target codec's merge behavior. It is not a byte-only relabel.
     * Keep version-aware identity so the planner retains this CAST at the output boundary.
     */
    public boolean canCastStoredStateFrom(AggStateType source) {
        return canReadStoredStateFrom(source, false, true);
    }

    private boolean canReadStoredStateFrom(AggStateType source, boolean upgradeOnly,
            boolean allowBitmapMarkerConversion) {
        // SUM stores its numeric result without a versioned frame. Nullable SUM
        // adds the same validity byte in versions 8 through 21. For example, a
        // stored SUM(BIGINT NULL) at version 18 can be read at 21 and copied back.
        // Keep the proven 19..21 range for other functions. Some complex states
        // embed column frames: ANY_VALUE over a nonnullable SUM state embeds a
        // FixedLengthObject frame, which changes at version 10. Do not infer its
        // compatibility from SUM's bytes or from equal aggregate signatures.
        int minimumVersion = functionName.equals("sum") ? 8 : 19;
        if (source.beExecVersion < minimumVersion || beExecVersion < minimumVersion
                || source.beExecVersion > Config.UNIFIED_NULLABLE_AGGREGATION_MIN_BE_EXEC_VERSION
                || beExecVersion > Config.UNIFIED_NULLABLE_AGGREGATION_MIN_BE_EXEC_VERSION
                || (upgradeOnly && source.beExecVersion > beExecVersion)
                || !functionName.equals(source.functionName) || returnNullable != source.returnNullable
                || !subTypeNullables.equals(source.subTypeNullables) || subTypes.size() != source.subTypes.size()) {
            return false;
        }
        // The BE can rewrite a top-level Bitmap marker, but cannot find it inside
        // an opaque aggregate payload. Reject that nested downgrade. For example,
        // ANY_VALUE<BITMAP_INTERSECT@21> cannot be relabeled with an inner codec 20.
        if (!allowBitmapMarkerConversion && functionName.equals("bitmap_intersect")
                && subTypeNullables.contains(true)
                && source.beExecVersion >= Config.UNIFIED_NULLABLE_AGGREGATION_MIN_BE_EXEC_VERSION
                && beExecVersion < Config.UNIFIED_NULLABLE_AGGREGATION_MIN_BE_EXEC_VERSION) {
            return false;
        }
        for (int i = 0; i < subTypes.size(); ++i) {
            if (!canReuseNestedType(subTypes.get(i), source.subTypes.get(i), upgradeOnly)) {
                return false;
            }
        }
        return canReuseNestedType(resultType, source.resultType, upgradeOnly);
    }

    /** Compare embedded layouts. A metadata change must not require a payload conversion. */
    private static boolean canReuseNestedType(DataType target, DataType source, boolean upgradeOnly) {
        if (Objects.equals(target, source)) {
            return true;
        }
        if (target instanceof AggStateType && source instanceof AggStateType) {
            return ((AggStateType) target).canReadStoredStateFrom((AggStateType) source, upgradeOnly, false);
        }
        if (target instanceof ArrayType && source instanceof ArrayType) {
            return canReuseNestedType(((ArrayType) target).getItemType(),
                    ((ArrayType) source).getItemType(), upgradeOnly);
        }
        if (target instanceof MapType && source instanceof MapType) {
            MapType targetMap = (MapType) target;
            MapType sourceMap = (MapType) source;
            return canReuseNestedType(targetMap.getKeyType(), sourceMap.getKeyType(), upgradeOnly)
                    && canReuseNestedType(targetMap.getValueType(), sourceMap.getValueType(), upgradeOnly);
        }
        if (target instanceof StructType && source instanceof StructType) {
            List<StructField> targetFields = ((StructType) target).getFields();
            List<StructField> sourceFields = ((StructType) source).getFields();
            if (targetFields.size() != sourceFields.size()) {
                return false;
            }
            for (int i = 0; i < targetFields.size(); ++i) {
                StructField left = targetFields.get(i);
                StructField right = sourceFields.get(i);
                if (!left.getName().equals(right.getName()) || left.isNullable() != right.isNullable()
                        || !canReuseNestedType(left.getDataType(), right.getDataType(), upgradeOnly)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    @Override
    public Type toCatalogDataType() {
        List<Type> types = subTypes.stream().map(DataType::toCatalogDataType).collect(Collectors.toList());
        return new org.apache.doris.catalog.AggStateType(functionName, returnNullable, types, subTypeNullables,
                resultTypeInferredFromLegacy || resultType == null ? null : resultType.toCatalogDataType(),
                beExecVersion);
    }

    @Override
    public DataType conversion() {
        return new AggStateType(functionName,
                subTypes.stream().map(DataType::conversion).collect(Collectors.toList()),
                subTypeNullables, returnNullable,
                resultType == null ? null : resultType.conversion(), resultTypeInferredFromLegacy, beExecVersion);
    }

    @Override
    public boolean acceptsType(DataType other) {
        return other instanceof AggStateType;
    }

    @Override
    public String simpleString() {
        return "agg_state";
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof AggStateType)) {
            return false;
        }

        AggStateType rhs = (AggStateType) o;
        // Keep codec differences visible so the sink retains its target conversion.
        return beExecVersion == rhs.beExecVersion
                && returnNullable == rhs.returnNullable
                && Objects.equals(resultType, rhs.resultType)
                && functionName.equals(rhs.functionName)
                && subTypes.equals(rhs.subTypes)
                && subTypeNullables.equals(rhs.subTypeNullables);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), subTypes, subTypeNullables, functionName,
                resultType, returnNullable, beExecVersion);
    }

    @Override
    public int width() {
        return WIDTH;
    }

    @Override
    public String toSql() {
        return toCatalogDataType().toSql();
    }

    @Override
    public boolean allowsKeyUse(KeyUse keyUse) {
        return subTypes.stream().allMatch(subType -> subType.allowsKeyUse(keyUse));
    }

    @Override
    public Optional<Expression> zeroValue() {
        return Optional.empty();
    }
}
