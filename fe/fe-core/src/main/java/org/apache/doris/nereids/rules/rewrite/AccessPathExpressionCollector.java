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

import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.catalog.Column;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.rewrite.AccessPathExpressionCollector.CollectorContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference.ArrayItemSlot;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.SlotReference;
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
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayConcat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayCount;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayEnumerate;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayExists;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFilter;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFirst;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFirstIndex;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayFlatten;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayLast;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayLastIndex;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMatchAll;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMatchAny;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPopBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPopFront;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushBack;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayPushFront;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayRepeat;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayReverseSort;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayReverseSplit;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayShuffle;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySlice;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySort;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySortBy;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArraySplit;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayWithConstant;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayZip;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Cardinality;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DeduplicateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Length;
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
import org.apache.doris.nereids.trees.expressions.functions.scalar.TrimArray;
import org.apache.doris.nereids.trees.expressions.functions.window.FirstOrLastValue;
import org.apache.doris.nereids.trees.expressions.functions.window.Lag;
import org.apache.doris.nereids.trees.expressions.functions.window.Lead;
import org.apache.doris.nereids.trees.expressions.functions.window.NthValue;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.visitor.DefaultExpressionVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NestedColumnPrunable;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.Utils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * collect the access path, for example: `select element_at(s, 'data')` has access path: ['s', 'data']
 */
public class AccessPathExpressionCollector extends DefaultExpressionVisitor<Void, CollectorContext> {
    private StatementContext statementContext;
    private boolean bottomPredicate;
    private boolean skipMetaPath;
    private final boolean logicalOnly;
    private Multimap<Integer, CollectAccessPathResult> slotToAccessPaths;
    private LambdaScope scope = new LambdaScope(null);

    // A nested body can be reached again for a different output path. Retain
    // both the visited inputs and their demands on enclosing bindings. Sharing
    // across different parents would incorrectly reuse captured slot bindings.
    private static final class LambdaScope {
        private final LambdaScope parent;
        private final Map<Lambda, LambdaScope> children = new IdentityHashMap<>(2);
        private final Map<Expression, Set<CollectAccessPathResult>> visited = new IdentityHashMap<>(2);
        private final Map<ExprId, Set<CollectAccessPathResult>> requests = Maps.newLinkedHashMap();

        private LambdaScope(LambdaScope parent) {
            this.parent = parent;
        }

        private LambdaScope enter(Lambda lambda) {
            return children.computeIfAbsent(lambda, key -> {
                LambdaScope child = new LambdaScope(this);
                for (ArrayItemReference argument : key.getLambdaArguments()) {
                    child.requests.put(argument.getExprId(), new LinkedHashSet<>());
                }
                return child;
            });
        }
    }

    public AccessPathExpressionCollector(
            StatementContext statementContext, Multimap<Integer, CollectAccessPathResult> slotToAccessPaths,
            boolean bottomPredicate, boolean skipMetaPath) {
        this(statementContext, slotToAccessPaths, bottomPredicate, skipMetaPath, false);
    }

    AccessPathExpressionCollector(
            StatementContext statementContext, Multimap<Integer, CollectAccessPathResult> slotToAccessPaths,
            boolean bottomPredicate, boolean skipMetaPath, boolean logicalOnly) {
        this.logicalOnly = logicalOnly;
        this.statementContext = statementContext;
        this.slotToAccessPaths = slotToAccessPaths;
        this.bottomPredicate = bottomPredicate;
        this.skipMetaPath = skipMetaPath;
    }

    public void collect(Expression expression) {
        expression.accept(this, new CollectorContext(statementContext, bottomPredicate));
    }

    void collectProjected(Expression input, DataType outputType, CollectAccessPathResult access) {
        if (access.isUnused()) {
            collectUnused(input);
            return;
        }
        CollectorContext context = new CollectorContext(statementContext, access.isPredicate());
        context.type = access.getType();
        context.accessPathBuilder.addSuffix(access.getPath().subList(1, access.getPath().size()));
        collectAs(input, outputType, context);
    }

    void collectGeneratorCardinality(Expression input) {
        // Unused explode outputs (including position-only projections) need offsets.
        // Physical pruning still requires a readable element type.
        if (logicalOnly && (input.getDataType().isArrayType() || input.getDataType().isMapType())) {
            collectOffsets(input, new CollectorContext(statementContext, bottomPredicate));
        } else {
            collect(input);
        }
    }

    private void collectOffsets(Expression input, CollectorContext context) {
        context.accessPathBuilder.addSuffix(AccessPathInfo.ACCESS_OFFSET);
        context.setType(ColumnAccessPathType.META);
        normalizeMapArrayProducer(input).accept(this, context);
    }

    private Void continueCollectAccessPath(Expression expr, CollectorContext context) {
        return expr.accept(this, context);
    }

    private Expression collectWindowKeys(WindowExpression window) {
        // Frame selection is independent of which child of the returned row is observed.
        window.getPartitionKeys().forEach(this::collect);
        window.getOrderKeys().forEach(this::collect);
        return SessionVarGuardExpr.getSessionVarGuardChild(window.getFunction());
    }

    private static boolean copiesValue(Expression expr) {
        return expr instanceof AnyValue || expr instanceof FirstOrLastValue
                || expr instanceof NthValue || expr instanceof Lead || expr instanceof Lag
                || (expr instanceof MaxBy max && !max.isDistinct())
                || (expr instanceof MinBy min && !min.isDistinct());
    }

    private void collectUnused(Expression input) {
        if (input instanceof SlotReference) {
            // A copied element supplies neither offsets nor validity. A META marker
            // without a suffix distinguishes this from an unknown (full) projection.
            input.getInputSlots().forEach(slot -> slotToAccessPaths.put(slot.getExprId().asInt(),
                    new CollectAccessPathResult(List.of(slot.getName()), bottomPredicate, ColumnAccessPathType.META)));
        } else if (input instanceof WindowExpression window) {
            collectUnused(collectWindowKeys(window));
        } else if (copiesValue(input)) {
            collectUnused(input.child(0));
            if (input.arity() > 1) {
                collect(input.child(1));
            }
            if (input instanceof Lag || input instanceof Lead) {
                // A default is a second source for the discarded result, unlike the offset.
                collectUnused(input.child(2));
            }
        } else if (input instanceof NonNullable && input.child(0).nullable()) {
            // A discarded assertion can still fail on a null input.
            collect(new IsNull(input.child(0)));
        } else if (input instanceof Alias || input instanceof Nullable || input instanceof NonNullable
                || input instanceof SessionVarGuardExpr) {
            // Dotted access can retain a synthetic alias around the copied field.
            collectUnused(input.child(0));
        } else if (input instanceof Cast cast
                && (cast instanceof TryCast || !Cast.mayFailOnNonNullInput(
                        cast.child().getDataType(), cast.getDataType()))) {
            // TRY_CAST absorbs conversion errors only. Its child still runs
            // even when neither the value nor its null flag is observed.
            collectUnused(cast.child());
        } else if (input instanceof If conditional) {
            // An unused conditional still evaluates the predicate, but copies
            // of the chosen result do not require its historical payload.
            collect(conditional.getCondition());
            collectUnused(conditional.getTrueValue());
            collectUnused(conditional.getFalseValue());
        } else if (input instanceof CaseWhen branches) {
            branches.getValue().ifPresent(this::collect);
            for (WhenClause clause : branches.getWhenClauses()) {
                collect(clause.getOperand());
                collectUnused(clause.getResult());
            }
            branches.getDefaultValue().ifPresent(this::collectUnused);
        } else if (input instanceof Coalesce || input instanceof Nvl) {
            // Earlier arguments can determine whether later ones are evaluated.
            for (int i = 0; i < input.arity() - 1; i++) {
                collect(new IsNull(input.child(i)));
            }
            collectUnused(input.child(input.arity() - 1));
        } else if (input instanceof ElementAt) {
            collectUnused(input.child(0));
            // A missing key or index only makes the discarded result null. The index expression
            // still runs, so keep dependencies of computations that can throw.
            collectUnused(input.child(1));
        } else if (input instanceof CreateNamedStruct || input instanceof CreateStruct || input instanceof Array) {
            input.children().forEach(this::collectUnused);
        } else if (input.getDataType().isArrayType() || input.getDataType().isMapType()) {
            // Reuse shape collection for nested constructors. Repetition counts,
            // map keys and masks are evaluated even when the payload is discarded.
            collectOffsets(input, new CollectorContext(statementContext, bottomPredicate));
        } else {
            // Constructors still evaluate computations such as ASSERT_TRUE even
            // when nobody observes the resulting element.
            collectOnce(input, new CollectorContext(statementContext, bottomPredicate));
        }
    }

    // Constructor outputs add or remove nesting levels. Translate only the requested
    // suffix, but always consume masks, repetition counts and keys used for deduplication.
    private boolean collectConstructor(Expression expr, CollectorContext context) {
        List<String> path = context.accessPathBuilder.getPathList();
        boolean metadata = isRootContainerMetadata(context);
        if ((expr instanceof ArrayAgg agg && !agg.isDistinct())
                || (expr instanceof CollectList list && !list.isDistinct())) {
            // ARRAY_AGG preserves null rows. COLLECT_LIST skips them. DISTINCT compares full values.
            Expression value = expr.child(0);
            if (!metadata) {
                collectInput(value, suffix(context, 1));
            } else if (expr instanceof CollectList && value.nullable()) {
                collect(new IsNull(value));
            } else {
                collectUnused(value);
            }
            if (expr.arity() > 1) {
                collect(expr.child(1));
            }
        } else if (expr instanceof ArraySplit || expr instanceof ArrayReverseSplit) {
            collectInput(expr.child(0), metadata ? context : suffix(context, 1));
            expr.child(1).accept(this, context.fresh());
        } else if (expr instanceof ArrayZip) {
            boolean pairValidity = context.type == ColumnAccessPathType.META && path.size() == 2;
            for (int i = 0; i < expr.arity(); i++) {
                boolean otherField = path.size() >= 2
                        && !path.get(1).equals(StructField.DEFAULT_FIELD_NAME + (i + 1));
                if (metadata || pairValidity || otherField) {
                    collectOffsets(expr.child(i), context.fresh());
                } else {
                    CollectorContext input = suffix(context, 2);
                    input.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
                    expr.child(i).accept(this, input);
                }
            }
        } else if (expr instanceof ArrayFlatten) {
            CollectorContext input = copyContext(context);
            DataType type = expr.child(0).getDataType();
            while (type instanceof ArrayType array && array.getItemType().isArrayType()) {
                input.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
                type = array.getItemType();
            }
            collectInput(expr.child(0), input);
        } else if (expr instanceof Array || expr instanceof ArrayPushBack || expr instanceof ArrayPushFront
                || expr instanceof ArrayWithConstant || expr instanceof ArrayRepeat) {
            for (int i = 0; i < expr.arity(); i++) {
                if (i == 0 && (expr instanceof ArrayPushBack || expr instanceof ArrayPushFront)) {
                    collectBranch(expr, expr.child(i), context);
                } else if ((expr instanceof ArrayWithConstant && i == 0) || (expr instanceof ArrayRepeat && i == 1)) {
                    expr.child(i).accept(this, context.fresh());
                } else if (metadata) {
                    collectUnused(expr.child(i));
                } else {
                    collectAs(expr.child(i), ((ArrayType) expr.getDataType()).getItemType(), suffix(context, 1));
                }
            }
        } else if (expr instanceof CreateStruct || expr instanceof CreateNamedStruct) {
            int step = expr instanceof CreateNamedStruct ? 2 : 1;
            List<StructField> fields = ((StructType) expr.getDataType()).getFields();
            for (int i = 0; i < fields.size(); i++) {
                boolean selected = !metadata && (path.isEmpty() || fields.get(i).getName().equals(path.get(0)));
                Expression value = expr.child(step * (i + 1) - 1);
                if (selected) {
                    collectOnce(value, suffix(context, 1));
                } else {
                    collectUnused(value);
                }
            }
        } else if (expr instanceof MapFromArrays || expr instanceof CreateMap
                || expr instanceof MapFromEntries || expr instanceof DeduplicateMap
                || (expr instanceof MapAggV2 agg && !agg.isDistinct())) {
            // Ordinary MAP_AGG deduplicates by key alone. DISTINCT also compares values.
            collectMapConstructor(expr, context);
        } else {
            return false;
        }
        return true;
    }

    private void collectMapConstructor(Expression expr, CollectorContext context) {
        List<String> path = context.accessPathBuilder.getPathList();
        boolean keysOnly = isRootContainerMetadata(context)
                || (!path.isEmpty() && AccessPathInfo.ACCESS_MAP_KEYS.equals(path.get(0)));
        if (expr instanceof DeduplicateMap) {
            CollectorContext input = keysOnly ? context.fresh() : suffix(context, 1);
            input.accessPathBuilder.addPrefix(keysOnly ? AccessPathInfo.ACCESS_MAP_KEYS : AccessPathInfo.ACCESS_ALL);
            expr.child(0).accept(this, input);
        } else if (expr instanceof MapFromEntries) {
            Expression entries = expr.child(0);
            if (entries.getDataType() instanceof ArrayType array && array.getItemType() instanceof StructType pair) {
                // Every entry's key and parent validity affect which entries survive.
                for (int i = 0; i < (keysOnly ? 1 : 2); i++) {
                    CollectorContext input = i == 0 ? context.fresh() : suffix(context, 1);
                    input.accessPathBuilder.addPrefix(pair.getFields().get(i).getName());
                    input.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
                    // Both paths evaluate computed children. A nested entry
                    // must expand each demand only once in this binding scope.
                    collectOnce(entries, input);
                }
            } else {
                entries.accept(this, context.fresh());
            }
        } else {
            DataType valueType = ((MapType) expr.getDataType()).getValueType();
            for (int i = 0; i < expr.arity(); i += 2) {
                expr.child(i).accept(this, context.fresh());
                Expression values = expr.child(i + 1);
                if (expr instanceof MapFromArrays) {
                    if (keysOnly) {
                        collectOffsets(values, context.fresh());
                    } else {
                        CollectorContext input = suffix(context, 1);
                        input.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
                        values.accept(this, input);
                    }
                } else if (keysOnly) {
                    collectUnused(values);
                } else {
                    collectAs(values, valueType, suffix(context, 1));
                }
            }
        }
    }

    private static CollectorContext suffix(CollectorContext context, int skip) {
        CollectorContext input = context.fresh();
        List<String> path = context.accessPathBuilder.getPathList();
        if (path.size() > skip) {
            input.accessPathBuilder.addSuffix(path.subList(skip, path.size()));
            input.type = context.type;
        }
        return input;
    }

    private void collectInput(Expression input, CollectorContext context) {
        (isRootContainerMetadata(context) ? normalizeMapArrayProducer(input) : input).accept(this, context);
    }

    private void collectBranch(Expression result, Expression input, CollectorContext context) {
        if (logicalOnly && !context.accessPathBuilder.isEmpty()
                && input.getDataType() instanceof NestedColumnPrunable) {
            collectAs(input, result.getDataType(), copyContext(context));
        } else {
            input.accept(this, copyContext(context));
        }
    }

    private void collectAs(Expression input, DataType resultType, CollectorContext context) {
        // Conditional expressions and UNION ALL match struct fields by position. Each
        // input can keep its own field names even when no explicit CAST remains.
        if (!context.accessPathBuilder.isEmpty() && input.getDataType() instanceof NestedColumnPrunable
                && !input.getDataType().equals(resultType)) {
            context = translatePath(input.getDataType(), resultType, context);
        }
        collectInput(input, context);
    }

    private CollectorContext translatePath(DataType source, DataType result, CollectorContext context) {
        if (!(result instanceof NestedColumnPrunable)
                || (!logicalOnly && incompatibleCast(source, result, CastCheck.PHYSICAL))) {
            return context.fresh();
        }
        CollectorContext translated = copyContext(context);
        List<String> path = translated.accessPathBuilder.accessPath;
        boolean metadata = context.type == ColumnAccessPathType.META;
        int end = metadata ? path.size() - 1 : path.size();
        for (int i = 0; i < end; i++) {
            if (source instanceof StructType struct && result instanceof StructType target) {
                StructField selected = target.getField(path.get(i));
                int ordinal = selected == null ? -1 : target.getFields().indexOf(selected);
                if (ordinal < 0 || ordinal >= struct.getFields().size()) {
                    return context.fresh();
                }
                StructField field = struct.getFields().get(ordinal);
                path.set(i, field.getName());
                source = field.getDataType();
                result = target.getFields().get(ordinal).getDataType();
            } else if (source instanceof ArrayType array && result instanceof ArrayType target) {
                source = array.getItemType();
                result = target.getItemType();
            } else if (source instanceof MapType map && result instanceof MapType target) {
                // A lookup (*) consumes all keys but follows the remaining path on values.
                // A key conversion can collapse entries even when only values are requested.
                boolean keys = AccessPathInfo.ACCESS_MAP_KEYS.equals(path.get(i));
                if (incompatibleMapKey(map, target, logicalOnly)) {
                    if (!logicalOnly || Cast.mayFailOnNonNullInput(map, target)) {
                        return context.fresh();
                    }
                    if (keys) {
                        path.subList(i + 1, path.size()).clear();
                        translated.setType(ColumnAccessPathType.DATA);
                        return translated;
                    }
                    // Values surviving duplicate keys still need the whole key, but only the
                    // requested value path. A lookup already expresses exactly that dependency.
                    path.set(i, AccessPathInfo.ACCESS_ALL);
                }
                source = keys ? map.getKeyType() : map.getValueType();
                result = keys ? target.getKeyType() : target.getValueType();
            } else {
                return context.fresh();
            }
        }
        if (logicalOnly && metadata && source instanceof MapType map && result instanceof MapType target
                && incompatibleMapKey(map, target, true) && !Cast.mayFailOnNonNullInput(map, target)) {
            // A non-injective cast can collapse entries. Offsets alone cannot determine the new size.
            path.set(end, AccessPathInfo.ACCESS_MAP_KEYS);
            translated.setType(ColumnAccessPathType.DATA);
            return translated;
        }
        if (metadata && !source.equals(result)
                && (!logicalOnly || incompatibleCast(source, result, CastCheck.METADATA))) {
            return context.fresh();
        }
        return translated;
    }

    @Override
    public Void visit(Expression expr, CollectorContext context) {
        if (logicalOnly && expr instanceof WindowExpression window) {
            return collectWindowKeys(window).accept(this, context);
        }
        if (logicalOnly && (expr instanceof Nullable || expr instanceof NonNullable
                || expr instanceof SessionVarGuardExpr)) {
            // Nullability wrappers preserve nested offsets and the selected child.
            collectInput(expr.child(0), context);
            return null;
        }
        if (logicalOnly && copiesValue(expr)) {
            // The selected input supplies the result. Ordering keys, offsets and ignore-null
            // arguments are independent, while a LEAD/LAG default supplies the same result path.
            collectBranch(expr, expr.child(0), context);
            if (expr.arity() > 1) {
                collect(expr.child(1));
            }
            if (expr instanceof Lead || expr instanceof Lag) {
                collectBranch(expr, expr.child(2), context);
            }
            return null;
        }
        if (logicalOnly && !context.accessPathBuilder.isEmpty() && collectConstructor(expr, context)) {
            return null;
        }
        // Indices depend only on the input offsets, even when their values are projected.
        if (logicalOnly && expr instanceof ArrayEnumerate) {
            collectOffsets(expr.child(0), new CollectorContext(context.statementContext, context.bottomFilter));
            return null;
        }
        if (logicalOnly && (expr instanceof Coalesce || expr instanceof Nvl || expr instanceof ArrayConcat)) {
            for (Expression child : expr.children()) {
                collectBranch(expr, child, context);
            }
            return null;
        }
        if (logicalOnly && expr instanceof CaseWhen branches) {
            branches.getValue().ifPresent(value -> value.accept(this,
                    new CollectorContext(context.statementContext, context.bottomFilter)));
            for (WhenClause clause : branches.getWhenClauses()) {
                clause.getOperand().accept(this, new CollectorContext(context.statementContext, context.bottomFilter));
                collectBranch(expr, clause.getResult(), context);
            }
            branches.getDefaultValue().ifPresent(value -> collectBranch(expr, value, context));
            return null;
        }
        // Ordinary sorts preserve offsets and parent validity. Observing even one sorted element
        // still requires the full ordering input. Lambda comparators have their own visitor.
        if (logicalOnly && isRootContainerMetadata(context)
                && (expr instanceof ArraySort || expr instanceof ArrayReverseSort)) {
            collectInput(expr.child(0), context);
            return null;
        }
        // These operators copy whole elements without inspecting them. Masks, sort keys
        // and bounds still need their own paths, independently of the consumer.
        if (logicalOnly && (expr instanceof ArrayFilter || expr instanceof MapFilter
                || expr instanceof ArraySlice || expr instanceof ArraySortBy
                || expr instanceof ArrayPopBack || expr instanceof ArrayPopFront || expr instanceof ArrayShuffle
                || expr instanceof TrimArray
                || (expr instanceof Reverse && expr.child(0).getDataType().isArrayType()))) {
            Expression input = expr.child(0);
            if (context.type == ColumnAccessPathType.META && context.accessPathBuilder.getPathList().size() == 1) {
                input = normalizeMapArrayProducer(input);
            }
            input.accept(this, context);
            for (int i = 1; i < expr.arity(); i++) {
                expr.child(i).accept(this, new CollectorContext(context.statementContext, context.bottomFilter));
            }
            return null;
        }
        // COUNT needs only validity, even when a subscript is inlined instead of projected.
        if (logicalOnly && expr instanceof Count count && !count.isDistinct() && count.arity() == 1
                && count.child(0).nullable()) {
            return visitIsNull(new IsNull(count.child(0)), context);
        }
        for (Expression child : expr.children()) {
            child.accept(this, new CollectorContext(context.statementContext, context.bottomFilter));
        }
        return null;
    }

    @Override
    public Void visitSlotReference(SlotReference slotReference, CollectorContext context) {
        DataType dataType = slotReference.getDataType();
        if (dataType instanceof VariantType
                && (slotReference.hasSubColPath() || !context.accessPathBuilder.isEmpty())) {
            List<String> path = new ArrayList<>();
            path.add(slotReference.getName());
            if (slotReference.hasSubColPath()) {
                path.addAll(slotReference.getSubPath());
            }
            List<String> builderPath = context.accessPathBuilder.getPathList();
            ColumnAccessPathType pathType = context.type;
            if (pathType == ColumnAccessPathType.META) {
                // Variant readers do not support metadata-only access paths. Drop the synthetic
                // NULL/OFFSET component and read the referenced variant path as ordinary data.
                builderPath = new ArrayList<>(builderPath.subList(0, builderPath.size() - 1));
                pathType = ColumnAccessPathType.DATA;
            }
            path.addAll(builderPath);
            int slotId = slotReference.getExprId().asInt();
            slotToAccessPaths.put(slotId, new CollectAccessPathResult(path, context.bottomFilter, pathType));
            return null;
        }
        if (dataType instanceof VariantType) {
            // A root Variant consumer must dominate any predicate-only leaf path. Otherwise the
            // scanner can legally project a shredded leaf that cannot serve the root expression.
            int slotId = slotReference.getExprId().asInt();
            slotToAccessPaths.put(slotId, new CollectAccessPathResult(
                    ImmutableList.of(slotReference.getName()),
                    context.bottomFilter, ColumnAccessPathType.DATA));
            return null;
        }
        if (dataType instanceof NestedColumnPrunable) {
            // A META path ending in NULL directly on the slot means "read the slot's null map".
            // Check the physical column's nullability (via getOriginalColumn), NOT the slot's
            // nullability which may be synthetic (e.g. from outer join). If the physical column
            // has no null map or is unknown, suppress this path.
            // Logical paths must survive synthetic UNION slots until mapped to their inputs.
            // (Field-level null paths like [s, field, NULL] were already validated upstream.)
            if (context.type == ColumnAccessPathType.META
                    && isUnderIsNull(context.accessPathBuilder.accessPath)
                    && !logicalOnly && !hasPhysicalNullMap(slotReference)) {
                return null;
            }
            context.accessPathBuilder.addPrefix(slotReference.getName().toLowerCase(Locale.ROOT));
            ImmutableList<String> path = Utils.fastToImmutableList(context.accessPathBuilder.accessPath);
            int slotId = slotReference.getExprId().asInt();
            slotToAccessPaths.put(slotId, new CollectAccessPathResult(path, context.bottomFilter, context.type));
            return null;
        }
        if (dataType.isStringLikeType()) {
            int slotId = slotReference.getExprId().asInt();
            if (!context.accessPathBuilder.isEmpty()) {
                // Accessed via an offset-only function (e.g. length()) or null-check (IS NULL).
                // Builder already has "OFFSET"/"NULL" at the tail; add the column name as prefix.
                // For META NULL paths, suppress when the physical column has no null map.
                if (context.type == ColumnAccessPathType.META
                        && isUnderIsNull(context.accessPathBuilder.accessPath)
                        && !logicalOnly && !hasPhysicalNullMap(slotReference)) {
                    return null;
                }
                context.accessPathBuilder.addPrefix(slotReference.getName());
                ImmutableList<String> path = ImmutableList.copyOf(context.accessPathBuilder.accessPath);
                slotToAccessPaths.put(slotId,
                        new CollectAccessPathResult(path, context.bottomFilter, context.type));
            } else {
                // Direct access to the string column → record a DATA path so that any
                // concurrent offset-only path for the same slot is suppressed.
                List<String> path = ImmutableList.of(slotReference.getName());
                slotToAccessPaths.put(slotId,
                        new CollectAccessPathResult(path, context.bottomFilter, ColumnAccessPathType.DATA));
            }
            return null;
        }
        // For any other nullable column type (e.g. INT, BIGINT) accessed via IS NULL / IS NOT NULL:
        // record the [col_name, NULL] path so NestedColumnPruning can emit null-only access paths.
        // Skip NestedColumnPrunable types (already handled above) and string types (handled above).
        // Check getOriginalColumn() rather than slotReference.nullable(): the latter may be
        // inflated by outer join, while the former reflects the physical column's null map.
        // Only NULL paths need the null-map check; OFFSET paths don't depend on nullability.
        if (!(dataType instanceof NestedColumnPrunable) && !dataType.isStringLikeType()
                && isUnderIsNull(context.accessPathBuilder.accessPath)
                && (logicalOnly || hasPhysicalNullMap(slotReference))) {
            context.accessPathBuilder.addPrefix(slotReference.getName());
            ImmutableList<String> path = ImmutableList.copyOf(context.accessPathBuilder.accessPath);
            int slotId = slotReference.getExprId().asInt();
            slotToAccessPaths.put(slotId,
                    new CollectAccessPathResult(path, context.bottomFilter, context.type));
        }
        // For any other nullable column type accessed directly (not via IS NULL / length / etc.):
        // record a [col_name] full-access path. When the same column also has a META NULL
        // path (e.g. from IS NULL), both paths are sent to BE. The presence of a DATA path
        // signals that full column data is needed, preventing the BE from entering
        // NULL_MAP_ONLY mode which would read only the null bitmap.
        if (!(dataType instanceof NestedColumnPrunable) && !dataType.isStringLikeType()
                && !(dataType instanceof VariantType)
                && context.accessPathBuilder.isEmpty() && (logicalOnly || slotReference.nullable())) {
            int slotId = slotReference.getExprId().asInt();
            slotToAccessPaths.put(slotId,
                    new CollectAccessPathResult(
                            ImmutableList.of(slotReference.getName()),
                            context.bottomFilter, ColumnAccessPathType.DATA));
        }
        return null;
    }

    @Override
    public Void visitLength(Length length, CollectorContext context) {
        Expression arg = length.child(0);
        // length() only needs the offset array, not the chars data.
        // Add ACCESS_STRING_OFFSET as a suffix so the path builder accumulates
        // e.g. ["str_col", "OFFSET"] or ["c_struct", "f3", "OFFSET"].
        //
        // CHAR is excluded: CHAR(N) is stored padded to N bytes per row (see BE
        // StorageLayout<CHAR>::pad_column), so the per-row length
        // information available without reading the chars buffer is the padded
        // length (always N), not the logical post-trim length expected by
        // length(). There is no way to recover the logical length from offsets
        // alone — the chars buffer must be scanned with strnlen() (BE
        // shrink_padding_chars). Falling through to the default visit causes
        // length() to read the column normally, which is correct.
        // NOTE: arg.getDataType() is the resolved type at the leaf of any
        // chained access (struct field, map subscript, array index), so this
        // single check covers nested CHAR cases too.
        if (arg.getDataType().isStringLikeType() && !arg.getDataType().isCharType()
                && context.accessPathBuilder.isEmpty()) {
            if (skipMetaPath) {
                return arg.accept(this,
                        new CollectorContext(context.statementContext, false));
            }
            CollectorContext offsetContext =
                    new CollectorContext(context.statementContext, context.bottomFilter);
            offsetContext.accessPathBuilder.addSuffix(AccessPathInfo.ACCESS_OFFSET);
            offsetContext.setType(ColumnAccessPathType.META);
            return arg.accept(this, offsetContext);
        }
        // fall through to default (recurse into children with fresh contexts)
        return visit(length, context);
    }

    @Override
    public Void visitMapSize(MapSize mapSize, CollectorContext context) {
        Expression arg = mapSize.child();
        DataType argType = arg.getDataType();
        if (argType.isMapType() && (logicalOnly || context.accessPathBuilder.isEmpty())) {
            if (skipMetaPath) {
                return arg.accept(this,
                        new CollectorContext(context.statementContext, false));
            }
            CollectorContext offsetContext =
                    new CollectorContext(context.statementContext, context.bottomFilter);
            offsetContext.accessPathBuilder.addSuffix(AccessPathInfo.ACCESS_OFFSET);
            offsetContext.setType(ColumnAccessPathType.META);
            return arg.accept(this, offsetContext);
        }
        return visit(mapSize, context);
    }

    @Override
    public Void visitCardinality(Cardinality cardinality, CollectorContext context) {
        Expression arg = cardinality.child(0);
        // cardinality(arr) / cardinality(map) only needs the offset array, not element data.
        // Arrays and maps share the same offset-array + data storage layout as strings on the BE.
        DataType argType = arg.getDataType();
        // An outer null test (including COUNT) consumes the scalar result, never the elements.
        if ((argType.isArrayType() || argType.isMapType()) && (logicalOnly || context.accessPathBuilder.isEmpty())) {
            if (skipMetaPath) {
                return arg.accept(this,
                        new CollectorContext(context.statementContext, false));
            }
            CollectorContext offsetContext =
                    new CollectorContext(context.statementContext, context.bottomFilter);
            offsetContext.accessPathBuilder.addSuffix(AccessPathInfo.ACCESS_OFFSET);
            offsetContext.setType(ColumnAccessPathType.META);
            // cardinality(map_keys(m)) == cardinality(m) == cardinality(map_values(m)):
            // all three count map entries, so emit the same [map_col, OFFSET] path.
            Expression effectiveArg = normalizeMapArrayProducer(arg);
            return effectiveArg.accept(this, offsetContext);
        }
        // fall through to default
        return visit(cardinality, context);
    }

    /**
     * map_keys / map_values produce an array whose container shape (length and nullness) is the
     * map's own: their metadata requirement belongs to the map column, not to the KEYS / VALUES
     * sub-column, which has no offsets of its own (the BE rejects e.g. `m.VALUES.OFFSET` when the
     * value is a struct). Returns the map expression for such an array producer, the expression
     * itself otherwise.
     */
    private static Expression normalizeMapArrayProducer(Expression expression) {
        return (expression instanceof MapKeys || expression instanceof MapValues)
                ? expression.child(0) : expression;
    }

    @Override
    public Void visitArrayItemSlot(ArrayItemSlot arrayItemSlot, CollectorContext context) {
        for (LambdaScope current = scope; current != null; current = current.parent) {
            Set<CollectAccessPathResult> paths = current.requests.get(arrayItemSlot.getExprId());
            if (paths != null) {
                paths.add(context.snapshot());
                break;
            }
        }
        return null;
    }

    @Override
    public Void visitAlias(Alias alias, CollectorContext context) {
        return alias.child(0).accept(this, context);
    }

    @Override
    public Void visitCast(Cast cast, CollectorContext context) {
        if (!context.accessPathBuilder.isEmpty() && cast.child().getDataType() instanceof NestedColumnPrunable) {
            return cast.child().accept(this, translatePath(cast.child().getDataType(), cast.getDataType(), context));
        }
        return cast.child().accept(this, context.fresh());
    }

    @Override
    public Void visitTryCast(TryCast tryCast, CollectorContext context) {
        // Only total casts can translate logical demands without consulting every sibling.
        // Physical pruning still keeps the complete TRY_CAST input and target.
        if (logicalOnly && !Cast.mayFailOnNonNullInput(tryCast.child().getDataType(), tryCast.getDataType())) {
            return visitCast(tryCast, context);
        }
        // TRY_CAST semantics cover the WHOLE value: for a composite type any element
        // conversion failure makes the entire cast NULL. Narrowing the read/type down to
        // only the fields an outer expression accesses would drop the conversion attempts
        // of the other fields and silently change the result (e.g. element_at(try_cast(s as
        // struct<a:int,b:int>), 'a') must still yield NULL when only field b is unparsable,
        // even though field a alone converts fine). Plain Cast over nested types is pruned
        // field-by-field on purpose. For fallible TRY_CAST read the whole child value and keep
        // the cast identity and target type intact.
        return tryCast.child(0).accept(this,
                new CollectorContext(context.statementContext, context.bottomFilter)
        );
    }

    // array element at
    @Override
    public Void visitElementAt(ElementAt elementAt, CollectorContext context) {
        List<Expression> arguments = elementAt.getArguments();
        Expression first = arguments.get(0);
        if (first.getDataType().isArrayType() || first.getDataType().isMapType()) {
            context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
            continueCollectAccessPath(first, context);

            for (int i = 1; i < arguments.size(); i++) {
                // Dispatch every index/key expression with a fresh context. For example, in
                // element_at(a, i), generic visit(i, context) treats a leaf lambda slot as having
                // no children and skips visitArrayItemSlot, so the bound index array loses its payload.
                arguments.get(i).accept(this,
                        new CollectorContext(context.statementContext, context.bottomFilter));
            }
            return null;
        } else if (first.getDataType().isVariantType() && arguments.size() >= 2
                && arguments.get(1).isLiteral()) {
            Expression keyExpr = arguments.get(1);
            DataType keyType = keyExpr.getDataType();
            if (keyType.isIntegerLikeType()) {
                String key = String.valueOf(((Number) ((Literal) keyExpr).getValue()).intValue());
                context.accessPathBuilder.addPrefix(key);
                return continueCollectAccessPath(first, context);
            } else if (keyType.isStringLikeType()) {
                context.accessPathBuilder.addPrefix(((Literal) keyExpr).getStringValue());
                return continueCollectAccessPath(first, context);
            }
            return visit(elementAt, context);
        } else if (first.getDataType().isStructType()) {
            // struct field access (formerly struct_element): collect the selected field as the path
            Expression fieldName = arguments.get(1);
            // Without ordinal normalization the literal survives type replacement.
            // Dropping a preceding sibling would silently shift its physical index.
            if (!logicalOnly && fieldName instanceof IntegerLikeLiteral ordinal
                    && ordinal.getBigDecimalValue().compareTo(java.math.BigDecimal.ONE) > 0) {
                return first.accept(this, context.fresh());
            }
            StructField field = resolveStructField((StructType) first.getDataType(), fieldName);
            if (field != null) {
                // Only emit META [s, field, NULL] when the selected field itself is nullable.
                if (context.type == ColumnAccessPathType.META
                        && isUnderIsNull(context.accessPathBuilder.getPathList())) {
                    // A required field can still inherit NULL from its parent. Only physical
                    // pruning needs a data path to keep the field in the materialized type.
                    if (!logicalOnly && !field.isNullable()) {
                        // Non-nullable leaf: no META NULL path for the field is needed.
                        // However the field must still appear in the type so pruneDataType
                        // preserves it — the filter expression still references
                        // element_at(s, 'f') IS NULL and won't be rewritten to s IS NULL.
                        // Fall through with a fresh DATA context to emit [s, f] DATA.
                        context = new CollectorContext(
                                context.statementContext, context.bottomFilter);
                    }
                    // Nullable leaf: fall through to add field prefix → META [s, field, NULL]
                }

                context.accessPathBuilder.addPrefix(field.getName());
                return continueCollectAccessPath(first, context);
            }
            return visit(elementAt, context);
        } else if (first.getDataType().isFileType()) {
            // Analysis restricts FILE selectors to constant public field names. Physical FILE
            // children stay in their canonical positions even when only one path is requested.
            context.accessPathBuilder.addPrefix(
                    ((Literal) arguments.get(1)).getStringValue().toLowerCase(Locale.ROOT));
            return continueCollectAccessPath(first, context);
        } else {
            return visit(elementAt, context);
        }
    }

    @Override
    public Void visitMapKeys(MapKeys mapKeys, CollectorContext context) {
        LinkedList<String> suffixPath = context.accessPathBuilder.accessPath;
        if (isUnderIsNull(suffixPath)) {
            // map_keys(nullable_map) returns a NULL array only when the parent map is NULL.
            // The NULL suffix therefore belongs to the map itself, not to the KEYS child.
            return continueCollectAccessPath(mapKeys.getArgument(0), context);
        }
        if (!suffixPath.isEmpty() && suffixPath.get(0).equals(AccessPathInfo.ACCESS_ALL)) {
            CollectorContext removeStarContext
                    = new CollectorContext(context.statementContext, context.bottomFilter);
            removeStarContext.accessPathBuilder.accessPath.addAll(suffixPath.subList(1, suffixPath.size()));
            removeStarContext.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_MAP_KEYS);
            removeStarContext.setType(context.type);
            return continueCollectAccessPath(mapKeys.getArgument(0), removeStarContext);
        }
        context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_MAP_KEYS);
        return continueCollectAccessPath(mapKeys.getArgument(0), context);
    }

    @Override
    public Void visitMapValues(MapValues mapValues, CollectorContext context) {
        LinkedList<String> suffixPath = context.accessPathBuilder.accessPath;
        if (isUnderIsNull(suffixPath)) {
            // map_values(nullable_map) returns a NULL array only when the parent map is NULL.
            // A map entry whose value is NULL still produces a non-NULL values array.
            return continueCollectAccessPath(mapValues.getArgument(0), context);
        }
        if (!suffixPath.isEmpty() && suffixPath.get(0).equals(AccessPathInfo.ACCESS_ALL)) {
            CollectorContext removeStarContext
                    = new CollectorContext(context.statementContext, context.bottomFilter);
            removeStarContext.accessPathBuilder.accessPath.addAll(suffixPath.subList(1, suffixPath.size()));
            removeStarContext.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_MAP_VALUES);
            removeStarContext.setType(context.type);
            return continueCollectAccessPath(mapValues.getArgument(0), removeStarContext);
        }
        context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_MAP_VALUES);
        return continueCollectAccessPath(mapValues.getArgument(0), context);
    }

    @Override
    public Void visitMapEntries(MapEntries mapEntries, CollectorContext context) {
        LinkedList<String> path = context.accessPathBuilder.accessPath;
        if (path.size() >= 2 && AccessPathInfo.ACCESS_ALL.equals(path.get(0))) {
            String entryField = path.get(1);
            if ("key".equalsIgnoreCase(entryField) || "value".equalsIgnoreCase(entryField)) {
                CollectorContext mapContext = new CollectorContext(
                        context.statementContext, context.bottomFilter);
                mapContext.accessPathBuilder.accessPath.addAll(path.subList(2, path.size()));
                mapContext.accessPathBuilder.addPrefix("key".equalsIgnoreCase(entryField)
                        ? AccessPathInfo.ACCESS_MAP_KEYS : AccessPathInfo.ACCESS_MAP_VALUES);
                mapContext.setType(context.type);
                return continueCollectAccessPath(mapEntries.getArgument(0), mapContext);
            }
        }
        if (path.isEmpty()) {
            context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
        }
        return continueCollectAccessPath(mapEntries.getArgument(0), context);
    }

    private static boolean isUnderIsNull(List<String> suffixPath) {
        return suffixPath.size() == 1 && AccessPathInfo.ACCESS_NULL.equals(suffixPath.get(0));
    }

    private Void collectMapValidity(Expression predicate, CollectorContext context) {
        if (logicalOnly) {
            // A map membership result inherits map validity, but evaluating the
            // search arguments can still raise an error before the null check.
            for (int i = 1; i < predicate.arity(); i++) {
                collectUnused(predicate.child(i));
            }
        }
        return predicate.child(0).accept(this, context);
    }

    @Override
    public Void visitMapContainsKey(MapContainsKey mapContainsKey, CollectorContext context) {
        // MAP_CONTAINS_KEY(<map>, <key>)
        //
        // isUnderIsNull checks whether the parent of this expression is IS NULL,
        // splitting queries into two shapes:
        //
        // Shape A (parent is IS NULL):
        //   SQL: SELECT ... WHERE map_contains_key(m, k) IS NULL
        //   map_contains_key(m, k) returns NULL only when m itself is NULL — so the path
        //   should be m.NULL, not m.KEYS.NULL
        //
        // Shape B (regular predicate):
        //   SQL: SELECT ... WHERE map_contains_key(m, element_at(s, 'city'))
        //                     AND element_at(s, 'city') IS NULL
        //   We add the KEYS prefix for the map column and visit key arg: `element_at(s, 'city')` with a
        //   fresh context.
        //   s collects two paths:
        //     [s, city]        ← from key arg (fresh context → DATA path)
        //     [s, city, NULL]  ← from IS NULL
        //   NestedColumnPruning sees [s, city] and strips [s, city, NULL] in prune phase.
        if (isUnderIsNull(context.accessPathBuilder.accessPath)) {
            // Shape A: skip KEYS prefix, route NULL directly to the map column.
            return collectMapValidity(mapContainsKey, context);
        }
        // Shape B: map argument — only the key sub-column is needed.
        context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_MAP_KEYS);
        continueCollectAccessPath(mapContainsKey.getArgument(0), context);
        // Shape B: key argument — visit with a fresh context to register full-data paths.
        Expression keyArg = mapContainsKey.getArgument(1);
        CollectorContext keyCtx = new CollectorContext(context.statementContext, context.bottomFilter);
        continueCollectAccessPath(keyArg, keyCtx);
        return null;
    }

    @Override
    public Void visitMapContainsValue(MapContainsValue mapContainsValue, CollectorContext context) {
        // MAP_CONTAINS_VALUE(<map>, <value>)
        // Same two-shape logic as visitMapContainsKey; see that method for the full rationale.
        //
        // Shape A (parent is IS NULL): skip VALUES prefix, route NULL to m → m.NULL.
        // Shape B (regular predicate): add VALUES prefix for m, visit value arg with fresh context.
        if (isUnderIsNull(context.accessPathBuilder.accessPath)) {
            return collectMapValidity(mapContainsValue, context);
        }
        context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_MAP_VALUES);
        continueCollectAccessPath(mapContainsValue.getArgument(0), context);
        Expression valueArg = mapContainsValue.getArgument(1);
        CollectorContext valueCtx = new CollectorContext(context.statementContext, context.bottomFilter);
        continueCollectAccessPath(valueArg, valueCtx);
        return null;
    }

    @Override
    public Void visitMapContainsEntry(MapContainsEntry mapContainsEntry, CollectorContext context) {
        // MAP_CONTAINS_ENTRY(<map>, <key>, <value>)
        // Same two-shape logic as visitMapContainsKey; see that method for the full rationale.
        //
        // Shape A (parent is IS NULL): skip sub-column prefix, route NULL to m → m.NULL.
        // Shape B (regular predicate): add ACCESS_ALL for m (needs both keys and values),
        //     visit key/value args with fresh context.
        if (isUnderIsNull(context.accessPathBuilder.accessPath)) {
            return collectMapValidity(mapContainsEntry, context);
        }
        context.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
        continueCollectAccessPath(mapContainsEntry.getArgument(0), context);
        for (int i = 1; i < mapContainsEntry.arity(); i++) {
            Expression entryArg = mapContainsEntry.getArgument(i);
            CollectorContext entryCtx = new CollectorContext(context.statementContext, context.bottomFilter);
            continueCollectAccessPath(entryArg, entryCtx);
        }
        return null;
    }

    @Override
    public Void visitArrayMap(ArrayMap arrayMap, CollectorContext context) {
        // ARRAY_MAP(lambda, <arr> [ , <arr> ... ] )

        Expression argument = arrayMap.getArgument(0);
        if ((argument instanceof Lambda)) {
            Lambda lambda = (Lambda) argument;
            return collectArrayMapPathInLambda(lambda, context);
        }
        return visit(arrayMap, context);
    }

    private Void collectArrayMapPathInLambda(Lambda lambda, CollectorContext context) {
        if (isRootContainerMetadata(context)) {
            // A metadata requirement on the ARRAY_MAP result itself (OFFSET for cardinality(arr),
            // NULL for arr IS NULL) describes the output ARRAY container, not the lambda elements.
            // The output container is shaped by the input arrays: array_map copies the first
            // input's offsets and its null map is the union of all inputs' null maps. Pushing that
            // context into the lambda body would attach the metadata to the element layer instead,
            // producing e.g. `arr.*.OFFSET`, which the BE rejects for a struct element (OFFSET
            // metadata is only supported at array/map/string level). Route the container metadata
            // to the input arrays, and collect the element paths the lambda actually reads with a
            // fresh data context so that the elements stay available to the lambda body.
            // A map_keys / map_values input is normalized to its map column: the produced array's
            // container is the map itself, so the metadata must not be attached to the KEYS /
            // VALUES sub-column (which has no offsets of its own, e.g. for a struct value).
            for (ArrayItemReference lambdaArgument : lambda.getLambdaArguments()) {
                collectOnce(normalizeMapArrayProducer(lambdaArgument.getArrayExpression()),
                        copyContext(context));
            }
            return collectArrayPathInLambda(lambda, context.fresh(),
                    logicalOnly ? UnusedArray.SKIP : UnusedArray.DATA);
        }
        // Only a root request is routed to the input containers. A prefixed request such as the
        // `[*, OFFSET]` of cardinality(element_at(array_map(...), 1)) addresses an element of the
        // ARRAY_MAP result, whose shape is produced by the lambda and is unrelated to the input
        // array's containers. Keep the lambda traversal for it: the unrepresentable metadata is
        // dropped and the element data the lambda reads is preserved.
        return collectArrayPathInLambda(lambda, context, logicalOnly ? UnusedArray.OFFSETS : UnusedArray.DATA);
    }

    /**
     * Whether the pending metadata requirement addresses the current expression's own container,
     * e.g. the `[OFFSET]` of cardinality(arr) or the `[NULL]` of arr IS NULL, rather than one of
     * its descendants such as the `[*, OFFSET]` produced by cardinality(element_at(&lt;array&gt;, 1)).
     * Every metadata request is created together with exactly one OFFSET / NULL suffix (see
     * visitCardinality / visitLength / visitMapSize / visitIsNull), and the visitors only prepend
     * the components they descend through, so a single-component metadata path is a root request.
     */
    private static boolean isRootContainerMetadata(CollectorContext context) {
        return context.getType() == ColumnAccessPathType.META
                && context.getAccessPathBuilder().getPathList().size() == 1;
    }

    @Override
    public Void visitArraySort(ArraySort arraySort, CollectorContext context) {
        // ARRAY_SORT(lambda, <arr>)

        Expression argument = arraySort.getArgument(0);
        if ((argument instanceof Lambda)) {
            Lambda lambda = (Lambda) argument;
            // A comparator may inspect only array lengths, while array_sort still returns every element.
            // Propagate the result access path through the source expression to preserve its payload.
            CollectorContext resultContext = copyContext(context);
            // The comparator consumes its own inputs independently of the result.
            // Unused comparator arguments contribute no additional element data.
            if (logicalOnly) {
                collectArrayPathInLambda(lambda, context.fresh(), UnusedArray.OFFSETS);
            } else {
                collectArrayPathInLambda(lambda, context);
            }
            return collectOnce(lambda.getLambdaArgument(0).getArrayExpression(), resultContext);
        }
        return visit(arraySort, context);
    }

    @Override
    public Void visitArrayCount(ArrayCount arrayCount, CollectorContext context) {
        // ARRAY_COUNT(<lambda>, <arr>[, ... ])

        Expression argument = arrayCount.getArgument(0);
        if ((argument instanceof Lambda)) {
            return collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayCount, context);
    }

    @Override
    public Void visitArrayExists(ArrayExists arrayExists, CollectorContext context) {
        // ARRAY_EXISTS([ <lambda>, ] <arr1> [, <arr2> , ...] )

        Expression argument = arrayExists.getArgument(0);
        if ((argument instanceof Lambda)) {
            return collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayExists, context);
    }

    @Override
    public Void visitArrayFilter(ArrayFilter arrayFilter, CollectorContext context) {
        // ARRAY_FILTER(<lambda>, <arr>)

        Expression argument = arrayFilter.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayFilter, context);
    }

    @Override
    public Void visitArrayFirst(ArrayFirst arrayFirst, CollectorContext context) {
        // ARRAY_FIRST(<lambda>, <arr>)

        Expression argument = arrayFirst.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayFirst, context);
    }

    @Override
    public Void visitArrayFirstIndex(ArrayFirstIndex arrayFirstIndex, CollectorContext context) {
        // ARRAY_FIRST_INDEX(<lambda>, <arr> [, ...])

        Expression argument = arrayFirstIndex.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayFirstIndex, context);
    }

    @Override
    public Void visitArrayLast(ArrayLast arrayLast, CollectorContext context) {
        // ARRAY_LAST(<lambda>, <arr>)

        Expression argument = arrayLast.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayLast, context);
    }

    @Override
    public Void visitArrayLastIndex(ArrayLastIndex arrayLastIndex, CollectorContext context) {
        // ARRAY_LAST_INDEX(<lambda>, <arr> [, ...])

        Expression argument = arrayLastIndex.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayLastIndex, context);
    }

    @Override
    public Void visitArrayMatchAny(ArrayMatchAny arrayMatchAny, CollectorContext context) {
        // array_match_any(lambda, <arr> [, <arr> ...])

        Expression argument = arrayMatchAny.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayMatchAny, context);
    }

    @Override
    public Void visitArrayMatchAll(ArrayMatchAll arrayMatchAll, CollectorContext context) {
        // array_match_all(lambda, <arr> [, <arr> ...])

        Expression argument = arrayMatchAll.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayMatchAll, context);
    }

    @Override
    public Void visitArrayReverseSplit(ArrayReverseSplit arrayReverseSplit, CollectorContext context) {
        // ARRAY_REVERSE_SPLIT(<lambda>, <arr> [, ...])

        Expression argument = arrayReverseSplit.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arrayReverseSplit, context);
    }

    @Override
    public Void visitArraySplit(ArraySplit arraySplit, CollectorContext context) {
        // ARRAY_SPLIT(<lambda>, arr [, ...])

        Expression argument = arraySplit.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arraySplit, context);
    }

    @Override
    public Void visitArraySortBy(ArraySortBy arraySortBy, CollectorContext context) {
        // ARRAY_SORTBY(<lambda>, <arr> [, ...])

        Expression argument = arraySortBy.getArgument(0);
        if ((argument instanceof Lambda)) {
            collectArrayPathInLambda((Lambda) argument, context);
        }
        return visit(arraySortBy, context);
    }

    @Override
    public Void visitIsNull(IsNull isNull, CollectorContext context) {
        Expression arg = isNull.child();
        // Skip variant sub-column paths (v['k'] IS NULL): the sub-column path is already baked
        // into the SlotReference, so null-only access doesn't apply the same way.
        if (arg instanceof SlotReference && ((SlotReference) arg).hasSubColPath()) {
            return visit(isNull, context);
        }
        // Optimize IS NULL on nullable expressions: create a context with NULL suffix to indicate
        // only the null flag is needed. Works for top-level columns (col IS NULL → [col, NULL])
        // and nested access (element_at(s, 'city') IS NULL → [s, city, NULL]).
        // For unrecognized expressions, the default visitor resets context, safely discarding NULL.
        if (arg.nullable() && context.accessPathBuilder.isEmpty()) {
            if (skipMetaPath) {
                return arg.accept(this,
                        new CollectorContext(context.statementContext, false));
            }
            CollectorContext nullContext =
                    new CollectorContext(context.statementContext, context.bottomFilter);
            nullContext.accessPathBuilder.addSuffix(AccessPathInfo.ACCESS_NULL);
            nullContext.setType(ColumnAccessPathType.META);
            return continueCollectAccessPath(arg, nullContext);
        }
        return visit(isNull, context);
    }

    /**
     * Resolve the StructField selected by a constant int/string literal.
     * Returns null when the selector is not a recognized literal or index is out of bounds.
     */
    // VisibleForTesting
    static StructField resolveStructField(StructType structType, Expression fieldExpr) {
        if (!fieldExpr.isLiteral()) {
            return null;
        }
        if (fieldExpr instanceof IntegerLikeLiteral) {
            return structType.getFieldByOrdinal(((IntegerLikeLiteral) fieldExpr).getBigDecimalValue());
        }
        if (fieldExpr.getDataType().isStringLikeType()) {
            String name = ((Literal) fieldExpr).getStringValue();
            return structType.getField(name);
        }
        return null;
    }

    @Override
    public Void visitIf(If ifExpr, CollectorContext context) {
        if (logicalOnly || isUnderIsNull(context.accessPathBuilder.accessPath)) {
            ifExpr.getCondition().accept(this, new CollectorContext(context.statementContext, context.bottomFilter));
            collectBranch(ifExpr, ifExpr.getTrueValue(), context);
            collectBranch(ifExpr, ifExpr.getFalseValue(), context);
            return null;
        }
        return visit(ifExpr, context);
    }

    private static CollectorContext copyContext(CollectorContext context) {
        CollectorContext copy = new CollectorContext(context.statementContext, context.bottomFilter);
        copy.accessPathBuilder.addSuffix(context.accessPathBuilder.getPathList());
        copy.type = context.type;
        return copy;
    }

    @Override
    public Void visitNot(Not not, CollectorContext context) {
        // NOT(IS NULL) == IS NOT NULL: same null-only access pattern
        if (not.child() instanceof IsNull) {
            return not.child().accept(this, context);
        }
        return visit(not, context);
    }

    private Void collectOnce(Expression input, CollectorContext context) {
        // Distinct result paths can both request the same input paths (e.g. validity
        // and data in IF). Re-expanding them on every visit is exponential in depth.
        if (scope.visited.computeIfAbsent(input, ignored -> new LinkedHashSet<>()).add(context.snapshot())) {
            input.accept(this, context);
        }
        return null;
    }

    private Void collectArrayPathInLambda(Lambda lambda, CollectorContext context) {
        return collectArrayPathInLambda(lambda, context, UnusedArray.DATA);
    }

    private enum UnusedArray {
        SKIP, OFFSETS, DATA
    }

    private Void collectArrayPathInLambda(Lambda lambda, CollectorContext context, UnusedArray unused) {
        List<ArrayItemReference> arguments = lambda.getLambdaArguments();
        List<String> path = context.accessPathBuilder.getPathList();
        if (!path.isEmpty() && path.get(0).equals(AccessPathInfo.ACCESS_ALL)) {
            context.accessPathBuilder.removePrefix();
        }

        LambdaScope body = scope.enter(lambda);
        scope = body;
        try {
            if (unused == UnusedArray.SKIP) {
                collectUnused(lambda.getLambdaFunction());
            } else {
                lambda.getLambdaFunction().accept(this, context);
            }
        } finally {
            scope = body.parent;
        }
        for (ArrayItemReference argument : arguments) {
            Set<CollectAccessPathResult> paths = body.requests.get(argument.getExprId());
            Expression input = argument.child(0);
            for (CollectAccessPathResult request : paths) {
                CollectorContext element = new CollectorContext(context.statementContext, request.isPredicate());
                element.type = request.getType();
                element.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL).addSuffix(request.getPath());
                collectOnce(input, element);
            }
            // An occurrence inside an unused constructor argument creates no demand.
            // ARRAY_MAP still consumes the input shape unless already collected above.
            if (paths.isEmpty() && unused == UnusedArray.OFFSETS) {
                CollectorContext offsets = context.fresh();
                offsets.accessPathBuilder.addSuffix(AccessPathInfo.ACCESS_OFFSET);
                offsets.setType(ColumnAccessPathType.META);
                collectOnce(normalizeMapArrayProducer(input), offsets);
            } else if (paths.isEmpty() && unused == UnusedArray.DATA) {
                CollectorContext full = context.fresh();
                full.accessPathBuilder.addPrefix(AccessPathInfo.ACCESS_ALL);
                collectOnce(input, full);
            }
        }
        return null;
    }

    /** CollectorContext */
    public static class CollectorContext {
        private StatementContext statementContext;
        private AccessPathBuilder accessPathBuilder;
        private boolean bottomFilter;
        private ColumnAccessPathType type;

        public CollectorContext(StatementContext statementContext, boolean bottomFilter) {
            this.statementContext = statementContext;
            this.accessPathBuilder = new AccessPathBuilder();
            this.bottomFilter = bottomFilter;
            this.type = ColumnAccessPathType.DATA;
        }

        private CollectAccessPathResult snapshot() {
            return new CollectAccessPathResult(List.copyOf(accessPathBuilder.getPathList()), bottomFilter, type);
        }

        private CollectorContext fresh() {
            return new CollectorContext(statementContext, bottomFilter);
        }

        public ColumnAccessPathType getType() {
            return type;
        }

        public void setType(ColumnAccessPathType type) {
            this.type = type;
        }

        public AccessPathBuilder getAccessPathBuilder() {
            return accessPathBuilder;
        }
    }

    /** AccessPathBuilder */
    public static class AccessPathBuilder {
        private LinkedList<String> accessPath;

        public AccessPathBuilder() {
            accessPath = new LinkedList<>();
        }

        public AccessPathBuilder addPrefix(String prefix) {
            accessPath.addFirst(prefix);
            return this;
        }

        public AccessPathBuilder addSuffix(String suffix) {
            accessPath.addLast(suffix);
            return this;
        }

        public AccessPathBuilder addSuffix(List<String> suffix) {
            accessPath.addAll(suffix);
            return this;
        }

        public AccessPathBuilder removePrefix() {
            accessPath.removeFirst();
            return this;
        }

        public List<String> getPathList() {
            return accessPath;
        }

        public boolean isEmpty() {
            return accessPath.isEmpty();
        }

        @Override
        public String toString() {
            return String.join(".", accessPath);
        }
    }

    /** AccessPathIsPredicate */
    public static class CollectAccessPathResult {
        private final List<String> path;
        private final boolean isPredicate;
        private final ColumnAccessPathType type;

        public CollectAccessPathResult(List<String> path, boolean isPredicate, ColumnAccessPathType type) {
            this.path = path;
            this.isPredicate = isPredicate;
            this.type = type;
        }

        public ColumnAccessPathType getType() {
            return type;
        }

        boolean isUnused() {
            return type == ColumnAccessPathType.META && path.size() == 1;
        }

        public List<String> getPath() {
            return path;
        }

        public boolean isPredicate() {
            return isPredicate;
        }

        @Override
        public String toString() {
            return String.join(".", path) + ", " + isPredicate;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            CollectAccessPathResult that = (CollectAccessPathResult) o;
            return isPredicate == that.isPredicate
                    && type == that.type
                    && Objects.equals(path, that.path);
        }

        @Override
        public int hashCode() {
            return Objects.hash(path, isPredicate, type);
        }
    }

    /**
     * Check whether the physical column backing a SlotReference has a null map on disk.
     * Uses the catalog Column's isAllowNull, not the slot's nullable() which may be
     * inflated by outer join (via withNullable(true)). Returns false when the slot has
     * no physical column (conservative: assume no null map).
     */
    private static boolean hasPhysicalNullMap(SlotReference slot) {
        return slot.getOriginalColumn()
                .map(Column::isAllowNull)
                .orElse(false);
    }

    private enum CastCheck {
        PHYSICAL, EXACT, METADATA
    }

    private static boolean incompatibleMapKey(MapType source, MapType target, boolean logical) {
        DataType from = source.getKeyType();
        DataType to = target.getKeyType();
        // A total, injective cast preserves key identity. Physical pruning
        // still requires the original key type when rebuilding the map.
        if (logical && from.isInjectiveCastTo(to) && !Cast.mayFailOnNonNullInput(from, to)) {
            return false;
        }
        return incompatibleCast(from, to, CastCheck.EXACT);
    }

    // Map keys must retain entry identity. Physical pruning also requires exact
    // map values, while logical container metadata survives safe leaf widening.
    private static boolean incompatibleCast(DataType origin, DataType target, CastCheck check) {
        if (origin instanceof MapType map && target instanceof MapType cast) {
            CastCheck values = check == CastCheck.METADATA ? check : CastCheck.EXACT;
            return incompatibleMapKey(map, cast, check == CastCheck.METADATA)
                    || incompatibleCast(map.getValueType(), cast.getValueType(), values);
        }
        if (origin instanceof StructType struct && target instanceof StructType cast) {
            List<StructField> fields = struct.getFields();
            if (fields.size() != cast.getFields().size()) {
                return true;
            }
            for (int i = 0; i < fields.size(); i++) {
                StructField field = fields.get(i);
                StructField result = cast.getFields().get(i);
                if ((check == CastCheck.METADATA && field.isNullable() && !result.isNullable())
                        || incompatibleCast(field.getDataType(), result.getDataType(), check)) {
                    return true;
                }
            }
            return false;
        }
        if (origin instanceof ArrayType array && target instanceof ArrayType cast) {
            // Serializing an element changes its byte length but preserves the array offsets.
            if (check == CastCheck.METADATA && cast.getItemType().isStringLikeType()) {
                return Cast.mayFailOnNonNullInput(array.getItemType(), cast.getItemType());
            }
            return incompatibleCast(array.getItemType(), cast.getItemType(), check);
        }
        return origin instanceof NestedColumnPrunable || target instanceof NestedColumnPrunable
                || (check == CastCheck.EXACT && !origin.equals(target))
                || (check == CastCheck.METADATA && Cast.mayFailOnNonNullInput(origin, target));
    }
}
