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
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapFromEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.base.Preconditions;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Connector policies for converting one selected action to its pinned write schema. */
record RowLevelAssignments(boolean strict, boolean byName) {
    static final RowLevelAssignments DEFAULT = new RowLevelAssignments(false, false);

    static RowLevelAssignments forTable(PluginDrivenExternalTable table) {
        return new RowLevelAssignments(table.requiresStrictRowLevelAssignments(),
                table.matchesRowLevelStructFieldsByName());
    }

    Expression update(Expression value, Column column) {
        // Other providers leave ordinary UPDATE coercion to the sink binder.
        return strict || (byName && column.getType().isComplexType())
                ? cast(value, DataType.fromCatalogType(column.getType())) : value;
    }

    Expression cast(Expression value, DataType type) {
        if (byName && type.isComplexType() && !value.isNullLiteral()) {
            return new ByNameCast(value, type, strict);
        }
        return strict && !value.isNullLiteral() ? new Cast(value, type, false, true)
                : TypeCoercionUtils.castUnbound(value, type);
    }

    // The input can still be an unbound source slot when the action is built. Resolve its
    // field order after slot binding, before a positional cast can discard the original names.
    // Only ordinary expressions survive analysis, including for nested arrays and maps.
    private static final class ByNameCast extends Cast {
        ByNameCast(Expression value, DataType type, boolean strict) {
            super(value, type, false, strict);
        }

        @Override
        public Cast withChildren(List<Expression> children) {
            Preconditions.checkArgument(children.size() == 1);
            return new ByNameCast(children.get(0), targetType, isStrict());
        }

        @Override
        public Expression prepareBeforeTypeCoercion() {
            validateInputOrder(child());
            return new Cast(align(child(), targetType), targetType, false, isStrict());
        }
    }

    private static boolean needsReorder(DataType source, DataType target) {
        if (source instanceof StructType input && target instanceof StructType output) {
            if (input.getFields().size() != output.getFields().size()) {
                throw new AnalysisException("Struct assignment requires the same fields: " + input + " and " + output);
            }
            boolean reorder = false;
            for (int i = 0; i < output.getFields().size(); i++) {
                StructField field = output.getFields().get(i);
                StructField found = input.getField(field.getName());
                if (found == null) {
                    throw new AnalysisException("Missing struct assignment field: " + field.getName());
                }
                reorder |= input.getFields().get(i) != found;
                reorder |= needsReorder(found.getDataType(), field.getDataType());
            }
            return reorder;
        }
        if (source instanceof ArrayType input && target instanceof ArrayType output) {
            return needsReorder(input.getItemType(), output.getItemType());
        }
        if (source instanceof MapType input && target instanceof MapType output) {
            boolean keys = needsReorder(input.getKeyType(), output.getKeyType());
            boolean values = needsReorder(input.getValueType(), output.getValueType());
            return keys || values;
        }
        return false;
    }

    private static void validateInputOrder(Expression value) {
        // A common type can unify IF branches or container elements by position. Once the
        // input has two layouts, a single permutation at the assignment cannot recover it.
        // Respect the layout a user explicitly requested with CAST.
        if (value instanceof Cast cast && cast.isExplicitType()) {
            return;
        }
        if (value instanceof BoundFunction function) {
            List<DataType> expected = function.expectedInputTypes();
            for (int i = 0; i < value.arity(); i++) {
                requireSameOrder(value.child(i), expected.get(i));
            }
        } else if (value instanceof CaseWhen || value instanceof Cast) {
            for (Expression child : value.children()) {
                requireSameOrder(child, value.getDataType());
            }
        }
        for (Expression child : value.children()) {
            if (child.getDataType().isComplexType() || child instanceof Lambda) {
                validateInputOrder(child);
            }
        }
    }

    private static void requireSameOrder(Expression value, DataType expected) {
        if (needsReorder(value.getDataType(), expected)) {
            throw new AnalysisException("Inconsistent struct field order in assignment expression");
        }
    }

    private static Expression align(Expression value, DataType target) {
        DataType source = value.getDataType();
        if (!needsReorder(source, target)) {
            return value;
        }
        if (target instanceof ArrayType array) {
            return mapItems(value, item -> align(item, array.getItemType()));
        }
        if (target instanceof MapType map) {
            return new MapFromEntries(mapItems(new MapEntries(value), entry -> new CreateStruct(
                    align(new ElementAt(entry, new IntegerLiteral(1)), map.getKeyType()),
                    align(new ElementAt(entry, new IntegerLiteral(2)), map.getValueType()))));
        }
        // Extracting several fields from a volatile expression must observe the same row value.
        if (value.containsNondeterministic()) {
            return new ElementAt(mapItems(new Array(value), item -> align(item, target)), new BigIntLiteral(1));
        }
        List<Expression> fields = new ArrayList<>();
        for (StructField field : ((StructType) target).getFields()) {
            StringLiteral name = new StringLiteral(field.getName());
            fields.add(name);
            fields.add(align(new ElementAt(value, name), field.getDataType()));
        }
        Expression result = new CreateNamedStruct(fields.toArray(new Expression[0]));
        // A null struct and a present struct containing only null fields are distinct.
        return value.nullable() ? new ShortCircuitIf(new IsNull(value), new NullLiteral(result.getDataType()), result)
                : result;
    }

    private static ArrayMap mapItems(Expression array, Function<Expression, Expression> transform) {
        ExprId id = StatementScopeIdGenerator.newExprId();
        String name = "$_item_" + id.asInt() + "_$";
        ArrayItemReference input = new ArrayItemReference(id, name, array);
        return new ArrayMap(new Lambda(List.of(name), transform.apply(input.toSlot()), List.of(input)));
    }
}
