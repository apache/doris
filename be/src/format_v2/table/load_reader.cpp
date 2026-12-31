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

#include "format_v2/table/load_reader.h"

#include <cmath>
#include <cstring>
#include <unordered_map>

#include "common/compiler_util.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/string_buffer.hpp"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "format_v2/arrow/arrow_stream_reader.h"
#include "format_v2/wal/wal_reader.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace doris::format {

namespace {

struct LoadTextNode;

// STRUCT casts are positional. Build a view in the destination's field order for each
// consumer, sharing the original leaves so a sibling alias can still read the file order.
struct LoadProjection {
    size_t index = 0;
    DataTypePtr type;
    std::vector<LoadProjection> children;
    bool normalize_map = false;
    bool missing = false;
    std::unique_ptr<LoadTextNode> cast_text;

    ColumnPtr apply(const ColumnPtr& input) const {
        if (!type) {
            return input;
        }
        if (type->is_nullable()) {
            const auto& nullable = assert_cast<const ColumnNullable&>(*input);
            return ColumnNullable::create(project_nested(*nullable.get_nested_column_ptr()),
                                          nullable.get_null_map_column_ptr());
        }
        return project_nested(*input);
    }

    ColumnPtr project_nested(const IColumn& input) const {
        switch (remove_nullable(type)->get_primitive_type()) {
        case TYPE_ARRAY: {
            const auto& array = assert_cast<const ColumnArray&>(input);
            return ColumnArray::create(children[0].apply(array.get_data_ptr()),
                                       array.get_offsets_ptr());
        }
        case TYPE_MAP: {
            const auto& map = assert_cast<const ColumnMap&>(input);
            // The text cast kept the last value of each key, while a typed cast can pass
            // through an unchanged MAP. Normalize a separate wrapper to preserve other aliases.
            auto projected =
                    ColumnMap::create(map.get_keys_ptr(), children[0].apply(map.get_values_ptr()),
                                      map.get_offsets_ptr());
            if (normalize_map) {
                THROW_IF_ERROR(projected->deduplicate_keys());
            }
            return projected;
        }
        default: {
            const auto& record = assert_cast<const ColumnStruct&>(input);
            Columns fields;
            fields.reserve(children.size());
            for (const auto& child : children) {
                if (child.missing) {
                    // Nested records can have many more elements than the enclosing block has rows.
                    auto nulls = child.type->create_column();
                    nulls->insert_many_defaults(record.size());
                    fields.emplace_back(std::move(nulls));
                } else {
                    fields.push_back(child.apply(record.get_column_ptr(child.index)));
                }
            }
            return ColumnStruct::create(fields);
        }
        }
    }
};

bool plan_struct_fields(const DataTypeStruct& a, const DataTypeStruct& b, LoadProjection& plan);

// FE source expressions retain their VARCHAR contract. Only consumers whose value semantics
// agree with a typed cast may bypass that view; in particular STRUCT equality ignores names.
bool plan_load_shape(const DataTypePtr& from, const DataTypePtr& to, LoadProjection& plan,
                     bool root = false) {
    if (!root && from->is_nullable() && !to->is_nullable()) {
        return false;
    }
    const auto source = remove_nullable(from);
    const auto target = remove_nullable(to);
    // Master exposes physical BYTES as VARBINARY. Its typed STRING cast preserves raw bytes;
    // serializing a nested binary as 0xFF text would instead load those literal characters.
    if (source->get_primitive_type() == TYPE_VARBINARY &&
        is_string_type(target->get_primitive_type())) {
        return true;
    }
    if (source->get_primitive_type() != target->get_primitive_type()) {
        const auto a = source->get_primitive_type();
        const auto b = target->get_primitive_type();
        // Lossless Avro numeric widening must not force a sibling BYTES field through hex text:
        // STRUCT<blob:BYTES,n:INT> -> STRUCT<blob:STRING,n:BIGINT> retains the original blob.
        return (a == TYPE_INT && (b == TYPE_BIGINT || b == TYPE_LARGEINT || b == TYPE_DOUBLE)) ||
               (a == TYPE_BIGINT && b == TYPE_LARGEINT) || (a == TYPE_FLOAT && b == TYPE_DOUBLE);
    }
    switch (source->get_primitive_type()) {
    case TYPE_ARRAY: {
        LoadProjection child;
        if (!plan_load_shape(assert_cast<const DataTypeArray&>(*source).get_nested_type(),
                             assert_cast<const DataTypeArray&>(*target).get_nested_type(), child)) {
            return false;
        }
        if (child.type) {
            plan.type = std::make_shared<DataTypeArray>(child.type);
            plan.children.push_back(std::move(child));
        }
        break;
    }
    case TYPE_MAP: {
        // Avro map keys are always strings. Only values can contain reordered records.
        const auto& a = assert_cast<const DataTypeMap&>(*source);
        const auto& b = assert_cast<const DataTypeMap&>(*target);
        LoadProjection key;
        LoadProjection value;
        if (!plan_load_shape(a.get_key_type(), b.get_key_type(), key) || key.type ||
            !plan_load_shape(a.get_value_type(), b.get_value_type(), value)) {
            return false;
        }
        // A non-identity MAP cast already deduplicates keys. Only normalize here when
        // the projected type bypasses that cast, including after field reordering.
        auto projected =
                value.type ? std::make_shared<DataTypeMap>(a.get_key_type(), value.type) : source;
        plan.normalize_map = projected->equals(*target);
        if (plan.normalize_map || value.type) {
            plan.type = std::move(projected);
            plan.children.push_back(std::move(value));
        }
        break;
    }
    case TYPE_STRUCT:
        if (!plan_struct_fields(assert_cast<const DataTypeStruct&>(*source),
                                assert_cast<const DataTypeStruct&>(*target), plan)) {
            return false;
        }
        break;
    default:
        return source->equals(*target);
    }
    if (plan.type && from->is_nullable()) {
        plan.type = make_nullable(plan.type);
    }
    return true;
}

bool plan_struct_fields(const DataTypeStruct& a, const DataTypeStruct& b, LoadProjection& plan) {
    const auto count = b.get_elements().size();
    if (a.get_elements().size() > count) {
        return false;
    }
    const bool reordered = a.get_element_names() != b.get_element_names();
    std::unordered_map<std::string, size_t> positions;
    if (reordered) {
        for (size_t i = 0; i < a.get_elements().size(); ++i) {
            positions.emplace(a.get_element_name(i), i);
        }
    }
    std::vector<LoadProjection> children(count);
    bool changed = reordered;
    for (size_t i = 0; i < count; ++i) {
        auto& child = children[i];
        child.index = i;
        if (reordered) {
            auto pos = positions.extract(b.get_element_name(i));
            if (pos.empty()) {
                // Named STRUCT parsing supplies NULL for an added nullable field. Project it
                // here so unrelated binary siblings never make a round trip through hex text.
                if (!b.get_element(i)->is_nullable()) {
                    return false;
                }
                child.missing = true;
                child.type = b.get_element(i);
                continue;
            }
            child.index = pos.mapped();
        }
        if (!plan_load_shape(a.get_element(child.index), b.get_element(i), child)) {
            return false;
        }
        changed |= child.type != nullptr;
    }
    if (!positions.empty()) {
        // Unmatched source fields still need the original cast's strictness policy.
        return false;
    }
    if (changed) {
        DataTypes types;
        types.reserve(count);
        for (const auto& child : children) {
            types.push_back(child.type ? child.type : a.get_element(child.index));
        }
        plan.type = std::make_shared<DataTypeStruct>(types, b.get_element_names());
        plan.children = std::move(children);
    }
    return true;
}

bool can_bind_typed_load_cast(const DataTypePtr& from, const DataTypePtr& to,
                              LoadProjection& plan) {
    const auto source = remove_nullable(from);
    const auto target = remove_nullable(to);
    if (plan_load_shape(from, to, plan, true)) {
        return !is_string_type(target->get_primitive_type()) ||
               source->get_primitive_type() == TYPE_VARBINARY;
    }
    const auto a = source->get_primitive_type();
    const auto b = target->get_primitive_type();
    // Enumerate implemented temporal casts. Numeric truncation and BOOL coercion can differ
    // from parsing the old lexical value, so they deliberately keep the original expression.
    return (a == TYPE_DATEV2 && b == TYPE_DATETIMEV2) ||
           (a == TYPE_DATETIMEV2 && b == TYPE_DATEV2) ||
           (a == TYPE_DATETIMEV2 && b == TYPE_TIMESTAMPTZ) ||
           (a == TYPE_TIMESTAMPTZ && b == TYPE_DATETIMEV2) ||
           (a == b && (a == TYPE_DATETIMEV2 || a == TYPE_TIMESTAMPTZ));
}

bool is_load_cast(TExprNodeType::type type) {
    // Both cast nodes consume the same value views while retaining their own failure policy.
    return type == TExprNodeType::CAST_EXPR || type == TExprNodeType::TRY_CAST_EXPR;
}

bool is_load_json_parser(const std::string& name) {
    // Explicit strict VARIANT parsing needs JSON escapes just like the implicit nullable parser.
    return name == "parse_to_variant" || name == "try_parse_to_variant" || name == "json_parse" ||
           name == "jsonb_parse" || name == "json_parse_error_to_null" ||
           name == "jsonb_parse_error_to_null" || name == "json_parse_error_to_value" ||
           name == "jsonb_parse_error_to_value";
}

// Cache the recursive formatter with the file schema, rather than allocating SerDes per row.
// Native complex parsers consume prefix escapes; JSON parsers require JSON control escapes.
struct LoadTextNode {
    DataTypePtr type;
    DataTypeSerDeSPtr leaf;
    std::vector<LoadTextNode> children;
    Strings names;
    bool raw_bytes = false;

    explicit LoadTextNode(DataTypePtr input) : type(std::move(input)) {
        const auto nested = remove_nullable(type);
        switch (nested->get_primitive_type()) {
        case TYPE_ARRAY:
            children.emplace_back(assert_cast<const DataTypeArray&>(*nested).get_nested_type());
            break;
        case TYPE_MAP: {
            const auto& map = assert_cast<const DataTypeMap&>(*nested);
            children.emplace_back(map.get_key_type());
            children.emplace_back(map.get_value_type());
            break;
        }
        case TYPE_STRUCT: {
            const auto& record = assert_cast<const DataTypeStruct&>(*nested);
            names = record.get_element_names();
            for (const auto& field : record.get_elements()) {
                children.emplace_back(field);
            }
            break;
        }
        default:
            leaf = nested->get_serde(2);
        }
    }

    // When a sibling requires the text parser, quote only BYTES destined for STRING.
    // A separate formatter keeps raw aliases, JSON, and VARBINARY's hex syntax unchanged.
    bool bind_binary_strings(const DataTypePtr& destination) {
        const auto target = remove_nullable(destination);
        const auto primitive = remove_nullable(type)->get_primitive_type();
        if (primitive == TYPE_VARBINARY && is_string_type(target->get_primitive_type())) {
            raw_bytes = true;
            return true;
        }
        if (primitive != target->get_primitive_type()) {
            return false;
        }
        if (primitive == TYPE_ARRAY) {
            return children[0].bind_binary_strings(
                    assert_cast<const DataTypeArray&>(*target).get_nested_type());
        }
        if (primitive == TYPE_MAP) {
            return children[1].bind_binary_strings(
                    assert_cast<const DataTypeMap&>(*target).get_value_type());
        }
        bool changed = false;
        if (primitive == TYPE_STRUCT) {
            const auto& record = assert_cast<const DataTypeStruct&>(*target);
            for (size_t i = 0; i < names.size(); ++i) {
                const auto pos = record.try_get_position_by_name(names[i]);
                if (pos) {
                    changed |= children[i].bind_binary_strings(record.get_element(*pos));
                }
            }
        }
        return changed;
    }

    static void quoted(BufferWritable& out, StringRef value, bool json) {
        if (json) {
            out.write_json_string(value.data, value.size);
            return;
        }
        out.write('"');
        for (size_t i = 0; i < value.size; ++i) {
            const char c = value.data[i];
            if (c == '\\' || c == '"' || c == '\'') {
                out.write('\\');
            }
            out.write(c);
        }
        out.write('"');
    }

    void write(const IColumn& input, size_t row, BufferWritable& out, bool json, bool nested_value,
               const DataTypeSerDe::FormatOptions& options) const {
        const IColumn* column = &input;
        if (type->is_nullable()) {
            const auto& nullable = assert_cast<const ColumnNullable&>(input);
            if (nullable.is_null_at(row)) {
                out.write("null", 4);
                return;
            }
            column = &nullable.get_nested_column();
        }
        const auto primitive = remove_nullable(type)->get_primitive_type();
        if (is_string_type(primitive) || raw_bytes) {
            const auto value = column->get_data_at(row);
            if (nested_value) {
                quoted(out, value, json);
            } else {
                out.write(value.data, value.size);
            }
        } else if (json && primitive == TYPE_VARBINARY) {
            // JSON has no binary literal: bare 0xAB becomes NULL in try_parse_to_variant.
            // A quoted hexadecimal string preserves arbitrary bytes without assuming UTF-8.
            out.write('"');
            leaf->to_string(*column, row, out, options);
            out.write('"');
        } else if (json && primitive == TYPE_BOOLEAN) {
            // Numeric BOOL SerDes emit 1/0, which JSON accepts as integers rather than booleans.
            const bool value = assert_cast<const ColumnUInt8&>(*column).get_element(row) != 0;
            out.write(value ? "true" : "false", value ? 4 : 5);
        } else if (json && (primitive == TYPE_FLOAT || primitive == TYPE_DOUBLE)) {
            const double value =
                    primitive == TYPE_FLOAT
                            ? assert_cast<const ColumnFloat32&>(*column).get_element(row)
                            : assert_cast<const ColumnFloat64&>(*column).get_element(row);
            // Match Variant JSON's quoted nonfinite convention; bare NaN/Infinity invalidates
            // the entire container and error-to-null parsers silently discard valid siblings.
            if (std::isfinite(value)) {
                leaf->to_string(*column, row, out, options);
            } else if (std::isnan(value)) {
                out.write("\"NaN\"", 5);
            } else if (value > 0) {
                out.write("\"Infinity\"", 10);
            } else {
                out.write("\"-Infinity\"", 11);
            }
        } else if (primitive == TYPE_ARRAY) {
            const auto& array = assert_cast<const ColumnArray&>(*column);
            out.write('[');
            const auto begin = array.offset_at(cast_set<ssize_t>(row));
            for (auto i = begin; i < array.get_offsets()[row]; ++i) {
                if (i != begin) {
                    out.write(", ", 2);
                }
                children[0].write(array.get_data(), i, out, json, true, options);
            }
            out.write(']');
        } else if (primitive == TYPE_MAP) {
            const auto& map = assert_cast<const ColumnMap&>(*column);
            out.write('{');
            const auto begin = map.offset_at(cast_set<ssize_t>(row));
            for (auto i = begin; i < map.get_offsets()[row]; ++i) {
                if (i != begin) {
                    out.write(", ", 2);
                }
                children[0].write(map.get_keys(), i, out, json, true, options);
                out.write(':');
                children[1].write(map.get_values(), i, out, json, true, options);
            }
            out.write('}');
        } else if (primitive == TYPE_STRUCT) {
            const auto& record = assert_cast<const ColumnStruct&>(*column);
            out.write('{');
            for (size_t i = 0; i < children.size(); ++i) {
                if (i != 0) {
                    out.write(", ", 2);
                }
                quoted(out, StringRef(names[i]), json);
                out.write(':');
                children[i].write(record.get_column(i), row, out, json, true, options);
            }
            out.write('}');
        } else {
            // Retain lexical leaf semantics (including temporal strings and numeric BOOLs).
            // A top-level scalar uses a level-one SerDe, cached separately by the caller.
            leaf->to_string(*column, row, out, options);
        }
    }
};

} // namespace

struct LoadTableReader::AvroLoadState {
    struct Source {
        std::optional<size_t> file_position;
        DataTypePtr type;
        std::unique_ptr<LoadTextNode> text;
        DataTypeSerDeSPtr scalar;
        bool lexical = false;
        bool typed = false;
        bool json = false;
        size_t typed_position = 0;
        size_t json_position = 0;

        ColumnPtr render(const ColumnPtr& input, size_t rows, bool use_json,
                         const DataTypeSerDe::FormatOptions& options,
                         const LoadTextNode* cast_text = nullptr) const {
            auto strings = ColumnString::create();
            strings->reserve(rows);
            VectorBufferWriter out(*strings);
            const auto primitive = remove_nullable(type)->get_primitive_type();
            const bool complex =
                    primitive == TYPE_ARRAY || primitive == TYPE_MAP || primitive == TYPE_STRUCT;
            for (size_t row = 0; row < rows; ++row) {
                if (!input->is_null_at(row)) {
                    if (complex || use_json) {
                        (cast_text ? cast_text : text.get())
                                ->write(*input, row, out, use_json, false, options);
                    } else {
                        const auto& nested = type->is_nullable()
                                                     ? assert_cast<const ColumnNullable&>(*input)
                                                               .get_nested_column()
                                                     : *input;
                        scalar->to_string(nested, row, out, options);
                    }
                }
                out.commit();
            }
            auto nulls = ColumnUInt8::create(rows, 0);
            if (type->is_nullable()) {
                const auto& input_nulls =
                        assert_cast<const ColumnNullable&>(*input).get_null_map_data();
                nulls->get_data().assign(input_nulls.begin(), input_nulls.end());
            }
            return ColumnNullable::create(std::move(strings), std::move(nulls));
        }
    };
    struct Binding {
        size_t source;
        std::vector<size_t> path;
        bool json;
        std::optional<size_t> projection = std::nullopt;
    };
    using Bindings = std::vector<Binding>;
    std::vector<Source> sources;
    std::vector<LoadProjection> projections;
    size_t projection_start = 0;
    size_t filter_projection_count = 0;
    VExprContextSPtrs destinations;
    VExprContextSPtrs filters;

    void require_lexical(const VExprContextSPtr& expr) {
        std::set<int> positions;
        expr->root()->collect_slot_column_ids(positions);
        for (const auto position : positions) {
            if (position >= 0 && cast_set<size_t>(position) < sources.size()) {
                sources[position].lexical = true;
            }
        }
    }

    static bool plan_cast(const DataTypePtr& from, const DataTypePtr& to, LoadProjection& plan) {
        if (can_bind_typed_load_cast(from, to, plan)) {
            return true;
        }
        if (!is_complex_type(remove_nullable(from)->get_primitive_type()) ||
            !is_complex_type(remove_nullable(to)->get_primitive_type())) {
            return false;
        }
        auto text = std::make_unique<LoadTextNode>(from);
        if (!text->bind_binary_strings(to)) {
            return false;
        }
        plan.type = make_nullable(std::make_shared<DataTypeString>());
        plan.cast_text = std::move(text);
        return true;
    }

    static bool distinct_json_spelling(PrimitiveType type) {
        // Integers and decimals already render valid JSON. Keep their single lexical column,
        // and preserve STRING documents supplied directly by the producer.
        return is_complex_type(type) || type == TYPE_BOOLEAN || type == TYPE_VARBINARY ||
               type == TYPE_FLOAT || type == TYPE_DOUBLE || type == TYPE_UUID ||
               type == TYPE_DATEV2 || type == TYPE_TIMEV2 || type == TYPE_DATETIMEV2 ||
               type == TYPE_TIMESTAMPTZ || type == TYPE_TIMESTAMP_NS;
    }

    static bool needs_json(const VExprContextSPtr& expr, const VExprSPtr& consumer) {
        if (is_load_cast(consumer->node_type())) {
            return remove_nullable(consumer->data_type())->get_primitive_type() == TYPE_JSONB &&
                   !expr->fn_context(consumer->fn_context_index())->string_as_jsonb_string();
        }
        return consumer->node_type() == TExprNodeType::FUNCTION_CALL &&
               is_load_json_parser(consumer->fn().name.function_name);
    }

    // The same slot can occur as both a JSON parser input and a lexical argument in one
    // expression. Bind individual occurrences, including parsers below IF or VARIANT_TYPE.
    void collect_bindings(const VExprContextSPtr& expr, const VExprSPtr& node,
                          std::vector<size_t>& path, Bindings& result, bool allow_scalar_cast) {
        const auto& children = node->children();
        for (size_t i = 0; i < children.size(); ++i) {
            const auto& child = children[i];
            if (child->node_type() != TExprNodeType::SLOT_REF) {
                path.push_back(i);
                collect_bindings(expr, child, path, result,
                                 allow_scalar_cast && is_load_cast(node->node_type()));
                path.pop_back();
                continue;
            }
            const int id = assert_cast<const VSlotRef&>(*child).column_id();
            if (id < 0 || cast_set<size_t>(id) >= sources.size()) {
                continue;
            }
            const auto position = cast_set<size_t>(id);
            auto& source = sources[position];
            if (i != 0 || !source.file_position) {
                source.lexical = true;
                continue;
            }
            LoadProjection plan;
            // Wrapping a complex cast in a function must not turn nested BYTES into hex
            // strings. Implicit scalar arguments still use their original lexical contract.
            if (is_load_cast(node->node_type()) &&
                (allow_scalar_cast ||
                 is_complex_type(remove_nullable(node->data_type())->get_primitive_type())) &&
                plan_cast(source.type, node->data_type(), plan)) {
                source.typed = true;
                auto& binding = result.emplace_back(
                        Binding {.source = position, .path = path, .json = false});
                if (plan.type) {
                    plan.index = position;
                    binding.projection = projections.size();
                    projections.push_back(std::move(plan));
                }
            } else if (distinct_json_spelling(remove_nullable(source.type)->get_primitive_type()) &&
                       needs_json(expr, node)) {
                // Strings already contain JSON documents. Other physical values need the
                // same JSON spelling as array elements, including dates, UUIDs and NaN.
                source.json = true;
                result.push_back({.source = position, .path = path, .json = true});
            } else {
                source.lexical = true;
            }
        }
    }

    void append_projections(Block& block, size_t first, size_t last) const {
        for (size_t i = first; i < last; ++i) {
            const auto& plan = projections[i];
            const auto& source = sources[plan.index];
            const auto& input = block.get_by_position(source.typed_position).column;
            ColumnPtr projected;
            if (plan.cast_text) {
                auto zone = cctz::utc_time_zone();
                DataTypeSerDe::FormatOptions options;
                options.timezone = &zone;
                projected =
                        source.render(input, input->size(), false, options, plan.cast_text.get());
            } else {
                projected = plan.apply(input);
            }
            block.insert({std::move(projected), plan.type, "load_projected"});
        }
    }

    void assign_positions() {
        size_t next = sources.size();
        for (size_t position = 0; position < sources.size(); ++position) {
            auto& source = sources[position];
            // Unused inputs still provide the original tuple for defaults and error rows.
            if (!source.typed) {
                source.lexical = true;
            }
            source.typed_position = source.lexical && source.typed ? next++ : position;
            if (source.json) {
                source.json_position = next++;
            }
        }
        projection_start = next;
    }

    Status bind_expressions(const TupleDescriptor& tuple, const std::vector<Bindings>& bindings,
                            const std::vector<const TExpr*>& trees, RuntimeState* runtime,
                            const RowDescriptor& source_row, VExprContextSPtrs& expressions) const {
        for (size_t i = 0; i < bindings.size(); ++i) {
            if (bindings[i].empty()) {
                continue;
            }
            // Build from the original tree so TRY_CAST, strictness and fallback expressions survive.
            VExprContextSPtr expr;
            RETURN_IF_ERROR(VExpr::create_expr_tree(*trees[i], expr));
            for (const auto& binding : bindings[i]) {
                const auto& source = sources[binding.source];
                auto position = binding.json ? source.json_position : source.typed_position;
                auto type = binding.json ? make_nullable(std::make_shared<DataTypeString>())
                                         : source.type;
                if (binding.projection) {
                    // filter_block discards predicate-only projections. Destination casts
                    // reuse those positions after row selection.
                    const size_t first = *binding.projection < filter_projection_count
                                                 ? 0
                                                 : filter_projection_count;
                    position = projection_start + (*binding.projection - first);
                    type = projections[*binding.projection].type;
                }
                auto consumer = expr->root();
                for (auto index : binding.path) {
                    if (index >= consumer->children().size()) {
                        return Status::InternalError("Invalid Avro load expression path");
                    }
                    consumer = consumer->children()[index];
                }
                auto children = consumer->children();
                const auto* slot = tuple.slots()[binding.source];
                if (children.empty() || children[0]->node_type() != TExprNodeType::SLOT_REF ||
                    assert_cast<const VSlotRef&>(*children[0]).slot_id() != slot->id()) {
                    return Status::InternalError("Avro load expression source changed");
                }
                children[0] =
                        VSlotRef::create_shared(slot->id(), cast_set<int>(position),
                                                slot->col_unique_id(), type, slot->col_name());
                consumer->set_children(std::move(children));
            }
            RETURN_IF_ERROR(expr->prepare(runtime, source_row));
            RETURN_IF_ERROR(expr->open(runtime));
            expressions[i] = std::move(expr);
        }
        return Status::OK();
    }
};

LoadTableReader::LoadTableReader(TupleDescriptor* source, const TupleDescriptor* destination)
        : _source_tuple(source), _destination_tuple(destination), _source_row(source) {}

LoadTableReader::~LoadTableReader() = default;

Status LoadTableReader::init(TableReadOptions&& options) {
    _scan_params = options.scan_params;
    const auto& table_format = _scan_params->table_format_params.table_format_type;
    // Query-only connectors can advertise Parquet without supplying a load source contract.
    if (table_format == "adbc" || table_format == "fluss") {
        return Status::NotSupported("Connector {} does not support file loads", table_format);
    }
    _runtime_state = options.runtime_state;
    _format = options.format;
    RETURN_IF_ERROR(_init_source_columns());
    if (_scan_params->__isset.pre_filter_exprs_list) {
        RETURN_IF_ERROR(
                VExpr::create_expr_trees(_scan_params->pre_filter_exprs_list, _pre_filters));
    } else if (_scan_params->__isset.pre_filter_exprs) {
        VExprContextSPtr expr;
        RETURN_IF_ERROR(VExpr::create_expr_tree(_scan_params->pre_filter_exprs, expr));
        _pre_filters.push_back(std::move(expr));
    }
    RETURN_IF_ERROR(VExpr::prepare(_pre_filters, _runtime_state, _source_row));
    RETURN_IF_ERROR(VExpr::open(_pre_filters, _runtime_state));
    for (auto* slot : _destination_tuple->slots()) {
        const auto it = _scan_params->expr_of_dest_slot.find(slot->id());
        if (it == _scan_params->expr_of_dest_slot.end() || it->second.nodes.empty()) {
            return Status::InvalidArgument("Missing load expression for destination slot {}",
                                           slot->id());
        }
        VExprContextSPtr expr;
        RETURN_IF_ERROR(VExpr::create_expr_tree(it->second, expr));
        RETURN_IF_ERROR(expr->prepare(_runtime_state, _source_row));
        RETURN_IF_ERROR(expr->open(_runtime_state));
        _destination_exprs.push_back(std::move(expr));
        int source_position = -1;
        const auto direct = _scan_params->dest_sid_to_src_sid_without_trans.find(slot->id());
        if (direct != _scan_params->dest_sid_to_src_sid_without_trans.end()) {
            for (size_t i = 0; i < _source_tuple->slots().size(); ++i) {
                if (_source_tuple->slots()[i]->id() == direct->second) {
                    source_position = cast_set<int>(i);
                    break;
                }
            }
            if (source_position < 0) {
                return Status::InvalidArgument("Unknown load source slot {}", direct->second);
            }
        }
        _direct_source_positions.push_back(source_position);
        if (slot->is_sequence_col()) {
            _sequence_uid = slot->col_unique_id();
        }
    }
    // Destination predicates must run after conversions and error accounting. Passing them to
    // the source reader would both bind the wrong slots and change rejected-row statistics.
    return NativeTableReader::init({.projected_columns = std::move(_source_columns),
                                    .conjuncts = {},
                                    .format = options.format,
                                    .scan_params = options.scan_params,
                                    .io_ctx = options.io_ctx,
                                    .runtime_state = options.runtime_state,
                                    .scanner_profile = options.scanner_profile,
                                    .file_slot_descs = &_source_file_slots,
                                    .push_down_agg_type = TPushAggOp::NONE,
                                    .condition_cache_digest = 0});
}

Status LoadTableReader::_init_source_columns() {
    const auto& slots = _source_tuple->slots();
    for (size_t i = 0; i < slots.size(); ++i) {
        auto* slot = slots[i];
        ColumnDefinition column;
        column.identifier = Field::create_field<TYPE_STRING>(slot->col_name());
        column.name = slot->col_name();
        column.type = slot->type();
        const auto required =
                std::ranges::find_if(_scan_params->required_slots,
                                     [&](const auto& info) { return info.slot_id == slot->id(); });
        if (required == _scan_params->required_slots.end()) {
            return Status::InvalidArgument("Missing load source slot {} in required slots",
                                           slot->id());
        }
        if (required->is_file_slot) {
            _source_file_slots.push_back(slot);
        } else {
            column.is_partition_key = true;
            _partition_positions.push_back(cast_set<int>(i));
        }
        const auto default_it = _scan_params->default_value_of_src_slot.find(slot->id());
        if (default_it != _scan_params->default_value_of_src_slot.end() &&
            !default_it->second.nodes.empty()) {
            RETURN_IF_ERROR(VExpr::create_expr_tree(default_it->second, column.default_expr));
            const bool is_null_literal =
                    default_it->second.nodes.size() == 1 &&
                    default_it->second.nodes[0].node_type == TExprNodeType::NULL_LITERAL;
            if (!is_null_literal) {
                VExprContextSPtr expr;
                RETURN_IF_ERROR(VExpr::create_expr_tree(default_it->second, expr));
                RETURN_IF_ERROR(expr->prepare(_runtime_state, _source_row));
                RETURN_IF_ERROR(expr->open(_runtime_state));
                _source_defaults.emplace(i, std::move(expr));
            }
        }
        if (slot->is_skip_bitmap_col()) {
            _skip_bitmap_position = cast_set<int>(i);
        }
        if (_scan_params->__isset.sequence_map_col &&
            slot->col_name() == _scan_params->sequence_map_col) {
            _sequence_map_uid = slot->col_unique_id();
        }
        ProjectedColumnBuildContext context {
                .scan_params = _scan_params, .runtime_state = _runtime_state, .slot_desc = slot};
        if (_format == FileFormat::WAL) {
            if (slot->col_unique_id() < 0) {
                return Status::InternalError("WAL projected column {} has no valid unique id",
                                             column.name);
            }
            // WAL headers identify columns by stable unique id, including after a rename.
            column.identifier = Field::create_field<TYPE_INT>(slot->col_unique_id());
        } else {
            RETURN_IF_ERROR(annotate_projected_column(*required, &context, &column));
        }
        _source_columns.push_back(std::move(column));
    }
    return Status::OK();
}

Status LoadTableReader::prepare_split(const SplitReadOptions& options) {
    auto source_options = options;
    source_options.conjuncts = VExprContextSPtrs {};
    source_options.partition_prune_conjuncts.clear();
    source_options.condition_cache_digest = 0;
    source_options.all_runtime_filters_applied = true;
    const auto& range = options.current_range;
    if (_partition_positions.size() > range.columns_from_path.size()) {
        return Status::InvalidArgument("Load range has {} partition values for {} source slots",
                                       range.columns_from_path.size(), _partition_positions.size());
    }
    for (size_t i = 0; i < _partition_positions.size(); ++i) {
        const auto* slot = _source_tuple->slots()[_partition_positions[i]];
        auto column = slot->type()->create_column();
        const bool is_null = range.__isset.columns_from_path_is_null &&
                             i < range.columns_from_path_is_null.size() &&
                             range.columns_from_path_is_null[i];
        if (is_null) {
            column->insert_default();
        } else {
            Slice value(range.columns_from_path[i]);
            DataTypeSerDe::FormatOptions serde_options;
            RETURN_IF_ERROR(slot->type()->get_serde()->deserialize_one_cell_from_hive_text(
                    *column, value, serde_options));
        }
        Field field;
        column->get(0, field);
        source_options.partition_values.insert_or_assign(slot->col_name(), std::move(field));
    }
    return NativeTableReader::prepare_split(source_options);
}

Status LoadTableReader::refresh_conjuncts(VExprContextSPtrs, std::optional<uint64_t>, bool,
                                          std::shared_ptr<const format::PredicateSnapshot>) {
    return Status::OK();
}

Status LoadTableReader::_reject_row(size_t row, const std::string& reason) {
    RETURN_IF_ERROR(_runtime_state->append_error_msg_to_file(
            [&] { return _source.dump_one_line(row, _scan_params->num_of_columns_from_file); },
            [&] { return reason; }));
    ++_io_ctx->load_filtered_rows;
    return Status::OK();
}

Status LoadTableReader::_materialize_missing_values() {
    if (_skip_bitmap_position < 0 && _source_defaults.empty()) {
        return Status::OK();
    }
    const size_t rows = _source.rows();
    std::map<size_t, const std::vector<uint8_t>*> missing;
    // Translate presence metadata only through the mapper, while the physical reader is alive.
    const auto& fields = _data_reader.reader->missing_fields();
    for (const auto& mapping : _data_reader.column_mapper->mappings()) {
        if (mapping.file_local_id.has_value()) {
            const auto it = fields.find(LocalColumnId(*mapping.file_local_id));
            if (it != fields.end()) {
                missing.emplace(mapping.global_index.value(), &it->second);
            }
        }
    }
    if (_skip_bitmap_position >= 0) {
        auto bitmap = _source_tuple->slots()[_skip_bitmap_position]->type()->create_column();
        bitmap->insert_many_defaults(rows);
        auto& nullable = assert_cast<ColumnNullable&>(*bitmap);
        std::fill(nullable.get_null_map_data().begin(), nullable.get_null_map_data().end(), 0);
        auto& values = assert_cast<ColumnBitmap&>(nullable.get_nested_column()).get_data();
        auto keep = ColumnUInt8::create(rows, 1);
        for (const auto& [position, mask] : missing) {
            const auto* slot = _source_tuple->slots()[position];
            if (slot->is_skip_bitmap_col()) {
                continue;
            }
            for (size_t row = 0; row < rows; ++row) {
                if (!(*mask)[row]) {
                    continue;
                }
                if (slot->is_key() && !slot->is_auto_increment()) {
                    if (keep->get_data()[row]) {
                        RETURN_IF_ERROR(_reject_row(
                                row, fmt::format("Missing key column {} in flexible partial update",
                                                 slot->col_name())));
                        keep->get_data()[row] = 0;
                    }
                } else {
                    values[row].add(slot->col_unique_id());
                    if (_sequence_map_uid == slot->col_unique_id() && _sequence_uid >= 0) {
                        values[row].add(_sequence_uid);
                    }
                }
            }
        }
        _source.replace_by_position(_skip_bitmap_position, std::move(bitmap));
        const auto size = _source.columns();
        _source.insert({std::move(keep), std::make_shared<DataTypeUInt8>(), "load_valid"});
        RETURN_IF_ERROR(Block::filter_block(&_source, size, size));
    } else {
        for (const auto& [position, mask] : missing) {
            const auto expr = _source_defaults.find(position);
            if (expr == _source_defaults.end()) {
                continue;
            }
            ColumnPtr default_values;
            RETURN_IF_ERROR(expr->second->execute(&_source, default_values));
            default_values = default_values->convert_to_full_column_if_const();
            auto& input = _source.get_by_position(position);
            default_values = input.type->is_nullable() ? make_nullable(default_values)
                                                       : remove_nullable(default_values);
            auto result = input.type->create_column();
            for (size_t row = 0; row < rows; ++row) {
                result->insert_from((*mask)[row] ? *default_values : *input.column, row);
            }
            _source.replace_by_position(position, std::move(result));
        }
    }
    return Status::OK();
}

Status LoadTableReader::_validate_destination_column(size_t dest_index, const SlotDescriptor* slot,
                                                     const IColumn& column, size_t rows,
                                                     const std::vector<BitmapValue>* skip,
                                                     ColumnUInt8::MutablePtr* keep) {
    DCHECK(keep != nullptr);
    DCHECK(!is_column_const(column));
    const int source_position = _direct_source_positions[dest_index];
    const bool check_strict = _scan_params->strict_mode && source_position >= 0;
    const bool check_not_null = !slot->is_nullable();
    const auto* nullable_col = check_and_get_column<ColumnNullable>(column);
    if ((!check_strict && !check_not_null) || nullable_col == nullptr ||
        !nullable_col->has_null()) {
        return Status::OK();
    }
    const auto* null_map = nullable_col->get_null_map_data().data();
    const IColumn* src_col_ptr = nullptr;
    const NullMap::value_type* src_null_map = nullptr;
    if (check_strict) {
        src_col_ptr = _source.get_by_position(source_position).column.get();
        if (!check_not_null && (src_col_ptr == &column || src_col_ptr->only_null())) {
            // When dest is nullable, strict mode only rejects rows where src was
            // non-null and cast produced null. Skip when src is identical or all-null.
            return Status::OK();
        }
        if (const auto* src_nullable = check_and_get_column<ColumnNullable>(*src_col_ptr)) {
            src_null_map = src_nullable->get_null_map_data().data();
            if (!check_not_null &&
                (src_null_map == null_map || std::memcmp(src_null_map, null_map, rows) == 0)) {
                return Status::OK();
            }
        }
    }
    const auto col_uid = slot->col_unique_id();
    UInt8* keep_rows = *keep ? (*keep)->get_data().data() : nullptr;
    for (size_t row = 0; row < rows; ++row) {
        if ((keep_rows != nullptr && !keep_rows[row]) || !null_map[row] ||
            (skip != nullptr && (*skip)[row].contains(col_uid))) {
            continue;
        }
        const bool invalid_cast =
                check_strict &&
                (src_null_map != nullptr ? src_null_map[row] == 0 : !src_col_ptr->is_null_at(row));
        if (!invalid_cast && !check_not_null) {
            continue;
        }
        RETURN_IF_ERROR(
                _reject_row(row, fmt::format("Column {} {}", slot->col_name(),
                                             invalid_cast ? "cannot be converted in strict mode"
                                                          : "is NULL but is not nullable")));
        if (!*keep) {
            *keep = ColumnUInt8::create(rows, 1);
            keep_rows = (*keep)->get_data().data();
        }
        keep_rows[row] = 0;
    }
    return Status::OK();
}

Status LoadTableReader::_convert(Block* output) {
    if (_avro_load) {
        // Project after pre-filtering so aliases share the filtered columns and null maps.
        _avro_load->append_projections(_source, _avro_load->filter_projection_count,
                                       _avro_load->projections.size());
    }
    const size_t rows = _source.rows();
    ColumnUInt8::MutablePtr keep;
    const std::vector<BitmapValue>* skip = nullptr;
    if (_skip_bitmap_position >= 0) {
        const auto& nullable = assert_cast<const ColumnNullable&>(
                *_source.get_by_position(_skip_bitmap_position).column);
        skip = &assert_cast<const ColumnBitmap&>(nullable.get_nested_column()).get_data();
    }
    for (size_t i = 0; i < _destination_exprs.size(); ++i) {
        const auto* slot = _destination_tuple->slots()[i];
        ColumnPtr column;
        const auto& expr = _avro_load ? _avro_load->destinations[i] : _destination_exprs[i];
        RETURN_IF_ERROR(expr->execute(&_source, column));
        column = column->convert_to_full_column_if_const();

        RETURN_IF_ERROR(_validate_destination_column(i, slot, *column, rows, skip, &keep));
        column = slot->is_nullable() ? make_nullable(column) : remove_nullable(column);
        output->replace_by_position(i, std::move(column));
    }
    if (UNLIKELY(keep.get() != nullptr)) {
        const auto size = output->columns();
        output->insert({std::move(keep), std::make_shared<DataTypeUInt8>(), "load_valid"});
        RETURN_IF_ERROR(Block::filter_block(output, size, size));
    }
    return Status::OK();
}

Status LoadTableReader::validate_file_mapping(const TableColumnMapper& mapper) const {
    RETURN_IF_ERROR(NativeTableReader::validate_file_mapping(mapper));
    for (const auto& mapping : mapper.mappings()) {
        const auto position = mapping.global_index.value();
        if (mapping.file_local_id.has_value() || _projected_columns[position].is_partition_key) {
            continue;
        }
        const auto* slot = _source_tuple->slots()[position];
        // FE uses an empty expression for an explicit NULL default. An absent map entry instead
        // means the file source alias has no fallback and must not silently materialize as NULL.
        if (!_scan_params->default_value_of_src_slot.contains(slot->id())) {
            return Status::InternalError("failed to find default value expr for slot: {}",
                                         slot->col_name());
        }
    }
    return Status::OK();
}

Status LoadTableReader::prepare_output() {
    _avro_load.reset();
    if (_format != FileFormat::AVRO) {
        return Status::OK();
    }
    auto state = std::make_unique<AvroLoadState>();
    const auto count = _source_tuple->slots().size();
    state->sources.resize(count);
    state->destinations = _destination_exprs;
    for (const auto& mapping : _data_reader.column_mapper->mappings()) {
        auto& source = state->sources[mapping.global_index.value()];
        if (mapping.file_local_id.has_value()) {
            source.file_position =
                    _file_scan_request
                            ->non_predicate_position(LocalColumnId(*mapping.file_local_id))
                            .value();
            source.type = _data_reader.block_template.get_by_position(*source.file_position).type;
            source.text = std::make_unique<LoadTextNode>(source.type);
            source.scalar = remove_nullable(source.type)->get_serde();
        } else {
            source.lexical = true;
        }
    }
    for (const auto& [position, expr] : _source_defaults) {
        state->require_lexical(expr);
    }
    state->filters = _pre_filters;
    std::vector<AvroLoadState::Bindings> filters(_pre_filters.size());
    std::vector<AvroLoadState::Bindings> destinations(_destination_exprs.size());
    std::vector<const TExpr*> filter_trees;
    std::vector<const TExpr*> destination_trees;
    std::vector<size_t> path;
    for (size_t i = 0; i < _pre_filters.size(); ++i) {
        filter_trees.push_back(_scan_params->__isset.pre_filter_exprs_list
                                       ? &_scan_params->pre_filter_exprs_list[i]
                                       : &_scan_params->pre_filter_exprs);
        state->require_lexical(_pre_filters[i]);
        state->collect_bindings(_pre_filters[i], _pre_filters[i]->root(), path, filters[i], false);
    }
    state->filter_projection_count = state->projections.size();
    for (size_t i = 0; i < _destination_exprs.size(); ++i) {
        destination_trees.push_back(
                &_scan_params->expr_of_dest_slot.at(_destination_tuple->slots()[i]->id()));
        const auto& expr = _destination_exprs[i];
        if (expr->root()->children().empty()) {
            state->require_lexical(expr);
        }
        state->collect_bindings(expr, expr->root(), path, destinations[i], true);
    }
    state->assign_positions();
    RETURN_IF_ERROR(state->bind_expressions(*_source_tuple, filters, filter_trees, _runtime_state,
                                            _source_row, state->filters));
    RETURN_IF_ERROR(state->bind_expressions(*_source_tuple, destinations, destination_trees,
                                            _runtime_state, _source_row, state->destinations));
    _avro_load = std::move(state);
    return Status::OK();
}

Status LoadTableReader::_materialize_avro_source(size_t rows) {
    auto zone = cctz::utc_time_zone();
    DataTypeSerDe::FormatOptions options;
    // UTC retains distinct instants through lexical SET expressions, including DST folds and
    // historical session offsets that the destination text parser cannot accept as offsets.
    options.timezone = &zone;
    const auto& mappings = _data_reader.column_mapper->mappings();
    for (size_t position = 0; position < _avro_load->sources.size(); ++position) {
        const auto& source = _avro_load->sources[position];
        if (!source.file_position.has_value()) {
            ColumnPtr column;
            RETURN_IF_ERROR(_materialize_mapping_column(
                    mappings[position], &_data_reader.block_template, rows, &column));
            _source.replace_by_position(position, std::move(column));
            continue;
        }
        const auto input =
                _data_reader.block_template.get_by_position(*source.file_position).column;
        if (source.lexical) {
            _source.replace_by_position(position, source.render(input, rows, false, options));
        } else {
            _source.get_by_position(position) = {input, source.type,
                                                 _source_tuple->slots()[position]->col_name()};
        }
    }
    // Apply source VARCHAR bounds before appending hidden views. Only lexical consumers use
    // bounded source slots; a pure typed consumer never creates an unused VARCHAR column.
    for (size_t position = 0; position < mappings.size(); ++position) {
        if (_avro_load->sources[position].lexical &&
            _runtime_state->query_options().truncate_char_or_varchar_columns &&
            _should_truncate_char_or_varchar_column(mappings[position])) {
            const auto length = assert_cast<const DataTypeString&>(
                                        *remove_nullable(mappings[position].table_type))
                                        .len();
            _truncate_char_or_varchar_column(&_source, position, length);
        }
    }
    for (const auto& source : _avro_load->sources) {
        if (!source.file_position.has_value()) {
            continue;
        }
        const auto input =
                _data_reader.block_template.get_by_position(*source.file_position).column;
        if (source.typed && source.lexical) {
            _source.insert({input, source.type, "load_typed"});
        }
        if (source.json) {
            _source.insert({source.render(input, rows, true, options),
                            make_nullable(std::make_shared<DataTypeString>()), "load_json"});
        }
    }
    return Status::OK();
}

Status LoadTableReader::materialize_output(Block* block, size_t physical_rows) {
    _source = Block(_source_tuple->slots(), 0);
    if (_avro_load) {
        RETURN_IF_ERROR(_materialize_avro_source(physical_rows));
    } else {
        // Run the native table-schema stage before applying load defaults and row filters.
        RETURN_IF_ERROR(NativeTableReader::materialize_output(&_source, physical_rows));
    }
    RETURN_IF_ERROR(_materialize_missing_values());
    if (_avro_load) {
        // Predicates need their own projections before filtering. Delay destination work
        // until we know which rows survived.
        _avro_load->append_projections(_source, 0, _avro_load->filter_projection_count);
    }
    const auto rows = _source.rows();
    RETURN_IF_ERROR(VExprContext::filter_block(
            _avro_load ? _avro_load->filters : _pre_filters, &_source,
            _avro_load ? _avro_load->projection_start : _source.columns()));
    _io_ctx->load_unselected_rows += cast_set<int64_t>(rows - _source.rows());
    if (_source.rows() > 0) {
        RETURN_IF_ERROR(_convert(block));
    }
    _source.clear();
    return Status::OK();
}

Status LoadTableReader::abort_split() {
    _source.clear();
    return NativeTableReader::abort_split();
}

Status LoadTableReader::customize_file_scan_request(FileScanRequest* request) {
    // Decoders must reject malformed load records before source expressions run.
    request->reject_invalid_rows = true;
    request->track_missing_fields = _skip_bitmap_position >= 0 || !_source_defaults.empty();
    return Status::OK();
}

TableColumnMappingMode LoadTableReader::mapping_mode() const {
    return _format == FileFormat::WAL ? TableColumnMappingMode::BY_FIELD_ID
                                      : TableColumnMappingMode::BY_NAME;
}

Status LoadTableReader::create_file_reader(std::unique_ptr<FileReader>* reader) {
    if (_format == FileFormat::ARROW) {
        *reader = std::make_unique<arrow_stream::ArrowStreamReader>(
                _system_properties, _current_task->data_file, _io_ctx, _scanner_profile,
                _source_file_slots, _current_range_load_id);
        return Status::OK();
    }
    if (_format == FileFormat::WAL) {
        *reader = std::make_unique<wal::WalReader>(_system_properties, _current_task->data_file,
                                                   _io_ctx, _scanner_profile, _projected_columns);
        return Status::OK();
    }
    return NativeTableReader::create_file_reader(reader);
}

Status LoadTableReader::close() {
    if (_closed) {
        return Status::OK();
    }
    RETURN_IF_ERROR(NativeTableReader::close());
    _pre_filters.clear();
    _destination_exprs.clear();
    _source_defaults.clear();
    _avro_load.reset();
    _source.clear();
    _closed = true;
    return Status::OK();
}

} // namespace doris::format
