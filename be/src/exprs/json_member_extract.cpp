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

#include "exprs/json_member_extract.h"

#include <optional>
#include <string>
#include <string_view>
#include <typeinfo>

#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/primitive_type.h"
#include "core/value/jsonb_value.h"
#include "exprs/function_context.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "util/jsonb_parser_simd.h"
#include "util/jsonb_utils.h"

namespace doris {
namespace {

enum class MemberOutput { STRING, JSONB };

// Only the first occurrence of the requested top-level key is visible to ObjectVal::find.
// Borrow decoded strings from simdjson until the row has been completely validated. For
// other types, encode just the matched subtree so the normal JSON formatter handles it.
template <MemberOutput Output>
class JsonMemberWriter {
public:
    explicit JsonMemberWriter(std::string_view key) : _key(key) {}

    void reset() {
        _depth = 0;
        _seen = _capture = false;
        _string.reset();
        _value.reset();
    }

    bool writeKey(const char* data, uint8_t len) {
        if (_depth == 1) {
            _capture = !_seen && std::string_view(data, len) == _key;
            _seen |= _capture;
            return true;
        }
        return !_capture || _value.writeKey(data, len);
    }

    // Count all containers, even those outside the selected subtree. The underlying
    // JsonbWriter sees only the selected value and cannot enforce the document limit.
    bool writeStartObject() {
        return ++_depth <= MaxNestingLevel && (!_capture || _value.writeStartObject());
    }
    bool writeStartArray() {
        return ++_depth <= MaxNestingLevel && (!_capture || _value.writeStartArray());
    }
    bool writeEndObject() { return --_depth == 0 || !_capture || _value.writeEndObject(); }
    bool writeEndArray() {
        --_depth;
        return !_capture || _value.writeEndArray();
    }

    bool writeNull() {
        // Only the final STRING result can map JSON null directly to SQL NULL.
        return !_capture || (Output == MemberOutput::STRING && _depth == 1) || _value.writeNull();
    }
    bool writeStartString() {
        if (Output == MemberOutput::STRING && _capture && _depth == 1) {
            _string.emplace("");
            return true;
        }
        return !_capture || _value.writeStartString();
    }
    bool writeString(const char* data, size_t len) {
        if (Output == MemberOutput::STRING && _capture && _depth == 1) {
            _string.emplace(data, len);
            return true;
        }
        return !_capture || _value.writeString(data, len);
    }
    bool writeEndString() {
        return !_capture || (Output == MemberOutput::STRING && _depth == 1) ||
               _value.writeEndString();
    }

    bool writeBool(bool v) { return !_capture || _value.writeBool(v); }
    bool writeInt8(int8_t v) { return !_capture || _value.writeInt8(v); }
    bool writeInt16(int16_t v) { return !_capture || _value.writeInt16(v); }
    bool writeInt32(int32_t v) { return !_capture || _value.writeInt32(v); }
    bool writeInt64(int64_t v) { return !_capture || _value.writeInt64(v); }
    bool writeInt128(int128_t v) { return !_capture || _value.writeInt128(v); }
    bool writeDouble(double v) { return !_capture || _value.writeDouble(v); }

    bool append_if_present(ColumnString& out) {
        if constexpr (Output == MemberOutput::STRING) {
            if (_string) {
                out.insert_data(_string->data(), _string->size());
                return true;
            }
        }
        auto* encoded = _value.getOutput();
        if (encoded->getSize() == 0) {
            return false;
        }
        if constexpr (Output == MemberOutput::JSONB) {
            out.insert_data(encoded->getBuffer(), encoded->getSize());
        } else {
            out.insert_value(
                    JsonbToJson::jsonb_to_json_string(encoded->getBuffer(), encoded->getSize()));
        }
        return true;
    }

private:
    const std::string_view _key;
    JsonbWriter _value;
    std::optional<std::string_view> _string;
    int _depth = 0;
    bool _seen = false;
    bool _capture = false;
};

template <MemberOutput Output>
Status extract_member(const ColumnPtr& input, std::string_view key, size_t count,
                      ColumnPtr& result) {
    auto strings = ColumnString::create();
    auto nulls = ColumnUInt8::create(count, 0);
    strings->get_offsets().reserve(count);
    JsonMemberWriter<Output> writer(key);
    simdjson::ondemand::parser parser;
    for (size_t i = 0; i < count; ++i) {
        if (!input->is_null_at(i)) {
            const auto json = input->get_data_at(i);
            // Conservative bound on encoded size: the widest scalar is 17 bytes, each
            // container/string header is 5 and decoded text never expands beyond its input.
            if (json.size > JsonBinaryValue::MAX_LENGTH / 32) {
                return Status::OK();
            }
            Status st = JsonbParser::parse(json.data, json.size, writer, parser);
            if (!st.ok() && !st.is<ErrorCode::INVALID_ARGUMENT>()) {
                return st;
            }
            // Non-strict CAST maps an invalid document to NULL, even if the requested
            // member came before the error. Never append a partial result.
            if (st.ok() && writer.append_if_present(*strings)) {
                continue;
            }
        }
        strings->insert_default();
        nulls->get_data()[i] = 1;
    }
    result = ColumnNullable::create(std::move(strings), std::move(nulls));
    return Status::OK();
}

} // namespace

Status try_extract_json_member(const VExpr& cast, VExprContext* context, const Block* block,
                               size_t count, ColumnPtr& result) {
    // Match once per batch on the actual, possibly file-local, tree. A shared JSONB slot
    // must continue to use the existing projection, without reparsing its source.
    const auto& extract = *cast.children()[0];
    if (!extract.is_nullable() || extract.fn().binary_type != TFunctionBinaryType::BUILTIN ||
        extract.fn().name.function_name != "jsonb_extract" || extract.get_num_children() != 2 ||
        extract.data_type()->get_primitive_type() != TYPE_JSONB) {
        return Status::OK();
    }
    if (!cast.is_nullable()) {
        return Status::OK();
    }
    switch (cast.result_type()) {
    case TYPE_STRING:
    case TYPE_INT:
    case TYPE_BIGINT:
    case TYPE_DOUBLE:
    case TYPE_BOOLEAN:
    case TYPE_LARGEINT:
        break;
    default:
        return Status::OK();
    }
    const auto& inner = *extract.children()[0];
    const auto* literal = dynamic_cast<const VLiteral*>(extract.children()[1].get());
    // Localization replaces both ordinary casts together. A different cast class (e.g.
    // a schema evolution cast) can override conversion options independently of the context.
    if (typeid(inner) != typeid(cast) || inner.get_num_children() != 1 || !inner.is_nullable() ||
        inner.data_type()->get_primitive_type() != TYPE_JSONB || !literal ||
        !is_string_type(literal->data_type()->get_primitive_type()) ||
        literal->get_column_ptr()->is_null_at(0)) {
        return Status::OK();
    }
    const auto* slot = dynamic_cast<const VSlotRef*>(inner.children()[0].get());
    if (!slot || !slot->is_slot_ref() || !is_string_type(slot->data_type()->get_primitive_type()) ||
        !is_string_type(slot->execute_type(block)->get_primitive_type())) {
        return Status::OK();
    }
    const auto* from = context->fn_context(inner.fn_context_index());
    const auto* to = context->fn_context(cast.fn_context_index());
    if (from->enable_strict_mode() || from->string_as_jsonb_string() || to->enable_strict_mode() ||
        to->jsonb_string_as_string()) {
        return Status::OK();
    }
    // JsonbPath decodes escapes in place. The literal can be shared across batches and clones.
    std::string raw = literal->get_column_ptr()->get_data_at(0).to_string();
    JsonbPath path;
    if (!path.seek(raw.data(), raw.size()) || path.get_leg_vector_size() != 1 ||
        path.is_wildcard() || path.is_supper_wildcard()) {
        return Status::OK();
    }
    const auto* leg = path.get_leg_from_leg_vector(0);
    if (leg->type != MEMBER_CODE || leg->is_wildcard) {
        return Status::OK();
    }
    std::string_view key(leg->leg_ptr, leg->leg_len);
    // ObjectVal::find uses strncmp, which stops at an embedded zero.
    if (key.find('\0') != std::string_view::npos) {
        return Status::OK();
    }
    ColumnPtr input;
    RETURN_IF_ERROR(slot->execute_column(context, block, nullptr, count, input));
    if (is_column_const(*input)) {
        return Status::OK();
    }
    if (cast.result_type() == TYPE_STRING) {
        return extract_member<MemberOutput::STRING>(input, key, count, result);
    }
    return extract_member<MemberOutput::JSONB>(input, key, count, result);
}
} // namespace doris
