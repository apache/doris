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

#pragma once

#include "core/column/column_struct.h"
#include "core/data_type/data_type_struct.h"
#include "exprs/function/ai/ai_functions.h"
#include "util/jsonb_utils.h"

namespace doris {

class FunctionAIRerank : public AIFunction<FunctionAIRerank> {
public:
    static constexpr auto name = "ai_rerank";
    static constexpr size_t number_of_arguments = 0;

    static FunctionPtr create() { return std::make_shared<FunctionAIRerank>(); }

    bool is_variadic() const override { return true; }
    bool use_default_implementation_for_constants() const override { return false; }
    ColumnNumbers get_arguments_that_are_always_constant() const override { return {0, 3}; }

    DataTypePtr get_nested_return_type_impl(const DataTypes& /*arguments*/) const {
        auto entry = std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeInt32>()),
                           make_nullable(std::make_shared<DataTypeFloat64>())},
                Strings {"index", "relevance_score"});
        return std::make_shared<DataTypeArray>(make_nullable(entry));
    }

    using PreparedFunctionImpl::execute;

    Status execute(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                   uint32_t result, size_t input_rows_count, const AIResource& config,
                   std::shared_ptr<AIAdapter>& adapter) const {
        const auto& query = block.get_by_position(arguments[1]);
        const auto& documents = block.get_by_position(arguments[2]);
        const auto* option = arguments.size() == 4 ? &block.get_by_position(arguments[3]) : nullptr;
        ColumnUInt8::MutablePtr null_map;
        if (block.get_by_position(result).type->is_nullable()) {
            null_map = ColumnUInt8::create(input_rows_count, 0);
            for (size_t i = 1; i < arguments.size(); ++i) {
                const auto& arg = block.get_by_position(arguments[i]);
                if (arg.type->is_nullable()) {
                    const auto& [column, is_const] = unpack_if_const(arg.column);
                    const auto& nullable = assert_cast<const ColumnNullable&>(*column);
                    VectorizedUtils::update_null_map(null_map->get_data(),
                                                     nullable.get_null_map_data(), is_const);
                }
            }
        }
        record_input(context, input_rows_count, null_map);
        if (null_map && !simd::contain_zero(null_map->get_data().data(), input_rows_count)) {
            block.get_by_position(result).column =
                    block.get_by_position(result).type->create_column_const(input_rows_count,
                                                                            Field());
            return Status::OK();
        }

        rapidjson::Document parameters;
        if (option) {
            RETURN_IF_ERROR(read_rerank_value(option->type->get_primitive_type(),
                                              option->column->get_data_at(0), parameters));
            if (!parameters.IsObject()) {
                return Status::InvalidArgument("ai_rerank option must be a JSON object");
            }
        }

        const auto& [column, is_const] = unpack_if_const(documents.column);
        const auto& arrays = assert_cast<const ColumnArray&>(*remove_nullable(column));
        const auto& elements = arrays.get_data();
        const auto& array_type =
                assert_cast<const DataTypeArray&>(*remove_nullable(documents.type));
        const auto item_type = array_type.get_nested_type()->get_primitive_type();
        auto indices = ColumnInt32::create();
        auto scores = ColumnFloat64::create();
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->reserve(input_rows_count);
        const auto& statistics = get_executor(context)->statistics();
        std::vector<int32_t> orig_indices;
        std::vector<std::pair<int32_t, double>> results;
        for (size_t row = 0; row < input_rows_count; ++row) {
            size_t pos = is_const ? 0 : row;
            if ((null_map && null_map->get_data()[row]) || arrays.size_at(pos) == 0) {
                offsets->insert_value(indices->size());
                continue;
            }
            rapidjson::Document docs(rapidjson::kArrayType);
            auto& allocator = docs.GetAllocator();
            orig_indices.clear();
            size_t begin = arrays.offset_at(pos);
            for (size_t i = begin; i < arrays.get_offsets()[pos]; ++i) {
                if (elements.is_null_at(i)) {
                    continue;
                }
                rapidjson::Document doc(&allocator);
                RETURN_IF_ERROR(read_rerank_value(item_type, elements.get_data_at(i), doc));
                docs.PushBack(doc.Move(), allocator);
                orig_indices.push_back(static_cast<int32_t>(i - begin));
            }
            if (!orig_indices.empty()) {
                rapidjson::Document q;
                RETURN_IF_ERROR(read_rerank_value(query.type->get_primitive_type(),
                                                  query.column->get_data_at(row), q));
                std::string body;
                RETURN_IF_ERROR(adapter->build_rerank_request(
                        q, docs, option ? &parameters : nullptr, body));
                std::string response;
                RETURN_IF_ERROR(send_request_to_llm(body, response, config, adapter, context));
                const auto start = statistics ? MonotonicNanos() : 0;
                Status status =
                        adapter->parse_rerank_response(response, orig_indices.size(), results);
                if (statistics) {
                    statistics->record_parse(MonotonicNanos() - start, !status.ok());
                }
                RETURN_IF_ERROR(status);
                for (const auto& [index, score] : results) {
                    indices->insert_value(orig_indices[index]);
                    scores->insert_value(score);
                }
            }
            offsets->insert_value(indices->size());
        }

        auto entries = ColumnStruct::create(
                Columns {make_nullable(std::move(indices)), make_nullable(std::move(scores))});
        ColumnPtr output =
                ColumnArray::create(make_nullable(std::move(entries)), std::move(offsets));
        if (null_map) {
            output = ColumnNullable::create(output, std::move(null_map));
        }
        block.replace_by_position(result, std::move(output));
        return Status::OK();
    }

private:
    static Status read_rerank_value(PrimitiveType type, StringRef value, rapidjson::Document& doc) {
        switch (type) {
        case TYPE_STRING:
        case TYPE_VARCHAR:
        case TYPE_CHAR:
            doc.SetString(value.data, static_cast<rapidjson::SizeType>(value.size));
            return Status::OK();
        case TYPE_JSONB: {
            auto json = JsonbToJson::jsonb_to_json_string(value.data, value.size);
            doc.Parse(json.data(), json.size());
            if (doc.HasParseError()) {
                return Status::InvalidArgument("Invalid JSON in ai_rerank argument");
            }
            return Status::OK();
        }
        default:
            return Status::InvalidArgument("Expected STRING or JSON in ai_rerank");
        }
    }
};

} // namespace doris
