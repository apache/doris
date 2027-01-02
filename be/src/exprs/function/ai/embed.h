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

#include <glog/logging.h>
#include <rapidjson/document.h>

#include <string_view>
#include <utility>
#include <variant>

#include "common/config.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"
#include "cpp/obj-storage/client/obj_storage_client_factory.h"
#include "exprs/function/ai/ai_functions.h"
#include "io/object_storage/be_obj_storage_config_parser.h"
#include "util/defer_op.h"
#include "util/jsonb_utils.h"
#include "util/s3_uri.h"

namespace doris {
class FunctionEmbed : public AIFunction<FunctionEmbed> {
public:
    static constexpr auto name = "embed";

    static constexpr size_t base_arguments = 2;

    static constexpr auto system_prompt = "";

    DataTypePtr get_nested_return_type_impl(const DataTypes& /*arguments*/) const {
        return std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>()));
    }

    using PreparedFunctionImpl::execute;

    AIResource select_ai_resource(const TAIResource& resource, PrimitiveType input_type) const {
        bool has_complete_multimodal_embed_properties = _has_complete_resource_properties(
                resource.embed_mm_endpoint, resource.embed_mm_provider_type,
                resource.embed_mm_model_name, resource.embed_mm_api_key);
        if ((input_type == PrimitiveType::TYPE_JSONB || input_type == PrimitiveType::TYPE_ARRAY) &&
            has_complete_multimodal_embed_properties) {
            return AIResource::from_multimodal_embed(resource);
        }
        bool has_complete_embed_properties = _has_complete_resource_properties(
                resource.embed_endpoint, resource.embed_provider_type, resource.embed_model_name,
                resource.embed_api_key);
        return has_complete_embed_properties ? AIResource::from_embed(resource)
                                             : AIResource(resource);
    }

    Status execute(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                   uint32_t result, size_t logical_rows, const AIResource& config,
                   std::shared_ptr<AIAdapter>& adapter,
                   const rapidjson::Value* option = nullptr) const {
        const auto& input = block.get_by_position(arguments[1]);
        // For an all-constant call the framework unwraps one input row but keeps the resource constant.
        const size_t input_rows_count = input.column->size();
        ColumnUInt8::MutablePtr result_null_map;
        if (input.type->is_nullable()) {
            const auto& [column, is_const] = unpack_if_const(input.column);
            const auto& nullable =
                    assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(*column);
            result_null_map = ColumnUInt8::create(input_rows_count, 0);
            VectorizedUtils::update_null_map(result_null_map->get_data(),
                                             nullable.get_null_map_data(), is_const);
        }

        record_input(context, logical_rows, result_null_map);

        if (result_null_map &&
            !simd::contain_zero(result_null_map->get_data().data(), input_rows_count)) {
            block.get_by_position(result).column =
                    block.get_by_position(result).type->create_column_const(input_rows_count,
                                                                            Field());
            return Status::OK();
        }

        ColumnPtr input_column =
                input.unnest_nullable(input.type->is_nullable() ? input.get_nullable_column_info()
                                                                : NullableColumnInfo {},
                                      false)
                        .column;
        PrimitiveType input_type = remove_nullable(input.type)->get_primitive_type();
        if (input_type == PrimitiveType::TYPE_JSONB) {
            return _execute_multimodal_embed(context, block, result, input_rows_count, config,
                                             adapter, input_column, std::move(result_null_map),
                                             false /* is_fused */, option);
        }
        if (input_type == PrimitiveType::TYPE_ARRAY) {
            const auto& array_type =
                    assert_cast<const DataTypeArray&>(*remove_nullable(input.type));
            if (remove_nullable(array_type.get_nested_type())->get_primitive_type() !=
                PrimitiveType::TYPE_JSONB) {
                return Status::InvalidArgument(
                        "Function EMBED expects ARRAY<JSON> for fused multimodal embed, but got "
                        "type {}",
                        input.type->get_name());
            }
            return _execute_multimodal_embed(context, block, result, input_rows_count, config,
                                             adapter, input_column, std::move(result_null_map),
                                             true /* is_fused */, option);
        }
        if (input_type == PrimitiveType::TYPE_STRING || input_type == PrimitiveType::TYPE_VARCHAR ||
            input_type == PrimitiveType::TYPE_CHAR) {
            return _execute_text_embed(context, block, result, input_rows_count, config, adapter,
                                       input_column, std::move(result_null_map), option);
        }
        return Status::InvalidArgument(
                "Function EMBED expects the second argument to be STRING, JSON, or ARRAY<JSON>, "
                "but got type {}",
                input.type->get_name());
    }

    static FunctionPtr create() { return std::make_shared<FunctionEmbed>(); }

private:
    static bool _has_complete_resource_properties(std::string_view endpoint,
                                                  std::string_view provider_type,
                                                  std::string_view model_name,
                                                  std::string_view api_key) {
        return !endpoint.empty() && !provider_type.empty() && !model_name.empty() &&
               (provider_type == "LOCAL" || !api_key.empty());
    }

    static int32_t _get_embed_max_batch_size(FunctionContext* context) {
        QueryContext* query_ctx = context->state()->get_query_ctx();
        DORIS_CHECK(query_ctx != nullptr);

        return query_ctx->query_options().embed_max_batch_size;
    }

    Status _execute_text_embed(FunctionContext* context, Block& block, uint32_t result,
                               size_t input_rows_count, const AIResource& config,
                               std::shared_ptr<AIAdapter>& adapter, const ColumnPtr& input_column,
                               ColumnUInt8::MutablePtr result_null_map,
                               const rapidjson::Value* option) const {
        auto col_result = ColumnArray::create(
                ColumnNullable::create(ColumnFloat32::create(), ColumnUInt8::create()));
        std::vector<std::string> batch_prompts;
        size_t current_batch_size = 0;
        const int32_t max_batch_size = _get_embed_max_batch_size(context);
        const size_t max_context_window_size =
                static_cast<size_t>(get_ai_context_window_size(context));
        const NullMap* null_map = result_null_map ? &result_null_map->get_data() : nullptr;
        const Columns prompt_columns {input_column};

        for (size_t i = 0; i < input_rows_count; ++i) {
            if (null_map && (*null_map)[i]) {
                continue;
            }

            std::string prompt;
            RETURN_IF_ERROR(build_prompt(prompt_columns, i, prompt));

            const size_t prompt_size = prompt.size();

            if (prompt_size > max_context_window_size) {
                // flush history batch
                RETURN_IF_ERROR(_flush_text_embedding_batch(batch_prompts, *col_result, config,
                                                            adapter, context, option));
                current_batch_size = 0;

                batch_prompts.emplace_back(std::move(prompt));
                RETURN_IF_ERROR(_flush_text_embedding_batch(batch_prompts, *col_result, config,
                                                            adapter, context, option));
                continue;
            }

            if (!batch_prompts.empty() &&
                (current_batch_size + prompt_size > max_context_window_size ||
                 batch_prompts.size() >= static_cast<size_t>(max_batch_size))) {
                RETURN_IF_ERROR(_flush_text_embedding_batch(batch_prompts, *col_result, config,
                                                            adapter, context, option));
                current_batch_size = 0;
            }

            batch_prompts.emplace_back(std::move(prompt));
            current_batch_size += prompt_size;
        }

        RETURN_IF_ERROR(_flush_text_embedding_batch(batch_prompts, *col_result, config, adapter,
                                                    context, option));

        block.replace_by_position(result, _expand_and_wrap_nullable_result(
                                                  std::move(col_result), std::move(result_null_map),
                                                  input_rows_count));
        return Status::OK();
    }

    Status _parse_multimodal_item(const IColumn& json_column, size_t row_idx, int64_t ttl_seconds,
                                  MultimodalInputItem& item) const {
        rapidjson::Document file_input;
        RETURN_IF_ERROR(_parse_file_input(json_column, row_idx, file_input));

        std::string content_type;
        MultimodalType media_type;
        RETURN_IF_ERROR(_infer_media_type(file_input, content_type, media_type));

        std::string media_input;
        if (media_type == MultimodalType::TEXT) {
            RETURN_IF_ERROR(_get_required_string_field(file_input, "text", media_input));
        } else {
            RETURN_IF_ERROR(_resolve_media_url(file_input, ttl_seconds, media_input));
        }

        item = {media_type, std::move(media_input), std::move(content_type)};
        return Status::OK();
    }

    Status _execute_multimodal_embed(FunctionContext* context, Block& block, uint32_t result,
                                     size_t input_rows_count, const AIResource& config,
                                     std::shared_ptr<AIAdapter>& adapter,
                                     const ColumnPtr& input_column,
                                     ColumnUInt8::MutablePtr result_null_map, bool is_fused,
                                     const rapidjson::Value* option) const {
        auto col_result = ColumnArray::create(
                ColumnNullable::create(ColumnFloat32::create(), ColumnUInt8::create()));
        const int32_t max_batch_size = _get_embed_max_batch_size(context);
        std::vector<std::vector<MultimodalInputItem>> batch_inputs;
        batch_inputs.reserve(
                std::min<size_t>(input_rows_count, static_cast<size_t>(max_batch_size)));
        const NullMap* null_map = result_null_map ? &result_null_map->get_data() : nullptr;

        int64_t ttl_seconds = 3600;
        QueryContext* query_ctx = context->state()->get_query_ctx();
        if (query_ctx && query_ctx->query_options().__isset.file_presigned_url_ttl_seconds) {
            ttl_seconds = query_ctx->query_options().file_presigned_url_ttl_seconds;
            if (ttl_seconds <= 0) {
                ttl_seconds = 3600;
            }
        }

        struct FusedArrayView {
            const ColumnArray::Offsets64* offsets = nullptr;
            const ColumnNullable* nested_nullable = nullptr;
            const IColumn* json_column = nullptr;
            bool is_const = false;
        } fused_view;
        if (is_fused) {
            const auto& [unpacked_col, is_const] = unpack_if_const(input_column);
            const auto& col_array = assert_cast<const ColumnArray&>(*unpacked_col);
            const IColumn& nested_col = col_array.get_data();
            fused_view.offsets = &col_array.get_offsets();
            fused_view.nested_nullable = check_and_get_column<ColumnNullable>(nested_col);
            fused_view.json_column = fused_view.nested_nullable
                                             ? &fused_view.nested_nullable->get_nested_column()
                                             : &nested_col;
            fused_view.is_const = is_const;
        }

        for (size_t i = 0; i < input_rows_count; ++i) {
            if (null_map && (*null_map)[i]) {
                continue;
            }

            std::vector<MultimodalInputItem> row_items;
            if (!is_fused) {
                MultimodalInputItem item;
                RETURN_IF_ERROR(_parse_multimodal_item(*input_column, i, ttl_seconds, item));
                row_items.emplace_back(std::move(item));
            } else {
                const size_t array_idx = index_check_const(i, fused_view.is_const);
                const size_t start = array_idx == 0 ? 0 : (*fused_view.offsets)[array_idx - 1];
                const size_t end = (*fused_view.offsets)[array_idx];
                if (start == end) {
                    return Status::InvalidArgument(
                            "Function EMBED fused multimodal array can not be empty");
                }
                row_items.reserve(end - start);
                for (size_t j = start; j < end; ++j) {
                    if (fused_view.nested_nullable && fused_view.nested_nullable->is_null_at(j)) {
                        return Status::InvalidArgument(
                                "Function EMBED fused multimodal array can not contain NULL "
                                "element");
                    }
                    MultimodalInputItem item;
                    RETURN_IF_ERROR(
                            _parse_multimodal_item(*fused_view.json_column, j, ttl_seconds, item));
                    row_items.emplace_back(std::move(item));
                }
            }

            if (!batch_inputs.empty() &&
                batch_inputs.size() >= static_cast<size_t>(max_batch_size)) {
                RETURN_IF_ERROR(_flush_multimodal_embedding_batch(
                        batch_inputs, is_fused, *col_result, config, adapter, context, option));
            }

            batch_inputs.emplace_back(std::move(row_items));
        }

        RETURN_IF_ERROR(_flush_multimodal_embedding_batch(batch_inputs, is_fused, *col_result,
                                                          config, adapter, context, option));

        block.replace_by_position(result, _expand_and_wrap_nullable_result(
                                                  std::move(col_result), std::move(result_null_map),
                                                  input_rows_count));
        return Status::OK();
    }

    // EMBED-private helper.
    // Sends one embedding request with a prebuilt request body and validates returned row count.
    Status _execute_prebuilt_embedding_request(const std::string& request_body,
                                               std::vector<std::vector<float>>& results,
                                               size_t expected_size, const AIResource& config,
                                               std::shared_ptr<AIAdapter>& adapter,
                                               FunctionContext* context) const {
        std::string response;
#ifdef BE_TEST
        if (config.provider_type == "MOCK") {
            results.clear();
            results.reserve(expected_size);
            for (size_t i = 0; i < expected_size; ++i) {
                results.emplace_back(std::initializer_list<float> {0, 1, 2, 3, 4});
            }
            return Status::OK();
        }
#endif

        RETURN_IF_ERROR(
                this->send_request_to_llm(request_body, response, config, adapter, context));

        const auto& statistics = get_executor(context)->statistics();
        const auto parse_start = statistics ? MonotonicNanos() : 0;
        bool parse_failed = true;
        Defer record_parse([&] {
            if (statistics) {
                statistics->record_parse(MonotonicNanos() - parse_start, parse_failed);
            }
        });
        RETURN_IF_ERROR(adapter->parse_embedding_response(response, results));
        if (results.empty()) {
            return Status::InternalError("AI returned empty result");
        }
        if (results.size() != expected_size) [[unlikely]] {
            return Status::InternalError(
                    "AI embedding returned {} results, but {} inputs were sent", results.size(),
                    expected_size);
        }
        parse_failed = false;
        return Status::OK();
    }

    // EMBED-private helper.
    // Flushes one accumulated text embedding batch into the output array column.
    Status _flush_text_embedding_batch(std::vector<std::string>& batch_prompts,
                                       ColumnArray& col_result, const AIResource& config,
                                       std::shared_ptr<AIAdapter>& adapter,
                                       FunctionContext* context,
                                       const rapidjson::Value* option) const {
        if (batch_prompts.empty()) {
            return Status::OK();
        }

        std::string request_body;
        RETURN_IF_ERROR(adapter->build_embedding_request(batch_prompts, request_body, option));
        std::vector<std::vector<float>> batch_results;
        RETURN_IF_ERROR(_execute_prebuilt_embedding_request(
                request_body, batch_results, batch_prompts.size(), config, adapter, context));
        for (const auto& batch_result : batch_results) {
            _insert_embedding_result(col_result, batch_result);
        }
        batch_prompts.clear();
        return Status::OK();
    }

    // EMBED-private helper.
    // Flushes one accumulated multimodal or fused multimodal embedding batch into col_result.
    Status _flush_multimodal_embedding_batch(
            std::vector<std::vector<MultimodalInputItem>>& batch_inputs, bool is_fused,
            ColumnArray& col_result, const AIResource& config, std::shared_ptr<AIAdapter>& adapter,
            FunctionContext* context, const rapidjson::Value* option) const {
        if (batch_inputs.empty()) {
            return Status::OK();
        }

        std::string request_body;
        if (is_fused) {
            RETURN_IF_ERROR(adapter->build_fused_multimodal_embedding_request(
                    batch_inputs, request_body, option));
        } else {
            std::vector<MultimodalType> media_types;
            std::vector<std::string> media_urls;
            std::vector<std::string> media_content_types;
            media_types.reserve(batch_inputs.size());
            media_urls.reserve(batch_inputs.size());
            media_content_types.reserve(batch_inputs.size());
            for (auto& row : batch_inputs) {
                media_types.push_back(row[0].type);
                media_urls.push_back(std::move(row[0].value));
                media_content_types.push_back(std::move(row[0].content_type));
            }
            RETURN_IF_ERROR(adapter->build_multimodal_embedding_request(
                    media_types, media_urls, media_content_types, request_body, option));
        }

        std::vector<std::vector<float>> batch_results;
        RETURN_IF_ERROR(_execute_prebuilt_embedding_request(
                request_body, batch_results, batch_inputs.size(), config, adapter, context));
        for (const auto& batch_result : batch_results) {
            _insert_embedding_result(col_result, batch_result);
        }
        batch_inputs.clear();
        return Status::OK();
    }

    static void _insert_embedding_result(ColumnArray& col_array,
                                         const std::vector<float>& float_result) {
        auto& offsets = col_array.get_offsets();
        auto& nested_nullable_col = assert_cast<ColumnNullable&>(col_array.get_data());
        auto& nested_col =
                assert_cast<ColumnFloat32&>(*(nested_nullable_col.get_nested_column_ptr()));
        nested_col.reserve(nested_col.size() + float_result.size());

        size_t current_offset = nested_col.size();
        nested_col.insert_many_raw_data(reinterpret_cast<const char*>(float_result.data()),
                                        float_result.size());
        offsets.push_back(current_offset + float_result.size());
        auto& null_map = nested_nullable_col.get_null_map_column();
        null_map.insert_many_vals(0, float_result.size());
    }

    static ColumnPtr _expand_and_wrap_nullable_result(ColumnArray::MutablePtr result,
                                                      ColumnUInt8::MutablePtr result_null_map,
                                                      size_t input_rows_count) {
        if (!result_null_map) {
            return result;
        }

        auto& offsets = result->get_offsets();
        size_t compact_row = offsets.size();
        offsets.resize(input_rows_count);
        // For example, embedding rows 1 and 3 produces compact offsets [5, 10]. Given
        // result_null_map [1, 0, 1, 0, 1], expand them to [0, 5, 5, 10, 10], where NULL rows
        // reuse the previous offset. Fill backwards to avoid overwriting unread compact offsets.
        for (size_t row = input_rows_count; row-- > 0;) {
            if (result_null_map->get_data()[row]) {
                offsets[row] = compact_row == 0 ? 0 : offsets[compact_row - 1];
            } else {
                offsets[row] = offsets[--compact_row];
            }
        }
        return ColumnNullable::create(std::move(result), std::move(result_null_map));
    }

    static bool _starts_with_ignore_case(std::string_view s, std::string_view prefix) {
        if (s.size() < prefix.size()) {
            return false;
        }
        return std::equal(prefix.begin(), prefix.end(), s.begin(), [](char a, char b) {
            return std::tolower(static_cast<unsigned char>(a)) ==
                   std::tolower(static_cast<unsigned char>(b));
        });
    }

    static Status _infer_media_type(const rapidjson::Value& file_input, std::string& content_type,
                                    MultimodalType& media_type) {
        RETURN_IF_ERROR(_get_required_string_field(file_input, "content_type", content_type));

        if (_starts_with_ignore_case(content_type, "image/")) {
            media_type = MultimodalType::IMAGE;
            return Status::OK();
        } else if (_starts_with_ignore_case(content_type, "video/")) {
            media_type = MultimodalType::VIDEO;
            return Status::OK();
        } else if (_starts_with_ignore_case(content_type, "audio/")) {
            media_type = MultimodalType::AUDIO;
            return Status::OK();
        } else if (iequal(content_type, "text")) {
            media_type = MultimodalType::TEXT;
            return Status::OK();
        }

        return Status::InvalidArgument("Unsupported content_type for EMBED: {}", content_type);
    }

    // Parse the FILE-like JSONB argument into a JSON object for downstream field reads.
    static Status _parse_file_input(const IColumn& file_column, size_t row_num,
                                    rapidjson::Document& file_input) {
        StringRef file_ref = file_column.get_data_at(row_num);
        std::string file_json = JsonbToJson::jsonb_to_json_string(file_ref.data, file_ref.size);
        file_input.Parse(file_json.data(), file_json.size());
        if (file_input.HasParseError() || !file_input.IsObject()) {
            return Status::InvalidArgument("EMBED file json input must be a valid JSON object");
        }
        return Status::OK();
    }

    // TODO(lzq): After support FILE type, We should use the interface provided by FILE to get the fields
    // replacing this function
    static Status _get_required_string_field(const rapidjson::Value& obj, const char* field_name,
                                             std::string& value) {
        auto iter = obj.FindMember(field_name);
        if (iter == obj.MemberEnd() || !iter->value.IsString()) {
            return Status::InvalidArgument(
                    "EMBED file json field '{}' is required and must be a string", field_name);
        }
        value.assign(iter->value.GetString(), iter->value.GetStringLength());
        if (value.empty()) {
            return Status::InvalidArgument("EMBED file json field '{}' can not be empty",
                                           field_name);
        }
        return Status::OK();
    }

    static Status read_s3_properties(const rapidjson::Value& file_input,
                                     std::map<std::string, std::string>& properties) {
        properties.emplace("provider", "AWS");
        RETURN_IF_ERROR(
                _get_required_string_field(file_input, "endpoint", properties["AWS_ENDPOINT"]));
        RETURN_IF_ERROR(_get_required_string_field(file_input, "region", properties["AWS_REGION"]));
        const std::pair<const char*, const char*> credentials[] = {
                {"ak", "AWS_ACCESS_KEY"},
                {"sk", "AWS_SECRET_KEY"},
                {"role_arn", "AWS_ROLE_ARN"},
                {"external_id", "AWS_EXTERNAL_ID"}};
        for (auto [field, property] : credentials) {
            auto it = file_input.FindMember(field);
            if (it != file_input.MemberEnd() && !it->value.IsNull()) {
                if (!it->value.IsString()) {
                    return Status::InvalidArgument("EMBED file json field '{}' must be a string",
                                                   field);
                }
                properties.emplace(property, it->value.GetString());
            }
        }
        return Status::OK();
    }

    Status _resolve_media_url(const rapidjson::Value& file_input, int64_t ttl_seconds,
                              std::string& media_url) const {
        std::string uri;
        RETURN_IF_ERROR(_get_required_string_field(file_input, "uri", uri));

        // If it's a direct http/https URL, use it as-is
        if (_starts_with_ignore_case(uri, "http://") || _starts_with_ignore_case(uri, "https://")) {
            media_url = uri;
            return Status::OK();
        }

        std::map<std::string, std::string> properties;
        RETURN_IF_ERROR(read_s3_properties(file_input, properties));
        S3URI s3_uri(uri);
        RETURN_IF_ERROR(s3_uri.parse());
        auto resource = DORIS_TRY(parse_be_obj_storage_config(properties, s3_uri.get_bucket()));
        auto result =
                ObjStorageClientFactory::instance().create(resource.client, true, resource.bucket);
        if (!result.client) {
            if (result.unsupported) {
                return Status::NotSupported("{}", result.error);
            }
            return Status::InvalidArgument<false>(result.error);
        }
        media_url = result.client->generate_presigned_url(
                {.bucket = resource.bucket, .key = s3_uri.get_key()}, ttl_seconds);
        return Status::OK();
    }
};

}; // namespace doris
