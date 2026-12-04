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

#include "format/arrow/arrow_utils.h"

#include <arrow/array.h>
#include <arrow/pretty_print.h>
#include <arrow/status.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>

#include <algorithm>

#include "core/custom_allocator.h"

namespace doris {

bool arrow_type_contains_date(const arrow::DataType& type) {
    if (type.id() == arrow::Type::DATE32 || type.id() == arrow::Type::DATE64) {
        return true;
    }
    return std::ranges::any_of(type.fields(), [](const auto& field) {
        return arrow_type_contains_date(*field->type());
    });
}

namespace {

class LegacyDorisDateValidator {
public:
    explicit LegacyDorisDateValidator(const arrow::Array& array) : _array(array) {
        const auto add_child = [&](const std::shared_ptr<arrow::Array>& child) {
            if (arrow_type_contains_date(*child->type())) {
                _children.emplace_back(*child);
            }
        };
        switch (array.type_id()) {
        case arrow::Type::STRUCT:
            for (const auto& child : static_cast<const arrow::StructArray&>(array).fields()) {
                add_child(child);
            }
            break;
        case arrow::Type::LIST:
            add_child(static_cast<const arrow::ListArray&>(array).values());
            break;
        case arrow::Type::LARGE_LIST:
            add_child(static_cast<const arrow::LargeListArray&>(array).values());
            break;
        case arrow::Type::FIXED_SIZE_LIST:
            add_child(static_cast<const arrow::FixedSizeListArray&>(array).values());
            break;
        case arrow::Type::MAP: {
            const auto& map = static_cast<const arrow::MapArray&>(array);
            add_child(map.keys());
            add_child(map.items());
            break;
        }
        default:
            break;
        }
    }

    Status validate(int64_t begin, int64_t end) const {
        // Basic Arrow validation checks the first/last offsets, but an intermediate offset
        // such as [0, INT_MAX, 2] can still escape a two-element child buffer.
        if (begin < 0 || end < begin || end > _array.length()) {
            return Status::InvalidArgument(
                    "Invalid Remote Doris Arrow child range [{}, {}) "
                    "for array length {}",
                    begin, end, _array.length());
        }
        for (int64_t row = begin; row < end; ++row) {
            // A NULL container hides its physical children, including MAP keys. Checking every
            // child buffer would reject an invisible year-zero payload beneath a NULL parent.
            if (_array.IsNull(row)) {
                continue;
            }
            if (_array.type_id() == arrow::Type::DATE32 ||
                _array.type_id() == arrow::Type::DATE64) {
                const int64_t day =
                        _array.type_id() == arrow::Type::DATE32
                                ? static_cast<const arrow::Date32Array&>(_array).Value(row)
                                : static_cast<const arrow::Date64Array&>(_array).Value(row) /
                                          86'400'000;
                // The old MySQL and new Gregorian encodings overlap: -719527 can be Jan1 or Jan2.
                // Neither an ordinal nor a local version can establish the remote producer's format.
                if (day >= -719528 && day <= -719469) {
                    return Status::NotSupported(
                            "Remote Doris year-zero DATE ordinal {} has no encoding marker; "
                            "upgrade both connected clusters before reading year-zero DATE values",
                            day);
                }
                continue;
            }
            int64_t child_begin = row;
            int64_t child_end = row + 1;
            switch (_array.type_id()) {
            case arrow::Type::LIST:
            case arrow::Type::MAP: {
                const auto& list = static_cast<const arrow::ListArray&>(_array);
                child_begin = list.value_offset(row);
                child_end = list.value_offset(row + 1);
                break;
            }
            case arrow::Type::LARGE_LIST: {
                const auto& list = static_cast<const arrow::LargeListArray&>(_array);
                child_begin = list.value_offset(row);
                child_end = list.value_offset(row + 1);
                break;
            }
            case arrow::Type::FIXED_SIZE_LIST: {
                const auto& list = static_cast<const arrow::FixedSizeListArray&>(_array);
                child_begin = list.value_offset(row);
                child_end = list.value_offset(row + 1);
                break;
            }
            default:
                break;
            }
            for (const auto& child : _children) {
                RETURN_IF_ERROR(child.validate(child_begin, child_end));
            }
        }
        return Status::OK();
    }

private:
    const arrow::Array& _array;
    // Build the DATE-only schema traversal once per batch, not once per nested value.
    DorisVector<LegacyDorisDateValidator> _children;
};

} // namespace

Status validate_remote_doris_date_encoding(const arrow::Array& array, const arrow::Schema& schema) {
    if (!arrow_type_contains_date(*array.type())) {
        return Status::OK();
    }
    const auto& metadata = schema.metadata();
    if (metadata != nullptr && metadata->Contains(ARROW_DORIS_DATE_ENCODING_KEY)) {
        const auto encoding = metadata->Get(ARROW_DORIS_DATE_ENCODING_KEY).ValueOrDie();
        // An unknown producer contract must not silently enter the local Gregorian decoder.
        if (encoding != ARROW_DORIS_DATE_ENCODING) {
            return Status::NotSupported("Unsupported Remote Doris DATE encoding '{}'", encoding);
        }
        return Status::OK();
    }
    // The provenance walk precedes SerDe validation and uses unchecked Arrow accessors.
    // Reject malformed buffers first; per-child checks above cover intermediate offsets.
    const auto structural_status = array.Validate();
    if (!structural_status.ok()) {
        return Status::InvalidArgument("Invalid Remote Doris Arrow DATE array: {}",
                                       structural_status.ToString());
    }
    return LegacyDorisDateValidator(array).validate(0, array.length());
}

Status to_doris_status(const arrow::Status& status) {
    if (status.ok()) {
        return Status::OK();
    } else {
        return Status::InternalError(status.ToString());
    }
}

arrow::Status to_arrow_status(const Status& status) {
    if (LIKELY(status.ok())) {
        return arrow::Status::OK();
    } else {
        LOG(WARNING) << status.to_string();
        // The length of exception msg returned to the ADBC Client cannot larger than 8192,
        // otherwise ADBC Client will receive:
        // `INTERNAL: http2 exception Header size exceeded max allowed size (8192)`.
        // The message is carried in the gRPC trailer (an HTTP2 header) and may be
        // percent-encoded (which can expand its size), so an oversized message can break the
        // response or even crash the flight transport status conversion. Truncate it well below
        // 8192 to leave headroom; the full message is already logged above.
        constexpr size_t kMaxArrowStatusMsgLen = 1024;
        std::string msg = status.to_string_no_stack();
        if (msg.size() > kMaxArrowStatusMsgLen) {
            msg.resize(kMaxArrowStatusMsgLen);
            msg += "... (truncated)";
        }
        return arrow::Status::Invalid(msg);
    }
}

Status arrow_pretty_print(const arrow::RecordBatch& rb, std::ostream* os) {
    return to_doris_status(arrow::PrettyPrint(rb, 0, os));
}

Status arrow_pretty_print(const arrow::Array& arr, std::ostream* os) {
    arrow::PrettyPrintOptions opts(4);
    return to_doris_status(arrow::PrettyPrint(arr, opts, os));
}

} // namespace doris
