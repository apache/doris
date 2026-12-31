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

#include "core/data_type_serde/arrow_parent_nulls.h"

#include <arrow/array/array_base.h>
#include <arrow/array/data.h>
#include <arrow/array/util.h>
#include <arrow/buffer.h>
#include <arrow/memory_pool.h>
#include <arrow/type.h>
#include <arrow/util/bit_util.h>
#include <arrow/util/bitmap_ops.h>

#include "common/check.h"
#include "runtime/exec_env.h"

namespace doris {
namespace {

// Charge the bitmap to the current query. Unit tests can run without an initialized pool.
arrow::MemoryPool* doris_arrow_memory_pool() {
    auto* memory_pool = ExecEnv::GetInstance()->arrow_memory_pool();
    return memory_pool != nullptr ? memory_pool : arrow::default_memory_pool();
}

// Allocates a validity bitmap of `bit_length` bits from `pool`, with every slot NULL.
Status allocate_null_bitmap(int64_t bit_length, arrow::MemoryPool* pool,
                            std::shared_ptr<arrow::Buffer>* bitmap) {
    auto allocated = arrow::AllocateEmptyBitmap(bit_length, pool);
    if (!allocated.ok()) {
        return Status::InternalError("allocate Arrow child validity bitmap failed: {}",
                                     allocated.status().message());
    }
    *bitmap = std::move(allocated).ValueUnsafe();
    return Status::OK();
}

// Whether any of the slots [begin, end) of `data` is non-NULL; without a validity buffer every
// slot is. Only such a slot needs hiding, so a NULL row that owns no slots, or only NULL ones,
// costs no bitmap. The slots count from the array offset, the validity bits from the start of
// the buffer.
bool has_valid_slot(const arrow::ArrayData& data, int64_t begin, int64_t end) {
    if (begin == end) {
        return false;
    }
    if (data.buffers[0] == nullptr) {
        return true;
    }
    return arrow::internal::CountSetBits(data.buffers[0]->data(), data.offset + begin,
                                         end - begin) != 0;
}

// Copies the validity of the slots [begin, end) of `data` to the same bits of `bitmap`. Validity
// bits are addressed from the start of the buffer, before the array offset.
void copy_validity(const arrow::ArrayData& data, int64_t begin, int64_t end, uint8_t* bitmap) {
    if (data.buffers[0] != nullptr) {
        arrow::internal::CopyBitmap(data.buffers[0]->data(), data.offset + begin, end - begin,
                                    bitmap, data.offset + begin);
    } else {
        arrow::bit_util::SetBitsTo(bitmap, data.offset + begin, end - begin, true);
    }
}

// Returns a copy of `data` whose validity bitmap is `validity`.
std::shared_ptr<arrow::ArrayData> with_validity(const arrow::ArrayData& data,
                                                std::shared_ptr<arrow::Buffer> validity) {
    auto masked = data.Copy();
    masked->buffers[0] = std::move(validity);
    masked->SetNullCount(arrow::kUnknownNullCount);
    return masked;
}

} // namespace

Status mask_arrow_children_hidden_by_null_parents(
        const arrow::Array& parent, int64_t start, int64_t end,
        const std::shared_ptr<arrow::Array>& child,
        const std::function<std::pair<int64_t, int64_t>(int64_t)>& child_slots,
        std::shared_ptr<arrow::Array>* masked) {
    DORIS_CHECK(child != nullptr);
    DORIS_CHECK(masked != nullptr);
    *masked = child;
    // An Arrow Null child has no validity buffer and is NULL in every slot already.
    if (parent.null_count() == 0 || child->type_id() == arrow::Type::NA) {
        return Status::OK();
    }
    const auto& data = *child->data();
    std::shared_ptr<arrow::Buffer> validity;
    for (int64_t row = start; row < end; ++row) {
        if (!parent.IsNull(row)) {
            continue;
        }
        const auto [begin, slot_end] = child_slots(row);
        if (begin < 0 || begin > slot_end || slot_end > data.length) {
            return Status::InvalidArgument(
                    "Arrow row {} references child slots [{}, {}) outside child length {}", row,
                    begin, slot_end, data.length);
        }
        // Avoid copying the entire bitmap if the row owns no slots or only NULL slots.
        if (!has_valid_slot(data, begin, slot_end)) {
            continue;
        }
        if (validity == nullptr) {
            RETURN_IF_ERROR(allocate_null_bitmap(data.offset + data.length,
                                                 doris_arrow_memory_pool(), &validity));
            copy_validity(data, 0, data.length, validity->mutable_data());
        }
        arrow::bit_util::SetBitsTo(validity->mutable_data(), data.offset + begin, slot_end - begin,
                                   false);
    }
    if (validity == nullptr) {
        return Status::OK();
    }
    *masked = arrow::MakeArray(with_validity(data, std::move(validity)));
    return Status::OK();
}

} // namespace doris
