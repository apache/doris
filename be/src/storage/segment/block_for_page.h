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

#include "storage/segment/encoding_info.h"

namespace doris::segment_v2 {

// The writer budgets pages in their decoded layout. The predecoder restores that
// same layout once for both cached and uncached reads.
Status encode_block_for_page(const Slice& plain, size_t value_size, bool signed_integer,
                             OwnedSlice* result);

class BlockForPagePreDecoder final : public DataPagePreDecoder {
public:
    explicit BlockForPagePreDecoder(size_t value_size) : _value_size(value_size) {}

    Status decode(std::unique_ptr<DataPage>* page, Slice* page_slice, size_t size_of_tail,
                  bool use_cache, PageTypePB page_type, const std::string& file_path,
                  size_t size_of_prefix = 0) override;

private:
    const size_t _value_size;
};

} // namespace doris::segment_v2
