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

#include <span>

#include "exec/partitioner/partitioner.h"

struct paimon_bucket_router;

namespace doris {
namespace paimon {
class PaimonArrowBlockConvertor;
}

// paimon-rust computes the fixed bucket and partition key. Doris assigns the
// resulting pair to a writer using Paimon's ChannelComputer convention.
class PaimonFixedBucketPartitionFunction final : public PartitionFunction {
public:
    PaimonFixedBucketPartitionFunction(HashValType partition_count, int32_t num_buckets,
                                       std::vector<int32_t> partition_field_indexes,
                                       std::vector<int32_t> bucket_field_indexes);

    Status init(const std::vector<TExpr>& texprs) override;
    Status prepare(RuntimeState* state, const RowDescriptor& row_desc) override;
    Status open(RuntimeState* state) override;
    Status close(RuntimeState* state) override { return Status::OK(); }
    HashValType partition_count() const override { return _partition_count; }
    Status get_partitions(RuntimeState* state, Block* block, size_t partition_count,
                          std::vector<HashValType>& partitions) const override;
    Status clone(RuntimeState* state, std::unique_ptr<PartitionFunction>& function) const override;

private:
    Status _init_router(const VExprContextSPtrs& contexts);
    Status _route_batch(const Block& keys, std::span<HashValType> partitions) const;
    HashValType _channel(int32_t partition_hash, int32_t bucket) const;

    const HashValType _partition_count;
    const int32_t _num_buckets;
    const std::vector<int32_t> _partition_field_indexes;
    const std::vector<int32_t> _bucket_field_indexes;
    VExprContextSPtrs _field_expr_ctxs;
    // One entry per variable-length key occurrence in the two SDK projections.
    std::vector<size_t> _variable_key_positions;
    std::shared_ptr<const paimon_bucket_router> _router;
    std::shared_ptr<const paimon::PaimonArrowBlockConvertor> _convertor;
};

} // namespace doris
