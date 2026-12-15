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

#include <gen_cpp/PlanNodes_types.h>

#include <vector>

#include "core/arena.h"
#include "core/column/column.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "runtime/runtime_profile.h"

namespace doris {
class Block;
class MutableBlock;
struct HashJoinProbeContext;

class HashJoinProbeLocalState;
class HashJoinProbeOperatorX;

using MutableColumnPtr = IColumn::MutablePtr;
using MutableColumns = std::vector<MutableColumnPtr>;

using NullMap = ColumnUInt8::Container;
using ConstNullMapPtr = const NullMap*;

// The index columns of the probe, held by value. ColumnVector keeps its constructors private and
// befriends this non-template base, so column_vector.h does not need TJoinOp.
struct ProcessHashTableProbeIndexes {
    ColumnOffset32 _probe_indexs;
    ColumnOffset32 _output_row_indexs;
    ColumnOffset32 _build_indexs;
};

template <TJoinOp::type JoinOpType>
struct ProcessHashTableProbe : ProcessHashTableProbeIndexes {
    ProcessHashTableProbe(HashJoinProbeLocalState* parent, int batch_size);
    ~ProcessHashTableProbe() = default;

    // output build side result column
    void build_side_output_column(MutableColumns& mcol, bool is_mark_join);

    void probe_side_output_column(MutableColumns& mcol);
    bool can_transfer_probe_columns_to_output(bool probe_indices_are_contiguous) const;

    // Only process the join with no other join conjunct, because of no other join conjunt
    // the output block struct is same with mutable block. we can do more opt on it and simplify
    // the logic of probe
    template <typename HashTableType>
    Status process(HashTableType& hash_table_ctx, const uint8_t* null_map,
                   MutableBlock& mutable_block, Block* output_block, uint32_t probe_rows,
                   bool is_mark_join);

    template <typename HashTableType>
    void process_direct_return(HashTableType& hash_table_ctx, MutableBlock& mutable_block,
                               Block* output_block, uint32_t probe_rows);

    // In the presence of other join conjunct, the process of join become more complicated.
    // each matching join column need to be processed by other join conjunct. so the struct of mutable block
    // and output block may be different
    // The output result is determined by the other join conjunct result and same_to_prev struct
    Status do_other_join_conjuncts(Block* output_block, DorisVector<uint8_t>& visited);

    Status do_mark_join_conjuncts(Block* output_block, const uint8_t* null_map);

    // ASOF JOIN optimized: use pre-sorted index to find best match in O(log K) per probe row
    // Writes the number of matched rows, or propagates an ASOF expression error.
    template <typename HashTableType>
    Status _find_batch_asof_optimized(HashTableType& hash_table_ctx, const uint8_t* null_map,
                                      uint32_t probe_rows, uint32_t& matched_rows);

    Status finalize_block_with_filter(Block* output_block, size_t filter_column_id,
                                      size_t column_to_keep);

    template <typename HashTableType>
    typename HashTableType::State _init_probe_side(HashTableType& hash_table_ctx,
                                                   uint32_t probe_rows, const uint8_t* null_map);

    // Process full outer join/ right join / right semi/anti join to output the join result
    // in hash table
    template <typename HashTableType>
    Status finish_probing(HashTableType& hash_table_ctx, MutableBlock& mutable_block,
                          Block* output_block, bool* eos, bool is_mark_join);

    /// For null aware join with other conjuncts, if the probe key of one row on left side is null,
    /// we should make this row match with all rows in build side.
    uint32_t _process_probe_null_key(uint32_t probe_idx);

    HashJoinProbeLocalState* _parent = nullptr;
    HashJoinProbeOperatorX* _parent_operator = nullptr;

    const int _batch_size;
    const std::shared_ptr<Block>& _build_block;
    std::unique_ptr<Arena> _arena;

    bool _probe_visited = false;
    bool _picking_null_keys = false;
    std::vector<uint8_t> _null_flags;

    /// If the probe key of one row on left side is null,
    /// we will make all rows in build side match with this row,
    /// `_build_index_for_null_probe_key` is used to record the progress if the build block is too big.
    uint32_t _build_index_for_null_probe_key {0};

    std::vector<int> _build_blocks_locs;

    std::vector<char> _probe_side_find_result;

    const bool _have_other_join_conjunct;
    const std::vector<bool>& _left_output_slot_flags;
    const std::vector<bool>& _right_output_slot_flags;
    // nullable column but not has null except first row
    std::vector<bool> _build_column_has_null;

    bool _should_check_probe_index_continuity = false;
    bool _can_transfer_probe_columns_to_output = false;

    RuntimeProfile::Counter* _search_hashtable_timer = nullptr;
    RuntimeProfile::Counter* _init_probe_side_timer = nullptr;
    RuntimeProfile::Counter* _build_side_output_timer = nullptr;
    RuntimeProfile::Counter* _probe_side_output_timer = nullptr;
    RuntimeProfile::Counter* _finish_probe_phase_timer = nullptr;

    // ASOF probe counters
    RuntimeProfile::Counter* _asof_probe_expr_timer = nullptr;
    RuntimeProfile::Counter* _asof_probe_hash_chain_timer = nullptr;
    RuntimeProfile::Counter* _asof_probe_search_timer = nullptr;

    // See `HashJoinProbeOperatorX::_right_col_idx`
    const size_t _right_col_idx;

    size_t _right_col_len;

    // For right semi with mark join conjunct, we need to store the mark join flags
    // in the hash table.
    // -1 means null, 0 means false, 1 means true
    DorisVector<int8_t> mark_join_flags;
};

} // namespace doris
