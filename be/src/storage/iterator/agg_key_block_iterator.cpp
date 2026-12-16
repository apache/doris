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

#include "storage/iterator/agg_key_block_iterator.h"

#include <utility>

#include "common/exception.h"

namespace doris {

AggKeyBlockIterator::AggKeyBlockIterator(std::unique_ptr<BlockIterator> input,
                                         BlockBatchLimit batch_limit, ReadSchemaSPtr read_schema,
                                         uint64_t* merged_rows)
        : _input(std::move(input)),
          _batch_limit(batch_limit),
          _input_block(read_schema->create_read_block()),
          _aggregator(std::move(read_schema), merged_rows) {}

Status AggKeyBlockIterator::init(int be_exec_version) {
    return _aggregator.init(be_exec_version);
}

Status AggKeyBlockIterator::next_block(Block* block, bool* eof) {
    *eof = false;
    bool input_eof = false;
    while (true) {
        _input_block.clear_column_data();
        RETURN_IF_ERROR(_input->next_block(&_input_block, &input_eof));
        if (input_eof) {
            break;
        }
        RETURN_IF_CATCH_EXCEPTION(_aggregator.aggregate(_input_block));
        // The last key may go on in the next input Block, so it stays for the next batch.
        if (_aggregator.batch_rows() > 1 &&
            _batch_limit.reached(_aggregator.batch_rows() - 1, _aggregator.batch_columns())) {
            RETURN_IF_CATCH_EXCEPTION(_aggregator.output_finished_keys(block));
            return Status::OK();
        }
    }
    if (_aggregator.batch_rows() > 0) {
        RETURN_IF_CATCH_EXCEPTION(_aggregator.output_all_keys(block));
        return Status::OK();
    }
    *eof = true;
    return Status::OK();
}

} // namespace doris
