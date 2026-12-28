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

#include "format_v2/file_scan_context.h"

#include <thrift/protocol/TBinaryProtocol.h>

#include "common/status.h"
#include "runtime/memory/mem_tracker_limiter.h"

namespace doris {
namespace {
// The generated writer visits nested Thrift strings (partition JSON, delete descriptors,
// etc.) without copying them. The wire size estimates storage outside DorisAllocator.
class SplitSizeSink final : public apache::thrift::transport::TTransport {
public:
    void write_virt(const uint8_t*, uint32_t length) override { bytes += length; }
    int64_t bytes = 0;
};
} // namespace

Status SplitPayloadCharge::acquire(const TFileRangeDesc& range,
                                   const std::shared_ptr<MemTrackerLimiter>& tracker,
                                   std::shared_ptr<SplitPayloadCharge>* charge) {
    auto sink = std::make_shared<SplitSizeSink>();
    apache::thrift::protocol::TBinaryProtocol protocol(sink);
    range.write(&protocol);
    return reserve(sink->bytes, tracker, charge);
}

Status SplitPayloadCharge::duplicate(const std::shared_ptr<SplitPayloadCharge>& source,
                                     std::shared_ptr<SplitPayloadCharge>* charge) {
    if (!source) {
        charge->reset();
        return Status::OK();
    }
    return reserve(source->_bytes, source->_tracker, charge);
}

Status SplitPayloadCharge::reserve(int64_t bytes, const std::shared_ptr<MemTrackerLimiter>& tracker,
                                   std::shared_ptr<SplitPayloadCharge>* charge) {
    auto owner = std::shared_ptr<SplitPayloadCharge>(new SplitPayloadCharge());
    // A single large partition can exhaust the query limit even in a one-split batch.
    if (!tracker->try_consume(bytes)) {
        return Status::MemoryLimitExceeded("Cannot retain {} bytes of remote scan range", bytes);
    }
    owner->_tracker = tracker;
    owner->_bytes = bytes;
    *charge = std::move(owner);
    return Status::OK();
}

SplitPayloadCharge::~SplitPayloadCharge() {
    if (_tracker) {
        _tracker->release(_bytes);
    }
}

} // namespace doris
