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

#include <functional>
#include <memory>

#include "common/status.h"
#include "core/custom_allocator.h"
#include "format/table/deletion_vector.h"

namespace doris {

class TDeltaLakeTableSink;
class TDeltaLakeCommitData;
class TDeltaLakeDeleteTargetFile;
class TFileScanRangeParams;
class RuntimeState;
class RuntimeProfile;
namespace io {
struct IOContext;
}

struct VDeltaLakeCowWriter {
    const TDeltaLakeTableSink& sink;
    RuntimeState* state;
    RuntimeProfile* profile;
    TFileScanRangeParams& params;
    const std::shared_ptr<io::IOContext> io_ctx;
    DorisVector<TDeltaLakeCommitData>& reports;
    DorisVector<std::function<void()>>& cleanups;

    struct Rows {
        int64_t survivors;
        // A survivor scan skips old deletes. Without CDC it also skips the new changes.
        std::shared_ptr<DeletionVector> excluded;
        // CDC-only reads select just these positions. A combined scan splits them out
        // of the live rows. The update subset is borrowed for this synchronous call.
        std::shared_ptr<DeletionVector> changes;
        const DeletionVector& preimages;
    };

    Status rewrite(const TDeltaLakeDeleteTargetFile& source, const Rows& rows);
};

} // namespace doris
