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

#include <memory>
#include <string>

struct paimon_file_cache_callbacks_v1;
struct paimon_result_file_io_new;

namespace doris {
class ResourceContext;
class TPaimonTableDesc;
class TUniqueId;
namespace io {
class FileCacheFactory;
}
namespace paimon {

// On successful SDK construction Rust owns the callback context until all FileIO/table clones
// are dropped. Otherwise the caller must invoke destroy. No RuntimeState or profile is borrowed.
paimon_file_cache_callbacks_v1 make_file_cache_callbacks(
        io::FileCacheFactory* factory, std::string cache_namespace,
        std::shared_ptr<ResourceContext> resource_context, const TUniqueId& query_id);

paimon_result_file_io_new create_file_io(const TPaimonTableDesc& descriptor,
                                         std::shared_ptr<ResourceContext> resource_context,
                                         const TUniqueId& query_id, bool use_cache);

} // namespace paimon
} // namespace doris
