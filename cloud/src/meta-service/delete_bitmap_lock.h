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

#include <gen_cpp/cloud.pb.h>

#include <optional>
#include <string>

namespace doris::cloud {

class Transaction;

using DeleteBitmapLockProtocol = DeleteBitmapUpdateLockPB::ProtocolVersion;

const char* delete_bitmap_lock_protocol_name(DeleteBitmapLockProtocol protocol);
DeleteBitmapLockProtocol get_delete_bitmap_lock_target_protocol(const std::string& instance_id);

// Stages the grant in txn. Reading the table lock and any V2 holders in this
// transaction makes switching atomic with concurrent grants and releases.
MetaServiceCode acquire_delete_bitmap_lock(Transaction& txn, const std::string& instance_id,
                                           const GetDeleteBitmapUpdateLockRequest& request,
                                           DeleteBitmapLockProtocol target_protocol,
                                           DeleteBitmapLockProtocol& granted_protocol,
                                           bool& new_v2_job_group, std::string& msg);

// When protocol is supplied, fill it on first validation and require the same
// protocol on subsequent transactions of the same operation.
MetaServiceCode check_delete_bitmap_lock(Transaction& txn, const std::string& instance_id,
                                         int64_t table_id, int64_t lock_id, int64_t initiator,
                                         std::string& msg,
                                         std::optional<DeleteBitmapLockProtocol>* protocol);

MetaServiceCode release_delete_bitmap_lock(Transaction& txn, const std::string& instance_id,
                                           int64_t table_id, int64_t lock_id, int64_t initiator,
                                           std::string& msg);

} // namespace doris::cloud
