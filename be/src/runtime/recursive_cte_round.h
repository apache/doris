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

#include <cstdint>

#include "common/status.h"

namespace doris {

// Control identity, not the numeric RF data stage: A1, B1, A2 applied to a shared
// target produce stages 1, 2, 3. A replay of A1 must not change stage 3.
struct RecursiveCteRound {
    int32_t controller_node_id;
    uint32_t round;

    Status validate() const {
        // Zero is the initial watermark, not a request; plan node zero is valid.
        if (controller_node_id < 0 || round == 0) {
            return Status::InvalidArgument("Invalid recursive CTE target round: node {}, round {}",
                                           controller_node_id, round);
        }
        return Status::OK();
    }

    Status check_after(uint32_t completed) const {
        RETURN_IF_ERROR(validate());
        // Compare before subtracting so UINT32_MAX cannot wrap into a legal next round.
        if (round > completed && round - completed != 1) {
            return Status::InvalidArgument("Recursive CTE round {} skips completed round {}", round,
                                           completed);
        }
        return Status::OK();
    }
};

} // namespace doris
