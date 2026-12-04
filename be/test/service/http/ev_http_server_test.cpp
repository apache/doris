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

#include "service/http/ev_http_server.h"

#include <gtest/gtest.h>

#include "cpp/sync_point.h"
#include "util/defer_op.h"

namespace doris {

// A worker thread that reaches its event loop only after stop() has asked the loops to exit
// must still exit. That is the order a stop() right after start() can take, for example when a
// test fixture starts a server and its case sends no request, as in
// AIRequestExecutorTest.AuthenticationSetupFailureDoesNotReadResponseOrRetry under parallel
// load. The dependency makes every worker wait before event_base_dispatch() until stop() has
// asked the loops to exit. If the request is lost, the worker waits for events forever and
// stop() waits for the worker, so this case does not return.
TEST(EvHttpServerTest, StopEndsWorkersThatReachTheirLoopLate) {
    auto* sync_point = SyncPoint::get_instance();
    sync_point->load_dependency({{.predecessor = "EvHttpServer::stop:loops_told_to_exit",
                                  .successor = "EvHttpServer::start:before_dispatch"}});
    sync_point->enable_processing();
    Defer reset_sync_point {[sync_point] {
        sync_point->disable_processing();
        sync_point->load_dependency({});
        sync_point->clear_all_call_backs();
    }};

    EvHttpServer server(0, 2);
    server.start();
    server.stop();
}

} // namespace doris
