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

#include "util/brpc_client_cache.h"

#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <utility>

#include "common/metrics/doris_metrics.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/exec_env.h"
#include "util/defer_op.h"
#include "util/dns_cache.h"

namespace doris {

class BrpcClientCacheTest : public testing::Test {
public:
    BrpcClientCacheTest() {}
    virtual ~BrpcClientCacheTest() {}
};

TEST_F(BrpcClientCacheTest, MetricsCannotKeepADestroyedConnectionGroup) {
    auto* entity = DorisMetrics::instance()->server_entity();
    for (const auto& group : {std::string(), std::string("streaming")}) {
        const std::string metric =
                group.empty() ? "brpc_endpoint_stub_count" : "brpc_stream_endpoint_stub_count";
        {
            BrpcClientCache<PBackendService_Stub> cache("baidu_std", "", group);
            EXPECT_EQ(1, entity->_hooks.count(metric));
        }
        EXPECT_EQ(0, entity->_hooks.count(metric));
    }
}

TEST_F(BrpcClientCacheTest, normal) {
    BrpcClientCache<PBackendService_Stub> cache;
    TNetworkAddress address;
    address.hostname = "127.0.0.1";
    address.port = 123;
    auto stub1 = cache.get_client(address);
    EXPECT_NE(nullptr, stub1);
    address.port = 124;
    auto stub2 = cache.get_client(address);
    EXPECT_NE(nullptr, stub2);
    EXPECT_NE(stub1, stub2);
    address.port = 123;
    auto stub3 = cache.get_client(address);
    EXPECT_EQ(stub1, stub3);
}

TEST_F(BrpcClientCacheTest, FailedHandshakeEvictionRefreshesHostname) {
    std::string ip = "127.0.0.1";
    DNSCache dns([&](const std::string&, std::string& out, bool, int* error) {
        out = ip;
        *error = 0;
        return Status::OK();
    });
    auto* env = ExecEnv::GetInstance();
    auto* previous_dns = std::exchange(env->_dns_cache, &dns);
    Defer restore_dns {[&] { env->_dns_cache = previous_dns; }};

    BrpcClientCache<PBackendService_Stub> cache;
    const std::string host = "be-0.be.test";
    ASSERT_NE(nullptr, cache.get_client(host, 8060));
    ip = "127.0.0.2";
    // VNodeChannel::open_wait evicts the failed stub before the next load.
    ASSERT_EQ(1U, cache.erase(host, 8060));
    ASSERT_EQ(1U, dns.pending_refresh_size_for_test());
    dns.refresh_pending_for_test();
    ASSERT_NE(nullptr, cache.get_client(host, 8060));
    std::string resolved;
    ASSERT_TRUE(dns.get(host, &resolved).ok());
    EXPECT_EQ(ip, resolved);
}

TEST_F(BrpcClientCacheTest, invalid) {
    BrpcClientCache<PBackendService_Stub> cache;
    TNetworkAddress address;
    address.hostname = "invalid.cm.invalid";
    address.port = 123;
    auto stub1 = cache.get_client(address);
    EXPECT_EQ(nullptr, stub1);
}

TEST_F(BrpcClientCacheTest, failure) {
    BrpcClientCache<PBackendService_Stub> cache;
    TNetworkAddress address;
    address.hostname = "127.0.0.1";
    address.port = 123;
    std::shared_ptr<PBackendService_Stub> stub1 = cache.get_client(address);
    EXPECT_NE(nullptr, stub1);
    std::shared_ptr<PBackendService_Stub> stub2 = cache.get_client(address);
    EXPECT_NE(nullptr, stub2);
    // The channel is ok, so that the stub is the same
    EXPECT_EQ(stub1, stub2);
    EXPECT_TRUE(static_cast<FailureDetectChannel*>(stub1->channel())->channel_status()->ok());

    // update channel st to error, will get a new stub
    static_cast<FailureDetectChannel*>(stub1->channel())
            ->channel_status()
            ->update(Status::NetworkError("test brpc error"));
    std::shared_ptr<PBackendService_Stub> stub3 = cache.get_client(address);
    EXPECT_NE(nullptr, stub3);
    EXPECT_TRUE(static_cast<FailureDetectChannel*>(stub3->channel())->channel_status()->ok());
    // Then will get a new brpc stub not the previous one.
    EXPECT_NE(stub2, stub3);
    // The previous channel is not ok.
    EXPECT_FALSE(static_cast<FailureDetectChannel*>(stub2->channel())->channel_status()->ok());

    // Call handshake method, it will trigger host is down error. It is a sync call, not use closure.
    cache.available(stub3, address.hostname, address.port);
    EXPECT_FALSE(static_cast<FailureDetectChannel*>(stub3->channel())->channel_status()->ok());

    std::shared_ptr<PBackendService_Stub> stub4 = cache.get_client(address);
    EXPECT_NE(nullptr, stub4);
    EXPECT_TRUE(static_cast<FailureDetectChannel*>(stub4->channel())->channel_status()->ok());

    // Call handshake method, it will trigger host is down error. It is a async all, will use closure.
    std::string message = "hello doris!";
    PHandShakeRequest request;
    request.set_hello(message);
    PHandShakeResponse response;
    brpc::Controller cntl4;
    stub4->hand_shake(&cntl4, &request, &response, brpc::DoNothing());
    brpc::Join(cntl4.call_id());
    EXPECT_FALSE(static_cast<FailureDetectChannel*>(stub4->channel())->channel_status()->ok());

    // Check map size is 1
    EXPECT_EQ(1, cache.size());
}

} // namespace doris
