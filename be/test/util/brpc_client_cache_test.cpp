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

#include <arpa/inet.h>
#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <utility>

#include "common/metrics/doris_metrics.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/exec_env.h"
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

// A recreated Pod keeps its hostname and comes back under a new IP. The first call that cannot
// reach the IP a hostname resolved to queues a lookup of that hostname, whichever caller made it
// and whatever it does with the stub afterwards, so the next get_client() can dial the new IP.
class BrpcClientCacheDnsRefreshTest : public testing::Test {
protected:
    void SetUp() override {
        _previous_dns = std::exchange(ExecEnv::GetInstance()->_dns_cache, &_dns);
        // A port that is bound but not listening refuses every connect.
        _refusing_fd = ::socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_GE(_refusing_fd, 0);
        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        ASSERT_EQ(0, ::bind(_refusing_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)));
        socklen_t addr_len = sizeof(addr);
        ASSERT_EQ(0, ::getsockname(_refusing_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len));
        _port = ntohs(addr.sin_port);
    }

    void TearDown() override {
        // SetUp may have stopped before the socket was opened.
        if (_refusing_fd >= 0) {
            ::close(_refusing_fd);
        }
        ExecEnv::GetInstance()->_dns_cache = _previous_dns;
    }

    std::string _ip = "127.0.0.1";
    DNSCache _dns {[this](const std::string&, std::string& out, bool, int* error) {
        out = _ip;
        *error = 0;
        return Status::OK();
    }};
    DNSCache* _previous_dns = nullptr;
    int _refusing_fd = -1;
    int _port = 0;
    BrpcClientCache<PBackendService_Stub> _cache;
    PHandShakeRequest _request;
    PHandShakeResponse _response;
};

TEST_F(BrpcClientCacheDnsRefreshTest, IpLiteralHasNothingToLookUp) {
    auto stub = _cache.get_client("127.0.0.1", _port);
    ASSERT_NE(nullptr, stub);
    brpc::Controller cntl;
    stub->hand_shake(&cntl, &_request, &_response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    EXPECT_EQ(0U, _dns.pending_refresh_size_for_test());
}

// A synchronous call, such as the handshake after a failed tablet writer open.
TEST_F(BrpcClientCacheDnsRefreshTest, FailedSyncCallQueuesLookup) {
    auto stub = _cache.get_client("be-0.be.test", _port);
    ASSERT_NE(nullptr, stub);
    brpc::Controller cntl;
    stub->hand_shake(&cntl, &_request, &_response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    EXPECT_EQ(1U, _dns.pending_refresh_size_for_test())
            << cntl.ErrorCode() << " " << cntl.ErrorText();

    // The lookup sees the new IP, and the next get_client() replaces the stub.
    _ip = "127.0.0.2";
    _dns.refresh_pending_for_test();
    EXPECT_NE(stub, _cache.get_client("be-0.be.test", _port));
    std::string resolved;
    ASSERT_TRUE(_dns.get("be-0.be.test", &resolved).ok());
    EXPECT_EQ("127.0.0.2", resolved);
}

// An asynchronous call, such as an exchange or a remote schema fetch.
TEST_F(BrpcClientCacheDnsRefreshTest, FailedAsyncCallQueuesLookup) {
    auto stub = _cache.get_client("be-1.be.test", _port);
    ASSERT_NE(nullptr, stub);
    brpc::Controller cntl;
    stub->hand_shake(&cntl, &_request, &_response, brpc::DoNothing());
    brpc::Join(cntl.call_id());
    ASSERT_TRUE(cntl.Failed());
    EXPECT_EQ(1U, _dns.pending_refresh_size_for_test())
            << cntl.ErrorCode() << " " << cntl.ErrorText();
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
