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

#include <brpc/adaptive_connection_type.h>
#include <brpc/adaptive_protocol_type.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <butil/endpoint.h>
#include <fmt/format.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>
#include <google/protobuf/service.h>
#include <parallel_hashmap/phmap.h>
#include <stddef.h>

#include <functional>
#include <memory>
#include <mutex>
#include <ostream>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/config.h"
#include "common/status.h"
#include "runtime/exec_env.h"
#include "service/backend_options.h"
#include "util/client_connection_provider.h"
#include "util/defer_op.h"
#include "util/dns_cache.h"
#include "util/network_util.h"

namespace doris {
class PBackendService_Stub;
class PFunctionService_Stub;
} // namespace doris

// Entry that holds both resolved IP and stub, similar to Java's BackendServiceClientExtIp
template <typename T>
struct StubEntry {
    std::string real_ip;
    std::shared_ptr<T> stub;
};

template <typename T>
using StubMap = phmap::parallel_flat_hash_map<
        std::string, StubEntry<T>, std::hash<std::string>, std::equal_to<std::string>,
        std::allocator<std::pair<const std::string, StubEntry<T>>>, 8, std::mutex>;

namespace doris {
// A recreated Pod keeps its hostname and comes back under a new IP. When a call to the IP that a
// channel dials fails as if nobody were there, ask DNSCache to look the channel's hostname up again,
// so that the next get_client() finds the new IP instead of waiting for the periodic refresh.
// Errors that a busy but reachable peer returns (ERPCTIMEDOUT, EOVERCROWDED, ...) are left out:
// they would send a lookup per peer per second to DNS while the cluster is overloaded.
inline void request_dns_refresh_on_unreachable(const std::shared_ptr<const std::string>& hostname,
                                               int error_code) {
    if (hostname == nullptr) {
        // The channel was created for an IP literal: there is no name to look up.
        return;
    }
    switch (error_code) {
    case EHOSTDOWN:    // brpc: the socket to this IP has failed and is not reconnected yet
    case ECONNREFUSED: // nothing listens on the IP, e.g. it now belongs to another Pod
    case ETIMEDOUT:    // the connect timed out: nobody answers on the IP
    case EHOSTUNREACH:
    case ENETUNREACH:
        if (auto* dns_cache = ExecEnv::GetInstance()->dns_cache()) {
            dns_cache->refresh_async(*hostname);
        }
        break;
    default:
        break;
    }
}

class FailureDetectClosure : public ::google::protobuf::Closure {
public:
    FailureDetectClosure(std::shared_ptr<AtomicStatus>& channel_st,
                         std::shared_ptr<const std::string> dns_hostname,
                         ::google::protobuf::RpcController* controller,
                         ::google::protobuf::Closure* done)
            : _channel_st(channel_st),
              _dns_hostname(std::move(dns_hostname)),
              _controller(controller),
              _done(done) {}

    void Run() override {
        Defer defer {[&]() { delete this; }};
        // All brpc related API will use brpc::Controller, so that it is safe
        // to do static cast here.
        auto* cntl = static_cast<brpc::Controller*>(_controller);
        if (cntl->Failed()) {
            request_dns_refresh_on_unreachable(_dns_hostname, cntl->ErrorCode());
        }
        if (cntl->Failed() && cntl->ErrorCode() == EHOSTDOWN) {
            Status error_st = Status::NetworkError(
                    "Failed to send brpc, error={}, error_text={}, client: {}, latency = {}",
                    berror(cntl->ErrorCode()), cntl->ErrorText(), BackendOptions::get_localhost(),
                    cntl->latency_us());
            LOG(WARNING) << error_st;
            _channel_st->update(error_st);
        }
        // Sometimes done == nullptr, for example hand_shake API.
        if (_done != nullptr) {
            _done->Run();
        }
        // _done->Run may throw exception, so that move delete this to Defer.
        // delete this;
    }

private:
    std::shared_ptr<AtomicStatus> _channel_st;
    std::shared_ptr<const std::string> _dns_hostname;
    ::google::protobuf::RpcController* _controller;
    ::google::protobuf::Closure* _done;
};

// This channel will use FailureDetectClosure to wrap the original closure
// If some non-recoverable rpc failure happens, it will save the error status in
// _channel_st.
// And brpc client cache will depend on it to detect if the client is health.
class FailureDetectChannel : public ::brpc::Channel {
public:
    FailureDetectChannel() : ::brpc::Channel() {
        _channel_st = std::make_shared<AtomicStatus>(); // default OK
    }

    // The hostname whose resolved IP this channel dials. Set once by BrpcClientCache::get_client()
    // before the stub is published; unset for a channel created for an IP literal.
    void set_dns_hostname(const std::string& hostname) {
        _dns_hostname = std::make_shared<const std::string>(hostname);
    }

    void CallMethod(const google::protobuf::MethodDescriptor* method,
                    google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request, google::protobuf::Message* response,
                    google::protobuf::Closure* done) override {
        FailureDetectClosure* failure_detect_closure = nullptr;
        if (done != nullptr) {
            // If done == nullptr, then it means the call is sync call, so that should not
            // gen a failure detect closure for it. Or it will core.
            failure_detect_closure =
                    new FailureDetectClosure(_channel_st, _dns_hostname, controller, done);
        }
        ::brpc::Channel::CallMethod(method, controller, request, response, failure_detect_closure);
        // Done == nullptr, it is a sync call, should also deal with the bad channel.
        if (done == nullptr) {
            auto* cntl = static_cast<brpc::Controller*>(controller);
            if (cntl->Failed()) {
                request_dns_refresh_on_unreachable(_dns_hostname, cntl->ErrorCode());
            }
            if (cntl->Failed() && cntl->ErrorCode() == EHOSTDOWN) {
                Status error_st = Status::NetworkError(
                        "Failed to send brpc, error={}, error_text={}, client: {}, latency = {}",
                        berror(cntl->ErrorCode()), cntl->ErrorText(),
                        BackendOptions::get_localhost(), cntl->latency_us());
                LOG(WARNING) << error_st;
                _channel_st->update(error_st);
            }
        }
    }

    std::shared_ptr<AtomicStatus> channel_status() { return _channel_st; }

private:
    std::shared_ptr<AtomicStatus> _channel_st;
    std::shared_ptr<const std::string> _dns_hostname;
};

template <class T>
class BrpcClientCache {
public:
    static constexpr auto default_purpose = std::is_same_v<T, PFunctionService_Stub>
                                                    ? client::RpcPurpose::EXTERNAL_SERVICE
                                                    : client::RpcPurpose::INTERNAL_RPC;
    BrpcClientCache(std::string protocol = "baidu_std", std::string connection_type = "",
                    std::string connection_group = "");
    virtual ~BrpcClientCache();

    std::shared_ptr<T> get_client(const butil::EndPoint& endpoint) {
        return get_client(butil::endpoint2str(endpoint).c_str());
    }

#ifdef BE_TEST
    virtual std::shared_ptr<T> get_client(const TNetworkAddress& taddr) {
        std::string host_port = fmt::format("{}:{}", taddr.hostname, taddr.port);
        return get_client(host_port);
    }
#else
    std::shared_ptr<T> get_client(const TNetworkAddress& taddr) {
        return get_client(taddr.hostname, taddr.port);
    }
#endif

    std::shared_ptr<T> get_client(const PNetworkAddress& paddr) {
        return get_client(paddr.hostname(), paddr.port());
    }

    std::shared_ptr<T> get_client(const std::string& host, int port,
                                  client::RpcPurpose purpose = default_purpose) {
        // A remote Doris BE can share an address with a local endpoint; its plaintext channel
        // must never satisfy an internal TLS lookup (or vice versa).
        auto& stub_map =
                purpose == client::RpcPurpose::EXTERNAL_SERVICE ? _external_stub_map : _stub_map;
        std::string realhost = host;
        auto dns_cache = ExecEnv::GetInstance()->dns_cache();
        if (dns_cache == nullptr) {
            LOG(WARNING) << "DNS cache is not initialized, skipping hostname resolve";
        } else if (!is_valid_ip(host)) {
            Status status = dns_cache->get(host, &realhost);
            if (!status.ok()) {
                LOG(WARNING) << "failed to get ip from host:" << status.to_string();
                // The hostname is no longer resolvable, which normally means the backend
                // was dropped from the cluster. Returning early is not enough: any stub
                // cached under this host:port still holds a brpc Channel bound to the last
                // resolved (now dead) IP, and brpc keeps health-checking that socket
                // forever, which is the source of the endless
                // "Fail to wait EPOLLOUT ... Connection timed out" warnings. Drop it here
                // so the socket is closed along with the last reference to the stub.
                stub_map.erase(fmt::format("{}:{}", host, port));
                return nullptr;
            }
        }

        // Use original host:port as key (like Java's TNetworkAddress address)
        // This allows us to detect IP changes when DNS resolution changes
        std::string host_port = fmt::format("{}:{}", host, port);

        std::shared_ptr<T> stub_ptr;
        bool need_remove = false;

        auto check_entry = [&](const auto& v) {
            const StubEntry<T>& entry = v.second;
            // Check if cached IP matches current resolved IP
            if (entry.real_ip != realhost) {
                // IP changed (DNS resolution changed)
                LOG(WARNING) << "Cached ip changed for " << host << ", before ip: " << entry.real_ip
                             << ", current ip: " << realhost;
                need_remove = true;
            } else if (!static_cast<FailureDetectChannel*>(entry.stub->channel())
                                ->channel_status()
                                ->ok()) {
                // Client is not in normal state, need to recreate
                // At this point we cannot judge the progress of reconnecting the underlying channel.
                // In the worst case, it may take two minutes. But we can't stand the connection refused
                // for two minutes, so rebuild the channel directly.
                need_remove = true;
            } else {
                // Cache hit: IP matches and client is healthy
                stub_ptr = entry.stub;
            }
        };

        if (LIKELY(stub_map.if_contains(host_port, check_entry))) {
            if (stub_ptr != nullptr) {
                return stub_ptr;
            }
            // IP changed or client unhealthy, need to remove old entry
            if (need_remove) {
                stub_map.erase(host_port);
            }
        }

        // Create new stub using resolved IP for actual connection
        std::string real_host_port = get_host_port(realhost, port);
        auto stub = get_new_client_no_cache(real_host_port, "", "", "", 2000, 10, purpose);
        if (stub != nullptr) {
            if (!is_valid_ip(host)) {
                // A failed call to realhost can then ask DNSCache to look host up again.
                static_cast<FailureDetectChannel*>(stub->channel())->set_dns_hostname(host);
            }
            StubEntry<T> entry {realhost, stub};
            stub_map.try_emplace_l(
                    host_port, [&stub](const auto& v) { stub = v.second.stub; }, entry);
        }
        return stub;
    }

    std::shared_ptr<T> get_client(const std::string& host_port) {
        const auto pos = host_port.rfind(':');
        std::string host = host_port.substr(0, pos);
        int port = 0;
        try {
            port = stoi(host_port.substr(pos + 1));
        } catch (const std::exception& err) {
            LOG(WARNING) << "failed to parse port from " << host_port << ": " << err.what();
            return nullptr;
        }
        return get_client(host, port);
    }

    std::shared_ptr<T> get_new_client_no_cache(const std::string& host_port,
                                               const std::string& protocol = "",
                                               const std::string& connection_type = "",
                                               const std::string& connection_group = "",
                                               int connect_timeout_ms = 2000, int max_retry = 10,
                                               client::RpcPurpose purpose = default_purpose) {
        brpc::ChannelOptions options;
        Status status = client::configure_brpc_channel_options(&options, purpose);
        if (!status.ok()) {
            // Worker callers handle nullptr, just as for Init() failures; a thrown Status bypasses
            // that error path. Provider diagnostics may contain identity input, so keep this generic.
            LOG(WARNING) << "Failed to configure brpc channel transport";
            return nullptr;
        }
        if (protocol != "") {
            options.protocol = protocol;
        } else if (_protocol != "") {
            options.protocol = _protocol;
        }
        if (connection_type != "") {
            options.connection_type = connection_type;
        } else if (_connection_type != "") {
            options.connection_type = _connection_type;
        }
        if (connection_group != "") {
            options.connection_group = connection_group;
        } else if (_connection_group != "") {
            options.connection_group = _connection_group;
        }
        // Add random connection id to connection_group to make sure use new socket
        options.connection_group += std::to_string(_connection_id.fetch_add(1));
        options.connect_timeout_ms = connect_timeout_ms;
        options.timeout_ms = 2000;
        options.max_retry = max_retry;

        std::unique_ptr<FailureDetectChannel> channel(new FailureDetectChannel());
        int ret_code = 0;
        if (host_port.find("://") == std::string::npos) {
            ret_code = channel->Init(host_port.c_str(), &options);
        } else {
            ret_code =
                    channel->Init(host_port.c_str(), config::rpc_load_balancer.c_str(), &options);
        }
        if (ret_code) {
            LOG(WARNING) << "Failed to initialize brpc Channel to " << host_port;
            return nullptr;
        }
        return std::make_shared<T>(channel.release(), google::protobuf::Service::STUB_OWNS_CHANNEL);
    }

    size_t size() { return _stub_map.size() + _external_stub_map.size(); }

    void clear() {
        _stub_map.clear();
        _external_stub_map.clear();
    }

    size_t erase(const std::string& host_port) {
        return _stub_map.erase(host_port) + _external_stub_map.erase(host_port);
    }

    size_t erase(const std::string& host, int port, client::RpcPurpose purpose = default_purpose) {
        std::string host_port = fmt::format("{}:{}", host, port);
        auto& stub_map =
                purpose == client::RpcPurpose::EXTERNAL_SERVICE ? _external_stub_map : _stub_map;
        return stub_map.erase(host_port);
    }

    size_t erase(const butil::EndPoint& endpoint) {
        return erase(butil::endpoint2str(endpoint).c_str());
    }

    bool exist(const std::string& host_port) {
        return _stub_map.contains(host_port) || _external_stub_map.contains(host_port);
    }

    void get_all(std::vector<std::string>* endpoints) {
        // Pool misses can rehash either policy map while administrators list/reset channels.
        // for_each holds each shard lock; raw iterators do not provide that protection.
        _stub_map.for_each([&](const auto& entry) { endpoints->emplace_back(entry.first); });
        // Report an endpoint once even when both policies have a channel. No callback on the
        // internal map acquires an external-map lock, so this nested lookup cannot invert locks.
        _external_stub_map.for_each([&](const auto& entry) {
            if (!_stub_map.contains(entry.first)) {
                endpoints->emplace_back(entry.first);
            }
        });
    }

    bool available(std::shared_ptr<T> stub, const butil::EndPoint& endpoint) {
        return available(stub, butil::endpoint2str(endpoint).c_str());
    }

    bool available(std::shared_ptr<T> stub, const std::string& host_port) {
        if (!stub) {
            LOG(WARNING) << "stub is null to: " << host_port;
            return false;
        }
        std::string message = "hello doris!";
        PHandShakeRequest request;
        request.set_hello(message);
        PHandShakeResponse response;
        brpc::Controller cntl;
        stub->hand_shake(&cntl, &request, &response, nullptr);
        if (cntl.Failed()) {
            LOG(WARNING) << "open brpc connection to " << host_port
                         << " failed: " << cntl.ErrorText();
            return false;
        } else if (response.has_status() && response.has_hello() && response.hello() == message &&
                   response.status().status_code() == 0) {
            return true;
        } else {
            LOG(WARNING) << "open brpc connection to " << host_port
                         << " failed: " << response.DebugString();
            return false;
        }
    }

    bool available(std::shared_ptr<T> stub, const std::string& host, int port) {
        std::string host_port = fmt::format("{}:{}", host, port);
        return available(stub, host_port);
    }

private:
    StubMap<T> _stub_map;
    StubMap<T> _external_stub_map;
    const std::string _protocol;
    const std::string _connection_type;
    const std::string _connection_group;
    // use to generate unique connection id for each connection
    // to prevent the connection problem of brpc: https://github.com/apache/brpc/issues/2146
    std::atomic<int64_t> _connection_id {0};
};

using InternalServiceClientCache = BrpcClientCache<PBackendService_Stub>;
using FunctionServiceClientCache = BrpcClientCache<PFunctionService_Stub>;
} // namespace doris
