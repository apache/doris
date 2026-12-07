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

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <gen_cpp/HeartbeatService_types.h>
#include <gen_cpp/QueryPlanExtra_types.h>
#include <gtest/gtest.h>
#include <openssl/evp.h>
#include <openssl/x509.h>

#include <array>
#include <atomic>
#include <future>
#include <memory>
#include <vector>

#include "common/config.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/exec_env.h"
#include "service/backend_service.h"
#include "service/internal_service.h"
#include "util/debug/leakcheck_disabler.h"
#include "util/defer_op.h"
#include "util/internal_rpc_request_auth.h"
#include "util/thrift_util.h"
#include "util/time.h"

namespace doris {

class InternalServiceRequestAuthTest : public testing::Test {
protected:
    void SetUp() override {
        _saved_auth = config::enable_internal_rpc_request_auth;
        _saved_java = config::enable_java_support;
        _saved_remote_keys = config::trusted_remote_frontend_public_keys;
        config::trusted_remote_frontend_public_keys.clear();
        config::enable_internal_rpc_request_auth = true;
        config::enable_java_support = true;
        std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> generator(
                EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr), EVP_PKEY_CTX_free);
        ASSERT_NE(generator, nullptr);
        ASSERT_EQ(EVP_PKEY_keygen_init(generator.get()), 1);
        EVP_PKEY* key = nullptr;
        ASSERT_EQ(EVP_PKEY_keygen(generator.get(), &key), 1);
        _key.reset(key);
        unsigned char* der = nullptr;
        int size = i2d_PUBKEY(_key.get(), &der);
        ASSERT_GT(size, 0);
        _public_key = encode(der, size);
        OPENSSL_free(der);

        for (auto* setting :
             {&config::brpc_heavy_work_pool_threads, &config::brpc_light_work_pool_threads,
              &config::brpc_load_light_work_pool_threads,
              &config::brpc_arrow_flight_work_pool_threads,
              &config::brpc_peer_fetch_pool_threads}) {
            _saved.emplace_back(setting, *setting);
            *setting = 1;
        }
        _env._load_stream_mgr = std::make_unique<LoadStreamMgr>(1);
        _service = std::make_unique<PInternalService>(&_env);
        auto resume = _resume.get_future().share();
        for (auto* pool : {&_service->_heavy_work_pool, &_service->_light_work_pool}) {
            auto started = std::make_shared<std::promise<void>>();
            auto ready = started->get_future();
            ASSERT_TRUE(pool->try_offer([started, resume] {
                started->set_value();
                resume.wait();
            }));
            ready.wait();
        }
    }

    void TearDown() override {
        // Discard any work queued by the unfixed implementation before releasing the workers.
        _service->_heavy_work_pool.shutdown();
        _service->_light_work_pool.shutdown();
        _resume.set_value();
        _service->_heavy_work_pool.join();
        _service->_light_work_pool.join();
        _env.load_stream_mgr()->set_heavy_work_pool(nullptr);
        _service.reset();
        _env._load_stream_mgr.reset();
        config::enable_internal_rpc_request_auth = _saved_auth;
        config::enable_java_support = _saved_java;
        config::trusted_remote_frontend_public_keys = _saved_remote_keys;
        for (auto [setting, value] : _saved) {
            *setting = value;
        }
    }

    struct CountingClosure : google::protobuf::Closure {
        void Run() override { ++calls; }
        std::atomic<int> calls {0};
    };

    template <typename Request, typename Response, typename Method>
    void expect_rejected(Method method, Request request = {}) {
        Response response;
        CountingClosure done;
        brpc::Controller controller;
        (_service.get()->*method)(&controller, &request, &response, &done);
        EXPECT_EQ(done.calls.load(), 1);
        EXPECT_TRUE(response.has_status());
        EXPECT_EQ(response.status().status_code(), TStatusCode::NOT_AUTHORIZED);
        EXPECT_EQ(_service->_heavy_work_pool.get_queue_size(), 0);
        EXPECT_EQ(_service->_light_work_pool.get_queue_size(), 0);
    }

    template <typename Request, typename Response, typename Method>
    void expect_registration_required(Method method, const char* action, Request request = {}) {
        Response response;
        CountingClosure done;
        brpc::Controller controller;
        sign(&controller, request, action);
        (_service.get()->*method)(&controller, &request, &response, &done);
        EXPECT_EQ(1, done.calls.load());
        EXPECT_EQ(TStatusCode::NOT_AUTHORIZED, response.status().status_code());
        EXPECT_TRUE(response.status().rpc_auth_registration_required());
        EXPECT_EQ(0, _service->_heavy_work_pool.get_queue_size());
        EXPECT_EQ(0, _service->_light_work_pool.get_queue_size());
    }

    static std::string encode(const unsigned char* bytes, size_t size) {
        std::string result(4 * ((size + 2) / 3) + 1, '\0');
        int length = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(result.data()), bytes,
                                     static_cast<int>(size));
        result.resize(length);
        return result;
    }

    void trust_key(const std::string& key) {
        TFrontendInfo frontend;
        frontend.coordinator_address.__set_hostname("frontend.example");
        frontend.coordinator_address.__set_port(9020);
        frontend.__set_process_uuid(1);
        frontend.__set_rpc_public_key(key);
        _env.update_frontends({frontend}, 42);
    }

    void sign(brpc::Controller* controller, const google::protobuf::Message& request,
              const std::string& method, int64_t target = 42) {
        sign_bytes(controller, request.SerializeAsString(), method, target);
    }

    void sign_bytes(brpc::Controller* controller, const std::string& body,
                    const std::string& method, int64_t target) {
        std::array<unsigned char, EVP_MAX_MD_SIZE> digest {};
        unsigned int size = 0;
        ASSERT_EQ(EVP_Digest(body.data(), body.size(), digest.data(), &size, EVP_sha256(), nullptr),
                  1);
        std::string timestamp = std::to_string(GetCurrentTimeMicros() / 1000);
        std::string data = "doris-rpc-v1\n" + method + "\n" + std::to_string(target) + "\n0\n" +
                           timestamp + "\n" + encode(digest.data(), size);
        std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(),
                                                                        EVP_MD_CTX_free);
        ASSERT_EQ(EVP_DigestSignInit(context.get(), nullptr, nullptr, nullptr, _key.get()), 1);
        std::array<unsigned char, 64> signature {};
        size_t length = signature.size();
        ASSERT_EQ(EVP_DigestSign(context.get(), signature.data(), &length,
                                 reinterpret_cast<const unsigned char*>(data.data()), data.size()),
                  1);
        controller->http_request().SetHeader("x-doris-rpc-key", _public_key);
        controller->http_request().SetHeader("x-doris-rpc-time", timestamp);
        controller->http_request().SetHeader("x-doris-rpc-signature",
                                             encode(signature.data(), length));
    }

    template <typename Request, typename Response, typename Method>
    void expect_accepted(Method method, const char* action, Request request = {}) {
        Response response;
        CountingClosure done;
        brpc::Controller controller;
        sign(&controller, request, action);
        auto queued = _service->_heavy_work_pool.get_queue_size() +
                      _service->_light_work_pool.get_queue_size();
        (_service.get()->*method)(&controller, &request, &response, &done);
        EXPECT_EQ(done.calls.load(), 0);
        EXPECT_EQ(_service->_heavy_work_pool.get_queue_size() +
                          _service->_light_work_pool.get_queue_size(),
                  queued + 1);
    }

    bool _saved_auth = true;
    bool _saved_java = false;
    std::string _saved_remote_keys;
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> _key {nullptr, EVP_PKEY_free};
    std::string _public_key;

    ExecEnv _env;
    std::unique_ptr<PInternalService> _service;
    std::promise<void> _resume;
    std::vector<std::pair<int32_t*, int32_t>> _saved;
};

TEST_F(InternalServiceRequestAuthTest, RejectsUnsignedQueryBeforeQueueingOrDeserialization) {
    expect_rejected<PExecPlanFragmentRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment);
}

TEST_F(InternalServiceRequestAuthTest, RejectsUnsignedPrepareBeforeQueueingOrDeserialization) {
    expect_rejected<PExecPlanFragmentRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment_prepare);
}

TEST_F(InternalServiceRequestAuthTest, RejectsUnsignedStartBeforeAccessingQueryState) {
    expect_rejected<PExecPlanFragmentStartRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment_start);
}

TEST_F(InternalServiceRequestAuthTest, RejectsUnsignedJdbcTestBeforeCheckingJavaOrLoadingDrivers) {
    expect_rejected<PJdbcTestConnectionRequest, PJdbcTestConnectionResult>(
            &PInternalService::test_jdbc_connection);
}

TEST_F(InternalServiceRequestAuthTest, RejectsUnsignedGroupCommitBeforeCreatingLoadState) {
    expect_rejected<PGroupCommitInsertRequest, PGroupCommitInsertResponse>(
            &PInternalService::group_commit_insert);
}

TEST_F(InternalServiceRequestAuthTest, RejectsUnsignedPointQueryBeforeExpressionInitialization) {
    PTabletKeyLookupRequest request;
    request.set_tablet_id(1);
    expect_rejected<PTabletKeyLookupRequest, PTabletKeyLookupResponse>(
            &PInternalService::tablet_fetch_data, request);
}

TEST_F(InternalServiceRequestAuthTest,
       RejectsUnsignedConstantFoldingBeforeExpressionInitialization) {
    expect_rejected<PConstantExprRequest, PConstantExprResult>(
            &PInternalService::fold_constant_expr);
}

TEST_F(InternalServiceRequestAuthTest, AcceptsSignedRequestsOnEveryExecutionEntry) {
    trust_key(_public_key);
    expect_accepted<PExecPlanFragmentRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment, "exec_plan_fragment");
    expect_accepted<PExecPlanFragmentRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment_prepare, "exec_plan_fragment_prepare");
    expect_accepted<PExecPlanFragmentStartRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment_start, "exec_plan_fragment_start");
    expect_accepted<PJdbcTestConnectionRequest, PJdbcTestConnectionResult>(
            &PInternalService::test_jdbc_connection, "test_jdbc_connection");
    expect_accepted<PGroupCommitInsertRequest, PGroupCommitInsertResponse>(
            &PInternalService::group_commit_insert, "group_commit_insert");
    PTabletKeyLookupRequest point_request;
    point_request.set_tablet_id(1);
    expect_accepted<PTabletKeyLookupRequest, PTabletKeyLookupResponse>(
            &PInternalService::tablet_fetch_data, "tablet_fetch_data", point_request);
    expect_accepted<PConstantExprRequest, PConstantExprResult>(
            &PInternalService::fold_constant_expr, "fold_constant_expr");
}

TEST_F(InternalServiceRequestAuthTest, RejectsUnknownRevokedAndReplacedKeys) {
    PExecPlanFragmentRequest request;
    brpc::Controller controller;
    sign(&controller, request, "exec_plan_fragment");
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    trust_key(_public_key);
    EXPECT_TRUE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    // A same-process heartbeat must still replace/remove its old key, including a downgrade.
    trust_key("replacement key");
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    trust_key(_public_key);
    _env.update_frontends({}, 42);
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
}

TEST_F(InternalServiceRequestAuthTest, RejectsPayloadTargetAndMethodChanges) {
    trust_key(_public_key);
    PExecPlanFragmentRequest request;
    brpc::Controller controller;
    _env.update_frontends(_env.get_frontends(), 42, 1);
    sign(&controller, request, "exec_plan_fragment");
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    _env.update_frontends(_env.get_frontends(), 42, 0);
    sign(&controller, request, "exec_plan_fragment", 43);
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    sign(&controller, request, "exec_plan_fragment");
    EXPECT_FALSE(
            _service->_check_request_auth(&controller, request, "exec_plan_fragment_prepare").ok());
    request.set_request("modified plan");
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
}

TEST_F(InternalServiceRequestAuthTest, ExplicitUpgradeSettingAcceptsLegacyRequests) {
    config::enable_internal_rpc_request_auth = false;
    PExecPlanFragmentRequest request;
    EXPECT_TRUE(_service->_check_request_auth(nullptr, request, "exec_plan_fragment").ok());
}

TEST_F(InternalServiceRequestAuthTest, RemoteAuthorityRequiresExplicitPublicKeyTrust) {
    _env.update_frontends({}, 42);
    PExecPlanFragmentRequest request;
    brpc::Controller controller;
    sign(&controller, request, "exec_plan_fragment");
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    config::trusted_remote_frontend_public_keys = "unrelated-key, " + _public_key;
    EXPECT_TRUE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    sign(&controller, request, "exec_plan_fragment", 43);
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
    config::trusted_remote_frontend_public_keys.clear();
    sign(&controller, request, "exec_plan_fragment");
    EXPECT_FALSE(_service->_check_request_auth(&controller, request, "exec_plan_fragment").ok());
}

TEST_F(InternalServiceRequestAuthTest, HandshakeReportsRegistrationWithoutRegisteringCallerKeys) {
    _env.update_frontends({}, 42);
    PHandShakeRequest request;
    request.set_hello("probe");
    request.set_frontend_public_key(_public_key);
    auto probe = [&] {
        PHandShakeResponse response;
        CountingClosure done;
        _service->hand_shake(nullptr, &request, &response, &done);
        EXPECT_EQ(done.calls.load(), 1);
        EXPECT_EQ(response.hello(), "probe");
        EXPECT_EQ(_service->_light_work_pool.get_queue_size(), 0);
        return response;
    };
    EXPECT_FALSE(probe().frontend_key_registered());
    EXPECT_TRUE(_env.get_frontends().empty());
    trust_key(_public_key);
    EXPECT_TRUE(probe().frontend_key_registered());
    _env.update_frontends({}, 42);
    config::trusted_remote_frontend_public_keys = _public_key;
    EXPECT_TRUE(probe().frontend_key_registered());
    config::trusted_remote_frontend_public_keys.clear();
    config::enable_internal_rpc_request_auth = false;
    EXPECT_TRUE(probe().frontend_key_registered());
    request.clear_frontend_public_key();
    EXPECT_FALSE(probe().has_frontend_key_registered());
}

TEST_F(InternalServiceRequestAuthTest, Http2GrpcPreservesSignedMetadata) {
    trust_key(_public_key);
    config::enable_java_support = false;
    brpc::Server server;
    ASSERT_EQ(server.AddService(_service.get(), brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    {
        // BRPC 1.4 intentionally retains its bthread keytable pool after Join.
        // Scope the dependency workaround to startup; keep all RPC allocations checked.
        debug::ScopedLeakCheckDisabler disable_lsan;
        ASSERT_EQ(server.Start("127.0.0.1:0", nullptr), 0);
    }
    Defer stop_server([&] {
        server.Stop(0);
        server.Join();
    });
    brpc::ChannelOptions options;
    options.protocol = "h2:grpc";
    options.timeout_ms = 2000;
    brpc::Channel channel;
    ASSERT_EQ(channel.Init(server.listen_address(), &options), 0);
    PBackendService_Stub stub(&channel);
    PHandShakeRequest probe;
    probe.set_frontend_public_key(_public_key);
    PHandShakeResponse registered;
    brpc::Controller probe_controller;
    stub.hand_shake(&probe_controller, &probe, &registered, nullptr);
    ASSERT_FALSE(probe_controller.Failed()) << probe_controller.ErrorText();
    ASSERT_TRUE(registered.frontend_key_registered());
    PJdbcTestConnectionRequest request;
    PJdbcTestConnectionResult response;
    brpc::Controller controller;
    sign(&controller, request, "test_jdbc_connection");
    stub.test_jdbc_connection(&controller, &request, &response, nullptr);
    ASSERT_FALSE(controller.Failed()) << controller.ErrorText();
    // Reaching the Java-disabled check proves that the real service accepted the signed headers,
    // without loading a driver or requiring a database connection in the transport test.
    ASSERT_EQ(response.status().status_code(), TStatusCode::INTERNAL_ERROR);
    ASSERT_GT(response.status().error_msgs_size(), 0);
    EXPECT_NE(response.status().error_msgs(0).find("enable_java_support"), std::string::npos);

    brpc::Controller unsigned_controller;
    PJdbcTestConnectionResult unsigned_response;
    stub.test_jdbc_connection(&unsigned_controller, &request, &unsigned_response, nullptr);
    ASSERT_FALSE(unsigned_controller.Failed()) << unsigned_controller.ErrorText();
    EXPECT_EQ(unsigned_response.status().status_code(), TStatusCode::NOT_AUTHORIZED);
}

TEST_F(InternalServiceRequestAuthTest, ExternalScannerRejectsLegacyUnsignedAndMalformedPlans) {
    TQueryPlanInfo plan;
    plan.query_id.__set_hi(1);
    plan.query_id.__set_lo(2);
    ThriftSerializer serializer(false, 128);
    std::string bytes;
    ASSERT_TRUE(serializer.serialize(&plan, &bytes).ok());
    TQueryPlanInfo decoded;
    auto status = BaseBackendService::_decode_external_query_plan(
            encode(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size()), {},
            GetCurrentTimeMicros() / 1000, &decoded);
    EXPECT_EQ(status.code(), ErrorCode::NOT_AUTHORIZED);
    EXPECT_FALSE(BaseBackendService::_decode_external_query_plan(
                         "not base64", {}, GetCurrentTimeMicros() / 1000, &decoded)
                         .ok());
    config::enable_internal_rpc_request_auth = false;
    EXPECT_TRUE(BaseBackendService::_decode_external_query_plan(
                        encode(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size()),
                        {}, GetCurrentTimeMicros() / 1000, &decoded)
                        .ok());
}

TEST_F(InternalServiceRequestAuthTest, ExternalScannerUsesOnlyAuthenticatedInnerPlan) {
    trust_key(_public_key);
    TQueryPlanInfo inner;
    inner.query_id.__set_hi(1);
    inner.query_id.__set_lo(2);
    ThriftSerializer serializer(false, 128);
    std::string bytes;
    ASSERT_TRUE(serializer.serialize(&inner, &bytes).ok());
    brpc::Controller headers;
    sign_bytes(&headers, bytes, "open_scanner", 0);
    TQueryPlanAuthorization authorization;
    authorization.__set_serialized_plan(bytes);
    authorization.__set_public_key(_public_key);
    authorization.__set_timestamp(*headers.http_request().GetHeader("x-doris-rpc-time"));
    authorization.__set_signature(*headers.http_request().GetHeader("x-doris-rpc-signature"));
    TQueryPlanInfo outer = inner;
    outer.query_id.__set_hi(999);
    outer.__set_authorization(authorization);
    ASSERT_TRUE(serializer.serialize(&outer, &bytes).ok());
    TQueryPlanInfo decoded;
    auto encoded = encode(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size());
    ASSERT_TRUE(BaseBackendService::_decode_external_query_plan(
                        encoded, _env.get_frontends(), GetCurrentTimeMicros() / 1000, &decoded)
                        .ok());
    EXPECT_FALSE(BaseBackendService::_decode_external_query_plan(
                         encoded, _env.get_frontends(), GetCurrentTimeMicros() / 1000, &decoded, 1)
                         .ok());
    ASSERT_TRUE(BaseBackendService::_decode_external_query_plan(
                        encoded, _env.get_frontends(), GetCurrentTimeMicros() / 1000, &decoded, 0)
                        .ok());
    EXPECT_EQ(decoded.query_id.hi, 1);
    EXPECT_FALSE(decoded.__isset.authorization);
    EXPECT_FALSE(BaseBackendService::_decode_external_query_plan(
                         encoded, {}, GetCurrentTimeMicros() / 1000, &decoded)
                         .ok());
    outer.authorization.serialized_plan += "modified";
    ASSERT_TRUE(serializer.serialize(&outer, &bytes).ok());
    EXPECT_FALSE(BaseBackendService::_decode_external_query_plan(
                         encode(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size()),
                         _env.get_frontends(), GetCurrentTimeMicros() / 1000, &decoded)
                         .ok());
}

TEST_F(InternalServiceRequestAuthTest, SnapshotReplacementRevokesNewReadersAndPreservesOldReaders) {
    trust_key(_public_key);
    auto original = _env.rpc_auth_snapshot();
    ASSERT_TRUE(original->keys.contains(_public_key));
    auto membership = _env.get_frontends();
    membership[0].__isset.rpc_public_key = false;
    _env.update_frontends(membership, 99, 7);
    auto replacement = _env.rpc_auth_snapshot();
    EXPECT_EQ(99, replacement->backend_id);
    EXPECT_EQ(7, replacement->cluster_id);
    EXPECT_FALSE(replacement->keys.contains(_public_key));
    EXPECT_EQ(42, original->backend_id);
    EXPECT_EQ(0, original->cluster_id);
    EXPECT_TRUE(original->keys.contains(_public_key));
    _env.update_frontends({}, 100, 8);
    EXPECT_TRUE(_env.rpc_auth_snapshot()->keys.empty());
}

TEST_F(InternalServiceRequestAuthTest, EveryExecutionEntryReportsRepairBeforeQueueing) {
    _env.update_frontends({}, 42, 0);
    expect_registration_required<PExecPlanFragmentRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment, "exec_plan_fragment");
    expect_registration_required<PExecPlanFragmentRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment_prepare, "exec_plan_fragment_prepare");
    expect_registration_required<PExecPlanFragmentStartRequest, PExecPlanFragmentResult>(
            &PInternalService::exec_plan_fragment_start, "exec_plan_fragment_start");
    expect_registration_required<PJdbcTestConnectionRequest, PJdbcTestConnectionResult>(
            &PInternalService::test_jdbc_connection, "test_jdbc_connection");
    expect_registration_required<PGroupCommitInsertRequest, PGroupCommitInsertResponse>(
            &PInternalService::group_commit_insert, "group_commit_insert");
    PTabletKeyLookupRequest point;
    point.set_tablet_id(1);
    expect_registration_required<PTabletKeyLookupRequest, PTabletKeyLookupResponse>(
            &PInternalService::tablet_fetch_data, "tablet_fetch_data", point);
    expect_registration_required<PConstantExprRequest, PConstantExprResult>(
            &PInternalService::fold_constant_expr, "fold_constant_expr");
}

TEST_F(InternalServiceRequestAuthTest, OnlyUnpublishedValidRequestsInviteRegistrationRepair) {
    _env.update_frontends({}, 42, 0);
    PExecPlanFragmentRequest request;
    PExecPlanFragmentResult response;
    CountingClosure done;
    brpc::Controller controller;
    sign(&controller, request, "exec_plan_fragment");
    _service->exec_plan_fragment(&controller, &request, &response, &done);
    EXPECT_EQ(1, done.calls.load());
    EXPECT_EQ(TStatusCode::NOT_AUTHORIZED, response.status().status_code());
    EXPECT_TRUE(response.status().rpc_auth_registration_required());
    EXPECT_EQ(0, _service->_light_work_pool.get_queue_size());
    controller.http_request().SetHeader("x-doris-rpc-signature", "invalid");
    response.Clear();
    _service->exec_plan_fragment(&controller, &request, &response, &done);
    EXPECT_FALSE(response.status().rpc_auth_registration_required());
    EXPECT_EQ(2, done.calls.load());
}

TEST_F(InternalServiceRequestAuthTest,
       SinglePayloadScannerTrailerRejectsMalformedOrChangedCapabilities) {
    trust_key(_public_key);
    TQueryPlanInfo plan;
    plan.query_id.__set_hi(1);
    plan.query_id.__set_lo(2);
    ThriftSerializer serializer(false, 128);
    std::string prefix;
    ASSERT_TRUE(serializer.serialize(&plan, &prefix).ok());
    const std::string domain = "DORIS-SCAN-AUTH\1";
    brpc::Controller headers;
    sign_bytes(&headers, domain + prefix, "open_scanner", 0);
    std::string trailer = domain;
    for (const auto& field : {_public_key, *headers.http_request().GetHeader("x-doris-rpc-time"),
                              *headers.http_request().GetHeader("x-doris-rpc-signature")}) {
        trailer.push_back(static_cast<char>(field.size() >> 8));
        trailer.push_back(static_cast<char>(field.size()));
        trailer += field;
    }
    auto decode = [&](const std::string& bytes) {
        TQueryPlanInfo decoded;
        return BaseBackendService::_decode_external_query_plan_with_authority(
                encode(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size()),
                *_env.rpc_auth_snapshot(), GetCurrentTimeMicros() / 1000, &decoded);
    };
    ASSERT_TRUE(decode(prefix + trailer).ok());
    EXPECT_FALSE(decode(prefix + trailer + "extra").ok());
    EXPECT_FALSE(decode(prefix + trailer + trailer).ok());
    EXPECT_FALSE(decode(prefix + trailer.substr(0, trailer.size() - 1)).ok());
    auto future_version = trailer;
    future_version[domain.size() - 1] = 2;
    EXPECT_FALSE(decode(prefix + future_version).ok());
    plan.query_id.__set_hi(999);
    std::string changed;
    ASSERT_TRUE(serializer.serialize(&plan, &changed).ok());
    EXPECT_FALSE(decode(changed + trailer).ok());
    EXPECT_FALSE(decode(prefix + std::string(1025, 'x')).ok());
    config::enable_internal_rpc_request_auth = false;
    EXPECT_TRUE(decode(prefix).ok());
    EXPECT_TRUE(decode(prefix + trailer).ok());
    EXPECT_FALSE(decode(prefix + future_version).ok());
}

} // namespace doris
