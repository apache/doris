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

#include "meta-service/meta_service_http.h"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <fmt/format.h>
#include <gen_cpp/cloud.pb.h>
#include <google/protobuf/message.h>
#include <google/protobuf/stubs/callback.h>
#include <google/protobuf/util/json_util.h>
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <rapidjson/error/en.h>
#include <rapidjson/prettywriter.h>
#include <rapidjson/rapidjson.h>
#include <rapidjson/stringbuffer.h>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/configbase.h"
#include "common/defer.h"
#include "common/http_helper.h"
#include "common/http_token_manager.h"
#include "common/logging.h"
#include "common/util.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service.h"
#include "meta-store/keys.h"
#include "meta-store/mem_txn_kv.h"
#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"
#include "mock_resource_manager.h"
#include "resource-manager/resource_manager.h"
#include "scoped_legacy_instance_rpc.h"

namespace doris::cloud {

extern std::unique_ptr<MetaServiceProxy> get_meta_service(bool mock_resource_mgr);

template <typename Request, typename Response>
using MetaServiceMethod = void (MetaService::*)(google::protobuf::RpcController*, const Request*,
                                                Response*, google::protobuf::Closure*);

template <typename Result>
struct JsonTemplate {
    MetaServiceResponseStatus status;
    std::optional<Result> result;

    static JsonTemplate parse(const std::string& json) {
        static_assert(std::is_base_of_v<::google::protobuf::Message, Result>);

        MetaServiceResponseStatus status;
        google::protobuf::util::JsonParseOptions options;
        options.ignore_unknown_fields = true;
        auto ss = google::protobuf::util::JsonStringToMessage(json, &status, options);
        EXPECT_TRUE(ss.ok()) << "JSON Parse result: " << ss.ToString() << ", body: " << json;

        rapidjson::Document d;
        rapidjson::ParseResult ps = d.Parse(json.c_str());
        EXPECT_TRUE(ps) << __PRETTY_FUNCTION__
                        << " parse failed: " << rapidjson::GetParseError_En(ps.Code())
                        << ", body: " << json;

        if (!ps.IsError() && d.HasMember("result")) {
            rapidjson::StringBuffer sb;
            rapidjson::PrettyWriter<rapidjson::StringBuffer> writer(sb);
            d["result"].Accept(writer);
            std::string content = sb.GetString();
            Result result;
            auto s = google::protobuf::util::JsonStringToMessage(content, &result);
            EXPECT_TRUE(s.ok()) << "JSON Parse result: " << s.ToString()
                                << ", content: " << content;
            return {std::move(status), std::move(result)};
        }
        return {std::move(status), {}};
    }
};

class HttpContext {
public:
    HttpContext(bool mock_resource_mgr = false)
            : meta_service_(get_meta_service(mock_resource_mgr)) {
        auto sp = SyncPoint::get_instance();
        sp->set_call_back("encrypt_ak_sk:get_encryption_key", [](auto&& args) {
            auto* ret = try_any_cast<int*>(args[0]);
            *ret = 0;
            auto* key = try_any_cast<std::string*>(args[1]);
            *key = "test";
            auto* key_id = try_any_cast<int64_t*>(args[2]);
            *key_id = 1;
        });
        sp->set_call_back("decrypt_ak_sk:get_encryption_key", [](auto&& args) {
            auto* key = try_any_cast<std::string*>(args[0]);
            *key = "test";
            auto* ret = try_any_cast<int*>(args[1]);
            *ret = 0;
        });
        sp->enable_processing();

        brpc::ServerOptions options;
        server.AddService(meta_service_.get(), brpc::ServiceOwnership::SERVER_DOESNT_OWN_SERVICE);
        if (server.Start("0.0.0.0:0", &options) == -1) {
            perror("Start brpc server");
        }
    }

    ~HttpContext() {
        server.Stop(0);
        server.Join();

        auto sp = SyncPoint::get_instance();
        sp->clear_all_call_backs();
        sp->clear_trace();
        sp->disable_processing();
    }

    template <typename Response>
    std::tuple<int, Response> query(std::string_view resource, std::string_view params,
                                    std::optional<std::string_view> body = {}) {
        butil::EndPoint endpoint = server.listen_address();

        brpc::Channel channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_HTTP;
        EXPECT_EQ(channel.Init(endpoint, &options), 0) << "Fail to initialize channel";

        brpc::Controller ctrl;
        if (params.find("token=") != std::string_view::npos) {
            ctrl.http_request().uri() = fmt::format("0.0.0.0:{}/MetaService/http/{}?{}",
                                                    endpoint.port, resource, params);
        } else {
            ctrl.http_request().uri() =
                    fmt::format("0.0.0.0:{}/MetaService/http/{}?token={}&{}", endpoint.port,
                                resource, config::http_token, params);
        }
        if (body.has_value()) {
            ctrl.http_request().set_method(brpc::HTTP_METHOD_POST);
            ctrl.request_attachment().append(body->data(), body->size());
        }
        channel.CallMethod(nullptr, &ctrl, nullptr, nullptr, nullptr);
        int status_code = ctrl.http_response().status_code();

        std::string response_body = ctrl.response_attachment().to_string();
        LOG(INFO) << __PRETTY_FUNCTION__ << " response body: " << response_body;
        if constexpr (std::is_base_of_v<::google::protobuf::Message, Response>) {
            Response resp;
            auto s = google::protobuf::util::JsonStringToMessage(response_body, &resp);
            static_assert(std::is_base_of_v<::google::protobuf::Message, Response>);
            EXPECT_TRUE(s.ok()) << __PRETTY_FUNCTION__ << " Parse JSON: " << s.ToString();
            return {status_code, std::move(resp)};
        } else if constexpr (std::is_same_v<std::string, Response>) {
            return {status_code, std::move(response_body)};
        } else {
            return {status_code, {}};
        }
    }

    template <typename Response>
    std::tuple<int, JsonTemplate<Response>> query_with_result(std::string_view resource,
                                                              std::string_view param) {
        auto [status_code, body] = query<std::string>(resource, param);
        LOG_INFO(__PRETTY_FUNCTION__).tag("body", body);
        return {status_code, JsonTemplate<Response>::parse(body)};
    }

    template <typename Response, typename Request>
    std::tuple<int, Response> forward(std::string_view query, const Request& req) {
        static_assert(std::is_base_of_v<::google::protobuf::Message, Request>);

        butil::EndPoint endpoint = server.listen_address();

        brpc::Channel channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_HTTP;
        EXPECT_EQ(channel.Init(endpoint, &options), 0) << "Fail to initialize channel";

        brpc::Controller ctrl;
        ctrl.http_request().set_method(brpc::HTTP_METHOD_POST);
        ctrl.http_request().uri() = fmt::format(
                "0.0.0.0:{}/MetaService/http/{}{}token={}", endpoint.port, query,
                (query.find('?') != std::string_view::npos) ? "&" : "?", config::http_token);
        ctrl.request_attachment().append(proto_to_json(req));
        LOG_INFO("request attachment").tag("msg", ctrl.request_attachment().to_string());
        channel.CallMethod(nullptr, &ctrl, nullptr, nullptr, nullptr);
        int status_code = ctrl.http_response().status_code();

        std::string response_body = ctrl.response_attachment().to_string();
        if constexpr (std::is_base_of_v<::google::protobuf::Message, Response>) {
            Response resp;
            auto s = google::protobuf::util::JsonStringToMessage(response_body, &resp);
            EXPECT_TRUE(s.ok()) << __PRETTY_FUNCTION__ << " Parse JSON: " << s.ToString()
                                << ", body: " << response_body << ", query: " << query;
            return {status_code, std::move(resp)};
        } else if (std::is_same_v<std::string, Response>) {
            return {status_code, std::move(response_body)};
        } else {
            return {status_code, {}};
        }
    }
    template <typename Response, typename Request>
    std::tuple<int, JsonTemplate<Response>> forward_with_result(std::string_view query,
                                                                const Request& req) {
        auto [status_code, body] = forward<std::string>(query, req);
        LOG_INFO(__PRETTY_FUNCTION__).tag("body", body);
        return {status_code, JsonTemplate<Response>::parse(body)};
    }

    InstanceInfoPB get_instance_info(std::string_view instance_id) {
        InstanceKeyInfo key_info {instance_id};
        std::string key;
        std::string val;
        instance_key(key_info, &key);
        std::unique_ptr<Transaction> txn;
        EXPECT_EQ(meta_service_->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
        EXPECT_EQ(txn->get(key, &val), TxnErrorCode::TXN_OK);
        InstanceInfoPB instance;
        instance.ParseFromString(val);
        return instance;
    }

private:
    std::unique_ptr<MetaServiceProxy> meta_service_;
    brpc::Server server;
};

static std::string next_rowset_id() {
    static int cnt = 0;
    return std::to_string(++cnt);
}

static void add_tablet(CreateTabletsRequest& req, int64_t table_id, int64_t index_id,
                       int64_t partition_id, int64_t tablet_id) {
    auto tablet = req.add_tablet_metas();
    tablet->set_table_id(table_id);
    tablet->set_index_id(index_id);
    tablet->set_partition_id(partition_id);
    tablet->set_tablet_id(tablet_id);
    auto schema = tablet->mutable_schema();
    schema->set_schema_version(0);
    auto first_rowset = tablet->add_rs_metas();
    first_rowset->set_rowset_id(0); // required
    first_rowset->set_rowset_id_v2(next_rowset_id());
    first_rowset->set_start_version(0);
    first_rowset->set_end_version(1);
    first_rowset->mutable_tablet_schema()->CopyFrom(*schema);
}

static void create_tablet(MetaService* meta_service, int64_t db_id, int64_t table_id,
                          int64_t index_id, int64_t partition_id, int64_t tablet_id) {
    brpc::Controller cntl;
    CreateTabletsRequest req;
    CreateTabletsResponse res;
    req.set_db_id(db_id);
    add_tablet(req, table_id, index_id, partition_id, tablet_id);
    meta_service->create_tablets(&cntl, &req, &res, nullptr);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << tablet_id;
}

static void get_tablet_stats(MetaService* meta_service, int64_t table_id, int64_t index_id,
                             int64_t partition_id, int64_t tablet_id, GetTabletStatsResponse& res) {
    brpc::Controller cntl;
    GetTabletStatsRequest req;
    auto idx = req.add_tablet_idx();
    idx->set_table_id(table_id);
    idx->set_index_id(index_id);
    idx->set_partition_id(partition_id);
    idx->set_tablet_id(tablet_id);
    meta_service->get_tablet_stats(&cntl, &req, &res, nullptr);
}

static void begin_txn(MetaService* meta_service, int64_t db_id, const std::string& label,
                      int64_t table_id, int64_t& txn_id) {
    brpc::Controller cntl;
    BeginTxnRequest req;
    BeginTxnResponse res;
    auto txn_info = req.mutable_txn_info();
    txn_info->set_db_id(db_id);
    txn_info->set_label(label);
    txn_info->add_table_ids(table_id);
    txn_info->set_timeout_ms(36000);
    meta_service->begin_txn(&cntl, &req, &res, nullptr);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << label;
    ASSERT_TRUE(res.has_txn_id()) << label;
    txn_id = res.txn_id();
}

static void commit_txn(MetaService* meta_service, int64_t db_id, int64_t txn_id,
                       const std::string& label) {
    brpc::Controller cntl;
    CommitTxnRequest req;
    CommitTxnResponse res;
    req.set_db_id(db_id);
    req.set_txn_id(txn_id);
    meta_service->commit_txn(&cntl, &req, &res, nullptr);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << label;
}

static doris::RowsetMetaCloudPB create_rowset(int64_t txn_id, int64_t tablet_id,
                                              int64_t version = -1, int num_rows = 100) {
    doris::RowsetMetaCloudPB rowset;
    rowset.set_rowset_id(0); // required
    rowset.set_rowset_id_v2(next_rowset_id());
    rowset.set_tablet_id(tablet_id);
    rowset.set_txn_id(txn_id);
    if (version > 0) {
        rowset.set_start_version(version);
        rowset.set_end_version(version);
    }
    rowset.set_num_segments(1);
    rowset.set_num_rows(num_rows);
    rowset.set_data_disk_size(num_rows * 100);
    rowset.set_index_disk_size(num_rows * 10);
    rowset.set_total_disk_size(num_rows * 110);
    rowset.mutable_tablet_schema()->set_schema_version(0);
    rowset.set_txn_expiration(::time(nullptr)); // Required by DCHECK
    return rowset;
}

static void prepare_rowset(MetaService* meta_service, const doris::RowsetMetaCloudPB& rowset,
                           CreateRowsetResponse& res) {
    brpc::Controller cntl;
    auto arena = res.GetArena();
    auto req = google::protobuf::Arena::CreateMessage<CreateRowsetRequest>(arena);
    req->mutable_rowset_meta()->CopyFrom(rowset);
    meta_service->prepare_rowset(&cntl, req, &res, nullptr);
    if (!arena) delete req;
}

static void commit_rowset(MetaService* meta_service, const doris::RowsetMetaCloudPB& rowset,
                          CreateRowsetResponse& res) {
    brpc::Controller cntl;
    auto arena = res.GetArena();
    auto req = google::protobuf::Arena::CreateMessage<CreateRowsetRequest>(arena);
    req->mutable_rowset_meta()->CopyFrom(rowset);
    meta_service->commit_rowset(&cntl, req, &res, nullptr);
    if (!arena) delete req;
}

static void insert_rowset(MetaService* meta_service, int64_t db_id, const std::string& label,
                          int64_t table_id, int64_t tablet_id) {
    int64_t txn_id = 0;
    ASSERT_NO_FATAL_FAILURE(begin_txn(meta_service, db_id, label, table_id, txn_id));
    CreateRowsetResponse res;
    auto rowset = create_rowset(txn_id, tablet_id);
    prepare_rowset(meta_service, rowset, res);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << label;
    res.Clear();
    ASSERT_NO_FATAL_FAILURE(commit_rowset(meta_service, rowset, res));
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << label;
    commit_txn(meta_service, db_id, txn_id, label);
}

TEST(MetaServiceHttpTest, SplitHttpApiPath) {
    {
        auto path = split_http_api_path("v1/create_instance");
        ASSERT_EQ(path.version, "v1");
        ASSERT_EQ(path.route, "create_instance");
    }
    {
        auto path = split_http_api_path("v2/create_instance");
        ASSERT_EQ(path.version, "v2");
        ASSERT_EQ(path.route, "create_instance");
    }
    {
        auto path = split_http_api_path("create_instance");
        ASSERT_TRUE(path.version.empty());
        ASSERT_EQ(path.route, "create_instance");
    }
    {
        auto path = split_http_api_path("version/create_instance");
        ASSERT_TRUE(path.version.empty());
        ASSERT_EQ(path.route, "version/create_instance");
    }
}

TEST(MetaServiceHttpTest, ResolveHttpHandlerByVersion) {
    // clang-format off
    HttpHandlerInfo handler_info {
            .handler = [](void*, brpc::Controller*) { return HttpResponse {200, "v1", ""}; },
            .versioned_handlers = {{"v2",
                                    [](void*, brpc::Controller*) {
                                        return HttpResponse {200, "v2", ""};
                                    }}},
            .role = HttpRole::META_SERVICE};
    // clang-format on

    ASSERT_EQ(resolve_http_handler(handler_info, ""), &handler_info.handler);
    ASSERT_EQ(resolve_http_handler(handler_info, "v1"), &handler_info.handler);
    ASSERT_EQ(resolve_http_handler(handler_info, "v2"), &handler_info.versioned_handlers.at("v2"));
    ASSERT_EQ(resolve_http_handler(handler_info, "v3"), nullptr);

    const auto& handlers = get_http_handlers();
    auto it = handlers.find("add_cluster");
    ASSERT_NE(it, handlers.end());
    ASSERT_EQ(resolve_http_handler(it->second, ""), &it->second.handler);
    ASSERT_EQ(resolve_http_handler(it->second, "v1"), &it->second.handler);
    ASSERT_EQ(resolve_http_handler(it->second, "v2"), nullptr);

    for (std::string_view route : {"analyze_snapshot_retained", "get_snapshot_retained_analysis"}) {
        it = handlers.find(route);
        ASSERT_NE(it, handlers.end());
        ASSERT_EQ(it->second.role, HttpRole::RECYCLER);
    }
}

TEST(MetaServiceHttpTest, InstanceTest) {
    HttpContext ctx;

    // case: normal create instance
    {
        CreateInstanceRequest req;
        req.set_instance_id("test_instance");
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // case: request has invalid argument
    {
        CreateInstanceRequest req;
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    // case: rename instance
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        req.set_name("new_name");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("rename_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_EQ(instance.name(), "new_name");
    }

    // The default instance sse is disabled, to execute enable first.
    // case: enable instance sse
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("enable_instance_sse", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_TRUE(instance.sse_enabled());
    }

    // case: disable instance sse
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("disable_instance_sse", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_FALSE(instance.sse_enabled());
    }

    // case: get instance
    {
        auto [status_code, resp] =
                ctx.query_with_result<InstanceInfoPB>("get_instance", "instance_id=test_instance");
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        InstanceInfoPB instance = resp.result.value();
        ASSERT_EQ(instance.instance_id(), "test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::NORMAL);
    }

    // case: set over_due instance
    {
        AlterInstanceRequest req;
        req.set_op(AlterInstanceRequest::SET_OVERDUE);
        req.set_instance_id("test_instance");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("set_instance_status", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::OVERDUE);
    }

    // case: set_normal instance
    {
        AlterInstanceRequest req;
        req.set_op(AlterInstanceRequest::SET_NORMAL);
        req.set_instance_id("test_instance");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("set_instance_status", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::NORMAL);
    }

    // case: get instance by cloud_unique_id
    {
        auto [status_code, resp] = ctx.query_with_result<InstanceInfoPB>(
                "get_instance", "cloud_unique_id=1:test_instance:1");
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        InstanceInfoPB instance = resp.result.value();
        ASSERT_EQ(instance.instance_id(), "test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::NORMAL);
    }

    // case: normal drop instance
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("drop_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::DELETED);
    }
}

TEST(MetaServiceHttpTest, InstanceTestWithVersion) {
    HttpContext ctx;

    // case: normal create instance
    {
        CreateInstanceRequest req;
        req.set_instance_id("test_instance");
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("v1/create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // case: request has invalid argument
    {
        CreateInstanceRequest req;
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("v1/create_instance", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    // case: rename instance
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        req.set_name("new_name");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("v1/rename_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_EQ(instance.name(), "new_name");
    }

    // The default instance sse is disabled, to execute enable first.
    // case: enable instance sse
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("v1/enable_instance_sse", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_TRUE(instance.sse_enabled());
    }

    // case: disable instance sse
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("v1/disable_instance_sse", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_FALSE(instance.sse_enabled());
    }

    // case: get instance
    {
        auto [status_code, resp] = ctx.query_with_result<InstanceInfoPB>(
                "v1/get_instance", "instance_id=test_instance");
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        InstanceInfoPB instance = resp.result.value();
        ASSERT_EQ(instance.instance_id(), "test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::NORMAL);
    }

    // case: normal drop instance
    {
        AlterInstanceRequest req;
        req.set_instance_id("test_instance");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("v1/drop_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info("test_instance");
        ASSERT_EQ(instance.status(), InstanceInfoPB::DELETED);
    }
}

TEST(MetaServiceHttpTest, AlterClusterTestWithVersion) {
    config::enable_cluster_name_check = true;

    HttpContext ctx;
    {
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("v1/create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_cluster_name);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("v1/add_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    {
        GetClusterRequest req;
        req.set_cloud_unique_id("1:" + mock_instance + ":xxxx");
        req.set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward_with_result<ClusterPB>("v1/get_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        ASSERT_EQ(resp.result->cluster_name(), mock_cluster_name);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_cluster_name("rename_cluster_name");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("v1/rename_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("v1/drop_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }
}

TEST(MetaServiceHttpTest, AlterClusterTest) {
    config::enable_cluster_name_check = true;

    HttpContext ctx;
    {
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // case: normal add cluster
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_cluster_name);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name("not-support");
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name("中文not-support");
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name("   ");
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(" not_support  ");
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(" not_support");
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    // no cluster name
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id + "1");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "not have cluster name");
    }

    // cluster name ""
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_name("%");
        req.mutable_cluster()->set_cluster_id(mock_cluster_id + "1");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(),
                  "cluster name not regex with ^[a-zA-Z][a-zA-Z0-9_]*$, please check it");
    }

    config::enable_cluster_name_check = false;
    // cluster name ""
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_name("");
        req.mutable_cluster()->set_cluster_id(mock_cluster_id + "1");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "not have cluster name");
    }

    config::enable_cluster_name_check = true;
    // ok
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        req.mutable_cluster()->set_cluster_name("aaaa");
        req.mutable_cluster()->set_cluster_id(mock_cluster_id + "1");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
        ASSERT_EQ(resp.msg(), "OK");
    }

    // case: request has invalid argument
    {
        AlterClusterRequest req;
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("drop_cluster", req);
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    // add node
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_cluster_name);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        auto node = req.mutable_cluster()->add_nodes();
        node->set_ip("127.0.0.1");
        node->set_heartbeat_port(9999);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_node", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // drop node
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_cluster_name);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        auto node = req.mutable_cluster()->add_nodes();
        node->set_ip("127.0.0.1");
        node->set_heartbeat_port(9999);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("drop_node", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // rename cluster
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_cluster_name("rename_cluster_name");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("rename_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // alter cluster status
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_cluster_status(ClusterStatus::SUSPENDED);
        req.set_op(AlterClusterRequest::SET_CLUSTER_STATUS);
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("set_cluster_status", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // update cluster mysql user name
    {
        AlterClusterRequest req;
        req.mutable_cluster()->add_mysql_user_name("test_user");
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("update_cluster_mysql_user_name", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // decommission_node
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name("rename_cluster_name");
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        auto node = req.mutable_cluster()->add_nodes();
        node->set_ip("127.0.0.1");
        node->set_heartbeat_port(9999);
        node->set_cloud_unique_id("cloud_unique_id");
        auto [add_status_code, add_resp] = ctx.forward<MetaServiceResponseStatus>("add_node", req);
        ASSERT_EQ(add_status_code, 200);
        ASSERT_EQ(add_resp.code(), MetaServiceCode::OK);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("decommission_node", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        auto instance = ctx.get_instance_info(mock_instance);
        ASSERT_EQ(instance.clusters(0).nodes_size(), 1);
        EXPECT_EQ(instance.clusters(0).nodes(0).status(),
                  NodeStatusPB::NODE_STATUS_DECOMMISSIONING);
    }

    // notify_decommissioned
    {
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name("rename_cluster_name");
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_type(ClusterPB::COMPUTE);
        auto node = req.mutable_cluster()->add_nodes();
        node->set_ip("127.0.0.1");
        node->set_heartbeat_port(9999);
        node->set_cloud_unique_id("cloud_unique_id");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("notify_decommissioned", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        auto instance = ctx.get_instance_info(mock_instance);
        ASSERT_EQ(instance.clusters(0).nodes_size(), 1);
        EXPECT_EQ(instance.clusters(0).nodes(0).status(), NodeStatusPB::NODE_STATUS_DECOMMISSIONED);
    }

    // update_cluster_endpoint
    {
        AlterClusterRequest req;
        req.mutable_cluster()->add_mysql_user_name("test_user");
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_id(mock_cluster_id);
        req.mutable_cluster()->set_public_endpoint("127.0.0.2");
        req.mutable_cluster()->set_private_endpoint("127.0.0.3");
        auto [status_code, resp] =
                ctx.forward<MetaServiceResponseStatus>("update_cluster_endpoint", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }
}

class NodeStatusWithoutClusterIdHttpTest : public testing::TestWithParam<std::tuple<bool, bool>> {};

TEST_P(NodeStatusWithoutClusterIdHttpTest, PreservesNamedClusterWithoutStoredId) {
    const auto [explicit_empty_id, notify_decommissioned] = GetParam();
    HttpContext ctx;
    CreateInstanceRequest create_req;
    create_req.set_instance_id("legacy_node_status_instance");
    create_req.set_user_id("test_user");
    create_req.set_name("test_name");
    auto [create_http_status, create_resp] =
            ctx.forward<MetaServiceResponseStatus>("create_instance", create_req);
    ASSERT_EQ(create_http_status, 200);
    ASSERT_EQ(create_resp.code(), MetaServiceCode::OK) << create_resp.msg();

    AlterClusterRequest req;
    req.set_instance_id(create_req.instance_id());
    auto* cluster = req.mutable_cluster();
    cluster->set_type(ClusterPB::COMPUTE);
    cluster->set_cluster_name("legacy_named_cluster");
    if (explicit_empty_id) {
        cluster->set_cluster_id("");
    }
    auto* node = cluster->add_nodes();
    node->set_cloud_unique_id("legacy_node_uid");
    node->set_ip("127.0.0.1");
    node->set_heartbeat_port(9050);
    node->set_status(NodeStatusPB::NODE_STATUS_RUNNING);
    auto [add_http_status, add_resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
    ASSERT_EQ(add_http_status, 200);
    ASSERT_EQ(add_resp.code(), MetaServiceCode::OK) << add_resp.msg();
    auto persisted = ctx.get_instance_info(create_req.instance_id());
    ASSERT_EQ(persisted.clusters_size(), 1);
    ASSERT_TRUE(persisted.clusters(0).cluster_id().empty());
    ASSERT_EQ(persisted.clusters(0).has_cluster_id(), explicit_empty_id);

    // Seed an old timestamp so the refresh is observable even within the same second.
    constexpr int64_t old_mtime = 200;
    persisted.mutable_clusters(0)->mutable_nodes(0)->set_mtime(old_mtime);
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(ctx.meta_service_->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(instance_key({create_req.instance_id()}), persisted.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    auto expected = persisted.clusters(0);

    const auto* operation = notify_decommissioned ? "notify_decommissioned" : "decommission_node";
    auto [http_status, resp] = ctx.forward<MetaServiceResponseStatus>(operation, req);
    ASSERT_EQ(http_status, 200) << resp.ShortDebugString();
    ASSERT_EQ(resp.code(), MetaServiceCode::OK) << resp.msg();
    persisted = ctx.get_instance_info(create_req.instance_id());
    ASSERT_EQ(persisted.clusters_size(), 1);
    ASSERT_EQ(persisted.clusters(0).nodes_size(), 1);
    const auto mtime = persisted.clusters(0).nodes(0).mtime();
    EXPECT_GT(mtime, old_mtime);
    auto* expected_node = expected.mutable_nodes(0);
    expected_node->set_mtime(mtime);
    expected_node->set_status(notify_decommissioned ? NodeStatusPB::NODE_STATUS_DECOMMISSIONED
                                                    : NodeStatusPB::NODE_STATUS_DECOMMISSIONING);
    EXPECT_EQ(persisted.clusters(0).SerializeAsString(), expected.SerializeAsString());
}

INSTANTIATE_TEST_SUITE_P(StoredClusterId, NodeStatusWithoutClusterIdHttpTest,
                         testing::Combine(testing::Bool(), testing::Bool()));

TEST(MetaServiceHttpTest, GetClusterTest) {
    HttpContext ctx(true);

    // add cluster first
    InstanceKeyInfo key_info {mock_instance};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    InstanceInfoPB instance;
    instance.set_instance_id(mock_instance);
    ClusterPB c1;
    c1.set_cluster_name(mock_cluster_name);
    c1.set_cluster_id(mock_cluster_id);
    c1.add_mysql_user_name()->append("m1");
    instance.add_clusters()->CopyFrom(c1);
    ClusterPB c2;
    c2.set_cluster_name(mock_cluster_name + "2");
    c2.set_cluster_id(mock_cluster_id + "2");
    c2.add_mysql_user_name()->append("m2");
    instance.add_clusters()->CopyFrom(c2);
    val = instance.SerializeAsString();

    std::unique_ptr<Transaction> txn;
    std::string get_val;
    ASSERT_EQ(ctx.meta_service_->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(key, val);
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    // case: normal get
    {
        GetClusterRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        req.set_cluster_id(mock_cluster_id);
        req.set_cluster_name(mock_cluster_name);
        auto [status_code, resp] = ctx.forward_with_result<ClusterPB>("get_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        ASSERT_EQ(resp.result->cluster_id(), mock_cluster_id);
    }

    // case: not found
    {
        GetClusterRequest req;
        req.set_cloud_unique_id("unknown_id");
        req.set_cluster_id("unknown_cluster_id");
        req.set_cluster_name("unknown_cluster_name");
        auto [status_code, resp] = ctx.forward_with_result<ClusterPB>("get_cluster", req);
        ASSERT_EQ(status_code, 404);
    }

    // case: get all clusters
    {
        GetClusterRequest req;
        req.set_cloud_unique_id("test_cloud_unique_id");
        auto [status_code, resp] = ctx.forward_with_result<GetClusterResponse>("get_cluster", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        ASSERT_EQ(resp.result->cluster_size(), 2);
    }
}

TEST(MetaServiceHttpTest, AbortTxnTest) {
    HttpContext ctx(true);

    // case: abort txn by txn_id
    {
        int64_t db_id = 666;
        int64_t table_id = 12345;
        std::string label = "abort_txn_by_txn_id";
        std::string cloud_unique_id = "test_cloud_unique_id";
        int64_t txn_id = -1;
        // begin txn
        {
            brpc::Controller cntl;
            BeginTxnRequest req;
            req.set_cloud_unique_id(cloud_unique_id);
            TxnInfoPB txn_info_pb;
            txn_info_pb.set_db_id(db_id);
            txn_info_pb.set_label(label);
            txn_info_pb.add_table_ids(table_id);
            txn_info_pb.set_timeout_ms(36000);
            req.mutable_txn_info()->CopyFrom(txn_info_pb);
            BeginTxnResponse res;
            ctx.meta_service_->begin_txn(
                    reinterpret_cast<::google::protobuf::RpcController*>(&cntl), &req, &res,
                    nullptr);
            ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
            txn_id = res.txn_id();
        }

        // abort txn by txn_id
        {
            AbortTxnRequest req;
            req.set_cloud_unique_id(cloud_unique_id);
            req.set_txn_id(txn_id);
            req.set_reason("test");
            auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("abort_txn", req);
            ASSERT_EQ(status_code, 200);
            ASSERT_EQ(resp.code(), MetaServiceCode::OK);
        }
    }
}

TEST(MetaServiceHttpTest, RetiredServiceMethods) {
    ASSERT_EQ(MetaService::descriptor()->FindMethodByName("alter_iam"), nullptr);
    ASSERT_EQ(RecyclerService::descriptor()->FindMethodByName("recycle_instance"), nullptr);

    HttpContext ctx;
    auto [status_code, body] = ctx.query<std::string>("alter_iam", "");
    ASSERT_EQ(status_code, 404) << body;

    const auto& handlers = get_http_handlers();
    auto it = handlers.find("recycle_instance");
    ASSERT_NE(it, handlers.end());
    ASSERT_EQ(it->second.role, HttpRole::RECYCLER);
}

TEST(MetaServiceHttpTest, AlterRamUserTest) {
    ScopedLegacyInstanceRpc legacy_instance_rpc;
    HttpContext ctx;

    brpc::Controller cntl;
    auto cloud_unique_id = "test_cloud_unique_id";
    std::string instance_id = "alter_ram_user_test_instance_id";
    [[maybe_unused]] auto sp = SyncPoint::get_instance();
    DORIS_CLOUD_DEFER {
        SyncPoint::get_instance()->clear_all_call_backs();
    };
    sp->set_call_back("get_instance_id", [&](auto&& args) {
        auto* ret = try_any_cast_ret<std::string>(args);
        ret->first = instance_id;
        ret->second = true;
    });
    sp->set_call_back("encrypt_ak_sk:get_encryption_key", [](auto&& args) {
        auto* ret = try_any_cast<int*>(args[0]);
        *ret = 0;
        auto* key = try_any_cast<std::string*>(args[1]);
        *key = "test";
        auto* key_id = try_any_cast<int64_t*>(args[2]);
        *key_id = 1;
    });
    sp->set_call_back("decrypt_ak_sk:get_encryption_key", [](auto&& args) {
        auto* key = try_any_cast<std::string*>(args[0]);
        *key = "test";
        auto* ret = try_any_cast<int*>(args[1]);
        *ret = 0;
    });
    sp->enable_processing();

    config::arn_id = "iam_arn";
    config::arn_ak = "iam_ak";
    config::arn_sk = "iam_sk";

    ObjectStoreInfoPB obj;
    obj.set_ak("123");
    obj.set_sk("321");
    obj.set_bucket("456");
    obj.set_prefix("654");
    obj.set_endpoint("789");
    obj.set_region("987");
    obj.set_external_endpoint("888");
    obj.set_provider(ObjectStoreInfoPB::BOS);

    // create instance without ram user
    CreateInstanceRequest create_instance_req;
    create_instance_req.set_instance_id(instance_id);
    create_instance_req.set_user_id("test_user");
    create_instance_req.set_name("test_name");
    create_instance_req.mutable_obj_info()->CopyFrom(obj);
    CreateInstanceResponse create_instance_res;
    ctx.meta_service_->create_instance(reinterpret_cast<::google::protobuf::RpcController*>(&cntl),
                                       &create_instance_req, &create_instance_res, nullptr);
    ASSERT_EQ(create_instance_res.status().code(), MetaServiceCode::OK);

    // get iam and ram user
    GetIamRequest request;
    request.set_cloud_unique_id(cloud_unique_id);
    GetIamResponse response;
    ctx.meta_service_->get_iam(reinterpret_cast<::google::protobuf::RpcController*>(&cntl),
                               &request, &response, nullptr);
    ASSERT_EQ(response.status().code(), MetaServiceCode::OK);
    ASSERT_EQ(response.has_ram_user(), false);
    ASSERT_EQ(response.iam_user().user_id(), "iam_arn");
    ASSERT_EQ(response.iam_user().ak(), "iam_ak");
    ASSERT_EQ(response.iam_user().sk(), "iam_sk");

    // alter ram user
    RamUserPB ram_user;
    ram_user.set_user_id("test_user_id");
    ram_user.set_ak("test_ak");
    ram_user.set_sk("test_sk");
    AlterRamUserRequest alter_ram_user_request;
    alter_ram_user_request.set_instance_id(instance_id);
    alter_ram_user_request.mutable_ram_user()->CopyFrom(ram_user);
    auto [status_code, resp] =
            ctx.forward<MetaServiceResponseStatus>("alter_ram_user", alter_ram_user_request);
    ASSERT_EQ(status_code, 200);
    ASSERT_EQ(resp.code(), MetaServiceCode::OK);

    // get iam and ram user
    ctx.meta_service_->get_iam(reinterpret_cast<::google::protobuf::RpcController*>(&cntl),
                               &request, &response, nullptr);
    ASSERT_EQ(response.status().code(), MetaServiceCode::OK);
    ASSERT_EQ(response.has_ram_user(), true);
    ASSERT_EQ(response.ram_user().user_id(), "test_user_id");
    ASSERT_EQ(response.ram_user().ak(), "test_ak");
    ASSERT_EQ(response.ram_user().sk(), "test_sk");
    sp->clear_all_call_backs();
    sp->clear_trace();
    sp->disable_processing();
}

TEST(MetaServiceHttpTest, AlterObjStoreInfoTest) {
    HttpContext ctx(true);

    {
        // Prepare instance info.
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // case: add new obj store info.
    {
        AlterObjStoreInfoRequest req;
        req.set_cloud_unique_id("cloud_unique_id");
        auto* obj = req.mutable_obj();
        obj->set_ak("123_1");
        obj->set_sk("321_2");
        obj->set_bucket("456_3");
        obj->set_prefix("654_4");
        obj->set_endpoint("789_5");
        obj->set_region("987_5");
        obj->set_external_endpoint("888_");
        obj->set_provider(ObjectStoreInfoPB::BOS);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_obj_info", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info(mock_instance);
        ASSERT_EQ(instance.obj_info().size(), 2);
    }
}

TEST(MetaServiceHttpTest, GetObjStoreInfoTest) {
    HttpContext ctx(true);

    {
        // Prepare instance info.
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    GetObjStoreInfoRequest req;
    req.set_cloud_unique_id("test_cloud_unique_id");
    auto [status_code, resp] =
            ctx.forward_with_result<GetObjStoreInfoResponse>("get_obj_store_info", req);
    ASSERT_EQ(status_code, 200);
    ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
    ASSERT_TRUE(resp.result.has_value());
    ASSERT_EQ(resp.result->obj_info_size(), 1);
    ObjectStoreInfoPB info = resp.result.value().obj_info().at(0);
    ASSERT_EQ(info.ak(), "123");
    ASSERT_EQ(info.sk(), "321");
}

TEST(MetaServiceHttpTest, UpdateAkSkTest) {
    HttpContext ctx(true);

    // Prepare instance info.
    {
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);
        auto* user = req.mutable_ram_user();
        user->set_user_id("user_id");
        user->set_ak("old_ak");
        user->set_sk("old_sk");

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // Case update user ak,sk
    {
        UpdateAkSkRequest req;
        req.set_instance_id(mock_instance);
        auto* user = req.mutable_ram_user();
        user->set_ak("ak");
        user->set_user_id("user_id");
        user->set_sk("sk");

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("update_ak_sk", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }
}

TEST(MetaServiceHttpTest, GetStageTest) {
    HttpContext ctx(true);

    // Prepare instance info.
    {
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    // Create a stage
    {
        CreateStageRequest req;
        req.set_cloud_unique_id("test");
        auto* stage = req.mutable_stage();
        stage->set_stage_id("stage_id");
        stage->set_arn("arn");
        stage->set_comment("comment");
        stage->set_name("stage_name");
        stage->add_mysql_user_name("mysql_user_name");
        stage->add_mysql_user_id("mysql_user_id");
        stage->set_type(StagePB::INTERNAL);

        brpc::Controller ctrl;
        CreateStageResponse resp;
        ctx.meta_service_->create_stage(&ctrl, &req, &resp, nullptr);
        ASSERT_EQ(resp.status().code(), MetaServiceCode::OK);
    }

    // Get stage
    {
        GetStageRequest req;
        req.set_stage_name("stage_name");
        req.set_type(StagePB::INTERNAL);
        req.set_cloud_unique_id("test");
        req.set_mysql_user_id("mysql_user_id");
        req.set_mysql_user_name("mysql_user_name");
        auto [status_code, resp] = ctx.forward_with_result<GetStageResponse>("get_stage", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.status.code(), MetaServiceCode::OK);
        ASSERT_TRUE(resp.result.has_value());
        ASSERT_EQ(resp.result->stage_size(), 1);
        auto& stage = resp.result->stage(0);
        ASSERT_EQ(stage.stage_id(), "stage_id");
    }
}

TEST(MetaServiceHttpTest, GetTabletStatsTest) {
    HttpContext ctx(true);
    auto& meta_service = ctx.meta_service_;
    auto expected_http_body = [](GetTabletStatsResponse response) {
        // The HTTP handler bypasses MetaServiceProxy, so its text response has no actual_code.
        response.mutable_status()->clear_actual_code();
        return response.DebugString() + "\n";
    };

    constexpr auto db_id = 1000, table_id = 10001, index_id = 10002, partition_id = 10003,
                   tablet_id = 10004;
    ASSERT_NO_FATAL_FAILURE(
            create_tablet(meta_service.get(), db_id, table_id, index_id, partition_id, tablet_id));
    GetTabletStatsResponse res;
    get_tablet_stats(meta_service.get(), table_id, index_id, partition_id, tablet_id, res);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    ASSERT_EQ(res.tablet_stats_size(), 1);
    EXPECT_EQ(res.tablet_stats(0).data_size(), 0);
    EXPECT_EQ(res.tablet_stats(0).num_rows(), 0);
    EXPECT_EQ(res.tablet_stats(0).num_rowsets(), 1);
    EXPECT_EQ(res.tablet_stats(0).num_segments(), 0);
    EXPECT_EQ(res.tablet_stats(0).index_size(), 0);
    EXPECT_EQ(res.tablet_stats(0).segment_size(), 0);
    {
        GetTabletStatsRequest req;
        auto idx = req.add_tablet_idx();
        idx->set_table_id(table_id);
        idx->set_index_id(index_id);
        idx->set_partition_id(partition_id);
        idx->set_tablet_id(tablet_id);
        auto [status_code, content] = ctx.forward<std::string>("get_tablet_stats", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(content, expected_http_body(res));
    }

    // Insert rowset
    config::split_tablet_stats = false;
    ASSERT_NO_FATAL_FAILURE(
            insert_rowset(meta_service.get(), 10000, "label1", table_id, tablet_id));
    ASSERT_NO_FATAL_FAILURE(
            insert_rowset(meta_service.get(), 10000, "label2", table_id, tablet_id));
    config::split_tablet_stats = true;
    ASSERT_NO_FATAL_FAILURE(
            insert_rowset(meta_service.get(), 10000, "label3", table_id, tablet_id));
    ASSERT_NO_FATAL_FAILURE(
            insert_rowset(meta_service.get(), 10000, "label4", table_id, tablet_id));
    // Check tablet stats kv
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(ctx.meta_service_->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string data_size_key, data_size_val;
    stats_tablet_data_size_key({mock_instance, table_id, index_id, partition_id, tablet_id},
                               &data_size_key);
    ASSERT_EQ(txn->get(data_size_key, &data_size_val), TxnErrorCode::TXN_OK);
    EXPECT_EQ(*(int64_t*)data_size_val.data(), 22000);
    std::string index_size_key, index_size_val;
    stats_tablet_index_size_key({mock_instance, table_id, index_id, partition_id, tablet_id},
                                &index_size_key);
    ASSERT_EQ(txn->get(index_size_key, &index_size_val), TxnErrorCode::TXN_OK);
    EXPECT_EQ(*(int64_t*)index_size_val.data(), 2000);
    std::string segment_size_key, segment_size_val;
    stats_tablet_segment_size_key({mock_instance, table_id, index_id, partition_id, tablet_id},
                                  &segment_size_key);
    ASSERT_EQ(txn->get(segment_size_key, &segment_size_val), TxnErrorCode::TXN_OK);
    EXPECT_EQ(*(int64_t*)segment_size_val.data(), 20000);
    std::string num_rows_key, num_rows_val;
    stats_tablet_num_rows_key({mock_instance, table_id, index_id, partition_id, tablet_id},
                              &num_rows_key);
    ASSERT_EQ(txn->get(num_rows_key, &num_rows_val), TxnErrorCode::TXN_OK);
    EXPECT_EQ(*(int64_t*)num_rows_val.data(), 200);
    std::string num_rowsets_key, num_rowsets_val;
    stats_tablet_num_rowsets_key({mock_instance, table_id, index_id, partition_id, tablet_id},
                                 &num_rowsets_key);
    ASSERT_EQ(txn->get(num_rowsets_key, &num_rowsets_val), TxnErrorCode::TXN_OK);
    EXPECT_EQ(*(int64_t*)num_rowsets_val.data(), 2);
    std::string num_segs_key, num_segs_val;
    stats_tablet_num_segs_key({mock_instance, table_id, index_id, partition_id, tablet_id},
                              &num_segs_key);
    ASSERT_EQ(txn->get(num_segs_key, &num_segs_val), TxnErrorCode::TXN_OK);
    EXPECT_EQ(*(int64_t*)num_segs_val.data(), 2);
    // Get tablet stats
    res.Clear();
    get_tablet_stats(meta_service.get(), table_id, index_id, partition_id, tablet_id, res);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK);
    ASSERT_EQ(res.tablet_stats_size(), 1);
    EXPECT_EQ(res.tablet_stats(0).data_size(), 44000);
    EXPECT_EQ(res.tablet_stats(0).num_rows(), 400);
    EXPECT_EQ(res.tablet_stats(0).num_rowsets(), 5);
    EXPECT_EQ(res.tablet_stats(0).num_segments(), 4);
    EXPECT_EQ(res.tablet_stats(0).index_size(), 4000);
    EXPECT_EQ(res.tablet_stats(0).segment_size(), 40000);
    {
        GetTabletStatsRequest req;
        auto idx = req.add_tablet_idx();
        idx->set_table_id(table_id);
        idx->set_index_id(index_id);
        idx->set_partition_id(partition_id);
        idx->set_tablet_id(tablet_id);
        auto [status_code, content] = ctx.forward<std::string>("get_tablet_stats", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(content, expected_http_body(res));
    }
}

TEST(MetaServiceHttpTest, ToUnknownUrlTest) {
    HttpContext ctx;
    auto [status_code, content] = ctx.query<std::string>("unkown_resource_xxxxxx", "");
    ASSERT_EQ(status_code, 404);
    ASSERT_EQ(content, "http path not found or not allowed\n");
}

TEST(MetaServiceHttpTest, UnknownFields) {
    HttpContext ctx;
    std::string body =
            "{\"table_id\": 1, \"an_unknown_field\": \"xxxx\", \"cloud_unique_id\": "
            "\"1:test_instance:1\"}";
    auto [status_code, content] = ctx.query<std::string>("get_tablet_stats", "", body);
    ASSERT_EQ(status_code, 200);
}

TEST(MetaServiceHttpTest, EncodeAndDecodeKey) {
    HttpContext ctx;
    {
        auto [status_code, content] =
                ctx.query<std::string>("encode_key", "key_type=InstanceKey&instance_id=test", "");
        ASSERT_EQ(status_code, 200);
        const char* encode_key_output = R"(
┌───────────────────────── 0. key space: 1
│ ┌─────────────────────── 1. instance
│ │                     ┌─ 2. test
│ │                     │ 
▼ ▼                     ▼ 
0110696e7374616e6365000110746573740001
\x01\x10\x69\x6e\x73\x74\x61\x6e\x63\x65\x00\x01\x10\x74\x65\x73\x74\x00\x01

)";
        content.insert(0, 1, '\n');
        ASSERT_EQ(content, encode_key_output);
    }

    {
        auto [status_code, content] = ctx.query<std::string>(
                "decode_key", "key=0110696e7374616e6365000110746573740001", "");
        ASSERT_EQ(status_code, 200);
        const char* decode_key_output = R"(
┌───────────────────────── 0. key space: 1
│ ┌─────────────────────── 1. instance
│ │                     ┌─ 2. test
│ │                     │ 
▼ ▼                     ▼ 
0110696e7374616e6365000110746573740001

)";
        content.insert(0, 1, '\n');
        ASSERT_EQ(content, decode_key_output);
    }
}

TEST(MetaServiceHttpTest, GetValue) {
    HttpContext ctx(true);

    // Prepare instance info.
    {
        CreateInstanceRequest req;
        req.set_instance_id("get_value_instance_id");
        req.set_user_id("test_user");
        req.set_name("test_name");
        ObjectStoreInfoPB obj;
        obj.set_ak("123");
        obj.set_sk("321");
        obj.set_bucket("456");
        obj.set_prefix("654");
        obj.set_endpoint("789");
        obj.set_region("987");
        obj.set_external_endpoint("888");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    auto param = "key_type=InstanceKey&instance_id=get_value_instance_id";
    auto [status_code, content] = ctx.query<std::string>("get_value", param, "");
    ASSERT_EQ(status_code, 200);
    auto instance_info = ctx.get_instance_info("get_value_instance_id");
    auto get_value_output = proto_to_json(instance_info);
    get_value_output.push_back('\n');
    ASSERT_EQ(content, get_value_output);
}

TEST(MetaServiceHttpTest, InvalidToken) {
    HttpContext ctx(true);
    auto [status_code, content] = ctx.query<std::string>("get_value", "token=invalid_token", "");
    ASSERT_EQ(status_code, 403);
    const char* invalid_token_output = "incorrect token\n";
    ASSERT_EQ(content, invalid_token_output);
}

// Captures what the service logs, skipping the logs this file writes about the requests it sends.
class ServerLogSink : public google::LogSink {
public:
    ServerLogSink() { google::AddLogSink(this); }
    ~ServerLogSink() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity, const char*, const char* base_filename, int,
              const google::LogMessageTime&, const char* message,
              std::size_t message_len) override {
        if (std::string_view(base_filename) == "meta_service_http_test.cpp") {
            return;
        }
        std::lock_guard lock(mutex_);
        messages_.emplace_back(message, message_len);
    }

    std::vector<std::string> messages() {
        std::lock_guard lock(mutex_);
        return messages_;
    }

private:
    std::mutex mutex_;
    std::vector<std::string> messages_;
};

TEST(MetaServiceHttpTest, InstanceValidationDoesNotLogCloudUniqueId) {
    auto meta_service = get_meta_service(false);
    const bool check_instance_id = config::enable_check_instance_id;
    config::enable_check_instance_id = true;
    auto* sp = SyncPoint::get_instance();
    DORIS_CLOUD_DEFER {
        config::enable_check_instance_id = check_instance_id;
        sp->clear_all_call_backs();
        sp->disable_processing();
    };

    const std::string instance_id = "validation_log_instance";
    const std::string cloud_unique_id = "1:" + instance_id + ":registered-secret-marker";
    const std::string forged_cloud_unique_id = "1:" + instance_id + ":forged-secret-marker";
    InstanceInfoPB instance;
    instance.set_instance_id(instance_id);
    auto* cluster = instance.add_clusters();
    cluster->set_cluster_id("validation_log_cluster");
    cluster->set_cluster_name("validation_log_cluster");
    cluster->set_type(ClusterPB::COMPUTE);
    auto* node = cluster->add_nodes();
    node->set_cloud_unique_id(cloud_unique_id);
    node->set_ip("127.0.0.1");
    node->set_heartbeat_port(9050);
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(meta_service->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(instance_key({instance_id}), instance.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    meta_service->resource_mgr()->refresh_instance(instance_id, instance);

    auto get_cluster = [&](const std::string& unique_id, const std::string& request_instance_id) {
        brpc::Controller ctrl;
        GetClusterRequest req;
        req.set_cloud_unique_id(unique_id);
        req.set_instance_id(request_instance_id);
        GetClusterResponse res;
        meta_service->get_cluster(&ctrl, &req, &res, nullptr);
        return res.status().code();
    };
    ServerLogSink sink;
    ASSERT_EQ(get_cluster(cloud_unique_id, instance_id), MetaServiceCode::OK);
    EXPECT_EQ(get_cluster(cloud_unique_id, "other_instance"), MetaServiceCode::INVALID_ARGUMENT);
    EXPECT_EQ(get_cluster(forged_cloud_unique_id, ""), MetaServiceCode::INVALID_ARGUMENT);

    sp->set_call_back("get_instance_id_err", [](auto&& args) {
        *try_any_cast<std::string*>(args[0]) = "can't find node from cache";
    });
    sp->set_call_back("is_instance_id_registered", [](auto&& args) {
        *try_any_cast<TxnErrorCode*>(args[0]) = TxnErrorCode::TXN_TOO_OLD;
    });
    sp->enable_processing();
    EXPECT_EQ(get_cluster(cloud_unique_id, ""), MetaServiceCode::INVALID_ARGUMENT);

    std::string logs;
    for (const auto& message : sink.messages()) {
        logs += message + "\n";
    }
    EXPECT_NE(logs.find("instance_id does not belong to cloud_unique_id"), std::string::npos);
    EXPECT_NE(logs.find("but node is not registered"), std::string::npos);
    EXPECT_NE(logs.find("but failed to get instance"), std::string::npos);
    EXPECT_NE(logs.find("instance_id=" + instance_id), std::string::npos);
    EXPECT_EQ(logs.find("registered-secret-marker"), std::string::npos);
    EXPECT_EQ(logs.find("forged-secret-marker"), std::string::npos);
}

TEST(MetaServiceHttpTest, HttpRequestLogsMaskCredentials) {
    const int old_vlog_level = google::SetVLOGLevel("meta_service_http", -1);
    DORIS_CLOUD_DEFER {
        google::SetVLOGLevel("meta_service_http", old_vlog_level);
    };
    std::string origin_token = config::http_token;
    config::http_token = "ms-http-token-secret";
    DORIS_CLOUD_DEFER {
        config::http_token = origin_token;
    };
    ServerLogSink sink;

    HttpContext ctx(true);
    const std::string_view body =
            R"({"obj":{"ak":"ms-body-access-key","sk":"ms-body-secret","bucket":"review-bucket"}})";

    auto [status_without_debug, ignored] =
            ctx.query<std::string>("get_value", "token=ms-wrong-token-secret", body);
    ASSERT_EQ(status_without_debug, 403);
    bool request_summary_logged = false;
    for (const auto& message : sink.messages()) {
        EXPECT_EQ(message.find("http request details from"), std::string::npos) << message;
        EXPECT_EQ(message.find("review-bucket"), std::string::npos) << message;
        request_summary_logged |= message.find("/get_value ret=403") != std::string::npos;
    }
    EXPECT_TRUE(request_summary_logged);

    google::SetVLOGLevel("meta_service_http", DEBUG);
    ctx.query<std::string>("get_value", "key_type=InstanceKey&instance_id=not_exist", body);
    auto [status_code, content] =
            ctx.query<std::string>("get_value", "token=ms-wrong-token-secret", body);
    ASSERT_EQ(status_code, 403);

    int request_logs = 0;
    for (const auto& message : sink.messages()) {
        for (auto secret : {"ms-http-token-secret", "ms-wrong-token-secret", "ms-body-access-key",
                            "ms-body-secret"}) {
            EXPECT_EQ(message.find(secret), std::string::npos) << message;
        }
        if (message.find("\ntoken=***") != std::string::npos) {
            ++request_logs;
            EXPECT_NE(message.find("review-bucket"), std::string::npos) << message;
        }
    }
    EXPECT_EQ(request_logs, 2);
}

TEST(MetaServiceHttpTest, MalformedRequestBodyNotLoggedWithoutDebug) {
    const int old_vlog_level = google::SetVLOGLevel("meta_service_http", -1);
    DORIS_CLOUD_DEFER {
        google::SetVLOGLevel("meta_service_http", old_vlog_level);
    };
    HttpContext ctx(true);
    ServerLogSink sink;
    auto [status_code, body] = ctx.query<std::string>(
            "get_cluster", "",
            R"({"cloud_unique_id":"malformed-body-secret","sk":"another-secret")");
    ASSERT_EQ(status_code, 400);
    EXPECT_EQ(body.find("malformed-body-secret"), std::string::npos);
    EXPECT_EQ(body.find("another-secret"), std::string::npos);
    for (const auto& message : sink.messages()) {
        EXPECT_EQ(message.find("malformed-body-secret"), std::string::npos) << message;
        EXPECT_EQ(message.find("another-secret"), std::string::npos) << message;
        EXPECT_EQ(message.find("http request details from"), std::string::npos) << message;
    }
}

TEST(MetaServiceHttpTest, CloudUniqueIdNotLoggedWithoutDebug) {
    const int old_vlog_level = google::SetVLOGLevel("meta_service_http", -1);
    DORIS_CLOUD_DEFER {
        google::SetVLOGLevel("meta_service_http", old_vlog_level);
    };
    HttpContext ctx;

    InstanceInfoPB instance;
    instance.set_instance_id(mock_instance);
    ClusterPB* cluster = instance.add_clusters();
    cluster->set_cluster_name(mock_cluster_name);
    cluster->set_cluster_id(mock_cluster_id);
    cluster->set_type(ClusterPB::COMPUTE);
    cluster->set_cluster_status(ClusterStatus::NORMAL);
    (*cluster->mutable_properties())["cloudUniqueId"] = "node-secret-property";
    (*cluster->mutable_properties())["review_property"] = "retained-value";
    cluster->add_nodes()->set_cloud_unique_id(fmt::format("1:{}:node-secret-b", mock_instance));
    std::string key;
    instance_key({mock_instance}, &key);
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(ctx.meta_service_->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(key, instance.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    ServerLogSink sink;
    GetClusterRequest req;
    req.set_instance_id(mock_instance);
    req.set_cloud_unique_id(fmt::format("1:{}:node-secret-a", mock_instance));
    req.set_cluster_id(mock_cluster_id);
    auto [status_code, resp] = ctx.forward_with_result<ClusterPB>("get_cluster", req);
    ASSERT_EQ(status_code, 200);
    ASSERT_TRUE(resp.result.has_value());
    ASSERT_EQ(resp.result->nodes(0).cloud_unique_id(),
              fmt::format("1:{}:node-secret-b", mock_instance));

    AlterClusterRequest alter_req;
    alter_req.set_instance_id(mock_instance);
    alter_req.set_op(AlterClusterRequest::SET_CLUSTER_STATUS);
    alter_req.mutable_cluster()->set_cluster_id(mock_cluster_id);
    alter_req.mutable_cluster()->set_cluster_status(ClusterStatus::SUSPENDED);
    auto [alter_code, alter_status] =
            ctx.forward<MetaServiceResponseStatus>("set_cluster_status", alter_req);
    ASSERT_EQ(alter_code, 200);
    ASSERT_EQ(alter_status.code(), MetaServiceCode::OK);

    auto [updated_code, updated] = ctx.forward_with_result<ClusterPB>("get_cluster", req);
    ASSERT_EQ(updated_code, 200);
    ASSERT_TRUE(updated.result.has_value());
    EXPECT_EQ(updated.result->cluster_status(), ClusterStatus::SUSPENDED);
    EXPECT_EQ(updated.result->properties().at("cloudUniqueId"), "node-secret-property");
    ASSERT_EQ(updated.result->nodes_size(), 1);
    EXPECT_EQ(updated.result->nodes(0).cloud_unique_id(),
              fmt::format("1:{}:node-secret-b", mock_instance));

    bool cluster_update_logged = false;
    bool rpc_logs_cluster = false;
    for (const auto& message : sink.messages()) {
        EXPECT_EQ(message.find("node-secret"), std::string::npos) << message;
        if (message.find("before update cluster original:") != std::string::npos) {
            EXPECT_NE(message.find(" after update now: "), std::string::npos) << message;
            EXPECT_NE(message.find("NORMAL"), std::string::npos) << message;
            EXPECT_NE(message.find("SUSPENDED"), std::string::npos) << message;
            EXPECT_NE(message.find("retained-value"), std::string::npos) << message;
            EXPECT_NE(message.find(R"("cloud_unique_id":"***MASKED***")"), std::string::npos)
                    << message;
            EXPECT_NE(message.find(R"("cloudUniqueId":"***MASKED***")"), std::string::npos)
                    << message;
            cluster_update_logged = true;
        }
        rpc_logs_cluster |=
                message.find("begin get_cluster ") != std::string::npos &&
                message.find("cluster_id=" + std::string(mock_cluster_id)) != std::string::npos;
    }
    EXPECT_TRUE(rpc_logs_cluster);
    EXPECT_TRUE(cluster_update_logged);
}

TEST(MetaServiceHttpTest, AkSkNotLogged) {
    ScopedLegacyInstanceRpc legacy_instance_rpc;
    HttpContext ctx(true);
    auto* ms = ctx.meta_service_.get();
    const std::string ak = "AK_ID_VALUE_1234567";
    const std::string sk = "SK_SECRET_VALUE_42";
    ServerLogSink sink;

    // Rejected requests are logged, but their status messages only describe the error.
    AlterObjStoreInfoRequest alter_obj_req;
    alter_obj_req.set_cloud_unique_id("test_cloud_unique_id");
    alter_obj_req.set_op(AlterObjStoreInfoRequest::UNKNOWN);
    alter_obj_req.mutable_obj()->set_ak(ak);
    alter_obj_req.mutable_obj()->set_sk(sk);
    {
        brpc::Controller cntl;
        AlterObjStoreInfoResponse res;
        ms->alter_obj_store_info(&cntl, &alter_obj_req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
        EXPECT_EQ(res.status().msg(), "unknown alter operation");
    }
    {
        brpc::Controller cntl;
        AlterObjStoreInfoResponse res;
        ms->alter_storage_vault(&cntl, &alter_obj_req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
        EXPECT_EQ(res.status().msg(), "unknown alter operation");
    }
    {
        AlterRamUserRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_ram_user()->set_ak(ak);
        req.mutable_ram_user()->set_sk(sk);
        brpc::Controller cntl;
        AlterRamUserResponse res;
        ms->alter_ram_user(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
        EXPECT_EQ(res.status().msg(), "ram_user fields must not be empty: user_id");
    }
    {
        InstanceInfoPB instance;
        instance.set_instance_id(mock_instance);
        std::string key;
        instance_key({mock_instance}, &key);
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(ms->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
        txn->put(key, instance.SerializeAsString());
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

        UpdateAkSkRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_ram_user()->set_ak(ak);
        req.mutable_ram_user()->set_sk(sk);
        brpc::Controller cntl;
        UpdateAkSkResponse res;
        ms->update_ak_sk(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
        EXPECT_EQ(res.status().msg(), "ram_user fields must not be empty: user_id");
    }

    {
        AlterRamUserRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_ram_user()->set_user_id("ram_user");
        brpc::Controller cntl;
        AlterRamUserResponse res;
        ms->alter_ram_user(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
        EXPECT_EQ(res.status().msg(), "ram_user fields must not be empty: ak, sk");
    }
    {
        UpdateAkSkRequest req;
        req.set_instance_id(mock_instance);
        auto* user = req.add_internal_bucket_user();
        user->set_user_id("bucket_user");
        user->set_ak(ak);
        brpc::Controller cntl;
        UpdateAkSkResponse res;
        ms->update_ak_sk(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
        EXPECT_EQ(res.status().msg(), "internal_bucket_user[0] is missing: sk");
    }

    for (const auto& message : sink.messages()) {
        EXPECT_EQ(message.find(sk), std::string::npos) << message;
        EXPECT_EQ(message.find(ak), std::string::npos) << message;
    }
}

TEST(MetaServiceHttpTest, CredentialUpdateLogs) {
    HttpContext ctx(true);
    const std::string old_ak = "old-access-key-marker";
    const std::string old_sk = "old-stored-secret-marker";
    const std::string update_ak = "update-access-key-marker";
    const std::string update_sk = "update-secret-marker";
    const std::string alter_ak = "alter-access-key-marker";
    const std::string alter_sk = "alter-secret-marker";

    InstanceInfoPB instance;
    instance.set_instance_id(mock_instance);
    auto* ram_user = instance.mutable_ram_user();
    ram_user->set_user_id("ram_user");
    ram_user->set_ak(old_ak);
    ram_user->set_sk(old_sk);
    std::string key;
    instance_key({mock_instance}, &key);
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(ctx.meta_service_->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(key, instance.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    ServerLogSink sink;
    UpdateAkSkRequest update;
    update.set_instance_id(mock_instance);
    update.mutable_ram_user()->set_user_id("ram_user");
    update.mutable_ram_user()->set_ak(update_ak);
    update.mutable_ram_user()->set_sk(update_sk);
    auto [update_http_code, update_status] =
            ctx.forward<MetaServiceResponseStatus>("update_ak_sk", update);
    ASSERT_EQ(update_http_code, 200);
    ASSERT_EQ(update_status.code(), MetaServiceCode::OK);
    const auto updated_instance = ctx.get_instance_info(mock_instance);
    ASSERT_EQ(updated_instance.ram_user().ak(), update_ak);
    ASSERT_FALSE(updated_instance.ram_user().sk().empty());

    AlterRamUserRequest alter;
    alter.set_instance_id(mock_instance);
    alter.mutable_ram_user()->set_user_id("ram_user");
    alter.mutable_ram_user()->set_ak(alter_ak);
    alter.mutable_ram_user()->set_sk(alter_sk);
    auto [alter_http_code, alter_status] =
            ctx.forward<MetaServiceResponseStatus>("alter_ram_user", alter);
    ASSERT_EQ(alter_http_code, 200);
    ASSERT_EQ(alter_status.code(), MetaServiceCode::OK);
    const auto altered_instance = ctx.get_instance_info(mock_instance);
    ASSERT_EQ(altered_instance.ram_user().ak(), alter_ak);
    ASSERT_FALSE(altered_instance.ram_user().sk().empty());

    const auto messages = sink.messages();
    for (auto rpc : {"update_ak_sk", "alter_ram_user"}) {
        EXPECT_NE(std::ranges::find(messages,
                                    fmt::format("begin {} instance_id={}", rpc, mock_instance)),
                  messages.end());
    }
    const std::string_view credentials[] = {old_ak,
                                            old_sk,
                                            update_ak,
                                            update_sk,
                                            alter_ak,
                                            alter_sk,
                                            updated_instance.ram_user().sk(),
                                            altered_instance.ram_user().sk()};
    for (const auto& message : messages) {
        for (std::string_view credential : credentials) {
            EXPECT_EQ(message.find(credential), std::string::npos) << message;
        }
    }
}

TEST(MetaServiceHttpTest, TxnLazyCommit) {
    HttpContext ctx;
    {
        auto [status_code, content] =
                ctx.query<std::string>("txn_lazy_commit", "instance_id=test_instance", "");
        std::string msg = "instance_id or txn_id is empty";
        ASSERT_TRUE(content.find(msg) != std::string::npos);
        ASSERT_EQ(status_code, 400);
    }

    {
        auto [status_code, content] = ctx.query<std::string>("txn_lazy_commit", "txn_id=1000", "");
        std::string msg = "instance_id or txn_id is empty";
        ASSERT_TRUE(content.find(msg) != std::string::npos);
        ASSERT_EQ(status_code, 400);
    }

    {
        auto [status_code, content] = ctx.query<std::string>(
                "txn_lazy_commit", "instance_id=test_instance&txn_id=1000", "");

        std::string msg = "failed to get db id, txn_id=1000 err=KeyNotFound";
        ASSERT_TRUE(content.find(msg) != std::string::npos)
                << "msg: " << msg << ", content: " << content << ", status_code: " << status_code;
    }

    {
        auto [status_code, content] = ctx.query<std::string>(
                "txn_lazy_commit", "instance_id=test_instance&txn_id=abc", "");

        std::string msg = "txn_id abc must be a number";
        ASSERT_TRUE(content.find(msg) != std::string::npos);
    }
}

TEST(MetaServiceHttpTest, get_stage_response_sk) {
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        sp->disable_processing();
    };

    GetStageResponse res;
    auto* stage = res.add_stage();
    stage->mutable_obj_info()->set_ak("stage-ak");
    stage->mutable_obj_info()->set_sk("stage-sk");
    auto foo = [res](auto args) { (*(try_any_cast<GetStageResponse**>(args[0])))->CopyFrom(res); };
    sp->set_call_back("stage_sk_response", foo);
    sp->set_call_back("stage_sk_response_return",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });

    auto rate_limiter = std::make_shared<cloud::RateLimiter>();

    auto ms = std::make_unique<cloud::MetaServiceImpl>(nullptr, nullptr, rate_limiter, nullptr);

    auto bar = [](auto args) {
        std::cout << *try_any_cast<std::string*>(args[0]);

        EXPECT_TRUE((*try_any_cast<std::string*>(args[0])).find("stage-sk") == std::string::npos);
        EXPECT_TRUE((*try_any_cast<std::string*>(args[0]))
                            .find("md5: f497d053066fa4b7d3b1f6564597d233") != std::string::npos);
    };
    sp->set_call_back("sk_finish_rpc", bar);

    GetStageResponse res1;
    GetStageRequest req1;
    brpc::Controller cntl;
    ms->get_stage(&cntl, &req1, &res1, nullptr);
}

TEST(MetaServiceHttpTest, get_obj_store_info_response_sk) {
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        sp->disable_processing();
    };

    GetObjStoreInfoResponse res;
    auto* obj_info = res.add_obj_info();
    obj_info->set_ak("obj-store-info-ak1");
    obj_info->set_sk("obj-store-info-sk1");
    obj_info = res.add_storage_vault()->mutable_obj_info();
    obj_info->set_ak("obj-store-info-ak2");
    obj_info->set_sk("obj-store-info-sk2");
    auto foo = [res](auto args) {
        (*(try_any_cast<GetObjStoreInfoResponse**>(args[0])))->CopyFrom(res);
    };
    sp->set_call_back("obj-store-info_sk_response", foo);
    sp->set_call_back("obj-store-info_sk_response_return",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });

    auto rate_limiter = std::make_shared<cloud::RateLimiter>();

    auto ms = std::make_unique<cloud::MetaServiceImpl>(nullptr, nullptr, rate_limiter, nullptr);

    auto bar = [](auto args) {
        std::cout << *try_any_cast<std::string*>(args[0]);

        EXPECT_TRUE((*try_any_cast<std::string*>(args[0])).find("obj-store-info-sk1") ==
                    std::string::npos);
        EXPECT_TRUE((*try_any_cast<std::string*>(args[0]))
                            .find("md5: 35d5a637fd9d45a28207a888b751efc4") != std::string::npos);

        EXPECT_TRUE((*try_any_cast<std::string*>(args[0])).find("obj-store-info-sk2") ==
                    std::string::npos);
        EXPECT_TRUE((*try_any_cast<std::string*>(args[0]))
                            .find("md5: 01d7473ae201a2ecdf1f7c064eb81a95") != std::string::npos);
    };
    sp->set_call_back("sk_finish_rpc", bar);

    GetObjStoreInfoResponse res1;
    GetObjStoreInfoRequest req1;
    brpc::Controller cntl;
    ms->get_obj_store_info(&cntl, &req1, &res1, nullptr);
}

TEST(MetaServiceHttpTest, get_instance_response_sk) {
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        sp->disable_processing();
    };

    GetInstanceResponse res;
    auto* obj_info = res.mutable_instance()->add_obj_info();
    obj_info->set_ak("instance-ak");
    obj_info->set_sk("instance-sk");
    auto foo = [res](auto args) {
        (*(try_any_cast<GetInstanceResponse**>(args[0])))->CopyFrom(res);
    };
    sp->set_call_back("get_instance_sk_response", foo);
    sp->set_call_back("get_instance_sk_response_return",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });

    auto rate_limiter = std::make_shared<cloud::RateLimiter>();

    auto ms = std::make_unique<cloud::MetaServiceImpl>(nullptr, nullptr, rate_limiter, nullptr);

    auto bar = [](auto args) {
        std::cout << *try_any_cast<std::string*>(args[0]);

        EXPECT_TRUE((*try_any_cast<std::string*>(args[0])).find("instance-sk") ==
                    std::string::npos);
        EXPECT_TRUE((*try_any_cast<std::string*>(args[0]))
                            .find("md5: 79d1924d669b7412019edc42db31bd92") != std::string::npos);
    };
    sp->set_call_back("sk_finish_rpc", bar);

    GetInstanceResponse res1;
    GetInstanceRequest req1;
    brpc::Controller cntl;
    ms->get_instance(&cntl, &req1, &res1, nullptr);
}

TEST(MetaServiceHttpTest, create_instance_request_sk) {
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        sp->disable_processing();
    };

    CreateInstanceRequest req;
    req.set_instance_id("get_value_instance_id");
    req.set_user_id("test_user");
    req.set_name("test_name");
    ObjectStoreInfoPB obj;
    obj.set_ak("instance-ak");
    obj.set_sk("instance-sk");
    req.mutable_obj_info()->CopyFrom(obj);

    auto foo = [req](auto args) {
        (*(try_any_cast<CreateInstanceRequest**>(args[0])))->CopyFrom(req);
    };
    sp->set_call_back("create_instance_sk_request", foo);
    sp->set_call_back("create_instance_sk_request_return",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });

    auto rate_limiter = std::make_shared<cloud::RateLimiter>();

    auto ms = std::make_unique<cloud::MetaServiceImpl>(nullptr, nullptr, rate_limiter, nullptr);

    auto bar = [](auto args) {
        std::cout << *try_any_cast<std::string*>(args[0]) << '\n';

        EXPECT_TRUE((*try_any_cast<std::string*>(args[0])).find("instance-sk") ==
                    std::string::npos);
        EXPECT_TRUE((*try_any_cast<std::string*>(args[0]))
                            .find("md5: 79d1924d669b7412019edc42db31bd92") != std::string::npos);
    };
    sp->set_call_back("sk_begin_rpc", bar);

    CreateInstanceResponse res1;
    CreateInstanceRequest req1;
    brpc::Controller cntl;
    ms->create_instance(&cntl, &req1, &res1, nullptr);
}

TEST(MetaServiceHttpTest, create_stage_request_sk) {
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        sp->disable_processing();
    };

    CreateStageRequest req;
    req.mutable_stage()->mutable_obj_info()->set_ak("stage-ak");
    req.mutable_stage()->mutable_obj_info()->set_sk("stage-sk");

    auto foo = [req](auto args) {
        (*(try_any_cast<CreateStageRequest**>(args[0])))->CopyFrom(req);
    };
    sp->set_call_back("create_stage_sk_request", foo);
    sp->set_call_back("create_stage_sk_request_return",
                      [](auto&& args) { *try_any_cast<bool*>(args.back()) = true; });

    auto rate_limiter = std::make_shared<cloud::RateLimiter>();

    auto ms = std::make_unique<cloud::MetaServiceImpl>(nullptr, nullptr, rate_limiter, nullptr);

    auto bar = [](auto args) {
        std::cout << *try_any_cast<std::string*>(args[0]) << '\n';

        EXPECT_TRUE((*try_any_cast<std::string*>(args[0])).find("stage-sk") == std::string::npos);
        EXPECT_TRUE((*try_any_cast<std::string*>(args[0]))
                            .find("md5: f497d053066fa4b7d3b1f6564597d233") != std::string::npos);
    };
    sp->set_call_back("sk_begin_rpc", bar);

    CreateStageResponse res1;
    CreateStageRequest req1;
    brpc::Controller cntl;
    ms->create_stage(&cntl, &req1, &res1, nullptr);
}

TEST(MetaServiceHttpTest, AdjustRateLimit) {
    HttpContext ctx;
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "qps_limit=10000");
        ASSERT_EQ(status_code, 200);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "qps_limit=10000&rpc_name=get_cluster");
        ASSERT_EQ(status_code, 200);
    }
    {
        auto [status_code, content] = ctx.query<std::string>(
                "adjust_rate_limit",
                "qps_limit=10000&rpc_name=get_cluster&instance_id=test_instance");
        ASSERT_EQ(status_code, 200);
    }
    {
        auto [status_code, content] = ctx.query<std::string>(
                "adjust_rate_limit", "qps_limit=10000&instance_id=test_instance");
        ASSERT_EQ(status_code, 200);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "qps_limit=invalid");
        ASSERT_EQ(status_code, 400);
        std::string msg = "param `qps_limit` is not a legal int64 type:";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] = ctx.query<std::string>("adjust_rate_limit", "qps_limit=-1");
        ASSERT_EQ(status_code, 400);
        std::string msg = "qps_limit` should not be less than 0";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "rpc_name=get_cluster");
        ASSERT_EQ(status_code, 400);
        std::string msg = "invalid argument:";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "instance_id=test_instance");
        ASSERT_EQ(status_code, 400);
        std::string msg = "invalid argument:";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] = ctx.query<std::string>(
                "adjust_rate_limit", "rpc_name=get_cluster&instance_id=test_instance");
        ASSERT_EQ(status_code, 400);
        std::string msg = "invalid argument:";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] = ctx.query<std::string>("adjust_rate_limit", "");
        ASSERT_EQ(status_code, 400);
        std::string msg = "invalid argument:";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "qps_limit=1000&rpc_name=invalid");
        ASSERT_EQ(status_code, 400);
        std::string msg = "failed to adjust rate limit for qps_limit";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("adjust_rate_limit", "qps_limit=1000&instance_id=invalid");
        ASSERT_EQ(status_code, 200);
    }
    {
        auto [status_code, content] = ctx.query<std::string>(
                "adjust_rate_limit", "qps_limit=1000&rpc_name=get_cluster&instance_id=invalid");
        ASSERT_EQ(status_code, 200);
    }
}

TEST(MetaServiceHttpTest, QueryRateLimit) {
    HttpContext ctx;
    {
        auto [status_code, content] = ctx.query<std::string>("list_rate_limit", "");
        ASSERT_EQ(status_code, 200);
    }
}

TEST(MetaServiceHttpTest, UpdateConfig) {
    HttpContext ctx;
    {
        auto [status_code, content] = ctx.query<std::string>("update_config", "");
        ASSERT_EQ(status_code, 400);
        std::string msg = "query param `configs` should not be empty";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] = ctx.query<std::string>("update_config", "configs=aaa");
        ASSERT_EQ(status_code, 400);
        std::string msg = "config aaa is invalid";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] = ctx.query<std::string>("update_config", "configs=aaa=bbb");
        ASSERT_EQ(status_code, 400);
        std::string msg = "config field=aaa not exists";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("update_config", "configs=custom_conf_path=./doris_conf");
        ASSERT_EQ(status_code, 400);
        std::string msg = "config field=custom_conf_path is immutable";
        ASSERT_NE(content.find(msg), std::string::npos);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("update_config", "configs=recycle_interval_seconds=3599");
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(config::recycle_interval_seconds, 3599);
    }
    {
        auto [status_code, content] = ctx.query<std::string>(
                "update_config", "configs=recycle_interval_seconds=3601,retention_seconds=259201");
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(config::retention_seconds, 259201);
        ASSERT_EQ(config::recycle_interval_seconds, 3601);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("update_config", "configs=enable_s3_rate_limiter=true");
        ASSERT_EQ(status_code, 200);
        ASSERT_TRUE(config::enable_s3_rate_limiter);
    }
    {
        auto [status_code, content] =
                ctx.query<std::string>("update_config", "enable_s3_rate_limiter=invalid");
        ASSERT_EQ(status_code, 400);
    }
    {
        auto original_conf_path = config::custom_conf_path;
        config::custom_conf_path = "./doris_cloud_custom.conf";
        {
            auto [status_code, content] = ctx.query<std::string>(
                    "update_config",
                    "configs=recycle_interval_seconds=3659,retention_seconds=259219&persist=true");
            ASSERT_EQ(status_code, 200);
            ASSERT_EQ(config::recycle_interval_seconds, 3659);
            ASSERT_EQ(config::retention_seconds, 259219);
            config::Properties props;
            ASSERT_TRUE(props.load(config::custom_conf_path.c_str(), true));
            {
                bool new_val_set = false;
                int64_t recycle_interval_s = 0;
                ASSERT_TRUE(props.get_or_default("recycle_interval_seconds", nullptr,
                                                 recycle_interval_s, &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(recycle_interval_s, 3659);
            }
            {
                bool new_val_set = false;
                int64_t retention_s = 0;
                ASSERT_TRUE(props.get_or_default("retention_seconds", nullptr, retention_s,
                                                 &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(retention_s, 259219);
            }
        }
        {
            auto [status_code, content] =
                    ctx.query<std::string>("update_config",
                                           "configs=delete_bitmap_lock_v2_white_list="
                                           "warehouse2;warehouse3&persist=true");

            ASSERT_EQ(status_code, 200);
            ASSERT_EQ(config::delete_bitmap_lock_v2_white_list, "warehouse2;warehouse3");
            auto& meta_service = ctx.meta_service_;
            std::string use_version = "";
            std::string instance_id = "warehouse1";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v1");
            instance_id = "warehouse2";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v2");
            instance_id = "warehouse3";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v2");
            config::Properties props;
            ASSERT_TRUE(props.load(config::custom_conf_path.c_str(), true));
            {
                bool new_val_set = false;
                std::string white_list = "";
                ASSERT_TRUE(props.get_or_default("delete_bitmap_lock_v2_white_list", nullptr,
                                                 white_list, &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(white_list, "warehouse2;warehouse3");
                instance_id = "warehouse1";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v1");
                instance_id = "warehouse2";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v2");
                instance_id = "warehouse3";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v2");
            }
        }
        //resend config will rewrite it
        {
            auto [status_code, content] = ctx.query<std::string>(
                    "update_config", "configs=delete_bitmap_lock_v2_white_list=''&persist=true");
            ASSERT_EQ(status_code, 200);
            ASSERT_EQ(config::delete_bitmap_lock_v2_white_list, "''");
            auto& meta_service = ctx.meta_service_;
            std::string use_version = "";
            std::string instance_id = "warehouse1";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v1");
            instance_id = "warehouse2";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v1");
            instance_id = "warehouse3";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v1");
        }
        {
            auto [status_code, content] =
                    ctx.query<std::string>("update_config",
                                           "configs=delete_bitmap_lock_v2_white_list="
                                           "warehouse4;warehouse5&persist=true");
            ASSERT_EQ(status_code, 200);
            ASSERT_EQ(config::delete_bitmap_lock_v2_white_list, "warehouse4;warehouse5");
            auto& meta_service = ctx.meta_service_;
            std::string use_version = "";
            std::string instance_id = "warehouse3";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v1");
            instance_id = "warehouse4";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v2");
            instance_id = "warehouse5";
            meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
            ASSERT_EQ(use_version, "v2");
            config::Properties props;
            ASSERT_TRUE(props.load(config::custom_conf_path.c_str(), true));
            {
                bool new_val_set = false;
                std::string white_list = "";
                ASSERT_TRUE(props.get_or_default("delete_bitmap_lock_v2_white_list", nullptr,
                                                 white_list, &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(white_list, "warehouse4;warehouse5");
                instance_id = "warehouse3";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v1");
                instance_id = "warehouse4";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v2");
                instance_id = "warehouse5";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v2");
            }
        }
        {
            auto [status_code, content] = ctx.query<std::string>(
                    "update_config", "configs=enable_s3_rate_limiter=false&persist=true");
            ASSERT_EQ(status_code, 200);
            ASSERT_EQ(config::recycle_interval_seconds, 3659);
            ASSERT_EQ(config::retention_seconds, 259219);
            config::Properties props;
            ASSERT_TRUE(props.load(config::custom_conf_path.c_str(), true));
            {
                bool new_val_set = false;
                int64_t recycle_interval_s = 0;
                ASSERT_TRUE(props.get_or_default("recycle_interval_seconds", nullptr,
                                                 recycle_interval_s, &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(recycle_interval_s, 3659);
            }
            {
                bool new_val_set = false;
                int64_t retention_s = 0;
                ASSERT_TRUE(props.get_or_default("retention_seconds", nullptr, retention_s,
                                                 &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(retention_s, 259219);
            }
            {
                bool new_val_set = false;
                bool enable_s3_rate_limiter = true;
                ASSERT_TRUE(props.get_or_default("enable_s3_rate_limiter", nullptr,
                                                 enable_s3_rate_limiter, &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_FALSE(enable_s3_rate_limiter);
            }
            {
                bool new_val_set = false;
                std::string white_list = "";
                ASSERT_TRUE(props.get_or_default("delete_bitmap_lock_v2_white_list", nullptr,
                                                 white_list, &new_val_set));
                ASSERT_TRUE(new_val_set);
                ASSERT_EQ(white_list, "warehouse4;warehouse5");
                auto& meta_service = ctx.meta_service_;
                std::string use_version = "";
                std::string instance_id = "warehouse3";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v1");
                instance_id = "warehouse4";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v2");
                instance_id = "warehouse5";
                meta_service->get_delete_bitmap_lock_version(use_version, instance_id);
                ASSERT_EQ(use_version, "v2");
            }
        }
        std::filesystem::remove(config::custom_conf_path);
        config::custom_conf_path = original_conf_path;
    }
}

TEST(MetaServiceHttpTest, ShowConfigEscapesJsonSpecialCharacters) {
    HttpContext ctx;

    const std::string config_key = "idempotent_request_replay_exclusion";
    const std::string old_value = config::idempotent_request_replay_exclusion;
    const std::string new_value = R"(Get"Tablet\StatsRequest)";
    DORIS_CLOUD_DEFER_COPY(config_key, old_value) {
        auto [succ, cause] = config::set_config({{config_key, old_value}}, false, "");
        ASSERT_TRUE(succ) << cause;
    };

    {
        auto [succ, cause] = config::set_config({{config_key, new_value}}, false, "");
        ASSERT_TRUE(succ) << cause;
    }

    {
        rapidjson::Document d;
        rapidjson::ParseResult ps = d.Parse(config::show_config(config_key).c_str());
        ASSERT_TRUE(ps) << rapidjson::GetParseError_En(ps.Code());
        ASSERT_TRUE(d.IsArray());
        ASSERT_EQ(d.Size(), 1);
        ASSERT_TRUE(d[0].IsArray());
        ASSERT_EQ(d[0].Size(), 4);
        ASSERT_TRUE(d[0][2].IsString());
        ASSERT_EQ(d[0][2].GetString(), new_value);
    }

    {
        auto [status_code, body] = ctx.query<std::string>("show_config", "conf_key=" + config_key);
        ASSERT_EQ(status_code, 200);

        rapidjson::Document d;
        rapidjson::ParseResult ps = d.Parse(body.c_str());
        ASSERT_TRUE(ps) << rapidjson::GetParseError_En(ps.Code()) << ", body: " << body;
        ASSERT_TRUE(d.HasMember("code"));
        ASSERT_STREQ(d["code"].GetString(), "OK");
        ASSERT_TRUE(d.HasMember("result"));
        ASSERT_TRUE(d["result"].IsArray());
        ASSERT_EQ(d["result"].Size(), 1);
        ASSERT_TRUE(d["result"][0].IsArray());
        ASSERT_EQ(d["result"][0].Size(), 4);
        ASSERT_TRUE(d["result"][0][2].IsString());
        ASSERT_EQ(d["result"][0][2].GetString(), new_value);
    }
}

TEST(HttpEncodeKeyTest, ProcessHttpSetValue) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);

    // Create and serialize initial RowsetMeta
    RowsetMetaCloudPB initial_rowset_meta;
    initial_rowset_meta.set_rowset_id_v2("12345");
    initial_rowset_meta.set_rowset_id(0);
    initial_rowset_meta.set_tablet_id(67890);
    initial_rowset_meta.set_num_rows(100);
    initial_rowset_meta.set_data_disk_size(1024);
    std::string serialized_initial = initial_rowset_meta.SerializeAsString();

    // Generate proper rowset meta key
    std::string instance_id = "test_instance";
    int64_t tablet_id = 67890;
    int64_t version = 10086;

    // Generate proper rowset meta key
    MetaRowsetKeyInfo key_info {instance_id, tablet_id, version};
    std::string initial_key = meta_rowset_key(key_info);

    // Store initial RowsetMeta in TxnKv
    txn->put(initial_key, serialized_initial);
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);

    // Create new RowsetMeta to update
    RowsetMetaCloudPB new_rowset_meta;
    new_rowset_meta.set_rowset_id_v2("12345");
    new_rowset_meta.set_rowset_id(0);
    new_rowset_meta.set_tablet_id(67890);
    new_rowset_meta.set_num_rows(200);        // Updated row count
    new_rowset_meta.set_data_disk_size(2048); // Updated size
    std::string json_value = proto_to_json(new_rowset_meta);

    // Initialize cntl URI with required parameters
    brpc::URI cntl_uri;
    cntl_uri._path = "/meta-service/http/set_value";
    cntl_uri.SetQuery("key_type", "MetaRowsetKey");
    cntl_uri.SetQuery("instance_id", instance_id);
    cntl_uri.SetQuery("tablet_id", std::to_string(tablet_id));
    cntl_uri.SetQuery("version", std::to_string(version));

    brpc::Controller cntl;
    cntl.request_attachment().append(json_value);
    cntl.http_request().uri() = cntl_uri;

    // Test update
    auto response = process_http_set_value(txn_kv.get(), &cntl);
    EXPECT_EQ(response.status_code, 200) << response.msg;
    std::stringstream final_json;
    final_json << "key_hex=" << hex(initial_key) << "\n"
               << "original_value_json=" << proto_to_json(initial_rowset_meta) << "\n"
               << "new_value_json=" << proto_to_json(new_rowset_meta) << "\n"
               << "original_value_hex=" << hex(initial_rowset_meta.SerializeAsString()) << "\n"
               << "new_value_hex=" << hex(new_rowset_meta.SerializeAsString()) << "\n";
    // std::cout << "xxx " << final_json.str() << std::endl;
    EXPECT_EQ(response.body, final_json.str());

    // Verify update
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string updated_value;
    ASSERT_EQ(txn->get(initial_key, &updated_value), TxnErrorCode::TXN_OK);

    RowsetMetaCloudPB updated_rowset_meta;
    ASSERT_TRUE(updated_rowset_meta.ParseFromString(updated_value));
    EXPECT_EQ(updated_rowset_meta.rowset_id_v2(), "12345");
    EXPECT_EQ(updated_rowset_meta.tablet_id(), 67890);
    EXPECT_EQ(updated_rowset_meta.num_rows(), 200);
    EXPECT_EQ(updated_rowset_meta.data_disk_size(), 2048);
}

TEST(MetaServiceHttpTest, CreateInstanceWithIamRoleTest) {
    ScopedLegacyInstanceRpc legacy_instance_rpc;
    HttpContext ctx;

    brpc::Controller cntl;
    std::string instance_id = "iam_role_test_instance_id";

    {
        ObjectStoreInfoPB obj;
        obj.set_endpoint("s3.us-east-1.amazonaws.com");
        obj.set_region("us-east-1");
        obj.set_prefix("/test-prefix");
        obj.set_provider(ObjectStoreInfoPB::S3);

        // create instance without ram user
        CreateInstanceRequest create_instance_req;
        create_instance_req.set_instance_id(instance_id);
        create_instance_req.set_user_id("test_user");
        create_instance_req.set_name("test_name");
        create_instance_req.mutable_obj_info()->CopyFrom(obj);
        CreateInstanceResponse create_instance_res;
        ctx.meta_service_->create_instance(
                reinterpret_cast<::google::protobuf::RpcController*>(&cntl), &create_instance_req,
                &create_instance_res, nullptr);
        LOG(INFO) << create_instance_res.DebugString();
        ASSERT_EQ(create_instance_res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    {
        ObjectStoreInfoPB obj;
        obj.set_endpoint("s3.us-east-1.amazonaws.com");
        obj.set_region("us-east-1");
        obj.set_prefix("/test-prefix");
        obj.set_provider(ObjectStoreInfoPB::S3);

        // create instance without ram user
        CreateInstanceRequest create_instance_req;
        create_instance_req.set_instance_id(instance_id);
        create_instance_req.set_user_id("test_user");
        create_instance_req.set_name("test_name");
        create_instance_req.mutable_obj_info()->CopyFrom(obj);
        CreateInstanceResponse create_instance_res;
        ctx.meta_service_->create_instance(
                reinterpret_cast<::google::protobuf::RpcController*>(&cntl), &create_instance_req,
                &create_instance_res, nullptr);
        LOG(INFO) << create_instance_res.DebugString();
        ASSERT_EQ(create_instance_res.status().code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    {
        ObjectStoreInfoPB obj;
        obj.set_endpoint("s3.us-east-1.amazonaws.com");
        obj.set_region("us-east-1");
        obj.set_bucket("test-bucket");
        obj.set_prefix("test-prefix");
        obj.set_provider(ObjectStoreInfoPB::S3);
        obj.set_role_arn("arn:aws:iam::123456789012:role/test-role");
        obj.set_external_id("test-external-id");
        obj.set_cred_provider_type(CredProviderTypePB::INSTANCE_PROFILE);

        CreateInstanceRequest create_instance_req;
        create_instance_req.set_instance_id(instance_id);
        create_instance_req.set_user_id("test_user");
        create_instance_req.set_name("test_name");
        create_instance_req.mutable_obj_info()->CopyFrom(obj);
        CreateInstanceResponse create_instance_res;
        ctx.meta_service_->create_instance(
                reinterpret_cast<::google::protobuf::RpcController*>(&cntl), &create_instance_req,
                &create_instance_res, nullptr);
        LOG(INFO) << create_instance_res.DebugString();
        ASSERT_EQ(create_instance_res.status().code(), MetaServiceCode::OK);

        InstanceInfoPB instance = ctx.get_instance_info(instance_id);
        LOG(INFO) << instance.DebugString();

        ASSERT_EQ(instance.obj_info().Get(0).endpoint(), "s3.us-east-1.amazonaws.com");
        ASSERT_EQ(instance.obj_info().Get(0).region(), "us-east-1");
        ASSERT_EQ(instance.obj_info().Get(0).bucket(), "test-bucket");
        ASSERT_EQ(instance.obj_info().Get(0).prefix(), "test-prefix");
        ASSERT_EQ(instance.obj_info().Get(0).provider(), ObjectStoreInfoPB::S3);
        ASSERT_EQ(instance.obj_info().Get(0).role_arn(),
                  "arn:aws:iam::123456789012:role/test-role");
        ASSERT_EQ(instance.obj_info().Get(0).external_id(), "test-external-id");
        ASSERT_EQ(instance.obj_info().Get(0).cred_provider_type(),
                  CredProviderTypePB::INSTANCE_PROFILE);
        ASSERT_EQ(instance.obj_info().Get(0).has_ak(), false);
        ASSERT_EQ(instance.obj_info().Get(0).has_sk(), false);
    }
}

static std::tuple<int, MetaServiceResponseStatus> add_cluster(
        HttpContext& ctx, std::string cluster_name, std::string cluster_id,
        const ClusterPB::Type type, const std::vector<std::string>& cluster_names,
        const ClusterPolicy* policy) {
    AlterClusterRequest req;
    req.set_instance_id(mock_instance);
    req.mutable_cluster()->set_type(type);
    req.mutable_cluster()->set_cluster_id(cluster_id);
    req.mutable_cluster()->set_cluster_name(cluster_name);
    if (type == ClusterPB::VIRTUAL) {
        for (auto cg_name : cluster_names) {
            req.mutable_cluster()->add_cluster_names(cg_name);
        }
        if (policy != nullptr) {
            req.mutable_cluster()->mutable_cluster_policy()->CopyFrom(*policy);
        }
    }
    return ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
}

static std::tuple<int, MetaServiceResponseStatus> alter_virtual_cluster(
        HttpContext& ctx, std::string instance_id, std::string cluster_name, std::string cluster_id,
        const std::vector<std::string>& cluster_names, const ClusterPolicy* policy) {
    AlterClusterRequest alter_req;
    alter_req.set_instance_id(instance_id);
    alter_req.mutable_cluster()->set_cluster_id(cluster_id);
    alter_req.mutable_cluster()->set_cluster_name(cluster_name);
    alter_req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
    for (auto subcg_name : cluster_names) {
        alter_req.mutable_cluster()->add_cluster_names(subcg_name);
    }
    if (policy != nullptr) {
        alter_req.mutable_cluster()->mutable_cluster_policy()->CopyFrom(*policy);
    }
    return ctx.forward<MetaServiceResponseStatus>("alter_vcluster_info", alter_req);
}

static std::tuple<int, JsonTemplate<ClusterPB>> get_cluster_info(HttpContext& ctx,
                                                                 std::string cluster_name,
                                                                 std::string cluster_id) {
    GetClusterRequest req;
    req.set_cloud_unique_id("1:" + mock_instance + ":xxxx");
    req.set_cluster_id(cluster_id);
    req.set_cluster_name(cluster_name);
    return ctx.forward_with_result<ClusterPB>("get_cluster", req);
}

static std::tuple<int, MetaServiceResponseStatus> drop_cluster(HttpContext& ctx,
                                                               std::string cluster_name,
                                                               std::string cluster_id) {
    AlterClusterRequest req_drop;
    req_drop.set_instance_id(mock_instance);
    if ("" != cluster_id) {
        req_drop.mutable_cluster()->set_cluster_id(cluster_id);
    }
    if ("" != cluster_name) {
        req_drop.mutable_cluster()->set_cluster_name(cluster_name);
    }
    return ctx.forward<MetaServiceResponseStatus>("drop_cluster", req_drop);
}

TEST(MetaServiceHttpTest, VirtualClusterTest) {
    config::enable_cluster_name_check = true;

    HttpContext ctx;
    {
        CreateInstanceRequest req;
        req.set_instance_id(mock_instance);
        req.set_user_id("test_user_virtual");
        req.set_name("test_name_virtual");
        ObjectStoreInfoPB obj;
        obj.set_ak("123_virtual");
        obj.set_sk("321_virtual");
        obj.set_bucket("456_virtual");
        obj.set_prefix("654_virtual");
        obj.set_endpoint("789_virtual");
        obj.set_region("987_virtual");
        obj.set_external_endpoint("888_virtual");
        obj.set_provider(ObjectStoreInfoPB::BOS);
        req.mutable_obj_info()->CopyFrom(obj);

        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("create_instance", req);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);
    }

    //case: no type
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_vcg_name);
        req.mutable_cluster()->set_cluster_id(mock_vcg_id);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "cluster must have type arg");
    }

    //case: regex not ok
    {
        std::string mock_vcg_name = "*virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_vcg_name);
        req.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(),
                  "cluster name not regex with ^[a-zA-Z][a-zA-Z0-9_]*$, please check it");
    }

    //case: no instance
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.mutable_cluster()->set_cluster_name(mock_vcg_name);
        req.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "invalid request instance_id or cluster not given");
    }

    //case: no cluster name
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "invalid request instance_id or cluster not given");
    }

    //case: no cluster id
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.mutable_cluster()->set_cluster_name(mock_vcg_name);
        req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "invalid request instance_id or cluster not given");
    }

    //case: use ordinary cluster's args, public_endpoint, mysql_user_name, private_endpoint, cluster_status
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_vcg_name);
        req.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
        req.mutable_cluster()->set_public_endpoint("public_endpoint");
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "Inconsistent virtual cluster args");
    }

    //case: use ordinary cluster's args, nodes
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        AlterClusterRequest req;
        req.set_instance_id(mock_instance);
        req.mutable_cluster()->set_cluster_name(mock_vcg_name);
        req.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
        auto node = req.mutable_cluster()->add_nodes();
        node->set_ip("127.0.0.1");
        node->set_heartbeat_port(9999);
        auto [status_code, resp] = ctx.forward<MetaServiceResponseStatus>("add_cluster", req);
        std::cout << resp.DebugString() << std::endl;
        ASSERT_EQ(status_code, 400);
        ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp.msg(), "Inconsistent virtual cluster args");
    }

    // case: add a empty cluster
    {
        std::string mock_vcg_name = "virtual_cluster_name";
        std::string mock_vcg_id = "virtual_cluster_id";
        auto [status_code, resp] =
                add_cluster(ctx, mock_vcg_name, mock_vcg_id, ClusterPB::VIRTUAL, {}, nullptr);
        ASSERT_EQ(status_code, 200);
        ASSERT_EQ(resp.code(), MetaServiceCode::OK);

        // test alter, add two subcg to empty cluster
        {
            add_cluster(ctx, "subcg_name1", "subcg_id1", ClusterPB::COMPUTE, {}, nullptr);
            add_cluster(ctx, "subcg_name2", "subcg_id2", ClusterPB::COMPUTE, {}, nullptr);
            ClusterPolicy policy;
            policy.set_active_cluster_name("subcg_name2");
            policy.add_standby_cluster_names("subcg_name1");
            const std::vector<std::string> cluster_names = {"subcg_name2", "subcg_name1"};
            auto [status_code, resp] = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name,
                                                             mock_vcg_id, cluster_names, &policy);
            ASSERT_EQ(status_code, 400);
            ASSERT_EQ(resp.code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(resp.msg(), "plz set cluster policy type, use virtual cluster policy");

            // just has cluster_names
            auto [status_code2, resp2] = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name,
                                                               mock_vcg_id, cluster_names, nullptr);
            ASSERT_EQ(status_code2, 400);
            ASSERT_EQ(resp2.code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(resp2.msg(),
                      "subcgs and policy must be Incoming at the same time or do not transmit at "
                      "the same time");

            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("subcg_name2");
            policy.add_standby_cluster_names("subcg_name1");
            auto [status_code1, resp1] = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name,
                                                               mock_vcg_id, cluster_names, &policy);
            ASSERT_EQ(status_code1, 200);
            ASSERT_EQ(resp1.code(), MetaServiceCode::OK);
            auto ret = get_cluster_info(ctx, mock_vcg_name, mock_vcg_id);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).status.code(), MetaServiceCode::OK);
            ASSERT_TRUE(std::get<1>(ret).result.has_value());
            for (auto showrt : std::get<1>(ret).result->cluster_names()) {
                ASSERT_TRUE(std::find(cluster_names.begin(), cluster_names.end(), showrt) !=
                            cluster_names.end());
            }
            ASSERT_EQ("subcg_name2",
                      std::get<1>(ret).result->cluster_policy().active_cluster_name());
            ASSERT_EQ("subcg_name1",
                      std::get<1>(ret).result->cluster_policy().standby_cluster_names().at(0));
            // check default value
            ASSERT_EQ(3, std::get<1>(ret).result->cluster_policy().failover_failure_threshold());
            ASSERT_EQ(100,
                      std::get<1>(ret).result->cluster_policy().unhealthy_node_threshold_percent());
        }

        // case: disable alter vcluster status
        AlterClusterRequest req1;
        req1.set_instance_id(mock_instance);
        req1.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req1.mutable_cluster()->set_cluster_status(ClusterStatus::SUSPENDED);
        req1.set_op(AlterClusterRequest::SET_CLUSTER_STATUS);
        auto [status_code1, resp1] =
                ctx.forward<MetaServiceResponseStatus>("set_cluster_status", req1);
        ASSERT_EQ(status_code1, 400);
        ASSERT_EQ(resp1.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(resp1.msg(), "just support set COMPUTE cluster status");

        // rename vcluster
        AlterClusterRequest req2;
        req2.set_instance_id(mock_instance);
        req2.mutable_cluster()->set_cluster_id(mock_vcg_id);
        req2.mutable_cluster()->set_cluster_name("virtual_cluster_name");
        auto [status_code2, resp2] = ctx.forward<MetaServiceResponseStatus>("rename_cluster", req2);
        ASSERT_EQ(status_code2, 400);
        ASSERT_EQ(resp2.code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_TRUE(
                resp2.msg().starts_with("failed to rename cluster, a cluster with the same name "
                                        "already exists in this instance"));

        req2.mutable_cluster()->set_cluster_name("virtual_cluster_new_name");
        auto [status_code3, resp3] = ctx.forward<MetaServiceResponseStatus>("rename_cluster", req2);
        ASSERT_EQ(status_code3, 200);
        ASSERT_EQ(resp3.code(), MetaServiceCode::OK);
    }

    // case: add non-empty vcg failed
    {
        // has subcgs, not has policy
        std::string mock_vcg_name1 = "virtual_cluster_name_1";
        std::string mock_vcg_id1 = "virtual_cluster_id_1";
        auto ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                               {"not_exist_cluster_1"}, nullptr);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "subcgs and policy must be Incoming at the same time or do not transmit at the "
                  "same time");

        // 2 subcg, and not set active_cluster_name
        ClusterPolicy policy;
        policy.set_type(ClusterPolicy::ActiveStandby);
        policy.set_failover_failure_threshold(1);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "active_cluster_name must not be empty and must be in cluster_names");

        // 2 subcg, seted active_cluster_name but not set standby_cluster_names
        policy.set_active_cluster_name("not_exist_cluster_1");
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "Inconsistent cluster policy: active_cluster_name must be set if "
                  "standby_cluster_names are present, and vice versa.");

        // 2 subcg, seted active_cluster_name, one standby_cluster_names, active_cluster_name not create before
        policy.add_standby_cluster_names("not_exist_cluster_2");
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "sub cluster not_exist_cluster_1 not been added in instance, plz add it before "
                  "create virtual cluster");

        // 2 subcg, seted active_cluster_name, but not_exist_cluster_3 not in subcgs
        policy.set_active_cluster_name("not_exist_cluster_3");
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "active_cluster_name must not be empty and must be in cluster_names");

        // 2 subcg, seted active_cluster_name, two standby_cluster_names, but subcgs not have not_exist_cluster_3
        policy.set_active_cluster_name("not_exist_cluster_1");
        policy.add_standby_cluster_names("not_exist_cluster_3");
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "standby_cluster_name not_exist_cluster_3 must be in cluster_names");

        // just support 2 subcg
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2", "not_exist_cluster_3"},
                          &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(), "Currently, just support two sub clusters");

        // just support 2 subcg
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"only_one_cluster"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(), "Currently, just support two sub clusters");

        // subcg regex cluster name
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"*_regex_err_cluster", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "cluster name *_regex_err_cluster does not match regex ^[a-zA-Z][a-zA-Z0-9_]*$");

        // subcgs and policy must be Incoming at the same time or do not transmit at the same time
        policy.Clear();
        policy.set_type(ClusterPolicy::ActiveStandby);
        policy.add_standby_cluster_names("not_exist_cluster_2");
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL, {}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "subcgs and policy must be Incoming at the same time or do not transmit at the "
                  "same time");

        // policy has standy but not have active
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "Inconsistent cluster policy: active_cluster_name must be set if "
                  "standby_cluster_names are present, and vice versa.");

        policy.set_active_cluster_name("not_exist_cluster_2");
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(), "active_cluster_name is same of standby_cluster_name");

        policy.set_active_cluster_name("not_exist_cluster_1");
        // failover_failure_threshold 0, failed
        policy.set_failover_failure_threshold(0);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "failover_failure_threshold must be greater than 0 and less than max(int64)");

        // failover_failure_threshold -1, failed
        policy.set_failover_failure_threshold(-1);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "failover_failure_threshold must be greater than 0 and less than max(int64)");

        policy.set_failover_failure_threshold(88);
        policy.set_unhealthy_node_threshold_percent(-1);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "unhealthy_node_threshold_percent must be greater than 0 and less than or equal "
                  "to 100");

        policy.set_unhealthy_node_threshold_percent(0);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "unhealthy_node_threshold_percent must be greater than 0 and less than or equal "
                  "to 100");

        policy.set_failover_failure_threshold(1);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {"not_exist_cluster_1", "not_exist_cluster_2"}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "unhealthy_node_threshold_percent must be greater than 0 and less than or equal "
                  "to 100");
    }

    // case: add non-empty vcg succ
    {
        std::string mock_vcg_name1 = "virtual_cluster_name_1";
        std::string mock_vcg_id1 = "virtual_cluster_id_1";
        std::string mock_vcg_name2 = "virtual_cluster_name_2";
        std::string mock_vcg_id2 = "virtual_cluster_id_2";
        std::string mock_exist_cluster_name1 = "exist_cluster_name_1";
        std::string mock_exist_cluster_id1 = "exist_cluster_id_1";
        std::string mock_exist_cluster_name2 = "exist_cluster_name_2";
        std::string mock_exist_cluster_id2 = "exist_cluster_id_2";
        std::string mock_exist_cluster_name3 = "fe_exist_cluster_name_3";
        std::string mock_exist_cluster_id3 = "fe_exist_cluster_id_3";
        // add two exist cluster before
        auto ret = add_cluster(ctx, mock_exist_cluster_name1, mock_exist_cluster_id1,
                               ClusterPB::COMPUTE, {}, nullptr);
        ASSERT_EQ(std::get<0>(ret), 200);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

        ret = add_cluster(ctx, mock_exist_cluster_name2, mock_exist_cluster_id2, ClusterPB::COMPUTE,
                          {}, nullptr);
        ASSERT_EQ(std::get<0>(ret), 200);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

        AlterClusterRequest req_before_fe;
        req_before_fe.set_instance_id(mock_instance);
        req_before_fe.mutable_cluster()->set_type(ClusterPB::SQL);
        req_before_fe.mutable_cluster()->set_cluster_id(mock_exist_cluster_id3);
        req_before_fe.mutable_cluster()->set_cluster_name(mock_exist_cluster_name3);
        auto node = req_before_fe.mutable_cluster()->add_nodes();
        node->set_ip("127.0.0.1");
        node->set_edit_log_port(9990);
        node->set_node_type(NodeInfoPB::FE_MASTER);
        ret = ctx.forward<MetaServiceResponseStatus>("add_cluster", req_before_fe);
        ASSERT_EQ(std::get<1>(ret).msg(), "OK");
        ASSERT_EQ(std::get<0>(ret), 200);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

        // test normal succ
        ClusterPolicy policy;
        policy.set_type(ClusterPolicy::ActiveStandby);
        policy.set_active_cluster_name(mock_exist_cluster_name2);
        policy.add_standby_cluster_names(mock_exist_cluster_name1);
        ret = add_cluster(ctx, mock_vcg_name1, mock_vcg_id1, ClusterPB::VIRTUAL,
                          {mock_exist_cluster_name1, mock_exist_cluster_name2}, &policy);
        ASSERT_EQ(std::get<1>(ret).msg(), "OK");
        ASSERT_EQ(std::get<0>(ret), 200);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

        // one cluster just can be added by one vcg
        policy.Clear();
        policy.set_type(ClusterPolicy::ActiveStandby);
        policy.set_active_cluster_name(mock_exist_cluster_name1);
        policy.add_standby_cluster_names(mock_exist_cluster_name2);
        ret = add_cluster(ctx, mock_vcg_name2, mock_vcg_id2, ClusterPB::VIRTUAL,
                          {mock_exist_cluster_name1, mock_exist_cluster_name2}, &policy);
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "sub cluster exist_cluster_name_1 has been add by other "
                  "vcg=virtual_cluster_name_1");

        // case alter cluster
        // no instance_id or cloud_unique_id
        {
            ClusterPolicy policy;
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name(mock_exist_cluster_name1);
            policy.add_standby_cluster_names(mock_exist_cluster_name2);
            auto ret = alter_virtual_cluster(ctx, "", mock_vcg_name2, mock_vcg_id2,
                                             {mock_exist_cluster_name1, mock_exist_cluster_name2},
                                             &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(), "invalid request instance_id or cluster not given");
        }

        // no cluster_id
        {
            ClusterPolicy policy;
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name(mock_exist_cluster_name1);
            policy.add_standby_cluster_names(mock_exist_cluster_name2);
            auto ret = alter_virtual_cluster(ctx, mock_instance, "", "",
                                             {mock_exist_cluster_name1, mock_exist_cluster_name2},
                                             &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(), "missing cluster_id=");
        }

        {
            // current vcg (active:exist_cluster_name2 Standby:exist_cluster_name1)
            // alter to (active:exist_cluster_name1 Standby:exist_cluster_name_4)
            add_cluster(ctx, "exist_cluster_name_4", "exist_cluster_id_4", ClusterPB::COMPUTE, {},
                        nullptr);
            std::vector<std::string> cluster_names = {mock_exist_cluster_name1,
                                                      "exist_cluster_name_4"};
            auto ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                             cluster_names, nullptr);
            // not change policy, so alter failed
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "active_cluster_name must not be empty and must be in cluster_names");

            // cluster_names and policy modify together, succ
            ClusterPolicy policy;
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name(mock_exist_cluster_name1);
            policy.add_standby_cluster_names("exist_cluster_name_4");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // change back to vcg (active:exist_cluster_name2 Standby:exist_cluster_name1)
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name(mock_exist_cluster_name2);
            policy.add_standby_cluster_names(mock_exist_cluster_name1);
            cluster_names = {mock_exist_cluster_name1, mock_exist_cluster_name2};
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // current vcg (active:exist_cluster_name2 Standby:exist_cluster_name1)
            // alter to (active:exist_cluster_name_5 Standby:exist_cluster_name_4)
            policy.Clear();
            add_cluster(ctx, "exist_cluster_name_5", "exist_cluster_id_5", ClusterPB::COMPUTE, {},
                        nullptr);
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_5");
            policy.add_standby_cluster_names("exist_cluster_name_4");
            cluster_names = {"exist_cluster_name_4", "exist_cluster_name_5"};
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // active A standby B -> active A standby B -> active B standby A
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_4");
            policy.add_standby_cluster_names("exist_cluster_name_5");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            auto show_rest = get_cluster_info(ctx, mock_vcg_name1, mock_vcg_id1);
            ASSERT_EQ(std::get<0>(show_rest), 200);
            ASSERT_EQ(std::get<1>(show_rest).status.code(), MetaServiceCode::OK);
            ASSERT_TRUE(std::get<1>(show_rest).result.has_value());
            for (auto showrt : std::get<1>(show_rest).result->cluster_names()) {
                ASSERT_TRUE(std::find(cluster_names.begin(), cluster_names.end(), showrt) !=
                            cluster_names.end());
            }
            ASSERT_EQ("exist_cluster_name_4",
                      std::get<1>(show_rest).result->cluster_policy().active_cluster_name());
            ASSERT_EQ(
                    "exist_cluster_name_5",
                    std::get<1>(show_rest).result->cluster_policy().standby_cluster_names().at(0));
            // check default value
            ASSERT_EQ(3,
                      std::get<1>(show_rest).result->cluster_policy().failover_failure_threshold());
            ASSERT_EQ(100, std::get<1>(show_rest)
                                   .result->cluster_policy()
                                   .unhealthy_node_threshold_percent());
            ASSERT_EQ(ClusterPolicy::ActiveStandby,
                      std::get<1>(show_rest).result->cluster_policy().type());

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_5");
            policy.add_standby_cluster_names("exist_cluster_name_4");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // active A standby B -> active B standby C -> active C standby D -> active D standby A
            cluster_names = {mock_exist_cluster_name2, "exist_cluster_name_4"};
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name(mock_exist_cluster_name2);
            policy.add_standby_cluster_names("exist_cluster_name_4");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            cluster_names = {"exist_cluster_name_4", "exist_cluster_name_5"};
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_4");
            policy.add_standby_cluster_names("exist_cluster_name_5");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            cluster_names = {"exist_cluster_name_5", "exist_cluster_name_1"};
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_5");
            policy.add_standby_cluster_names("exist_cluster_name_1");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // failed, not_exist_cluster_name_6
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_5");
            policy.add_standby_cluster_names("not_exist_cluster_name_6");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "sub cluster not_exist_cluster_name_6 not been added in instance, plz "
                      "add it before create virtual cluster");

            cluster_names = {"exist_cluster_name_5", "not_exist_cluster_name_6"};
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_5");
            policy.add_standby_cluster_names("not_exist_cluster_name_6");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "sub cluster not_exist_cluster_name_6 not been added in instance, plz "
                      "add it before create virtual cluster");

            show_rest = get_cluster_info(ctx, mock_vcg_name1, mock_vcg_id1);
            ASSERT_EQ(std::get<0>(show_rest), 200);
            ASSERT_EQ(std::get<1>(show_rest).status.code(), MetaServiceCode::OK);
            ASSERT_TRUE(std::get<1>(show_rest).result.has_value());
            cluster_names = {"exist_cluster_name_5", "exist_cluster_name_1"};
            for (auto showrt : std::get<1>(show_rest).result->cluster_names()) {
                ASSERT_TRUE(std::find(cluster_names.begin(), cluster_names.end(), showrt) !=
                            cluster_names.end());
            }
            ASSERT_EQ("exist_cluster_name_5",
                      std::get<1>(show_rest).result->cluster_policy().active_cluster_name());
            ASSERT_EQ(
                    "exist_cluster_name_1",
                    std::get<1>(show_rest).result->cluster_policy().standby_cluster_names().at(0));
            // check default value
            ASSERT_EQ(3,
                      std::get<1>(show_rest).result->cluster_policy().failover_failure_threshold());
            ASSERT_EQ(100, std::get<1>(show_rest)
                                   .result->cluster_policy()
                                   .unhealthy_node_threshold_percent());
            ASSERT_EQ(ClusterPolicy::ActiveStandby,
                      std::get<1>(show_rest).result->cluster_policy().type());

            // just change active,standby, so can not send cluster_names
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_1");
            policy.add_standby_cluster_names("exist_cluster_name_5");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // just change cluster_names, so can not send policy, nothing changed
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, nullptr);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            // just alter active_cluster_name, failed
            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_active_cluster_name("exist_cluster_name_5");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "active_cluster_name is same of standby_cluster_name");

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.add_standby_cluster_names("exist_cluster_name_1");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "active_cluster_name is same of standby_cluster_name");

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_failover_failure_threshold(55);
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            show_rest = get_cluster_info(ctx, mock_vcg_name1, mock_vcg_id1);
            ASSERT_EQ(std::get<0>(show_rest), 200);
            ASSERT_EQ(std::get<1>(show_rest).status.code(), MetaServiceCode::OK);
            // check default value
            ASSERT_EQ(55,
                      std::get<1>(show_rest).result->cluster_policy().failover_failure_threshold());

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_unhealthy_node_threshold_percent(66);
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 200);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

            show_rest = get_cluster_info(ctx, mock_vcg_name1, mock_vcg_id1);
            ASSERT_EQ(std::get<0>(show_rest), 200);
            ASSERT_EQ(std::get<1>(show_rest).status.code(), MetaServiceCode::OK);
            // check default value
            ASSERT_EQ(66, std::get<1>(show_rest)
                                  .result->cluster_policy()
                                  .unhealthy_node_threshold_percent());

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_unhealthy_node_threshold_percent(200);
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "unhealthy_node_threshold_percent must be greater than 0 and less than "
                      "or equal to 100");

            policy.Clear();
            policy.set_type(ClusterPolicy::ActiveStandby);
            policy.set_unhealthy_node_threshold_percent(88);
            cluster_names = {"exist_cluster_name_5"};
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(), "Currently, just support two sub clusters");

            cluster_names = {"exist_cluster_name_5", "exist_cluster_name_4",
                             mock_exist_cluster_name1};
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1,
                                        cluster_names, &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(), "Currently, just support two sub clusters");

            policy.Clear();
            policy.set_active_cluster_name("exist_cluster_name_1");
            policy.add_standby_cluster_names("exist_cluster_name_1");
            ret = alter_virtual_cluster(ctx, mock_instance, mock_vcg_name1, mock_vcg_id1, {},
                                        &policy);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "active_cluster_name is same of standby_cluster_name");
        }

        {
            // sub cg must be COMPUTE cluster
            AlterClusterRequest req2;
            req2.set_instance_id(mock_instance);
            req2.mutable_cluster()->set_cluster_name("vcg_name_3");
            req2.mutable_cluster()->set_cluster_id("vcg_id_3");
            req2.mutable_cluster()->set_type(ClusterPB::VIRTUAL);
            req2.mutable_cluster()->add_cluster_names("exist_cluster_name_4");
            req2.mutable_cluster()->add_cluster_names(mock_exist_cluster_name3);
            auto* policy2 = req2.mutable_cluster()->mutable_cluster_policy();
            policy2->set_type(ClusterPolicy::ActiveStandby);
            policy2->set_active_cluster_name(mock_exist_cluster_name3);
            policy2->add_standby_cluster_names("exist_cluster_name_4");
            ret = ctx.forward<MetaServiceResponseStatus>("add_cluster", req2);
            ASSERT_EQ(std::get<0>(ret), 400);
            ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
            ASSERT_EQ(std::get<1>(ret).msg(),
                      "sub cluster fe_exist_cluster_name_3 's type must be eq COMPUTE");
        }

        // drop subcg failed, if not drop vcg
        ret = drop_cluster(ctx, "", mock_exist_cluster_id1);
        // ASSERT_EQ(std::get<0>(ret), 409);
        // ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::ALREADY_EXISTED);
        ASSERT_EQ(std::get<1>(ret).msg(),
                  "failed to drop cluster, this cluster owned by virtual "
                  "cluster=virtual_cluster_name_1 if you want drop this cluster, please drop "
                  "virtual "
                  "cluster=virtual_cluster_name_1 firstly");

        // case drop cluster no cluster_id
        ret = drop_cluster(ctx, mock_vcg_name1, "");
        ASSERT_EQ(std::get<0>(ret), 400);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::INVALID_ARGUMENT);
        ASSERT_EQ(std::get<1>(ret).msg(), "missing cluster_id=");

        // case drop cluster
        ret = drop_cluster(ctx, mock_vcg_name1, mock_vcg_id1);
        ASSERT_EQ(std::get<0>(ret), 200);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

        // ATTN: meta_service_http_test.cpp:203 check, parse json err, but I don't want change pb add errcode
        // drop_cluster(ctx, mock_vcg_name1, mock_vcg_id1);

        // after drop vcg, cg can be drop
        ret = drop_cluster(ctx, "", mock_exist_cluster_id1);
        ASSERT_EQ(std::get<0>(ret), 200);
        ASSERT_EQ(std::get<1>(ret).code(), MetaServiceCode::OK);

        // ret = drop_cluster(ctx, "", "not_exist_cg_id_1");
        // ATTN: meta_service_http_test.cpp:203 check, parse json err, but I don't want change pb add errcode
        // std::tuple<int, Response> doris::cloud::HttpContext::forward(std::string_view, const Request &) [Response = doris::cloud::MetaServiceResponseStatus, Request = doris::cloud::AlterClusterRequest] Parse JSON: INVALID_ARGUMENT:(code): invalid value "NOT_FOUND" for type type.googleapis.com/doris.cloud.MetaServiceCode, body: {
        // "code": "NOT_FOUND",
        // "msg": "failed to find cluster to drop, instance_id=test_instance cluster_id=not_exist_cg_id_1 cluster_name="
        // }

    } // namespace doris::cloud
}

TEST(MetaServiceHttpTest, FixTabletIndexDbId) {
    HttpContext ctx(true);
    auto& meta_service = ctx.meta_service_;
    constexpr auto db_id = 1000, table_id = 10001, index_id = 10002, partition_id = 10003,
                   tablet_id = 10004;
    create_tablet(meta_service.get(), db_id, table_id, index_id, partition_id, tablet_id);

    {
        auto [status_code, msg] = ctx.query<std::string>(
                "fix_tablet_db_id", "instance_id=test_instance&tablet_id=1000412&db_id=2000");
        ASSERT_EQ(status_code, 404);
    }

    {
        auto [status_code, msg] = ctx.query<std::string>(
                "fix_tablet_db_id", "instance_id=test_instance&tablet_id=10004&db_id=2000");
        ASSERT_EQ(status_code, 200);
    }

    auto txn_kv = meta_service->txn_kv();
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);

    std::string value;
    std::string tablet_idx_key = meta_tablet_idx_key({"test_instance", tablet_id});
    ASSERT_EQ(txn->get(tablet_idx_key, &value), TxnErrorCode::TXN_OK);

    TabletIndexPB tablet_index;
    ASSERT_TRUE(tablet_index.ParseFromString(value));
    ASSERT_EQ(tablet_index.db_id(), 2000);
}

TEST(MetaServiceHttpTest, RotateHttpTokenLifecycleAuthAndFailures) {
    namespace fs = std::filesystem;
    fs::path temp_dir =
            fs::temp_directory_path() / fmt::format("ms_rotate_http_token_{}", ::getpid());
    fs::create_directories(temp_dir);
    DORIS_CLOUD_DEFER {
        std::error_code ec;
        fs::remove_all(temp_dir, ec);
    };

    fs::path base_conf = temp_dir / "doris_cloud.conf";
    fs::path custom_conf = temp_dir / "doris_cloud_custom.conf";
    auto write_file = [](const fs::path& p, const std::string& content) {
        std::ofstream out(p, std::ios::trunc);
        ASSERT_TRUE(out.is_open());
        out << content;
        out.close();
    };

    std::string origin_token = config::http_token;
    std::string origin_base_path = config::get_base_conf_path();
    std::string origin_custom_path = config::custom_conf_path;
    int64_t origin_max_body = config::brpc_max_body_size;
    DORIS_CLOUD_DEFER {
        config::http_token = origin_token;
        config::set_base_conf_path(origin_base_path);
        config::custom_conf_path = origin_custom_path;
        config::brpc_max_body_size = origin_max_body;
        HttpTokenManager::instance().reset_for_test(origin_token);
        SyncPoint::get_instance()->clear_all_call_backs();
        SyncPoint::get_instance()->disable_processing();
    };

    write_file(base_conf, "http_token = token-A\n");
    config::http_token = "token-A";
    config::set_base_conf_path(base_conf.string());
    config::custom_conf_path = custom_conf.string();
    HttpTokenManager::instance().init("token-A");

    int64_t fake_now_ms = 1000000;
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("HttpTokenManager::now_ms",
                      [&](auto&& args) { *try_any_cast<int64_t*>(args[0]) = fake_now_ms; });
    sp->enable_processing();

    HttpContext ctx(true);
    auto send_req = [&](brpc::HttpMethod method, std::string_view path_and_query) {
        butil::EndPoint endpoint = ctx.server.listen_address();
        brpc::Channel channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_HTTP;
        EXPECT_EQ(channel.Init(endpoint, &options), 0);
        brpc::Controller ctrl;
        ctrl.http_request().set_method(method);
        ctrl.http_request().uri() =
                fmt::format("0.0.0.0:{}/MetaService/http/{}", endpoint.port, path_and_query);
        channel.CallMethod(nullptr, &ctrl, nullptr, nullptr, nullptr);
        return std::make_pair(ctrl.http_response().status_code(),
                              ctrl.response_attachment().to_string());
    };

    // Write B to custom_conf (overrides base_conf) plus unrelated config change.
    write_file(base_conf, "http_token = token-base\nbrpc_max_body_size = 123456\n");
    write_file(custom_conf, "http_token = token-B\n");

    // 1. New token on disk cannot authenticate before rotate.
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-B");
        ASSERT_EQ(code, 403);
        EXPECT_NE(body.find("incorrect token"), std::string::npos);
    }

    // 2. Missing / empty token returns 403 with "(not given)".
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token");
        ASSERT_EQ(code, 403);
        EXPECT_NE(body.find("incorrect token, token=(not given)"), std::string::npos);
    }

    // 3. GET must not trigger rotation.
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_GET, "rotate_http_token?token=token-A");
        ASSERT_EQ(code, 405);
        EXPECT_TRUE(HttpTokenManager::instance().verify("token-A"));
        EXPECT_FALSE(HttpTokenManager::instance().verify("token-B"));
    }

    // 4. POST without body rotates A -> B using custom_conf override; unrelated config untouched.
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-A");
        ASSERT_EQ(code, 200) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "OK");
        EXPECT_STREQ(d["msg"].GetString(), "OK");
        EXPECT_EQ(config::brpc_max_body_size, origin_max_body);
        EXPECT_TRUE(HttpTokenManager::instance().verify("token-A"));
        EXPECT_TRUE(HttpTokenManager::instance().verify("token-B"));
        EXPECT_FALSE(HttpTokenManager::instance().verify("token-base"));
    }

    // 5. show_config masks http_token and update_config rejects modifying http_token.
    {
        std::string shown = config::show_config("http_token");
        EXPECT_EQ(shown.find("token-B"), std::string::npos);
        EXPECT_EQ(shown.find("token-A"), std::string::npos);
        auto [ok, cause] =
                config::update_config("http_token=bypassed", false, custom_conf.string());
        EXPECT_FALSE(ok);
    }

    // 6. Idempotent retry at T + 1000s must not refresh A's expiry or clear A.
    fake_now_ms = 1000000 + 1000 * 1000;
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-B");
        ASSERT_EQ(code, 200) << body;
        EXPECT_TRUE(HttpTokenManager::instance().verify("token-A"));
    }

    // 7. Strictly before 3600s: A still valid; at 3600s: A rejected, B valid.
    fake_now_ms = 1000000 + HttpTokenManager::kHttpTokenGracePeriodMs - 1;
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-A"));
    fake_now_ms = 1000000 + HttpTokenManager::kHttpTokenGracePeriodMs;
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-A"));
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-B"));
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-A");
        ASSERT_EQ(code, 403);
    }

    // 8. Empty configured http_token -> HTTP 400 INVALID_ARGUMENT, runtime state unchanged.
    write_file(custom_conf, "http_token = \n");
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-B");
        ASSERT_EQ(code, 400) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "INVALID_ARGUMENT");
        EXPECT_STREQ(d["msg"].GetString(), "Configured http_token must not be empty");
        EXPECT_TRUE(HttpTokenManager::instance().verify("token-B"));
    }

    // 9. Unresolvable env var / read error -> HTTP 500 INTERNAL_ERROR, runtime state unchanged.
    write_file(custom_conf, "http_token = ${NON_EXISTENT_ROTATE_TEST_ENV}\n");
    {
        auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-B");
        ASSERT_EQ(code, 500) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "INTERNAL_ERROR");
        EXPECT_STREQ(d["msg"].GetString(), "Failed to read configured http_token");
        EXPECT_TRUE(HttpTokenManager::instance().verify("token-B"));
    }

    // 10. Non-kv lines do not break rotation; concurrent rotations stay consistent.
    write_file(custom_conf, "unset http_proxy\nhttp_token = token-C\n");
    std::vector<std::thread> workers;
    std::atomic<int> ok_count {0};
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&]() {
            auto [code, body] = send_req(brpc::HTTP_METHOD_POST, "rotate_http_token?token=token-B");
            if (code == 200) {
                ok_count.fetch_add(1);
            }
        });
    }
    for (auto& t : workers) {
        t.join();
    }
    EXPECT_EQ(ok_count.load(), 8);
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-C"));
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-B"));
}

TEST(MetaServiceHttpTest, RotateCloudUniqueIdLifecycleExpiryCrossReplicaAndAtomicity) {
    const bool origin_check_instance_id = config::enable_check_instance_id;
    config::enable_check_instance_id = true;
    int64_t fake_now_ms = 1795000000000LL;
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("ResourceManager::now_ms",
                      [&](auto&& args) { *try_any_cast<int64_t*>(args[0]) = fake_now_ms; });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::enable_check_instance_id = origin_check_instance_id;
        SyncPoint::get_instance()->clear_all_call_backs();
        SyncPoint::get_instance()->disable_processing();
    };

    HttpContext ctx(false);
    auto& meta_service = ctx.meta_service_;
    auto txn_kv = meta_service->txn_kv();

    // Seed two instances: inst1 (1 FE + 2 BE sharing an ID) and inst2 (1 BE).
    auto seed_instance = [&](const std::string& inst_id, const InstanceInfoPB& pb) {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string key;
        instance_key({inst_id}, &key);
        txn->put(key, pb.SerializeAsString());
        txn->atomic_add(system_meta_service_instance_update_key(), 1);
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
        meta_service->resource_mgr()->refresh_instance(inst_id, pb);
    };

    InstanceInfoPB inst1;
    inst1.set_instance_id("inst1");
    inst1.set_status(InstanceInfoPB::NORMAL);
    {
        auto* sql = inst1.add_clusters();
        sql->set_cluster_id("fe_cluster");
        sql->set_cluster_name("fe_cluster_name");
        sql->set_type(ClusterPB::SQL);
        auto* fe = sql->add_nodes();
        fe->set_host("fe-1.internal");
        fe->set_edit_log_port(9010);
        fe->set_node_type(NodeInfoPB::FE_MASTER);
        fe->set_cloud_unique_id("1:inst1:fe-old");

        auto* compute = inst1.add_clusters();
        compute->set_cluster_id("be_cluster");
        compute->set_cluster_name("be_cluster_name");
        compute->set_type(ClusterPB::COMPUTE);
        auto* be1 = compute->add_nodes();
        be1->set_host("be-1.internal");
        be1->set_heartbeat_port(9050);
        be1->set_cloud_unique_id("1:inst1:be-shared");
        auto* be2 = compute->add_nodes();
        be2->set_host("be-2.internal");
        be2->set_heartbeat_port(9050);
        be2->set_cloud_unique_id("1:inst1:be-shared");
    }
    seed_instance("inst1", inst1);

    InstanceInfoPB inst2;
    inst2.set_instance_id("inst2");
    inst2.set_status(InstanceInfoPB::NORMAL);
    {
        auto* compute = inst2.add_clusters();
        compute->set_cluster_id("be_cluster_2");
        compute->set_cluster_name("be_cluster_2_name");
        compute->set_type(ClusterPB::COMPUTE);
        auto* be = compute->add_nodes();
        be->set_host("be-other.internal");
        be->set_heartbeat_port(9050);
        be->set_cloud_unique_id("opaque-inst2-id");
    }
    seed_instance("inst2", inst2);

    // Create a second ResourceManager simulating another MS replica with stale cache.
    auto replica2_rm = std::make_shared<ResourceManager>(txn_kv);
    ASSERT_EQ(replica2_rm->init(), 0);

    auto send_rotate = [&](brpc::HttpMethod method, const std::string& body) {
        butil::EndPoint endpoint = ctx.server.listen_address();
        brpc::Channel channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_HTTP;
        EXPECT_EQ(channel.Init(endpoint, &options), 0);
        brpc::Controller ctrl;
        ctrl.http_request().set_method(method);
        ctrl.http_request().uri() =
                fmt::format("0.0.0.0:{}/MetaService/http/rotate_cloud_unique_id?token={}",
                            endpoint.port, config::http_token);
        ctrl.request_attachment().append(body);
        channel.CallMethod(nullptr, &ctrl, nullptr, nullptr, nullptr);
        return std::make_pair(ctrl.http_response().status_code(),
                              ctrl.response_attachment().to_string());
    };

    // 1. Non-POST method rejected.
    {
        auto [code, body] = send_rotate(brpc::HTTP_METHOD_GET, R"({"nodes":[]})");
        ASSERT_EQ(code, 405);
    }

    // 2. Validation errors: empty new_cloud_unique_id, duplicate node, missing instance/cluster,
    //    cross-instance occupancy. None may partially commit.
    {
        auto [code, body] = send_rotate(
                brpc::HTTP_METHOD_POST,
                R"({"nodes":[{"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":""}]})");
        ASSERT_EQ(code, 400) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "INVALID_ARGUMENT");
        EXPECT_STREQ(d["msg"].GetString(), "new_cloud_unique_id must not be empty");
    }
    {
        auto [code, body] = send_rotate(
                brpc::HTTP_METHOD_POST,
                R"({"nodes":[{"instance_id":"no_such_inst","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"new-id"}]})");
        ASSERT_EQ(code, 404) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "NOT_FOUND");
    }
    {
        auto [code, body] = send_rotate(
                brpc::HTTP_METHOD_POST,
                R"({"nodes":[{"instance_id":"inst1","cluster_id":"no_such_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"new-id"}]})");
        ASSERT_EQ(code, 404) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "NOT_FOUND");
    }
    {
        // Batch with 1 valid node + 1 node colliding with inst2's cloud_unique_id -> atomic reject.
        auto [code, body] = send_rotate(brpc::HTTP_METHOD_POST,
                                        R"({"nodes":[
                    {"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-new"},
                    {"instance_id":"inst1","cluster_id":"be_cluster","host":"be-1.internal","port":9050,"new_cloud_unique_id":"opaque-inst2-id"}
                ]})");
        ASSERT_EQ(code, 400) << body;
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-new"), "");
    }
    {
        // Duplicate node in batch -> reject.
        auto [code, body] = send_rotate(brpc::HTTP_METHOD_POST,
                                        R"({"nodes":[
                    {"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-new"},
                    {"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-new"}
                ]})");
        ASSERT_EQ(code, 400) << body;
    }

    // 3. Simulated FDB commit failure -> HTTP 500 INTERNAL_ERROR, no partial state change.
    {
        sp->set_call_back("ResourceManager::rotate_cloud_unique_id:commit", [](auto&& args) {
            *try_any_cast<TxnErrorCode*>(args[0]) = TxnErrorCode::TXN_CONFLICT;
        });
        auto [code, body] = send_rotate(
                brpc::HTTP_METHOD_POST,
                R"({"nodes":[{"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-new"}]})");
        ASSERT_EQ(code, 500) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "INTERNAL_ERROR");
        EXPECT_STREQ(d["msg"].GetString(), "Failed to persist cloud_unique_id rotation");
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-new"), "");
        sp->clear_call_back("ResourceManager::rotate_cloud_unique_id:commit");
    }

    // 4. Successful batch rotation of FE (edit_log_port) and BE1 (heartbeat_port, sharing ID with BE2).
    const std::string rotate_batch_body = R"({"nodes":[
        {"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-new"},
        {"instance_id":"inst1","cluster_id":"be_cluster","host":"be-1.internal","port":9050,"new_cloud_unique_id":"opaque-be1-new"}
    ]})";
    {
        auto [code, body] = send_rotate(brpc::HTTP_METHOD_POST, rotate_batch_body);
        ASSERT_EQ(code, 200) << body;
        // Response must never echo plaintext IDs, version, or expire_at.
        EXPECT_EQ(body.find("opaque-fe-new"), std::string::npos);
        EXPECT_EQ(body.find("opaque-be1-new"), std::string::npos);
        EXPECT_EQ(body.find("fe-old"), std::string::npos);
        EXPECT_EQ(body.find("expire_at"), std::string::npos);
        EXPECT_EQ(body.find("version"), std::string::npos);

        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "OK");
        EXPECT_STREQ(d["msg"].GetString(), "OK");
        ASSERT_TRUE(d["result"]["nodes"].IsArray());
        ASSERT_EQ(d["result"]["nodes"].Size(), 2);
        EXPECT_STREQ(d["result"]["nodes"][0]["instance_id"].GetString(), "inst1");
        EXPECT_STREQ(d["result"]["nodes"][0]["cluster_id"].GetString(), "fe_cluster");
        EXPECT_STREQ(d["result"]["nodes"][0]["host"].GetString(), "fe-1.internal");
        EXPECT_EQ(d["result"]["nodes"][0]["port"].GetInt(), 9010);
        EXPECT_STREQ(d["result"]["nodes"][0]["mtime"].GetString(), "1795000000000");
        EXPECT_EQ(d["result"]["nodes"][1]["port"].GetInt(), 9050);
        EXPECT_STREQ(d["result"]["nodes"][1]["mtime"].GetString(), "1795000000000");
    }

    // 5. Cross-replica visibility after instance refresh (simulating watcher / refresh notification).
    ASSERT_EQ(replica2_rm->refresh_instance("inst1").first, MetaServiceCode::OK);
    EXPECT_EQ(get_instance_id(replica2_rm, "opaque-fe-new"), "inst1");
    EXPECT_EQ(get_instance_id(replica2_rm, "opaque-be1-new"), "inst1");
    EXPECT_EQ(get_instance_id(replica2_rm, "1:inst1:fe-old"), "inst1");

    // 6. Reject rotating to a different target while previous grace period is still active.
    fake_now_ms += 1000 * 1000; // T + 1000s
    {
        auto [code, body] = send_rotate(
                brpc::HTTP_METHOD_POST,
                R"({"nodes":[{"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-third"}]})");
        ASSERT_EQ(code, 400) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["code"].GetString(), "INVALID_ARGUMENT");
        EXPECT_STREQ(d["msg"].GetString(), "Previous cloud_unique_id grace period has not ended");
    }

    // 7. Idempotent retry returns original mtime and does not extend grace period.
    {
        auto [code, body] = send_rotate(brpc::HTTP_METHOD_POST, rotate_batch_body);
        ASSERT_EQ(code, 200) << body;
        rapidjson::Document d;
        ASSERT_FALSE(d.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(d["result"]["nodes"][0]["mtime"].GetString(), "1795000000000");
        EXPECT_STREQ(d["result"]["nodes"][1]["mtime"].GetString(), "1795000000000");
    }

    // 8. Just before 3600s boundary: old FE ID still valid.
    fake_now_ms = 1795000000000LL + ResourceManager::kCloudUniqueIdGracePeriodMs - 1;
    EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "1:inst1:fe-old"), "inst1");
    EXPECT_EQ(get_instance_id(replica2_rm, "1:inst1:fe-old"), "inst1");

    // 9. At exact 3600s boundary: old FE ID rejected on ALL paths (cache hit, degraded format with
    //    enable_check_instance_id true/false, get_cluster instance_id fallback, and restarted MS).
    fake_now_ms = 1795000000000LL + ResourceManager::kCloudUniqueIdGracePeriodMs;
    EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "1:inst1:fe-old"), "");
    EXPECT_EQ(get_instance_id(replica2_rm, "1:inst1:fe-old"), "");
    EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-new"), "inst1");

    // Degraded format with enable_check_instance_id = false must still reject expired previous ID.
    config::enable_check_instance_id = false;
    EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "1:inst1:fe-old"), "");
    config::enable_check_instance_id = true;

    // get_cluster with expired cloud_unique_id + instance_id must reject.
    {
        brpc::Controller ctrl;
        GetClusterRequest req;
        GetClusterResponse resp;
        req.set_cloud_unique_id("1:inst1:fe-old");
        req.set_instance_id("inst1");
        meta_service->get_cluster(&ctrl, &req, &resp, nullptr);
        EXPECT_EQ(resp.status().code(), MetaServiceCode::INVALID_ARGUMENT);
    }

    // Shared ID isolation: be-2 still owns "1:inst1:be-shared", so it remains valid after be-1's
    // old mapping expires.
    EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "1:inst1:be-shared"), "inst1");

    // Simulated MS restart: persisted expiry is honored and does not reset the 1-hour clock.
    auto restarted_rm = std::make_shared<ResourceManager>(txn_kv);
    ASSERT_EQ(restarted_rm->init(), 0);
    EXPECT_EQ(get_instance_id(restarted_rm, "1:inst1:fe-old"), "");
    EXPECT_EQ(get_instance_id(restarted_rm, "opaque-fe-new"), "inst1");

    // Idempotent retry after expiry must not revive expired old ID.
    {
        auto [code, body] = send_rotate(brpc::HTTP_METHOD_POST, rotate_batch_body);
        ASSERT_EQ(code, 200) << body;
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "1:inst1:fe-old"), "");
    }

    // After grace period ends, rotating FE to a third ID succeeds.
    {
        const int old_vlog_level = google::SetVLOGLevel("meta_service_http", DEBUG);
        ServerLogSink sink;
        DORIS_CLOUD_DEFER {
            google::SetVLOGLevel("meta_service_http", old_vlog_level);
        };
        auto [code, body] = send_rotate(
                brpc::HTTP_METHOD_POST,
                R"({"nodes":[{"instance_id":"inst1","cluster_id":"fe_cluster","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-third"}]})");
        ASSERT_EQ(code, 200) << body;
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-third"), "inst1");
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-new"), "inst1");
        for (const auto& msg : sink.messages()) {
            EXPECT_EQ(msg.find("opaque-fe-third"), std::string::npos) << msg;
            EXPECT_EQ(msg.find(config::http_token), std::string::npos) << msg;
        }
    }

    // After second rotation (A -> B -> C), under the default enable_check_instance_id = true
    // whitelist check, first-generation A is rejected while current C and grace-period B remain
    // valid, and mask_cluster_cloud_unique_ids masks both current and previous IDs.
    {
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "1:inst1:fe-old"), "");
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-new"), "inst1");
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-fe-third"), "inst1");

        InstanceInfoPB persisted = ctx.get_instance_info("inst1");
        ASSERT_GE(persisted.clusters_size(), 1);
        ClusterPB cluster_copy = persisted.clusters(0);
        ASSERT_GE(cluster_copy.nodes_size(), 1);
        mask_cluster_cloud_unique_ids(cluster_copy);
        EXPECT_EQ(cluster_copy.nodes(0).cloud_unique_id(), kMaskedCloudUniqueId);
        EXPECT_EQ(cluster_copy.nodes(0).previous_cloud_unique_id(), kMaskedCloudUniqueId);
    }
}

TEST(MetaServiceHttpTest, RotateCloudUniqueIdReviewRegressionFixes) {
    const bool origin_check_instance_id = config::enable_check_instance_id;
    config::enable_check_instance_id = true;
    int64_t fake_now_ms = 1796000000000LL;
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("ResourceManager::now_ms",
                      [&](auto&& args) { *try_any_cast<int64_t*>(args[0]) = fake_now_ms; });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::enable_check_instance_id = origin_check_instance_id;
        SyncPoint::get_instance()->clear_all_call_backs();
        SyncPoint::get_instance()->disable_processing();
    };

    HttpContext ctx(false);
    auto& meta_service = ctx.meta_service_;
    auto txn_kv = meta_service->txn_kv();

    auto seed_instance = [&](const std::string& inst_id, const InstanceInfoPB& pb) {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string key;
        instance_key({inst_id}, &key);
        txn->put(key, pb.SerializeAsString());
        txn->atomic_add(system_meta_service_instance_update_key(), 1);
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
        meta_service->resource_mgr()->refresh_instance(inst_id, pb);
    };

    // Seed inst1 and inst2.
    InstanceInfoPB inst1;
    inst1.set_instance_id("inst1");
    inst1.set_status(InstanceInfoPB::NORMAL);
    {
        auto* sql = inst1.add_clusters();
        sql->set_cluster_id("fe_cluster_1");
        sql->set_cluster_name("fe_cluster_1_name");
        sql->set_type(ClusterPB::SQL);
        auto* fe = sql->add_nodes();
        fe->set_host("fe-1.internal");
        fe->set_edit_log_port(9010);
        fe->set_cloud_unique_id("1:inst1:fe-1");
    }
    seed_instance("inst1", inst1);

    InstanceInfoPB inst2;
    inst2.set_instance_id("inst2");
    inst2.set_status(InstanceInfoPB::NORMAL);
    {
        auto* sql = inst2.add_clusters();
        sql->set_cluster_id("fe_cluster_2");
        sql->set_cluster_name("fe_cluster_2_name");
        sql->set_type(ClusterPB::SQL);
        auto* fe = sql->add_nodes();
        fe->set_host("fe-2.internal");
        fe->set_edit_log_port(9010);
        fe->set_cloud_unique_id("1:inst2:fe-2");
    }
    seed_instance("inst2", inst2);

    // F-04: A paused degraded-format get_instance_id lookup must not overwrite newer rotated cache
    // state after resuming.
    {
        auto replica_rm = std::make_shared<ResourceManager>(txn_kv);
        ASSERT_EQ(replica_rm->init(), 0);

        std::atomic<bool> fallback_paused {false};
        std::atomic<bool> resume_fallback {false};
        sp->set_call_back("get_instance_id_err", [&](auto&& args) {
            // Force degraded-format path for 1:inst1:fe-1 on this paused reader only.
            if (!fallback_paused.load()) {
                *try_any_cast<std::string*>(args[0]) = "forced miss";
            }
        });
        sp->set_call_back("is_instance_id_registered", [&](auto&&) {
            if (!fallback_paused.exchange(true)) {
                while (!resume_fallback.load()) {
                    std::this_thread::yield();
                }
            }
        });

        std::string resolved_id;
        std::thread reader([&]() { resolved_id = get_instance_id(replica_rm, "1:inst1:fe-1"); });

        while (!fallback_paused.load()) {
            std::this_thread::yield();
        }
        sp->clear_call_back("get_instance_id_err");

        // While reader is paused with pre-rotation InstanceInfoPB, rotate inst1 -> opaque-inst1-b
        // and refresh replica_rm (as MetaServerInstanceWatcher / refresh notification would).
        std::vector<RotateCloudUniqueIdNodeResult> res;
        auto [code, msg] = meta_service->resource_mgr()->rotate_cloud_unique_id(
                {{.instance_id = "inst1",
                  .cluster_id = "fe_cluster_1",
                  .host = "fe-1.internal",
                  .port = 9010,
                  .new_cloud_unique_id = "opaque-inst1-b"}},
                &res, nullptr);
        ASSERT_EQ(code, MetaServiceCode::OK) << msg;
        ASSERT_EQ(replica_rm->refresh_instance("inst1").first, MetaServiceCode::OK);
        EXPECT_EQ(get_instance_id(replica_rm, "opaque-inst1-b"), "inst1");

        resume_fallback.store(true);
        reader.join();
        sp->clear_call_back("is_instance_id_registered");
        EXPECT_EQ(resolved_id, "inst1");

        // After grace period ends, opaque-inst1-b must still be cached and 1:inst1:fe-1 rejected.
        fake_now_ms += ResourceManager::kCloudUniqueIdGracePeriodMs;
        EXPECT_EQ(get_instance_id(replica_rm, "opaque-inst1-b"), "inst1");
        EXPECT_EQ(get_instance_id(replica_rm, "1:inst1:fe-1"), "");
    }

    // F-05: Concurrent rotations of different instances to the same free opaque ID must conflict
    // in FDB so both cannot commit.
    {
        std::atomic<int> arrived {0};
        std::atomic<bool> release {false};
        sp->set_call_back("ResourceManager::rotate_cloud_unique_id:before_commit", [&](auto&&) {
            arrived.fetch_add(1);
            while (!release.load()) {
                std::this_thread::yield();
            }
        });

        MetaServiceCode code1 = MetaServiceCode::UNDEFINED_ERR;
        MetaServiceCode code2 = MetaServiceCode::UNDEFINED_ERR;
        std::thread t1([&]() {
            std::vector<RotateCloudUniqueIdNodeResult> r;
            code1 = meta_service->resource_mgr()
                            ->rotate_cloud_unique_id({{.instance_id = "inst1",
                                                       .cluster_id = "fe_cluster_1",
                                                       .host = "fe-1.internal",
                                                       .port = 9010,
                                                       .new_cloud_unique_id = "opaque-contested"}},
                                                     &r, nullptr)
                            .first;
        });
        std::thread t2([&]() {
            std::vector<RotateCloudUniqueIdNodeResult> r;
            code2 = meta_service->resource_mgr()
                            ->rotate_cloud_unique_id({{.instance_id = "inst2",
                                                       .cluster_id = "fe_cluster_2",
                                                       .host = "fe-2.internal",
                                                       .port = 9010,
                                                       .new_cloud_unique_id = "opaque-contested"}},
                                                     &r, nullptr)
                            .first;
        });

        while (arrived.load() < 2) {
            std::this_thread::yield();
        }
        release.store(true);
        t1.join();
        t2.join();
        sp->clear_call_back("ResourceManager::rotate_cloud_unique_id:before_commit");

        int ok_count =
                (code1 == MetaServiceCode::OK ? 1 : 0) + (code2 == MetaServiceCode::OK ? 1 : 0);
        EXPECT_EQ(ok_count, 1) << "code1=" << code1 << " code2=" << code2;
        std::vector<NodeInfo> owners;
        EXPECT_EQ(meta_service->resource_mgr()->get_node("opaque-contested", &owners), "");
        ASSERT_EQ(owners.size(), 1);
    }
}

TEST(MetaServiceHttpTest, RotateCloudUniqueIdCiReviewFixes) {
    const bool origin_check_instance_id = config::enable_check_instance_id;
    config::enable_check_instance_id = true;
    int64_t fake_now_ms = 1797000000000LL;
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("ResourceManager::now_ms",
                      [&](auto&& args) { *try_any_cast<int64_t*>(args[0]) = fake_now_ms; });
    sp->enable_processing();
    DORIS_CLOUD_DEFER {
        config::enable_check_instance_id = origin_check_instance_id;
        SyncPoint::get_instance()->clear_all_call_backs();
        SyncPoint::get_instance()->disable_processing();
    };

    HttpContext ctx(false);
    auto& meta_service = ctx.meta_service_;
    auto txn_kv = meta_service->txn_kv();

    auto seed_instance = [&](const std::string& inst_id, const InstanceInfoPB& pb) {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string key;
        instance_key({inst_id}, &key);
        txn->put(key, pb.SerializeAsString());
        txn->atomic_add(system_meta_service_instance_update_key(), 1);
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
        meta_service->resource_mgr()->refresh_instance(inst_id, pb);
    };

    auto send_rotate = [&](const std::string& body) {
        butil::EndPoint endpoint = ctx.server.listen_address();
        brpc::Channel channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_HTTP;
        EXPECT_EQ(channel.Init(endpoint, &options), 0);
        brpc::Controller ctrl;
        ctrl.http_request().set_method(brpc::HTTP_METHOD_POST);
        ctrl.http_request().uri() =
                fmt::format("0.0.0.0:{}/MetaService/http/rotate_cloud_unique_id?token={}",
                            endpoint.port, config::http_token);
        ctrl.request_attachment().append(body);
        channel.CallMethod(nullptr, &ctrl, nullptr, nullptr, nullptr);
        return std::make_pair(ctrl.http_response().status_code(),
                              ctrl.response_attachment().to_string());
    };

    InstanceInfoPB inst1;
    inst1.set_instance_id("inst1");
    inst1.set_status(InstanceInfoPB::NORMAL);
    {
        auto* sql = inst1.add_clusters();
        sql->set_cluster_id("fe_cluster_1");
        sql->set_cluster_name("fe_cluster_1_name");
        sql->set_type(ClusterPB::SQL);
        auto* fe = sql->add_nodes();
        fe->set_host("fe-1.internal");
        fe->set_edit_log_port(9010);
        fe->set_cloud_unique_id("1:inst1:fe-1");

        // Legacy compute clusters without stored cluster_id (absent vs explicit empty).
        auto* no_id_cluster = inst1.add_clusters();
        no_id_cluster->set_cluster_name("legacy_no_id_cluster");
        no_id_cluster->set_type(ClusterPB::COMPUTE);
        auto* be_no_id = no_id_cluster->add_nodes();
        be_no_id->set_ip("10.0.0.1");
        be_no_id->set_heartbeat_port(9050);
        be_no_id->set_cloud_unique_id("legacy-be-no-id");

        auto* empty_id_cluster = inst1.add_clusters();
        empty_id_cluster->set_cluster_id("");
        empty_id_cluster->set_cluster_name("legacy_empty_id_cluster");
        empty_id_cluster->set_type(ClusterPB::COMPUTE);
        auto* be_empty_id = empty_id_cluster->add_nodes();
        be_empty_id->set_ip("10.0.0.2");
        be_empty_id->set_heartbeat_port(9050);
        be_empty_id->set_cloud_unique_id("legacy-be-empty-id");
    }
    seed_instance("inst1", inst1);

    InstanceInfoPB inst2;
    inst2.set_instance_id("inst2");
    inst2.set_status(InstanceInfoPB::NORMAL);
    {
        auto* comp = inst2.add_clusters();
        comp->set_cluster_id("be_cluster_2");
        comp->set_cluster_name("be_cluster_2_name");
        comp->set_type(ClusterPB::COMPUTE);
        auto* be = comp->add_nodes();
        be->set_host("be-2.internal");
        be->set_heartbeat_port(9050);
        be->set_cloud_unique_id("1:inst2:be-2");
    }
    seed_instance("inst2", inst2);

    // 1. Config round-trip validation: reject whitespace, control chars, backslash, dollar, hash.
    for (const std::string& bad_id :
         {std::string("opaque-trailing "), std::string(" opaque-lead"), std::string("opaque mid"),
          std::string("opaque\nid"), std::string("opaque\\id"), std::string("opaque$id"),
          std::string("opaque#id")}) {
        rapidjson::Document req_doc;
        req_doc.SetObject();
        auto& alloc = req_doc.GetAllocator();
        rapidjson::Value nodes(rapidjson::kArrayType);
        rapidjson::Value obj(rapidjson::kObjectType);
        obj.AddMember("instance_id", "inst1", alloc);
        obj.AddMember("cluster_id", "fe_cluster_1", alloc);
        obj.AddMember("host", "fe-1.internal", alloc);
        obj.AddMember("port", 9010, alloc);
        obj.AddMember("new_cloud_unique_id", rapidjson::Value(bad_id.c_str(), alloc), alloc);
        nodes.PushBack(obj, alloc);
        req_doc.AddMember("nodes", nodes, alloc);
        rapidjson::StringBuffer buf;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buf);
        req_doc.Accept(writer);

        auto [code, body] = send_rotate(buf.GetString());
        ASSERT_EQ(code, 400) << "bad_id=" << bad_id << " body=" << body;
        rapidjson::Document resp;
        ASSERT_FALSE(resp.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(resp["code"].GetString(), "INVALID_ARGUMENT");
    }

    // 2. Legacy clusters with missing or empty cluster_id can be rotated via cluster_name;
    //    duplicate target via cluster_id + cluster_name in one batch is rejected.
    {
        auto [code, body] = send_rotate(
                R"({"nodes":[{"instance_id":"inst1","cluster_id":"fe_cluster_1","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-dup1"},)"
                R"({"instance_id":"inst1","cluster_name":"fe_cluster_1_name","host":"fe-1.internal","port":9010,"new_cloud_unique_id":"opaque-fe-dup2"}]})");
        ASSERT_EQ(code, 400) << body;
        rapidjson::Document resp;
        ASSERT_FALSE(resp.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(resp["code"].GetString(), "INVALID_ARGUMENT");
    }
    {
        auto [code, body] = send_rotate(
                R"({"nodes":[{"instance_id":"inst1","cluster_name":"legacy_no_id_cluster","host":"10.0.0.1","port":9050,"new_cloud_unique_id":"opaque-legacy-no-id"},)"
                R"({"instance_id":"inst1","cluster_id":"","cluster_name":"legacy_empty_id_cluster","host":"10.0.0.2","port":9050,"new_cloud_unique_id":"opaque-legacy-empty-id"}]})");
        ASSERT_EQ(code, 200) << body;
        rapidjson::Document resp;
        ASSERT_FALSE(resp.Parse(body.c_str()).HasParseError());
        EXPECT_STREQ(resp["code"].GetString(), "OK");
        ASSERT_EQ(resp["result"]["nodes"].Size(), 2);
        EXPECT_STREQ(resp["result"]["nodes"][0]["cluster_name"].GetString(),
                     "legacy_no_id_cluster");
        EXPECT_STREQ(resp["result"]["nodes"][1]["cluster_name"].GetString(),
                     "legacy_empty_id_cluster");
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-legacy-no-id"), "inst1");
        EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), "opaque-legacy-empty-id"), "inst1");
    }

    // 3. get_cluster must strip previous_cloud_unique_id and cloud_unique_id_mtime even while
    //    the previous credential is persisted in FDB and active in its grace window.
    {
        InstanceInfoPB persisted = ctx.get_instance_info("inst1");
        ASSERT_EQ(persisted.clusters(1).nodes(0).previous_cloud_unique_id(), "legacy-be-no-id");
        ASSERT_TRUE(persisted.clusters(1).nodes(0).has_cloud_unique_id_mtime());

        // Get-all-clusters path (used by FE CloudClusterChecker).
        GetClusterRequest get_all_req;
        get_all_req.set_cloud_unique_id("1:inst1:fe-1");
        GetClusterResponse get_all_resp;
        brpc::Controller cntl;
        meta_service->get_cluster(&cntl, &get_all_req, &get_all_resp, nullptr);
        ASSERT_EQ(get_all_resp.status().code(), MetaServiceCode::OK) << get_all_resp.status().msg();
        ASSERT_EQ(get_all_resp.cluster_size(), 3);
        for (const auto& c : get_all_resp.cluster()) {
            for (const auto& n : c.nodes()) {
                EXPECT_FALSE(n.has_previous_cloud_unique_id());
                EXPECT_FALSE(n.has_cloud_unique_id_mtime());
            }
        }

        // Single-cluster path.
        GetClusterRequest get_one_req;
        get_one_req.set_cloud_unique_id("1:inst1:fe-1");
        get_one_req.set_cluster_name("legacy_no_id_cluster");
        GetClusterResponse get_one_resp;
        brpc::Controller cntl2;
        meta_service->get_cluster(&cntl2, &get_one_req, &get_one_resp, nullptr);
        ASSERT_EQ(get_one_resp.status().code(), MetaServiceCode::OK) << get_one_resp.status().msg();
        ASSERT_GE(get_one_resp.cluster_size(), 1);
        bool saw_legacy_no_id = false;
        for (const auto& c : get_one_resp.cluster()) {
            for (const auto& n : c.nodes()) {
                if (c.cluster_name() == "legacy_no_id_cluster") {
                    saw_legacy_no_id = true;
                    EXPECT_EQ(n.cloud_unique_id(), "opaque-legacy-no-id");
                }
                EXPECT_FALSE(n.has_previous_cloud_unique_id());
                EXPECT_FALSE(n.has_cloud_unique_id_mtime());
            }
        }
        EXPECT_TRUE(saw_legacy_no_id);
    }

    // 4. Transactional ownership between rotate_cloud_unique_id and add_cluster (both commit orders).
    for (bool rotate_commits_first : {true, false}) {
        const std::string contested_id =
                rotate_commits_first ? "opaque-race-add-cluster-1" : "opaque-race-add-cluster-2";
        const std::string new_cid = rotate_commits_first ? "race_cid_1" : "race_cid_2";
        const std::string new_cname = rotate_commits_first ? "race_cname_1" : "race_cname_2";
        const std::string new_host = rotate_commits_first ? "10.1.0.1" : "10.1.0.2";

        std::atomic<bool> rot_paused {false};
        std::atomic<bool> add_paused {false};
        std::atomic<bool> release_rot {false};
        std::atomic<bool> release_add {false};

        sp->set_call_back("ResourceManager::rotate_cloud_unique_id:before_commit", [&](auto&&) {
            rot_paused.store(true);
            while (!release_rot.load()) {
                std::this_thread::yield();
            }
        });
        sp->set_call_back("ResourceManager::add_cluster:before_commit", [&](auto&&) {
            add_paused.store(true);
            while (!release_add.load()) {
                std::this_thread::yield();
            }
        });

        MetaServiceCode rot_code = MetaServiceCode::UNDEFINED_ERR;
        MetaServiceCode add_code = MetaServiceCode::UNDEFINED_ERR;
        std::thread t_rot([&]() {
            std::vector<RotateCloudUniqueIdNodeResult> res;
            rot_code = meta_service->resource_mgr()
                               ->rotate_cloud_unique_id({{.instance_id = "inst1",
                                                          .cluster_id = "fe_cluster_1",
                                                          .host = "fe-1.internal",
                                                          .port = 9010,
                                                          .new_cloud_unique_id = contested_id}},
                                                        &res, nullptr)
                               .first;
        });
        std::thread t_add([&]() {
            ClusterInfo ci;
            ci.cluster.set_cluster_id(new_cid);
            ci.cluster.set_cluster_name(new_cname);
            ci.cluster.set_type(ClusterPB::COMPUTE);
            auto* n = ci.cluster.add_nodes();
            n->set_ip(new_host);
            n->set_heartbeat_port(9050);
            n->set_cloud_unique_id(contested_id);
            add_code = meta_service->resource_mgr()->add_cluster("inst2", ci).first;
        });

        while (!rot_paused.load() || !add_paused.load()) {
            std::this_thread::yield();
        }
        if (rotate_commits_first) {
            release_rot.store(true);
            t_rot.join();
            release_add.store(true);
            t_add.join();
            EXPECT_EQ(rot_code, MetaServiceCode::OK);
            EXPECT_NE(add_code, MetaServiceCode::OK);
            EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), contested_id), "inst1");
        } else {
            release_add.store(true);
            t_add.join();
            release_rot.store(true);
            t_rot.join();
            EXPECT_EQ(add_code, MetaServiceCode::OK);
            EXPECT_NE(rot_code, MetaServiceCode::OK);
            EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), contested_id), "inst2");
        }
        sp->clear_call_back("ResourceManager::rotate_cloud_unique_id:before_commit");
        sp->clear_call_back("ResourceManager::add_cluster:before_commit");

        // Advance past grace period so the next sub-case can rotate fe-1.internal again.
        fake_now_ms += ResourceManager::kCloudUniqueIdGracePeriodMs;
    }

    // 5. Transactional ownership between rotate_cloud_unique_id and modify_nodes (both commit orders).
    for (bool rotate_commits_first : {true, false}) {
        const std::string contested_id =
                rotate_commits_first ? "opaque-race-mod-node-1" : "opaque-race-mod-node-2";
        const std::string new_host = rotate_commits_first ? "10.2.0.1" : "10.2.0.2";

        std::atomic<bool> rot_paused {false};
        std::atomic<bool> mod_paused {false};
        std::atomic<bool> release_rot {false};
        std::atomic<bool> release_mod {false};

        sp->set_call_back("ResourceManager::rotate_cloud_unique_id:before_commit", [&](auto&&) {
            rot_paused.store(true);
            while (!release_rot.load()) {
                std::this_thread::yield();
            }
        });
        sp->set_call_back("ResourceManager::modify_nodes:before_commit", [&](auto&&) {
            mod_paused.store(true);
            while (!release_mod.load()) {
                std::this_thread::yield();
            }
        });

        MetaServiceCode rot_code = MetaServiceCode::UNDEFINED_ERR;
        MetaServiceCode mod_code = MetaServiceCode::OK;
        std::string mod_err;
        std::thread t_rot([&]() {
            std::vector<RotateCloudUniqueIdNodeResult> res;
            rot_code = meta_service->resource_mgr()
                               ->rotate_cloud_unique_id({{.instance_id = "inst1",
                                                          .cluster_id = "fe_cluster_1",
                                                          .host = "fe-1.internal",
                                                          .port = 9010,
                                                          .new_cloud_unique_id = contested_id}},
                                                        &res, nullptr)
                               .first;
        });
        std::thread t_mod([&]() {
            NodeInfo ni;
            ni.role = Role::COMPUTE_NODE;
            ni.instance_id = "inst2";
            ni.cluster_name = "be_cluster_2_name";
            ni.cluster_id = "be_cluster_2";
            ni.node_info.set_ip(new_host);
            ni.node_info.set_heartbeat_port(9050);
            ni.node_info.set_cloud_unique_id(contested_id);
            mod_err = meta_service->resource_mgr()->modify_nodes("inst2", {ni}, {}, &mod_code);
        });

        while (!rot_paused.load() || !mod_paused.load()) {
            std::this_thread::yield();
        }
        if (rotate_commits_first) {
            release_rot.store(true);
            t_rot.join();
            release_mod.store(true);
            t_mod.join();
            EXPECT_EQ(rot_code, MetaServiceCode::OK);
            EXPECT_FALSE(mod_err.empty());
            EXPECT_EQ(mod_code, MetaServiceCode::KV_TXN_CONFLICT);
            EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), contested_id), "inst1");
        } else {
            release_mod.store(true);
            t_mod.join();
            release_rot.store(true);
            t_rot.join();
            EXPECT_TRUE(mod_err.empty()) << mod_err;
            EXPECT_EQ(mod_code, MetaServiceCode::OK);
            EXPECT_NE(rot_code, MetaServiceCode::OK);
            EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), contested_id), "inst2");
        }
        sp->clear_call_back("ResourceManager::rotate_cloud_unique_id:before_commit");
        sp->clear_call_back("ResourceManager::modify_nodes:before_commit");

        fake_now_ms += ResourceManager::kCloudUniqueIdGracePeriodMs;
    }

    // 6. Transactional ownership between rotate_cloud_unique_id and bootstrap_instance
    //    (initial_fe_cluster registration, both commit orders).
    for (bool rotate_commits_first : {true, false}) {
        const std::string contested_id =
                rotate_commits_first ? "opaque-race-bootstrap-1" : "opaque-race-bootstrap-2";
        const std::string new_inst_id = rotate_commits_first ? "boot_inst_1" : "boot_inst_2";
        const std::string new_host = rotate_commits_first ? "10.3.0.1" : "10.3.0.2";

        std::atomic<bool> rot_paused {false};
        std::atomic<bool> boot_paused {false};
        std::atomic<bool> release_rot {false};
        std::atomic<bool> release_boot {false};

        sp->set_call_back("ResourceManager::rotate_cloud_unique_id:before_commit", [&](auto&&) {
            rot_paused.store(true);
            while (!release_rot.load()) {
                std::this_thread::yield();
            }
        });
        sp->set_call_back("MetaServiceImpl::create_instance_impl:before_commit", [&](auto&&) {
            boot_paused.store(true);
            while (!release_boot.load()) {
                std::this_thread::yield();
            }
        });

        MetaServiceCode rot_code = MetaServiceCode::UNDEFINED_ERR;
        MetaServiceCode boot_code = MetaServiceCode::UNDEFINED_ERR;
        std::thread t_rot([&]() {
            std::vector<RotateCloudUniqueIdNodeResult> res;
            rot_code = meta_service->resource_mgr()
                               ->rotate_cloud_unique_id({{.instance_id = "inst1",
                                                          .cluster_id = "fe_cluster_1",
                                                          .host = "fe-1.internal",
                                                          .port = 9010,
                                                          .new_cloud_unique_id = contested_id}},
                                                        &res, nullptr)
                               .first;
        });
        std::thread t_boot([&]() {
            BootstrapInstanceRequest boot_req;
            boot_req.set_instance_id(new_inst_id);
            auto* fe_cluster = boot_req.mutable_initial_fe_cluster();
            fe_cluster->set_cluster_id("RESERVED_CLUSTER_ID_FOR_SQL_SERVER");
            fe_cluster->set_cluster_name("RESERVED_CLUSTER_NAME_FOR_SQL_SERVER");
            fe_cluster->set_type(ClusterPB::SQL);
            auto* fe_node = fe_cluster->add_nodes();
            fe_node->set_ip(new_host);
            fe_node->set_edit_log_port(9010);
            fe_node->set_node_type(NodeInfoPB::FE_MASTER);
            fe_node->set_cloud_unique_id(contested_id);
            CreateInstanceResponse boot_resp;
            brpc::Controller cntl;
            meta_service->bootstrap_instance(&cntl, &boot_req, &boot_resp, nullptr);
            boot_code = boot_resp.status().code();
        });

        while (!rot_paused.load() || !boot_paused.load()) {
            std::this_thread::yield();
        }
        if (rotate_commits_first) {
            release_rot.store(true);
            t_rot.join();
            release_boot.store(true);
            t_boot.join();
            EXPECT_EQ(rot_code, MetaServiceCode::OK);
            EXPECT_EQ(boot_code, MetaServiceCode::KV_TXN_CONFLICT);
            EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), contested_id), "inst1");
        } else {
            release_boot.store(true);
            t_boot.join();
            release_rot.store(true);
            t_rot.join();
            EXPECT_EQ(boot_code, MetaServiceCode::OK);
            EXPECT_NE(rot_code, MetaServiceCode::OK);
            EXPECT_EQ(get_instance_id(meta_service->resource_mgr(), contested_id), new_inst_id);
        }
        sp->clear_call_back("ResourceManager::rotate_cloud_unique_id:before_commit");
        sp->clear_call_back("MetaServiceImpl::create_instance_impl:before_commit");

        fake_now_ms += ResourceManager::kCloudUniqueIdGracePeriodMs;
    }
}

} // namespace doris::cloud
