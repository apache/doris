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
#include <brpc/server.h>
#include <brpc/stream.h>
#include <butil/logging.h>
#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/Status_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <gen_cpp/types.pb.h>
#include <gflags/gflags.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "exec/sink/load_stream_stub.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/descriptor_helper.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "service/internal_service.h"
#include "storage/olap_define.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet_info.h"
#include "storage/txn/txn_manager.h"
#include "testutil/test_config.h"
#include "util/brpc_client_cache.h"
#include "util/debug/leakcheck_disabler.h"

using namespace brpc;

namespace doris {

static const uint32_t MAX_PATH_LEN = 1024;
static StorageEngine* engine_ref = nullptr;
static const std::string zTestDir = "./data_test/data/load_stream_mgr_test";

const int64_t NORMAL_TABLET_ID = 10000;
const int64_t ABNORMAL_TABLET_ID = 40000;
const int64_t NORMAL_INDEX_ID = 50000;
const int64_t ABNORMAL_INDEX_ID = 60000;
const int64_t NORMAL_PARTITION_ID = 50000;
const int64_t SCHEMA_HASH = 90000;
const uint32_t NORMAL_SENDER_ID = 0;
const uint32_t ABNORMAL_SENDER_ID = 10000;
const int64_t NORMAL_TXN_ID = 600001;
const UniqueId NORMAL_LOAD_ID(1, 1);
const UniqueId ABNORMAL_LOAD_ID(1, 0);
std::string NORMAL_STRING("normal");
std::string ABNORMAL_STRING("abnormal");

void construct_schema(OlapTableSchemaParam* schema) {
    // construct schema
    TOlapTableSchemaParam tschema;
    tschema.db_id = 1;
    tschema.table_id = 2;
    tschema.version = 0;

    // descriptor
    {
        TDescriptorTableBuilder dtb;
        {
            TTupleDescriptorBuilder tuple_builder;

            tuple_builder.add_slot(TSlotDescriptorBuilder()
                                           .type(TYPE_INT)
                                           .column_name("c1")
                                           .column_pos(1)
                                           .build());
            tuple_builder.add_slot(TSlotDescriptorBuilder()
                                           .type(TYPE_BIGINT)
                                           .column_name("c2")
                                           .column_pos(2)
                                           .build());
            tuple_builder.add_slot(TSlotDescriptorBuilder()
                                           .string_type(10)
                                           .column_name("c3")
                                           .column_pos(3)
                                           .build());

            tuple_builder.build(&dtb);
        }
        {
            TTupleDescriptorBuilder tuple_builder;

            tuple_builder.add_slot(TSlotDescriptorBuilder()
                                           .type(TYPE_INT)
                                           .column_name("c1")
                                           .column_pos(1)
                                           .build());
            tuple_builder.add_slot(TSlotDescriptorBuilder()
                                           .type(TYPE_BIGINT)
                                           .column_name("c2")
                                           .column_pos(2)
                                           .build());
            tuple_builder.add_slot(TSlotDescriptorBuilder()
                                           .string_type(20)
                                           .column_name("c3")
                                           .column_pos(3)
                                           .build());

            tuple_builder.build(&dtb);
        }

        auto desc_tbl = dtb.desc_tbl();
        tschema.slot_descs = desc_tbl.slotDescriptors;
        tschema.tuple_desc = desc_tbl.tupleDescriptors[0];
    }
    // index
    tschema.indexes.resize(2);
    tschema.indexes[0].id = NORMAL_INDEX_ID;
    tschema.indexes[0].columns = {"c1", "c2", "c3"};

    tschema.indexes[1].id = NORMAL_INDEX_ID + 1;
    tschema.indexes[1].columns = {"c1", "c2", "c3"};

    static_cast<void>(schema->init(tschema));
}

// copied from delta_writer_test.cpp
static void create_tablet_request(int64_t tablet_id, int32_t schema_hash,
                                  TCreateTabletReq* request) {
    request->tablet_id = tablet_id;
    request->partition_id = 30001;
    request->__set_version(1);
    request->tablet_schema.schema_hash = schema_hash;
    request->tablet_schema.short_key_column_count = 6;
    request->tablet_schema.keys_type = TKeysType::AGG_KEYS;
    request->tablet_schema.storage_type = TStorageType::COLUMN;
    request->__set_storage_format(TStorageFormat::V2);

    TColumn k1;

    k1.__set_is_key(true);
    k1.column_type.type = TPrimitiveType::TINYINT;
    request->tablet_schema.columns.push_back(k1);

    TColumn k2;
    k2.column_name = "k2";
    k2.__set_is_key(true);
    k2.column_type.type = TPrimitiveType::SMALLINT;
    request->tablet_schema.columns.push_back(k2);

    TColumn k3;
    k3.column_name = "k3";
    k3.__set_is_key(true);
    k3.column_type.type = TPrimitiveType::INT;
    request->tablet_schema.columns.push_back(k3);

    TColumn k4;
    k4.column_name = "k4";
    k4.__set_is_key(true);
    k4.column_type.type = TPrimitiveType::BIGINT;
    request->tablet_schema.columns.push_back(k4);

    TColumn k5;
    k5.column_name = "k5";
    k5.__set_is_key(true);
    k5.column_type.type = TPrimitiveType::LARGEINT;
    request->tablet_schema.columns.push_back(k5);

    TColumn k6;
    k6.column_name = "k6";
    k6.__set_is_key(true);
    k6.column_type.type = TPrimitiveType::DATE;
    request->tablet_schema.columns.push_back(k6);

    TColumn k7;
    k7.column_name = "k7";
    k7.__set_is_key(true);
    k7.column_type.type = TPrimitiveType::DATETIME;
    request->tablet_schema.columns.push_back(k7);

    TColumn k8;
    k8.column_name = "k8";
    k8.__set_is_key(true);
    k8.column_type.type = TPrimitiveType::CHAR;
    k8.column_type.__set_len(4);
    request->tablet_schema.columns.push_back(k8);

    TColumn k9;
    k9.column_name = "k9";
    k9.__set_is_key(true);
    k9.column_type.type = TPrimitiveType::VARCHAR;
    k9.column_type.__set_len(65);
    request->tablet_schema.columns.push_back(k9);

    TColumn k10;
    k10.column_name = "k10";
    k10.__set_is_key(true);
    k10.column_type.type = TPrimitiveType::DECIMALV2;
    k10.column_type.__set_precision(6);
    k10.column_type.__set_scale(3);
    request->tablet_schema.columns.push_back(k10);

    TColumn k11;
    k11.column_name = "k11";
    k11.__set_is_key(true);
    k11.column_type.type = TPrimitiveType::DATEV2;
    request->tablet_schema.columns.push_back(k11);

    TColumn v1;
    v1.column_name = "v1";
    v1.__set_is_key(false);
    v1.column_type.type = TPrimitiveType::TINYINT;
    v1.__set_aggregation_type(TAggregationType::SUM);
    request->tablet_schema.columns.push_back(v1);

    TColumn v2;
    v2.column_name = "v2";
    v2.__set_is_key(false);
    v2.column_type.type = TPrimitiveType::SMALLINT;
    v2.__set_aggregation_type(TAggregationType::SUM);
    request->tablet_schema.columns.push_back(v2);

    TColumn v3;
    v3.column_name = "v3";
    v3.__set_is_key(false);
    v3.column_type.type = TPrimitiveType::INT;
    v3.__set_aggregation_type(TAggregationType::SUM);
    request->tablet_schema.columns.push_back(v3);

    TColumn v4;
    v4.column_name = "v4";
    v4.__set_is_key(false);
    v4.column_type.type = TPrimitiveType::BIGINT;
    v4.__set_aggregation_type(TAggregationType::SUM);
    request->tablet_schema.columns.push_back(v4);

    TColumn v5;
    v5.column_name = "v5";
    v5.__set_is_key(false);
    v5.column_type.type = TPrimitiveType::LARGEINT;
    v5.__set_aggregation_type(TAggregationType::SUM);
    request->tablet_schema.columns.push_back(v5);

    TColumn v6;
    v6.column_name = "v6";
    v6.__set_is_key(false);
    v6.column_type.type = TPrimitiveType::DATE;
    v6.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v6);

    TColumn v7;
    v7.column_name = "v7";
    v7.__set_is_key(false);
    v7.column_type.type = TPrimitiveType::DATETIME;
    v7.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v7);

    TColumn v8;
    v8.column_name = "v8";
    v8.__set_is_key(false);
    v8.column_type.type = TPrimitiveType::CHAR;
    v8.column_type.__set_len(4);
    v8.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v8);

    TColumn v9;
    v9.column_name = "v9";
    v9.__set_is_key(false);
    v9.column_type.type = TPrimitiveType::VARCHAR;
    v9.column_type.__set_len(65);
    v9.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v9);

    TColumn v10;
    v10.column_name = "v10";
    v10.__set_is_key(false);
    v10.column_type.type = TPrimitiveType::DECIMALV2;
    v10.column_type.__set_precision(6);
    v10.column_type.__set_scale(3);
    v10.__set_aggregation_type(TAggregationType::SUM);
    request->tablet_schema.columns.push_back(v10);

    TColumn v11;
    v11.column_name = "v11";
    v11.__set_is_key(false);
    v11.column_type.type = TPrimitiveType::DATEV2;
    v11.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v11);
}

struct ResponseStat {
    std::atomic<int32_t> num;
    std::vector<int64_t> success_tablet_ids;
    std::vector<int64_t> failed_tablet_ids;
};
bthread::Mutex g_stat_lock;
static ResponseStat g_response_stat;

void reset_response_stat() {
    std::lock_guard lock_guard(g_stat_lock);
    g_response_stat.num = 0;
    g_response_stat.success_tablet_ids.clear();
    g_response_stat.failed_tablet_ids.clear();
}

class LoadStreamMgrTest : public testing::Test {
public:
    class Handler : public brpc::StreamInputHandler {
    public:
        int on_received_messages(StreamId id, butil::IOBuf* const messages[],
                                 size_t size) override {
            for (size_t i = 0; i < size; i++) {
                PLoadStreamResponse response;
                butil::IOBufAsZeroCopyInputStream wrapper(*messages[i]);
                response.ParseFromZeroCopyStream(&wrapper);
                LOG(INFO) << "response " << response.DebugString();
                std::lock_guard lock_guard(g_stat_lock);
                for (auto& id : response.success_tablet_ids()) {
                    g_response_stat.success_tablet_ids.push_back(id);
                }
                for (auto& tablet : response.failed_tablets()) {
                    g_response_stat.failed_tablet_ids.push_back(tablet.id());
                }
                g_response_stat.num++;
            }

            return 0;
        }
        void on_idle_timeout(StreamId id) override { std::cerr << "on_idle_timeout" << std::endl; }
        void on_closed(StreamId id) override { std::cerr << "on_closed" << std::endl; }
    };

    class StreamService : public PBackendService {
    public:
        StreamService(LoadStreamMgr* load_stream_mgr)
                : _sd(brpc::INVALID_STREAM_ID), _load_stream_mgr(load_stream_mgr) {}
        virtual ~StreamService() { brpc::StreamClose(_sd); };
        virtual void open_load_stream(google::protobuf::RpcController* controller,
                                      const POpenLoadStreamRequest* request,
                                      POpenLoadStreamResponse* response,
                                      google::protobuf::Closure* done) {
            brpc::ClosureGuard done_guard(done);
            std::unique_ptr<PStatus> status = std::make_unique<PStatus>();
            brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
            brpc::StreamOptions stream_options;

            for (const auto& req : request->tablets()) {
                TabletManager* tablet_mgr = engine_ref->tablet_manager();
                TabletSharedPtr tablet = tablet_mgr->get_tablet(req.tablet_id());
                if (tablet == nullptr) {
                    cntl->SetFailed("Tablet not found");
                    status->set_status_code(TStatusCode::NOT_FOUND);
                    response->set_allocated_status(status.get());
                    static_cast<void>(response->release_status());
                    return;
                }
                auto resp = response->add_tablet_schemas();
                resp->set_index_id(req.index_id());
                resp->set_enable_unique_key_merge_on_write(
                        tablet->enable_unique_key_merge_on_write());
                tablet->tablet_schema()->to_schema_pb(resp->mutable_tablet_schema());
            }

            LoadStream* load_stream = nullptr;
            LOG(INFO) << "total streams: " << request->total_streams();
            EXPECT_GE(request->total_streams(), 0);
            auto st = _load_stream_mgr->open_load_stream(request, load_stream);
            if (!st.ok()) {
                st.to_protobuf(response->mutable_status());
                cntl->SetFailed(st.to_string());
                return;
            }

            stream_options.handler = load_stream;

            StreamId streamid = brpc::INVALID_STREAM_ID;
            if (brpc::StreamAccept(&streamid, *cntl, &stream_options) != 0) {
                load_stream->on_accept_failed(request->src_id());
                cntl->SetFailed("Fail to accept stream");
                status->set_status_code(TStatusCode::CANCELLED);
                response->set_allocated_status(status.get());
                static_cast<void>(response->release_status());
                return;
            }

            status->set_status_code(TStatusCode::OK);
            response->set_allocated_status(status.get());
            static_cast<void>(response->release_status());
        }

    private:
        Handler _receiver;
        brpc::StreamId _sd;
        LoadStreamMgr* _load_stream_mgr = nullptr;
    };

    class MockSinkClient {
    public:
        MockSinkClient() = default;
        ~MockSinkClient() { disconnect(); }

        class MockClosure : public google::protobuf::Closure {
        public:
            MockClosure(std::function<void()> cb) : _cb(cb) {}
            void Run() override {
                _cb();
                delete this;
            }

        private:
            std::function<void()> _cb;
        };

        Status connect_stream(int64_t sender_id = NORMAL_SENDER_ID, int total_streams = 1) {
            brpc::Channel channel;
            std::cerr << "connect_stream" << std::endl;
            // Initialize the channel, NULL means using default options.
            brpc::ChannelOptions options;
            options.protocol = brpc::PROTOCOL_BAIDU_STD;
            options.connection_type = "single";
            options.timeout_ms = 10000 /*milliseconds*/;
            options.max_retry = 3;
            CHECK_EQ(0, channel.Init(_server_addr, nullptr));

            // Normally, you should not call a Channel directly, but instead construct
            // a stub Service wrapping it. stub can be shared by all threads as well.
            PBackendService_Stub stub(&channel);

            _stream_options.handler = &_handler;
            if (brpc::StreamCreate(&_stream, _cntl, &_stream_options) != 0) {
                LOG(ERROR) << "Fail to create stream";
                return Status::InternalError("Fail to create stream");
            }

            POpenLoadStreamRequest request;
            POpenLoadStreamResponse response;
            PUniqueId id;
            id.set_hi(1);
            id.set_lo(1);

            auto param = std::make_shared<OlapTableSchemaParam>();
            construct_schema(param.get());
            *request.mutable_schema() = *param->to_protobuf();
            *request.mutable_load_id() = id;
            request.set_txn_id(NORMAL_TXN_ID);
            request.set_src_id(sender_id);
            request.set_total_streams(total_streams);
            auto ptablet = request.add_tablets();
            ptablet->set_tablet_id(NORMAL_TABLET_ID);
            ptablet->set_index_id(NORMAL_INDEX_ID);
            stub.open_load_stream(&_cntl, &request, &response, nullptr);
            if (_cntl.Failed()) {
                std::cerr << "open_load_stream failed" << std::endl;
                LOG(ERROR) << "Fail to open load stream " << _cntl.ErrorText();
                brpc::StreamClose(_stream);
                _stream = brpc::INVALID_STREAM_ID;
                return Status::InternalError("Fail to open load stream");
            }

            return Status::OK();
        }

        void disconnect() {
            if (_stream == brpc::INVALID_STREAM_ID) {
                return;
            }
            std::cerr << "disconnect" << std::endl;
            CHECK_EQ(0, brpc::StreamClose(_stream));
            _stream = brpc::INVALID_STREAM_ID;
        }

        Status send(butil::IOBuf* buf) {
            int ret = brpc::StreamWrite(_stream, *buf);
            if (ret != 0) {
                LOG(ERROR) << "Fail to write stream";
                return Status::InternalError("Fail to write stream");
            }
            LOG(INFO) << "sent by stream successfully" << std::endl;
            return Status::OK();
        }

        Status close() { return Status::OK(); }

    private:
        brpc::StreamId _stream = brpc::INVALID_STREAM_ID;
        brpc::Controller _cntl;
        brpc::StreamOptions _stream_options;
        Handler _handler;
    };

    LoadStreamMgrTest()
            : _heavy_work_pool(4, 32, "load_stream_test_heavy"),
              _light_work_pool(4, 32, "load_stream_test_light") {}

    void close_load(MockSinkClient& client, const std::vector<PTabletID>& tablets_to_commit = {},
                    uint32_t sender_id = NORMAL_SENDER_ID, int num_incremental_streams = 0) {
        butil::IOBuf append_buf;
        PStreamHeader header;
        header.mutable_load_id()->set_hi(1);
        header.mutable_load_id()->set_lo(1);
        header.set_opcode(PStreamHeader::CLOSE_LOAD);
        header.set_src_id(sender_id);
        if (num_incremental_streams > 0) {
            header.set_num_incremental_streams(num_incremental_streams);
        }
        for (const auto& tablet : tablets_to_commit) {
            *header.add_tablets() = tablet;
        }
        size_t hdr_len = header.ByteSizeLong();
        append_buf.append((char*)&hdr_len, sizeof(size_t));
        append_buf.append(header.SerializeAsString());
        static_cast<void>(client.send(&append_buf));
    }

    void write_one_tablet(MockSinkClient& client, UniqueId load_id, uint32_t sender_id,
                          int64_t index_id, int64_t tablet_id, uint32_t segid, uint64_t offset,
                          std::string& data, bool segment_eos) {
        // append data
        butil::IOBuf append_buf;
        PStreamHeader header;
        header.set_opcode(PStreamHeader::APPEND_DATA);
        header.mutable_load_id()->set_hi(load_id.hi);
        header.mutable_load_id()->set_lo(load_id.lo);
        header.set_index_id(index_id);
        header.set_tablet_id(tablet_id);
        header.set_segment_id(segid);
        header.set_segment_eos(segment_eos);
        header.set_src_id(sender_id);
        header.set_partition_id(NORMAL_PARTITION_ID);
        header.set_offset(offset);
        size_t hdr_len = header.ByteSizeLong();
        append_buf.append((char*)&hdr_len, sizeof(size_t));
        append_buf.append(header.SerializeAsString());
        size_t data_len = data.length();
        append_buf.append((char*)&data_len, sizeof(size_t));
        append_buf.append(data);
        LOG(INFO) << "send " << header.DebugString() << data;
        static_cast<void>(client.send(&append_buf));
    }

    void write_normal(MockSinkClient& client) {
        write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID,
                         NORMAL_TABLET_ID, 0, 0, NORMAL_STRING, true);
    }

    void write_abnormal_load(MockSinkClient& client) {
        write_one_tablet(client, ABNORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID,
                         NORMAL_TABLET_ID, 0, 0, ABNORMAL_STRING, true);
    }

    void write_abnormal_index(MockSinkClient& client) {
        write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, ABNORMAL_INDEX_ID,
                         NORMAL_TABLET_ID, 0, 0, ABNORMAL_STRING, true);
    }

    void write_abnormal_sender(MockSinkClient& client) {
        write_one_tablet(client, NORMAL_LOAD_ID, ABNORMAL_SENDER_ID, NORMAL_INDEX_ID,
                         NORMAL_TABLET_ID, 0, 0, ABNORMAL_STRING, true);
    }

    void write_abnormal_tablet(MockSinkClient& client) {
        write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID,
                         ABNORMAL_TABLET_ID, 0, 0, ABNORMAL_STRING, true);
    }

    void wait_for_ack(int32_t num) {
        for (int i = 0; i < 1000 && g_response_stat.num < num; i++) {
            LOG(INFO) << "waiting ack, current " << g_response_stat.num << ", expected " << num;
            bthread_usleep(1000);
        }
    }

    void wait_for_close() {
        for (int i = 0; i < 3000 && _load_stream_mgr->get_load_stream_num() != 0; i++) {
            bthread_usleep(1000);
        }
    }

    void SetUp() override {
        _server = new brpc::Server();
        srand(time(nullptr));
        char buffer[MAX_PATH_LEN];
        EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        test::set_config(config::storage_root_path, std::string(buffer) + "/data_test");

        auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;

        std::vector<StorePath> paths;
        paths.emplace_back(config::storage_root_path, -1);

        doris::EngineOptions options;
        options.store_paths = paths;
        auto engine = std::make_unique<StorageEngine>(options);
        engine_ref = engine.get();
        Status s = engine->open();
        EXPECT_TRUE(s.ok()) << s;
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        EXPECT_TRUE(io::global_local_filesystem()->create_directory(zTestDir).ok());

        _load_stream_mgr = std::make_unique<LoadStreamMgr>(4);
        _load_stream_mgr->set_heavy_work_pool(&_heavy_work_pool);
        _stream_service = new StreamService(_load_stream_mgr.get());
        CHECK_EQ(0, _server->AddService(_stream_service, brpc::SERVER_OWNS_SERVICE));
        brpc::ServerOptions server_options;
        server_options.idle_timeout_sec = 300;
        {
            debug::ScopedLeakCheckDisabler disable_lsan;
            // Port 0 lets the OS pick a free port. A fixed one fails to bind whenever another
            // process, such as a second test process, is listening on it, and the CHECK then
            // aborts the whole test binary.
            CHECK_EQ(0, _server->Start("127.0.0.1:0", &server_options));
        }
        _server_addr = _server->listen_address();

        for (int i = 0; i < 3; i++) {
            TCreateTabletReq request;
            create_tablet_request(NORMAL_TABLET_ID + i, SCHEMA_HASH, &request);
            auto profile = std::make_unique<RuntimeProfile>("test");
            Status res = engine_ref->create_tablet(request, profile.get());
            EXPECT_EQ(Status::OK(), res);
        }
    }

    void TearDown() override {
        _server->Stop(0);
        CHECK_EQ(0, _server->Join());
        SAFE_DELETE(_server);
        if (_load_stream_mgr != nullptr) {
            _load_stream_mgr->clear_heavy_work_pool(&_heavy_work_pool);
            _load_stream_mgr.reset();
        }
        engine_ref = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
    }

    std::string read_data(int64_t txn_id, int64_t partition_id, int64_t tablet_id, uint32_t segid) {
        auto tablet = engine_ref->tablet_manager()->get_tablet(tablet_id);
        std::map<TabletInfo, RowsetSharedPtr> tablet_related_rs;
        engine_ref->txn_manager()->get_txn_related_tablets(txn_id, partition_id,
                                                           &tablet_related_rs);
        LOG(INFO) << "get txn related tablet, txn_id=" << txn_id << ", tablet_id=" << tablet_id
                  << "partition_id=" << partition_id;
        for (auto& [tablet, rowset] : tablet_related_rs) {
            if (tablet.tablet_id != tablet_id || rowset == nullptr) {
                continue;
            }

            auto path = local_segment_path(rowset->tablet_path(), rowset->rowset_id().to_string(),
                                           segid);
            LOG(INFO) << "read data from " << path;
            std::ifstream inputFile(path, std::ios::binary);
            inputFile.seekg(0, std::ios::end);
            std::streampos file_size = inputFile.tellg();
            inputFile.seekg(0, std::ios::beg);

            // Read the file contents
            std::unique_ptr<char[]> buffer = std::make_unique<char[]>(file_size);
            inputFile.read(buffer.get(), file_size);
            return std::string(buffer.get(), file_size);
        }
        return std::string();
    }

    POpenLoadStreamRequest make_open_request(const UniqueId& load_id,
                                             int64_t sender_id = NORMAL_SENDER_ID,
                                             int total_streams = 1) {
        POpenLoadStreamRequest req;
        auto param = std::make_shared<OlapTableSchemaParam>();
        construct_schema(param.get());
        *req.mutable_schema() = *param->to_protobuf();
        req.mutable_load_id()->set_hi(load_id.hi);
        req.mutable_load_id()->set_lo(load_id.lo);
        req.set_txn_id(NORMAL_TXN_ID);
        req.set_src_id(sender_id);
        req.set_total_streams(total_streams);
        auto* ptablet = req.add_tablets();
        ptablet->set_tablet_id(NORMAL_TABLET_ID);
        ptablet->set_index_id(NORMAL_INDEX_ID);
        return req;
    }

    struct HeavyPoolGate {
        std::mutex mu;
        std::condition_variable cv;
        int ready = 0;
        int offered = 0;
        int finished = 0;
        bool release = false;

        ~HeavyPoolGate() {
            release_all();
            EXPECT_TRUE(wait_all_finished(std::chrono::seconds(30)));
        }

        bool offer_worker(FifoThreadPool& pool, std::function<void()> after_release = {}) {
            bool ok = pool.try_offer([this, fn = std::move(after_release)]() {
                {
                    std::unique_lock<std::mutex> lock(mu);
                    ++ready;
                    cv.notify_all();
                    cv.wait(lock, [this] { return release; });
                }
                if (fn) {
                    fn();
                }
                {
                    std::lock_guard<std::mutex> lock(mu);
                    ++finished;
                    // Notify under mu so wait_all_finished() cannot return and destroy cv first.
                    cv.notify_all();
                }
            });
            if (ok) {
                std::lock_guard<std::mutex> lock(mu);
                ++offered;
            }
            return ok;
        }

        bool wait_all_ready(int expected, std::chrono::seconds timeout = std::chrono::seconds(10)) {
            std::unique_lock<std::mutex> lock(mu);
            return cv.wait_for(lock, timeout, [&] { return ready == expected; });
        }

        void release_all() {
            std::lock_guard<std::mutex> lock(mu);
            release = true;
            cv.notify_all();
        }

        bool wait_all_finished(std::chrono::seconds timeout = std::chrono::seconds(30)) {
            std::unique_lock<std::mutex> lock(mu);
            return cv.wait_for(lock, timeout, [this] { return finished == offered; });
        }
    };

    struct StreamCleanupGuard {
        LoadStreamMgr* mgr = nullptr;
        std::vector<std::pair<LoadStream*, int64_t>>* handles = nullptr;
        ~StreamCleanupGuard() {
            if (mgr == nullptr) {
                return;
            }
            if (handles != nullptr) {
                for (auto& [ls, src_id] : *handles) {
                    if (ls != nullptr) {
                        ls->on_accept_failed(src_id);
                        ls = nullptr;
                    }
                }
            }
            for (int i = 0; i < 10000 && mgr->get_load_stream_num() != 0; ++i) {
                bthread_usleep(1000);
            }
            EXPECT_EQ(mgr->get_load_stream_num(), 0);
        }
    };

    ExecEnv* _env;
    brpc::Server* _server;
    // Where SetUp() started _server; MockSinkClient connects here.
    static inline butil::EndPoint _server_addr;
    StreamService* _stream_service;

    FifoThreadPool _heavy_work_pool;
    FifoThreadPool _light_work_pool;

    std::unique_ptr<LoadStreamMgr> _load_stream_mgr;
};

// <client, index, bucket>
// one client
TEST_F(LoadStreamMgrTest, one_client_normal) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    write_normal(client);

    reset_response_stat();
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    close_load(client, {tablet}, ABNORMAL_SENDER_ID);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    close_load(client, {tablet});
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.success_tablet_ids[0], NORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_abnormal_load) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();
    write_abnormal_load(client);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    close_load(client);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_abnormal_index) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();
    write_abnormal_index(client);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);

    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(ABNORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_abnormal_sender) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();
    write_abnormal_sender(client);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);

    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);

    // on the final close_load, segment num check will fail
    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 2);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_abnormal_tablet) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();
    write_abnormal_tablet(client);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], ABNORMAL_TABLET_ID);

    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(ABNORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 2);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[1], ABNORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_one_index_one_tablet_single_segment0_zero_bytes) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data;
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     0, data, true);

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    // CLOSE_LOAD
    close_load(client, {tablet}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, close_load_before_recv_eos) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data = "file1 hello world 123 !@#$%^&*()_+";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     data.length(), data, false);

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    // CLOSE_LOAD before EOS
    close_load(client, {tablet});
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);

    // then the late EOS, will not be handled
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     data.length(), data, true);

    // duplicated close, will not be handled
    close_load(client, {tablet});
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);

    auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 0);
    EXPECT_EQ(written_data, "");
}

TEST_F(LoadStreamMgrTest, one_client_one_index_one_tablet_single_segment0) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data = "file1 hello world 123 !@#$%^&*()_+";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     0, data, false);
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     data.length(), data, true);

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    // CLOSE_LOAD
    close_load(client, {tablet}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.success_tablet_ids[0], NORMAL_TABLET_ID);

    auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 0);
    EXPECT_EQ(written_data, data + data);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_one_index_one_tablet_single_segment_without_eos) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data = "file1 hello world 123 !@#$%^&*()_+";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     0, data, false);

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    // CLOSE_LOAD
    close_load(client, {tablet}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_one_index_one_tablet_single_segment1) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data = "file1 hello world 123 !@#$%^&*()_+";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 1,
                     0, data, false);
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 1,
                     data.length(), data, true);

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    // CLOSE_LOAD
    close_load(client, {tablet}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids[0], NORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_one_index_one_tablet_two_segment) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data1 = "file1 hello world 123 !@#$%^&*()_+1";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     0, data1, false);
    std::string empty;
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 0,
                     data1.length(), empty, true);
    std::string data2 = "file1 hello world 123 !@#$%^&*()_+2";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID, NORMAL_TABLET_ID, 1,
                     0, data2, true);

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(2);
    // CLOSE_LOAD
    close_load(client, {tablet}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(client, {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(client, {tablet}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.success_tablet_ids[0], NORMAL_TABLET_ID);

    auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 0);
    EXPECT_EQ(written_data, data1);

    written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 1);
    EXPECT_EQ(written_data, data2);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, one_client_one_index_three_tablet) {
    MockSinkClient client;
    auto st = client.connect_stream();
    EXPECT_TRUE(st.ok());

    reset_response_stat();

    // append data
    butil::IOBuf append_buf;
    PStreamHeader header;
    std::string data1 = "file1 hello world 123 !@#$%^&*()_+1";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID,
                     NORMAL_TABLET_ID + 0, 0, 0, data1, true);
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID,
                     NORMAL_TABLET_ID + 1, 0, 0, data1, true);
    std::string data2 = "file1 hello world 123 !@#$%^&*()_+2";
    write_one_tablet(client, NORMAL_LOAD_ID, NORMAL_SENDER_ID, NORMAL_INDEX_ID,
                     NORMAL_TABLET_ID + 2, 0, 0, data2, true);

    EXPECT_EQ(g_response_stat.num, 0);

    PTabletID tablet1;
    tablet1.set_partition_id(NORMAL_PARTITION_ID);
    tablet1.set_index_id(NORMAL_INDEX_ID);
    tablet1.set_tablet_id(NORMAL_TABLET_ID);
    tablet1.set_num_segments(1);
    PTabletID tablet2 {tablet1};
    tablet2.set_tablet_id(NORMAL_TABLET_ID + 1);
    PTabletID tablet3 {tablet1};
    tablet3.set_tablet_id(NORMAL_TABLET_ID + 2);

    // CLOSE_LOAD
    close_load(client, {tablet1, tablet2, tablet3}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(client, {tablet1, tablet2, tablet3}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(client, {tablet1, tablet2, tablet3}, 0);
    wait_for_ack(3);
    EXPECT_EQ(g_response_stat.num, 3);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 3);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    std::set<int64_t> success_tablet_ids;
    for (auto& id : g_response_stat.success_tablet_ids) {
        success_tablet_ids.insert(id);
    }
    EXPECT_TRUE(success_tablet_ids.count(NORMAL_TABLET_ID));
    EXPECT_TRUE(success_tablet_ids.count(NORMAL_TABLET_ID + 1));
    EXPECT_TRUE(success_tablet_ids.count(NORMAL_TABLET_ID + 2));

    auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 0);
    EXPECT_EQ(written_data, data1);

    written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID + 1, 0);
    EXPECT_EQ(written_data, data1);

    written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID + 2, 0);
    EXPECT_EQ(written_data, data2);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, two_client_one_index_one_tablet_three_segment) {
    MockSinkClient clients[2];

    for (int i = 0; i < 2; i++) {
        auto st = clients[i].connect_stream(NORMAL_SENDER_ID + i, 2);
        EXPECT_TRUE(st.ok());
    }
    reset_response_stat();

    std::vector<std::string> segment_data;
    segment_data.resize(6);
    // each sender three segments
    for (int32_t segid = 2; segid >= 0; segid--) {
        // append data
        for (int i = 0; i < 2; i++) {
            butil::IOBuf append_buf;
            PStreamHeader header;
            std::string data1 =
                    "sender_id=" + std::to_string(i) + ",segid=" + std::to_string(segid);
            write_one_tablet(clients[i], NORMAL_LOAD_ID, NORMAL_SENDER_ID + i, NORMAL_INDEX_ID,
                             NORMAL_TABLET_ID, segid, 0, data1, true);
            segment_data[i * 3 + segid] = data1;
            LOG(INFO) << "segment_data[" << i * 3 + segid << "]" << data1;
        }
    }

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(3);
    // CLOSE_LOAD
    close_load(clients[1], {tablet}, 1);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // duplicated close
    close_load(clients[1], {tablet}, 1);
    wait_for_ack(2);
    // stream closed, no response will be sent
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    close_load(clients[0], {tablet}, 0);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.success_tablet_ids[0], NORMAL_TABLET_ID);

    auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 0);
    size_t sender_pos = written_data.find('=');
    size_t sender_end = written_data.find(',');
    EXPECT_NE(sender_pos, std::string::npos);
    EXPECT_NE(sender_end, std::string::npos);
    auto sender_str = written_data.substr(sender_pos + 1, sender_end - sender_pos);
    LOG(INFO) << "sender_str " << sender_str;
    uint32_t sender_id = std::stoi(sender_str);

    for (int i = 0; i < 3; i++) {
        auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, i);
        EXPECT_EQ(written_data, segment_data[sender_id * 3 + i]);
    }
    sender_id = (sender_id + 1) % 2;
    for (int i = 0; i < 3; i++) {
        auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, i + 3);
        EXPECT_EQ(written_data, segment_data[sender_id * 3 + i]);
    }

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, two_client_one_close_before_the_other_open) {
    MockSinkClient clients[2];

    EXPECT_TRUE(clients[0].connect_stream(NORMAL_SENDER_ID, 2).ok());

    reset_response_stat();

    std::vector<std::string> segment_data;
    segment_data.resize(6);
    for (int32_t segid = 2; segid >= 0; segid--) {
        for (int i = 0; i < 2; i++) {
            std::string data = "sender_id=" + std::to_string(i) + ",segid=" + std::to_string(segid);
            segment_data[i * 3 + segid] = data;
            LOG(INFO) << "segment_data[" << i * 3 + segid << "]" << data;
        }
    }

    for (int32_t segid = 2; segid >= 0; segid--) {
        int i = 0;
        write_one_tablet(clients[i], NORMAL_LOAD_ID, NORMAL_SENDER_ID + i, NORMAL_INDEX_ID,
                         NORMAL_TABLET_ID, segid, 0, segment_data[i * 3 + segid], true);
    }

    EXPECT_EQ(g_response_stat.num, 0);
    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(3);
    // CLOSE_LOAD
    close_load(clients[0], {tablet}, 0);
    wait_for_ack(1);
    EXPECT_EQ(g_response_stat.num, 1);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);

    // sender 0 closed, before open sender 1, load stream should still be open
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    EXPECT_TRUE(clients[1].connect_stream(NORMAL_SENDER_ID + 1, 2).ok());

    for (int32_t segid = 2; segid >= 0; segid--) {
        int i = 1;
        write_one_tablet(clients[i], NORMAL_LOAD_ID, NORMAL_SENDER_ID + i, NORMAL_INDEX_ID,
                         NORMAL_TABLET_ID, segid, 0, segment_data[i * 3 + segid], true);
    }

    close_load(clients[1], {tablet}, 1);
    wait_for_ack(2);
    EXPECT_EQ(g_response_stat.num, 2);
    EXPECT_EQ(g_response_stat.success_tablet_ids.size(), 1);
    EXPECT_EQ(g_response_stat.failed_tablet_ids.size(), 0);
    EXPECT_EQ(g_response_stat.success_tablet_ids[0], NORMAL_TABLET_ID);

    // server will close stream on CLOSE_LOAD
    wait_for_close();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);

    auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, 0);
    size_t sender_pos = written_data.find('=');
    size_t sender_end = written_data.find(',');
    EXPECT_NE(sender_pos, std::string::npos);
    EXPECT_NE(sender_end, std::string::npos);
    auto sender_str = written_data.substr(sender_pos + 1, sender_end - sender_pos);
    LOG(INFO) << "sender_str " << sender_str;
    uint32_t sender_id = std::stoi(sender_str);

    for (int i = 0; i < 3; i++) {
        auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, i);
        EXPECT_EQ(written_data, segment_data[sender_id * 3 + i]);
    }
    sender_id = (sender_id + 1) % 2;
    for (int i = 0; i < 3; i++) {
        auto written_data = read_data(NORMAL_TXN_ID, NORMAL_PARTITION_ID, NORMAL_TABLET_ID, i + 3);
        EXPECT_EQ(written_data, segment_data[sender_id * 3 + i]);
    }
}

// Verify the latch drain prevents stream leaks: 3 distinct senders each
// send one incremental CLOSE_LOAD.  The debug point delays the first 2
// (non-last) streams while the 3rd sets the _all_close_load_received
// latch and drains _eos_sent_stream_ids.  On the FIXED code the delayed
// streams also drain themselves when they resume, so all 3 streams are
// properly closed and LoadStream is cleaned up.
//
// Three distinct MockSinkClient connections are required because a single
// connection shares one source entry; after the first CLOSE_LOAD consumes
// that entry the remaining messages are rejected as "no open stream".
TEST_F(LoadStreamMgrTest, incremental_close_race_orhpans_streams) {
    constexpr int kStreams = 3;
    MockSinkClient clients[kStreams];

    // Open three independent senders; each advertises kStreams so that
    // _total_streams == kStreams and add_source tracks every sender.
    for (int i = 0; i < kStreams; i++) {
        auto st = clients[i].connect_stream(NORMAL_SENDER_ID + i, kStreams);
        ASSERT_TRUE(st.ok());
    }
    reset_response_stat();

    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);

    // Enable the debug point: non-last incremental streams sleep 3s.
    auto debug_point_name = std::string("LoadStream.close_load.delay_incremental_register");
    test::set_config(config::enable_debug_points, true);
    auto* debug_points = DebugPoints::instance();
    debug_points->add(debug_point_name);
    ASSERT_TRUE(debug_points->is_enable(debug_point_name)) << "debug point was not registered!";

    // Send one incremental CLOSE_LOAD from each sender.  The last one
    // makes _close_load_cnt == _total_streams (all_received).
    for (int i = 0; i < kStreams; i++) {
        close_load(clients[i], {tablet}, NORMAL_SENDER_ID + i, 1);
    }

    // At least one EOS response confirms the load ran.
    wait_for_ack(1);
    EXPECT_GE(g_response_stat.num, 1);

    // Let the delayed streams wake up (3s sleep), then wait for them to drain. Poll rather than
    // trust one long sleep: a signal can end it early, and TearDown() must wait until the delayed
    // stream handlers have left the server.
    bthread_usleep(3 * 1000 * 1000);
    for (int i = 0; i < 30000 && _load_stream_mgr->get_load_stream_num() != 0; i++) {
        bthread_usleep(1000);
    }

    // On the fixed code the latch drains all delayed streams, so no
    // orphan remains and LoadStream is properly destroyed.
    auto remaining = _load_stream_mgr->get_load_stream_num();
    EXPECT_EQ(remaining, 0) << "stream leak detected! LoadStream should be cleaned up. "
                            << "remaining=" << remaining;

    debug_points->remove(debug_point_name);
}

TEST_F(LoadStreamMgrTest, abnormal_close_does_not_deadlock_when_heavy_pool_waits_on_lock) {
    constexpr int kHeavyThreads = 4;
    std::vector<POpenLoadStreamRequest> open_reqs;
    open_reqs.reserve(kHeavyThreads);
    for (int i = 0; i < kHeavyThreads; ++i) {
        UniqueId uid(100, i + 1);
        open_reqs.push_back(make_open_request(uid));
    }

    std::vector<Status> open_statuses(kHeavyThreads);
    std::vector<std::pair<LoadStream*, int64_t>> opened_handles(kHeavyThreads,
                                                                {nullptr, NORMAL_SENDER_ID});
    StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};
    HeavyPoolGate gate;

    {
        MockSinkClient victim;
        ASSERT_TRUE(victim.connect_stream(NORMAL_SENDER_ID, 1).ok());
        write_normal(victim);

        for (int i = 0; i < kHeavyThreads; ++i) {
            ASSERT_TRUE(gate.offer_worker(_heavy_work_pool, [&, i]() {
                LoadStream* ls = nullptr;
                open_statuses[i] = _load_stream_mgr->open_load_stream(&open_reqs[i], ls);
                opened_handles[i].first = ls;
            }));
        }

        ASSERT_TRUE(gate.wait_all_ready(kHeavyThreads));
        // ~MockSinkClient() calls disconnect() once, triggering on_closed -> clear_load
        // without CLOSE_LOAD.
    }

    for (int i = 0; i < 10000 && (_heavy_work_pool.get_queue_size() != 1 ||
                                  _heavy_work_pool.get_active_threads() != kHeavyThreads);
         ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(_heavy_work_pool.get_queue_size(), 1);
    ASSERT_EQ(_heavy_work_pool.get_active_threads(), kHeavyThreads);

    gate.release_all();
    ASSERT_TRUE(gate.wait_all_finished(std::chrono::seconds(15)))
            << "active_threads=" << _heavy_work_pool.get_active_threads() << "/" << kHeavyThreads
            << ", queue_size=" << _heavy_work_pool.get_queue_size();

    for (int i = 0; i < kHeavyThreads; ++i) {
        EXPECT_TRUE(open_statuses[i].ok()) << open_statuses[i];
        EXPECT_NE(opened_handles[i].first, nullptr);
    }

    for (int i = 0; i < 10000 && (_heavy_work_pool.get_queue_size() != 0 ||
                                  _load_stream_mgr->get_load_stream_num() != kHeavyThreads);
         ++i) {
        bthread_usleep(1000);
    }
    EXPECT_EQ(_heavy_work_pool.get_queue_size(), 0);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), kHeavyThreads);

    for (auto& [ls, src_id] : opened_handles) {
        if (ls != nullptr) {
            ls->on_accept_failed(src_id);
            ls = nullptr;
        }
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, reopen_same_load_id_while_closing_rejected) {
    constexpr int kHeavyThreads = 4;
    std::vector<std::pair<LoadStream*, int64_t>> opened_handles;
    StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};
    HeavyPoolGate gate;

    {
        MockSinkClient victim;
        ASSERT_TRUE(victim.connect_stream(NORMAL_SENDER_ID, 1).ok());
        write_normal(victim);

        for (int i = 0; i < kHeavyThreads; ++i) {
            ASSERT_TRUE(gate.offer_worker(_heavy_work_pool));
        }

        ASSERT_TRUE(gate.wait_all_ready(kHeavyThreads));
        // ~MockSinkClient() disconnects once, triggering on_closed -> clear_load(NORMAL_LOAD_ID)
        // which blocks outside _lock while waiting on the flush-wait task in _heavy_work_pool.
    }

    for (int i = 0; i < 10000 && (_heavy_work_pool.get_queue_size() != 1 ||
                                  _heavy_work_pool.get_active_threads() != kHeavyThreads);
         ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(_heavy_work_pool.get_queue_size(), 1);
    ASSERT_EQ(_heavy_work_pool.get_active_threads(), kHeavyThreads);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    auto ids = _load_stream_mgr->get_all_load_stream_ids();
    ASSERT_EQ(ids.size(), 1);
    EXPECT_EQ(ids[0], NORMAL_LOAD_ID.to_string());

    // Duplicate clear_load while NORMAL_LOAD_ID is already in _closing_loads must be a no-op.
    _load_stream_mgr->clear_load(NORMAL_LOAD_ID);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    // Reject at RPC level as well while closing.
    {
        MockSinkClient rejected_client;
        EXPECT_FALSE(rejected_client.connect_stream(NORMAL_SENDER_ID, 1).ok());
    }

    auto reopen_req = make_open_request(NORMAL_LOAD_ID);
    LoadStream* ls = nullptr;
    auto st = _load_stream_mgr->open_load_stream(&reopen_req, ls);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(ls, nullptr);
    EXPECT_NE(st.to_string().find("is closing"), std::string::npos) << st;

    gate.release_all();
    ASSERT_TRUE(gate.wait_all_finished(std::chrono::seconds(15)));

    for (int i = 0; i < 10000 && _load_stream_mgr->get_load_stream_num() != 0; ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    EXPECT_EQ(_heavy_work_pool.get_queue_size(), 0);

    LoadStream* reopened = nullptr;
    auto reopen_st = _load_stream_mgr->open_load_stream(&reopen_req, reopened);
    EXPECT_TRUE(reopen_st.ok()) << reopen_st;
    EXPECT_NE(reopened, nullptr);
    opened_handles.emplace_back(reopened, NORMAL_SENDER_ID);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    reopened->on_accept_failed(NORMAL_SENDER_ID);
    opened_handles.clear();
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, destructor_waits_for_in_flight_clear_load) {
    constexpr int kHeavyThreads = 4;
    std::mutex dtor_mu;
    std::condition_variable dtor_cv;
    bool dtor_started = false;
    bool dtor_finished = false;
    std::thread dtor_thread;
    struct TeardownGuard {
        std::thread& t;
        std::unique_ptr<LoadStreamMgr>& mgr;
        ~TeardownGuard() {
            if (t.joinable()) {
                t.join();
            }
            // Ensure _load_stream_mgr (and any in-flight clear_load) finishes before
            // TearDown() destroys StorageEngine on an early ASSERT failure.
            mgr.reset();
        }
    } teardown_guard {dtor_thread, _load_stream_mgr};

    HeavyPoolGate gate;

    {
        MockSinkClient victim;
        ASSERT_TRUE(victim.connect_stream(NORMAL_SENDER_ID, 1).ok());
        write_normal(victim);

        for (int i = 0; i < kHeavyThreads; ++i) {
            ASSERT_TRUE(gate.offer_worker(_heavy_work_pool));
        }

        ASSERT_TRUE(gate.wait_all_ready(kHeavyThreads));
    }

    for (int i = 0; i < 10000 && (_heavy_work_pool.get_queue_size() != 1 ||
                                  _heavy_work_pool.get_active_threads() != kHeavyThreads);
         ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(_heavy_work_pool.get_queue_size(), 1);
    ASSERT_EQ(_heavy_work_pool.get_active_threads(), kHeavyThreads);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    UniqueId active_uid(200, 1);
    auto active_req = make_open_request(active_uid);
    LoadStream* active_ls = nullptr;
    ASSERT_TRUE(_load_stream_mgr->open_load_stream(&active_req, active_ls).ok());
    ASSERT_NE(active_ls, nullptr);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 2);

    // Capture raw pointer before dtor_thread calls _load_stream_mgr.reset() (which sets the
    // unique_ptr to null before ~LoadStreamMgr() runs). Safe to inspect only while gate blocks
    // victim in _closing_loads so ~LoadStreamMgr() stays parked in _closing_cv.wait_for().
    LoadStreamMgr* raw_mgr = _load_stream_mgr.get();
    dtor_thread = std::thread([&]() {
        {
            std::lock_guard<std::mutex> lock(dtor_mu);
            dtor_started = true;
            dtor_cv.notify_all();
        }
        _load_stream_mgr.reset();
        {
            std::lock_guard<std::mutex> lock(dtor_mu);
            dtor_finished = true;
            dtor_cv.notify_all();
        }
    });

    {
        std::unique_lock<std::mutex> lock(dtor_mu);
        ASSERT_TRUE(dtor_cv.wait_for(lock, std::chrono::seconds(10), [&] { return dtor_started; }));
    }
    auto closing_entered = [&]() {
        std::lock_guard<std::mutex> lock(raw_mgr->_lock);
        return raw_mgr->_is_closing;
    };
    for (int i = 0; i < 10000 && !closing_entered(); ++i) {
        bthread_usleep(1000);
    }
    ASSERT_TRUE(closing_entered());
    EXPECT_EQ(raw_mgr->get_load_stream_num(), 2);

    // New opens while ~LoadStreamMgr() is closing must be rejected cleanly.
    UniqueId rejected_uid(200, 2);
    auto rejected_req = make_open_request(rejected_uid);
    LoadStream* rejected_ls = nullptr;
    Status rejected_st = raw_mgr->open_load_stream(&rejected_req, rejected_ls);
    EXPECT_FALSE(rejected_st.ok());
    EXPECT_EQ(rejected_ls, nullptr);
    EXPECT_NE(rejected_st.to_string().find("manager is closing"), std::string::npos) << rejected_st;

    {
        std::unique_lock<std::mutex> lock(dtor_mu);
        // ~LoadStreamMgr() must remain blocked on _closing_cv while victim's clear_load() is in flight.
        EXPECT_FALSE(dtor_cv.wait_for(lock, std::chrono::milliseconds(100),
                                      [&] { return dtor_finished; }));
    }
    EXPECT_EQ(_heavy_work_pool.get_queue_size(), 1);

    gate.release_all();
    ASSERT_TRUE(gate.wait_all_finished(std::chrono::seconds(15)));

    {
        std::unique_lock<std::mutex> lock(dtor_mu);
        ASSERT_TRUE(
                dtor_cv.wait_for(lock, std::chrono::seconds(15), [&] { return dtor_finished; }));
    }
    dtor_thread.join();
    EXPECT_EQ(_heavy_work_pool.get_queue_size(), 0);
}

TEST_F(LoadStreamMgrTest, clear_heavy_work_pool_drains_and_falls_back_cleanly) {
    auto local_pool = std::make_unique<FifoThreadPool>(2, 16, "test_drain_pool");
    _load_stream_mgr->set_heavy_work_pool(local_pool.get());
    struct PoolRestoreGuard {
        LoadStreamMgr* mgr;
        FifoThreadPool* fallback_pool;
        FifoThreadPool* local;
        ~PoolRestoreGuard() {
            mgr->clear_heavy_work_pool(local);
            mgr->set_heavy_work_pool(fallback_pool);
        }
    } restore_guard {_load_stream_mgr.get(), &_heavy_work_pool, local_pool.get()};
    HeavyPoolGate gate;

    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(gate.offer_worker(*local_pool));
    }
    ASSERT_TRUE(gate.wait_all_ready(2));

    {
        MockSinkClient victim1;
        ASSERT_TRUE(victim1.connect_stream(NORMAL_SENDER_ID, 1).ok());
        write_normal(victim1);
    }

    for (int i = 0; i < 5000 && local_pool->get_queue_size() != 1; ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(local_pool->get_queue_size(), 1);

    gate.release_all();
    _load_stream_mgr->clear_heavy_work_pool(local_pool.get());
    local_pool->drain_and_shutdown();
    local_pool.reset();

    for (int i = 0; i < 5000 && _load_stream_mgr->get_load_stream_num() != 0; ++i) {
        bthread_usleep(1000);
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    EXPECT_TRUE(_load_stream_mgr->get_all_load_stream_ids().empty());

    // After the pool is detached and freed, closing a load stream falls back cleanly
    // to _flush_token->shutdown() without touching the freed pool or hanging.
    {
        MockSinkClient victim2;
        ASSERT_TRUE(victim2.connect_stream(NORMAL_SENDER_ID, 1).ok());
        write_normal(victim2);
    }

    for (int i = 0; i < 5000 && _load_stream_mgr->get_load_stream_num() != 0; ++i) {
        bthread_usleep(1000);
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, open_load_stream_init_failure_cleans_up_without_inserting) {
    POpenLoadStreamRequest req;
    req.mutable_load_id()->set_hi(5001);
    req.mutable_load_id()->set_lo(5002);
    req.set_txn_id(NORMAL_TXN_ID);
    req.set_src_id(NORMAL_SENDER_ID);
    req.set_total_streams(1);
    req.mutable_schema()->set_unique_key_update_mode(UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS);
    req.mutable_schema()->set_auto_increment_column("id");
    req.mutable_schema()->set_auto_increment_column_unique_id(-1);

    LoadStream* out = nullptr;
    Status st = _load_stream_mgr->open_load_stream(&req, out);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(out, nullptr);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    {
        std::lock_guard<std::mutex> lock(_load_stream_mgr->_lock);
        EXPECT_TRUE(_load_stream_mgr->_load_streams_map.empty());
    }

    // Concurrent openers sharing a failing LoadStreamEntry: all observe failure and only the last
    // opener erases the entry from _load_streams_map.
    constexpr int kOpeners = 4;
    req.mutable_load_id()->set_hi(5001);
    req.mutable_load_id()->set_lo(5003);
    std::mutex start_mu;
    std::condition_variable start_cv;
    int ready = 0;
    bool go = false;
    std::vector<Status> statuses(kOpeners);
    std::vector<LoadStream*> outs(kOpeners, nullptr);
    std::vector<std::thread> threads;
    threads.reserve(kOpeners);
    for (int i = 0; i < kOpeners; ++i) {
        threads.emplace_back([&, i]() {
            {
                std::unique_lock<std::mutex> lk(start_mu);
                ++ready;
                start_cv.notify_all();
                start_cv.wait(lk, [&] { return go; });
            }
            POpenLoadStreamRequest thread_req = req;
            thread_req.set_src_id(NORMAL_SENDER_ID + i);
            statuses[i] = _load_stream_mgr->open_load_stream(&thread_req, outs[i]);
        });
    }
    {
        std::unique_lock<std::mutex> lk(start_mu);
        ASSERT_TRUE(
                start_cv.wait_for(lk, std::chrono::seconds(5), [&] { return ready == kOpeners; }));
        go = true;
        start_cv.notify_all();
    }
    for (auto& t : threads) {
        t.join();
    }
    for (int i = 0; i < kOpeners; ++i) {
        EXPECT_FALSE(statuses[i].ok());
        EXPECT_EQ(outs[i], nullptr);
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    {
        std::lock_guard<std::mutex> lock(_load_stream_mgr->_lock);
        EXPECT_TRUE(_load_stream_mgr->_load_streams_map.empty());
    }
}

TEST_F(LoadStreamMgrTest, clear_load_skips_erase_when_incremental_source_added) {
    UniqueId load_id(6001, 6002);
    auto req1 = make_open_request(load_id, NORMAL_SENDER_ID, 0);
    LoadStream* ls1 = nullptr;
    ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req1, ls1).ok());
    ASSERT_NE(ls1, nullptr);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    auto req2 = make_open_request(load_id, NORMAL_SENDER_ID + 1, 0);
    LoadStream* ls2 = nullptr;
    ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req2, ls2).ok());
    EXPECT_EQ(ls2, ls1);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    ls1->on_closed(1);
    // Simulate a stale clear_load racing after the second incremental add_source:
    // clear_load must re-check under _lock and keep the active LoadStream.
    _load_stream_mgr->clear_load(load_id);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

    ls1->on_closed(2);
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, open_during_close_does_not_block_global_lock) {
    std::vector<std::pair<LoadStream*, int64_t>> opened_handles;
    StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};
    HeavyPoolGate gate;

    MockSinkClient client_a;
    ASSERT_TRUE(client_a.connect_stream(NORMAL_SENDER_ID, 1).ok());
    write_normal(client_a);

    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(gate.offer_worker(_heavy_work_pool));
    }
    ASSERT_TRUE(gate.wait_all_ready(4));

    PTabletID tablet;
    tablet.set_partition_id(NORMAL_PARTITION_ID);
    tablet.set_index_id(NORMAL_INDEX_ID);
    tablet.set_tablet_id(NORMAL_TABLET_ID);
    tablet.set_num_segments(1);
    close_load(client_a, {tablet}, NORMAL_SENDER_ID);

    for (int i = 0; i < 5000 && _heavy_work_pool.get_queue_size() != 1; ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(_heavy_work_pool.get_queue_size(), 1);

    // Load A is currently holding LoadStream::_lock inside LoadStream::close() waiting on
    // _heavy_work_pool. Opening another stream for Load A, opening an unrelated Load B, and
    // listing load streams must all complete without blocking on LoadStream::_lock.
    auto req_a_extra = make_open_request(NORMAL_LOAD_ID, NORMAL_SENDER_ID + 1, 1);
    LoadStream* ls_a_extra = nullptr;
    ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req_a_extra, ls_a_extra).ok());
    ASSERT_NE(ls_a_extra, nullptr);
    opened_handles.emplace_back(ls_a_extra, NORMAL_SENDER_ID + 1);

    auto req_b = make_open_request(UniqueId(8001, 1), NORMAL_SENDER_ID, 1);
    LoadStream* ls_b = nullptr;
    ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req_b, ls_b).ok());
    ASSERT_NE(ls_b, nullptr);
    opened_handles.emplace_back(ls_b, NORMAL_SENDER_ID);

    auto ids = _load_stream_mgr->get_all_load_stream_ids();
    EXPECT_EQ(ids.size(), 2);

    gate.release_all();
    ASSERT_TRUE(gate.wait_all_finished(std::chrono::seconds(15)));

    ls_a_extra->on_accept_failed(NORMAL_SENDER_ID + 1);
    ls_b->on_accept_failed(NORMAL_SENDER_ID);
    opened_handles.clear();

    for (int i = 0; i < 5000 && _load_stream_mgr->get_load_stream_num() != 0; ++i) {
        bthread_usleep(1000);
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, stream_accept_failure_rolls_back_and_protects_active_openers) {
    // 1. RPC without StreamCreate fails brpc::StreamAccept and rolls back LoadStream without leak.
    {
        brpc::Channel channel;
        ASSERT_EQ(0, channel.Init(_server_addr, nullptr));
        PBackendService_Stub stub(&channel);

        brpc::Controller cntl;
        auto req = make_open_request(UniqueId(8002, 1), NORMAL_SENDER_ID, 1);
        POpenLoadStreamResponse resp;

        stub.open_load_stream(&cntl, &req, &resp, nullptr);
        EXPECT_TRUE(cntl.Failed());
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    }

    // 2. Active stream lease keeps LoadStream alive while a second opener still holds it.
    //    With total_streams = 2, partial on_accept_failed must neither keep the LoadStream
    //    leaked after the accepted stream closes nor release before the other stream closes.
    // (a) Both open -> stream 1 closes -> stream 2 fails accept.
    {
        std::vector<std::pair<LoadStream*, int64_t>> opened_handles;
        StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};

        auto req1 = make_open_request(UniqueId(8002, 2), 1, 2);
        LoadStream* ls1 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req1, ls1).ok());
        ASSERT_NE(ls1, nullptr);
        opened_handles.emplace_back(ls1, 1);

        auto req2 = make_open_request(UniqueId(8002, 2), 2, 2);
        LoadStream* ls2 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req2, ls2).ok());
        ASSERT_EQ(ls1, ls2);
        opened_handles.emplace_back(ls2, 2);

        ls1->on_closed(1);
        opened_handles[0].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

        ls2->on_accept_failed(2);
        opened_handles[1].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    }

    // (b) Both open -> stream 2 fails accept -> stream 1 closes.
    {
        std::vector<std::pair<LoadStream*, int64_t>> opened_handles;
        StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};

        auto req1 = make_open_request(UniqueId(8002, 3), 1, 2);
        LoadStream* ls1 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req1, ls1).ok());
        ASSERT_NE(ls1, nullptr);
        opened_handles.emplace_back(ls1, 1);

        auto req2 = make_open_request(UniqueId(8002, 3), 2, 2);
        LoadStream* ls2 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req2, ls2).ok());
        ASSERT_EQ(ls1, ls2);
        opened_handles.emplace_back(ls2, 2);

        ls2->on_accept_failed(2);
        opened_handles[1].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

        ls1->on_closed(1);
        opened_handles[0].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    }

    // (c) Stream 1 opens and closes -> stream 2 opens and fails accept.
    {
        std::vector<std::pair<LoadStream*, int64_t>> opened_handles;
        StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};

        auto req1 = make_open_request(UniqueId(8002, 4), 1, 2);
        LoadStream* ls1 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req1, ls1).ok());
        ASSERT_NE(ls1, nullptr);
        opened_handles.emplace_back(ls1, 1);

        ls1->on_closed(1);
        opened_handles[0].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

        auto req2 = make_open_request(UniqueId(8002, 4), 2, 2);
        LoadStream* ls2 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req2, ls2).ok());
        ASSERT_EQ(ls1, ls2);
        opened_handles.emplace_back(ls2, 2);

        ls2->on_accept_failed(2);
        opened_handles[1].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    }

    // (d) Stream 1 opens and fails accept -> must stay alive so stream 2 opening and closing
    //     still sees failed_accept == 1 and releases cleanly (no LoadStream #2 leak).
    {
        std::vector<std::pair<LoadStream*, int64_t>> opened_handles;
        StreamCleanupGuard cleanup {_load_stream_mgr.get(), &opened_handles};

        auto req1 = make_open_request(UniqueId(8002, 5), 1, 2);
        LoadStream* ls1 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req1, ls1).ok());
        ASSERT_NE(ls1, nullptr);
        opened_handles.emplace_back(ls1, 1);

        ls1->on_accept_failed(1);
        opened_handles[0].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 1);

        auto req2 = make_open_request(UniqueId(8002, 5), 2, 2);
        LoadStream* ls2 = nullptr;
        ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req2, ls2).ok());
        ASSERT_EQ(ls2, ls1);
        opened_handles.emplace_back(ls2, 2);

        ls2->on_closed(2);
        opened_handles[1].first = nullptr;
        EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
    }
}

TEST_F(LoadStreamMgrTest, reentrant_cleanup_inside_single_thread_heavy_pool_does_not_deadlock) {
    // Declare synchronization locals before restore_guard so ~PoolRestoreGuard() drains and joins
    // single_pool before these locals go out of scope if cv.wait_for() times out.
    std::mutex mu;
    std::condition_variable cv;
    bool done = false;

    auto single_pool = std::make_unique<FifoThreadPool>(1, 16, "single_heavy");
    _load_stream_mgr->set_heavy_work_pool(single_pool.get());
    struct PoolRestoreGuard {
        LoadStreamMgr* mgr;
        FifoThreadPool* fallback_pool;
        FifoThreadPool* local_pool;
        ~PoolRestoreGuard() {
            mgr->clear_heavy_work_pool(local_pool);
            local_pool->drain_and_shutdown();
            mgr->set_heavy_work_pool(fallback_pool);
        }
    } restore_guard {_load_stream_mgr.get(), &_heavy_work_pool, single_pool.get()};

    MockSinkClient victim;
    ASSERT_TRUE(victim.connect_stream(NORMAL_SENDER_ID, 1).ok());
    write_normal(victim);

    auto req = make_open_request(NORMAL_LOAD_ID, NORMAL_SENDER_ID + 1, 1);
    LoadStream* extra = nullptr;
    ASSERT_TRUE(_load_stream_mgr->open_load_stream(&req, extra).ok());
    ASSERT_NE(extra, nullptr);

    victim.disconnect();
    for (int i = 0; i < 5000 && extra->active_streams() != 1; ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(extra->active_streams(), 1);

    ASSERT_TRUE(single_pool->try_offer([&, extra]() {
        extra->on_accept_failed(NORMAL_SENDER_ID + 1);
        std::lock_guard<std::mutex> lk(mu);
        done = true;
        cv.notify_all();
    }));

    {
        std::unique_lock<std::mutex> lk(mu);
        ASSERT_TRUE(cv.wait_for(lk, std::chrono::seconds(5), [&] { return done; }));
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST_F(LoadStreamMgrTest, dropped_heavy_work_pool_task_unblocks_waiter_via_fallback) {
    auto local_pool = std::make_unique<FifoThreadPool>(1, 16, "drop_pool");
    _load_stream_mgr->set_heavy_work_pool(local_pool.get());
    struct PoolRestoreGuard {
        LoadStreamMgr* mgr;
        FifoThreadPool* fallback_pool;
        FifoThreadPool* local;
        ~PoolRestoreGuard() {
            mgr->clear_heavy_work_pool(local);
            mgr->set_heavy_work_pool(fallback_pool);
        }
    } restore_guard {_load_stream_mgr.get(), &_heavy_work_pool, local_pool.get()};
    HeavyPoolGate gate;

    ASSERT_TRUE(gate.offer_worker(*local_pool));
    ASSERT_TRUE(gate.wait_all_ready(1));

    {
        MockSinkClient victim;
        ASSERT_TRUE(victim.connect_stream(NORMAL_SENDER_ID, 1).ok());
        write_normal(victim);
    }

    for (int i = 0; i < 5000 && local_pool->get_queue_size() != 1; ++i) {
        bthread_usleep(1000);
    }
    ASSERT_EQ(local_pool->get_queue_size(), 1);

    _load_stream_mgr->clear_heavy_work_pool(local_pool.get());
    // Intentionally shutdown without draining so the queued flush-wait task is dropped
    // when local_pool is destroyed, verifying ~CompletionGuard unblocks the waiter.
    local_pool->shutdown();
    gate.release_all();
    ASSERT_TRUE(gate.wait_all_finished(std::chrono::seconds(5)));
    local_pool.reset();

    for (int i = 0; i < 5000 && _load_stream_mgr->get_load_stream_num() != 0; ++i) {
        bthread_usleep(1000);
    }
    EXPECT_EQ(_load_stream_mgr->get_load_stream_num(), 0);
}

TEST(LoadStreamStubOpenTest, failure_paths_close_stream_and_check_response_status) {
    class TestLoadStreamStub : public LoadStreamStub {
    public:
        using LoadStreamStub::LoadStreamStub;
        bool is_closed() const { return _is_closed.load(); }
    };

    class DummyHandler : public brpc::StreamInputHandler {
    public:
        int on_received_messages(StreamId id, butil::IOBuf* const messages[],
                                 size_t size) override {
            return 0;
        }
        void on_idle_timeout(StreamId id) override {}
        void on_closed(StreamId id) override { closed.store(true); }
        std::atomic<bool> closed {false};
    };

    class MockOpenBackendService : public PBackendService {
    public:
        bool set_failed = false;
        DummyHandler handler;
        brpc::StreamId accepted_sid = brpc::INVALID_STREAM_ID;

        void open_load_stream(google::protobuf::RpcController* controller,
                              const POpenLoadStreamRequest* request,
                              POpenLoadStreamResponse* response,
                              google::protobuf::Closure* done) override {
            brpc::ClosureGuard done_guard(done);
            auto* cntl = static_cast<brpc::Controller*>(controller);
            Status st = Status::InternalError("load stream is closing");
            st.to_protobuf(response->mutable_status());
            if (set_failed) {
                cntl->SetFailed(st.to_string());
            } else {
                // Without StreamAccept, brpc automatically fails the RPC with E1003.
                // Accept the stream so cntl->Failed() is false and the client exercises
                // the response.status() check branch.
                brpc::StreamOptions opt;
                opt.handler = &handler;
                brpc::StreamAccept(&accepted_sid, *cntl, &opt);
            }
        }
    };

    auto wait_closed = [](const std::shared_ptr<TestLoadStreamStub>& stub) {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!stub->is_closed() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return stub->is_closed();
    };

    MockOpenBackendService service;
    brpc::Server server;
    ASSERT_EQ(0, server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE));
    brpc::ServerOptions server_options;
    {
        debug::ScopedLeakCheckDisabler disable_lsan;
        ASSERT_EQ(0, server.Start("127.0.0.1:0", &server_options));
    }
    struct ServerStopGuard {
        brpc::Server& s;
        ~ServerStopGuard() {
            s.Stop(0);
            s.Join();
        }
    } server_guard {server};
    int port = server.listen_address().port;

    auto schema = std::make_shared<OlapTableSchemaParam>();
    construct_schema(schema.get());
    auto schema_map = std::make_shared<IndexToTabletSchema>();
    auto mow_map = std::make_shared<IndexToEnableMoW>();
    BrpcClientCache<PBackendService_Stub> client_cache;

    NodeInfo valid_node;
    valid_node.id = 1;
    valid_node.option = 0;
    valid_node.host = "127.0.0.1";
    valid_node.brpc_port = port;

    // 1. Non-incremental total_streams <= 0 closes created stream.
    {
        auto stub = std::make_shared<TestLoadStreamStub>(UniqueId(7001, 1), 1, schema_map, mow_map,
                                                         false);
        Status st =
                stub->open(&client_cache, valid_node, NORMAL_TXN_ID, *schema, {}, 0, 10000, false);
        EXPECT_FALSE(st.ok());
        EXPECT_FALSE(stub->is_open());
        EXPECT_TRUE(wait_closed(stub));
    }

    // 2. get_client returning nullptr closes created stream and records _status.
    {
        NodeInfo invalid_node;
        invalid_node.id = 2;
        invalid_node.option = 0;
        invalid_node.host = "127.0.0.1";
        invalid_node.brpc_port = -1;
        auto stub = std::make_shared<TestLoadStreamStub>(UniqueId(7001, 2), 1, schema_map, mow_map,
                                                         false);
        Status st1 = stub->open(&client_cache, invalid_node, NORMAL_TXN_ID, *schema, {}, 1, 10000,
                                false);
        EXPECT_FALSE(st1.ok());
        EXPECT_FALSE(stub->is_open());
        EXPECT_TRUE(wait_closed(stub));
        Status st2 = stub->open(&client_cache, invalid_node, NORMAL_TXN_ID, *schema, {}, 1, 10000,
                                false);
        EXPECT_FALSE(st2.ok());
    }

    // 3. Old-server response.status-only error (no cntl->SetFailed).
    {
        service.set_failed = false;
        auto stub = std::make_shared<TestLoadStreamStub>(UniqueId(7001, 3), 1, schema_map, mow_map,
                                                         false);
        Status st =
                stub->open(&client_cache, valid_node, NORMAL_TXN_ID, *schema, {}, 1, 10000, false);
        EXPECT_FALSE(st.ok());
        EXPECT_NE(st.to_string().find("is closing"), std::string::npos) << st;
        EXPECT_FALSE(stub->is_open());
        EXPECT_TRUE(wait_closed(stub));
        if (service.accepted_sid != brpc::INVALID_STREAM_ID) {
            brpc::StreamClose(service.accepted_sid);
            auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!service.handler.closed.load() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            EXPECT_TRUE(service.handler.closed.load());
        }
    }

    // 4. New-server cntl->SetFailed error.
    {
        service.set_failed = true;
        auto stub = std::make_shared<TestLoadStreamStub>(UniqueId(7001, 4), 1, schema_map, mow_map,
                                                         false);
        Status st =
                stub->open(&client_cache, valid_node, NORMAL_TXN_ID, *schema, {}, 1, 10000, false);
        EXPECT_FALSE(st.ok());
        EXPECT_FALSE(stub->is_open());
        EXPECT_TRUE(wait_closed(stub));
    }
}

} // namespace doris
