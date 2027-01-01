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

#include "service/arrow_flight/flight_sql_service.h"

#include <absl/strings/str_split.h>
#include <arrow/status.h>
#include <glog/logging.h>
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>

#include <charconv>
#include <cstdint>
#include <memory>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "arrow/flight/sql/server.h"
#include "common/config.h"
#include "format/arrow/arrow_utils.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "service/arrow_flight/arrow_flight_batch_reader.h"
#include "service/arrow_flight/flight_sql_info.h"
#include "service/backend_options.h"
#include "util/time.h"
#include "util/uid_util.h"
#include "util/url_coding.h"

namespace doris::flight {

namespace {
constexpr int kSignedFieldCount = 9;
constexpr int64_t kClockSkewMs = 30000;
constexpr std::string_view kKeyDomain = "doris/flight-ticket/key/v1";
// Include the terminating NUL in the authenticated prefix, matching the FE signer.
constexpr char kPayloadDomain[] = "doris/flight-ticket/payload/v1";

arrow::Status invalid_signature() {
    // Do not disclose which cluster or token IDs the BE recognizes.
    return arrow::Status::Invalid("Invalid Flight ticket signature");
}

Status hmac_sha256(std::string_view key, std::string_view message, std::string* result) {
    unsigned char digest[SHA256_DIGEST_LENGTH];
    unsigned int length = 0;
    // Fail closed if OpenSSL cannot produce a complete digest.
    if (HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
             reinterpret_cast<const unsigned char*>(message.data()), message.size(), digest,
             &length) == nullptr ||
        length != SHA256_DIGEST_LENGTH) {
        return Status::InternalError("Flight ticket HMAC failed");
    }
    result->assign(reinterpret_cast<const char*>(digest), length);
    return Status::OK();
}

bool parse_number(const std::string& text, auto* value) {
    auto parsed = std::from_chars(text.data(), text.data() + text.size(), *value);
    return parsed.ec == std::errc() && parsed.ptr == text.data() + text.size();
}

arrow::Status verify_flight_ticket(const std::string& ticket,
                                   const std::vector<std::string>& fields,
                                   const ClusterInfo& cluster, int64_t now_ms) {
    // queryId & host & port & v1 & clusterId & tokenId & issued & expires & MAC
    if (fields.size() != kSignedFieldCount) {
        return arrow::Status::Invalid("Malformed Flight ticket");
    }
    if (fields[3] != "v1") {
        return arrow::Status::Invalid("Unsupported Flight ticket version");
    }
    int32_t cluster_id = 0;
    int64_t issued = 0;
    int64_t expires = 0;
    if (fields[5].empty() || fields[8].empty() || !parse_number(fields[4], &cluster_id) ||
        !parse_number(fields[6], &issued) || !parse_number(fields[7], &expires)) {
        return arrow::Status::Invalid("Malformed Flight ticket");
    }
    // Rotation may have changed the active token since the FE issued this ticket.
    auto token = cluster.get_token(fields[5]);
    if (!token || token->empty()) {
        LOG_EVERY_T(WARNING, 60) << "Flight ticket verification failed: unknown_token_id";
        return invalid_signature();
    }

    // Cover the exact original bytes, including the token ID. Only the final MAC is excluded.
    std::string message(kPayloadDomain, sizeof(kPayloadDomain));
    message.append(ticket, 0, ticket.rfind('&'));
    std::string key;
    RETURN_ARROW_STATUS_IF_ERROR(hmac_sha256(*token, kKeyDomain, &key));
    std::string digest;
    RETURN_ARROW_STATUS_IF_ERROR(hmac_sha256(key, message, &digest));
    std::string expected;
    base64_encode(digest, &expected);
    if (fields[8].size() != expected.size() ||
        CRYPTO_memcmp(fields[8].data(), expected.data(), expected.size()) != 0) {
        return invalid_signature();
    }
    if (cluster_id != cluster.cluster_id) {
        LOG_EVERY_T(WARNING, 60) << "Flight ticket verification failed: cluster_id_mismatch";
        return invalid_signature();
    }

    // Report time errors only for authenticated tickets from this cluster.
    if (issued < 0 || expires <= issued) {
        return arrow::Status::Invalid("Malformed Flight ticket");
    }
    if (issued > now_ms && issued - now_ms > kClockSkewMs) {
        return arrow::Status::Invalid("Flight ticket is not yet valid");
    }
    if (now_ms > expires && now_ms - expires > kClockSkewMs) {
        return arrow::Status::Invalid("Flight ticket has expired");
    }
    return arrow::Status::OK();
}
} // namespace

arrow::Result<std::shared_ptr<QueryStatement>> FlightSqlServer::decode_ticket(
        const std::string& ticket, const ClusterInfo* cluster, int64_t now_ms) {
    std::vector<std::string> fields =
            absl::StrSplit(ticket, absl::MaxSplits('&', kSignedFieldCount));
    if (config::enable_arrow_flight_ticket_signature_check) {
        // Reject stripped signatures before choosing either a local reader or a forwarding target.
        ARROW_RETURN_NOT_OK(verify_flight_ticket(ticket, fields, *cluster, now_ms));
    } else if (fields.size() != 4 && fields.size() != kSignedFieldCount) {
        return arrow::Status::Invalid("Malformed Flight ticket");
    }

    std::vector<std::string> str = absl::StrSplit(fields[0], absl::MaxSplits('-', 2));
    if (str.size() != 2) {
        return arrow::Status::Invalid("Malformed Flight ticket: missing query id");
    }

    TUniqueId queryid;
    from_hex(&queryid.hi, str[0]);
    from_hex(&queryid.lo, str[1]);
    TNetworkAddress result_addr;
    result_addr.hostname = fields[1];
    if (!parse_number(fields[2], &result_addr.port)) {
        return arrow::Status::Invalid("Malformed Flight ticket: invalid port");
    }
    // During rolling upgrades, ignore the fourth (SQL) field of legacy unsigned tickets.
    return std::make_shared<QueryStatement>(queryid, std::move(result_addr));
}

class FlightSqlServer::Impl {
public:
    explicit Impl() = default;

    ~Impl() = default;

    arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> DoGetStatement(
            const arrow::flight::ServerCallContext& context,
            const arrow::flight::sql::StatementQueryTicket& command) {
        ARROW_ASSIGN_OR_RAISE(auto statement,
                              decode_ticket(command.statement_handle,
                                            ExecEnv::GetInstance()->cluster_info(), UnixMillis()));
        // if IP:BrpcPort in the Ticket is not current BE node,
        // pulls the query result Block from the BE node specified by IP:BrpcPort,
        // converts it to Arrow Batch and returns it to ADBC client.
        // use brpc to transmit blocks between BEs.
        if (statement->result_addr.hostname == BackendOptions::get_localhost() &&
            statement->result_addr.port == config::brpc_port) {
            std::shared_ptr<ArrowFlightBatchLocalReader> reader;
            ARROW_ASSIGN_OR_RAISE(
                    reader, ArrowFlightBatchLocalReader::Create(
                                    statement, [&context] { return context.is_cancelled(); }));
            return std::make_unique<arrow::flight::RecordBatchStream>(reader);
        } else {
            std::shared_ptr<ArrowFlightBatchRemoteReader> reader;
            ARROW_ASSIGN_OR_RAISE(
                    reader, ArrowFlightBatchRemoteReader::Create(
                                    statement, [&context] { return context.is_cancelled(); }));
            return std::make_unique<arrow::flight::RecordBatchStream>(reader);
        }
    }
};

FlightSqlServer::FlightSqlServer(std::shared_ptr<Impl> impl) : _impl(std::move(impl)) {}

arrow::Result<std::shared_ptr<FlightSqlServer>> FlightSqlServer::create() {
    std::shared_ptr<Impl> impl = std::make_shared<Impl>();

    std::shared_ptr<FlightSqlServer> result(new FlightSqlServer(std::move(impl)));
    for (const auto& id_to_result : GetSqlInfoResultMap()) {
        result->RegisterSqlInfo(id_to_result.first, id_to_result.second);
    }

    return result;
}

FlightSqlServer::~FlightSqlServer() {
    static_cast<void>(join());
}

arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> FlightSqlServer::DoGetStatement(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::sql::StatementQueryTicket& command) {
    return _impl->DoGetStatement(context, command);
}

arrow::Result<arrow::flight::SetSessionOptionsResult> FlightSqlServer::SetSessionOptions(
        const arrow::flight::ServerCallContext& context,
        const arrow::flight::SetSessionOptionsRequest& request) {
    arrow::flight::SetSessionOptionsResult result;
    for (const auto& option : request.session_options) {
        const std::string& name = option.first;
        // {catalog: "internal"} gets an empty error map, which the JDBC driver needs before it
        // reads the endpoint; {time_zone: "UTC"} gets {time_zone: INVALID_NAME}, because
        // reporting success for an option that never takes effect would mislead the client.
        if (name != "catalog" && name != "schema") {
            result.errors.emplace(name,
                                  arrow::flight::SetSessionOptionsResult::Error {
                                          arrow::flight::SetSessionOptionErrorValue::kInvalidName});
        }
    }
    return result;
}

Status FlightSqlServer::init(int port) {
    if (port == -1) {
        LOG(INFO) << "Arrow Flight Service not start";
        return Status::OK();
    }
    _inited = true;
    arrow::flight::Location bind_location;
    RETURN_DORIS_STATUS_IF_ERROR(
            arrow::flight::Location::ForGrpcTcp(BackendOptions::get_service_bind_address(), port)
                    .Value(&bind_location));
    arrow::flight::FlightServerOptions flight_options(bind_location);

    // The FE authenticates SQL users and issues HMAC-protected result tickets.
    // DoGet checks the ticket before accessing results when verification is enabled.
    _header_middleware = std::make_shared<NoOpHeaderAuthServerMiddlewareFactory>();
    _bearer_middleware = std::make_shared<NoOpBearerAuthServerMiddlewareFactory>();
    flight_options.auth_handler = std::make_unique<arrow::flight::NoOpAuthHandler>();
    flight_options.middleware.push_back({"header-auth-server", _header_middleware});
    flight_options.middleware.push_back({"bearer-auth-server", _bearer_middleware});

    RETURN_DORIS_STATUS_IF_ERROR(Init(flight_options));
    LOG(INFO) << "Arrow Flight Service bind to host: " << BackendOptions::get_service_bind_address()
              << ", port: " << port;
    return Status::OK();
}

Status FlightSqlServer::join() {
    if (!_inited) {
        // Flight not inited, not need shutdown
        return Status::OK();
    }
    RETURN_DORIS_STATUS_IF_ERROR(Shutdown());
    return Status::OK();
}

} // namespace doris::flight
