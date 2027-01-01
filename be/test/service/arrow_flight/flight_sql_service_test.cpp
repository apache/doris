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

#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <fmt/format.h>
#include <gen_cpp/HeartbeatService_types.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "runtime/cluster_info.h"
#include "testutil/protocol_sample.h"
#include "testutil/test_config.h"

namespace doris::flight {

class FlightTicketTest : public testing::Test {
protected:
    // Independent HMAC-SHA256 vector shared with FE FlightTicketSignerTest.
    static constexpr int64_t kNowMs = 1700000000000;
    const std::string body = "1-2&127.0.0.1&8060";
    const std::string ticket = body +
                               "&v1&42&T1&1700000000000&1700000300000&"
                               "UauPVo4fdnp/JNGzBr8Ts3DLubWc+h42pIh0/26fkY0=";
    ClusterInfo cluster;

    static TInternalToken entry(const std::string& id, const std::string& token) {
        TInternalToken result;
        result.__set_token_id(id);
        result.__set_token(token);
        return result;
    }

    void publish(const std::vector<TInternalToken>& tokens) {
        TMasterInfo master;
        master.__set_tokens(tokens);
        master.__set_auth_token(tokens.back().token);
        master.__set_active_signing_token_id(tokens.back().token_id);
        cluster.update_auth_tokens(master);
    }

    void SetUp() override {
        cluster.cluster_id = 42;
        publish({entry("T1", "flight-test-token")});
    }

    auto decode(const std::string& handle, int64_t now_ms = kNowMs) {
        return FlightSqlServer::decode_ticket(handle, &cluster, now_ms);
    }

    void expect_error(const std::string& handle, const std::string& message,
                      int64_t now_ms = kNowMs) {
        auto result = decode(handle, now_ms);
        EXPECT_TRUE(result.status().IsInvalid()) << result.status();
        EXPECT_EQ(message, result.status().message());
    }
};

TEST_F(FlightTicketTest, RetainedIdSurvivesRotationUntilEviction) {
    publish({entry("T1", "flight-test-token"), entry("T2", "next")});
    auto result = decode(ticket);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(1, (*result)->query_id.hi);
    EXPECT_EQ(2, (*result)->query_id.lo);
    EXPECT_EQ("127.0.0.1", (*result)->result_addr.hostname);
    EXPECT_EQ(8060, (*result)->result_addr.port);

    publish({entry("T2", "next")});
    EXPECT_FALSE(decode(ticket).ok());
}

TEST_F(FlightTicketTest, DoesNotTryKeysUnderOtherIds) {
    // The correct key is retained, but never under the requested ID.
    publish({entry("T2", "flight-test-token")});
    expect_error(ticket, "Invalid Flight ticket signature");
    publish({entry("T1", "wrong"), entry("T2", "flight-test-token")});
    expect_error(ticket, "Invalid Flight ticket signature");
    // Even when T2 names the same key, changing the ID invalidates the signature.
    auto changed = ticket;
    changed.replace(changed.find("T1"), 2, "T2");
    EXPECT_FALSE(decode(changed).ok());
}

TEST_F(FlightTicketTest, RejectsTamperingAndStrippedSignature) {
    expect_error(body, "Malformed Flight ticket");
    expect_error(body + "&c2VsZWN0IDE=", "Malformed Flight ticket");
    expect_error(ticket + "&extra", "Malformed Flight ticket");
    expect_error(ticket.substr(0, ticket.rfind('&')), "Malformed Flight ticket");
    const std::vector<std::pair<std::string, std::string>> replacements = {
            {"1-3", "Invalid Flight ticket signature"},
            {"127.0.0.2", "Invalid Flight ticket signature"},
            {"8061", "Invalid Flight ticket signature"},
            {"v2", "Unsupported Flight ticket version"},
            {"43", "Invalid Flight ticket signature"},
            {"", "Malformed Flight ticket"},
            {"1700000000001", "Invalid Flight ticket signature"},
            {"1700000300001", "Invalid Flight ticket signature"},
            {"AauPVo4fdnp/JNGzBr8Ts3DLubWc+h42pIh0/26fkY0=", "Invalid Flight ticket signature"}};
    for (size_t i = 0; i < replacements.size(); ++i) {
        SCOPED_TRACE(i);
        std::vector<std::string> fields = absl::StrSplit(ticket, '&');
        const auto& [replacement, expected_error] = replacements[i];
        fields[i] = replacement;
        expect_error(absl::StrJoin(fields, "&"), expected_error);
    }
}

TEST_F(FlightTicketTest, HonorsSignedExpiryWithoutBackendLifetimeLimit) {
    // The FE sets the lifetime. A longer signed lifetime must not require a BE upgrade.
    const std::string prefix = body + "&v1&42&T1&1700000000000&";
    const auto one_day = prefix + "1700086400000&tRKKz+ApSrL5YRoaZ6LzpP1F+htLg2HkA0OXSSPPoYk=";
    const auto longer = prefix + "1700086400001&WWQY8eUCwjbT5t/qAFvdMxBfCyk3BIlTwC8eLJ2dU8c=";
    EXPECT_TRUE(decode(one_day, 1700086400000).ok());
    EXPECT_TRUE(decode(longer, 1700086400001).ok());
    EXPECT_FALSE(decode(longer, 1700086400001 + 30001).ok());
}

TEST_F(FlightTicketTest, ChecksClusterAndClockSkew) {
    EXPECT_TRUE(decode(ticket, kNowMs - 30000).ok());
    EXPECT_TRUE(decode(ticket, kNowMs + 330000).ok());
    expect_error(ticket, "Flight ticket is not yet valid", kNowMs - 30001);
    expect_error(ticket, "Flight ticket has expired", kNowMs + 330001);

    // Authentication errors take precedence over both time errors.
    auto bad_mac = ticket;
    bad_mac[bad_mac.rfind('&') + 1] = 'A';
    expect_error(bad_mac, "Invalid Flight ticket signature", kNowMs - 30001);
    expect_error(bad_mac, "Invalid Flight ticket signature", kNowMs + 330001);
    cluster.cluster_id = 43;
    expect_error(ticket, "Invalid Flight ticket signature");
    expect_error(ticket, "Invalid Flight ticket signature", kNowMs + 330001);
}

TEST_F(FlightTicketTest, AcceptsLegacyAndSignedTicketsDuringUpgrade) {
    test::set_config(config::enable_arrow_flight_ticket_signature_check, false);
    EXPECT_TRUE(decode(ticket).ok());
    EXPECT_TRUE(decode(body + "&c2VsZWN0IDE=").ok());
    EXPECT_TRUE(decode("1-2&::1&8060&").ok());
    EXPECT_FALSE(decode("1-2&::1&bad-port&").ok());
}

// The frontend makes these tickets: its FlightTicketFormatTest compares them with the same file.
TEST_F(FlightTicketTest, ReadsTheTicketsOfTheFrontend) {
    const auto lines = test::read_protocol_sample(
            "fe/fe-client-protocol-flight-sql/src/test/resources/protocol-golden/"
            "flight-tickets.txt");
    // What the next ticket was made from. The token and the times come first and hold for all.
    std::map<std::string, std::string> made_from;
    int tickets = 0;
    for (const std::string& line : lines) {
        const std::pair<std::string, std::string> field =
                absl::StrSplit(line, absl::MaxSplits(": ", 1));
        if (field.first != "ticket") {
            made_from[field.first] = field.second;
            continue;
        }
        SCOPED_TRACE(field.second);
        cluster.cluster_id = std::stoi(made_from["cluster"]);
        publish({entry(made_from["token id"], made_from["token"])});
        const auto result = decode(field.second, std::stoll(made_from["issued"]));
        ASSERT_TRUE(result.ok()) << result.status();
        const QueryStatement& statement = **result;
        EXPECT_EQ(fmt::format("{} {}", statement.query_id.hi, statement.query_id.lo),
                  made_from["id"]);
        EXPECT_EQ(statement.result_addr.hostname, made_from["host"]);
        EXPECT_EQ(std::to_string(statement.result_addr.port), made_from["port"]);
        EXPECT_TRUE(decode(field.second, std::stoll(made_from["expires"])).ok());
        ++tickets;
    }
    EXPECT_GT(tickets, 0);
}

} // namespace doris::flight
