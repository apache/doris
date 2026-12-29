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

#include "exprs/function/function_ip.h"

#include "core/column/prepared_view.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

Status FunctionIsIPAddressInRange::execute_impl(FunctionContext* context, Block& block,
                                                const ColumnNumbers& arguments, uint32_t result,
                                                size_t input_rows_count) const {
    DBUG_EXECUTE_IF("ip.inverted_index_filtered", {
        auto req_id = DebugPoints::instance()->get_debug_param_or_default<int32_t>(
                "ip.inverted_index_filtered", "req_id", 0);
        return Status::Error<ErrorCode::INTERNAL_ERROR>(
                "{} has already execute inverted index req_id {} , should not execute expr "
                "with rows: {}",
                get_name(), req_id, input_rows_count);
    });
    const auto& address = block.get_by_position(arguments[0]);
    const auto cidrs = ColumnView<TYPE_STRING>::create(block.get_by_position(arguments[1]).column);
    auto networks = make_prepared_view(cidrs, [](StringRef text) -> std::optional<IPAddressCIDR> {
        // An empty CIDR matches no address. Malformed nonempty CIDRs still throw.
        if (text.size == 0) {
            return std::nullopt;
        }
        return parse_ip_with_cidr(text.to_string_view());
    });
    if (address.type->get_primitive_type() == TYPE_IPV4) {
        const auto ips = ColumnView<TYPE_IPV4>::create(address.column);
        return ColumnExecutor::execute_binary<TYPE_BOOLEAN>(
                block, result, input_rows_count, ips, networks,
                [](IPv4 ip, const std::optional<IPAddressCIDR>& network) -> UInt8 {
                    return network && network->_address.is_v4() &&
                           match_ipv4_subnet(ip, network->_address.as_v4(), network->_prefix);
                });
    }
    if (address.type->get_primitive_type() == TYPE_IPV6) {
        const auto ips = ColumnView<TYPE_IPV6>::create(address.column);
        return ColumnExecutor::execute_binary<TYPE_BOOLEAN>(
                block, result, input_rows_count, ips, networks,
                [](IPv6 ip, const std::optional<IPAddressCIDR>& network) -> UInt8 {
                    return network && network->_address.is_v6() &&
                           match_ipv6_subnet(reinterpret_cast<const UInt8*>(&ip),
                                             network->_address.as_v6(), network->_prefix);
                });
    }
    const auto ips = ColumnView<TYPE_STRING>::create(address.column);
    return ColumnExecutor::execute_binary<TYPE_BOOLEAN>(
            block, result, input_rows_count, ips, cidrs, [](StringRef ip, StringRef cidr) -> UInt8 {
                // Empty CIDR short-circuits even a malformed address. Otherwise
                // report an invalid address before attempting to parse the CIDR.
                if (cidr.size == 0) {
                    return 0;
                }
                const IPAddressVariant addr(ip.to_string_view());
                return is_address_in_range(addr, parse_ip_with_cidr(cidr.to_string_view()));
            });
}

void register_function_ip(SimpleFunctionFactory& factory) {
    /// IPv4 convert between string and num part
    factory.register_function<FunctionIPv4NumToString>();
    factory.register_alias(FunctionIPv4NumToString::name, "inet_ntoa");
    factory.register_function<FunctionIPv4StringToNum<IPConvertExceptionMode::Throw>>();
    factory.register_function<FunctionIPv4StringToNum<IPConvertExceptionMode::Default>>();
    factory.register_function<FunctionIPv4StringToNum<IPConvertExceptionMode::Null>>();
    factory.register_alias(FunctionIPv4StringToNum<IPConvertExceptionMode::Null>::name,
                           "inet_aton");

    /// IPv6 convert between string and num part
    factory.register_function<FunctionIPv6NumToString>();
    factory.register_alias(FunctionIPv6NumToString::name, "inet6_ntoa");
    factory.register_function<FunctionIPv6StringToNum<IPConvertExceptionMode::Throw>>();
    factory.register_function<FunctionIPv6StringToNum<IPConvertExceptionMode::Default>>();
    factory.register_function<FunctionIPv6StringToNum<IPConvertExceptionMode::Null>>();
    factory.register_alias(FunctionIPv6StringToNum<IPConvertExceptionMode::Null>::name,
                           "inet6_aton");

    /// Judge part
    factory.register_function<FunctionIsIPv4Compat>();
    factory.register_function<FunctionIsIPv4Mapped>();
    factory.register_function<FunctionIsIPString<IPv4>>();
    factory.register_function<FunctionIsIPString<IPv6>>();
    factory.register_function<FunctionIsIPAddressInRange>();

    /// CIDR part
    factory.register_function<FunctionIPv4CIDRToRange>();
    factory.register_function<FunctionIPv6CIDRToRange>();

    /// Convert to IPv4/IPv6 part
    factory.register_function<FunctionToIP<IPConvertExceptionMode::Throw, TYPE_IPV4>>();
    factory.register_function<FunctionToIP<IPConvertExceptionMode::Default, TYPE_IPV4>>();
    factory.register_function<FunctionToIP<IPConvertExceptionMode::Null, TYPE_IPV4>>();
    factory.register_function<FunctionToIP<IPConvertExceptionMode::Throw, TYPE_IPV6>>();
    factory.register_function<FunctionToIP<IPConvertExceptionMode::Default, TYPE_IPV6>>();
    factory.register_function<FunctionToIP<IPConvertExceptionMode::Null, TYPE_IPV6>>();

    /// Convert between IPv4 and IPv6 part
    factory.register_function<FunctionIPv4ToIPv6>();

    /// Cut IPv6 part
    factory.register_function<FunctionCutIPv6>();

    // Covert to IPv6 from uint128-string
    factory.register_function<FunctionIPv6FromUInt128StringOrNull>();
}
} // namespace doris