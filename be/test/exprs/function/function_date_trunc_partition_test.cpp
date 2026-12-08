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

#include <cctz/time_zone.h>
#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <utility>
#include <vector>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamptz.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/function_utils.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

namespace {

void check_date_trunc(const char* zone, bool partition_context, TimestampTzValue expected,
                      TimestampTzValue input_value = make_timestamptz(2024, 1, 4, 1, 0, 0, 123456),
                      const char* time_unit = "day") {
    const auto type = std::make_shared<DataTypeTimeStampTz>(6);
    const auto unit_type = std::make_shared<DataTypeString>();
    SCOPED_TRACE(zone);
    SCOPED_TRACE(partition_context);
    auto input = ColumnTimeStampTz::create();
    input->insert_value(input_value);
    auto unit = ColumnString::create();
    unit->insert_data(time_unit, std::strlen(time_unit));
    Block block({{std::move(input), type, "input"},
                 {ColumnConst::create(std::move(unit), 1), unit_type, "unit"},
                 {nullptr, type, "result"}});
    auto function = SimpleFunctionFactory::instance().get_function(
            "date_trunc", {block.get_by_position(0), block.get_by_position(1)}, type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(type, {type, unit_type}, false);
    ASSERT_TRUE(cctz::load_time_zone(zone, &utils._state->_timezone_obj));
    auto* context = utils.get_fn_ctx();
    if (partition_context) {
        context->set_auto_partition_boundary_context();
    }
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    ASSERT_TRUE(function->execute(context, block, {0, 1}, 2, 1).ok());
    ASSERT_TRUE(function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    ASSERT_TRUE(function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    const auto& result = assert_cast<const ColumnTimeStampTz&>(*block.get_by_position(2).column);
    EXPECT_EQ(result.get_element(0), expected);
}

} // namespace

TEST(DateTruncPartitionTest, TimestampTzUsesUtcOnlyForPartitionExpressions) {
    const auto utc_midnight = make_timestamptz(2024, 1, 4, 0, 0, 0, 0);
    const std::vector<std::pair<const char*, TimestampTzValue>> cases = {
            {"UTC", utc_midnight},
            {"Asia/Shanghai", make_timestamptz(2024, 1, 3, 16, 0, 0, 0)},
            {"Asia/Kathmandu", make_timestamptz(2024, 1, 3, 18, 15, 0, 0)},
            {"America/New_York", make_timestamptz(2024, 1, 3, 5, 0, 0, 0)}};
    for (const auto& [zone, local_midnight] : cases) {
        check_date_trunc(zone, false, local_midnight);
        check_date_trunc(zone, true, utc_midnight);
    }
}

TEST(DateTruncPartitionTest, TimestampTzAutomaticWeekUsesDorisCalendar) {
    for (const auto* zone : {"Etc/GMT-8", "Etc/GMT+8"}) {
        check_date_trunc(zone, true, make_timestamptz(0, 1, 1, 0, 0, 0, 0),
                         make_timestamptz(0, 1, 1, 12, 0, 0, 0), "week");
        check_date_trunc(zone, true, make_timestamptz(0, 1, 2, 0, 0, 0, 0),
                         make_timestamptz(0, 1, 2, 12, 0, 0, 0), "week");
        check_date_trunc(zone, true, make_timestamptz(0, 2, 27, 0, 0, 0, 0),
                         make_timestamptz(0, 3, 1, 12, 0, 0, 0), "week");
    }
}

TEST(DateTruncPartitionTest, TimestampTzAutomaticFloorStaysWithinDateDomain) {
    const auto lower = make_timestamptz(0, 1, 1, 0, 0, 0, 0);
    check_date_trunc("Etc/GMT-8", true, lower, make_timestamptz(0, 1, 1, 12, 0, 0, 0));
    check_date_trunc("Etc/GMT+8", true, lower, make_timestamptz(0, 1, 1, 4, 0, 0, 0));
    check_date_trunc("Etc/GMT-8", true, make_timestamptz(9999, 12, 31, 0, 0, 0, 0),
                     make_timestamptz(9999, 12, 31, 20, 0, 0, 0));
    for (const auto* zone : {"Etc/GMT-8", "Etc/GMT+8"}) {
        check_date_trunc(zone, true, make_timestamptz(0, 3, 1, 0, 0, 0, 0),
                         make_timestamptz(0, 3, 1, 1, 0, 0, 0));
    }
    check_date_trunc("Etc/GMT-8", true, make_timestamptz(2024, 1, 4, 0, 0, 0, 0),
                     make_timestamptz(2024, 1, 4, 20, 0, 0, 0));
}

} // namespace doris
