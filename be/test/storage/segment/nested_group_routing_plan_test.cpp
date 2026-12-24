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

#include "storage/segment/variant/nested_group_routing_plan.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "common/config.h"
#include "testutil/test_config.h"

namespace doris::segment_v2 {

DORIS_TEST_SUITE_CONFIG(NestedGroupRoutingPlanTest) {
    config::variant_nested_group_discard_scalar_on_conflict = true;
}

DORIS_TEST_CONFIG(NestedGroupRoutingPlanTest, RejectsConflictsUnderErrorPolicy) {
    config::variant_nested_group_discard_scalar_on_conflict = false;
}

DORIS_TEST_CONFIG(NestedGroupRoutingPlanTest, AcceptsConflictFreeCandidatesUnderErrorPolicy) {
    config::variant_nested_group_discard_scalar_on_conflict = false;
}

TEST(NestedGroupRoutingPlanTest, CompactsPrefixesAtPathBoundaries) {
    NestedGroupRoutingPlan plan;
    auto status = build_nested_group_routing_plan_from_candidates(
            {"items.details.price", "items_archive", "items", "items.details", "items"}, {}, &plan);
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_THAT(plan.ng_only_prefixes, ::testing::UnorderedElementsAre("items", "items_archive"));
    EXPECT_TRUE(plan.is_excluded_subcolumn("items"));
    EXPECT_TRUE(plan.is_excluded_subcolumn("items.details.price"));
    EXPECT_TRUE(plan.is_excluded_subcolumn("items_archive.id"));
    EXPECT_FALSE(plan.is_excluded_subcolumn("items_extra.id"));
    EXPECT_FALSE(plan.is_excluded_subcolumn("item"));
    EXPECT_TRUE(plan.has_exclusions());
    EXPECT_TRUE(plan.can_remove_root_jsonb());
}

TEST(NestedGroupRoutingPlanTest, ClearsPreviousPlanWhenNoCandidatesRemain) {
    NestedGroupRoutingPlan plan;
    plan.exclude_all_subcolumns = true;
    plan.has_conflict_paths = true;
    plan.ng_only_prefixes = {"items"};
    plan.conflict_policy = NestedGroupConflictPolicy::ERROR;

    auto status = build_nested_group_routing_plan_from_candidates({}, {}, &plan);
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_FALSE(plan.exclude_all_subcolumns);
    EXPECT_FALSE(plan.has_conflict_paths);
    EXPECT_THAT(plan.ng_only_prefixes, ::testing::IsEmpty());
    EXPECT_EQ(NestedGroupConflictPolicy::DISCARD_SCALAR, plan.conflict_policy);
    EXPECT_FALSE(plan.is_excluded_subcolumn("items.price"));
    EXPECT_FALSE(plan.has_exclusions());
    EXPECT_FALSE(plan.can_remove_root_jsonb());
}

TEST(NestedGroupRoutingPlanTest, ExcludesEverySubcolumnWhenRequested) {
    NestedGroupRoutingPlan plan;
    plan.exclude_all_subcolumns = true;

    EXPECT_TRUE(plan.is_excluded_subcolumn("items.price"));
    EXPECT_TRUE(plan.is_excluded_subcolumn("unrelated"));
    EXPECT_TRUE(plan.has_exclusions());
    EXPECT_TRUE(plan.can_remove_root_jsonb());
}

TEST(NestedGroupRoutingPlanTest, KeepsConflictingPathsInRegularSubcolumns) {
    NestedGroupRoutingPlan plan;
    auto status = build_nested_group_routing_plan_from_candidates(
            {"items", "items_archive", "items_archive.id"}, {"items"}, &plan);
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_EQ(NestedGroupConflictPolicy::DISCARD_SCALAR, plan.conflict_policy);
    EXPECT_TRUE(plan.has_conflict_paths);
    EXPECT_THAT(plan.ng_only_prefixes, ::testing::ElementsAre("items_archive"));
    EXPECT_FALSE(plan.is_excluded_subcolumn("items"));
    EXPECT_FALSE(plan.is_excluded_subcolumn("items.price"));
    EXPECT_TRUE(plan.is_excluded_subcolumn("items_archive.id"));
    EXPECT_TRUE(plan.has_exclusions());
    EXPECT_FALSE(plan.can_remove_root_jsonb());
}

TEST(NestedGroupRoutingPlanTest, HasNoExclusionsWhenEveryCandidateConflicts) {
    NestedGroupRoutingPlan plan;
    auto status = build_nested_group_routing_plan_from_candidates({"items"}, {"items"}, &plan);
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_TRUE(plan.has_conflict_paths);
    EXPECT_THAT(plan.ng_only_prefixes, ::testing::IsEmpty());
    EXPECT_FALSE(plan.is_excluded_subcolumn("items.price"));
    EXPECT_FALSE(plan.has_exclusions());
    EXPECT_FALSE(plan.can_remove_root_jsonb());
}

TEST(NestedGroupRoutingPlanTest, RejectsConflictsUnderErrorPolicy) {
    NestedGroupRoutingPlan plan;
    auto status = build_nested_group_routing_plan_from_candidates({"items", "events", "other"},
                                                                  {"events", "items"}, &plan);

    ASSERT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_EQ("NestedGroup conflict detected (policy=ERROR) at paths: events, items", status.msg());
}

TEST(NestedGroupRoutingPlanTest, AcceptsConflictFreeCandidatesUnderErrorPolicy) {
    NestedGroupRoutingPlan plan;
    auto status = build_nested_group_routing_plan_from_candidates({"items"}, {}, &plan);
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_EQ(NestedGroupConflictPolicy::ERROR, plan.conflict_policy);
    EXPECT_FALSE(plan.has_conflict_paths);
    EXPECT_THAT(plan.ng_only_prefixes, ::testing::ElementsAre("items"));
    EXPECT_TRUE(plan.can_remove_root_jsonb());
}

TEST(NestedGroupRoutingPlanTest, RejectsNullOutputPlan) {
    auto status = build_nested_group_routing_plan_from_candidates({"items"}, {}, nullptr);
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
}

} // namespace doris::segment_v2
