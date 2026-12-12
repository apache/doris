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

#include "../../../benchmark/parquet/parquet_benchmark_scenarios.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "../../../benchmark/parquet/parquet_reader_boundary_cases.h"

namespace doris::parquet_benchmark {
namespace {

TEST(ParquetBenchmarkScenariosTest, ReaderBoundaryMatrixCoversTargetedAxes) {
    using namespace boundary;
    std::set<std::string> names;
    std::set<std::pair<size_t, Nulls>> null_batches;
    std::set<std::tuple<ValueType, Codec, Stage>> codecs;
    std::map<std::string, Stage> phases;
    std::set<std::pair<std::vector<int>, bool>> projections;
    std::set<std::tuple<int, int, bool, Nulls>> predicates;
    for (const auto& c : cases()) {
        ASSERT_TRUE(names.insert(c.name).second);
        if (c.name.starts_with("phase/")) {
            phases.emplace(c.name, c.stage);
        }
        if (c.name.starts_with("null_boundary/")) {
            null_batches.emplace(c.batch, c.nulls);
            ASSERT_EQ(c.columns.size(), 32);
            EXPECT_EQ(c.row_id_column, c.columns.back());
        }
        if (c.name.starts_with("codec/")) {
            codecs.emplace(c.physical, c.codec, c.stage);
        }
        if (c.stage == Stage::PROJECT) {
            EXPECT_TRUE(projections.emplace(c.columns, c.evict).second);
            EXPECT_EQ(c.evict, c.name.ends_with("/evict_hint"));
        }
        if (c.stage == Stage::PREDICATE_LIMIT) {
            EXPECT_TRUE(
                    predicates.emplace(c.null_percent, c.pass_percent, c.front, c.nulls).second);
        }
    }
    for (size_t size : {127, 128, 129, 256, 2048}) {
        for (auto layout : {Nulls::NONE, Nulls::ONE, Nulls::TAIL, Nulls::ALTERNATE}) {
            EXPECT_TRUE(null_batches.contains({size, layout}));
        }
    }
    for (auto type : {ValueType::INT64, ValueType::DOUBLE}) {
        for (auto codec : {Codec::NONE, Codec::SNAPPY, Codec::ZSTD}) {
            for (auto stage : {Stage::FIRST, Stage::SCAN}) {
                EXPECT_TRUE(codecs.contains({type, codec, stage}));
            }
        }
    }
    // Codec cases also use FIRST, so check the dedicated phase names and their stages.
    const std::map<std::string, Stage> expected_phases {
            {"phase/open", Stage::OPEN},
            {"phase/first_batch", Stage::FIRST},
            {"phase/second_batch", Stage::SECOND},
            {"phase/next_row_group", Stage::NEXT_GROUP}};
    EXPECT_EQ(phases, expected_phases);
    EXPECT_EQ(predicates.size(), 91);
    for (int missing : {0, 1, 10, 50, 90}) {
        for (int pass : {0, 1, 10, 50, 90, 100}) {
            EXPECT_TRUE(predicates.contains({missing, pass, false, Nulls::SPREAD}));
        }
    }
    EXPECT_TRUE(predicates.contains({100, 0, false, Nulls::SPREAD}));
    // The same projected columns are used in both cache modes on Linux.
    const std::vector<std::vector<int>> projected_columns {
            {0, 1}, {0, 63}, {0, 1, 2, 3, 4, 5, 6, 7}, {0, 9, 18, 27, 36, 45, 54, 63}};
    std::set<std::pair<std::vector<int>, bool>> expected_projections;
    for (const auto& columns : projected_columns) {
        expected_projections.emplace(columns, false);
#ifdef __linux__
        expected_projections.emplace(columns, true);
#endif
    }
    EXPECT_EQ(projections, expected_projections);
}

TEST(ParquetBenchmarkScenariosTest, ReaderLimitFixturesKeepNullAndMatchCountsIndependent) {
    using namespace boundary;
    for (const auto& c : cases()) {
        if (c.stage != Stage::PREDICATE_LIMIT) {
            continue;
        }
        SCOPED_TRACE(c.name);
        const size_t nulls = ROWS * c.null_percent / 100;
        const size_t expected = (ROWS - nulls) * c.pass_percent / 100;
        size_t seen_nulls = 0;
        size_t seen_matches = 0;
        size_t valid = 0;
        for (size_t i = 0; i < ROWS; ++i) {
            const bool missing = is_null(c, i);
            // The match prefix uses the generated NULLs, so anchor the two layouts independently.
            if (c.null_percent == 50) {
                const bool expected_missing =
                        c.nulls == Nulls::CLUSTER ? i % GROUP_ROWS < GROUP_ROWS / 2 : i % 2 == 1;
                ASSERT_EQ(missing, expected_missing) << "row " << i;
            }
            const bool match = predicate_matches(c, i);
            seen_nulls += missing;
            seen_matches += match;
            valid += !missing;
            ASSERT_FALSE(missing && match);
            const size_t prefix = c.front ? std::min(valid, expected)
                                          : (nulls == ROWS ? 0 : valid * expected / (ROWS - nulls));
            ASSERT_EQ(seen_matches, prefix);
        }
        EXPECT_EQ(seen_nulls, nulls);
        EXPECT_EQ(seen_matches, expected);
    }
}

TEST(ParquetBenchmarkScenariosTest, NullBoundaryFixturesRetainExactTailPositions) {
    using namespace boundary;
    // A total of 819 NULLs can pass even if one region contains all of them.
    constexpr std::array<size_t, 8> tail_nulls {102, 102, 103, 102, 102, 103, 102, 103};
    static_assert(tail_nulls.size() == ROWS / BATCH);
    for (const auto& c : cases()) {
        if (!c.name.starts_with("null_boundary/")) {
            continue;
        }
        SCOPED_TRACE(c.name);
        size_t nulls = 0;
        for (size_t row = 0; row < ROWS; ++row) {
            const bool missing = is_null(c, row);
            nulls += missing;
            if (c.nulls == Nulls::TAIL) {
                ASSERT_EQ(missing, row % BATCH >= BATCH - tail_nulls[row / BATCH]) << "row " << row;
            }
        }
        if (c.nulls == Nulls::TAIL) {
            EXPECT_EQ(nulls, 819);
        }
        if (c.nulls == Nulls::NONE) {
            EXPECT_EQ(nulls, 0);
        }
        if (c.nulls == Nulls::ONE) {
            EXPECT_EQ(nulls, 1);
        }
        if (c.nulls == Nulls::ALTERNATE) {
            EXPECT_EQ(nulls, ROWS / 2);
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, DecoderMatrixCoversNativeEncodingAndTypeFamilies) {
    const auto scenarios = decoder_scenarios();
    EXPECT_EQ(scenarios.size() * 6 * 2, size_t {228});
    const std::set<std::pair<Encoding, ValueType>> actual = [&] {
        std::set<std::pair<Encoding, ValueType>> values;
        for (const auto& scenario : scenarios) {
            values.emplace(scenario.encoding, scenario.value_type);
        }
        return values;
    }();

    const std::set<std::pair<Encoding, ValueType>> expected {
            {Encoding::PLAIN, ValueType::INT32},
            {Encoding::PLAIN, ValueType::INT64},
            {Encoding::PLAIN, ValueType::FLOAT},
            {Encoding::PLAIN, ValueType::DOUBLE},
            {Encoding::PLAIN, ValueType::BYTE_ARRAY},
            {Encoding::PLAIN, ValueType::FIXED_LEN_BYTE_ARRAY},
            {Encoding::DICTIONARY, ValueType::INT32},
            {Encoding::DICTIONARY, ValueType::INT64},
            {Encoding::DICTIONARY, ValueType::FLOAT},
            {Encoding::DICTIONARY, ValueType::DOUBLE},
            {Encoding::DICTIONARY, ValueType::BYTE_ARRAY},
            {Encoding::DICTIONARY, ValueType::FIXED_LEN_BYTE_ARRAY},
            {Encoding::BYTE_STREAM_SPLIT, ValueType::FLOAT},
            {Encoding::BYTE_STREAM_SPLIT, ValueType::DOUBLE},
            {Encoding::BYTE_STREAM_SPLIT, ValueType::FIXED_LEN_BYTE_ARRAY},
            {Encoding::DELTA_BINARY_PACKED, ValueType::INT32},
            {Encoding::DELTA_BINARY_PACKED, ValueType::INT64},
            {Encoding::DELTA_LENGTH_BYTE_ARRAY, ValueType::BYTE_ARRAY},
            {Encoding::DELTA_BYTE_ARRAY, ValueType::BYTE_ARRAY},
    };
    EXPECT_EQ(actual, expected);
}

TEST(ParquetBenchmarkScenariosTest, KernelMatrixCoversEverySimdStageAndBoundaryShape) {
    const auto scenarios = kernel_scenarios();
    EXPECT_EQ(scenarios.size(), size_t {92});
    const std::map<Kernel, std::vector<ValueType>> expected_types {
            {Kernel::BYTE_STREAM_SPLIT, {ValueType::FLOAT, ValueType::DOUBLE}},
            {Kernel::DELTA_PREFIX_SUM, {ValueType::INT32, ValueType::INT64}},
            {Kernel::DICTIONARY_GATHER,
             {ValueType::INT32, ValueType::INT64, ValueType::FLOAT, ValueType::DOUBLE}},
            {Kernel::NULLABLE_EXPAND,
             {ValueType::INT32, ValueType::INT64, ValueType::FLOAT, ValueType::DOUBLE}},
            {Kernel::RAW_PREDICATE,
             {ValueType::INT32, ValueType::INT64, ValueType::FLOAT, ValueType::DOUBLE}},
            {Kernel::NESTED_SELECTION, {ValueType::INT32}},
    };
    for (const auto& [kernel, value_types] : expected_types) {
        for (const auto value_type : value_types) {
            EXPECT_TRUE(std::ranges::any_of(scenarios,
                                            [&](const KernelScenario& scenario) {
                                                return scenario.kernel == kernel &&
                                                       scenario.value_type == value_type;
                                            }))
                    << "missing SIMD width for kernel " << to_string(kernel);
        }
    }
    for (const int selectivity : {0, 1, 10, 50, 90, 100}) {
        EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const KernelScenario& scenario) {
            return scenario.kernel == Kernel::RAW_PREDICATE &&
                   scenario.selectivity_percent == selectivity;
        })) << "missing raw predicate selectivity";
    }
    for (const int null_percent : {0, 1, 10, 50, 90}) {
        for (const auto pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
            EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const KernelScenario& scenario) {
                return scenario.kernel == Kernel::NULLABLE_EXPAND &&
                       scenario.null_percent == null_percent && scenario.pattern == pattern;
            })) << "missing nullable expansion shape";
        }
    }
    for (const size_t dictionary_entries : {32, 4096, 262144}) {
        EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const KernelScenario& scenario) {
            return scenario.kernel == Kernel::DICTIONARY_GATHER &&
                   scenario.dictionary_entries == dictionary_entries;
        })) << "missing dictionary working-set size";
    }
}

TEST(ParquetBenchmarkScenariosTest, NestedSelectionCoversSparseParentSurvivors) {
    const auto scenarios = kernel_scenarios();
    for (const int selectivity : {1, 10, 50}) {
        for (const auto pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
            for (const auto implementation :
                 {NestedSelectionImplementation::LEGACY, NestedSelectionImplementation::FUSED}) {
                EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const KernelScenario& scenario) {
                    return scenario.kernel == Kernel::NESTED_SELECTION &&
                           scenario.selectivity_percent == selectivity &&
                           scenario.null_percent == 10 && scenario.pattern == pattern &&
                           scenario.nested_implementation == implementation;
                })) << "missing nested sparse-selection implementation";
            }
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, SelectionMatrixCoversIdentityAndSuccessiveCompaction) {
    const auto scenarios = selection_scenarios();
    EXPECT_EQ(scenarios.size(), size_t {25});
    EXPECT_TRUE(std::ranges::any_of(scenarios, [](const SelectionScenario& scenario) {
        return scenario.operation == SelectionOperation::RESIZE_IDENTITY;
    }));
    for (const auto operation :
         {SelectionOperation::ROW_FILTER, SelectionOperation::CASCADE_FILTER}) {
        for (const int selectivity : {0, 1, 10, 50, 90, 100}) {
            for (const auto pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
                EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const SelectionScenario& scenario) {
                    return scenario.operation == operation &&
                           scenario.selectivity_percent == selectivity &&
                           scenario.pattern == pattern;
                })) << "missing selection compaction shape";
            }
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, NullableSelectionPairsLegacyAndFusedAcrossRowShapes) {
    const auto scenarios = nullable_selection_scenarios();
    EXPECT_EQ(scenarios.size(), size_t {200});
    for (const int selectivity : {1, 10, 50, 90, 99}) {
        for (const int null_percent : {0, 1, 10, 50, 90}) {
            for (const auto selection_pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
                for (const auto null_pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
                    for (const auto implementation : {NullableSelectionImplementation::LEGACY,
                                                      NullableSelectionImplementation::FUSED}) {
                        EXPECT_TRUE(std::ranges::any_of(
                                scenarios,
                                [&](const NullableSelectionScenario& scenario) {
                                    return scenario.selectivity_percent == selectivity &&
                                           scenario.null_percent == null_percent &&
                                           scenario.selection_pattern == selection_pattern &&
                                           scenario.null_pattern == null_pattern &&
                                           scenario.implementation == implementation;
                                }))
                                << "missing nullable selection comparison shape";
                    }
                }
            }
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversNullableSparseAndProjectionAxes) {
    const auto scenarios = reader_scenarios();
    // Keep the exact count aligned with the upstream complex-residual scenario retained by rebase.
    EXPECT_EQ(scenarios.size(), size_t {167});
    for (const int null_percent : {0, 1, 10, 50, 90}) {
        for (const auto pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
            for (const int selectivity : {0, 1, 10, 50, 90, 100}) {
                for (const auto projection :
                     {Projection::PREDICATE_ONLY, Projection::PREDICATE_PROJECTED}) {
                    EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
                        return scenario.operation == ReaderOperation::PREDICATE_SCAN &&
                               scenario.encoding == Encoding::PLAIN &&
                               scenario.null_percent == null_percent &&
                               scenario.null_pattern == pattern &&
                               scenario.selectivity_percent == selectivity &&
                               scenario.projection == projection && scenario.schema_width == 32;
                    })) << "missing nullable sparse axis combination";
                }
            }
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversOperationsEncodingsAndSchemaWidths) {
    const auto scenarios = reader_scenarios();
    for (const auto operation :
         {ReaderOperation::OPEN_TO_FIRST_BLOCK, ReaderOperation::FULL_SCAN,
          ReaderOperation::PREDICATE_SCAN, ReaderOperation::COMPLEX_RESIDUAL_SCAN,
          ReaderOperation::LIMIT_1, ReaderOperation::LIMIT_1000}) {
        EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
            return scenario.operation == operation;
        }));
    }
    for (const auto encoding : {Encoding::PLAIN, Encoding::DICTIONARY, Encoding::BYTE_STREAM_SPLIT,
                                Encoding::DELTA_BINARY_PACKED}) {
        for (const auto operation : {ReaderOperation::FULL_SCAN, ReaderOperation::PREDICATE_SCAN}) {
            EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
                return scenario.encoding == encoding && scenario.operation == operation;
            }));
        }
    }
    for (const int width : {4, 32, 128, 512}) {
        for (const int predicate_position : {0, width - 1}) {
            EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
                return scenario.schema_width == width &&
                       scenario.predicate_position == predicate_position;
            }));
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixHasExactUniqueRegistrationNames) {
    const auto scenarios = reader_scenarios();
    EXPECT_EQ(scenarios.size(), size_t {167});

    std::set<std::string> names;
    for (const auto& scenario : scenarios) {
        names.insert(reader_scenario_name(scenario));
    }
    EXPECT_EQ(names.size(), scenarios.size());
}

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversComplexResidualLazyMaterialization) {
    const auto scenarios = reader_scenarios();
    EXPECT_TRUE(std::ranges::any_of(scenarios, [](const ReaderScenario& scenario) {
        return scenario.operation == ReaderOperation::COMPLEX_RESIDUAL_SCAN &&
               scenario.encoding == Encoding::PLAIN && scenario.selectivity_percent == 10 &&
               scenario.schema_width == 32;
    }));
}

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversFixedWidthRawFilterAxes) {
    const auto scenarios = reader_scenarios();
    for (const auto encoding : {Encoding::BYTE_STREAM_SPLIT, Encoding::DELTA_BINARY_PACKED}) {
        for (const int selectivity : {1, 10, 50, 90}) {
            for (const auto projection :
                 {Projection::PREDICATE_ONLY, Projection::PREDICATE_PROJECTED}) {
                EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
                    return scenario.operation == ReaderOperation::PREDICATE_SCAN &&
                           scenario.encoding == encoding && scenario.null_percent == 10 &&
                           scenario.null_pattern == Pattern::ALTERNATING &&
                           scenario.selectivity_percent == selectivity &&
                           scenario.projection == projection && scenario.schema_width == 32 &&
                           scenario.predicate_position == 0;
                })) << "missing fixed-width raw filter axis combination";
            }
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversTypedDictionaryFilterAxes) {
    const auto scenarios = reader_scenarios();
    for (const auto value_type : {ValueType::INT64, ValueType::BYTE_ARRAY}) {
        for (const int selectivity : {10, 50}) {
            for (const auto projection :
                 {Projection::PREDICATE_ONLY, Projection::PREDICATE_PROJECTED}) {
                EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
                    return scenario.operation == ReaderOperation::PREDICATE_SCAN &&
                           scenario.encoding == Encoding::DICTIONARY &&
                           scenario.value_type == value_type &&
                           scenario.selectivity_percent == selectivity &&
                           scenario.projection == projection;
                })) << "missing typed dictionary filter axis";
            }
        }
    }
}

TEST(ParquetBenchmarkScenariosTest, SelectionPlanDistinguishesClusteredAndSparseRuns) {
    const auto clustered = make_selection_plan(1000, 10, Pattern::CLUSTERED);
    EXPECT_EQ(clustered.total_rows, 1000);
    EXPECT_EQ(clustered.selected_rows, 100);
    ASSERT_EQ(clustered.ranges.size(), 1);
    EXPECT_EQ(clustered.ranges.front().count, 100);

    const auto alternating = make_selection_plan(1000, 10, Pattern::ALTERNATING);
    EXPECT_EQ(alternating.total_rows, 1000);
    EXPECT_EQ(alternating.selected_rows, 100);
    EXPECT_EQ(alternating.ranges.size(), 100);

    EXPECT_EQ(make_selection_plan(1000, 0, Pattern::ALTERNATING).ranges.size(), 0);
    EXPECT_EQ(make_selection_plan(1000, 100, Pattern::ALTERNATING).ranges.size(), 1);
}

TEST(ParquetBenchmarkScenariosTest, SelectedRowVisitorPreservesRangeOrderAndBoundaries) {
    const SelectionPlan plan {
            .total_rows = 12,
            .selected_rows = 5,
            .ranges = {{.first = 0, .count = 2},
                       {.first = 5, .count = 1},
                       {.first = 9, .count = 2}},
    };
    std::vector<size_t> rows;
    visit_selected_rows(plan, [&](size_t row) { rows.push_back(row); });
    EXPECT_EQ(rows, (std::vector<size_t> {0, 1, 5, 9, 10}));
}

} // namespace
} // namespace doris::parquet_benchmark
