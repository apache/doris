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
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "../../../benchmark/parquet/parquet_reader_null_layout.h"

namespace doris::parquet_benchmark {
namespace {

TEST(ParquetBenchmarkScenariosTest, FlatNumericLayoutsHaveUniqueNamesAndMasksAndExactNullCounts) {
    const auto cases = reader_detail::null_layout_scenarios();
    EXPECT_EQ(cases.size(), 388);
    std::set<std::pair<Encoding, std::vector<bool>>> unique_masks;
    std::set<std::tuple<Encoding, size_t, NullLayout>> unique;
    for (const auto& scenario : cases) {
        ASSERT_TRUE(
                unique.emplace(scenario.encoding, scenario.null_rows, scenario.null_layout).second);
        std::vector<bool> mask;
        for (size_t row = 0; row < reader_detail::READER_ROWS; ++row) {
            mask.push_back(reader_detail::is_null_row(row, scenario));
        }
        EXPECT_EQ(std::count(mask.begin(), mask.end(), true), scenario.null_rows)
                << reader_detail::null_layout_name(scenario.null_layout);
        EXPECT_TRUE(unique_masks.emplace(scenario.encoding, std::move(mask)).second)
                << reader_detail::null_layout_name(scenario.null_layout);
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

TEST(ParquetBenchmarkScenariosTest, NonNullRangesCoverClusteredAndFragmentedMasks) {
    const auto scenarios = non_null_range_scenarios();
    ASSERT_EQ(scenarios.size(), 20);
    for (const int selectivity : {5, 25, 50, 90, 99}) {
        for (const auto pattern : {Pattern::CLUSTERED, Pattern::ALTERNATING}) {
            for (const auto implementation :
                 {NonNullRangeImplementation::SCALAR, NonNullRangeImplementation::PRODUCTION}) {
                EXPECT_EQ(std::ranges::count_if(
                                  scenarios,
                                  [&](const auto& scenario) {
                                      return scenario.selectivity_percent == selectivity &&
                                             scenario.pattern == pattern &&
                                             scenario.implementation == implementation;
                                  }),
                          1);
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

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversNullableSparseAndProjectionAxes) {
    const auto scenarios = reader_scenarios();
    // Keep the exact count aligned with the upstream complex-residual scenario retained by rebase.
    EXPECT_EQ(scenarios.size(), size_t {183});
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
    EXPECT_EQ(scenarios.size(), size_t {183});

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

TEST(ParquetBenchmarkScenariosTest, ReaderMatrixCoversProjectedPlainFixedWidthFilters) {
    const auto scenarios = reader_scenarios();
    for (const auto type :
         {ValueType::INT32, ValueType::INT64, ValueType::FLOAT, ValueType::DOUBLE}) {
        for (const int null_percent : {0, 10}) {
            for (const int selectivity : {10, 50}) {
                EXPECT_TRUE(std::ranges::any_of(scenarios, [&](const ReaderScenario& scenario) {
                    return scenario.operation == ReaderOperation::PROJECTED_FIXED_WIDTH_FILTERS &&
                           scenario.encoding == Encoding::PLAIN && scenario.value_type == type &&
                           scenario.null_percent == null_percent &&
                           scenario.null_pattern == Pattern::ALTERNATING &&
                           scenario.selectivity_percent == selectivity &&
                           scenario.projection == Projection::PREDICATE_PROJECTED &&
                           scenario.schema_width == 3 && scenario.predicate_position == 0;
                }));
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
