# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# s2geometry 0.10.0.
# Hand-written instead of tp_add_subdirectory because upstream CMakeLists.txt
# forces CMAKE_CXX_STANDARD=11, which mismatches Abseil's C++20 configuration
# (std::string_view, std::optional, std::span). Compiled with S2_USE_GFLAGS and
# S2_USE_GLOG to match build_s2 (-DWITH_GFLAGS=ON, which enables WITH_GLOG=ON)
# and Doris BE's global -DS2_USE_GFLAGS -DS2_USE_GLOG ABI.

tp_require_source(S2)
find_package(Threads REQUIRED)

set(_s2_dir "${TP_S2_DIR}")

tp_stage_files(s2
    "${_s2_dir}/src/s2/_fp_contract_off.h"
    "${_s2_dir}/src/s2/encoded_s2cell_id_vector.h"
    "${_s2_dir}/src/s2/encoded_s2point_vector.h"
    "${_s2_dir}/src/s2/encoded_s2shape_index.h"
    "${_s2_dir}/src/s2/encoded_string_vector.h"
    "${_s2_dir}/src/s2/encoded_uint_vector.h"
    "${_s2_dir}/src/s2/id_set_lexicon.h"
    "${_s2_dir}/src/s2/mutable_s2shape_index.h"
    "${_s2_dir}/src/s2/r1interval.h"
    "${_s2_dir}/src/s2/r2.h"
    "${_s2_dir}/src/s2/r2rect.h"
    "${_s2_dir}/src/s2/s1angle.h"
    "${_s2_dir}/src/s2/s1chord_angle.h"
    "${_s2_dir}/src/s2/s1interval.h"
    "${_s2_dir}/src/s2/s2boolean_operation.h"
    "${_s2_dir}/src/s2/s2buffer_operation.h"
    "${_s2_dir}/src/s2/s2builder.h"
    "${_s2_dir}/src/s2/s2builder_graph.h"
    "${_s2_dir}/src/s2/s2builder_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_closed_set_normalizer.h"
    "${_s2_dir}/src/s2/s2builderutil_find_polygon_degeneracies.h"
    "${_s2_dir}/src/s2/s2builderutil_get_snapped_winding_delta.h"
    "${_s2_dir}/src/s2/s2builderutil_graph_shape.h"
    "${_s2_dir}/src/s2/s2builderutil_lax_polygon_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_lax_polyline_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_s2point_vector_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_s2polygon_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_s2polyline_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_s2polyline_vector_layer.h"
    "${_s2_dir}/src/s2/s2builderutil_snap_functions.h"
    "${_s2_dir}/src/s2/s2builderutil_testing.h"
    "${_s2_dir}/src/s2/s2cap.h"
    "${_s2_dir}/src/s2/s2cell.h"
    "${_s2_dir}/src/s2/s2cell_id.h"
    "${_s2_dir}/src/s2/s2cell_index.h"
    "${_s2_dir}/src/s2/s2cell_union.h"
    "${_s2_dir}/src/s2/s2centroids.h"
    "${_s2_dir}/src/s2/s2closest_cell_query.h"
    "${_s2_dir}/src/s2/s2closest_cell_query_base.h"
    "${_s2_dir}/src/s2/s2closest_edge_query.h"
    "${_s2_dir}/src/s2/s2closest_edge_query_base.h"
    "${_s2_dir}/src/s2/s2closest_point_query.h"
    "${_s2_dir}/src/s2/s2closest_point_query_base.h"
    "${_s2_dir}/src/s2/s2contains_point_query.h"
    "${_s2_dir}/src/s2/s2contains_vertex_query.h"
    "${_s2_dir}/src/s2/s2convex_hull_query.h"
    "${_s2_dir}/src/s2/s2coords_internal.h"
    "${_s2_dir}/src/s2/s2coords.h"
    "${_s2_dir}/src/s2/s2crossing_edge_query.h"
    "${_s2_dir}/src/s2/s2debug.h"
    "${_s2_dir}/src/s2/s2distance_target.h"
    "${_s2_dir}/src/s2/s2earth.h"
    "${_s2_dir}/src/s2/s2edge_clipping.h"
    "${_s2_dir}/src/s2/s2edge_crosser.h"
    "${_s2_dir}/src/s2/s2edge_crossings.h"
    "${_s2_dir}/src/s2/s2edge_crossings_internal.h"
    "${_s2_dir}/src/s2/s2edge_distances.h"
    "${_s2_dir}/src/s2/s2edge_tessellator.h"
    "${_s2_dir}/src/s2/s2edge_vector_shape.h"
    "${_s2_dir}/src/s2/s2error.h"
    "${_s2_dir}/src/s2/s2furthest_edge_query.h"
    "${_s2_dir}/src/s2/s2latlng.h"
    "${_s2_dir}/src/s2/s2latlng_rect.h"
    "${_s2_dir}/src/s2/s2latlng_rect_bounder.h"
    "${_s2_dir}/src/s2/s2lax_loop_shape.h"
    "${_s2_dir}/src/s2/s2lax_polygon_shape.h"
    "${_s2_dir}/src/s2/s2lax_polyline_shape.h"
    "${_s2_dir}/src/s2/s2loop.h"
    "${_s2_dir}/src/s2/s2loop_measures.h"
    "${_s2_dir}/src/s2/s2measures.h"
    "${_s2_dir}/src/s2/s2memory_tracker.h"
    "${_s2_dir}/src/s2/s2metrics.h"
    "${_s2_dir}/src/s2/s2max_distance_targets.h"
    "${_s2_dir}/src/s2/s2min_distance_targets.h"
    "${_s2_dir}/src/s2/s2padded_cell.h"
    "${_s2_dir}/src/s2/s2point.h"
    "${_s2_dir}/src/s2/s2point_vector_shape.h"
    "${_s2_dir}/src/s2/s2point_compression.h"
    "${_s2_dir}/src/s2/s2point_index.h"
    "${_s2_dir}/src/s2/s2point_region.h"
    "${_s2_dir}/src/s2/s2point_span.h"
    "${_s2_dir}/src/s2/s2pointutil.h"
    "${_s2_dir}/src/s2/s2polygon.h"
    "${_s2_dir}/src/s2/s2polyline.h"
    "${_s2_dir}/src/s2/s2polyline_alignment.h"
    "${_s2_dir}/src/s2/s2polyline_measures.h"
    "${_s2_dir}/src/s2/s2polyline_simplifier.h"
    "${_s2_dir}/src/s2/s2predicates.h"
    "${_s2_dir}/src/s2/s2predicates_internal.h"
    "${_s2_dir}/src/s2/s2projections.h"
    "${_s2_dir}/src/s2/s2r2rect.h"
    "${_s2_dir}/src/s2/s2region.h"
    "${_s2_dir}/src/s2/s2region_term_indexer.h"
    "${_s2_dir}/src/s2/s2region_coverer.h"
    "${_s2_dir}/src/s2/s2region_intersection.h"
    "${_s2_dir}/src/s2/s2region_union.h"
    "${_s2_dir}/src/s2/s2shape.h"
    "${_s2_dir}/src/s2/s2shape_index.h"
    "${_s2_dir}/src/s2/s2shape_index_buffered_region.h"
    "${_s2_dir}/src/s2/s2shape_index_region.h"
    "${_s2_dir}/src/s2/s2shape_measures.h"
    "${_s2_dir}/src/s2/s2shapeutil_build_polygon_boundaries.h"
    "${_s2_dir}/src/s2/s2shapeutil_coding.h"
    "${_s2_dir}/src/s2/s2shapeutil_contains_brute_force.h"
    "${_s2_dir}/src/s2/s2shapeutil_conversion.h"
    "${_s2_dir}/src/s2/s2shapeutil_count_edges.h"
    "${_s2_dir}/src/s2/s2shapeutil_edge_iterator.h"
    "${_s2_dir}/src/s2/s2shapeutil_get_reference_point.h"
    "${_s2_dir}/src/s2/s2shapeutil_range_iterator.h"
    "${_s2_dir}/src/s2/s2shapeutil_shape_edge.h"
    "${_s2_dir}/src/s2/s2shapeutil_shape_edge_id.h"
    "${_s2_dir}/src/s2/s2shapeutil_testing.h"
    "${_s2_dir}/src/s2/s2shapeutil_visit_crossing_edge_pairs.h"
    "${_s2_dir}/src/s2/s2testing.h"
    "${_s2_dir}/src/s2/s2text_format.h"
    "${_s2_dir}/src/s2/s2wedge_relations.h"
    "${_s2_dir}/src/s2/s2winding_operation.h"
    "${_s2_dir}/src/s2/s2wrapped_shape.h"
    "${_s2_dir}/src/s2/sequence_lexicon.h"
    "${_s2_dir}/src/s2/thread_testing.h"
    "${_s2_dir}/src/s2/value_lexicon.h")

tp_stage_files(s2/base
    "${_s2_dir}/src/s2/base/casts.h"
    "${_s2_dir}/src/s2/base/commandlineflags.h"
    "${_s2_dir}/src/s2/base/integral_types.h"
    "${_s2_dir}/src/s2/base/log_severity.h"
    "${_s2_dir}/src/s2/base/logging.h"
    "${_s2_dir}/src/s2/base/port.h"
    "${_s2_dir}/src/s2/base/spinlock.h")

tp_stage_files(s2/util/bits
    "${_s2_dir}/src/s2/util/bits/bits.h")
tp_stage_files(s2/util/coding
    "${_s2_dir}/src/s2/util/coding/coder.h"
    "${_s2_dir}/src/s2/util/coding/varint.h")
tp_stage_files(s2/util/endian
    "${_s2_dir}/src/s2/util/endian/endian.h")
tp_stage_files(s2/util/gtl
    "${_s2_dir}/src/s2/util/gtl/compact_array.h"
    "${_s2_dir}/src/s2/util/gtl/container_logging.h"
    "${_s2_dir}/src/s2/util/gtl/dense_hash_set.h"
    "${_s2_dir}/src/s2/util/gtl/densehashtable.h"
    "${_s2_dir}/src/s2/util/gtl/hashtable_common.h")
tp_stage_files(s2/util/hash
    "${_s2_dir}/src/s2/util/hash/mix.h")
tp_stage_files(s2/util/math
    "${_s2_dir}/src/s2/util/math/mathutil.h"
    "${_s2_dir}/src/s2/util/math/matrix3x3.h"
    "${_s2_dir}/src/s2/util/math/vector.h")
tp_stage_files(s2/util/math/exactfloat
    "${_s2_dir}/src/s2/util/math/exactfloat/exactfloat.h")
tp_stage_files(s2/util/units
    "${_s2_dir}/src/s2/util/units/length-units.h"
    "${_s2_dir}/src/s2/util/units/physical-units.h")

add_library(s2 STATIC
    "${_s2_dir}/src/s2/encoded_s2cell_id_vector.cc"
    "${_s2_dir}/src/s2/encoded_s2point_vector.cc"
    "${_s2_dir}/src/s2/encoded_s2shape_index.cc"
    "${_s2_dir}/src/s2/encoded_string_vector.cc"
    "${_s2_dir}/src/s2/id_set_lexicon.cc"
    "${_s2_dir}/src/s2/mutable_s2shape_index.cc"
    "${_s2_dir}/src/s2/r2rect.cc"
    "${_s2_dir}/src/s2/s1angle.cc"
    "${_s2_dir}/src/s2/s1chord_angle.cc"
    "${_s2_dir}/src/s2/s1interval.cc"
    "${_s2_dir}/src/s2/s2boolean_operation.cc"
    "${_s2_dir}/src/s2/s2buffer_operation.cc"
    "${_s2_dir}/src/s2/s2builder.cc"
    "${_s2_dir}/src/s2/s2builder_graph.cc"
    "${_s2_dir}/src/s2/s2builderutil_closed_set_normalizer.cc"
    "${_s2_dir}/src/s2/s2builderutil_find_polygon_degeneracies.cc"
    "${_s2_dir}/src/s2/s2builderutil_get_snapped_winding_delta.cc"
    "${_s2_dir}/src/s2/s2builderutil_lax_polygon_layer.cc"
    "${_s2_dir}/src/s2/s2builderutil_lax_polyline_layer.cc"
    "${_s2_dir}/src/s2/s2builderutil_s2point_vector_layer.cc"
    "${_s2_dir}/src/s2/s2builderutil_s2polygon_layer.cc"
    "${_s2_dir}/src/s2/s2builderutil_s2polyline_layer.cc"
    "${_s2_dir}/src/s2/s2builderutil_s2polyline_vector_layer.cc"
    "${_s2_dir}/src/s2/s2builderutil_snap_functions.cc"
    "${_s2_dir}/src/s2/s2cap.cc"
    "${_s2_dir}/src/s2/s2cell.cc"
    "${_s2_dir}/src/s2/s2cell_id.cc"
    "${_s2_dir}/src/s2/s2cell_index.cc"
    "${_s2_dir}/src/s2/s2cell_union.cc"
    "${_s2_dir}/src/s2/s2centroids.cc"
    "${_s2_dir}/src/s2/s2closest_cell_query.cc"
    "${_s2_dir}/src/s2/s2closest_edge_query.cc"
    "${_s2_dir}/src/s2/s2closest_point_query.cc"
    "${_s2_dir}/src/s2/s2contains_vertex_query.cc"
    "${_s2_dir}/src/s2/s2convex_hull_query.cc"
    "${_s2_dir}/src/s2/s2coords.cc"
    "${_s2_dir}/src/s2/s2crossing_edge_query.cc"
    "${_s2_dir}/src/s2/s2debug.cc"
    "${_s2_dir}/src/s2/s2earth.cc"
    "${_s2_dir}/src/s2/s2edge_clipping.cc"
    "${_s2_dir}/src/s2/s2edge_crosser.cc"
    "${_s2_dir}/src/s2/s2edge_crossings.cc"
    "${_s2_dir}/src/s2/s2edge_distances.cc"
    "${_s2_dir}/src/s2/s2edge_tessellator.cc"
    "${_s2_dir}/src/s2/s2furthest_edge_query.cc"
    "${_s2_dir}/src/s2/s2latlng.cc"
    "${_s2_dir}/src/s2/s2latlng_rect.cc"
    "${_s2_dir}/src/s2/s2latlng_rect_bounder.cc"
    "${_s2_dir}/src/s2/s2lax_loop_shape.cc"
    "${_s2_dir}/src/s2/s2lax_polygon_shape.cc"
    "${_s2_dir}/src/s2/s2lax_polyline_shape.cc"
    "${_s2_dir}/src/s2/s2loop.cc"
    "${_s2_dir}/src/s2/s2loop_measures.cc"
    "${_s2_dir}/src/s2/s2measures.cc"
    "${_s2_dir}/src/s2/s2memory_tracker.cc"
    "${_s2_dir}/src/s2/s2metrics.cc"
    "${_s2_dir}/src/s2/s2max_distance_targets.cc"
    "${_s2_dir}/src/s2/s2min_distance_targets.cc"
    "${_s2_dir}/src/s2/s2padded_cell.cc"
    "${_s2_dir}/src/s2/s2point_compression.cc"
    "${_s2_dir}/src/s2/s2point_region.cc"
    "${_s2_dir}/src/s2/s2pointutil.cc"
    "${_s2_dir}/src/s2/s2polygon.cc"
    "${_s2_dir}/src/s2/s2polyline.cc"
    "${_s2_dir}/src/s2/s2polyline_alignment.cc"
    "${_s2_dir}/src/s2/s2polyline_measures.cc"
    "${_s2_dir}/src/s2/s2polyline_simplifier.cc"
    "${_s2_dir}/src/s2/s2predicates.cc"
    "${_s2_dir}/src/s2/s2projections.cc"
    "${_s2_dir}/src/s2/s2r2rect.cc"
    "${_s2_dir}/src/s2/s2region.cc"
    "${_s2_dir}/src/s2/s2region_term_indexer.cc"
    "${_s2_dir}/src/s2/s2region_coverer.cc"
    "${_s2_dir}/src/s2/s2region_intersection.cc"
    "${_s2_dir}/src/s2/s2region_union.cc"
    "${_s2_dir}/src/s2/s2shape_index.cc"
    "${_s2_dir}/src/s2/s2shape_index_buffered_region.cc"
    "${_s2_dir}/src/s2/s2shape_index_measures.cc"
    "${_s2_dir}/src/s2/s2shape_measures.cc"
    "${_s2_dir}/src/s2/s2shapeutil_build_polygon_boundaries.cc"
    "${_s2_dir}/src/s2/s2shapeutil_coding.cc"
    "${_s2_dir}/src/s2/s2shapeutil_contains_brute_force.cc"
    "${_s2_dir}/src/s2/s2shapeutil_conversion.cc"
    "${_s2_dir}/src/s2/s2shapeutil_edge_iterator.cc"
    "${_s2_dir}/src/s2/s2shapeutil_get_reference_point.cc"
    "${_s2_dir}/src/s2/s2shapeutil_range_iterator.cc"
    "${_s2_dir}/src/s2/s2shapeutil_visit_crossing_edge_pairs.cc"
    "${_s2_dir}/src/s2/s2text_format.cc"
    "${_s2_dir}/src/s2/s2wedge_relations.cc"
    "${_s2_dir}/src/s2/s2winding_operation.cc"
    "${_s2_dir}/src/s2/strings/serialize.cc"
    "${_s2_dir}/src/s2/util/bits/bit-interleave.cc"
    "${_s2_dir}/src/s2/util/bits/bits.cc"
    "${_s2_dir}/src/s2/util/coding/coder.cc"
    "${_s2_dir}/src/s2/util/coding/varint.cc"
    "${_s2_dir}/src/s2/util/math/exactfloat/exactfloat.cc"
    "${_s2_dir}/src/s2/util/math/mathutil.cc"
    "${_s2_dir}/src/s2/util/units/length-units.cc")

target_include_directories(s2 BEFORE PRIVATE "${_s2_dir}/src")
target_include_directories(s2 SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(s2 PUBLIC S2_USE_GFLAGS S2_USE_GLOG)
if (OS_MACOSX)
    # macOS 27's math.h requests only INFINITY/NAN from float.h, causing
    # libc++'s float.h include guard to hide DBL_EPSILON on later includes.
    target_compile_options(s2 PRIVATE "SHELL:-include float.h")
endif()

target_link_libraries(s2 PUBLIC
    gflags
    glog
    openssl
    crypto
    absl::base
    absl::btree
    absl::config
    absl::core_headers
    absl::dynamic_annotations
    absl::endian
    absl::fixed_array
    absl::flat_hash_map
    absl::flat_hash_set
    absl::hash
    absl::inlined_vector
    absl::int128
    absl::log_severity
    absl::memory
    absl::span
    absl::str_format
    absl::strings
    absl::synchronization
    absl::type_traits
    absl::utility
    Threads::Threads)

unset(_s2_dir)
