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

#pragma once

#include <array>
#include <memory>
#include <string>
#include <string_view>

#include "common/status.h"
#include "core/string_ref.h"

class S2Shape;

namespace doris {
class GeoShape;
class GeographyPointPolygonIndex;
class GeographyPointLineIndex;
struct GeoCoordinate;
// The calculation domain is default spherical Geography XY Point/LineString/Polygon.
std::unique_ptr<GeoShape> decode_geography_calculation_shape(StringRef value);
// Optional caches belong to constant polygons/lines and are invalidated when their WKB changes.
Status geography_relation(
        std::string_view name, const GeoShape& lhs, const GeoShape& rhs, StringRef left_wkb,
        StringRef right_wkb, bool* result,
        std::shared_ptr<const GeographyPointPolygonIndex>* constant_polygon = nullptr,
        std::shared_ptr<const GeographyPointLineIndex>* constant_line = nullptr);
bool geography_bearing(StringRef from, StringRef to, double* bearing);
bool geography_bearing(const GeoCoordinate& from, const GeoCoordinate& to, double* bearing);
Status geography_clockwise_angle(const GeoCoordinate& start, const GeoCoordinate& vertex,
                                 const GeoCoordinate& end, double* angle, bool* computed);
double geography_distance(const GeoShape& left_shape, const GeoShape& right_shape,
                          StringRef left_wkb, StringRef right_wkb,
                          std::shared_ptr<const GeographyPointPolygonIndex>* constant_polygon);
double geography_length(StringRef wkb);
double geography_area(const GeoShape& shape, StringRef wkb, bool square_meters);
#ifdef BE_TEST
std::unique_ptr<S2Shape> geography_line_shape_for_test();
std::array<double, 6> geography_portable_arc_for_test(double ax, double ay, double bx, double by);
Status geography_portable_angle_for_test(StringRef start, StringRef vertex, StringRef end,
                                         double* angle, bool* computed);
bool geography_portable_bearing_for_test(StringRef from, StringRef to, double* bearing);
size_t geography_calculation_edges_for_test(const std::string& left, const std::string& right,
                                            size_t* exact_proofs = nullptr,
                                            size_t* candidate_visits = nullptr);
Status geography_polygon_line_admission_for_test(std::string_view name, const std::string& left,
                                                 const std::string& right, bool* result,
                                                 size_t* checks);
std::array<size_t, 2> geography_point_polygon_work_for_test();
std::array<size_t, 3> geography_point_line_work_for_test();
std::array<size_t, 2> geography_point_line_admission_work_for_test();
std::array<size_t, 2> geography_distance_work_for_test();
size_t geography_polygon_crossing_checks_for_test(const std::string& left,
                                                  const std::string& right);
#endif
} // namespace doris
