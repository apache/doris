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
#include <cstdint>
#include <memory>

#include "exprs/function/geo/ByteOrderDataInStream.h"
#include "exprs/function/geo/geo_common.h"
#include "exprs/function/geo/geo_types.h"

struct WkbParseContext {
    unsigned int inputDimension = 2;
    doris::GeoCoordinateType coordinate_type = doris::GeoCoordinateType::XY;

    doris::ByteOrderDataInStream dis;

    std::array<double, 4> ordValues {};

    uint32_t srid = 0;

    bool allow_ewkb_srid = false;

    std::unique_ptr<doris::GeoShape> shape = nullptr;
    doris::GeoParseStatus parse_status = doris::GeoParseStatus::GEO_PARSE_OK;
};
