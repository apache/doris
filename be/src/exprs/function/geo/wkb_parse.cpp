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

#include "exprs/function/geo/wkb_parse.h"

#include <fmt/format.h>

#include <array>
#include <cmath>
#include <cstddef>
#include <istream>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "common/status.h"
#include "core/custom_allocator.h"
#include "exprs/function/geo/ByteOrderDataInStream.h"
#include "exprs/function/geo/ByteOrderValues.h"
#include "exprs/function/geo/geo_tobinary_type.h"
#include "exprs/function/geo/geo_types.h"
#include "exprs/function/geo/wkb_parse_ctx.h"

namespace doris {

namespace {

constexpr const char* wkb_names[] = {
        "",           "POINT",           "LINESTRING",   "POLYGON",
        "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"};

GeoParseStatus read_wkb_type(WkbParseContext& ctx, uint32_t* type, uint32_t* dimensions = nullptr) {
    if (ctx.dis.size() < 5) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    const auto order = ctx.dis.readByte();
    if (order > 1) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    ctx.dis.setOrder(order == static_cast<unsigned char>(byteOrder::wkbNDR)
                             ? ByteOrderValues::EndianType::ENDIAN_LITTLE
                             : ByteOrderValues::EndianType::ENDIAN_BIG);
    auto encoded = ctx.dis.readUnsigned();
    // Typed WKB carries CRS in the schema. Only STRING constructors accept EWKB.
    if (!ctx.allow_ewkb_srid && (encoded & WKB_EWKB_FLAGS) != 0) {
        return GeoParseStatus::GEO_PARSE_WKB_UNSUPPORTED_METADATA;
    }
    if ((encoded & WKB_SRID_FLAG) != 0) {
        if (ctx.dis.size() < sizeof(uint32_t)) {
            return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
        }
        ctx.srid = ctx.dis.readUnsigned();
    }
    const auto flags = encoded & WKB_EWKB_FLAGS;
    encoded &= ~WKB_EWKB_FLAGS;
    const uint32_t dimension = encoded / 1000;
    // Raw access preserves ISO XYZ/XYM/XYZM. The S2 parser does not request dimensions,
    // so POINT Z (1 2 3) is rejected before it can be read as an XY calculation point.
    if (dimension != 0 && dimensions == nullptr && !ctx.allow_ewkb_srid) {
        return GeoParseStatus::GEO_PARSE_WKB_UNSUPPORTED_METADATA;
    }
    if (dimensions != nullptr) {
        *dimensions = dimension;
    }
    encoded %= 1000;
    // ISO adds 1000/2000/3000 to the base type; higher dimensional codes are not defined.
    if (dimension > 3) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    if (encoded < static_cast<uint32_t>(wkbType::wkbPoint) ||
        encoded > static_cast<uint32_t>(wkbType::wkbGeometryCollection)) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    if (ctx.allow_ewkb_srid) {
        const bool has_z = dimension == 1 || dimension == 3 || (flags & WKB_Z_FLAG) != 0;
        const bool has_m = dimension == 2 || dimension == 3 || (flags & WKB_M_FLAG) != 0;
        ctx.inputDimension = 2 + has_z + has_m;
        if (has_z) {
            ctx.coordinate_type = has_m ? GeoCoordinateType::XYZM : GeoCoordinateType::XYZ;
        } else {
            ctx.coordinate_type = has_m ? GeoCoordinateType::XYM : GeoCoordinateType::XY;
        }
    }
    *type = encoded;
    return GeoParseStatus::GEO_PARSE_OK;
}

// One cursor walks both validation and WKT output. Collection frames are bounded
// by the input size, rather than by the C++ call stack. Coordinates remain raw.
class RawWkbReader {
public:
    RawWkbReader(WkbParseContext& context, bool geographic, std::ostream* output = nullptr,
                 GeoCoordinateListList* sequences = nullptr, bool reject_dimensions = false)
            : _ctx(context),
              _geographic(geographic),
              _output(output),
              _sequences(sequences),
              _reject_dimensions(reject_dimensions) {}

    GeoParseStatus read() {
        do {
            uint32_t type;
            const auto status = read_wkb_type(_ctx, &type, &_dimensions);
            if (status != GeoParseStatus::GEO_PARSE_OK) {
                return status;
            }
            if (_reject_dimensions && _dimensions != 0) {
                return GeoParseStatus::GEO_PARSE_WKB_UNSUPPORTED_METADATA;
            }
            if (!matches_parent(type)) {
                return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
            }
            if (_frames.empty()) {
                _root_type = type;
            }
            if (_frames.empty() ||
                _frames.back().type == static_cast<uint32_t>(wkbType::wkbGeometryCollection)) {
                emit(wkb_names[type]);
                emit(" ");
                constexpr std::string_view dimension_names[] = {"", "Z ", "M ", "ZM "};
                emit(dimension_names[_dimensions]);
            }
            if (type <= static_cast<uint32_t>(wkbType::wkbPolygon)) {
                if (!read_primitive(type)) {
                    return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
                }
            } else {
                uint32_t count;
                if (!read_count(&count) || count > _ctx.dis.size() / 5) {
                    return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
                }
                if (count != 0) {
                    emit("(");
                    _frames.push_back({type, count, _dimensions});
                    continue;
                }
                emit("EMPTY");
            }
            finish_member();
        } while (!_frames.empty());
        return _ctx.dis.size() == 0 ? GeoParseStatus::GEO_PARSE_OK
                                    : GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }

    uint32_t root_type() const { return _root_type; }

private:
    struct Frame {
        uint32_t type;
        uint32_t remaining;
        uint32_t dimensions;
    };

    bool matches_parent(uint32_t type) const {
        if (_frames.empty()) {
            return true;
        }
        // ISO WKB collections contain members of the same coordinate type (Z/M/ZM),
        // e.g. WKBGeometryCollectionZ contains WKBGeometryZ, not an XY child.
        return _dimensions == _frames.back().dimensions &&
               (_frames.back().type == static_cast<uint32_t>(wkbType::wkbGeometryCollection) ||
                type == _frames.back().type - 3);
    }

    void finish_member() {
        while (!_frames.empty()) {
            if (--_frames.back().remaining != 0) {
                emit(", ");
                return;
            }
            emit(")");
            _frames.pop_back();
        }
    }

    void emit(std::string_view text) {
        if (_output != nullptr) {
            *_output << text;
        }
    }

    bool read_count(uint32_t* count) {
        if (_ctx.dis.size() < sizeof(uint32_t)) {
            return false;
        }
        *count = _ctx.dis.readUnsigned();
        return true;
    }

    uint32_t ordinates() const { return 2 + (_dimensions != 0) + (_dimensions == 3); }

    bool read_coordinate() {
        if (_ctx.dis.size() < ordinates() * sizeof(double)) {
            return false;
        }
        for (uint32_t i = 0; i < ordinates(); ++i) {
            _coordinate[i] = _ctx.dis.readDouble();
            // Infinity is invalid in any ordinate, including the retained Z/M payload.
            if (std::isinf(_coordinate[i])) {
                return false;
            }
        }
        if (_sequences != nullptr) {
            _sequences->list.back()->add({.x = _coordinate[0], .y = _coordinate[1]});
        }
        return valid_xy(_coordinate[0], _coordinate[1]);
    }

    bool valid_xy(double x, double y) const {
        return !std::isinf(x) && !std::isinf(y) &&
               (!_geographic || ((std::isnan(x) || (x >= -180 && x <= 180)) &&
                                 (std::isnan(y) || (y >= -90 && y <= 90))));
    }

    void emit_coordinate() {
        if (_output != nullptr) {
            for (uint32_t i = 0; i < ordinates(); ++i) {
                if (i != 0) {
                    *_output << " ";
                }
                const auto value = _coordinate[i];
                *_output << (std::isnan(value) ? "NaN" : fmt::format("{}", value));
            }
        }
    }

    void begin_sequence() {
        if (_sequences != nullptr) {
            _sequences->add(std::make_unique<GeoCoordinateList>());
        }
    }

    bool read_point() {
        begin_sequence();
        if (!read_coordinate()) {
            return false;
        }
        // NaN/NaN is the interoperable EMPTY Point convention, distinct from NULL.
        if (std::isnan(_coordinate[0]) && std::isnan(_coordinate[1])) {
            emit("EMPTY");
            return true;
        }
        emit("(");
        emit_coordinate();
        emit(")");
        return true;
    }

    bool read_coordinates(uint32_t count, bool ring) {
        begin_sequence();
        if (count > _ctx.dis.size() / (ordinates() * sizeof(double))) {
            return false;
        }
        double first_x = 0;
        double first_y = 0;
        double x = 0;
        double y = 0;
        for (uint32_t i = 0; i < count; ++i) {
            if (!read_coordinate()) {
                return false;
            }
            x = _coordinate[0];
            y = _coordinate[1];
            if (i == 0) {
                first_x = x;
                first_y = y;
            } else {
                emit(", ");
            }
            emit_coordinate();
        }
        return !ring || ((first_x == x || (std::isnan(first_x) && std::isnan(x))) &&
                         (first_y == y || (std::isnan(first_y) && std::isnan(y))));
    }

    bool read_line() {
        uint32_t count;
        if (!read_count(&count) || count == 1) {
            return false;
        }
        if (count == 0) {
            emit("EMPTY");
            return true;
        }
        emit("(");
        if (!read_coordinates(count, false)) {
            return false;
        }
        emit(")");
        return true;
    }

    bool read_polygon() {
        uint32_t rings;
        if (!read_count(&rings) || rings > _ctx.dis.size() / sizeof(uint32_t)) {
            return false;
        }
        if (rings == 0) {
            emit("EMPTY");
            return true;
        }
        emit("(");
        for (uint32_t i = 0; i < rings; ++i) {
            uint32_t count;
            if (!read_count(&count) || count < 4) {
                return false;
            }
            if (i != 0) {
                emit(", ");
            }
            emit("(");
            if (!read_coordinates(count, true)) {
                return false;
            }
            emit(")");
        }
        emit(")");
        return true;
    }

    bool read_primitive(uint32_t type) {
        switch (type) {
        case static_cast<uint32_t>(wkbType::wkbPoint):
            return read_point();
        case static_cast<uint32_t>(wkbType::wkbLine):
            return read_line();
        case static_cast<uint32_t>(wkbType::wkbPolygon):
            return read_polygon();
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR, "Unexpected WKB primitive type: {}", type);
        }
    }

    WkbParseContext& _ctx;
    const bool _geographic;
    std::ostream* const _output;
    GeoCoordinateListList* const _sequences;
    const bool _reject_dimensions;
    uint32_t _root_type = 0;
    uint32_t _dimensions = 0;
    std::array<double, 4> _coordinate {};
    DorisVector<Frame> _frames;
};

} // namespace

unsigned char ASCIIHexToUChar(char val) {
    switch (val) {
    case '0':
        return 0;
    case '1':
        return 1;
    case '2':
        return 2;
    case '3':
        return 3;
    case '4':
        return 4;
    case '5':
        return 5;
    case '6':
        return 6;
    case '7':
        return 7;
    case '8':
        return 8;
    case '9':
        return 9;
    case 'A':
    case 'a':
        return 10;
    case 'B':
    case 'b':
        return 11;
    case 'C':
    case 'c':
        return 12;
    case 'D':
    case 'd':
        return 13;
    case 'E':
    case 'e':
        return 14;
    case 'F':
    case 'f':
        return 15;
    default:
        return static_cast<unsigned char>(GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR);
    }
}

GeoParseStatus WkbParse::parse_wkb(std::istream& is, std::unique_ptr<GeoShape>& shape) {
    WkbParseContext ctx;
    // Legacy ST_GeometryFromWKB accepts EWKB with an embedded SRID. The SRID is
    // intentionally ignored because the legacy encoded representation has no CRS field.
    ctx.allow_ewkb_srid = true;

    WkbParse::read_hex(is, ctx);
    if (ctx.parse_status == GeoParseStatus::GEO_PARSE_OK) {
        shape = std::move(ctx.shape);
    }
    return ctx.parse_status;
}

GeoParseStatus WkbParse::initialize_context(const char* data, size_t size, WkbParseContext* ctx) {
    if (size == 0) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    const auto byte_order = static_cast<unsigned char>(data[0]);
    if (byte_order == static_cast<unsigned char>(byteOrder::wkbNDR)) {
        ctx->dis = ByteOrderDataInStream(reinterpret_cast<const unsigned char*>(data), size);
        ctx->dis.setOrder(ByteOrderValues::EndianType::ENDIAN_LITTLE);
    } else if (byte_order == static_cast<unsigned char>(byteOrder::wkbXDR)) {
        ctx->dis = ByteOrderDataInStream(reinterpret_cast<const unsigned char*>(data), size);
        ctx->dis.setOrder(ByteOrderValues::EndianType::ENDIAN_BIG);
    } else {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    return GeoParseStatus::GEO_PARSE_OK;
}

GeoParseStatus WkbParse::parse_wkb_bytes(const char* data, size_t size,
                                         std::unique_ptr<GeoShape>& shape) {
    WkbParseContext ctx;
    const auto status = initialize_context(data, size, &ctx);
    // Empty input or an invalid byte-order header cannot initialize the byte reader.
    if (status != GeoParseStatus::GEO_PARSE_OK) {
        return status;
    }
    auto parsed = readGeometry(ctx);
    // Invalid line/ring coordinate lists and unsupported kinds cannot produce an S2 shape.
    if (!parsed) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    shape = std::move(parsed);
    return GeoParseStatus::GEO_PARSE_OK;
}

GeoParseStatus WkbParse::read_geometry_type(WkbParseContext& ctx, uint32_t* type) {
    return read_wkb_type(ctx, type);
}

GeoParseStatus WkbParse::wkb_to_wkt(const char* data, size_t size, std::string* wkt) {
    WkbParseContext ctx;
    if (initialize_context(data, size, &ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    std::ostringstream os;
    const auto status = RawWkbReader(ctx, false, &os).read();
    if (status == GeoParseStatus::GEO_PARSE_OK) {
        *wkt = os.str();
    }
    return status;
}

GeoParseStatus WkbParse::calculation_coordinates(const char* data, size_t size,
                                                 GeoCoordinateListList* sequences,
                                                 GeoShapeType* type) {
    WkbParseContext ctx;
    if (initialize_context(data, size, &ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    uint32_t kind;
    const auto header = read_wkb_type(ctx, &kind);
    if (header != GeoParseStatus::GEO_PARSE_OK) {
        return header;
    }
    if (kind > static_cast<uint32_t>(wkbType::wkbPolygon)) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    // Rewind the same byte cursor; no payload copy or second WKB grammar.
    const auto initialized = initialize_context(data, size, &ctx);
    DCHECK_EQ(initialized, GeoParseStatus::GEO_PARSE_OK);
    const auto status = RawWkbReader(ctx, true, nullptr, sequences).read();
    if (status != GeoParseStatus::GEO_PARSE_OK) {
        return status;
    }
    if (sequences->list.empty()) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    for (const auto& sequence : sequences->list) {
        for (const auto& coordinate : sequence->list) {
            if (!std::isfinite(coordinate.x) || !std::isfinite(coordinate.y)) {
                return GeoParseStatus::GEO_PARSE_COORD_INVALID;
            }
        }
    }
    *type = static_cast<GeoShapeType>(kind);
    return GeoParseStatus::GEO_PARSE_OK;
}

GeoParseStatus WkbParse::point_coordinates(const char* data, size_t size, double* x, double* y) {
    WkbParseContext ctx;
    if (initialize_context(data, size, &ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    uint32_t type;
    uint32_t dimensions;
    const auto status = read_wkb_type(ctx, &type, &dimensions);
    if (status != GeoParseStatus::GEO_PARSE_OK) {
        return status;
    }
    const uint32_t ordinates = 2 + (dimensions != 0) + (dimensions == 3);
    if (type != static_cast<uint32_t>(wkbType::wkbPoint) ||
        ctx.dis.size() != ordinates * sizeof(double)) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    *x = ctx.dis.readDouble();
    *y = ctx.dis.readDouble();
    for (uint32_t i = 2; i < ordinates; ++i) {
        if (std::isinf(ctx.dis.readDouble())) {
            return GeoParseStatus::GEO_PARSE_COORD_INVALID;
        }
    }
    return std::isinf(*x) || std::isinf(*y) || (std::isnan(*x) && std::isnan(*y))
                   ? GeoParseStatus::GEO_PARSE_COORD_INVALID
                   : GeoParseStatus::GEO_PARSE_OK;
}

GeoParseStatus WkbParse::geometry_type(const char* data, size_t size, std::string* type) {
    WkbParseContext ctx;
    if (initialize_context(data, size, &ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    RawWkbReader reader(ctx, false);
    const auto status = reader.read();
    if (status == GeoParseStatus::GEO_PARSE_OK) {
        *type = std::string("ST_") + wkb_names[reader.root_type()];
    }
    return status;
}

GeoParseStatus WkbParse::validate_wkb_bytes(const char* data, size_t size, bool geographic,
                                            bool reject_dimensions) {
    WkbParseContext ctx;
    if (initialize_context(data, size, &ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    return RawWkbReader(ctx, geographic, nullptr, nullptr, reject_dimensions).read();
}

Status WkbParse::validate_spatial_wkb(const char* data, size_t size, bool geographic, size_t row,
                                      bool reject_dimensions) {
    const auto status = validate_wkb_bytes(data, size, geographic, reject_dimensions);
    if (status == GeoParseStatus::GEO_PARSE_WKB_UNSUPPORTED_METADATA) {
        return Status::NotSupported(
                "WKB dimensions or embedded SRID are not supported for spatial inputs at row {}",
                row);
    }
    if (status != GeoParseStatus::GEO_PARSE_OK) {
        return Status::InvalidArgument("Invalid WKB in spatial input at row {}: {}", row,
                                       to_string(status));
    }
    return Status::OK();
}

void WkbParse::read_hex(std::istream& is, WkbParseContext& ctx) {
    // setup input/output stream
    std::stringstream os(std::ios_base::binary | std::ios_base::in | std::ios_base::out);

    while (true) {
        const int input_high = is.get();
        if (input_high == std::char_traits<char>::eof()) {
            break;
        }

        const int input_low = is.get();
        if (input_low == std::char_traits<char>::eof()) {
            ctx.parse_status = GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
            return;
        }

        const char high = static_cast<char>(input_high);
        const char low = static_cast<char>(input_low);

        const unsigned char result_high = ASCIIHexToUChar(high);
        const unsigned char result_low = ASCIIHexToUChar(low);

        const auto value = static_cast<unsigned char>((result_high << 4) + result_low);

        // write the value to the output stream
        os << value;
    }
    WkbParse::read(os, ctx);
}

void WkbParse::read(std::istream& is, WkbParseContext& ctx) {
    is.seekg(0, std::ios::end);
    auto size = is.tellg();
    is.seekg(0, std::ios::beg);

    // Check if size is valid
    if (size <= 0) {
        ctx.parse_status = GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
        return;
    }

    std::vector<unsigned char> buf(static_cast<size_t>(size));
    if (!is.read(reinterpret_cast<char*>(buf.data()), static_cast<std::streamsize>(size))) {
        ctx.parse_status = GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
        return;
    }

    // Ensure we have at least one byte for byte order
    if (buf.empty()) {
        ctx.parse_status = GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
        return;
    }

    // First read the byte order using machine endian
    auto byteOrder = buf[0];

    // Create ByteOrderDataInStream with the correct byte order
    if (byteOrder == static_cast<unsigned char>(byteOrder::wkbNDR)) {
        ctx.dis = ByteOrderDataInStream(buf.data(), buf.size());
        ctx.dis.setOrder(ByteOrderValues::EndianType::ENDIAN_LITTLE);
    } else if (byteOrder == static_cast<unsigned char>(byteOrder::wkbXDR)) {
        ctx.dis = ByteOrderDataInStream(buf.data(), buf.size());
        ctx.dis.setOrder(ByteOrderValues::EndianType::ENDIAN_BIG);
    } else {
        ctx.parse_status = GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
        return;
    }

    std::unique_ptr<GeoShape> shape = readGeometry(ctx);
    if (!shape || ctx.dis.size() != 0) {
        ctx.parse_status = GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
        return;
    }

    ctx.shape = std::move(shape);
}

std::unique_ptr<GeoShape> WkbParse::readGeometry(WkbParseContext& ctx) {
    try {
        // Ensure we have enough data to read
        if (ctx.dis.size() < 5) { // At least 1 byte for order and 4 bytes for type
            return nullptr;
        }

        uint32_t geometryType;
        if (read_geometry_type(ctx, &geometryType) != GeoParseStatus::GEO_PARSE_OK) {
            return nullptr;
        }

        std::unique_ptr<GeoShape> shape;

        switch (static_cast<wkbType>(geometryType)) {
        case wkbType::wkbPoint:
            shape = readPoint(ctx);
            break;
        case wkbType::wkbLine:
            shape = readLine(ctx);
            break;
        case wkbType::wkbPolygon:
            shape = readPolygon(ctx);
            break;
        case wkbType::wkbMultiPolygon:
            shape = readMultiPolygon(ctx);
            break;
        default:
            return nullptr;
        }

        return shape;
    } catch (...) {
        // Handle any exceptions from reading operations
        return nullptr;
    }
}

std::unique_ptr<GeoPoint> WkbParse::readPoint(WkbParseContext& ctx) {
    GeoCoordinateList coords = WkbParse::readCoordinateList(1, ctx);
    if (coords.list.empty()) {
        return nullptr;
    }

    std::unique_ptr<GeoPoint> point = GeoPoint::create_unique();
    if (!point || point->from_coord(coords.list[0]) != GeoParseStatus::GEO_PARSE_OK) {
        return nullptr;
    }

    return point;
}

std::unique_ptr<GeoLine> WkbParse::readLine(WkbParseContext& ctx) {
    if (ctx.dis.size() < sizeof(uint32_t)) {
        return nullptr;
    }
    uint32_t size = ctx.dis.readUnsigned();
    if (minMemSize(wkbType::wkbLine, size, ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return nullptr;
    }

    GeoCoordinateList coords = WkbParse::readCoordinateList(size, ctx);
    if (coords.list.empty()) {
        return nullptr;
    }

    std::unique_ptr<GeoLine> line = GeoLine::create_unique();
    if (!line || line->from_coords(coords) != GeoParseStatus::GEO_PARSE_OK) {
        return nullptr;
    }

    return line;
}

std::unique_ptr<GeoPolygon> WkbParse::readPolygon(WkbParseContext& ctx) {
    if (ctx.dis.size() < sizeof(uint32_t)) {
        return nullptr;
    }
    uint32_t num_loops = ctx.dis.readUnsigned();
    if (minMemSize(wkbType::wkbPolygon, num_loops, ctx) != GeoParseStatus::GEO_PARSE_OK) {
        return nullptr;
    }

    GeoCoordinateListList coordss;
    for (uint32_t i = 0; i < num_loops; ++i) {
        if (ctx.dis.size() < sizeof(uint32_t)) {
            return nullptr;
        }
        uint32_t size = ctx.dis.readUnsigned();
        if (size < 3) { // A polygon loop must have at least 3 points
            return nullptr;
        }

        auto coords = std::make_unique<GeoCoordinateList>();
        *coords = WkbParse::readCoordinateList(size, ctx);
        if (coords->list.empty()) {
            return nullptr;
        }
        coordss.add(std::move(coords));
    }

    std::unique_ptr<GeoPolygon> polygon = GeoPolygon::create_unique();
    if (!polygon || polygon->from_coords(coordss) != GeoParseStatus::GEO_PARSE_OK) {
        return nullptr;
    }

    return polygon;
}

std::unique_ptr<GeoMultiPolygon> WkbParse::readMultiPolygon(WkbParseContext& ctx) {
    if (ctx.dis.size() < sizeof(uint32_t)) {
        return nullptr;
    }
    const auto coordinate_type = ctx.coordinate_type;
    const uint32_t polygon_count = ctx.dis.readUnsigned();
    if (polygon_count > ctx.dis.size() / 5) {
        return nullptr;
    }

    std::vector<GeoCoordinateListList> coordinates;
    coordinates.reserve(polygon_count);
    for (uint32_t i = 0; i < polygon_count; ++i) {
        uint32_t child_type;
        if (read_geometry_type(ctx, &child_type) != GeoParseStatus::GEO_PARSE_OK ||
            child_type != static_cast<uint32_t>(wkbType::wkbPolygon) ||
            ctx.coordinate_type != coordinate_type) {
            return nullptr;
        }
        auto polygon = readPolygon(ctx);
        if (!polygon) {
            return nullptr;
        }
        coordinates.push_back(std::move(*polygon->to_coords()));
    }

    auto multi_polygon = GeoMultiPolygon::create_unique();
    if (!multi_polygon || multi_polygon->from_coords(coordinates) != GeoParseStatus::GEO_PARSE_OK) {
        return nullptr;
    }
    return multi_polygon;
}

GeoCoordinateList WkbParse::readCoordinateList(unsigned size, WkbParseContext& ctx) {
    GeoCoordinateList coords;
    for (uint32_t i = 0; i < size; i++) {
        if (!readCoordinate(ctx)) {
            return GeoCoordinateList();
        }
        unsigned int j = 0;
        GeoCoordinate coord;
        coord.x = ctx.ordValues[j++];
        coord.y = ctx.ordValues[j++];
        coord.type = ctx.coordinate_type;
        if (coord.has_z()) {
            coord.z = ctx.ordValues[j++];
        }
        if (coord.has_m()) {
            coord.m = ctx.ordValues[j++];
        }
        coords.add(coord);
    }
    return coords;
}

GeoParseStatus WkbParse::minMemSize(wkbType type, uint64_t size, WkbParseContext& ctx) {
    uint64_t minSize = 0;
    const uint64_t minCoordSize = ctx.inputDimension * sizeof(double);
    //constexpr uint64_t minPtSize = (1+4) + minCoordSize;
    //constexpr uint64_t minLineSize = (1+4+4); // empty line
    constexpr uint64_t minLoopSize = 4; // empty loop
    //constexpr uint64_t minPolySize = (1+4+4); // empty polygon
    //constexpr uint64_t minGeomSize = minLineSize;

    switch (type) {
    case wkbType::wkbLine:
        minSize = size * minCoordSize;
        break;
    case wkbType::wkbPolygon:
        minSize = size * minLoopSize;
        break;
    default:
        // Only line coordinates and polygon loops use this size check.
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    if (ctx.dis.size() < minSize) {
        return GeoParseStatus::GEO_PARSE_WKB_SYNTAX_ERROR;
    }
    return GeoParseStatus::GEO_PARSE_OK;
}
bool WkbParse::readCoordinate(WkbParseContext& ctx) {
    if (ctx.inputDimension > ctx.ordValues.size() ||
        ctx.dis.size() < ctx.inputDimension * sizeof(double)) {
        return false;
    }
    for (std::size_t i = 0; i < ctx.inputDimension; ++i) {
        ctx.ordValues[i] = ctx.dis.readDouble();
    }

    return true;
}

} // namespace doris
