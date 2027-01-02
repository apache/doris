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

#include <stddef.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/factory_creator.h"
#include "exprs/function/geo/geo_common.h"
#include "exprs/function/geo/wkt_parse_type.h"

class S2Polyline;
class S2Polygon;
class S2Cap;
class S2Loop;
template <typename T>
class Vector3;

using Vector3_d = Vector3<double>;

using S2Point = Vector3_d;

namespace doris {

class GeoShape {
public:
    virtual ~GeoShape() = default;

    virtual GeoShapeType type() const = 0;

    // decode from serialized data
    static std::unique_ptr<GeoShape> from_encoded(const void* data, size_t size);
    // try to construct a GeoShape from a WKT. If construct successfully, a GeoShape will
    // be returned, and the client should delete it when don't need it.
    // return nullptr if convert failed, and reason will be set in status
    static std::unique_ptr<GeoShape> from_wkt(const char* data, size_t size,
                                              GeoParseStatus& status);

    static std::unique_ptr<GeoShape> from_wkb(const char* data, size_t size,
                                              GeoParseStatus& status);
    static std::unique_ptr<GeoShape> from_wkb_bytes(const char* data, size_t size,
                                                    GeoParseStatus& status);

    void encode_to(std::string* buf);
    bool decode_from(const void* data, size_t size);

    virtual std::string as_wkt() const = 0;

    virtual bool contains(const GeoShape* rhs) const { return false; }

    virtual bool disjoint(const GeoShape* rhs) const { return false; }

    virtual bool intersects(const GeoShape* rhs) const { return false; }

    virtual bool touches(const GeoShape* rhs) const { return false; }

    virtual bool within(const GeoShape* rhs) const { return rhs->contains(this); }

    virtual std::string GeometryType() const = 0;

    virtual double Length() const { return 0.0; }

    virtual double Distance(const GeoShape* rhs) const { return -1.0; }

    virtual std::string to_string() const { return ""; }
    static std::string as_binary(GeoShape* rhs);
    static std::string as_ewkb(GeoShape* rhs);

    static bool ComputeArea(GeoShape* rhs, double* angle, std::string square_unit);

    virtual int num_geometries() const { return 1; }
    virtual int num_points() const { return -1; }

    virtual int coordinate_dimension() const;
    GeoCoordinateType coordinate_type() const { return _coordinate_type; }
    bool has_z() const;
    bool has_m() const;

protected:
    virtual void encode(std::string* buf, uint8_t version) = 0;
    virtual bool decode(const void* data, size_t size, uint8_t version) = 0;

    GeoCoordinateType _coordinate_type = GeoCoordinateType::XY;
};

class GeoPoint : public GeoShape {
    ENABLE_FACTORY_CREATOR(GeoPoint);

public:
    GeoPoint();
    ~GeoPoint() override;

    GeoParseStatus from_coord(double x, double y);
    GeoParseStatus from_coord(const GeoCoordinate& point);

    GeoCoordinateList to_coords() const;

    bool intersects(const GeoShape* rhs) const override;
    bool disjoint(const GeoShape* rhs) const override;
    bool touches(const GeoShape* rhs) const override;

    GeoShapeType type() const override { return GeoShapeType::GEO_SHAPE_POINT; }

    const S2Point* point() const { return _point.get(); }

    static bool ComputeDistance(double x_lng, double x_lat, double y_lng, double y_lat,
                                double* distance);

    static bool ComputeAngleSphere(double x_lng, double x_lat, double y_lng, double y_lat,
                                   double* angle);
    static bool ComputeAngle(GeoPoint* p1, GeoPoint* p2, GeoPoint* p3, double* angle);
    static bool ComputeAzimuth(GeoPoint* p1, GeoPoint* p2, double* angle);

    std::string GeometryType() const override { return "ST_POINT"; }
    std::string to_string() const override;
    std::string as_wkt() const override;

    double Length() const override;

    double Distance(const GeoShape* rhs) const override;

    double x() const;
    double y() const;
    double z() const { return _coordinate.z; }
    double m() const { return _coordinate.m; }

    int num_geometries() const override { return 1; }
    int num_points() const override { return 1; }

protected:
    void encode(std::string* buf, uint8_t version) override;
    bool decode(const void* data, size_t size, uint8_t version) override;

private:
    std::unique_ptr<S2Point> _point;
    GeoCoordinate _coordinate;
};

class GeoLine : public GeoShape {
    ENABLE_FACTORY_CREATOR(GeoLine);

public:
    GeoLine();
    explicit GeoLine(std::unique_ptr<S2Polyline> polyline);
    ~GeoLine() override;

    GeoParseStatus from_coords(const GeoCoordinateList& list);

    GeoCoordinateList to_coords() const;

    bool intersects(const GeoShape* rhs) const override;
    bool disjoint(const GeoShape* rhs) const override;
    bool touches(const GeoShape* rhs) const override;

    GeoShapeType type() const override { return GeoShapeType::GEO_SHAPE_LINE_STRING; }
    const S2Polyline* polyline() const { return _polyline.get(); }

    std::string GeometryType() const override { return "ST_LINESTRING"; }
    std::string as_wkt() const override;

    double Length() const override;

    double Distance(const GeoShape* rhs) const override;

    int numPoint() const;
    const S2Point* getPoint(int i) const;

    int num_geometries() const override { return 1; }
    int num_points() const override { return numPoint(); }

protected:
    void encode(std::string* buf, uint8_t version) override;
    bool decode(const void* data, size_t size, uint8_t version) override;

private:
    std::unique_ptr<S2Polyline> _polyline;
    GeoCoordinateList _coordinates;
};

class GeoPolygon : public GeoShape {
    ENABLE_FACTORY_CREATOR(GeoPolygon);
    friend class GeoMultiPolygon;

public:
    GeoPolygon();
    // Typed calculation admission retains input ring depths after S2 reorders loops.
    GeoPolygon(std::unique_ptr<S2Polygon> polygon, std::vector<int> ring_depths);
    const std::vector<int>& calculation_ring_depths() const { return _calculation_ring_depths; }
    ~GeoPolygon() override;

    GeoParseStatus from_coords(const GeoCoordinateListList& list);
    std::unique_ptr<GeoCoordinateListList> to_coords() const;

    GeoShapeType type() const override { return GeoShapeType::GEO_SHAPE_POLYGON; }
    const S2Polygon* polygon() const { return _polygon.get(); }

    bool intersects(const GeoShape* rhs) const override;
    bool disjoint(const GeoShape* rhs) const override;
    bool touches(const GeoShape* rhs) const override;
    bool contains(const GeoShape* rhs) const override;

    bool polygon_touch_point(const S2Polygon* polygon, const S2Point* point) const;
    bool polygon_touch_polygon(const S2Polygon* polygon1, const S2Polygon* polygon2) const;
    std::string GeometryType() const override { return "ST_POLYGON"; }
    std::string as_wkt() const override;

    int numLoops() const;
    double getArea() const;
    double Length() const override;
    double Distance(const GeoShape* rhs) const override;
    S2Loop* getLoop(int i) const;

    int num_geometries() const override { return 1; }
    int num_points() const override;

protected:
    void encode(std::string* buf, uint8_t version) override;
    bool decode(const void* data, size_t size, uint8_t version) override;

private:
    bool point_on_edge(const S2Point& point) const;

    std::unique_ptr<S2Polygon> _polygon;
    GeoCoordinateListList _coordinates;
    std::vector<int> _calculation_ring_depths;
    // (lat, lng, 0) in degrees of every loop's vertices, for the point-on-edge check in
    // contains(). Built on first use, so a polygon that is checked against many points converts
    // its vertices only once.
    mutable std::vector<std::vector<S2Point>> _loop_lat_lngs;
};

class GeoMultiPolygon : public GeoShape {
    ENABLE_FACTORY_CREATOR(GeoMultiPolygon);

public:
    GeoMultiPolygon();
    ~GeoMultiPolygon() override;

    GeoParseStatus check_self_intersection();
    GeoParseStatus from_coords(const std::vector<GeoCoordinateListList>& list);
    std::vector<std::unique_ptr<GeoCoordinateListList>> to_coords() const;

    GeoShapeType type() const override { return GeoShapeType::GEO_SHAPE_MULTI_POLYGON; }
    const std::vector<std::unique_ptr<GeoPolygon>>& polygons() const { return _polygons; }

    bool intersects(const GeoShape* rhs) const override;
    bool disjoint(const GeoShape* rhs) const override;
    bool touches(const GeoShape* rhs) const override;
    bool contains(const GeoShape* rhs) const override;
    std::string GeometryType() const override { return "ST_MULTIPOLYGON"; }
    std::string as_wkt() const override;

    double getArea() const;
    double Length() const override;
    double Distance(const GeoShape* rhs) const override;

    int num_geometries() const override { return static_cast<int>(_polygons.size()); }
    int num_points() const override;

protected:
    void encode(std::string* buf, uint8_t version) override;
    bool decode(const void* data, size_t size, uint8_t version) override;

private:
    std::vector<std::unique_ptr<GeoPolygon>> _polygons;
};

class GeoCircle : public GeoShape {
    ENABLE_FACTORY_CREATOR(GeoCircle);

public:
    GeoCircle();
    ~GeoCircle() override;

    GeoParseStatus init(double lng, double lat, double radius);

    GeoShapeType type() const override { return GeoShapeType::GEO_SHAPE_CIRCLE; }

    const S2Cap* circle() const { return _cap.get(); }

    bool intersects(const GeoShape* rhs) const override;
    bool disjoint(const GeoShape* rhs) const override;
    bool touches(const GeoShape* rhs) const override;
    bool contains(const GeoShape* rhs) const override;
    std::string GeometryType() const override { return "ST_CIRCLE"; }
    std::string as_wkt() const override;

    double getArea() const;
    double Length() const override;
    double Distance(const GeoShape* rhs) const override;

protected:
    void encode(std::string* buf, uint8_t version) override;
    bool decode(const void* data, size_t size, uint8_t version) override;

private:
    std::unique_ptr<S2Cap> _cap;
};

} // namespace doris
